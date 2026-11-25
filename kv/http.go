package kv

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Handler serves the key-value API:
//
//	PUT    /kv/{key}   body = value
//	GET    /kv/{key}
//	DELETE /kv/{key}
//	GET    /status     this node's term, role and leader
//
// A follower answers 307 with the leader's address, so clients that follow redirects always reach the
// leader. Clients may send X-Client-Id and X-Seq headers to make retried writes apply once.
type Handler struct {
	Store   *Store
	HTTP    map[int]string // node id -> HTTP address, for redirects
	Timeout time.Duration
	seq     atomic.Int64
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/status" {
		term, role, leader := h.Store.node.State()
		json.NewEncoder(w).Encode(map[string]any{"term": term, "role": role.String(), "leader": leader})
		return
	}
	key, ok := strings.CutPrefix(r.URL.Path, "/kv/")
	if !ok || key == "" {
		http.Error(w, "use /kv/{key}", http.StatusNotFound)
		return
	}
	op := Op{Key: key, Client: r.Header.Get("X-Client-Id")}
	if op.Client == "" {
		op.Client, op.Seq = "anon", 0 // no dedup for anonymous clients
	} else if op.Seq, _ = strconv.ParseInt(r.Header.Get("X-Seq"), 10, 64); op.Seq == 0 {
		op.Seq = h.seq.Add(1)
	}
	switch r.Method {
	case http.MethodGet:
		op.Kind = "get"
	case http.MethodPut:
		b, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		op.Kind, op.Value = "put", string(b)
	case http.MethodDelete:
		op.Kind = "delete"
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if op.Client == "anon" {
		op.Client = "" // anonymous writes are applied every time they commit
	}
	value, found, err := h.Store.Do(op, h.Timeout)
	switch {
	case err == ErrNotLeader:
		_, _, leader := h.Store.node.State()
		if addr, ok := h.HTTP[leader]; ok {
			http.Redirect(w, r, fmt.Sprintf("http://%s%s", addr, r.URL.Path), http.StatusTemporaryRedirect)
			return
		}
		http.Error(w, "no leader yet; retry", http.StatusServiceUnavailable)
	case err != nil:
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
	case op.Kind == "get" && !found:
		http.Error(w, "not found", http.StatusNotFound)
	case op.Kind == "get":
		io.WriteString(w, value)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}
