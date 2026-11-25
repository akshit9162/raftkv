// Package kv is a key-value state machine replicated with Raft. Every operation, reads included, goes
// through the log, so reads are linearizable: a Get never returns a value older than a write that
// finished before it started. Each request carries a client id and sequence number, so a retried
// write is applied once even if the first attempt committed.
package kv

import (
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/akshit9162/raftkv/raft"
)

var (
	ErrNotLeader = errors.New("not the leader")
	ErrTimeout   = errors.New("timed out waiting for commit")
	ErrNotFound  = errors.New("not found")
)

// Op is one command in the log.
type Op struct {
	Kind   string // "put", "delete" or "get"
	Key    string
	Value  string
	Client string
	Seq    int64
}

type result struct {
	op    Op
	value string
	found bool
}

// Store applies committed operations to an in-memory map and answers requests.
type Store struct {
	node    *raft.Node
	mu      sync.Mutex
	data    map[string]string
	lastSeq map[string]int64 // client -> highest sequence number applied
	waiting map[int]chan result
	applied int
}

// New starts a store that consumes the node's apply channel.
func New(node *raft.Node, apply <-chan raft.Applied) *Store {
	s := &Store{node: node, data: map[string]string{}, lastSeq: map[string]int64{}, waiting: map[int]chan result{}}
	go s.run(apply)
	return s
}

func (s *Store) run(apply <-chan raft.Applied) {
	for a := range apply {
		var op Op
		if err := json.Unmarshal(a.Command, &op); err != nil {
			continue
		}
		s.mu.Lock()
		r := result{op: op}
		dup := op.Client != "" && op.Seq <= s.lastSeq[op.Client]
		switch {
		case op.Kind == "get":
			r.value, r.found = s.data[op.Key]
		case dup: // already applied once
		case op.Kind == "put":
			s.data[op.Key] = op.Value
		case op.Kind == "delete":
			delete(s.data, op.Key)
		}
		if op.Client != "" && op.Kind != "get" && !dup {
			s.lastSeq[op.Client] = op.Seq
		}
		s.applied = a.Index
		if ch, ok := s.waiting[a.Index]; ok {
			delete(s.waiting, a.Index)
			ch <- r
		}
		s.mu.Unlock()
	}
}

// Do submits op and waits until it is applied. It fails with ErrNotLeader on a follower, or when
// leadership was lost and a different entry took this op's place in the log.
func (s *Store) Do(op Op, timeout time.Duration) (string, bool, error) {
	cmd, _ := json.Marshal(op)
	ch := make(chan result, 1)
	s.mu.Lock() // registered before Start, so a fast commit cannot be missed
	idx, _, ok := s.node.Start(cmd)
	if !ok {
		s.mu.Unlock()
		return "", false, ErrNotLeader
	}
	s.waiting[idx] = ch
	s.mu.Unlock()
	select {
	case r := <-ch:
		if r.op.Client != op.Client || r.op.Seq != op.Seq || r.op.Kind != op.Kind || r.op.Key != op.Key {
			return "", false, ErrNotLeader // another leader's entry won this index
		}
		return r.value, r.found, nil
	case <-time.After(timeout):
		s.mu.Lock()
		delete(s.waiting, idx)
		s.mu.Unlock()
		return "", false, ErrTimeout
	}
}
