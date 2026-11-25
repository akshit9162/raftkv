package kv

import (
	"testing"
	"time"

	"github.com/akshit9162/raftkv/raft"
)

func cluster(t *testing.T) []*Store {
	net := raft.NewMemNet()
	cfg := raft.Config{ElectionMin: 150 * time.Millisecond, ElectionMax: 300 * time.Millisecond, Heartbeat: 40 * time.Millisecond}
	var stores []*Store
	for i := range 3 {
		var peers []int
		for j := range 3 {
			if j != i {
				peers = append(peers, j)
			}
		}
		ch := make(chan raft.Applied, 256)
		n := raft.New(i, peers, net.For(i), &raft.MemStorage{}, cfg, ch)
		net.Register(i, n)
		t.Cleanup(n.Stop)
		stores = append(stores, New(n, ch))
	}
	return stores
}

func do(t *testing.T, ss []*Store, op Op) (string, bool) {
	for range 100 {
		for _, s := range ss {
			if v, ok, err := s.Do(op, time.Second); err == nil {
				return v, ok
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("%+v never committed", op)
	return "", false
}

func TestRetriedWriteAppliesOnce(t *testing.T) {
	ss := cluster(t)
	do(t, ss, Op{Kind: "put", Key: "k", Value: "1", Client: "c", Seq: 1})
	do(t, ss, Op{Kind: "put", Key: "k", Value: "2", Client: "c", Seq: 2})
	// A late retry of seq 1 must not roll the value back.
	do(t, ss, Op{Kind: "put", Key: "k", Value: "1", Client: "c", Seq: 1})
	if v, ok := do(t, ss, Op{Kind: "get", Key: "k"}); !ok || v != "2" {
		t.Fatalf("got %q, %v; want \"2\"", v, ok)
	}
	do(t, ss, Op{Kind: "delete", Key: "k", Client: "c", Seq: 3})
	if _, ok := do(t, ss, Op{Kind: "get", Key: "k"}); ok {
		t.Fatal("deleted key still present")
	}
}
