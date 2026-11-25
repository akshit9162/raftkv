package raft

import (
	"fmt"
	"math/rand"
	"net"
	"net/rpc"
	"sync"
	"time"
)

// ---- In-memory network for tests: partitions, dropped and delayed messages ----

// MemNet connects nodes in one process. Disconnect cuts a node off in both directions; Unreliable
// drops 10% of messages and delays the rest by up to 25ms.
type MemNet struct {
	mu         sync.Mutex
	nodes      map[int]*Node
	down       map[int]bool
	Unreliable bool
}

func NewMemNet() *MemNet { return &MemNet{nodes: map[int]*Node{}, down: map[int]bool{}} }

func (m *MemNet) Register(id int, n *Node) { m.mu.Lock(); m.nodes[id] = n; m.mu.Unlock() }
func (m *MemNet) Disconnect(id int)        { m.mu.Lock(); m.down[id] = true; m.mu.Unlock() }
func (m *MemNet) Connect(id int)           { m.mu.Lock(); delete(m.down, id); m.mu.Unlock() }
func (m *MemNet) SetUnreliable(on bool)    { m.mu.Lock(); m.Unreliable = on; m.mu.Unlock() }

// For returns the Transport a node with this id uses.
func (m *MemNet) For(from int) Transport { return memEnd{m, from} }

type memEnd struct {
	m    *MemNet
	from int
}

func (e memEnd) Call(peer int, method string, args, reply any) bool {
	e.m.mu.Lock()
	to, ok := e.m.nodes[peer]
	cut := e.m.down[e.from] || e.m.down[peer]
	unreliable := e.m.Unreliable
	e.m.mu.Unlock()
	if !ok || cut {
		time.Sleep(time.Duration(rand.Intn(20)) * time.Millisecond) // a timeout, not an instant failure
		return false
	}
	if unreliable {
		time.Sleep(time.Duration(rand.Intn(25)) * time.Millisecond)
		if rand.Intn(10) == 0 {
			return false
		}
	}
	switch method {
	case "RequestVote":
		to.RequestVote(args.(*VoteArgs), reply.(*VoteReply))
	case "AppendEntries":
		to.AppendEntries(args.(*AppendArgs), reply.(*AppendReply))
	default:
		panic("unknown method " + method)
	}
	e.m.mu.Lock()
	cut = e.m.down[e.from] || e.m.down[peer]
	e.m.mu.Unlock()
	return !cut // the reply is lost if the link went down meanwhile
}

// ---- TCP transport for real deployments (net/rpc over TCP) ----

// Service exposes a node's RPC handlers to net/rpc.
type Service struct{ N *Node }

func (s *Service) RequestVote(a *VoteArgs, r *VoteReply) error { s.N.RequestVote(a, r); return nil }
func (s *Service) AppendEntries(a *AppendArgs, r *AppendReply) error {
	s.N.AppendEntries(a, r)
	return nil
}

// Serve accepts peer connections on addr for node n.
func Serve(n *Node, addr string) (net.Listener, error) {
	srv := rpc.NewServer()
	if err := srv.RegisterName("Raft", &Service{n}); err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	go srv.Accept(ln)
	return ln, nil
}

// TCPNet dials peers by address, keeps one connection each, and redials after a failure.
type TCPNet struct {
	Addrs   map[int]string
	Timeout time.Duration
	mu      sync.Mutex
	clients map[int]*rpc.Client
}

func (t *TCPNet) client(peer int) (*rpc.Client, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.clients == nil {
		t.clients = map[int]*rpc.Client{}
	}
	if c := t.clients[peer]; c != nil {
		return c, nil
	}
	conn, err := net.DialTimeout("tcp", t.Addrs[peer], t.Timeout)
	if err != nil {
		return nil, err
	}
	c := rpc.NewClient(conn)
	t.clients[peer] = c
	return c, nil
}

func (t *TCPNet) Call(peer int, method string, args, reply any) bool {
	c, err := t.client(peer)
	if err != nil {
		return false
	}
	call := c.Go(fmt.Sprintf("Raft.%s", method), args, reply, make(chan *rpc.Call, 1))
	select {
	case done := <-call.Done:
		if done.Error != nil {
			t.drop(peer, c)
			return false
		}
		return true
	case <-time.After(t.Timeout):
		t.drop(peer, c)
		return false
	}
}

func (t *TCPNet) drop(peer int, c *rpc.Client) {
	t.mu.Lock()
	if t.clients[peer] == c {
		delete(t.clients, peer)
	}
	t.mu.Unlock()
	c.Close()
}
