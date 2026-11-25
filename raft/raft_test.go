package raft

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"
)

// cluster runs n nodes on a MemNet and records what each one applies.
type cluster struct {
	t       *testing.T
	net     *MemNet
	nodes   []*Node
	stores  []*MemStorage
	mu      sync.Mutex
	applied []map[int]string // node -> index -> command
}

var fast = Config{ElectionMin: 150 * time.Millisecond, ElectionMax: 300 * time.Millisecond, Heartbeat: 40 * time.Millisecond}

func newCluster(t *testing.T, n int) *cluster {
	c := &cluster{t: t, net: NewMemNet(), nodes: make([]*Node, n), stores: make([]*MemStorage, n), applied: make([]map[int]string, n)}
	for i := range n {
		c.stores[i] = &MemStorage{}
		c.start(i)
	}
	t.Cleanup(func() {
		for i := range c.nodes {
			c.node(i).Stop()
		}
	})
	return c
}

// start (re)starts node i from its storage, as after a crash.
func (c *cluster) start(i int) {
	var peers []int
	for j := range c.nodes {
		if j != i {
			peers = append(peers, j)
		}
	}
	ch := make(chan Applied, 1024)
	c.mu.Lock()
	c.applied[i] = map[int]string{}
	c.mu.Unlock()
	nd := New(i, peers, c.net.For(i), c.stores[i], fast, ch)
	c.mu.Lock()
	c.nodes[i] = nd
	c.mu.Unlock()
	c.net.Register(i, nd)
	go func() {
		for a := range ch {
			c.mu.Lock()
			for j, m := range c.applied {
				if j != i {
					if other, ok := m[a.Index]; ok && other != string(a.Command) {
						c.t.Errorf("safety violated: index %d is %q on node %d but %q on node %d", a.Index, a.Command, i, other, j)
					}
				}
			}
			c.applied[i][a.Index] = string(a.Command)
			c.mu.Unlock()
		}
	}()
}

// node returns node i; nodes are replaced on restart, so read them under the lock.
func (c *cluster) node(i int) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[i]
}

func (c *cluster) crash(i int) {
	c.node(i).Stop()
	c.net.Disconnect(i)
}

// leader waits for exactly one leader among the connected nodes with the highest term.
func (c *cluster) leader() int {
	for range 100 {
		time.Sleep(50 * time.Millisecond)
		byTerm := map[int][]int{}
		top := -1
		for i := range c.nodes {
			nd := c.node(i)
			c.net.mu.Lock()
			down := c.net.down[i]
			c.net.mu.Unlock()
			if down {
				continue
			}
			if term, role, _ := nd.State(); role == Leader {
				byTerm[term] = append(byTerm[term], i)
				top = max(top, term)
			}
		}
		for term, ls := range byTerm {
			if len(ls) > 1 {
				c.t.Fatalf("term %d has %d leaders", term, len(ls))
			}
		}
		if top >= 0 {
			return byTerm[top][0]
		}
	}
	c.t.Fatal("no leader elected")
	return -1
}

// committed counts nodes that applied cmd at index.
func (c *cluster) committed(index int, cmd string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, m := range c.applied {
		if m[index] == cmd {
			n++
		}
	}
	return n
}

// submit proposes cmd through whichever node is leader and waits until want nodes applied it.
func (c *cluster) submit(cmd string, want int) int {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for i := range c.nodes {
			idx, _, ok := c.node(i).Start([]byte(cmd))
			if !ok {
				continue
			}
			for t0 := time.Now(); time.Since(t0) < 2*time.Second; time.Sleep(20 * time.Millisecond) {
				if c.committed(idx, cmd) >= want {
					return idx
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("%q was not committed on %d nodes", cmd, want)
	return -1
}

func TestElectsOneLeader(t *testing.T) {
	c := newCluster(t, 3)
	l := c.leader()
	term, _, _ := c.node(l).State()
	time.Sleep(time.Second) // with no failures the leader and term stay put
	if l2 := c.leader(); l2 != l {
		t.Fatalf("leader changed from %d to %d without a failure", l, l2)
	}
	if t2, _, _ := c.node(l).State(); t2 != term {
		t.Fatalf("term changed from %d to %d without a failure", term, t2)
	}
}

func TestReelectsAfterLeaderIsCutOff(t *testing.T) {
	c := newCluster(t, 3)
	old := c.leader()
	c.net.Disconnect(old)
	nl := c.leader()
	if nl == old {
		t.Fatal("the disconnected node is still the leader the others follow")
	}
	c.net.Connect(old)
	c.leader() // the old leader steps down on seeing the higher term
	c.submit("after-heal", 3)
}

func TestReplicatesAndMinorityCannotCommit(t *testing.T) {
	c := newCluster(t, 5)
	c.submit("a", 5)
	l := c.leader()
	// Cut the leader off with one follower: they are a minority of 2 out of 5.
	f := (l + 1) % 5
	c.net.Disconnect(l)
	c.net.Disconnect(f)
	idx, _, _ := c.node(l).Start([]byte("lost"))
	time.Sleep(time.Second)
	if n := c.committed(idx, "lost"); n > 0 {
		t.Fatalf("a minority committed an entry on %d nodes", n)
	}
	// The majority side elects a leader and keeps working.
	c.submit("majority", 3)
	c.net.Connect(l)
	c.net.Connect(f)
	c.submit("everyone", 5)
	if n := c.committed(idx, "lost"); n > 0 {
		t.Fatalf("the minority's uncommitted entry survived on %d nodes", n)
	}
}

func TestRestartKeepsCommittedEntries(t *testing.T) {
	c := newCluster(t, 3)
	for i := range 5 {
		c.submit(fmt.Sprintf("x%d", i), 3)
	}
	for i := range 3 {
		c.crash(i)
	}
	for i := range 3 {
		c.net.Connect(i)
		c.start(i)
	}
	c.leader()
	idx := c.submit("after-restart", 3)
	if idx != 6 {
		t.Fatalf("new entry landed at index %d, want 6: the log was not kept across the restart", idx)
	}
	for i := range 5 {
		if n := c.committed(i+1, fmt.Sprintf("x%d", i)); n != 3 {
			t.Fatalf("entry %d re-applied on %d of 3 nodes after restart", i+1, n)
		}
	}
}

// TestChurn: an unreliable network, random partitions and crashes, many writes. The apply hook fails
// the test the moment two nodes apply different commands at one index; at the end all nodes must agree.
func TestChurn(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	c := newCluster(t, 5)
	c.net.SetUnreliable(true)
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Duration(200+rand.Intn(400)) * time.Millisecond):
			}
			i := rand.Intn(5)
			switch rand.Intn(3) {
			case 0:
				c.net.Disconnect(i)
			case 1:
				c.net.Connect(i)
			case 2:
				c.crash(i)
				c.net.Connect(i)
				c.start(i)
			}
		}
	}()
	for i := range 60 {
		for j := range c.nodes {
			c.node(j).Start([]byte(fmt.Sprintf("w%d", i)))
		}
		time.Sleep(30 * time.Millisecond)
	}
	close(stop)
	c.net.SetUnreliable(false)
	for i := range 5 {
		c.net.Connect(i)
	}
	c.leader()
	last := c.submit("final", 5)
	c.mu.Lock()
	defer c.mu.Unlock()
	for idx := 1; idx <= last; idx++ {
		v := c.applied[0][idx]
		for i := 1; i < 5; i++ {
			if c.applied[i][idx] != v {
				t.Fatalf("index %d: node 0 has %q, node %d has %q", idx, v, i, c.applied[i][idx])
			}
		}
	}
	t.Logf("%d entries agreed on all 5 nodes after churn", last)
}
