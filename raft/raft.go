// Package raft implements the Raft consensus algorithm (Ongaro and Ousterhout, 2014): leader election,
// log replication, commitment by majority, and persistence of term, vote and log. Snapshots and
// membership changes are not implemented.
package raft

import (
	"math/rand"
	"sync"
	"time"
)

// Role is a node's current role.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string { return [...]string{"follower", "candidate", "leader"}[r] }

// Entry is one log entry. Index starts at 1; index 0 is a sentinel with term 0.
type Entry struct {
	Term    int
	Command []byte
}

// Applied is delivered on the apply channel once an entry is committed, in log order.
type Applied struct {
	Index   int
	Term    int
	Command []byte
}

// Transport sends RPCs to peers. Call returns false when the peer could not be reached.
type Transport interface {
	Call(peer int, method string, args, reply any) bool
}

// Config holds timing. Elections time out after a random time in [ElectionMin, ElectionMax].
type Config struct {
	ElectionMin, ElectionMax, Heartbeat time.Duration
}

// DefaultConfig suits a LAN or a single machine.
var DefaultConfig = Config{ElectionMin: 300 * time.Millisecond, ElectionMax: 600 * time.Millisecond, Heartbeat: 75 * time.Millisecond}

// Node is one Raft server.
type Node struct {
	mu    sync.Mutex
	id    int
	peers []int // ids of the other servers
	net   Transport
	store Storage
	cfg   Config
	apply chan<- Applied

	// Persistent state (saved before answering any RPC that changes it).
	term     int
	votedFor int // -1 when none
	log      []Entry

	// Volatile state.
	role        Role
	leader      int
	commitIndex int
	lastApplied int
	nextIndex   map[int]int
	matchIndex  map[int]int
	lastContact time.Time
	timeout     time.Duration
	applyCond   *sync.Cond
	dead        bool
}

// New starts a node. State saved in store from an earlier run is restored first.
func New(id int, peers []int, net Transport, store Storage, cfg Config, apply chan<- Applied) *Node {
	n := &Node{id: id, peers: peers, net: net, store: store, cfg: cfg, apply: apply,
		votedFor: -1, log: []Entry{{}}, leader: -1}
	n.applyCond = sync.NewCond(&n.mu)
	if st, ok := store.Load(); ok {
		n.term, n.votedFor, n.log = st.Term, st.VotedFor, st.Log
	}
	n.resetTimer()
	go n.ticker()
	go n.applier()
	return n
}

// Start proposes a command. It returns the index the command will have if it commits, the current
// term, and whether this node is the leader. Commitment is reported on the apply channel.
func (n *Node) Start(cmd []byte) (index, term int, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != Leader || n.dead {
		return 0, n.term, false
	}
	n.log = append(n.log, Entry{Term: n.term, Command: cmd})
	n.store.SaveLog(len(n.log)-1, n.log[len(n.log)-1:])
	n.matchIndex[n.id] = len(n.log) - 1
	go n.broadcast()
	return len(n.log) - 1, n.term, true
}

// State reports the current term, role and the leader this node knows of (-1 if none).
func (n *Node) State() (term int, role Role, leader int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.term, n.role, n.leader
}

// Stop halts the node's goroutines. Its storage is left as is, so a new node can restart from it.
func (n *Node) Stop() {
	n.mu.Lock()
	n.dead = true
	n.applyCond.Broadcast()
	n.mu.Unlock()
}

// saveVote stores the term and vote; the log is saved incrementally where it changes.
func (n *Node) saveVote() { n.store.SaveVote(n.term, n.votedFor) }

func (n *Node) resetTimer() {
	n.lastContact = time.Now()
	span := n.cfg.ElectionMax - n.cfg.ElectionMin
	n.timeout = n.cfg.ElectionMin + time.Duration(rand.Int63n(int64(span)+1))
}

func (n *Node) lastLog() (index, term int) {
	return len(n.log) - 1, n.log[len(n.log)-1].Term
}

// becomeFollower is called with the lock held whenever a higher term is seen.
func (n *Node) becomeFollower(term int) {
	n.role = Follower
	if term > n.term {
		n.term, n.votedFor = term, -1
		n.saveVote()
	}
}

func (n *Node) ticker() {
	for {
		time.Sleep(10 * time.Millisecond)
		n.mu.Lock()
		if n.dead {
			n.mu.Unlock()
			return
		}
		role, expired := n.role, time.Since(n.lastContact) > n.timeout
		n.mu.Unlock()
		if role != Leader && expired {
			n.election()
		}
	}
}

// ---- Leader election ----

type VoteArgs struct{ Term, Candidate, LastLogIndex, LastLogTerm int }
type VoteReply struct {
	Term    int
	Granted bool
}

func (n *Node) election() {
	n.mu.Lock()
	n.role, n.leader = Candidate, -1
	n.term++
	n.votedFor = n.id
	n.saveVote()
	n.resetTimer()
	li, lt := n.lastLog()
	args := VoteArgs{Term: n.term, Candidate: n.id, LastLogIndex: li, LastLogTerm: lt}
	term := n.term
	n.mu.Unlock()

	votes := 1
	for _, p := range n.peers {
		go func(p int) {
			var r VoteReply
			if !n.net.Call(p, "RequestVote", &args, &r) {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if r.Term > n.term {
				n.becomeFollower(r.Term)
				return
			}
			if n.role != Candidate || n.term != term || !r.Granted {
				return
			}
			votes++
			if votes*2 > len(n.peers)+1 {
				n.becomeLeader()
			}
		}(p)
	}
}

func (n *Node) becomeLeader() {
	n.role, n.leader = Leader, n.id
	n.nextIndex, n.matchIndex = map[int]int{}, map[int]int{n.id: len(n.log) - 1}
	for _, p := range n.peers {
		n.nextIndex[p] = len(n.log)
		n.matchIndex[p] = 0
	}
	go n.heartbeats(n.term)
}

// RequestVote handles a candidate's request (Raft figure 2).
func (n *Node) RequestVote(a *VoteArgs, r *VoteReply) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if a.Term > n.term {
		n.becomeFollower(a.Term)
	}
	r.Term = n.term
	li, lt := n.lastLog()
	upToDate := a.LastLogTerm > lt || (a.LastLogTerm == lt && a.LastLogIndex >= li)
	if a.Term == n.term && (n.votedFor == -1 || n.votedFor == a.Candidate) && upToDate {
		n.votedFor = a.Candidate
		n.saveVote()
		n.resetTimer()
		r.Granted = true
	}
}

// ---- Log replication ----

type AppendArgs struct {
	Term, Leader, PrevLogIndex, PrevLogTerm, LeaderCommit int
	Entries                                               []Entry
}
type AppendReply struct {
	Term    int
	Success bool
	// On a mismatch, where the leader should retry from: the first index of the conflicting term,
	// or the follower's log length when its log is too short (the "fast backup" optimisation).
	ConflictIndex int
}

func (n *Node) heartbeats(term int) {
	for {
		n.mu.Lock()
		if n.dead || n.role != Leader || n.term != term {
			n.mu.Unlock()
			return
		}
		n.mu.Unlock()
		n.broadcast()
		time.Sleep(n.cfg.Heartbeat)
	}
}

func (n *Node) broadcast() {
	for _, p := range n.peers {
		go n.replicate(p)
	}
}

func (n *Node) replicate(p int) {
	n.mu.Lock()
	if n.role != Leader || n.dead {
		n.mu.Unlock()
		return
	}
	next := n.nextIndex[p]
	args := AppendArgs{Term: n.term, Leader: n.id, PrevLogIndex: next - 1, PrevLogTerm: n.log[next-1].Term,
		LeaderCommit: n.commitIndex, Entries: append([]Entry(nil), n.log[next:]...)}
	n.mu.Unlock()

	var r AppendReply
	if !n.net.Call(p, "AppendEntries", &args, &r) {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if r.Term > n.term {
		n.becomeFollower(r.Term)
		return
	}
	if n.role != Leader || n.term != args.Term {
		return // a stale reply
	}
	if r.Success {
		match := args.PrevLogIndex + len(args.Entries)
		if match > n.matchIndex[p] {
			n.matchIndex[p] = match
		}
		n.nextIndex[p] = n.matchIndex[p] + 1
		n.advanceCommit()
	} else if r.ConflictIndex > 0 {
		n.nextIndex[p] = r.ConflictIndex
	}
}

// advanceCommit commits the highest index stored on a majority whose entry is from the current term
// (Raft section 5.4.2: entries from earlier terms are committed only indirectly).
func (n *Node) advanceCommit() {
	for i := len(n.log) - 1; i > n.commitIndex; i-- {
		if n.log[i].Term != n.term {
			break
		}
		count := 0
		for _, m := range n.matchIndex {
			if m >= i {
				count++
			}
		}
		if count*2 > len(n.peers)+1 {
			n.commitIndex = i
			n.applyCond.Broadcast()
			return
		}
	}
}

// AppendEntries handles replication and heartbeats from the leader (Raft figure 2).
func (n *Node) AppendEntries(a *AppendArgs, r *AppendReply) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if a.Term > n.term || (a.Term == n.term && n.role != Follower) {
		n.becomeFollower(a.Term)
	}
	r.Term = n.term
	if a.Term < n.term {
		return
	}
	n.leader = a.Leader
	n.resetTimer()
	if a.PrevLogIndex >= len(n.log) {
		r.ConflictIndex = len(n.log)
		return
	}
	if n.log[a.PrevLogIndex].Term != a.PrevLogTerm {
		t := n.log[a.PrevLogIndex].Term
		i := a.PrevLogIndex
		for i > 1 && n.log[i-1].Term == t {
			i--
		}
		r.ConflictIndex = i
		return
	}
	// Append, truncating only at a real conflict, so a delayed, shorter AppendEntries never drops
	// entries the follower already has.
	for j, e := range a.Entries {
		i := a.PrevLogIndex + 1 + j
		if i < len(n.log) && n.log[i].Term == e.Term {
			continue
		}
		n.log = append(n.log[:i], a.Entries[j:]...)
		n.store.SaveLog(i, a.Entries[j:])
		break
	}
	if a.LeaderCommit > n.commitIndex {
		last := a.PrevLogIndex + len(a.Entries)
		n.commitIndex = min(a.LeaderCommit, last)
		n.applyCond.Broadcast()
	}
	r.Success = true
}

func (n *Node) applier() {
	n.mu.Lock()
	defer n.mu.Unlock()
	for {
		for !n.dead && n.lastApplied >= n.commitIndex {
			n.applyCond.Wait()
		}
		if n.dead {
			return
		}
		n.lastApplied++
		e := n.log[n.lastApplied]
		msg := Applied{Index: n.lastApplied, Term: e.Term, Command: e.Command}
		n.mu.Unlock()
		n.apply <- msg
		n.mu.Lock()
	}
}
