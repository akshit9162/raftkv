package raft

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// State is what Raft must keep across a crash: the current term, the vote cast in it, and the log.
type State struct {
	Term     int
	VotedFor int
	Log      []Entry
}

// Storage keeps a node's persistent state. Both methods must be durable before they return.
type Storage interface {
	// SaveVote stores the current term and vote.
	SaveVote(term, votedFor int)
	// SaveLog makes the stored log equal to log[:from] (already stored) followed by entries.
	SaveLog(from int, entries []Entry)
	Load() (State, bool)
}

// MemStorage keeps state in memory; tests use it to simulate a crash and restart.
type MemStorage struct {
	mu    sync.Mutex
	saved bool
	state State
}

func (m *MemStorage) SaveVote(term, votedFor int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state.Term, m.state.VotedFor, m.saved = term, votedFor, true
}

func (m *MemStorage) SaveLog(from int, entries []Entry) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.state.Log) == 0 {
		m.state.Log = []Entry{{}}
	}
	m.state.Log = append(append([]Entry(nil), m.state.Log[:from]...), entries...)
	m.saved = true
}

func (m *MemStorage) Load() (State, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.saved {
		return State{}, false
	}
	s := State{Term: m.state.Term, VotedFor: m.state.VotedFor, Log: append([]Entry(nil), m.state.Log...)}
	if len(s.Log) == 0 {
		s.Log = []Entry{{}}
	}
	return s, true
}

// FileStorage keeps the term and vote in a small file replaced atomically (write temp, fsync,
// rename), and the log in an append-only file of length-prefixed records. Appending costs one
// write and one fsync for the whole batch; a conflict truncates the file at the first replaced
// entry. A torn record at the end (crash mid-append) is ignored on load: it was never acknowledged.
type FileStorage struct {
	Dir     string
	mu      sync.Mutex
	f       *os.File
	offsets []int64 // offsets[i] = byte offset where entry i+1 starts; len = stored entries + 1
}

func NewFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, "log"), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	return &FileStorage{Dir: dir, f: f}, nil
}

func (s *FileStorage) SaveVote(term, votedFor int) {
	var buf bytes.Buffer
	binary.Write(&buf, binary.LittleEndian, [2]int64{int64(term), int64(votedFor)})
	tmp := filepath.Join(s.Dir, "vote.tmp")
	must(os.WriteFile(tmp, buf.Bytes(), 0o644))
	fh, err := os.Open(tmp)
	must(err)
	must(fh.Sync())
	fh.Close()
	must(os.Rename(tmp, filepath.Join(s.Dir, "vote")))
	syncDir(s.Dir)
}

func (s *FileStorage) SaveLog(from int, entries []Entry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.offsets == nil {
		s.offsets = []int64{0}
	}
	if from < len(s.offsets) { // drop stored entries from index `from` on
		must(s.f.Truncate(s.offsets[from-1]))
		s.offsets = s.offsets[:from]
	}
	end := s.offsets[len(s.offsets)-1]
	var buf bytes.Buffer
	for _, e := range entries {
		var rec bytes.Buffer
		must(gob.NewEncoder(&rec).Encode(e))
		binary.Write(&buf, binary.LittleEndian, uint32(rec.Len()))
		buf.Write(rec.Bytes())
		end += int64(4 + rec.Len())
		s.offsets = append(s.offsets, end)
	}
	_, err := s.f.WriteAt(buf.Bytes(), s.offsets[len(s.offsets)-1-len(entries)])
	must(err)
	must(s.f.Sync())
}

func (s *FileStorage) Load() (State, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := State{VotedFor: -1, Log: []Entry{{}}}
	found := false
	if b, err := os.ReadFile(filepath.Join(s.Dir, "vote")); err == nil && len(b) == 16 {
		st.Term = int(int64(binary.LittleEndian.Uint64(b[:8])))
		st.VotedFor = int(int64(binary.LittleEndian.Uint64(b[8:])))
		found = true
	}
	s.offsets = []int64{0}
	data, err := io.ReadAll(io.NewSectionReader(s.f, 0, 1<<40))
	must(err)
	for pos := 0; pos+4 <= len(data); {
		n := int(binary.LittleEndian.Uint32(data[pos:]))
		if pos+4+n > len(data) {
			break // torn final record
		}
		var e Entry
		if gob.NewDecoder(bytes.NewReader(data[pos+4:pos+4+n])).Decode(&e) != nil {
			break
		}
		st.Log = append(st.Log, e)
		pos += 4 + n
		s.offsets = append(s.offsets, int64(pos))
		found = true
	}
	must(s.f.Truncate(s.offsets[len(s.offsets)-1])) // drop a torn tail so later appends start clean
	return st, found
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		d.Sync()
		d.Close()
	}
}
