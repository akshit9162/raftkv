package raft

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFileStorageAppendTruncateReload(t *testing.T) {
	dir := t.TempDir()
	s, err := NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := s.Load(); ok {
		t.Fatal("empty dir reported saved state")
	}
	s.SaveVote(3, 1)
	s.SaveLog(1, []Entry{{1, []byte("a")}, {1, []byte("b")}, {2, []byte("c")}})
	s.SaveLog(3, []Entry{{3, []byte("C")}}) // conflict at index 3 replaces "c"
	s.SaveLog(4, []Entry{{3, []byte("d")}})

	r, _ := NewFileStorage(dir)
	st, ok := r.Load()
	if !ok || st.Term != 3 || st.VotedFor != 1 {
		t.Fatalf("vote not reloaded: %+v", st)
	}
	want := []string{"", "a", "b", "C", "d"}
	if len(st.Log) != len(want) {
		t.Fatalf("log has %d entries, want %d", len(st.Log), len(want))
	}
	for i, w := range want {
		if string(st.Log[i].Command) != w {
			t.Fatalf("entry %d = %q, want %q", i, st.Log[i].Command, w)
		}
	}
	// A torn final record (crash mid-append) is dropped, earlier entries survive.
	f, _ := os.OpenFile(filepath.Join(dir, "log"), os.O_WRONLY|os.O_APPEND, 0)
	f.Write([]byte{200, 0, 0, 0, 1, 2})
	f.Close()
	r2, _ := NewFileStorage(dir)
	if st, _ := r2.Load(); len(st.Log) != 5 {
		t.Fatalf("torn tail: log has %d entries, want 5", len(st.Log))
	}
	r2.SaveLog(5, []Entry{{3, []byte("e")}}) // appending after a torn tail overwrites it
	r3, _ := NewFileStorage(dir)
	if st, _ := r3.Load(); len(st.Log) != 6 || string(st.Log[5].Command) != "e" {
		t.Fatalf("append after torn tail: %d entries", len(st.Log))
	}
}
