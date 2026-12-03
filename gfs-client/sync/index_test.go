package sync

import (
	"os"
	"path/filepath"
	"testing"
)

func TestIndexRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "index.json")
	idx, err := LoadIndex(path, "dev-1")
	if err != nil {
		t.Fatal(err)
	}
	idx.Put(&FileState{RemotePath: "/sync/a.txt", LocalHash: "abc", Dirty: true})
	idx.SetCursor(42)
	if err := idx.Save(); err != nil {
		t.Fatal(err)
	}
	idx2, err := LoadIndex(path, "dev-1")
	if err != nil {
		t.Fatal(err)
	}
	if idx2.GetCursor() != 42 {
		t.Fatalf("cursor=%d", idx2.GetCursor())
	}
	st := idx2.Get("/sync/a.txt")
	if st == nil || st.LocalHash != "abc" || !st.Dirty {
		t.Fatalf("state=%+v", st)
	}
	_ = os.Remove(path)
}

func TestQueueEnqueue(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "q.json")
	q, err := LoadQueue(path)
	if err != nil {
		t.Fatal(err)
	}
	q.Enqueue(PendingOp{Op: "put", RemotePath: "/sync/x"})
	if err := q.Save(); err != nil {
		t.Fatal(err)
	}
	q2, err := LoadQueue(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(q2.Snapshot()) != 1 {
		t.Fatalf("ops=%v", q2.Snapshot())
	}
}
