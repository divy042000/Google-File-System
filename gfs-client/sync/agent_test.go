package sync

import (
	"testing"

	"gfs-client/control"
)

func TestApplyRemoteBatchSkipsOverwriteDelete(t *testing.T) {
	a := &Agent{
		cfg:   Config{LocalRoot: t.TempDir(), RemotePrefix: "/sync", DeviceID: "dev-t"},
		index: &Index{Files: map[string]*FileState{}},
	}
	a.index.Put(&FileState{RemotePath: "/sync/a.txt", LocalHash: "x", RemoteHashes: []string{"h1"}, Dirty: false})

	changes := []control.SyncChange{
		{Seq: 1, Op: "delete", Path: "/sync/a.txt"},
		{Seq: 2, Op: "put", Path: "/sync/a.txt", Hashes: []string{"h1"}, Version: 2},
	}
	a.applyRemoteBatch(changes)
	st := a.index.Get("/sync/a.txt")
	if st == nil {
		t.Fatal("overwrite delete should not wipe index before put")
	}
	if st.RemoteVer != 2 {
		t.Fatalf("remote ver=%d", st.RemoteVer)
	}
}

func TestHashesEqual(t *testing.T) {
	if !hashesEqual([]string{"a", "b"}, []string{"a", "b"}) {
		t.Fatal("expected equal")
	}
	if hashesEqual([]string{"a"}, []string{"b"}) {
		t.Fatal("expected unequal")
	}
}
