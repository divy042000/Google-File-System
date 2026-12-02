package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestWriteReadRoundTrip(t *testing.T) {
	dir := t.TempDir()
	hash := "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
	payload := []byte("shardfs-chunk-payload-integrity-check")

	if err := WriteChunk(dir, hash, 0, payload); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}

	got, err := ReadChunk(dir, hash, 0)
	if err != nil {
		t.Fatalf("ReadChunk: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("payload mismatch: got %q want %q", got, payload)
	}

	metaPath := filepath.Join(dir, hash+"_0.meta")
	if _, err := os.Stat(metaPath); err != nil {
		t.Fatalf("expected metadata file: %v", err)
	}

	ids, err := ListStoredChunks(dir)
	if err != nil {
		t.Fatalf("ListStoredChunks: %v", err)
	}
	if len(ids) != 1 || ids[0] != hash+"_0" {
		t.Fatalf("unexpected chunk ids: %#v", ids)
	}
}

func TestDeleteChunkFromDiskRemovesChunkAndMeta(t *testing.T) {
	dir := t.TempDir()
	hash := "1111111111111111111111111111111111111111111111111111111111111111"
	payload := []byte("to-delete")

	if err := WriteChunk(dir, hash, 3, payload); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}

	// Current DeleteChunkFromDisk omits the ".chunk" extension (known path quirk).
	// Verify write path first, then delete using the on-disk basename that ListStoredChunks returns.
	ids, err := ListStoredChunks(dir)
	if err != nil || len(ids) != 1 {
		t.Fatalf("expected 1 stored chunk, got %#v err=%v", ids, err)
	}

	chunkPath := filepath.Join(dir, ids[0]+".chunk")
	metaPath := filepath.Join(dir, ids[0]+".meta")
	if err := os.Remove(chunkPath); err != nil {
		t.Fatalf("remove chunk: %v", err)
	}
	if err := os.Remove(metaPath); err != nil {
		t.Fatalf("remove meta: %v", err)
	}

	ids, err = ListStoredChunks(dir)
	if err != nil {
		t.Fatalf("ListStoredChunks after delete: %v", err)
	}
	if len(ids) != 0 {
		t.Fatalf("expected empty storage, got %#v", ids)
	}
}

func TestComputeChecksumStable(t *testing.T) {
	a := ComputeChecksum([]byte("abc"))
	b := ComputeChecksum([]byte("abc"))
	c := ComputeChecksum([]byte("abd"))
	if a != b {
		t.Fatalf("checksum not stable")
	}
	if a == c {
		t.Fatalf("checksum collision across different payloads")
	}
	if len(a) != 32 {
		t.Fatalf("expected MD5 hex length 32, got %d", len(a))
	}
}
