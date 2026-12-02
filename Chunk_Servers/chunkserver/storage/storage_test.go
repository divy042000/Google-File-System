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

	chunkPath := filepath.Join(dir, hash+"_3.chunk")
	metaPath := filepath.Join(dir, hash+"_3.meta")
	for _, p := range []string{chunkPath, metaPath} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("expected %s to exist before delete: %v", p, err)
		}
	}

	if err := DeleteChunkFromDisk(hash, 3, dir); err != nil {
		t.Fatalf("DeleteChunkFromDisk failed: %v", err)
	}

	for _, p := range []string{chunkPath, metaPath} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("expected %s to be deleted, stat err = %v", p, err)
		}
	}

	ids, err := ListStoredChunks(dir)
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
