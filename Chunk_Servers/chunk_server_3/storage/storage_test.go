package storage

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func randomBytes(size int, seed int64) []byte {
	buf := make([]byte, size)
	_, _ = rand.New(rand.NewSource(seed)).Read(buf)
	return buf
}

func TestWriteReadRoundTripSHA256Hash(t *testing.T) {
	dir := t.TempDir()
	data := randomBytes(3*1024*1024+17, 1)
	hash := sha256Hex(data)

	if err := WriteChunk(dir, hash, 0, data); err != nil {
		t.Fatalf("WriteChunk failed: %v", err)
	}

	got, err := ReadChunk(dir, hash, 0)
	if err != nil {
		t.Fatalf("ReadChunk failed: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("round-trip mismatch: got %d bytes, want %d", len(got), len(data))
	}
	if sha256Hex(got) != hash {
		t.Fatalf("payload no longer matches its SHA-256 chunk hash")
	}
}

func TestLargeCDCSizedChunkRoundTrip(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 20 MiB round trip in -short mode")
	}
	dir := t.TempDir()
	data := randomBytes(20*1024*1024, 2)
	hash := sha256Hex(data)

	if err := WriteChunk(dir, hash, 3, data); err != nil {
		t.Fatalf("WriteChunk failed: %v", err)
	}
	got, err := ReadChunk(dir, hash, 3)
	if err != nil {
		t.Fatalf("ReadChunk failed: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("large chunk round-trip mismatch")
	}
}

// Content-defined chunking can legitimately produce identical chunks at different
// positions in one file, so the same hash with different indices must never collide.
func TestSameHashDifferentIndexDoesNotCollide(t *testing.T) {
	dir := t.TempDir()
	data := randomBytes(4096, 3)
	hash := sha256Hex(data)

	if err := WriteChunk(dir, hash, 0, data); err != nil {
		t.Fatal(err)
	}
	if err := WriteChunk(dir, hash, 7, data); err != nil {
		t.Fatal(err)
	}

	ids, err := ListStoredChunks(dir)
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(ids)
	want := []string{hash + "_0", hash + "_7"}
	if len(ids) != 2 || ids[0] != want[0] || ids[1] != want[1] {
		t.Fatalf("ListStoredChunks = %v, want %v", ids, want)
	}
}

func TestMetadataChecksumIsWritten(t *testing.T) {
	dir := t.TempDir()
	data := randomBytes(1024, 4)
	hash := sha256Hex(data)

	if err := WriteChunk(dir, hash, 1, data); err != nil {
		t.Fatal(err)
	}

	raw, err := os.ReadFile(filepath.Join(dir, hash+"_1.meta"))
	if err != nil {
		t.Fatalf("meta file missing: %v", err)
	}
	var meta ChunkMetadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatalf("meta file is not valid JSON: %v", err)
	}
	if meta.Checksum != ComputeChecksum(data) {
		t.Fatalf("meta checksum = %q, want %q", meta.Checksum, ComputeChecksum(data))
	}
}

func TestReadMissingChunkFails(t *testing.T) {
	if _, err := ReadChunk(t.TempDir(), sha256Hex([]byte("nope")), 0); err == nil {
		t.Fatalf("expected error reading a chunk that was never written")
	}
}

func TestNoTemporaryFilesLeftAfterWrite(t *testing.T) {
	dir := t.TempDir()
	data := randomBytes(2048, 5)
	if err := WriteChunk(dir, sha256Hex(data), 0, data); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmp") || strings.HasSuffix(e.Name(), ".deleting") {
			t.Fatalf("leftover temporary file: %s", e.Name())
		}
	}
}

func TestListStoredChunksIgnoresMetaAndOtherFiles(t *testing.T) {
	dir := t.TempDir()
	data := randomBytes(512, 6)
	hash := sha256Hex(data)
	if err := WriteChunk(dir, hash, 0, data); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "unrelated.txt"), []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}

	ids, err := ListStoredChunks(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != 1 || ids[0] != hash+"_0" {
		t.Fatalf("ListStoredChunks = %v, want [%s_0]", ids, hash)
	}
}

// Regression test: DeleteChunkFromDisk used to look for "<hash>_<index>" without the
// ".chunk" extension, so it reported success while leaving the data on disk.
func TestDeleteChunkFromDiskActuallyRemovesFiles(t *testing.T) {
	dir := t.TempDir()
	data := randomBytes(8192, 7)
	hash := sha256Hex(data)

	if err := WriteChunk(dir, hash, 2, data); err != nil {
		t.Fatal(err)
	}
	chunkPath := filepath.Join(dir, hash+"_2.chunk")
	metaPath := filepath.Join(dir, hash+"_2.meta")
	for _, p := range []string{chunkPath, metaPath} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("expected %s to exist before delete: %v", p, err)
		}
	}

	if err := DeleteChunkFromDisk(hash, 2, dir); err != nil {
		t.Fatalf("DeleteChunkFromDisk failed: %v", err)
	}

	for _, p := range []string{chunkPath, metaPath} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("expected %s to be deleted, stat err = %v", p, err)
		}
	}
	if _, err := ReadChunk(dir, hash, 2); err == nil {
		t.Fatalf("ReadChunk succeeded after the chunk was deleted")
	}

	ids, err := ListStoredChunks(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != 0 {
		t.Fatalf("ListStoredChunks after delete = %v, want empty", ids)
	}
}

func TestDeleteOnlyRemovesTargetIndex(t *testing.T) {
	dir := t.TempDir()
	data := randomBytes(1024, 8)
	hash := sha256Hex(data)
	for _, idx := range []int32{0, 1} {
		if err := WriteChunk(dir, hash, idx, data); err != nil {
			t.Fatal(err)
		}
	}

	if err := DeleteChunkFromDisk(hash, 0, dir); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadChunk(dir, hash, 0); err == nil {
		t.Fatalf("chunk 0 should be gone")
	}
	got, err := ReadChunk(dir, hash, 1)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("chunk 1 must survive deleting chunk 0 (err=%v)", err)
	}
}

func TestDeleteMissingChunkIsNotAnError(t *testing.T) {
	if err := DeleteChunkFromDisk(sha256Hex([]byte("ghost")), 0, t.TempDir()); err != nil {
		t.Fatalf("deleting a missing chunk should be idempotent, got: %v", err)
	}
}

func TestHashWithSlashIsSanitizedConsistently(t *testing.T) {
	dir := t.TempDir()
	data := randomBytes(256, 9)
	const weird = "ab/cd"

	if err := WriteChunk(dir, weird, 0, data); err != nil {
		t.Fatal(err)
	}
	got, err := ReadChunk(dir, weird, 0)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("round trip with sanitized hash failed (err=%v)", err)
	}
	if err := DeleteChunkFromDisk(weird, 0, dir); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadChunk(dir, weird, 0); err == nil {
		t.Fatalf("sanitized-hash chunk should have been deleted")
	}
}
