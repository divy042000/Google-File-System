package session

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gfs-client/chunking"
	"gfs-client/control"
)

func TestWriteRegistersRemotePath(t *testing.T) {
	t.Setenv("ACCESS_TOKEN", "access-1")
	var gotName, gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		var body control.RegisterRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		gotName = body.FileName
		_ = json.NewEncoder(w).Encode(control.FileResult{
			FileID:     "file_1",
			Capability: "cap-w",
		})
	}))
	defer srv.Close()

	sess, err := Open(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	dir := t.TempDir()
	local := filepath.Join(dir, "local.bin")
	if err := os.WriteFile(local, []byte("hello shardfs"), 0600); err != nil {
		t.Fatal(err)
	}
	err = sess.Write(local, `\data\team-a\report.bin`, chunking.FixedConfig(64))
	if err == nil {
		t.Fatal("expected upload to fail without chunk assignments")
	}
	if gotName != "/data/team-a/report.bin" {
		t.Fatalf("registered name %q", gotName)
	}
	if err := sess.Write(local, `C:\Users\report.pdf`, chunking.FixedConfig(64)); err == nil {
		t.Fatal("local filesystem path was accepted as a remote path")
	}
	if gotAuth != "Bearer access-1" {
		t.Fatalf("authorization %q", gotAuth)
	}
}

func TestWriteInOrderKeepsASmallWindow(t *testing.T) {
	const count int32 = 6
	var cur, max int32
	var out bytes.Buffer
	written, err := writeInOrder(&out, count, 2, func(index int32) ([]byte, error) {
		n := atomic.AddInt32(&cur, 1)
		for {
			old := atomic.LoadInt32(&max)
			if n <= old || atomic.CompareAndSwapInt32(&max, old, n) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
		atomic.AddInt32(&cur, -1)
		return []byte{byte('a' + index)}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if written != int64(count) || out.String() != "abcdef" {
		t.Fatalf("wrote %d %q", written, out.String())
	}
	if atomic.LoadInt32(&max) > 2 {
		t.Fatalf("in-flight chunks %d exceeded the reorder window", max)
	}
}

func TestLeaseRenewsBeforeExpiry(t *testing.T) {
	var calls int32
	lease := newCapabilityLease(jwtWithExp(t, time.Now().Add(time.Minute)), "file_1", "/data/team-a/a", "write", func(fileID, fileName, op string) (string, error) {
		atomic.AddInt32(&calls, 1)
		if fileID != "file_1" || fileName != "/data/team-a/a" || op != "write" {
			t.Fatalf("renew args %s %s %s", fileID, fileName, op)
		}
		return jwtWithExp(t, time.Now().Add(10*time.Minute)), nil
	})
	first, err := lease.current()
	if err != nil || tokenExpiry(first).Sub(time.Now()) < 5*time.Minute {
		t.Fatalf("first %v err %v", tokenExpiry(first), err)
	}
	second, err := lease.current()
	if err != nil || second != first || atomic.LoadInt32(&calls) != 1 {
		t.Fatalf("second call renewed again: calls=%d", calls)
	}
}

func jwtWithExp(t *testing.T, exp time.Time) string {
	t.Helper()
	payload, err := json.Marshal(map[string]int64{"exp": exp.Unix()})
	if err != nil {
		t.Fatal(err)
	}
	return "hdr." + base64.RawURLEncoding.EncodeToString(payload) + ".sig"
}

func TestAppendPostsRemotePathNotLocalPath(t *testing.T) {
	t.Setenv("ACCESS_TOKEN", "access-1")

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	t.Setenv("MASTER_ADDRESS", ln.Addr().String())
	t.Setenv("MASTER_SEEDS", ln.Addr().String())

	var masterDials atomic.Int32
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			masterDials.Add(1)
			conn.Close()
		}
	}()

	var metaCalls atomic.Int32
	var appendCalls atomic.Int32
	var gotMeta atomic.Value
	var gotAppend atomic.Value
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/files":
			metaCalls.Add(1)
			gotMeta.Store(r.URL.Query().Get("name"))
			_ = json.NewEncoder(w).Encode(control.FileResult{
				FileID:      "file_1",
				TotalSize:   11,
				ChunkCount:  1,
				ChunkHashes: []string{"abc"},
				Capability:  "cap-r",
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/files/append":
			appendCalls.Add(1)
			var body control.AppendRequest
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode append: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			gotAppend.Store(body)
			_ = json.NewEncoder(w).Encode(control.FileResult{
				FileID:      "file_1",
				Capability:  "cap-w",
				Assignments: map[string]control.Assignment{},
			})
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			http.Error(w, "unexpected", http.StatusNotImplemented)
		}
	}))
	defer gw.Close()

	sess, err := Open(gw.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	dir := t.TempDir()
	local := filepath.Join(dir, "more.bin")
	if err := os.WriteFile(local, []byte("more-bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	empty := filepath.Join(dir, "empty.bin")
	if err := os.WriteFile(empty, nil, 0600); err != nil {
		t.Fatal(err)
	}

	if err := sess.Append("", local); err == nil {
		t.Fatal("empty remote path accepted")
	}
	if metaCalls.Load() != 0 || appendCalls.Load() != 0 || masterDials.Load() != 0 {
		t.Fatal("empty remote path contacted the gateway or master")
	}
	if err := sess.Append(`C:\Users\report.pdf`, local); err == nil {
		t.Fatal("local filesystem path was accepted as a remote path")
	}
	if metaCalls.Load() != 0 || appendCalls.Load() != 0 {
		t.Fatal("local remote path contacted the gateway")
	}
	if err := sess.Append(`/data/team-a/report.bin`, empty); err == nil {
		t.Fatal("empty new file was accepted")
	}
	if appendCalls.Load() != 0 {
		t.Fatal("empty new file posted an append")
	}

	err = sess.Append(`\data\team-a\report.bin`, local)
	if err == nil || !strings.Contains(err.Error(), "missing chunk assignment") {
		t.Fatalf("Append error = %v", err)
	}
	name, _ := gotMeta.Load().(string)
	if name != "/data/team-a/report.bin" {
		t.Fatalf("metadata name %q", name)
	}
	body, _ := gotAppend.Load().(control.AppendRequest)
	if body.FileName != "/data/team-a/report.bin" {
		t.Fatalf("append file_name %q", body.FileName)
	}
	if body.FileName == local || strings.Contains(body.FileName, "more.bin") {
		t.Fatalf("append used the local path %q", body.FileName)
	}
	if body.ChunkCount < 1 || int(body.ChunkCount) != len(body.ChunkSizes) || len(body.ChunkHashes) != len(body.ChunkSizes) {
		t.Fatalf("append chunks %#v", body)
	}
	if metaCalls.Load() != 1 || appendCalls.Load() != 1 {
		t.Fatalf("metadata=%d append=%d", metaCalls.Load(), appendCalls.Load())
	}
	time.Sleep(200 * time.Millisecond)
	if masterDials.Load() != 0 {
		t.Fatalf("dialed master %d times", masterDials.Load())
	}
}

func TestAlignNewChunksKeepsLocalOffsets(t *testing.T) {
	desc := []chunking.Descriptor{{Index: 0, Offset: 0, Size: 4}, {Index: 1, Offset: 4, Size: 6}}
	out := alignNewChunks(desc, map[int]placedChunk{
		5: {index: 5, hash: "a"},
		6: {index: 6, hash: "b"},
	})
	if out[0].Index != 5 || out[1].Index != 6 || out[0].Offset != 0 || out[1].Offset != 4 {
		t.Fatalf("aligned %#v", out)
	}
	same := alignNewChunks(desc, map[int]placedChunk{0: {index: 0}})
	if same[0].Index != 0 || same[1].Index != 1 {
		t.Fatalf("zero-based %#v", same)
	}
}

func TestOpenRequiresGatewayAndToken(t *testing.T) {
	t.Setenv("ACCESS_TOKEN", "")
	if _, err := Open(""); err == nil {
		t.Fatal("empty gateway was accepted")
	}
	if _, err := Open("http://gateway"); err == nil {
		t.Fatal("missing token was accepted")
	}
}

func TestReadAndDeleteRequireRemotePath(t *testing.T) {
	t.Setenv("ACCESS_TOKEN", "access-1")
	sess, err := Open("http://gateway.invalid")
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	if err := sess.Read("", "out"); err == nil {
		t.Fatal("empty read path accepted")
	}
	if err := sess.Delete(""); err == nil {
		t.Fatal("empty delete path accepted")
	}
	if err := sess.Write("missing", "", chunking.FixedConfig(64)); err == nil {
		t.Fatal("empty remote path accepted")
	}
}
