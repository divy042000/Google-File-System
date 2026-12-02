package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "chunk_server_2/proto"
	"chunk_server_2/storage"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const testSelfAddr = "test-node:50053"

func testBytes(size int, seed int64) []byte {
	buf := make([]byte, size)
	_, _ = rand.New(rand.NewSource(seed)).Read(buf)
	return buf
}

func testHash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// newTestChunkServer builds a ChunkServer without a heartbeat manager (which would block
// forever dialing a master) but with the real worker pool and storage layer.
func newTestChunkServer(t *testing.T) (*ChunkServer, string) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("STORAGE_PATH", dir)

	cs := &ChunkServer{
		serverID:    "test-node",
		storagePath: dir,
		selfAddress: testSelfAddr,
		chunkTable:  make(map[string][]string),
	}
	cs.replicationManager = NewReplicationManager(cs)
	cs.workerPool = NewWorkerPool(2, 16, cs.replicationManager)
	t.Cleanup(cs.workerPool.Shutdown)
	return cs, dir
}

// startTestGRPC serves cs over a real TCP listener using the production server options
// and returns a client whose call limits match the production gfs-client.
func startTestGRPC(t *testing.T, cs *ChunkServer) pb.ChunkServiceClient {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	srv := newGRPCServer()
	pb.RegisterChunkServiceServer(srv, cs)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.Dial(
		lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(maxGRPCMsgSize),
			grpc.MaxCallSendMsgSize(maxGRPCMsgSize),
		),
	)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return pb.NewChunkServiceClient(conn)
}

func uploadViaStream(t *testing.T, client pb.ChunkServiceClient, fileID, hash string, index int32, data []byte, frame int) *pb.ChunkUploadResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	stream, err := client.UploadChunk(ctx)
	if err != nil {
		t.Fatalf("UploadChunk open failed: %v", err)
	}
	for off := 0; off < len(data); off += frame {
		end := off + frame
		if end > len(data) {
			end = len(data)
		}
		if err := stream.Send(&pb.ChunkUploadRequest{
			FileId:     fileID,
			ChunkHash:  hash,
			ChunkIndex: index,
			Data:       data[off:end],
			Leader:     testSelfAddr,
		}); err != nil {
			t.Fatalf("stream send failed at offset %d: %v", off, err)
		}
	}
	resp, err := stream.CloseAndRecv()
	if err != nil {
		t.Fatalf("CloseAndRecv failed: %v", err)
	}
	return resp
}

func TestUploadDownloadDeleteLifecycle(t *testing.T) {
	cs, dir := newTestChunkServer(t)
	client := startTestGRPC(t, cs)

	data := testBytes(2*1024*1024+123, 1)
	hash := testHash(data)

	resp := uploadViaStream(t, client, "file-1", hash, 0, data, 1024*1024)
	if !resp.Success {
		t.Fatalf("upload rejected: %s", resp.Message)
	}
	if _, err := os.Stat(filepath.Join(dir, hash+"_0.chunk")); err != nil {
		t.Fatalf("chunk file not on disk after upload: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dl, err := client.DownloadChunk(ctx, &pb.DownloadRequest{ChunkHash: hash, ChunkIndex: 0})
	if err != nil || !dl.Success {
		t.Fatalf("download failed: err=%v resp=%+v", err, dl)
	}
	if !bytes.Equal(dl.Data, data) {
		t.Fatalf("downloaded bytes differ from uploaded bytes")
	}
	if testHash(dl.Data) != hash {
		t.Fatalf("downloaded payload fails SHA-256 verification")
	}

	del, err := client.DeleteChunk(ctx, &pb.DeleteChunkRequest{ChunkId: hash + "_0"})
	if err != nil || !del.Success {
		t.Fatalf("delete failed: err=%v resp=%+v", err, del)
	}
	if _, err := os.Stat(filepath.Join(dir, hash+"_0.chunk")); !os.IsNotExist(err) {
		t.Fatalf("chunk file must be gone after DeleteChunk, stat err = %v", err)
	}

	after, err := client.DownloadChunk(ctx, &pb.DownloadRequest{ChunkHash: hash, ChunkIndex: 0})
	if err != nil {
		t.Fatalf("unexpected transport error: %v", err)
	}
	if after.Success {
		t.Fatalf("download of a deleted chunk must report failure")
	}
}

// Content-defined chunks can repeat inside one file, so two indices may share a hash.
func TestSameHashAtTwoIndicesStoredIndependently(t *testing.T) {
	cs, _ := newTestChunkServer(t)
	client := startTestGRPC(t, cs)

	data := testBytes(300*1024, 2)
	hash := testHash(data)

	for _, idx := range []int32{0, 4} {
		if resp := uploadViaStream(t, client, "file-dup", hash, idx, data, 128*1024); !resp.Success {
			t.Fatalf("upload idx=%d rejected: %s", idx, resp.Message)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if del, err := client.DeleteChunk(ctx, &pb.DeleteChunkRequest{ChunkId: hash + "_0"}); err != nil || !del.Success {
		t.Fatalf("delete idx=0 failed: err=%v resp=%+v", err, del)
	}
	dl, err := client.DownloadChunk(ctx, &pb.DownloadRequest{ChunkHash: hash, ChunkIndex: 4})
	if err != nil || !dl.Success || !bytes.Equal(dl.Data, data) {
		t.Fatalf("idx=4 must survive deleting idx=0 (err=%v)", err)
	}
}

func TestDeleteChunkRejectsMalformedID(t *testing.T) {
	cs, _ := newTestChunkServer(t)
	resp, err := cs.DeleteChunk(context.Background(), &pb.DeleteChunkRequest{ChunkId: "no-underscore-or-index"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.Success {
		t.Fatalf("malformed chunk id must be rejected")
	}
}

func TestDownloadMissingChunkReportsFailure(t *testing.T) {
	cs, _ := newTestChunkServer(t)
	resp, err := cs.DownloadChunk(context.Background(), &pb.DownloadRequest{ChunkHash: testHash([]byte("absent")), ChunkIndex: 0})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.Success {
		t.Fatalf("download of a missing chunk must report failure")
	}
}

// SendChunk is the follower side of chain replication. With this node as the last (or only)
// follower it must store the data and end the chain without dialing anyone.
func TestSendChunkStoresDataAndEndsChain(t *testing.T) {
	cs, dir := newTestChunkServer(t)

	data := testBytes(512*1024, 3)
	hash := testHash(data)

	resp, err := cs.SendChunk(context.Background(), &pb.ReplicationRequest{
		FileId:     "file-repl",
		ChunkHash:  hash,
		ChunkIndex: 2,
		Data:       data,
		Followers:  []string{testSelfAddr},
	})
	if err != nil || !resp.Success {
		t.Fatalf("SendChunk failed: err=%v resp=%+v", err, resp)
	}
	if !resp.StatusMap[testSelfAddr] {
		t.Fatalf("status map must report this node as successful: %+v", resp.StatusMap)
	}

	got, err := storage.ReadChunk(dir, hash, 2)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("replicated chunk not stored correctly (err=%v)", err)
	}
}

// Regression guard for the raised gRPC limits: payloads above gRPC's 4 MiB default must
// pass through unary SendChunk (server receive side) and DownloadChunk (client receive side).
func TestPayloadsAboveDefault4MiBLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping large payload test in -short mode")
	}
	cs, _ := newTestChunkServer(t)
	client := startTestGRPC(t, cs)

	data := testBytes(9*1024*1024, 4)
	hash := testHash(data)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	send, err := client.SendChunk(ctx, &pb.ReplicationRequest{
		FileId:     "file-big",
		ChunkHash:  hash,
		ChunkIndex: 0,
		Data:       data,
		Followers:  []string{testSelfAddr},
	})
	if err != nil || !send.Success {
		t.Fatalf("9 MiB unary SendChunk failed: err=%v resp=%+v", err, send)
	}

	dl, err := client.DownloadChunk(ctx, &pb.DownloadRequest{ChunkHash: hash, ChunkIndex: 0})
	if err != nil || !dl.Success {
		t.Fatalf("9 MiB unary DownloadChunk failed: err=%v resp=%+v", err, dl)
	}
	if !bytes.Equal(dl.Data, data) {
		t.Fatalf("9 MiB payload corrupted in transit")
	}
}

func TestFindIndex(t *testing.T) {
	list := []string{"a:1", "b:2", "c:3"}
	cases := map[string]int{"a:1": 0, "c:3": 2, "z:9": -1}
	for target, want := range cases {
		if got := findIndex(list, target); got != want {
			t.Errorf("findIndex(%q) = %d, want %d", target, got, want)
		}
	}
}
