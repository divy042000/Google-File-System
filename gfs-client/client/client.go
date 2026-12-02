package client

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "gfs-client/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

const (
	// MaxGRPCChunkMsgSize accommodates up to 256 MiB CDC chunks plus protobuf framing.
	MaxGRPCChunkMsgSize = 268 * 1024 * 1024

	// streamFrameSize is the gRPC client-stream frame size used during UploadChunk.
	streamFrameSize = 1024 * 1024 // 1 MiB

	defaultChunkRPCTimeout = 120 * time.Second
)

func chunkRPCTimeout() time.Duration {
	if raw := strings.TrimSpace(os.Getenv("SHARDFS_CHUNK_RPC_TIMEOUT_SEC")); raw != "" {
		if sec, err := strconv.Atoi(raw); err == nil && sec > 0 {
			return time.Duration(sec) * time.Second
		}
	}
	return defaultChunkRPCTimeout
}

func dialChunkServer(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient(
		addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(MaxGRPCChunkMsgSize),
			grpc.MaxCallSendMsgSize(MaxGRPCChunkMsgSize),
		),
	)
}

type Client struct {
	mu         sync.Mutex
	masterConn *grpc.ClientConn
	master     pb.MasterServiceClient
	masterAddr string
	seeds      []string

	chunkMu    sync.Mutex
	chunkConns map[string]*grpc.ClientConn
}

func parseMasterSeeds(masterAddr string) []string {
	seen := map[string]bool{}
	var seeds []string
	add := func(s string) {
		s = strings.TrimSpace(s)
		if s == "" || seen[s] {
			return
		}
		seen[s] = true
		seeds = append(seeds, s)
	}
	if extra := os.Getenv("MASTER_SEEDS"); extra != "" {
		for _, p := range strings.Split(extra, ",") {
			add(p)
		}
	}
	add(masterAddr)
	add("master_server_container:50052")
	add("master_standby_container:50052")
	return seeds
}

func dialMaster(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient(
		addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(MaxGRPCChunkMsgSize),
			grpc.MaxCallSendMsgSize(MaxGRPCChunkMsgSize),
		),
	)
}

// NewDataClient is a chunk-only client. Control-plane calls go through the API gateway.
func NewDataClient() *Client {
	return &Client{chunkConns: map[string]*grpc.ClientConn{}}
}

func NewClient(masterAddr string) (*Client, error) {
	if masterAddr == "" {
		masterAddr = os.Getenv("MASTER_ADDRESS")
	}
	seeds := parseMasterSeeds(masterAddr)
	fmt.Printf("Discovering primary master from seeds %v\n", seeds)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	addr, conn, err := pb.DiscoverPrimary(ctx, dialMaster, seeds)
	if err != nil {
		fmt.Printf("Falling back to %s: %v\n", masterAddr, err)
		conn, err = dialMaster(masterAddr)
		if err != nil {
			return nil, fmt.Errorf("failed to connect to master server: %v", err)
		}
		addr = masterAddr
	}
	return &Client{
		masterConn: conn,
		master:     pb.NewMasterServiceClient(conn),
		masterAddr: addr,
		seeds:      seeds,
		chunkConns: map[string]*grpc.ClientConn{},
	}, nil
}

func (c *Client) rediscover(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	addr, conn, err := pb.DiscoverPrimary(ctx, dialMaster, c.seeds)
	if err != nil {
		return err
	}
	if c.masterConn != nil {
		c.masterConn.Close()
	}
	c.masterConn = conn
	c.master = pb.NewMasterServiceClient(conn)
	c.masterAddr = addr
	log.Printf("🔄 using primary master %s", addr)
	return nil
}

func (c *Client) Close() {
	c.mu.Lock()
	if c.masterConn != nil {
		c.masterConn.Close()
		c.masterConn = nil
	}
	c.mu.Unlock()

	c.chunkMu.Lock()
	conns := c.chunkConns
	c.chunkConns = map[string]*grpc.ClientConn{}
	c.chunkMu.Unlock()
	for _, conn := range conns {
		conn.Close()
	}
}

// chunkConn returns the shared connection for addr for the life of this client.
func (c *Client) chunkConn(addr string) (*grpc.ClientConn, error) {
	c.chunkMu.Lock()
	defer c.chunkMu.Unlock()
	if c.chunkConns == nil {
		c.chunkConns = map[string]*grpc.ClientConn{}
	}
	if conn, ok := c.chunkConns[addr]; ok {
		return conn, nil
	}
	conn, err := dialChunkServer(addr)
	if err != nil {
		return nil, err
	}
	c.chunkConns[addr] = conn
	return conn, nil
}

func (c *Client) dropChunkConn(addr string) {
	c.chunkMu.Lock()
	conn := c.chunkConns[addr]
	delete(c.chunkConns, addr)
	c.chunkMu.Unlock()
	if conn != nil {
		conn.Close()
	}
}

func (c *Client) retryPrimary(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	addr := pb.PrimaryAddrFromError(err)
	if addr == "" && ctx.Err() == nil {
		if rerr := c.rediscover(ctx); rerr == nil {
			return true
		}
		return false
	}
	if addr != "" {
		if rerr := c.rediscover(ctx); rerr == nil {
			return true
		}
	}
	return false
}

func (c *Client) RegisterFile(ctx context.Context, req *pb.RegisterFileRequest) (*pb.RegisterFileResponse, error) {
	fmt.Printf("Registering file %s with master\n", req.FileName)
	c.mu.Lock()
	master := c.master
	c.mu.Unlock()
	resp, err := master.RegisterFile(ctx, req)
	if c.retryPrimary(ctx, err) {
		c.mu.Lock()
		master = c.master
		c.mu.Unlock()
		resp, err = master.RegisterFile(ctx, req)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to register file: %v", err)
	}
	if !resp.Success {
		return nil, fmt.Errorf("master rejected file registration: %s", resp.Message)
	}
	return resp, nil
}

func (c *Client) GetFileMetadata(ctx context.Context, fileName, clientID string) (*pb.GetFileMetadataResponse, error) {
	log.Printf("📞 Connecting to Master Server at %s for metadata of %s", c.masterAddr, fileName)
	req := &pb.GetFileMetadataRequest{
		FileName: fileName,
		ClientId: clientID,
	}
	c.mu.Lock()
	master := c.master
	c.mu.Unlock()
	resp, err := master.GetFileMetadata(ctx, req)
	if c.retryPrimary(ctx, err) {
		c.mu.Lock()
		master = c.master
		c.mu.Unlock()
		resp, err = master.GetFileMetadata(ctx, req)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get file metadata: %v", err)
	}
	if !resp.Success {
		return nil, fmt.Errorf("master responded with error: %s", resp.Message)
	}
	return resp, nil
}

func (c *Client) DeleteFile(ctx context.Context, req *pb.DeleteFileRequest) (*pb.DeleteFileResponse, error) {
	c.mu.Lock()
	master := c.master
	c.mu.Unlock()
	resp, err := master.DeleteFile(ctx, req)
	if c.retryPrimary(ctx, err) {
		c.mu.Lock()
		master = c.master
		c.mu.Unlock()
		resp, err = master.DeleteFile(ctx, req)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to delete file: %v", err)
	}
	return resp, nil
}

func (c *Client) AppendFile(ctx context.Context, req *pb.AppendFileRequest) (*pb.AppendFileResponse, error) {
	c.mu.Lock()
	master := c.master
	c.mu.Unlock()
	resp, err := master.AppendFile(ctx, req)
	if c.retryPrimary(ctx, err) {
		c.mu.Lock()
		master = c.master
		c.mu.Unlock()
		resp, err = master.AppendFile(ctx, req)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to append file: %v", err)
	}
	if !resp.Success {
		return nil, fmt.Errorf("server rejected append operation: %s", resp.Message)
	}
	return resp, nil
}

// UploadChunk uploads an in-memory chunk buffer to chunkServerAddr with retries.
func (c *Client) UploadChunk(
	FileId string,
	chunkServerAddr string,
	chunk_index int32,
	data []byte,
	follower1, follower2 string,
	chunkHash string,
	capability string,
	retries int,
) error {
	return c.uploadWithRetries(
		FileId,
		chunkServerAddr,
		chunk_index,
		follower1,
		follower2,
		chunkHash,
		capability,
		retries,
		func() (io.ReadCloser, int64, error) {
			return io.NopCloser(bytes.NewReader(data)), int64(len(data)), nil
		},
	)
}

// UploadChunkFromFile streams a [offset, offset+size) byte range directly from filePath
// in 1 MiB frames so multi-GB uploads do not buffer full 128 MiB chunks per worker in RAM.
func (c *Client) UploadChunkFromFile(
	fileID string,
	chunkServerAddr string,
	chunkIndex int32,
	filePath string,
	offset int64,
	size int64,
	follower1, follower2 string,
	chunkHash string,
	capability string,
	retries int,
) error {
	return c.uploadWithRetries(
		fileID,
		chunkServerAddr,
		chunkIndex,
		follower1,
		follower2,
		chunkHash,
		capability,
		retries,
		func() (io.ReadCloser, int64, error) {
			f, err := os.Open(filePath)
			if err != nil {
				return nil, 0, fmt.Errorf("open %q: %w", filePath, err)
			}
			sr := io.NewSectionReader(f, offset, size)
			return &fileSectionReadCloser{SectionReader: sr, file: f}, size, nil
		},
	)
}

type fileSectionReadCloser struct {
	*io.SectionReader
	file *os.File
}

func (f *fileSectionReadCloser) Close() error {
	return f.file.Close()
}

func (c *Client) uploadWithRetries(
	fileID string,
	chunkServerAddr string,
	chunkIndex int32,
	follower1, follower2 string,
	chunkHash string,
	capability string,
	retries int,
	openReader func() (io.ReadCloser, int64, error),
) error {
	if retries <= 0 {
		retries = 1
	}
	log.Printf("🔍 Starting upload for chunk %d (%s) to %s with up to %d attempts", chunkIndex, chunkHash, chunkServerAddr, retries)

	var lastErr error
	for attempt := 0; attempt < retries; attempt++ {
		rc, expectedSize, err := openReader()
		if err != nil {
			return fmt.Errorf("failed to open chunk %d source: %w", chunkIndex, err)
		}

		err = c.uploadReaderOnce(fileID, chunkHash, chunkIndex, chunkServerAddr, rc, expectedSize, follower1, follower2, capability)
		_ = rc.Close()
		if err == nil {
			log.Printf("✅ Chunk %d (%s) uploaded successfully to %s", chunkIndex, chunkHash, chunkServerAddr)
			return nil
		}

		log.Printf("⚠️ Attempt %d/%d failed for chunk %d (%s): %v", attempt+1, retries, chunkIndex, chunkHash, err)
		lastErr = err
		if attempt+1 < retries {
			time.Sleep(time.Duration(attempt+1) * time.Second)
		}
	}

	log.Printf("❌ All %d attempts failed for chunk %d (%s) to %s", retries, chunkIndex, chunkHash, chunkServerAddr)
	return fmt.Errorf("upload failed after %d attempts for chunk %d (%s): %w", retries, chunkIndex, chunkHash, lastErr)
}

func (c *Client) uploadReaderOnce(
	fileID string,
	chunkHash string,
	chunkIndex int32,
	chunkServerAddr string,
	r io.Reader,
	expectedSize int64,
	follower1, follower2, capability string,
) error {
	ctx, cancel := context.WithTimeout(context.Background(), chunkRPCTimeout())
	defer cancel()
	ctx = withCapability(ctx, capability, fileID)

	conn, err := c.chunkConn(chunkServerAddr)
	if err != nil {
		return fmt.Errorf("failed to connect to chunk server %s: %w", chunkServerAddr, err)
	}

	chunkClient := pb.NewChunkServiceClient(conn)
	stream, err := chunkClient.UploadChunk(ctx)
	if err != nil {
		c.dropChunkConn(chunkServerAddr)
		return fmt.Errorf("failed to open upload stream to %s: %w", chunkServerAddr, err)
	}

	buf := make([]byte, streamFrameSize)
	hasher := sha256.New()
	var sentBytes int64

	for {
		n, readErr := r.Read(buf)
		if n > 0 {
			part := buf[:n]
			_, _ = hasher.Write(part)
			sentBytes += int64(n)

			req := &pb.ChunkUploadRequest{
				FileId:     fileID,
				ChunkHash:  chunkHash,
				ChunkIndex: chunkIndex,
				Data:       part,
				Leader:     chunkServerAddr,
				Follower1:  follower1,
				Follower2:  follower2,
			}
			if sendErr := stream.Send(req); sendErr != nil {
				c.dropChunkConn(chunkServerAddr)
				return fmt.Errorf("failed to send chunk frame to %s: %w", chunkServerAddr, sendErr)
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return fmt.Errorf("failed reading local chunk %d payload: %w", chunkIndex, readErr)
		}
	}

	if expectedSize > 0 && sentBytes != expectedSize {
		return fmt.Errorf("chunk %d short read: expected %d bytes, read %d bytes", chunkIndex, expectedSize, sentBytes)
	}

	// Verify SHA-256 digest when a full SHA-256 hex digest is provided.
	if len(chunkHash) == sha256.Size*2 {
		actualHash := hex.EncodeToString(hasher.Sum(nil))
		if !strings.EqualFold(actualHash, chunkHash) {
			return fmt.Errorf("local chunk %d integrity mismatch: expected %s, got %s", chunkIndex, chunkHash, actualHash)
		}
	}

	resp, err := stream.CloseAndRecv()
	if err != nil {
		c.dropChunkConn(chunkServerAddr)
		return fmt.Errorf("failed to finalize upload stream on %s: %w", chunkServerAddr, err)
	}
	if !resp.Success {
		return fmt.Errorf("chunk upload rejected by %s: %s", chunkServerAddr, resp.Message)
	}

	return nil
}

// DownloadChunk downloads a chunk from chunkServerAddr with bounded retries.
func (c *Client) DownloadChunk(chunkServerAddr, chunkHash string, chunkIndex int32, retries int, capability, fileID string) ([]byte, error) {
	const maxRetries = 3
	chunkID := fmt.Sprintf("%s_%d", chunkHash, chunkIndex)
	for attempt := 0; attempt <= retries && attempt <= maxRetries; attempt++ {
		data, err := c.downloadChunkAttempt(chunkServerAddr, chunkHash, chunkIndex, capability, fileID)
		if err == nil {
			return data, nil
		}
		log.Printf("⚠️ Download attempt %d/%d failed for chunk %s from %s: %v", attempt+1, maxRetries, chunkID, chunkServerAddr, err)
		if attempt < retries && attempt < maxRetries {
			time.Sleep(time.Second * time.Duration(attempt+1))
		}
	}
	return nil, fmt.Errorf("failed to download chunk %s from %s after retries", chunkID, chunkServerAddr)
}

func (c *Client) downloadChunkAttempt(chunkServerAddr, chunkHash string, chunkIndex int32, capability, fileID string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), chunkRPCTimeout())
	defer cancel()
	ctx = withCapability(ctx, capability, fileID)

	conn, err := c.chunkConn(chunkServerAddr)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to chunk server %s: %w", chunkServerAddr, err)
	}

	chunkClient := pb.NewChunkServiceClient(conn)
	resp, err := chunkClient.DownloadChunk(ctx, &pb.DownloadRequest{
		ChunkHash:  chunkHash,
		ChunkIndex: chunkIndex,
	})
	if err != nil {
		c.dropChunkConn(chunkServerAddr)
		return nil, fmt.Errorf("gRPC error during DownloadChunk call: %w", err)
	}
	if !resp.Success {
		return nil, fmt.Errorf("chunk download failed: %s", resp.Message)
	}

	return resp.Data, nil
}

func withCapability(ctx context.Context, capability, fileID string) context.Context {
	var pairs []string
	if capability != "" {
		pairs = append(pairs, "authorization", "Bearer "+capability)
	}
	if fileID != "" {
		pairs = append(pairs, "x-file-id", fileID)
	}
	if len(pairs) == 0 {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, pairs...)
}
