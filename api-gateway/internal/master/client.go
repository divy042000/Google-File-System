package master

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"api-gateway/masterpb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Client struct {
	mu         sync.Mutex
	conn       *grpc.ClientConn
	rpc        masterpb.MasterServiceClient
	addr       string
	seeds      []string
	dial       func(string) (*grpc.ClientConn, error)
	discoverFn func(context.Context, func(string) (*grpc.ClientConn, error), []string) (string, *grpc.ClientConn, error)
}

func defaultDial(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
}

// DialPrimary discovers the lease holder among seeds and dials that address.
// MASTER_ADDRESS remains a valid one-seed list when MASTER_SEEDS is unset.
func DialPrimary(seeds []string) (*Client, error) {
	if len(seeds) == 0 {
		return nil, fmt.Errorf("no master seeds")
	}
	c := &Client{seeds: append([]string(nil), seeds...), dial: defaultDial}
	log.Printf("discovering primary master from seeds %v", c.seeds)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.discover(ctx); err != nil {
		log.Printf("master discovery failed, using %s: %v", seeds[0], err)
		conn, derr := defaultDial(seeds[0])
		if derr != nil {
			return nil, derr
		}
		c.conn = conn
		c.rpc = masterpb.NewMasterServiceClient(conn)
		c.addr = seeds[0]
		log.Printf("using primary master %s", c.addr)
	}
	return c, nil
}

// Dial keeps the single-address constructor. It discovers from that one seed.
func Dial(addr string) (*Client, error) {
	return DialPrimary([]string{addr})
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return nil
	}
	err := c.conn.Close()
	c.conn = nil
	return err
}

func (c *Client) current() masterpb.MasterServiceClient {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rpc
}

func (c *Client) discover(ctx context.Context) error {
	fn := c.discoverFn
	if fn == nil {
		fn = discoverPrimary
	}
	dial := c.dial
	if dial == nil {
		dial = defaultDial
	}
	addr, conn, err := fn(ctx, dial, c.seeds)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if conn != nil {
		if c.conn != nil && c.conn != conn {
			_ = c.conn.Close()
		}
		c.conn = conn
		c.rpc = masterpb.NewMasterServiceClient(conn)
	}
	if addr != "" {
		c.addr = addr
		log.Printf("using primary master %s", addr)
	}
	return nil
}

// withPrimaryRetry runs call up to 3 times. On IsRetriableMaster errors it
// rediscovers the primary, waits 200ms, and retries.
func (c *Client) withPrimaryRetry(ctx context.Context, call func() error) error {
	const maxAttempts = 3
	var err error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		err = call()
		if err == nil || !IsRetriableMaster(err) {
			return err
		}
		if attempt == maxAttempts {
			break
		}
		log.Printf("master call retriable (%v); rediscovering primary (attempt %d/%d)", err, attempt, maxAttempts)
		if derr := c.discover(ctx); derr != nil {
			log.Printf("rediscover primary failed: %v", derr)
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(200 * time.Millisecond):
		}
	}
	return err
}

func discoverPrimary(ctx context.Context, dial func(string) (*grpc.ClientConn, error), seeds []string) (string, *grpc.ClientConn, error) {
	var last error
	for _, seed := range seeds {
		if seed == "" {
			continue
		}
		conn, err := dial(seed)
		if err != nil {
			last = err
			continue
		}
		info, err := masterpb.NewMasterServiceClient(conn).GetMasterInfo(ctx, &masterpb.GetMasterInfoRequest{})
		if err != nil {
			conn.Close()
			last = err
			continue
		}
		if info.Role == "primary" {
			return seed, conn, nil
		}
		if info.PrimaryAddr != "" && info.PrimaryAddr != seed {
			conn.Close()
			pconn, err := dial(info.PrimaryAddr)
			if err != nil {
				last = err
				continue
			}
			// Verify the redirected peer is actually reachable and primary.
			pinfo, perr := masterpb.NewMasterServiceClient(pconn).GetMasterInfo(ctx, &masterpb.GetMasterInfoRequest{})
			if perr != nil {
				pconn.Close()
				last = perr
				continue
			}
			if pinfo.Role == "primary" {
				return info.PrimaryAddr, pconn, nil
			}
			pconn.Close()
		} else {
			conn.Close()
		}
	}
	if last == nil {
		last = fmt.Errorf("no reachable master in seeds %v", seeds)
	}
	return "", nil, last
}

type ChunkAssignment struct {
	ChunkHash  string   `json:"chunk_hash"`
	ChunkIndex int32    `json:"chunk_index"`
	Leader     string   `json:"leader"`
	Replicas   []string `json:"replicas"`
}

type FileRecord struct {
	FileID       string                     `json:"file_id,omitempty"`
	FileFormat   string                     `json:"file_format,omitempty"`
	TotalSize    int64                      `json:"total_size"`
	ChunkCount   int32                      `json:"chunk_count"`
	ChunkHashes  []string                   `json:"chunk_hashes,omitempty"`
	ClientID     string                     `json:"client_id,omitempty"`
	Assignments  map[string]ChunkAssignment `json:"chunk_assignments"`
}

type RegisterInput struct {
	FileName        string
	FileFormat      string
	TotalSize       int64
	ChunkCount      int32
	ChunkSizes      []int64
	ChunkHashes     []string
	Timestamp       int64
	ClientID        string
	Priority        int32
	RedundancyLevel int32
	CompressionUsed bool
}

func (c *Client) Register(ctx context.Context, in RegisterInput) (*FileRecord, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	req := &masterpb.RegisterFileRequest{
		FileName:        in.FileName,
		FileFormat:      in.FileFormat,
		TotalSize:       in.TotalSize,
		ChunkCount:      in.ChunkCount,
		ChunkSizes:      in.ChunkSizes,
		ChunkHashes:     in.ChunkHashes,
		Timestamp:       in.Timestamp,
		ClientId:        in.ClientID,
		Priority:        in.Priority,
		RedundancyLevel: in.RedundancyLevel,
		CompressionUsed: in.CompressionUsed,
	}
	var resp *masterpb.RegisterFileResponse
	err := c.withPrimaryRetry(ctx, func() error {
		var callErr error
		resp, callErr = c.current().RegisterFile(ctx, req)
		return callErr
	})
	if err != nil {
		return nil, err
	}
	if resp == nil || !resp.Success {
		msg := ""
		if resp != nil {
			msg = resp.Message
		}
		return nil, fmt.Errorf("master rejected register: %s", msg)
	}
	rec := &FileRecord{
		FileID:      resp.FileId,
		TotalSize:   in.TotalSize,
		ChunkCount:  in.ChunkCount,
		ChunkHashes: in.ChunkHashes,
		ClientID:    in.ClientID,
		Assignments: mapAssignments(resp.ChunkAssignments),
	}
	return rec, nil
}

func (c *Client) Metadata(ctx context.Context, fileName, clientID string) (*FileRecord, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req := &masterpb.GetFileMetadataRequest{FileName: fileName, ClientId: clientID}
	var resp *masterpb.GetFileMetadataResponse
	err := c.withPrimaryRetry(ctx, func() error {
		var callErr error
		resp, callErr = c.current().GetFileMetadata(ctx, req)
		return callErr
	})
	if err != nil {
		return nil, err
	}
	if resp == nil || !resp.Success {
		msg := ""
		if resp != nil {
			msg = resp.Message
		}
		return nil, fmt.Errorf("master rejected metadata: %s", msg)
	}
	return &FileRecord{
		FileID:      resp.Message,
		FileFormat:  resp.FileFormat,
		TotalSize:   resp.TotalSize,
		ChunkCount:  resp.ChunkCount,
		ChunkHashes: resp.ChunkHashes,
		ClientID:    resp.ClientId,
		Assignments: mapAssignments(resp.ChunkAssignments),
	}, nil
}

type AppendInput struct {
	FileName    string
	TotalSize   int64
	ChunkCount  int32
	ChunkSizes  []int64
	ChunkHashes []string
	ClientID    string
}

type ListedFile struct {
	FileName   string `json:"file_name"`
	FileID     string `json:"file_id"`
	TotalSize  int64  `json:"total_size"`
	ChunkCount int32  `json:"chunk_count"`
}

func (c *Client) Append(ctx context.Context, in AppendInput) (*FileRecord, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	req := &masterpb.AppendFileRequest{
		FileName:    in.FileName,
		TotalSize:   in.TotalSize,
		ChunkCount:  in.ChunkCount,
		ChunkSizes:  in.ChunkSizes,
		ChunkHashes: in.ChunkHashes,
		ClientId:    in.ClientID,
	}
	var resp *masterpb.AppendFileResponse
	err := c.withPrimaryRetry(ctx, func() error {
		var callErr error
		resp, callErr = c.current().AppendFile(ctx, req)
		return callErr
	})
	if err != nil {
		return nil, err
	}
	if resp == nil || !resp.Success {
		msg := ""
		if resp != nil {
			msg = resp.Message
		}
		return nil, fmt.Errorf("master rejected append: %s", msg)
	}
	return &FileRecord{
		FileID:      resp.FileId,
		TotalSize:   in.TotalSize,
		ChunkCount:  in.ChunkCount,
		ChunkHashes: in.ChunkHashes,
		ClientID:    in.ClientID,
		Assignments: mapAssignments(resp.ChunkAssignments),
	}, nil
}

func (c *Client) List(ctx context.Context, clientID string) ([]ListedFile, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req := &masterpb.ListFilesRequest{ClientId: clientID}
	var resp *masterpb.ListFilesResponse
	err := c.withPrimaryRetry(ctx, func() error {
		var callErr error
		resp, callErr = c.current().ListFiles(ctx, req)
		return callErr
	})
	if err != nil {
		return nil, err
	}
	if resp == nil || !resp.Success {
		msg := ""
		if resp != nil {
			msg = resp.Message
		}
		return nil, fmt.Errorf("master rejected list: %s", msg)
	}
	out := make([]ListedFile, 0, len(resp.Files))
	for _, f := range resp.Files {
		if f == nil {
			continue
		}
		out = append(out, ListedFile{
			FileName:   f.FileName,
			FileID:     f.FileId,
			TotalSize:  f.TotalSize,
			ChunkCount: f.ChunkCount,
		})
	}
	return out, nil
}

func (c *Client) Delete(ctx context.Context, fileName, clientID string) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req := &masterpb.DeleteFileRequest{FileName: fileName, ClientId: clientID}
	var resp *masterpb.DeleteFileResponse
	err := c.withPrimaryRetry(ctx, func() error {
		var callErr error
		resp, callErr = c.current().DeleteFile(ctx, req)
		return callErr
	})
	if err != nil {
		return err
	}
	if resp == nil || !resp.Success {
		msg := ""
		if resp != nil {
			msg = resp.Message
		}
		return fmt.Errorf("master rejected delete: %s", msg)
	}
	return nil
}

func mapAssignments(in map[int32]*masterpb.ChunkServers) map[string]ChunkAssignment {
	out := make(map[string]ChunkAssignment, len(in))
	for idx, a := range in {
		if a == nil {
			continue
		}
		out[fmt.Sprintf("%d", idx)] = ChunkAssignment{
			ChunkHash:  a.ChunkHash,
			ChunkIndex: a.ChunkIndex,
			Leader:     a.Leader,
			Replicas:   a.Replicas,
		}
	}
	return out
}
