package worker

import (
	"context"
	"gfs-client/client"
	pb "gfs-client/proto"
	"log"
)

// Task represents a generic task to be executed by the worker pool.
type Task interface {
	Execute(ctx context.Context, cl *client.Client) error
}

// UploadChunkTask uploads a single chunk either from a file byte-range (FilePath + Offset + Size)
// or from an in-memory Data buffer, reporting completion on ErrChan when provided.
type UploadChunkTask struct {
	FileID          string
	ChunkServerAddr string
	ChunkIndex      int32
	Data            []byte
	FilePath        string
	Offset          int64
	Size            int64
	Follower1       string
	Follower2       string
	ChunkHash       string
	Capability      string
	CapabilityFunc  func() (string, error)
	Retries         int
	ErrChan         chan<- error
}

func (t *UploadChunkTask) Execute(ctx context.Context, cl *client.Client) error {
	capability, err := t.capability()
	if err != nil {
		if t.ErrChan != nil {
			t.ErrChan <- err
		}
		return err
	}
	if t.FilePath != "" && t.Size > 0 {
		err = cl.UploadChunkFromFile(
			t.FileID,
			t.ChunkServerAddr,
			t.ChunkIndex,
			t.FilePath,
			t.Offset,
			t.Size,
			t.Follower1,
			t.Follower2,
			t.ChunkHash,
			capability,
			t.Retries,
		)
	} else {
		err = cl.UploadChunk(
			t.FileID,
			t.ChunkServerAddr,
			t.ChunkIndex,
			t.Data,
			t.Follower1,
			t.Follower2,
			t.ChunkHash,
			capability,
			t.Retries,
		)
	}
	if t.ErrChan != nil {
		t.ErrChan <- err
	}
	return err
}

func (t *UploadChunkTask) capability() (string, error) {
	if t.CapabilityFunc != nil {
		return t.CapabilityFunc()
	}
	return t.Capability, nil
}

// DownloadChunkTask downloads a chunk and always signals ResultChan (sending nil on failure)
// so callers never deadlock waiting on a failed server.
type DownloadChunkTask struct {
	ChunkServerAddr string
	ChunkHash       string
	ChunkIndex      int32
	Retries         int
	Capability      string
	CapabilityFunc  func() (string, error)
	FileID          string
	ResultChan      chan<- []byte
}

func (t *DownloadChunkTask) Execute(ctx context.Context, cl *client.Client) error {
	log.Printf("🚀 [DownloadTask] Starting chunk download | ChunkHash: %s | ChunkIndex: %d | Server: %s | Retries: %d",
		t.ChunkHash, t.ChunkIndex, t.ChunkServerAddr, t.Retries)

	capability := t.Capability
	if t.CapabilityFunc != nil {
		var cerr error
		capability, cerr = t.CapabilityFunc()
		if cerr != nil {
			if t.ResultChan != nil {
				t.ResultChan <- nil
			}
			return cerr
		}
	}
	data, err := cl.DownloadChunk(t.ChunkServerAddr, t.ChunkHash, t.ChunkIndex, t.Retries, capability, t.FileID)
	if err != nil {
		log.Printf("❌ [DownloadTask] Failed to download chunk | ChunkHash: %s | ChunkIndex: %d | Server: %s | Error: %v",
			t.ChunkHash, t.ChunkIndex, t.ChunkServerAddr, err)
		if t.ResultChan != nil {
			t.ResultChan <- nil
		}
		return err
	}

	log.Printf("✅ [DownloadTask] Successfully downloaded chunk | ChunkHash: %s | ChunkIndex: %d | Bytes: %d",
		t.ChunkHash, t.ChunkIndex, len(data))

	if t.ResultChan != nil {
		t.ResultChan <- data
	}
	return nil
}

// RegisterFileTask registers file metadata with the primary Master.
type RegisterFileTask struct {
	Ctx        context.Context
	Request    *pb.RegisterFileRequest
	ResultChan chan<- *pb.RegisterFileResponse
	ErrChan    chan<- error
}

func (t *RegisterFileTask) Execute(ctx context.Context, cl *client.Client) error {
	resp, err := cl.RegisterFile(t.Ctx, t.Request)
	if t.ErrChan != nil {
		t.ErrChan <- err
	}
	if err != nil {
		if t.ResultChan != nil {
			t.ResultChan <- nil
		}
		return err
	}
	if t.ResultChan != nil {
		t.ResultChan <- resp
	}
	return nil
}

// AppendFileTask appends chunks to an existing file on Master.
type AppendFileTask struct {
	Ctx        context.Context
	Request    *pb.AppendFileRequest
	ResultChan chan<- *pb.AppendFileResponse
	ErrChan    chan<- error
}

func (t *AppendFileTask) Execute(ctx context.Context, cl *client.Client) error {
	resp, err := cl.AppendFile(t.Ctx, t.Request)
	if t.ErrChan != nil {
		t.ErrChan <- err
	}
	if err != nil {
		if t.ResultChan != nil {
			t.ResultChan <- nil
		}
		return err
	}
	if t.ResultChan != nil {
		t.ResultChan <- resp
	}
	return nil
}

// DeleteFileTask deletes a file on Master.
type DeleteFileTask struct {
	Ctx     context.Context
	Request *pb.DeleteFileRequest
	ErrChan chan<- error
}

func (t *DeleteFileTask) Execute(ctx context.Context, cl *client.Client) error {
	_, err := cl.DeleteFile(t.Ctx, t.Request)
	if t.ErrChan != nil {
		t.ErrChan <- err
	}
	return err
}
