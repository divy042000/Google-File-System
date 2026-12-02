package server

import (
	pb "chunkserver/proto"
	"chunkserver/storage"
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
)

// ChunkServer represents a single chunk server
type ChunkServer struct {
	mu                 sync.Mutex
	serverID           string
	storagePath        string
	masterAddress      string
	workerPool         *WorkerPool
	heartbeatManager   *HeartbeatManager
	selfAddress        string
	chunkTable         map[string][]string
	replicationManager *ReplicationManager
	outgoing          *outgoingTokens
	pb.UnimplementedChunkServiceServer
}

func NewChunkServer(serverID, storagePath, masterAddress, selfAddress string, workerCount int) *ChunkServer {
	cs := &ChunkServer{
		serverID:      serverID,
		storagePath:   storagePath,
		masterAddress: masterAddress,
		selfAddress:   selfAddress,
		chunkTable:    make(map[string][]string),
	}

	// Step 1: Initialize ReplicationManager first
	cs.replicationManager = NewReplicationManager(cs)
	cs.outgoing = newOutgoingTokens()

	// Step 2: Pass it to the WorkerPool
	cs.workerPool = NewWorkerPool(workerCount, 100, cs.replicationManager)

	// Step 3: Initialize HeartbeatManager (unrelated to replication)
	cs.heartbeatManager = NewHeartbeatManager(serverID, masterAddress, storagePath, 10*time.Second)

	return cs
}


func (cs *ChunkServer) Start() {
	var conn *grpc.ClientConn
	defer func() {
		if conn != nil {
			_ = conn.Close()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	addr, conn, err := pb.DiscoverPrimary(ctx, dialMaster, masterSeeds(cs.masterAddress))
	cancel()
	if err != nil {
		log.Printf("⚠️ master discovery failed, using %s: %v", cs.masterAddress, err)
		addr = cs.masterAddress
		conn, err = dialMaster(addr)
		if err != nil {
			log.Fatalf("❌ Failed to dial master at %s: %v", addr, err)
		}
	}
	log.Printf("using primary master %s", addr)
	cs.masterAddress = addr
	cs.heartbeatManager.SetMasterAddress(addr)
	client := pb.NewMasterServiceClient(conn)
	chunkServerAddr := os.Getenv("CHUNK_SERVER_ADDRESS")
	req := &pb.RegisterChunkServerRequest{
		ServerId: cs.serverID,
		Address:  chunkServerAddr,
	}
	log.Printf("Attempting to register chunk server %s at %s with master %s", cs.serverID, chunkServerAddr, addr)
	var resp *pb.RegisterChunkServerResponse
	registered := false
	for attempt := 1; attempt <= 30; attempt++ {
		resp, err = client.RegisterChunkServer(context.Background(), req)
		err = afterNotPrimary(err, func() error {
			if conn != nil {
				_ = conn.Close()
				conn = nil
			}
			rctx, rcancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer rcancel()
			var derr error
			addr, conn, derr = pb.DiscoverPrimary(rctx, dialMaster, masterSeeds(cs.masterAddress))
			if derr != nil {
				log.Printf("⚠️ rediscover primary failed: %v", derr)
				return derr
			}
			log.Printf("using primary master %s", addr)
			cs.masterAddress = addr
			cs.heartbeatManager.SetMasterAddress(addr)
			client = pb.NewMasterServiceClient(conn)
			return nil
		}, func() error {
			var rerr error
			resp, rerr = client.RegisterChunkServer(context.Background(), req)
			return rerr
		})
		if err == nil {
			registered = true
			break
		}
		log.Printf("⚠️ register attempt %d/30 failed: %v", attempt, err)
		time.Sleep(2 * time.Second)
	}
	if !registered {
		log.Printf("❌ Failed to register with master after retries: %v", err)
	} else if resp != nil {
		log.Printf("✅ Registered with master: %s", resp.Message)
	}

	// Start gRPC server
	listener, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("❌ Failed to listen on port 50051: %v", err)
	}

	grpcServer := newGRPCServer()
	pb.RegisterChunkServiceServer(grpcServer, cs)
	pb.RegisterHeartbeatServiceServer(grpcServer, cs.heartbeatManager)

	go cs.heartbeatManager.StartHeartbeat()
	go cs.startOrphanGC()
	cs.startHealthHTTP()

	log.Printf("✅ Chunk Server %s started on port 50051", cs.serverID)
	if err := grpcServer.Serve(listener); err != nil {
		log.Fatalf("❌ Failed to serve gRPC: %v", err)
	}
}


func (cs *ChunkServer) UploadChunk(stream pb.ChunkService_UploadChunkServer) error {
	var chunkHash, fileID string
	var chunkIndex int32
	var data []byte
	var leader, follower1, follower2 string
	authorized := false

	log.Println("🚀 Starting UploadChunk stream handler...")

	for {
		req, err := stream.Recv()
		if err == io.EOF {
			log.Printf("📥 Received complete data stream for chunk (hash: %s, index: %d) of file '%s' at leader '%s'", chunkHash, chunkIndex, fileID, leader)

			// 1. Store chunk locally via worker pool
			log.Printf("💾 Submitting write job for chunk (hash: %s, index: %d) to worker pool", chunkHash, chunkIndex)
			storageChan := make(chan JobResult, 1)
			cs.workerPool.SubmitJob(Job{
				Type:        WriteJob,
				ChunkHash:   chunkHash,
				ChunkIndex:  chunkIndex,
				Data:        data,
				Response:    storageChan,
			})

			storageResult := <-storageChan
			if !storageResult.Success {
				log.Printf("❌ Failed to write chunk (hash: %s, index: %d): %s", chunkHash, chunkIndex, storageResult.Message)
				return stream.SendAndClose(&pb.ChunkUploadResponse{
					Success:    false,
					Message:    storageResult.Message,
					FileId:     fileID,
					ChunkHash:  chunkHash,
				})
			}
			log.Printf("✅ Successfully stored chunk (hash: %s, index: %d) at leader '%s'", chunkHash, chunkIndex, leader)

			// 2. Submit replication job to worker pool
			if follower1 != "" {
				log.Printf("📨 Submitting replication job for chunk (hash: %s, index: %d) to followers: [%s, %s]", chunkHash, chunkIndex, follower1, follower2)
				replicationChan := make(chan JobResult, 1)
				cs.workerPool.SubmitJob(Job{
					Type:         ReplicationJob,
					ChunkHash:    chunkHash,
					ChunkIndex:   chunkIndex,
					Data:         data,
					Followers:    []string{follower1, follower2},
					CurrentIndex: 0,
					Response:     replicationChan,
				})

				replicationResult := <-replicationChan
				if !replicationResult.Success {
					log.Printf("❌ Replication failed for chunk (hash: %s, index: %d): %s", chunkHash, chunkIndex, replicationResult.Message)
					return stream.SendAndClose(&pb.ChunkUploadResponse{
						Success:    false,
						Message:    "Replication failed",
						FileId:     fileID,
						ChunkHash:  chunkHash,
					})
				}
				log.Printf("✅ Replication completed for chunk (hash: %s, index: %d)", chunkHash, chunkIndex)
			} else {
				log.Printf("⚠️ No followers provided for replication of chunk (hash: %s, index: %d)", chunkHash, chunkIndex)
			}

			log.Printf("📦 UploadChunk process complete for chunk (hash: %s, index: %d) of file '%s'", chunkHash, chunkIndex, fileID)
			cs.reportChunkToMaster(fmt.Sprintf("%s_%d", chunkHash, chunkIndex))
			return stream.SendAndClose(&pb.ChunkUploadResponse{
				Success:    true,
				Message:    "Chunk uploaded and replicated",
				FileId:     fileID,
				ChunkHash:  chunkHash,
			})
		}

		if err != nil {
			log.Printf("❌ Error receiving chunk data stream: %v", err)
			return err
		}

		log.Printf("📡 Receiving data for chunk (hash: %s, index: %d), file '%s'...", req.ChunkHash, req.ChunkIndex, req.FileId)
		if !authorized {
			if err := authorizeCapability(stream.Context(), "write", req.FileId, req.ChunkHash); err != nil {
				return err
			}
			authorized = true
		}

		// Extract and accumulate data
		chunkHash = req.ChunkHash
		chunkIndex = req.ChunkIndex
		fileID = req.FileId
		data = append(data, req.Data...)
		leader = req.Leader
		follower1 = req.Follower1
		follower2 = req.Follower2
	}
}


func (cs *ChunkServer) SendChunk(ctx context.Context, req *pb.ReplicationRequest) (*pb.ReplicationResponse, error) {
	if err := authorizeService(ctx); err != nil {
		return nil, err
	}
	log.Printf("📥 [RECV] Follower '%s' received chunk (hash: %s, index: %d) of file '%s' for replication",
		cs.selfAddress, req.ChunkHash, req.ChunkIndex, req.FileId)

	// 1. Store chunk locally using worker pool
	log.Printf("💾 [WRITE] Submitting write job for chunk (hash: %s, index: %d) to local disk at '%s'",
		req.ChunkHash, req.ChunkIndex, cs.selfAddress)
	responseChan := make(chan JobResult, 1)
	cs.workerPool.SubmitJob(Job{
		Type:        WriteJob,
		ChunkHash:   req.ChunkHash,
		ChunkIndex:  req.ChunkIndex,
		Data:        req.Data,
		Response:    responseChan,
	})
	result := <-responseChan

	statusMap := map[string]bool{cs.selfAddress: result.Success}
	if !result.Success {
		log.Printf("❌ [FAIL] Failed to write chunk (hash: %s, index: %d) at follower '%s': %s",
			req.ChunkHash, req.ChunkIndex, cs.selfAddress, result.Message)
		return &pb.ReplicationResponse{
			Success:   false,
			Message:   result.Message,
			StatusMap: statusMap,
		}, nil
	}
	log.Printf("✅ [SUCCESS] Chunk (hash: %s, index: %d) successfully written at '%s'",
		req.ChunkHash, req.ChunkIndex, cs.selfAddress)

	// 2. Submit next chained replication job to the worker pool
	nextIdx := findIndex(req.Followers, cs.selfAddress) + 1
	if nextIdx < len(req.Followers) && req.Followers[nextIdx] != "" {
		nextFollower := req.Followers[nextIdx]
		log.Printf("🔗 [CHAIN] Submitting chained replication for chunk (hash: %s, index: %d) to follower '%s'",
			req.ChunkHash, req.ChunkIndex, nextFollower)

		replicationChan := make(chan JobResult, 1)
		cs.workerPool.SubmitJob(Job{
			Type:         ReplicationJob,
			ChunkHash:    req.ChunkHash,
			ChunkIndex:   req.ChunkIndex,
			Data:         req.Data,
			Followers:    req.Followers,
			CurrentIndex: nextIdx,
			Response:     replicationChan,
		})

		replicationResult := <-replicationChan
		if !replicationResult.Success {
			log.Printf("⚠️ [WARN] Replication to next follower '%s' failed for chunk (hash: %s, index: %d): %s",
				nextFollower, req.ChunkHash, req.ChunkIndex, replicationResult.Message)
			return &pb.ReplicationResponse{
				Success:   false,
				Message:   "Next replication failed",
				StatusMap: statusMap,
			}, nil
		}

		log.Printf("✅ [CHAIN] Follower '%s' successfully replicated chunk (hash: %s, index: %d)",
			nextFollower, req.ChunkHash, req.ChunkIndex)
		statusMap[nextFollower] = true
	} else {
		log.Printf("🔚 [END] No next follower. Replication chain ends at '%s'", cs.selfAddress)
	}

	log.Printf("🏁 [DONE] Replication chain complete at '%s' for chunk (hash: %s, index: %d)",
		cs.selfAddress, req.ChunkHash, req.ChunkIndex)
	return &pb.ReplicationResponse{
		Success:   true,
		Message:   "Replication successful",
		StatusMap: statusMap,
	}, nil
}



// ReadChunk handles chunk read requests from clients
func (cs *ChunkServer) DownloadChunk(ctx context.Context, req *pb.DownloadRequest) (*pb.DownloadResponse, error) {
	if err := authorizeCapability(ctx, "read", incomingFileID(ctx), req.ChunkHash); err != nil {
		return nil, err
	}
	chunkID := fmt.Sprintf("%s_%d", req.ChunkHash, req.ChunkIndex)
	log.Printf("📥 [ChunkServer] Received read request for chunk: %s", chunkID)

	// Submit the read job to the worker pool
	responseChan := make(chan JobResult, 1)
	job := Job{
		Type:       ReadJob,
		ChunkHash:  req.ChunkHash,
		ChunkIndex: req.ChunkIndex,
		Response:   responseChan,
	}

	log.Printf("🚀 [ChunkServer] Submitting read job to worker pool for chunk: %s", chunkID)
	cs.workerPool.SubmitJob(job)

	// Wait for worker response
	result := <-responseChan
	if !result.Success {
		log.Printf("❌ [ChunkServer] Failed to read chunk %s: %s", chunkID, result.Message)
		return &pb.DownloadResponse{
			Success: false,
			Message: result.Message,
		}, nil
	}

	log.Printf("✅ [ChunkServer] Successfully read chunk %s (%d bytes)", chunkID, len(result.Data))
	return &pb.DownloadResponse{
		Success: true,
		Data:    result.Data,
		Message: "Chunk read successfully",
	}, nil
}


func (cs *ChunkServer) DeleteChunk(ctx context.Context, req *pb.DeleteChunkRequest) (*pb.DeleteChunkResponse, error) {
	if err := authorizeService(ctx); err != nil {
		return nil, err
	}
	log.Printf("🧨 Received request to delete chunk '%s'", req.ChunkId)

	chunkHash, chunkIndex, err := splitChunkID(req.ChunkId)
	if err != nil {
		log.Printf("❌ Failed to parse chunk ID '%s': %v", req.ChunkId, err)
		return &pb.DeleteChunkResponse{
			Success: false,
			Message: "Invalid chunk ID format",
		}, nil
	}

	// Submit delete job to worker pool
	responseChan := make(chan JobResult)
	 job :=  Job{
		Type:       DeleteJob,
		ChunkHash:  chunkHash,
		ChunkIndex: chunkIndex,
		Response:   responseChan,
	}
	log.Printf("🚀 [ChunkServer] Submitting read job to worker pool for chunk: %s", req.ChunkId)
	cs.workerPool.SubmitJob(job)

	// Wait for result
	result := <-responseChan
	if result.Success {
		log.Printf("✅ Successfully deleted chunk '%s'", req.ChunkId)
	} else {
		log.Printf("❌ Deletion failed for chunk '%s': %s", req.ChunkId, result.Message)
	}

	return &pb.DeleteChunkResponse{
		Success: result.Success,
		Message: result.Message,
	}, nil
}


// GetStoredChunkIds retrieves the list of stored chunk IDs from the storage directory
func (cs *ChunkServer) GetStoredChunkIds() []string {
	chunkIDs, err := storage.ListStoredChunks(cs.storagePath)
	if err != nil {
		log.Printf("⚠️ Failed to list stored chunks: %v", err)
		return []string{}
	}
	return chunkIDs
}

// UpdateChunkMetadata updates the chunk table to track which server stores each chunk
func (cs *ChunkServer) UpdateChunkMetadata(serverID string, chunkIDs []string) {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	// ✅ Ensure chunkTable is initialized before use
	if cs.chunkTable == nil {
		cs.chunkTable = make(map[string][]string)
	}

	for _, chunkID := range chunkIDs {
		cs.chunkTable[chunkID] = append(cs.chunkTable[chunkID], serverID)
	}

	log.Printf("📌 Updated metadata: %d chunks stored by server: %s", len(chunkIDs), serverID)
}

func allSuccess(statusMap map[string]bool) bool {
	for _, success := range statusMap {
		if !success {
			return false
		}
	}
	return true
}

func findIndex(slice []string, target string) int {
	for i, v := range slice {
		if v == target {
			return i
		}
	}
	return -1
}

func splitChunkID(id string) (string, int32, error) {
	i := strings.LastIndex(id, "_")
	if i <= 0 || i >= len(id)-1 {
		return "", 0, fmt.Errorf("chunk id %q is not hash_index", id)
	}
	n, err := strconv.ParseInt(id[i+1:], 10, 32)
	if err != nil {
		return "", 0, fmt.Errorf("chunk index in %q: %w", id, err)
	}
	return id[:i], int32(n), nil
}

func mergeStatusMaps(m1, m2 map[string]bool) map[string]bool {
	merged := make(map[string]bool)
	for k, v := range m1 {
		merged[k] = v
	}
	for k, v := range m2 {
		merged[k] = v
	}
	return merged
}

// reportChunkToMaster best-effort notifies the master that this server stores chunkID.
// Failures are logged only and must not affect the upload response.
func (cs *ChunkServer) reportChunkToMaster(chunkID string) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	var conn *grpc.ClientConn
	defer func() {
		if conn != nil {
			_ = conn.Close()
		}
	}()

	addr, conn, err := pb.DiscoverPrimary(ctx, dialMaster, masterSeeds(cs.masterAddress))
	if err != nil {
		log.Printf("⚠️ ReportChunk discovery failed for %s, falling back to %s: %v", chunkID, cs.masterAddress, err)
		addr = cs.masterAddress
		conn, err = dialMaster(addr)
		if err != nil {
			log.Printf("⚠️ ReportChunk dial failed for %s: %v", chunkID, err)
			return
		}
	}
	cs.masterAddress = addr
	cs.heartbeatManager.SetMasterAddress(addr)

	client := pb.NewMasterServiceClient(conn)
	ver := int32(1)
	if hash, idx, err := splitChunkID(chunkID); err == nil {
		if v := storage.ChunkVersion(cs.storagePath, hash, idx); v > 0 {
			ver = int32(v)
		}
	}
	req := &pb.ChunkReport{
		ChunkId:  chunkID,
		ServerId: cs.serverID,
		Version:  ver,
	}
	resp, err := client.ReportChunk(ctx, req)
	err = afterNotPrimary(err, func() error {
		if conn != nil {
			_ = conn.Close()
			conn = nil
		}
		rctx, rcancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer rcancel()
		var derr error
		addr, conn, derr = pb.DiscoverPrimary(rctx, dialMaster, masterSeeds(cs.masterAddress))
		if derr != nil {
			return derr
		}
		cs.masterAddress = addr
		cs.heartbeatManager.SetMasterAddress(addr)
		client = pb.NewMasterServiceClient(conn)
		return nil
	}, func() error {
		var rerr error
		resp, rerr = client.ReportChunk(ctx, req)
		return rerr
	})
	if err != nil {
		log.Printf("⚠️ ReportChunk failed for %s: %v", chunkID, err)
		return
	}
	if resp != nil && !resp.Success {
		log.Printf("⚠️ ReportChunk rejected for %s: %s", chunkID, resp.Message)
		return
	}
	log.Printf("📣 Reported chunk %s to master", chunkID)
}

func (cs *ChunkServer) startOrphanGC() {
	run := func() {
		if err := storage.CleanupTempFiles(cs.storagePath); err != nil {
			log.Printf("⚠️ orphan GC failed: %v", err)
		}
	}
	run()
	ticker := time.NewTicker(10 * time.Minute)
	defer ticker.Stop()
	for range ticker.C {
		run()
	}
}

func (cs *ChunkServer) startHealthHTTP() {
	addr := strings.TrimSpace(os.Getenv("HEALTH_ADDR"))
	if addr == "" {
		return
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok","server_id":"` + cs.serverID + `"}`))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ready","server_id":"` + cs.serverID + `"}`))
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		chunks := len(cs.GetStoredChunkIds())
		_, _ = w.Write([]byte("# HELP shardfs_chunk_stored Chunks on this server.\n# TYPE shardfs_chunk_stored gauge\n"))
		_, _ = fmt.Fprintf(w, "shardfs_chunk_stored{server_id=%q} %d\n", cs.serverID, chunks)
	})
	go func() {
		log.Printf("chunk health listening on %s", addr)
		if err := http.ListenAndServe(addr, mux); err != nil {
			log.Printf("chunk health server: %v", err)
		}
	}()
}
