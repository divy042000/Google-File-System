package server

import (
	"context"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	pb "chunk_server_3/proto"
	"chunk_server_3/storage"
	"chunk_server_3/utils"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// ChunkServerInfo stores information about active chunk servers
type ChunkServerInfo struct {
	ServerID      string
	FreeSpace     int64
	LastHeartbeat time.Time
}

// HeartbeatManager tracks active chunk servers & sends heartbeats to Master Server
type HeartbeatManager struct {
	mu            sync.Mutex
	serverID      string
	masterAddress string
	storagePath   string
	interval      time.Duration
	client        pb.HeartbeatServiceClient
	conn          *grpc.ClientConn
	chunkServers  map[string]*ChunkServerInfo

	// ✅ Embed the unimplemented server to satisfy gRPC interface
	pb.UnimplementedHeartbeatServiceServer
}

// NewHeartbeatManager initializes a HeartbeatManager
func NewHeartbeatManager(serverID, masterAddress, storagePath string, interval time.Duration) *HeartbeatManager {
	hm := &HeartbeatManager{
		serverID:      serverID,
		masterAddress: masterAddress,
		storagePath:   storagePath,
		interval:      interval,
		chunkServers:  make(map[string]*ChunkServerInfo),
	}
	return hm
}

func dialMaster(addr string) (*grpc.ClientConn, error) {
	return grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
}

func parseSeedList(raw string) []string {
	seen := map[string]bool{}
	var seeds []string
	for _, p := range strings.Split(raw, ",") {
		s := strings.TrimSpace(p)
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		seeds = append(seeds, s)
	}
	return seeds
}

func masterSeeds(fallback string) []string {
	if seeds := parseSeedList(os.Getenv("MASTER_SEEDS")); len(seeds) > 0 {
		return seeds
	}
	return parseSeedList(fallback)
}

func isNotPrimary(err error) bool {
	if err == nil {
		return false
	}
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.FailedPrecondition {
		return false
	}
	return strings.Contains(st.Message(), "not primary")
}

// isRetriableMasterError triggers rediscover+retry on not-primary and transient transport failures.
func isRetriableMasterError(err error) bool {
	if err == nil {
		return false
	}
	if isNotPrimary(err) {
		return true
	}
	st, ok := status.FromError(err)
	if ok {
		switch st.Code() {
		case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
			return true
		}
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "transport is closing") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "unavailable")
}

// afterNotPrimary discovers once and retries the failed call once for retriable master errors.
func afterNotPrimary(err error, discover func() error, retry func() error) error {
	if !isRetriableMasterError(err) {
		return err
	}
	if discover != nil {
		if derr := discover(); derr != nil {
			return err
		}
	}
	if retry == nil {
		return err
	}
	return retry()
}

func (hm *HeartbeatManager) SetMasterAddress(addr string) {
	hm.mu.Lock()
	defer hm.mu.Unlock()
	if addr == "" || addr == hm.masterAddress {
		return
	}
	hm.masterAddress = addr
	if hm.conn != nil {
		hm.conn.Close()
		hm.conn = nil
	}
}

func (hm *HeartbeatManager) rediscoverLocked() bool {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	addr, conn, err := pb.DiscoverPrimary(ctx, func(a string) (*grpc.ClientConn, error) {
		return grpc.Dial(a, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	}, masterSeeds(hm.masterAddress))
	if err != nil {
		log.Printf("⚠️ rediscover master failed: %v", err)
		return false
	}
	if hm.conn != nil {
		hm.conn.Close()
	}
	hm.masterAddress = addr
	hm.conn = conn
	hm.client = pb.NewHeartbeatServiceClient(conn)
	log.Printf("using primary master %s", addr)
	return true
}

// connectToMaster establishes a persistent gRPC connection to Master Server
func (hm *HeartbeatManager) connectToMaster() {
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		conn, err := grpc.DialContext(ctx, hm.masterAddress, grpc.WithInsecure(), grpc.WithBlock())
		cancel()

		if err != nil {
			log.Printf("⚠️ Failed to connect to Master Server (%s): %v, retrying in 5s...", hm.masterAddress, err)
			time.Sleep(5 * time.Second)
			continue
		}

		hm.conn = conn
		hm.client = pb.NewHeartbeatServiceClient(conn)
		log.Println("✅ Connected to Master Server for Heartbeats")
		break // exit the loop once connected
	}
}

// StartHeartbeat sends heartbeats to Master Server at regular intervals
func (hm *HeartbeatManager) StartHeartbeat() {
	ticker := time.NewTicker(hm.interval)
	defer ticker.Stop()
	defer func() {
		if hm.conn != nil {
			hm.conn.Close()
		}
	}()
	log.Printf("Sending Heartbeat to Master Server !")
	for range ticker.C {
		if hm.client == nil || hm.conn == nil {
			hm.connectToMaster()
		}
		hm.sendHeartbeat()
	}
}

func (hm *HeartbeatManager) sendHeartbeat() {
	hm.mu.Lock()
	defer hm.mu.Unlock()

	// Fetch system metrics
	freeSpace := int64(utils.GetFreeDiskSpace(hm.storagePath))
	totalSpace := int64(utils.GetTotalDiskSpace(hm.storagePath))
	cpuUsage := utils.GetCPUUsage()
	memoryUsage := utils.GetMemoryUsage()
	networkUsage := utils.GetNetworkUsage()
	load := utils.GetSystemLoad()

	// Fetch stored chunks from storage
	chunkIDs, err := storage.ListStoredChunks(hm.storagePath)
	if err != nil {
		log.Printf("⚠️ Failed to list stored chunks: %v", err)
		chunkIDs = []string{}
	}

	// Send heartbeat request
	req := &pb.HeartbeatRequest{
		ServerId:     hm.serverID,
		FreeSpace:    freeSpace,
		CpuUsage:     float32(cpuUsage),
		MemoryUsage:  float32(memoryUsage),
		NetworkUsage: float32(networkUsage),
		Load:         float32(load),
		ChunkIds:     chunkIDs,
		TotalSpace: totalSpace,
	}
	if hm.client == nil {
		hm.connectToMaster()
		if hm.client == nil {
			return
		}
	}
	_, err = hm.client.SendHeartbeat(context.Background(), req)
	rediscovered := false
	if isRetriableMasterError(err) {
		log.Printf("⚠️ Heartbeat failed: %v", err)
		if isNotPrimary(err) {
			if redirect := pb.PrimaryAddrFromError(err); redirect != "" {
				hm.masterAddress = redirect
			}
		}
		err = afterNotPrimary(err, func() error {
			rediscovered = true
			if hm.rediscoverLocked() {
				return nil
			}
			return err
		}, func() error {
			_, retryErr := hm.client.SendHeartbeat(context.Background(), req)
			return retryErr
		})
	}
	if err != nil {
		if !rediscovered {
			log.Printf("⚠️ Heartbeat failed: %v", err)
			hm.rediscoverLocked()
			if hm.client == nil {
				hm.connectToMaster()
			}
		} else if !isNotPrimary(err) {
			log.Printf("⚠️ Heartbeat retry failed: %v", err)
		}
	} else {
		log.Printf(
			"💓 [%s] Heartbeat from %s | CPU: %.2f%% | Memory: %.2f%% | Free: %d MB / Total: %d MB | Load: %.2f | Chunks Stored: %d",
			time.Now().Format("15:04:05"),
			hm.serverID,
			cpuUsage,
			memoryUsage,
			freeSpace,
			totalSpace,
			load,
			len(chunkIDs), // Correct chunk count from actual slice
		)
	}
}

// SendHeartbeat (gRPC Method) - Called by Master Server
func (hm *HeartbeatManager) SendHeartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	hm.mu.Lock()
	defer hm.mu.Unlock()

	log.Printf("💓 Received Heartbeat from %s", req.ServerId)

	// ✅ Store/update active chunk servers
	hm.chunkServers[req.ServerId] = &ChunkServerInfo{
		ServerID:      req.ServerId,
		FreeSpace:     req.FreeSpace,
		LastHeartbeat: time.Now(),
	}

	return &pb.HeartbeatResponse{
		Success: true,
		Message: "✅ Heartbeat received successfully",
	}, nil
}

// RemoveInactiveServers removes chunk servers that have not sent heartbeats for 30+ seconds
func (hm *HeartbeatManager) RemoveInactiveServers() {
	for {
		time.Sleep(10 * time.Second) // Check every 10s

		hm.mu.Lock()
		for id, server := range hm.chunkServers {
			if time.Since(server.LastHeartbeat) > 30*time.Second {
				log.Printf("⚠️ Chunk Server %s is INACTIVE (no heartbeat in 30s)", id)
				delete(hm.chunkServers, id)
			}
		}
		hm.mu.Unlock()
	}
}
