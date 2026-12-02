package server

import (
	"context"
	"log"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	pb "master_server/proto"
)

type MasterSnapshot struct {
	Seq             uint64                `bson:"seq"`
	Epoch           int64                 `bson:"epoch"`
	CreatedAt       int64                 `bson:"created_at"`
	ChunkServers    []string              `bson:"chunk_servers"`
	ServerAddresses map[string]string     `bson:"server_addresses"`
	ClientFileMap   map[string]string     `bson:"client_file_map"`
	FileMetadata    []FileMetadata        `bson:"file_metadata"`
	ServerSpaces    map[string]int64      `bson:"server_spaces"`
	ServerLoads     map[string]int64      `bson:"server_loads"`
	Heartbeats      []snapshotHeartbeat   `bson:"heartbeats"`
}

type snapshotHeartbeat struct {
	ServerID      string   `bson:"server_id"`
	FreeSpace     int64    `bson:"free_space"`
	TotalSpace    int64    `bson:"total_space"`
	StoredChunks  []string `bson:"stored_chunks"`
	CPUUsage      float32  `bson:"cpu_usage"`
	MemoryUsage   float32  `bson:"memory_usage"`
	NetworkUsage  float32  `bson:"network_usage"`
	Load          float32  `bson:"load"`
	LastHeartbeat int64    `bson:"last_heartbeat"`
}

func (ms *MasterServer) captureSnapshot() MasterSnapshot {
	seq := uint64(0)
	epoch := int64(0)
	if ms.eventLog != nil {
		seq = ms.eventLog.LastSeq()
	}
	if ms.lease != nil {
		epoch = ms.lease.Epoch()
	}

	snap := MasterSnapshot{
		Seq:             seq,
		Epoch:           epoch,
		CreatedAt:       time.Now().Unix(),
		ServerAddresses: make(map[string]string),
		ClientFileMap:   make(map[string]string),
		ServerSpaces:    make(map[string]int64),
		ServerLoads:     make(map[string]int64),
	}

	ms.dataManager.serverSpaces.RLock()
	snap.ChunkServers = append([]string{}, ms.dataManager.chunkServers...)
	for k, v := range ms.serverAddresses {
		snap.ServerAddresses[k] = v
	}
	ms.dataManager.serverSpaces.RUnlock()

	ms.dataManager.clientFileMap.RLock()
	for k, v := range ms.dataManager.clientFileMap.m {
		if s, ok := v.(string); ok {
			snap.ClientFileMap[k] = s
		}
	}
	ms.dataManager.clientFileMap.RUnlock()

	ms.dataManager.fileMetadata.RLock()
	for _, v := range ms.dataManager.fileMetadata.m {
		if fm, ok := v.(FileMetadata); ok {
			snap.FileMetadata = append(snap.FileMetadata, fm)
		}
	}
	ms.dataManager.fileMetadata.RUnlock()

	ms.dataManager.serverSpaces.RLock()
	for k, v := range ms.dataManager.serverSpaces.m {
		if n, ok := v.(int64); ok {
			snap.ServerSpaces[k] = n
		}
	}
	ms.dataManager.serverSpaces.RUnlock()

	ms.dataManager.serverLoads.RLock()
	for k, v := range ms.dataManager.serverLoads.m {
		if n, ok := v.(int64); ok {
			snap.ServerLoads[k] = n
		}
	}
	ms.dataManager.serverLoads.RUnlock()

	if ms.hm != nil {
		ms.hm.mu.Lock()
		for _, info := range ms.hm.ChunkServers {
			snap.Heartbeats = append(snap.Heartbeats, snapshotHeartbeat{
				ServerID:      info.ServerID,
				FreeSpace:     info.FreeSpace,
				TotalSpace:    info.TotalSpace,
				StoredChunks:  info.StoredChunks,
				CPUUsage:      info.CPUUsage,
				MemoryUsage:   info.MemoryUsage,
				NetworkUsage:  info.NetworkUsage,
				Load:          info.Load,
				LastHeartbeat: info.LastHeartbeat.Unix(),
			})
		}
		ms.hm.mu.Unlock()
	}
	return snap
}

func (ms *MasterServer) writeSnapshot(ctx context.Context) error {
	if ms.snapshotCol == nil || !ms.IsPrimary() {
		return nil
	}
	snap := ms.captureSnapshot()
	_, err := ms.snapshotCol.ReplaceOne(ctx, bson.M{"seq": snap.Seq}, snap, options.Replace().SetUpsert(true))
	if err != nil {
		return err
	}
	payload, err := bson.Marshal(SnapshotMarkerPayload{SnapshotSeq: snap.Seq})
	if err != nil {
		return err
	}
	if _, err := ms.eventLog.Append(ctx, snap.Epoch, EventSnapshotMarker, payload); err != nil {
		log.Printf("⚠️ snapshot marker append failed: %v", err)
	}
	if err := ms.eventLog.CompactHeartbeats(ctx, snap.Seq); err != nil {
		log.Printf("⚠️ heartbeat compaction failed: %v", err)
	}
	log.Printf("📸 wrote master snapshot at seq=%d", snap.Seq)
	return nil
}

func (ms *MasterServer) loadLatestSnapshot(ctx context.Context) (*MasterSnapshot, error) {
	if ms.snapshotCol == nil {
		return nil, nil
	}
	var snap MasterSnapshot
	err := ms.snapshotCol.FindOne(ctx, bson.M{}, options.FindOne().SetSort(bson.D{{Key: "seq", Value: -1}})).Decode(&snap)
	if err == mongo.ErrNoDocuments {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &snap, nil
}

func (ms *MasterServer) restoreSnapshot(snap *MasterSnapshot) {
	if snap == nil {
		return
	}
	ms.dataManager.serverSpaces.Lock()
	ms.dataManager.chunkServers = append([]string{}, snap.ChunkServers...)
	ms.serverAddresses = make(map[string]string)
	for k, v := range snap.ServerAddresses {
		ms.serverAddresses[k] = v
	}
	ms.dataManager.serverSpaces.m = make(map[string]interface{})
	for k, v := range snap.ServerSpaces {
		ms.dataManager.serverSpaces.m[k] = v
	}
	ms.dataManager.serverSpaces.Unlock()

	ms.dataManager.serverLoads.Lock()
	ms.dataManager.serverLoads.m = make(map[string]interface{})
	for k, v := range snap.ServerLoads {
		ms.dataManager.serverLoads.m[k] = v
	}
	ms.dataManager.serverLoads.Unlock()

	ms.dataManager.clientFileMap.Lock()
	ms.dataManager.clientFileMap.m = make(map[string]interface{})
	for k, v := range snap.ClientFileMap {
		ms.dataManager.clientFileMap.m[k] = v
	}
	ms.dataManager.clientFileMap.Unlock()

	ms.dataManager.fileMetadata.Lock()
	ms.dataManager.fileMetadata.m = make(map[string]interface{})
	for _, fm := range snap.FileMetadata {
		ms.dataManager.fileMetadata.m[fm.ID] = fm
	}
	ms.dataManager.fileMetadata.Unlock()
	if ms.dedup != nil {
		ms.dedup = NewDedupIndex()
		for _, fm := range snap.FileMetadata {
			ms.dedup.IndexMetadata(fm)
		}
	}

	if ms.hm != nil {
		ms.hm.mu.Lock()
		ms.hm.ChunkServers = make(map[string]*ChunkServerInfo)
		ms.hm.pq = ms.hm.pq[:0]
		for _, hb := range snap.Heartbeats {
			req := &pb.HeartbeatRequest{
				ServerId:     hb.ServerID,
				FreeSpace:    hb.FreeSpace,
				TotalSpace:   hb.TotalSpace,
				CpuUsage:     hb.CPUUsage,
				MemoryUsage:  hb.MemoryUsage,
				NetworkUsage: hb.NetworkUsage,
				Load:         hb.Load,
				ChunkIds:     hb.StoredChunks,
			}
			info := &ChunkServerInfo{
				ServerID:      hb.ServerID,
				FreeSpace:     hb.FreeSpace,
				TotalSpace:    hb.TotalSpace,
				StoredChunks:  hb.StoredChunks,
				CPUUsage:      hb.CPUUsage,
				MemoryUsage:   hb.MemoryUsage,
				NetworkUsage:  hb.NetworkUsage,
				Load:          hb.Load,
				LastHeartbeat: time.Unix(hb.LastHeartbeat, 0),
			}
			ms.hm.ChunkServers[hb.ServerID] = info
			score := ms.hm.calculateScore(info)
			ms.hm.updateOrPushServerScore(hb.ServerID, score, req)
		}
		ms.hm.mu.Unlock()
	}

	ms.lastApplied.Store(snap.Seq)
	go ms.persistSnapshotToMongo(snap)
	log.Printf("📥 restored snapshot at seq=%d files=%d servers=%d", snap.Seq, len(snap.FileMetadata), len(snap.ChunkServers))
}

func (ms *MasterServer) persistSnapshotToMongo(snap *MasterSnapshot) {
	if ms.db == nil || snap == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for _, fm := range snap.FileMetadata {
		_, err := ms.db.Collection("file_metadata").ReplaceOne(ctx, bson.M{"_id": fm.ID}, fm, options.Replace().SetUpsert(true))
		if err != nil {
			log.Printf("⚠️ snapshot file persist: %v", err)
		}
	}
	for id, addr := range snap.ServerAddresses {
		_, err := ms.db.Collection("server_status").UpdateOne(ctx, bson.M{"server_id": id}, bson.M{"$set": bson.M{"server_id": id, "address": addr, "active": true}}, options.Update().SetUpsert(true))
		if err != nil {
			log.Printf("⚠️ snapshot server persist: %v", err)
		}
	}
}

func (ms *MasterServer) runSnapshotLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		<-ticker.C
		if !ms.IsPrimary() {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := ms.writeSnapshot(ctx); err != nil {
			log.Printf("⚠️ snapshot failed: %v", err)
		}
		cancel()
	}
}

func (ms *MasterServer) maybeSnapshot(ctx context.Context) {
	if ms.eventLog == nil || ms.eventLog.LastSeq()%100 != 0 {
		return
	}
	if err := ms.writeSnapshot(ctx); err != nil {
		log.Printf("⚠️ snapshot failed: %v", err)
	}
}
