package server

import (
	"context"
	"fmt"
	"log"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/options"
	pb "master_server/proto"
)

func (ms *MasterServer) appliedSeq() uint64 {
	v := ms.lastApplied.Load()
	if v == nil {
		return 0
	}
	n, ok := v.(uint64)
	if !ok {
		return 0
	}
	return n
}

func (ms *MasterServer) applyEvent(ctx context.Context, ev EventDoc) error {
	if ev.Seq == 0 {
		return nil
	}
	last := ms.appliedSeq()
	if ev.Seq <= last {
		return nil
	}
	if ev.Seq != last+1 && last != 0 {
		log.Printf("⚠️ applying event seq=%d after lastApplied=%d (gap)", ev.Seq, last)
	}

	var err error
	switch ev.Type {
	case EventChunkServerRegistered:
		err = ms.applyChunkServerRegistered(ctx, ev.Payload)
	case EventFileRegistered:
		err = ms.applyFileRegistered(ctx, ev.Payload)
	case EventChunkReported:
		err = ms.applyChunkReported(ctx, ev.Payload)
	case EventFileDeleted:
		err = ms.applyFileDeleted(ctx, ev.Payload)
	case EventHeartbeatApplied:
		err = ms.applyHeartbeatPayload(ctx, ev.Payload, time.Unix(ev.OccurredAt, 0))
	case EventServerDeactivated:
		err = ms.applyServerDeactivated(ctx, ev.Payload)
	case EventSnapshotMarker:
		err = nil
	case EventDirCreated, EventDirDeleted, EventPathRenamed:
		err = nil
	default:
		log.Printf("⚠️ unknown event type %s seq=%d", ev.Type, ev.Seq)
	}
	if err != nil {
		return err
	}
	ms.lastApplied.Store(ev.Seq)
	if ms.eventLog != nil {
		ms.eventLog.Observe(ev.Seq)
		ms.eventLog.broadcast(ev)
	}
	ms.persistApplied(ctx, ev.Seq)
	return nil
}

func (ms *MasterServer) persistApplied(ctx context.Context, seq uint64) {
	if ms.db == nil {
		return
	}
	_, err := ms.db.Collection("replication_state").UpdateOne(ctx,
		bson.M{"_id": ms.nodeID},
		bson.M{"$set": bson.M{"last_applied": seq, "updated_at": time.Now().Unix()}},
		options.Update().SetUpsert(true),
	)
	if err != nil {
		log.Printf("⚠️ failed to persist last_applied: %v", err)
	}
}

func (ms *MasterServer) loadLastApplied(ctx context.Context) uint64 {
	if ms.db == nil {
		return 0
	}
	var doc struct {
		LastApplied uint64 `bson:"last_applied"`
	}
	err := ms.db.Collection("replication_state").FindOne(ctx, bson.M{"_id": ms.nodeID}).Decode(&doc)
	if err != nil {
		return 0
	}
	ms.lastApplied.Store(doc.LastApplied)
	return doc.LastApplied
}

func (ms *MasterServer) applyChunkServerRegistered(ctx context.Context, payload []byte) error {
	var p ChunkServerRegisteredPayload
	if err := bson.Unmarshal(payload, &p); err != nil {
		return err
	}
	ms.dataManager.serverSpaces.Lock()
	exists := false
	for _, id := range ms.dataManager.chunkServers {
		if id == p.ServerID {
			exists = true
			break
		}
	}
	if !exists {
		ms.dataManager.chunkServers = append(ms.dataManager.chunkServers, p.ServerID)
	}
	ms.serverAddresses[p.ServerID] = p.Address
	if _, ok := ms.dataManager.serverSpaces.m[p.ServerID]; !ok {
		ms.dataManager.serverSpaces.m[p.ServerID] = int64(0)
	}
	ms.dataManager.serverSpaces.Unlock()

	_, err := ms.db.Collection("server_status").UpdateOne(ctx,
		bson.M{"server_id": p.ServerID},
		bson.M{"$set": bson.M{"server_id": p.ServerID, "address": p.Address, "active": true}},
		options.Update().SetUpsert(true),
	)
	return err
}

func (ms *MasterServer) applyFileRegistered(ctx context.Context, payload []byte) error {
	var meta FileMetadata
	if err := bson.Unmarshal(payload, &meta); err != nil {
		return err
	}
	clientFileKey := fmt.Sprintf("%s_%s", meta.ClientId, meta.FileName)
	ms.dataManager.clientFileMap.Lock()
	ms.dataManager.clientFileMap.m[clientFileKey] = meta.ID
	ms.dataManager.clientFileMap.Unlock()
	ms.dataManager.fileMetadata.Lock()
	ms.dataManager.fileMetadata.m[meta.ID] = meta
	ms.dataManager.fileMetadata.Unlock()
	if ms.dedup != nil {
		ms.dedup.IndexMetadata(meta)
	}

	_, err := ms.db.Collection("file_metadata").ReplaceOne(ctx, bson.M{"_id": meta.ID}, meta, options.Replace().SetUpsert(true))
	return err
}

func (ms *MasterServer) applyChunkReported(ctx context.Context, payload []byte) error {
	var p ChunkReportedPayload
	if err := bson.Unmarshal(payload, &p); err != nil {
		return err
	}
	_, err := ms.db.Collection("chunk_reports").InsertOne(ctx, ChunkReport{
		ChunkId:   p.ChunkId,
		ServerId:  p.ServerId,
		Timestamp: time.Now().Unix(),
	})
	return err
}

func (ms *MasterServer) applyFileDeleted(ctx context.Context, payload []byte) error {
	var p FileDeletedPayload
	if err := bson.Unmarshal(payload, &p); err != nil {
		return err
	}
	var metadata FileMetadata
	err := ms.db.Collection("file_metadata").FindOne(ctx, bson.M{"file_name": p.FileName}).Decode(&metadata)
	if err == nil {
		key := fmt.Sprintf("%s_%s", metadata.ClientId, metadata.FileName)
		ms.dataManager.clientFileMap.Lock()
		delete(ms.dataManager.clientFileMap.m, key)
		ms.dataManager.clientFileMap.Unlock()
		ms.dataManager.fileMetadata.Lock()
		delete(ms.dataManager.fileMetadata.m, metadata.ID)
		ms.dataManager.fileMetadata.Unlock()
	}
	_, delErr := ms.db.Collection("file_metadata").DeleteOne(ctx, bson.M{"file_name": p.FileName})
	return delErr
}

func (ms *MasterServer) applyHeartbeatPayload(ctx context.Context, payload []byte, ts time.Time) error {
	var p HeartbeatAppliedPayload
	if err := bson.Unmarshal(payload, &p); err != nil {
		return err
	}
	req := &pb.HeartbeatRequest{
		ServerId:     p.ServerId,
		StoragePath:  p.StoragePath,
		FreeSpace:    p.FreeSpace,
		TotalSpace:   p.TotalSpace,
		CpuUsage:     p.CPUUsage,
		MemoryUsage:  p.MemoryUsage,
		NetworkUsage: p.NetworkUsage,
		Load:         p.Load,
		ChunkIds:     p.ChunkIds,
	}
	return ms.hm.applyHeartbeat(ctx, req, ts, true, false)
}

func (ms *MasterServer) applyServerDeactivated(ctx context.Context, payload []byte) error {
	var p ServerDeactivatedPayload
	if err := bson.Unmarshal(payload, &p); err != nil {
		return err
	}
	ms.hm.deactivateServer(ctx, p.ServerID)
	return nil
}

func (ms *MasterServer) appendEvent(ctx context.Context, typ string, payload interface{}) error {
	if ms.eventLog == nil || !ms.IsPrimary() {
		return nil
	}
	raw, err := bson.Marshal(payload)
	if err != nil {
		log.Printf("❌ marshal event %s: %v", typ, err)
		return err
	}
	epoch := int64(1)
	if ms.lease != nil {
		epoch = ms.lease.Epoch()
	}
	if _, err := ms.eventLog.Append(ctx, epoch, typ, raw); err != nil {
		log.Printf("❌ append event %s: %v", typ, err)
		return err
	}
	ms.maybeSnapshot(ctx)
	return nil
}
