package server

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const orphanCandidatesCollection = "orphan_candidates"

// StartOrphanGCLoop reconciles heartbeat-reported chunks against master inventory.
func (ms *MasterServer) StartOrphanGCLoop() {
	go ms.orphanGCLoop()
}

func (ms *MasterServer) orphanGCLoop() {
	interval := orphanGCInterval()
	log.Printf("🧹 orphan GC loop interval=%s", interval)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	time.Sleep(45 * time.Second)
	ms.runOrphanGCPass()
	for range ticker.C {
		ms.runOrphanGCPass()
	}
}

func orphanGCInterval() time.Duration {
	raw := os.Getenv("ORPHAN_GC_INTERVAL_SEC")
	if raw == "" {
		return 300 * time.Second
	}
	sec, err := strconv.Atoi(raw)
	if err != nil || sec <= 0 {
		return 300 * time.Second
	}
	return time.Duration(sec) * time.Second
}

func orphanGraceSeconds() int64 {
	raw := os.Getenv("ORPHAN_GC_GRACE_SEC")
	if raw == "" {
		return 600
	}
	sec, err := strconv.Atoi(raw)
	if err != nil || sec < 0 {
		return 600
	}
	return int64(sec)
}

func (ms *MasterServer) runOrphanGCPass() {
	if ms == nil || !ms.IsPrimary() || ms.db == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := ms.gcOrphanChunks(ctx); err != nil {
		log.Printf("⚠️ orphan GC pass failed: %v", err)
	}
}

func (ms *MasterServer) assignedChunkIDs(ctx context.Context) (map[string]bool, error) {
	out := map[string]bool{}
	cur, err := ms.db.Collection("file_metadata").Find(ctx, bson.M{})
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	for cur.Next(ctx) {
		var meta FileMetadata
		if err := cur.Decode(&meta); err != nil {
			continue
		}
		for _, p := range meta.ChunkAssignments {
			if p.ChunkHash == "" {
				continue
			}
			out[fmt.Sprintf("%s_%d", p.ChunkHash, p.ChunkIndex)] = true
		}
	}
	return out, cur.Err()
}

func (ms *MasterServer) gcOrphanChunks(ctx context.Context) error {
	assigned, err := ms.assignedChunkIDs(ctx)
	if err != nil {
		return fmt.Errorf("assigned inventory: %w", err)
	}
	holders := ms.chunkHoldersSnapshot()
	addrByServer := ms.addressByServerSnapshot()
	now := time.Now().Unix()
	grace := orphanGraceSeconds()

	deleted := 0
	tracked := 0
	for chunkID, serverIDs := range holders {
		if assigned[chunkID] {
			_, _ = ms.db.Collection(orphanCandidatesCollection).DeleteOne(ctx, bson.M{"_id": chunkID})
			continue
		}
		tracked++
		var cand struct {
			FirstSeen int64 `bson:"first_seen"`
		}
		err := ms.db.Collection(orphanCandidatesCollection).FindOne(ctx, bson.M{"_id": chunkID}).Decode(&cand)
		if err != nil {
			_, _ = ms.db.Collection(orphanCandidatesCollection).UpdateOne(ctx,
				bson.M{"_id": chunkID},
				bson.M{"$set": bson.M{"first_seen": now, "updated_at": now}},
				options.Update().SetUpsert(true),
			)
			continue
		}
		if now-cand.FirstSeen < grace {
			continue
		}
		addrs := make([]string, 0, len(serverIDs))
		for _, sid := range serverIDs {
			if addr := addrByServer[sid]; addr != "" {
				addrs = append(addrs, addr)
			}
		}
		addrs = uniqueNonEmpty(addrs)
		if len(addrs) == 0 {
			continue
		}
		info := ReplicaDeleteInfo{ChunkID: chunkID, ReplicaAddrs: addrs}
		if ms.workerPool != nil {
			ms.workerPool.SubmitJob(Job{Type: DeleteReplicaJob, Data: info})
		}
		_ = ms.persistPendingDelete(ctx, info)
		_, _ = ms.db.Collection(orphanCandidatesCollection).DeleteOne(ctx, bson.M{"_id": chunkID})
		deleted++
		metricOrphanEnqueued.Add(1)
		log.Printf("🧹 orphan GC enqueued delete for %s on %v", chunkID, addrs)
	}
	if tracked > 0 || deleted > 0 {
		log.Printf("🧹 orphan GC pass: candidates=%d enqueued=%d assigned=%d", tracked, deleted, len(assigned))
	}
	return nil
}
