package server

import (
	"context"
	"log"
	"os"
	"strconv"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const pendingDeletesCollection = "pending_deletes"

// PendingDeleteDoc is a durable replica-delete that must be retried until success.
type PendingDeleteDoc struct {
	ChunkID      string   `bson:"_id"`
	ReplicaAddrs []string `bson:"replica_addrs"`
	Attempts     int      `bson:"attempts"`
	NextRetry    int64    `bson:"next_retry"`
	UpdatedAt    int64    `bson:"updated_at"`
}

func (ms *MasterServer) persistPendingDelete(ctx context.Context, info ReplicaDeleteInfo) error {
	if ms == nil || ms.db == nil || info.ChunkID == "" || len(info.ReplicaAddrs) == 0 {
		return nil
	}
	now := time.Now().Unix()
	_, err := ms.db.Collection(pendingDeletesCollection).UpdateOne(ctx,
		bson.M{"_id": info.ChunkID},
		bson.M{
			"$set": bson.M{
				"replica_addrs": uniqueNonEmpty(info.ReplicaAddrs),
				"updated_at":    now,
				"next_retry":    now,
			},
			"$inc":         bson.M{"attempts": 1},
			"$setOnInsert": bson.M{"_id": info.ChunkID},
		},
		options.Update().SetUpsert(true),
	)
	return err
}

func (ms *MasterServer) clearPendingDelete(ctx context.Context, chunkID string) error {
	if ms == nil || ms.db == nil || chunkID == "" {
		return nil
	}
	_, err := ms.db.Collection(pendingDeletesCollection).DeleteOne(ctx, bson.M{"_id": chunkID})
	return err
}

// StartDeleteRetryLoop retries failed chunk deletes from Mongo.
func (ms *MasterServer) StartDeleteRetryLoop() {
	go ms.deleteRetryLoop()
}

func (ms *MasterServer) deleteRetryLoop() {
	interval := deleteRetryInterval()
	log.Printf("🗑️ pending delete retry loop interval=%s", interval)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	time.Sleep(20 * time.Second)
	ms.runDeleteRetryPass()
	for range ticker.C {
		ms.runDeleteRetryPass()
	}
}

func deleteRetryInterval() time.Duration {
	raw := os.Getenv("DELETE_RETRY_INTERVAL_SEC")
	if raw == "" {
		return 60 * time.Second
	}
	sec, err := strconv.Atoi(raw)
	if err != nil || sec <= 0 {
		return 60 * time.Second
	}
	return time.Duration(sec) * time.Second
}

func (ms *MasterServer) runDeleteRetryPass() {
	if ms == nil || !ms.IsPrimary() || ms.db == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	now := time.Now().Unix()
	cur, err := ms.db.Collection(pendingDeletesCollection).Find(ctx, bson.M{
		"next_retry": bson.M{"$lte": now},
	})
	if err != nil {
		log.Printf("⚠️ pending delete scan: %v", err)
		return
	}
	defer cur.Close(ctx)

	retried := 0
	cleared := 0
	for cur.Next(ctx) {
		var doc PendingDeleteDoc
		if err := cur.Decode(&doc); err != nil {
			continue
		}
		retried++
		failed := make([]string, 0)
		for _, addr := range uniqueNonEmpty(doc.ReplicaAddrs) {
			if err := sendChunkDeleteRequest(addr, doc.ChunkID); err != nil {
				failed = append(failed, addr)
			}
		}
		if len(failed) == 0 {
			_ = ms.clearPendingDelete(ctx, doc.ChunkID)
			cleared++
			continue
		}
		backoff := int64(30)
		if doc.Attempts > 0 {
			backoff = int64(30 * doc.Attempts)
			if backoff > 600 {
				backoff = 600
			}
		}
		_, _ = ms.db.Collection(pendingDeletesCollection).UpdateOne(ctx,
			bson.M{"_id": doc.ChunkID},
			bson.M{"$set": bson.M{
				"replica_addrs": failed,
				"next_retry":    time.Now().Unix() + backoff,
				"updated_at":    time.Now().Unix(),
			}, "$inc": bson.M{"attempts": 1}},
		)
	}
	if retried > 0 {
		log.Printf("🗑️ delete retry pass: attempted=%d cleared=%d", retried, cleared)
	}
}
