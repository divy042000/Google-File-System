package server

import (
	"context"
	"log"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

// runCompactionPass drops zero-refcount chunk_refs leftovers and forgets stale dedup entries.
func (ms *MasterServer) runCompactionPass() {
	if ms == nil || !ms.IsPrimary() || ms.db == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	if err := ms.rebuildChunkRefsFromMetadata(ctx); err != nil {
		log.Printf("⚠️ compaction rebuild refs: %v", err)
	}

	// Drop any chunk_refs with non-positive count (defensive).
	res, err := ms.db.Collection(chunkRefsCollection).DeleteMany(ctx, bson.M{"count": bson.M{"$lte": 0}})
	if err != nil {
		log.Printf("⚠️ compaction delete zero refs: %v", err)
	} else if res.DeletedCount > 0 {
		log.Printf("🗜️ compaction removed %d zero-refcount docs", res.DeletedCount)
	}

	// Rebuild in-memory dedup from file_metadata.
	if ms.dedup != nil {
		cur, err := ms.db.Collection("file_metadata").Find(ctx, bson.M{})
		if err == nil {
			ms.dedup = NewDedupIndex()
			for cur.Next(ctx) {
				var meta FileMetadata
				if cur.Decode(&meta) == nil {
					ms.dedup.IndexMetadata(meta)
				}
			}
			_ = cur.Close(ctx)
		}
	}
	log.Printf("🗜️ compaction pass complete")
}

// StartCompactionLoop periodically compacts content-address indexes.
func (ms *MasterServer) StartCompactionLoop() {
	go func() {
		ticker := time.NewTicker(30 * time.Minute)
		defer ticker.Stop()
		time.Sleep(2 * time.Minute)
		ms.runCompactionPass()
		for range ticker.C {
			ms.runCompactionPass()
		}
	}()
}
