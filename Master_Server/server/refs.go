package server

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const chunkRefsCollection = "chunk_refs"

// ChunkRefDoc tracks how many files still reference a content hash.
type ChunkRefDoc struct {
	Hash     string   `bson:"_id"`
	Count    int64    `bson:"count"`
	Leader   string   `bson:"leader,omitempty"`
	Replicas []string `bson:"replicas,omitempty"`
	Updated  int64    `bson:"updated_at"`
}

func (ms *MasterServer) chunkRefs() *mongo.Collection {
	if ms == nil || ms.db == nil {
		return nil
	}
	return ms.db.Collection(chunkRefsCollection)
}

// addChunkRefsForMetadata increments refcount once per unique hash on the file.
func (ms *MasterServer) addChunkRefsForMetadata(ctx context.Context, meta FileMetadata) error {
	seen := map[string]ChunkPacket{}
	for _, p := range meta.ChunkAssignments {
		if p.ChunkHash == "" {
			continue
		}
		if _, ok := seen[p.ChunkHash]; !ok {
			seen[p.ChunkHash] = p
		}
	}
	for hash, p := range seen {
		if err := ms.incChunkRef(ctx, hash, locationsFromPacket(p)); err != nil {
			return err
		}
	}
	return nil
}

// addChunkRefsForPackets increments refs for newly appended packets only.
func (ms *MasterServer) addChunkRefsForPackets(ctx context.Context, packets []ChunkPacket) error {
	seen := map[string]ChunkPacket{}
	for _, p := range packets {
		if p.ChunkHash == "" {
			continue
		}
		if _, ok := seen[p.ChunkHash]; !ok {
			seen[p.ChunkHash] = p
		}
	}
	for hash, p := range seen {
		if err := ms.incChunkRef(ctx, hash, locationsFromPacket(p)); err != nil {
			return err
		}
	}
	return nil
}

func (ms *MasterServer) incChunkRef(ctx context.Context, hash string, loc ChunkLocations) error {
	col := ms.chunkRefs()
	if col == nil || hash == "" {
		return nil
	}
	now := time.Now().Unix()
	_, err := col.UpdateOne(ctx,
		bson.M{"_id": hash},
		bson.M{
			"$inc": bson.M{"count": int64(1)},
			"$set": bson.M{
				"leader":     loc.Leader,
				"replicas":   loc.Replicas,
				"updated_at": now,
			},
			"$setOnInsert": bson.M{"_id": hash},
		},
		options.Update().SetUpsert(true),
	)
	return err
}

// releaseChunkRef decrements the refcount for hash and returns the remaining count.
// When the document is missing, remaining is 0 (safe to delete).
func (ms *MasterServer) releaseChunkRef(ctx context.Context, hash string) (int64, error) {
	col := ms.chunkRefs()
	if col == nil || hash == "" {
		return 0, nil
	}
	var before ChunkRefDoc
	err := col.FindOne(ctx, bson.M{"_id": hash}).Decode(&before)
	if err == mongo.ErrNoDocuments {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if before.Count <= 1 {
		_, err = col.DeleteOne(ctx, bson.M{"_id": hash})
		return 0, err
	}
	res, err := col.UpdateOne(ctx,
		bson.M{"_id": hash, "count": bson.M{"$gt": 1}},
		bson.M{"$inc": bson.M{"count": int64(-1)}, "$set": bson.M{"updated_at": time.Now().Unix()}},
	)
	if err != nil {
		return 0, err
	}
	if res.MatchedCount == 0 {
		_, _ = col.DeleteOne(ctx, bson.M{"_id": hash})
		return 0, nil
	}
	return before.Count - 1, nil
}

// rebuildChunkRefsFromMetadata recomputes refcounts from file_metadata (startup/failover safety).
func (ms *MasterServer) rebuildChunkRefsFromMetadata(ctx context.Context) error {
	col := ms.chunkRefs()
	if col == nil || ms.db == nil {
		return nil
	}
	cur, err := ms.db.Collection("file_metadata").Find(ctx, bson.M{})
	if err != nil {
		return fmt.Errorf("list file_metadata: %w", err)
	}
	defer cur.Close(ctx)

	counts := map[string]ChunkLocations{}
	tally := map[string]int64{}
	for cur.Next(ctx) {
		var meta FileMetadata
		if err := cur.Decode(&meta); err != nil {
			continue
		}
		seen := map[string]bool{}
		for _, p := range meta.ChunkAssignments {
			if p.ChunkHash == "" || seen[p.ChunkHash] {
				continue
			}
			seen[p.ChunkHash] = true
			tally[p.ChunkHash]++
			counts[p.ChunkHash] = locationsFromPacket(p)
		}
	}
	if err := cur.Err(); err != nil {
		return err
	}
	if _, err := col.DeleteMany(ctx, bson.M{}); err != nil {
		return err
	}
	now := time.Now().Unix()
	for hash, n := range tally {
		loc := counts[hash]
		_, err := col.InsertOne(ctx, ChunkRefDoc{
			Hash:     hash,
			Count:    n,
			Leader:   loc.Leader,
			Replicas: loc.Replicas,
			Updated:  now,
		})
		if err != nil {
			return err
		}
	}
	return nil
}
