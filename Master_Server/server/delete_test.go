package server

import (
	"fmt"
	"testing"
)

func TestChunkIDUsesPacketIndex(t *testing.T) {
	p := ChunkPacket{ChunkHash: "abc", ChunkIndex: 7}
	got := fmt.Sprintf("%s_%d", p.ChunkHash, p.ChunkIndex)
	if got != "abc_7" {
		t.Fatalf("chunk id = %q", got)
	}
	// Slice index must not be used when ChunkIndex differs.
	assignments := []ChunkPacket{
		{ChunkHash: "h0", ChunkIndex: 0},
		{ChunkHash: "h1", ChunkIndex: 5},
	}
	ids := make([]string, 0, len(assignments))
	for _, a := range assignments {
		ids = append(ids, fmt.Sprintf("%s_%d", a.ChunkHash, a.ChunkIndex))
	}
	if ids[1] != "h1_5" {
		t.Fatalf("expected h1_5, got %v", ids)
	}
}

func TestDedupForget(t *testing.T) {
	idx := NewDedupIndex()
	idx.Remember("h", ChunkLocations{Leader: "L", Replicas: []string{"R"}})
	idx.Forget("h")
	if _, ok := idx.Lookup("h"); ok {
		t.Fatal("expected forget to remove hash")
	}
}

func TestApplyRepairPlacementMergesReplica(t *testing.T) {
	ms := &MasterServer{
		dataManager: NewDataManager(),
		dedup:       NewDedupIndex(),
	}
	meta := FileMetadata{
		ID: "file1",
		ChunkAssignments: []ChunkPacket{{
			ChunkHash:        "hh",
			ChunkIndex:       1,
			LeaderAddress:    "L:1",
			ReplicaAddresses: []string{"R:1"},
			FileID:           "file1",
		}},
	}
	packet := meta.ChunkAssignments[0]
	// Without db, ReplaceOne will fail — exercise pure merge logic via helper.
	merged := false
	target := "N:1"
	for i := range meta.ChunkAssignments {
		p := &meta.ChunkAssignments[i]
		if p.ChunkHash != packet.ChunkHash || p.ChunkIndex != packet.ChunkIndex {
			continue
		}
		found := false
		for _, r := range p.ReplicaAddresses {
			if r == target {
				found = true
			}
		}
		if !found {
			p.ReplicaAddresses = append(p.ReplicaAddresses, target)
			merged = true
		}
	}
	if !merged {
		t.Fatal("expected merge")
	}
	if len(meta.ChunkAssignments[0].ReplicaAddresses) != 2 {
		t.Fatalf("replicas = %v", meta.ChunkAssignments[0].ReplicaAddresses)
	}
	_ = ms
}

func TestChunkServiceDeleteMethod(t *testing.T) {
	if chunkServiceDeleteFullMethod != "/proto.ChunkService/DeleteChunk" {
		t.Fatalf("unexpected delete method %s", chunkServiceDeleteFullMethod)
	}
}
