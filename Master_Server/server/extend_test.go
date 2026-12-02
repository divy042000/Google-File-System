package server

import (
	"testing"

	pb "master_server/proto"
)

func TestValidateNewChunks(t *testing.T) {
	if err := validateNewChunks(nil, nil, 0, 0); err == nil {
		t.Fatal("empty chunks accepted")
	}
	if err := validateNewChunks([]int64{}, []string{}, 0, 0); err == nil {
		t.Fatal("empty slices accepted")
	}
	if err := validateNewChunks([]int64{4}, []string{"a", "b"}, 1, 4); err == nil {
		t.Fatal("mismatched hash count accepted")
	}
	if err := validateNewChunks([]int64{4}, []string{"a"}, 2, 4); err == nil {
		t.Fatal("mismatched chunk count accepted")
	}
	if err := validateNewChunks([]int64{4}, []string{""}, 1, 4); err == nil {
		t.Fatal("empty hash accepted")
	}
	if err := validateNewChunks([]int64{0}, []string{"a"}, 1, 0); err == nil {
		t.Fatal("zero chunk size accepted")
	}
	if err := validateNewChunks([]int64{4, 6}, []string{"a", "b"}, 2, 9); err == nil {
		t.Fatal("total_size mismatch accepted")
	}
	if err := validateNewChunks([]int64{4, 6}, []string{"a", "b"}, 2, 10); err != nil {
		t.Fatal(err)
	}
}

func TestExtendMetadataKeepsTheSameFile(t *testing.T) {
	existing := FileMetadata{
		ID:               "file_alice_notes",
		FileName:         "/data/team-a/notes",
		ClientId:         "alice",
		TotalSize:        10,
		ChunkCount:       1,
		ChunkSizes:       []int64{10},
		ChunkHashes:      []string{"old"},
		ChunkAssignments: []ChunkPacket{{ChunkIndex: 0, ChunkHash: "old", LeaderAddress: "leader-0"}},
	}
	updated, err := extendMetadata(existing, []int64{4, 6}, []string{"n0", "n1"}, 10, []ChunkPacket{
		{ChunkIndex: 1, ChunkHash: "n0"},
		{ChunkIndex: 2, ChunkHash: "n1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if updated.ID != existing.ID || updated.FileName != existing.FileName || updated.ClientId != existing.ClientId {
		t.Fatalf("extend created a different file: %+v", updated)
	}
	if updated.ChunkCount != 3 || updated.TotalSize != 20 {
		t.Fatalf("size count = %d/%d", updated.TotalSize, updated.ChunkCount)
	}
	if len(updated.ChunkSizes) != 3 || updated.ChunkSizes[0] != 10 || updated.ChunkHashes[2] != "n1" {
		t.Fatalf("chunks = %#v %#v", updated.ChunkSizes, updated.ChunkHashes)
	}
	if len(updated.ChunkAssignments) != 3 || updated.ChunkAssignments[0].ChunkHash != "old" {
		t.Fatalf("assignments replaced the original row: %#v", updated.ChunkAssignments)
	}
	if len(existing.ChunkSizes) != 1 {
		t.Fatal("extend mutated the stored slice in place")
	}
	if _, err := extendMetadata(FileMetadata{}, []int64{1}, []string{"h"}, 1, nil); err == nil {
		t.Fatal("missing file was extended")
	}
}

func TestListFilterIsScopedToOneClient(t *testing.T) {
	if _, err := listFilter(""); err == nil {
		t.Fatal("empty client id listed every file")
	}
	alice, err := listFilter("alice")
	if err != nil {
		t.Fatal(err)
	}
	bob, err := listFilter("bob")
	if err != nil {
		t.Fatal(err)
	}
	if alice["client_id"] != "alice" || bob["client_id"] != "bob" {
		t.Fatalf("filters %#v %#v", alice, bob)
	}
	if _, ok := alice["file_name"]; ok {
		t.Fatal("list filter must not collapse to a single file name")
	}
	if alice["client_id"] == bob["client_id"] {
		t.Fatal("two users collapsed to the same query")
	}
}

func TestRebaseChunkAssignmentsReturnsOnlyNewIndexes(t *testing.T) {
	in := &chunkAssignments{
		packets: []ChunkPacket{
			{ChunkIndex: 0, ChunkHash: "h0", LeaderAddress: "leader", ReplicaAddresses: []string{"r1", "r2"}},
			{ChunkIndex: 1, ChunkHash: "h1", LeaderAddress: "leader", ReplicaAddresses: []string{"r1", "r2"}},
		},
		chunkAssignments: map[int32]*pb.ChunkServers{
			0: {ChunkIndex: 0, ChunkHash: "h0"},
			1: {ChunkIndex: 1, ChunkHash: "h1"},
		},
	}
	rebaseChunkAssignments(in, 3)
	if in.packets[0].ChunkIndex != 3 || in.packets[1].ChunkIndex != 4 {
		t.Fatalf("packet indexes %#v %#v", in.packets[0].ChunkIndex, in.packets[1].ChunkIndex)
	}
	if _, ok := in.chunkAssignments[0]; ok {
		t.Fatal("relative index remained in the new assignment map")
	}
	if in.chunkAssignments[3] == nil || in.chunkAssignments[3].ChunkHash != "h0" || in.chunkAssignments[3].Leader != "leader" {
		t.Fatalf("assignment 3 = %#v", in.chunkAssignments[3])
	}
	if in.chunkAssignments[4] == nil || in.chunkAssignments[4].ChunkIndex != 4 || len(in.chunkAssignments[4].Replicas) != 2 {
		t.Fatalf("assignment 4 = %#v", in.chunkAssignments[4])
	}
}
