package server

import "testing"

func TestReleaseChunkRefLogicWithNilDB(t *testing.T) {
	ms := &MasterServer{}
	remaining, err := ms.releaseChunkRef(nil, "hash")
	if err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("nil db remaining=%d", remaining)
	}
	if err := ms.addChunkRefsForMetadata(nil, FileMetadata{
		ChunkAssignments: []ChunkPacket{{ChunkHash: "a"}, {ChunkHash: "a"}},
	}); err != nil {
		t.Fatal(err)
	}
}

func TestUniqueHashesInMetadata(t *testing.T) {
	meta := FileMetadata{
		ChunkAssignments: []ChunkPacket{
			{ChunkHash: "shared", ChunkIndex: 0, LeaderAddress: "L"},
			{ChunkHash: "shared", ChunkIndex: 1, LeaderAddress: "L"},
			{ChunkHash: "other", ChunkIndex: 2, LeaderAddress: "L2"},
		},
	}
	seen := map[string]bool{}
	for _, p := range meta.ChunkAssignments {
		seen[p.ChunkHash] = true
	}
	if len(seen) != 2 {
		t.Fatalf("unique hashes = %d", len(seen))
	}
}
