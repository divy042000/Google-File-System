package server

import (
	"context"
	"fmt"
	"log"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "master_server/proto"
)

// validateNewChunks rejects an empty or inconsistent append payload.
// totalSize is the byte length of the new chunks, and count is how many there are.
func validateNewChunks(sizes []int64, hashes []string, count int32, totalSize int64) error {
	if len(sizes) == 0 || len(hashes) == 0 {
		return fmt.Errorf("chunk sizes and hashes are required")
	}
	if len(sizes) != len(hashes) || int(count) != len(sizes) {
		return fmt.Errorf("chunk sizes, hashes, and count are inconsistent")
	}
	var sum int64
	for i := range sizes {
		if sizes[i] <= 0 || hashes[i] == "" {
			return fmt.Errorf("chunk sizes and hashes are inconsistent")
		}
		sum += sizes[i]
	}
	if totalSize != sum {
		return fmt.Errorf("total_size does not match chunk sizes")
	}
	return nil
}

// listFilter selects one caller's files. An empty client id is rejected so a
// list cannot return every user.
func listFilter(clientID string) (bson.M, error) {
	if clientID == "" {
		return nil, fmt.Errorf("client_id is required")
	}
	return bson.M{"client_id": clientID}, nil
}

// extendMetadata appends new chunk records onto the existing file. The file id
// is unchanged, so the caller updates that row instead of inserting another.
func extendMetadata(existing FileMetadata, sizes []int64, hashes []string, added int64, packets []ChunkPacket) (FileMetadata, error) {
	if existing.ID == "" || existing.FileName == "" || existing.ClientId == "" {
		return FileMetadata{}, fmt.Errorf("file not found")
	}
	existing.ChunkSizes = append(append([]int64{}, existing.ChunkSizes...), sizes...)
	existing.ChunkHashes = append(append([]string{}, existing.ChunkHashes...), hashes...)
	existing.ChunkAssignments = append(append([]ChunkPacket{}, existing.ChunkAssignments...), packets...)
	existing.ChunkCount += int32(len(sizes))
	existing.TotalSize += added
	return existing, nil
}

// rebaseChunkAssignments shifts placement indexes so new chunks continue after
// the chunks already stored for the file.
func rebaseChunkAssignments(in *chunkAssignments, base int32) {
	if in == nil || base == 0 {
		return
	}
	shifted := make(map[int32]*pb.ChunkServers, len(in.packets))
	for i := range in.packets {
		in.packets[i].ChunkIndex += base
		cs := in.packets[i].ToProtoChunkServers()
		shifted[in.packets[i].ChunkIndex] = cs
	}
	in.chunkAssignments = shifted
}

func (ms *MasterServer) processAppendFileJob(req *pb.AppendFileRequest) (*pb.AppendFileResponse, error) {
	if req == nil || req.FileName == "" || req.ClientId == "" {
		return nil, status.Errorf(codes.InvalidArgument, "file_name and client_id are required")
	}
	if err := validateNewChunks(req.ChunkSizes, req.ChunkHashes, req.ChunkCount, req.TotalSize); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%s", err.Error())
	}
	if _, err := ms.fileLeases.Acquire(req.FileName, req.ClientId, "", 2*time.Minute); err != nil {
		return nil, status.Errorf(codes.Aborted, "write lease: %v", err)
	}
	defer ms.fileLeases.Release(req.FileName, req.ClientId)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var existing FileMetadata
	err := ms.db.Collection("file_metadata").FindOne(ctx, fileQuery(req.FileName, req.ClientId)).Decode(&existing)
	if err != nil || existing.ID == "" || existing.ClientId != req.ClientId {
		return nil, status.Errorf(codes.NotFound, "file not found")
	}

	placed, err := ms.assignChunks(&pb.RegisterFileRequest{
		FileName:    req.FileName,
		TotalSize:   req.TotalSize,
		ChunkCount:  req.ChunkCount,
		ChunkSizes:  req.ChunkSizes,
		ChunkHashes: req.ChunkHashes,
		ClientId:    req.ClientId,
	}, existing.ID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to assign chunks: %v", err)
	}
	rebaseChunkAssignments(placed, existing.ChunkCount)

	updated, err := extendMetadata(existing, req.ChunkSizes, req.ChunkHashes, req.TotalSize, placed.packets)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "%s", err.Error())
	}
	res, err := ms.db.Collection("file_metadata").UpdateOne(ctx, bson.M{
		"_id":       existing.ID,
		"file_name": req.FileName,
		"client_id": req.ClientId,
	}, bson.M{"$set": bson.M{
		"total_size":        updated.TotalSize,
		"chunk_count":       updated.ChunkCount,
		"chunk_sizes":       updated.ChunkSizes,
		"chunk_hashes":      updated.ChunkHashes,
		"chunk_assignments": updated.ChunkAssignments,
	}})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "store file metadata: %v", err)
	}
	if res.MatchedCount == 0 {
		return nil, status.Errorf(codes.NotFound, "file not found")
	}

	ms.dataManager.fileMetadata.Lock()
	ms.dataManager.fileMetadata.m[existing.ID] = updated
	ms.dataManager.fileMetadata.Unlock()
	if ms.dedup != nil {
		ms.dedup.IndexMetadata(updated)
	}
	if err := ms.addChunkRefsForPackets(ctx, placed.packets); err != nil {
		log.Printf("⚠️ failed to bump chunk refs on append: %v", err)
	}
	ms.dataManager.clientFileMap.Lock()
	ms.dataManager.clientFileMap.m[fmt.Sprintf("%s_%s", req.ClientId, req.FileName)] = existing.ID
	ms.dataManager.clientFileMap.Unlock()
	if err := ms.appendEvent(ctx, EventFileRegistered, updated); err != nil {
		log.Printf("append event: %v", err)
	}
	ms.recordSyncEvent("put", updated.FileName, "", updated.ClientId, "", time.Now().UnixNano(), updated.TotalSize, updated.ChunkHashes)

	return &pb.AppendFileResponse{
		FileId:           existing.ID,
		ChunkAssignments: placed.chunkAssignments,
		Success:          true,
		Message:          "file extended",
	}, nil
}

func (ms *MasterServer) processListFilesJob(req *pb.ListFilesRequest) (*pb.ListFilesResponse, error) {
	if req == nil {
		return nil, status.Errorf(codes.InvalidArgument, "client_id is required")
	}
	q, err := listFilter(req.ClientId)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%s", err.Error())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cur, err := ms.db.Collection("file_metadata").Find(ctx, q)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list files: %v", err)
	}
	defer cur.Close(ctx)

	files := make([]*pb.ListedFile, 0)
	for cur.Next(ctx) {
		var meta FileMetadata
		if err := cur.Decode(&meta); err != nil {
			return nil, status.Errorf(codes.Internal, "list files: %v", err)
		}
		if meta.ClientId != req.ClientId {
			continue
		}
		files = append(files, &pb.ListedFile{
			FileName:   meta.FileName,
			FileId:     meta.ID,
			TotalSize:  meta.TotalSize,
			ChunkCount: meta.ChunkCount,
		})
	}
	if err := cur.Err(); err != nil {
		return nil, status.Errorf(codes.Internal, "list files: %v", err)
	}
	return &pb.ListFilesResponse{Files: files, Success: true, Message: "ok"}, nil
}
