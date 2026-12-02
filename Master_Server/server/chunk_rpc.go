package server

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

const (
	chunkServiceDownloadFullMethod = "/proto.ChunkService/DownloadChunk"
	chunkServiceSendFullMethod     = "/proto.ChunkService/SendChunk"
	chunkServiceDeleteFullMethod   = "/proto.ChunkService/DeleteChunk"
	chunkRPCMaxMsgSize             = 64 * 1024 * 1024
)

var chunkRPCFile protoreflect.FileDescriptor

func init() {
	tStr := descriptorpb.FieldDescriptorProto_TYPE_STRING
	tI32 := descriptorpb.FieldDescriptorProto_TYPE_INT32
	tBytes := descriptorpb.FieldDescriptorProto_TYPE_BYTES
	tBool := descriptorpb.FieldDescriptorProto_TYPE_BOOL
	opt := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL
	rep := descriptorpb.FieldDescriptorProto_LABEL_REPEATED

	fd := &descriptorpb.FileDescriptorProto{
		Name:    spPtr("chunk_rpc.proto"),
		Package: spPtr("proto"),
		Syntax:  spPtr("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: spPtr("DownloadRequest"),
				Field: []*descriptorpb.FieldDescriptorProto{
					rpcField("chunk_hash", 1, tStr, opt),
					rpcField("chunk_index", 2, tI32, opt),
				},
			},
			{
				Name: spPtr("DownloadResponse"),
				Field: []*descriptorpb.FieldDescriptorProto{
					rpcField("chunk_hash", 1, tStr, opt),
					rpcField("chunk_index", 2, tI32, opt),
					rpcField("data", 3, tBytes, opt),
					rpcField("success", 4, tBool, opt),
					rpcField("message", 5, tStr, opt),
				},
			},
			{
				Name: spPtr("ReplicationRequest"),
				Field: []*descriptorpb.FieldDescriptorProto{
					rpcField("file_id", 1, tStr, opt),
					rpcField("chunk_hash", 2, tStr, opt),
					rpcField("chunk_index", 3, tI32, opt),
					rpcField("data", 4, tBytes, opt),
					rpcField("followers", 5, tStr, rep),
				},
			},
			{
				Name: spPtr("ReplicationResponse"),
				Field: []*descriptorpb.FieldDescriptorProto{
					rpcField("success", 1, tBool, opt),
					rpcField("message", 2, tStr, opt),
					rpcField("chunk_hash", 3, tStr, opt),
				},
			},
			{
				Name: spPtr("DeleteChunkRequest"),
				Field: []*descriptorpb.FieldDescriptorProto{
					rpcField("chunk_id", 1, tStr, opt),
				},
			},
			{
				Name: spPtr("DeleteChunkResponse"),
				Field: []*descriptorpb.FieldDescriptorProto{
					rpcField("success", 1, tBool, opt),
					rpcField("message", 2, tStr, opt),
				},
			},
		},
	}
	file, err := protodesc.NewFile(fd, nil)
	if err != nil {
		panic(err)
	}
	chunkRPCFile = file
}

func spPtr(v string) *string { return &v }

func rpcField(name string, num int32, t descriptorpb.FieldDescriptorProto_Type, label descriptorpb.FieldDescriptorProto_Label) *descriptorpb.FieldDescriptorProto {
	return &descriptorpb.FieldDescriptorProto{
		Name:     spPtr(name),
		Number:   int32Ptr(num),
		Label:    &label,
		Type:     &t,
		JsonName: spPtr(name),
	}
}

func int32Ptr(v int32) *int32 { return &v }

func chunkMsg(name protoreflect.Name) *dynamicpb.Message {
	md := chunkRPCFile.Messages().ByName(name)
	if md == nil {
		panic("missing message " + string(name))
	}
	return dynamicpb.NewMessage(md)
}

func setChunkStr(m *dynamicpb.Message, name protoreflect.Name, v string) {
	if v == "" {
		return
	}
	m.Set(m.Descriptor().Fields().ByName(name), protoreflect.ValueOfString(v))
}

func setChunkI32(m *dynamicpb.Message, name protoreflect.Name, v int32) {
	if v == 0 {
		return
	}
	m.Set(m.Descriptor().Fields().ByName(name), protoreflect.ValueOfInt32(v))
}

func setChunkBytes(m *dynamicpb.Message, name protoreflect.Name, v []byte) {
	if len(v) == 0 {
		return
	}
	m.Set(m.Descriptor().Fields().ByName(name), protoreflect.ValueOfBytes(v))
}

func getChunkStr(m protoreflect.Message, name protoreflect.Name) string {
	fd := m.Descriptor().Fields().ByName(name)
	if fd == nil || !m.Has(fd) {
		return ""
	}
	return m.Get(fd).String()
}

func getChunkBytes(m protoreflect.Message, name protoreflect.Name) []byte {
	fd := m.Descriptor().Fields().ByName(name)
	if fd == nil || !m.Has(fd) {
		return nil
	}
	return m.Get(fd).Bytes()
}

func getChunkBool(m protoreflect.Message, name protoreflect.Name) bool {
	fd := m.Descriptor().Fields().ByName(name)
	if fd == nil || !m.Has(fd) {
		return false
	}
	return m.Get(fd).Bool()
}

func dialChunkServer(addr string) (*grpc.ClientConn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return grpc.DialContext(ctx, addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(chunkRPCMaxMsgSize),
			grpc.MaxCallSendMsgSize(chunkRPCMaxMsgSize),
		),
	)
}

func downloadChunkFromServer(ctx context.Context, addr, chunkHash string, chunkIndex int32) ([]byte, error) {
	conn, err := dialChunkServer(addr)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", addr, err)
	}
	defer conn.Close()

	req := chunkMsg("DownloadRequest")
	setChunkStr(req, "chunk_hash", chunkHash)
	setChunkI32(req, "chunk_index", chunkIndex)
	out := chunkMsg("DownloadResponse")
	callCtx := serviceTokenContext(ctx)
	if err := conn.Invoke(callCtx, chunkServiceDownloadFullMethod, req, out); err != nil {
		return nil, err
	}
	if !getChunkBool(out, "success") {
		return nil, fmt.Errorf("download failed: %s", getChunkStr(out, "message"))
	}
	return getChunkBytes(out, "data"), nil
}

func sendChunkToServer(ctx context.Context, addr, fileID, chunkHash string, chunkIndex int32, data []byte) error {
	conn, err := dialChunkServer(addr)
	if err != nil {
		return fmt.Errorf("dial %s: %w", addr, err)
	}
	defer conn.Close()

	req := chunkMsg("ReplicationRequest")
	setChunkStr(req, "file_id", fileID)
	setChunkStr(req, "chunk_hash", chunkHash)
	setChunkI32(req, "chunk_index", chunkIndex)
	setChunkBytes(req, "data", data)
	out := chunkMsg("ReplicationResponse")
	callCtx := serviceTokenContext(ctx)
	if err := conn.Invoke(callCtx, chunkServiceSendFullMethod, req, out); err != nil {
		return err
	}
	if !getChunkBool(out, "success") {
		return fmt.Errorf("send failed: %s", getChunkStr(out, "message"))
	}
	return nil
}

// deleteChunkOnServer calls ChunkService.DeleteChunk on a chunk server (not MasterService).
func deleteChunkOnServer(ctx context.Context, addr, chunkID string) error {
	conn, err := dialChunkServer(addr)
	if err != nil {
		return fmt.Errorf("dial %s: %w", addr, err)
	}
	defer conn.Close()

	req := chunkMsg("DeleteChunkRequest")
	setChunkStr(req, "chunk_id", chunkID)
	out := chunkMsg("DeleteChunkResponse")
	callCtx := serviceTokenContext(ctx)
	if err := conn.Invoke(callCtx, chunkServiceDeleteFullMethod, req, out); err != nil {
		return err
	}
	if !getChunkBool(out, "success") {
		return fmt.Errorf("delete failed: %s", getChunkStr(out, "message"))
	}
	return nil
}
