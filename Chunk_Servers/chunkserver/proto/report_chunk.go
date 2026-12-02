package __

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

const MasterService_ReportChunk_FullMethodName = "/proto.MasterService/ReportChunk"

// ChunkReport is the client payload for MasterService.ReportChunk.
type ChunkReport struct {
	ChunkId  string
	ServerId string
	Version  int32
}

// ChunkResponse is the master reply for ReportChunk.
type ChunkResponse struct {
	Success bool
	Message string
}

var reportFile protoreflect.FileDescriptor

func init() {
	tStr := descriptorpb.FieldDescriptorProto_TYPE_STRING
	tI32 := descriptorpb.FieldDescriptorProto_TYPE_INT32
	tBool := descriptorpb.FieldDescriptorProto_TYPE_BOOL

	fd := &descriptorpb.FileDescriptorProto{
		Name:    sp("report_chunk.proto"),
		Package: sp("proto"),
		Syntax:  sp("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: sp("ChunkReport"),
				Field: []*descriptorpb.FieldDescriptorProto{
					field("chunk_id", 1, tStr),
					field("server_id", 2, tStr),
					field("version", 3, tI32),
				},
			},
			{
				Name: sp("ChunkResponse"),
				Field: []*descriptorpb.FieldDescriptorProto{
					field("success", 1, tBool),
					field("message", 2, tStr),
				},
			},
		},
	}
	file, err := protodesc.NewFile(fd, nil)
	if err != nil {
		panic(err)
	}
	reportFile = file
}

func reportMsg(name protoreflect.Name) *dynamicpb.Message {
	md := reportFile.Messages().ByName(name)
	if md == nil {
		panic("missing message " + string(name))
	}
	return dynamicpb.NewMessage(md)
}

func setI32(m *dynamicpb.Message, name protoreflect.Name, v int32) {
	if v == 0 {
		return
	}
	m.Set(m.Descriptor().Fields().ByName(name), protoreflect.ValueOfInt32(v))
}

func setBool(m *dynamicpb.Message, name protoreflect.Name, v bool) {
	if !v {
		return
	}
	m.Set(m.Descriptor().Fields().ByName(name), protoreflect.ValueOfBool(v))
}

func getBool(m protoreflect.Message, name protoreflect.Name) bool {
	fd := m.Descriptor().Fields().ByName(name)
	if fd == nil || !m.Has(fd) {
		return false
	}
	return m.Get(fd).Bool()
}

func (r *ChunkReport) toProto() *dynamicpb.Message {
	m := reportMsg("ChunkReport")
	setStr(m, "chunk_id", r.ChunkId)
	setStr(m, "server_id", r.ServerId)
	setI32(m, "version", r.Version)
	return m
}

func chunkResponseFromProto(m *dynamicpb.Message) *ChunkResponse {
	return &ChunkResponse{
		Success: getBool(m, "success"),
		Message: getStr(m, "message"),
	}
}

// ReportChunk invokes MasterService.ReportChunk on the given connection.
func ReportChunk(ctx context.Context, cc grpc.ClientConnInterface, in *ChunkReport, opts ...grpc.CallOption) (*ChunkResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := reportMsg("ChunkResponse")
	err := cc.Invoke(ctx, MasterService_ReportChunk_FullMethodName, in.toProto(), out, cOpts...)
	if err != nil {
		return nil, err
	}
	return chunkResponseFromProto(out), nil
}

func (c *masterServiceClient) ReportChunk(ctx context.Context, in *ChunkReport, opts ...grpc.CallOption) (*ChunkResponse, error) {
	return ReportChunk(ctx, c.cc, in, opts...)
}
