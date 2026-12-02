package masterpb

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

// GetMasterInfoRequest is the empty lease-lookup request.
// The wire format matches proto.MasterService/GetMasterInfo.
type GetMasterInfoRequest struct{}

// GetMasterInfoResponse reports which master currently holds the lease.
type GetMasterInfoResponse struct {
	Role        string
	PrimaryAddr string
	Epoch       int64
	NodeId      string
	LastSeq     uint64
}

var masterInfoFile protoreflect.FileDescriptor

func init() {
	tStr := descriptorpb.FieldDescriptorProto_TYPE_STRING
	tI64 := descriptorpb.FieldDescriptorProto_TYPE_INT64
	tU64 := descriptorpb.FieldDescriptorProto_TYPE_UINT64
	opt := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL
	field := func(name string, num int32, t descriptorpb.FieldDescriptorProto_Type) *descriptorpb.FieldDescriptorProto {
		n := name
		number := num
		label := opt
		typ := t
		return &descriptorpb.FieldDescriptorProto{
			Name:     &n,
			Number:   &number,
			Label:    &label,
			Type:     &typ,
			JsonName: &n,
		}
	}
	name := "master_info.proto"
	pkg := "proto"
	syntax := "proto3"
	reqName := "GetMasterInfoRequest"
	respName := "GetMasterInfoResponse"
	fd := &descriptorpb.FileDescriptorProto{
		Name:    &name,
		Package: &pkg,
		Syntax:  &syntax,
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: &reqName},
			{
				Name: &respName,
				Field: []*descriptorpb.FieldDescriptorProto{
					field("role", 1, tStr),
					field("primary_addr", 2, tStr),
					field("epoch", 3, tI64),
					field("node_id", 4, tStr),
					field("last_seq", 5, tU64),
				},
			},
		},
	}
	file, err := protodesc.NewFile(fd, nil)
	if err != nil {
		panic(err)
	}
	masterInfoFile = file
}

func masterInfoMsg(name protoreflect.Name) *dynamicpb.Message {
	md := masterInfoFile.Messages().ByName(name)
	if md == nil {
		panic("missing message " + string(name))
	}
	return dynamicpb.NewMessage(md)
}

func infoString(m protoreflect.Message, name protoreflect.Name) string {
	fd := m.Descriptor().Fields().ByName(name)
	if fd == nil || !m.Has(fd) {
		return ""
	}
	return m.Get(fd).String()
}

func infoInt64(m protoreflect.Message, name protoreflect.Name) int64 {
	fd := m.Descriptor().Fields().ByName(name)
	if fd == nil || !m.Has(fd) {
		return 0
	}
	return m.Get(fd).Int()
}

func infoUint64(m protoreflect.Message, name protoreflect.Name) uint64 {
	fd := m.Descriptor().Fields().ByName(name)
	if fd == nil || !m.Has(fd) {
		return 0
	}
	return m.Get(fd).Uint()
}

// GetMasterInfo asks one master which node holds the lease.
func (c *masterServiceClient) GetMasterInfo(ctx context.Context, _ *GetMasterInfoRequest, opts ...grpc.CallOption) (*GetMasterInfoResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := masterInfoMsg("GetMasterInfoResponse")
	err := c.cc.Invoke(ctx, MasterService_GetMasterInfo_FullMethodName, masterInfoMsg("GetMasterInfoRequest"), out, cOpts...)
	if err != nil {
		return nil, err
	}
	rm := out.ProtoReflect()
	return &GetMasterInfoResponse{
		Role:        infoString(rm, "role"),
		PrimaryAddr: infoString(rm, "primary_addr"),
		Epoch:       infoInt64(rm, "epoch"),
		NodeId:      infoString(rm, "node_id"),
		LastSeq:     infoUint64(rm, "last_seq"),
	}, nil
}
