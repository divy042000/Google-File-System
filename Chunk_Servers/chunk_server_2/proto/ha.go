package __

import (
	"context"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

const (
	MasterHAService_GetMasterInfo_FullMethodName    = "/proto.MasterHAService/GetMasterInfo"
	MasterHAService_SubscribeEvents_FullMethodName = "/proto.MasterHAService/SubscribeEvents"
)

var haFile protoreflect.FileDescriptor

func sp(v string) *string { return &v }
func ip(v int32) *int32   { return &v }
func bp(v bool) *bool     { return &v }

func field(name string, num int32, t descriptorpb.FieldDescriptorProto_Type) *descriptorpb.FieldDescriptorProto {
	opt := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL
	return &descriptorpb.FieldDescriptorProto{
		Name:     sp(name),
		Number:   ip(num),
		Label:    &opt,
		Type:     &t,
		JsonName: sp(name),
	}
}

func init() {
	tStr := descriptorpb.FieldDescriptorProto_TYPE_STRING
	tI64 := descriptorpb.FieldDescriptorProto_TYPE_INT64
	tU64 := descriptorpb.FieldDescriptorProto_TYPE_UINT64
	tByt := descriptorpb.FieldDescriptorProto_TYPE_BYTES

	fd := &descriptorpb.FileDescriptorProto{
		Name:    sp("replication.proto"),
		Package: sp("proto"),
		Syntax:  sp("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: sp("GetMasterInfoRequest")},
			{
				Name: sp("GetMasterInfoResponse"),
				Field: []*descriptorpb.FieldDescriptorProto{
					field("role", 1, tStr),
					field("primary_addr", 2, tStr),
					field("epoch", 3, tI64),
					field("node_id", 4, tStr),
					field("last_seq", 5, tU64),
				},
			},
			{
				Name: sp("SubscribeEventsRequest"),
				Field: []*descriptorpb.FieldDescriptorProto{
					field("from_seq", 1, tU64),
				},
			},
			{
				Name: sp("MasterEvent"),
				Field: []*descriptorpb.FieldDescriptorProto{
					field("seq", 1, tU64),
					field("epoch", 2, tI64),
					field("type", 3, tStr),
					field("occurred_at", 4, tI64),
					field("payload", 5, tByt),
					field("checksum", 6, tStr),
				},
			},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{
			{
				Name: sp("MasterHAService"),
				Method: []*descriptorpb.MethodDescriptorProto{
					{
						Name:       sp("GetMasterInfo"),
						InputType:  sp(".proto.GetMasterInfoRequest"),
						OutputType: sp(".proto.GetMasterInfoResponse"),
					},
					{
						Name:            sp("SubscribeEvents"),
						InputType:       sp(".proto.SubscribeEventsRequest"),
						OutputType:      sp(".proto.MasterEvent"),
						ServerStreaming: bp(true),
					},
				},
			},
		},
	}
	file, err := protodesc.NewFile(fd, nil)
	if err != nil {
		panic(err)
	}
	haFile = file
}

func haMsg(name protoreflect.Name) *dynamicpb.Message {
	md := haFile.Messages().ByName(name)
	if md == nil {
		panic("missing message " + string(name))
	}
	return dynamicpb.NewMessage(md)
}

func setStr(m *dynamicpb.Message, name protoreflect.Name, v string) {
	if v == "" {
		return
	}
	m.Set(m.Descriptor().Fields().ByName(name), protoreflect.ValueOfString(v))
}

func setI64(m *dynamicpb.Message, name protoreflect.Name, v int64) {
	if v == 0 {
		return
	}
	m.Set(m.Descriptor().Fields().ByName(name), protoreflect.ValueOfInt64(v))
}

func setU64(m *dynamicpb.Message, name protoreflect.Name, v uint64) {
	if v == 0 {
		return
	}
	m.Set(m.Descriptor().Fields().ByName(name), protoreflect.ValueOfUint64(v))
}

func setBytes(m *dynamicpb.Message, name protoreflect.Name, v []byte) {
	if len(v) == 0 {
		return
	}
	m.Set(m.Descriptor().Fields().ByName(name), protoreflect.ValueOfBytes(v))
}

func getStr(m protoreflect.Message, name protoreflect.Name) string {
	fd := m.Descriptor().Fields().ByName(name)
	if fd == nil || !m.Has(fd) {
		return ""
	}
	return m.Get(fd).String()
}

func getI64(m protoreflect.Message, name protoreflect.Name) int64 {
	fd := m.Descriptor().Fields().ByName(name)
	if fd == nil || !m.Has(fd) {
		return 0
	}
	return m.Get(fd).Int()
}

func getU64(m protoreflect.Message, name protoreflect.Name) uint64 {
	fd := m.Descriptor().Fields().ByName(name)
	if fd == nil || !m.Has(fd) {
		return 0
	}
	return m.Get(fd).Uint()
}

func getBytes(m protoreflect.Message, name protoreflect.Name) []byte {
	fd := m.Descriptor().Fields().ByName(name)
	if fd == nil || !m.Has(fd) {
		return nil
	}
	return m.Get(fd).Bytes()
}

type GetMasterInfoRequest struct{}

type GetMasterInfoResponse struct {
	Role        string
	PrimaryAddr string
	Epoch       int64
	NodeId      string
	LastSeq     uint64
}

func (r *GetMasterInfoResponse) toProto() *dynamicpb.Message {
	m := haMsg("GetMasterInfoResponse")
	setStr(m, "role", r.Role)
	setStr(m, "primary_addr", r.PrimaryAddr)
	setI64(m, "epoch", r.Epoch)
	setStr(m, "node_id", r.NodeId)
	setU64(m, "last_seq", r.LastSeq)
	return m
}

func getMasterInfoFromProto(m *dynamicpb.Message) *GetMasterInfoResponse {
	rm := m.ProtoReflect()
	return &GetMasterInfoResponse{
		Role:        getStr(rm, "role"),
		PrimaryAddr: getStr(rm, "primary_addr"),
		Epoch:       getI64(rm, "epoch"),
		NodeId:      getStr(rm, "node_id"),
		LastSeq:     getU64(rm, "last_seq"),
	}
}

type SubscribeEventsRequest struct {
	FromSeq uint64
}

func (r *SubscribeEventsRequest) toProto() *dynamicpb.Message {
	m := haMsg("SubscribeEventsRequest")
	setU64(m, "from_seq", r.FromSeq)
	return m
}

type MasterEventMsg struct {
	Seq        uint64
	Epoch      int64
	Type       string
	OccurredAt int64
	Payload    []byte
	Checksum   string
}

func (e *MasterEventMsg) ToDynamic() *dynamicpb.Message {
	return e.toProto()
}

func (e *MasterEventMsg) toProto() *dynamicpb.Message {
	m := haMsg("MasterEvent")
	setU64(m, "seq", e.Seq)
	setI64(m, "epoch", e.Epoch)
	setStr(m, "type", e.Type)
	setI64(m, "occurred_at", e.OccurredAt)
	setBytes(m, "payload", e.Payload)
	setStr(m, "checksum", e.Checksum)
	return m
}

func masterEventFromProto(m *dynamicpb.Message) *MasterEventMsg {
	rm := m.ProtoReflect()
	return &MasterEventMsg{
		Seq:        getU64(rm, "seq"),
		Epoch:      getI64(rm, "epoch"),
		Type:       getStr(rm, "type"),
		OccurredAt: getI64(rm, "occurred_at"),
		Payload:    append([]byte(nil), getBytes(rm, "payload")...),
		Checksum:   getStr(rm, "checksum"),
	}
}

type HASubscribeStream interface {
	Send(*dynamicpb.Message) error
	Context() context.Context
}

type MasterHAServer interface {
	GetMasterInfo(context.Context, *GetMasterInfoRequest) (*GetMasterInfoResponse, error)
	SubscribeEvents(*SubscribeEventsRequest, HASubscribeStream) error
}

func RegisterMasterHAServer(s grpc.ServiceRegistrar, srv MasterHAServer) {
	s.RegisterService(&MasterHAService_ServiceDesc, srv)
}

func _MasterHA_GetMasterInfo_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := haMsg("GetMasterInfoRequest")
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		out, err := srv.(MasterHAServer).GetMasterInfo(ctx, &GetMasterInfoRequest{})
		if err != nil {
			return nil, err
		}
		return out.toProto(), nil
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: MasterHAService_GetMasterInfo_FullMethodName}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		out, err := srv.(MasterHAServer).GetMasterInfo(ctx, &GetMasterInfoRequest{})
		if err != nil {
			return nil, err
		}
		return out.toProto(), nil
	}
	return interceptor(ctx, in, info, handler)
}

type masterHASubscribeServer struct {
	grpc.ServerStream
}

func (x *masterHASubscribeServer) Send(m *dynamicpb.Message) error {
	return x.ServerStream.SendMsg(m)
}

func _MasterHA_SubscribeEvents_Handler(srv interface{}, stream grpc.ServerStream) error {
	m := haMsg("SubscribeEventsRequest")
	if err := stream.RecvMsg(m); err != nil {
		return err
	}
	req := &SubscribeEventsRequest{FromSeq: getU64(m.ProtoReflect(), "from_seq")}
	return srv.(MasterHAServer).SubscribeEvents(req, &masterHASubscribeServer{stream})
}

var MasterHAService_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "proto.MasterHAService",
	HandlerType: (*MasterHAServer)(nil),
	Methods: []grpc.MethodDesc{
		{MethodName: "GetMasterInfo", Handler: _MasterHA_GetMasterInfo_Handler},
	},
	Streams: []grpc.StreamDesc{
		{StreamName: "SubscribeEvents", Handler: _MasterHA_SubscribeEvents_Handler, ServerStreams: true},
	},
	Metadata: "replication.proto",
}

type MasterHAClient interface {
	GetMasterInfo(ctx context.Context, in *GetMasterInfoRequest, opts ...grpc.CallOption) (*GetMasterInfoResponse, error)
	SubscribeEvents(ctx context.Context, in *SubscribeEventsRequest, opts ...grpc.CallOption) (grpc.ClientStream, error)
}

type masterHAClient struct {
	cc grpc.ClientConnInterface
}

func NewMasterHAClient(cc grpc.ClientConnInterface) MasterHAClient {
	return &masterHAClient{cc}
}

func (c *masterHAClient) GetMasterInfo(ctx context.Context, in *GetMasterInfoRequest, opts ...grpc.CallOption) (*GetMasterInfoResponse, error) {
	out := haMsg("GetMasterInfoResponse")
	err := c.cc.Invoke(ctx, MasterHAService_GetMasterInfo_FullMethodName, haMsg("GetMasterInfoRequest"), out, opts...)
	if err != nil {
		return nil, err
	}
	return getMasterInfoFromProto(out), nil
}

func (c *masterHAClient) SubscribeEvents(ctx context.Context, in *SubscribeEventsRequest, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	desc := &grpc.StreamDesc{StreamName: "SubscribeEvents", ServerStreams: true}
	stream, err := c.cc.NewStream(ctx, desc, MasterHAService_SubscribeEvents_FullMethodName, opts...)
	if err != nil {
		return nil, err
	}
	if err := stream.SendMsg(in.toProto()); err != nil {
		return nil, err
	}
	if err := stream.CloseSend(); err != nil {
		return nil, err
	}
	return stream, nil
}

func RecvMasterEvent(stream grpc.ClientStream) (*MasterEventMsg, error) {
	m := haMsg("MasterEvent")
	if err := stream.RecvMsg(m); err != nil {
		return nil, err
	}
	return masterEventFromProto(m), nil
}

func NotPrimaryError(primaryAddr string) error {
	if primaryAddr == "" {
		return status.Error(codes.FailedPrecondition, "not primary")
	}
	return status.Errorf(codes.FailedPrecondition, "not primary; primary=%s", primaryAddr)
}

func PrimaryAddrFromError(err error) string {
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.FailedPrecondition {
		return ""
	}
	const p = "primary="
	msg := st.Message()
	for i := 0; i+len(p) <= len(msg); i++ {
		if msg[i:i+len(p)] == p {
			return msg[i+len(p):]
		}
	}
	return ""
}

func DiscoverPrimary(ctx context.Context, dial func(string) (*grpc.ClientConn, error), seeds []string) (string, *grpc.ClientConn, error) {
	var last error
	for _, seed := range seeds {
		if seed == "" {
			continue
		}
		conn, err := dial(seed)
		if err != nil {
			last = err
			continue
		}
		info, err := NewMasterServiceClient(conn).GetMasterInfo(ctx, &GetMasterInfoRequest{})
		if err != nil {
			conn.Close()
			last = err
			continue
		}
		if info.Role == "primary" {
			return seed, conn, nil
		}
		if info.PrimaryAddr != "" && info.PrimaryAddr != seed {
			conn.Close()
			pconn, err := dial(info.PrimaryAddr)
			if err != nil {
				last = err
				continue
			}
			return info.PrimaryAddr, pconn, nil
		}
		conn.Close()
	}
	if last == nil {
		last = fmt.Errorf("no reachable master in seeds %v", seeds)
	}
	return "", nil, last
}
