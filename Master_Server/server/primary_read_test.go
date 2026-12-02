package server

import (
	"context"
	"strings"
	"testing"

	pb "master_server/proto"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMetadataAndListRejectNonPrimary(t *testing.T) {
	ms := &MasterServer{primaryAddr: "new:50052"}
	ms.setRole(RoleStandby)

	meta, err := ms.GetFileMetadata(context.Background(), &pb.GetFileMetadataRequest{
		FileName: "notes.txt",
		ClientId: "alice",
	})
	if meta != nil {
		t.Fatalf("GetFileMetadata response = %#v", meta)
	}
	assertNotPrimary(t, err, "new:50052")

	list, err := ms.ListFiles(context.Background(), &pb.ListFilesRequest{ClientId: "alice"})
	if list != nil {
		t.Fatalf("ListFiles response = %#v", list)
	}
	assertNotPrimary(t, err, "new:50052")
	if ms.IsPrimary() {
		t.Fatal("standby became primary")
	}
}

func TestEnsurePrimaryWithoutLeaseKeepsPrimary(t *testing.T) {
	ms := &MasterServer{advertiseAddr: "self:50052"}
	ms.setRole(RolePrimary)
	if err := ms.ensurePrimary(); err != nil {
		t.Fatal(err)
	}
	if !ms.IsPrimary() {
		t.Fatal("primary stepped down")
	}
}

func assertNotPrimary(t *testing.T, err error, addr string) {
	t.Helper()
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("err = %v, want FailedPrecondition status", err)
	}
	if st.Code() != codes.FailedPrecondition {
		t.Fatalf("code = %s, want FailedPrecondition", st.Code())
	}
	if !strings.Contains(st.Message(), "not primary") {
		t.Fatalf("message = %q", st.Message())
	}
	if !strings.Contains(st.Message(), "primary="+addr) {
		t.Fatalf("message = %q, want primary address %s", st.Message(), addr)
	}
}
