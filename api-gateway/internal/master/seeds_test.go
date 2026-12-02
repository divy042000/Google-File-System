package master

import (
	"context"
	"fmt"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestParseSeeds(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want []string
	}{
		{name: "empty", in: "", want: nil},
		{name: "blank", in: "  ,  , ", want: nil},
		{name: "one address", in: "master_server_container:50052", want: []string{"master_server_container:50052"}},
		{name: "comma-separated", in: "master_server_container:50052, master_standby_container:50052", want: []string{"master_server_container:50052", "master_standby_container:50052"}},
		{name: "duplicates dropped", in: "a:1, a:1, b:2, a:1", want: []string{"a:1", "b:2"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ParseSeeds(tc.in)
			if !sameSeeds(got, tc.want) {
				t.Fatalf("ParseSeeds(%q) = %#v, want %#v", tc.in, got, tc.want)
			}
		})
	}
}

func TestResolveSeedsFallsBack(t *testing.T) {
	got := ResolveSeeds("", "master_server_container:50052")
	if !sameSeeds(got, []string{"master_server_container:50052"}) {
		t.Fatalf("fallback = %#v", got)
	}
	got = ResolveSeeds("a:1, b:2", "ignored:9")
	if !sameSeeds(got, []string{"a:1", "b:2"}) {
		t.Fatalf("seeds = %#v", got)
	}
}

func TestIsRetriableMaster(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "not primary", err: status.Error(codes.FailedPrecondition, "not primary; primary=x"), want: true},
		{name: "unavailable", err: status.Error(codes.Unavailable, "conn down"), want: true},
		{name: "deadline", err: status.Error(codes.DeadlineExceeded, "timeout"), want: true},
		{name: "canceled", err: status.Error(codes.Canceled, "canceled"), want: true},
		{name: "other grpc", err: status.Error(codes.Internal, "boom"), want: false},
		{name: "plain", err: fmt.Errorf("connection refused"), want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsRetriableMaster(tc.err); got != tc.want {
				t.Fatalf("IsRetriableMaster(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestNotPrimaryDiscoversUpToThree(t *testing.T) {
	discoveries := 0
	calls := 0
	c := &Client{
		seeds: []string{"old:50052"},
		discoverFn: func(context.Context, func(string) (*grpc.ClientConn, error), []string) (string, *grpc.ClientConn, error) {
			discoveries++
			return "new:50052", nil, nil
		},
	}
	err := c.withPrimaryRetry(context.Background(), func() error {
		calls++
		return status.Error(codes.FailedPrecondition, "not primary; primary=new:50052")
	})
	if err == nil {
		t.Fatal("expected the retried call to still fail")
	}
	if discoveries != 2 {
		t.Fatalf("discoveries = %d, want 2", discoveries)
	}
	if calls != 3 {
		t.Fatalf("calls = %d, want 3", calls)
	}
}

func TestNotPrimaryReadSucceedsOnSingleRetry(t *testing.T) {
	discoveries := 0
	calls := 0
	c := &Client{
		seeds: []string{"old:50052"},
		discoverFn: func(context.Context, func(string) (*grpc.ClientConn, error), []string) (string, *grpc.ClientConn, error) {
			discoveries++
			return "new:50052", nil, nil
		},
	}
	err := c.withPrimaryRetry(context.Background(), func() error {
		calls++
		if calls == 1 {
			return status.Error(codes.FailedPrecondition, "not primary; primary=new:50052")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("retried read: %v", err)
	}
	if discoveries != 1 {
		t.Fatalf("discoveries = %d, want 1", discoveries)
	}
	if calls != 2 {
		t.Fatalf("calls = %d, want 2", calls)
	}
}

func TestUnavailableRediscoverAndRetry(t *testing.T) {
	discoveries := 0
	calls := 0
	c := &Client{
		seeds: []string{"old:50052"},
		discoverFn: func(context.Context, func(string) (*grpc.ClientConn, error), []string) (string, *grpc.ClientConn, error) {
			discoveries++
			return "new:50052", nil, nil
		},
	}
	err := c.withPrimaryRetry(context.Background(), func() error {
		calls++
		if calls == 1 {
			return status.Error(codes.Unavailable, "master unreachable")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("retried call: %v", err)
	}
	if discoveries != 1 {
		t.Fatalf("discoveries = %d, want 1", discoveries)
	}
	if calls != 2 {
		t.Fatalf("calls = %d, want 2", calls)
	}
}

func TestOtherErrorDoesNotDiscover(t *testing.T) {
	discoveries := 0
	c := &Client{
		discoverFn: func(context.Context, func(string) (*grpc.ClientConn, error), []string) (string, *grpc.ClientConn, error) {
			discoveries++
			return "new:50052", nil, nil
		},
	}
	err := c.withPrimaryRetry(context.Background(), func() error {
		return fmt.Errorf("connection refused")
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if discoveries != 0 {
		t.Fatalf("discoveries = %d, want 0", discoveries)
	}
}

func sameSeeds(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}
