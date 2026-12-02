package server

import (
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestParseSeedList(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want []string
	}{
		{name: "empty", in: "", want: nil},
		{name: "blank", in: " , , ", want: nil},
		{name: "one address", in: "master_server_container:50052", want: []string{"master_server_container:50052"}},
		{name: "comma-separated", in: "master_server_container:50052, master_standby_container:50052", want: []string{"master_server_container:50052", "master_standby_container:50052"}},
		{name: "duplicates dropped", in: "a:1, a:1, b:2, a:1", want: []string{"a:1", "b:2"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := parseSeedList(tc.in)
			if !sameSeeds(got, tc.want) {
				t.Fatalf("parseSeedList(%q) = %#v, want %#v", tc.in, got, tc.want)
			}
		})
	}
}

func TestMasterSeedsFallback(t *testing.T) {
	t.Setenv("MASTER_SEEDS", "")
	if got := masterSeeds(""); len(got) != 0 {
		t.Fatalf("empty = %#v", got)
	}
	if got := masterSeeds("only:50052"); !sameSeeds(got, []string{"only:50052"}) {
		t.Fatalf("one address = %#v", got)
	}
	t.Setenv("MASTER_SEEDS", "a:1, b:2, a:1")
	if got := masterSeeds("ignored:9"); !sameSeeds(got, []string{"a:1", "b:2"}) {
		t.Fatalf("seeds = %#v", got)
	}
}

func TestNotPrimaryDiscoversOnce(t *testing.T) {
	discoveries := 0
	retries := 0
	err := afterNotPrimary(
		status.Error(codes.FailedPrecondition, "not primary; primary=new:50052"),
		func() error {
			discoveries++
			return nil
		},
		func() error {
			retries++
			return status.Error(codes.FailedPrecondition, "not primary")
		},
	)
	if err == nil {
		t.Fatal("expected the retried call to fail")
	}
	if discoveries != 1 {
		t.Fatalf("discoveries = %d, want 1", discoveries)
	}
	if retries != 1 {
		t.Fatalf("retries = %d, want 1", retries)
	}
}

func TestOtherErrorDoesNotDiscover(t *testing.T) {
	discoveries := 0
	// Non-retriable application error must not trigger rediscovery.
	err := afterNotPrimary(fmt.Errorf("permission denied"), func() error {
		discoveries++
		return nil
	}, func() error {
		discoveries += 10
		return nil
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
