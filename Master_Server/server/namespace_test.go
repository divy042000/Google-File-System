package server

import (
	"testing"
	"time"
)

func TestNormalizeDirPath(t *testing.T) {
	p, err := normalizeDirPath("/data/team-a/")
	if err != nil || p != "/data/team-a" {
		t.Fatalf("got %q err=%v", p, err)
	}
	if _, err := normalizeDirPath("relative"); err == nil {
		t.Fatal("expected error")
	}
}

func TestImmediateChild(t *testing.T) {
	c, ok := immediateChild("/", "/data")
	if !ok || c != "/data" {
		t.Fatalf("root child = %q ok=%v", c, ok)
	}
	c, ok = immediateChild("/data/", "/data/a/b")
	if !ok || c != "/data/a" {
		t.Fatalf("nested = %q ok=%v", c, ok)
	}
}

func TestFileLeaseAcquireConflict(t *testing.T) {
	tab := newFileLeaseTable()
	ttl := time.Minute
	if _, err := tab.Acquire("/f", "a", "dev-a", ttl); err != nil {
		t.Fatal(err)
	}
	if _, err := tab.Acquire("/f", "b", "dev-b", ttl); err == nil {
		t.Fatal("expected conflict")
	}
	tab.Release("/f", "a")
	if _, err := tab.Acquire("/f", "b", "dev-b", ttl); err != nil {
		t.Fatal(err)
	}
}
