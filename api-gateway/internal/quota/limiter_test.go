package quota

import (
	"testing"
	"time"
)

func TestLimiterAllowsBurstThenBlocks(t *testing.T) {
	l := New(10, 3)
	start := time.Unix(0, 0)
	l.now = func() time.Time { return start }

	for i := 0; i < 3; i++ {
		if !l.Allow("alice") {
			t.Fatalf("request %d within burst was denied", i+1)
		}
	}
	if l.Allow("alice") {
		t.Fatal("request past burst was allowed")
	}
	if !l.Allow("bob") {
		t.Fatal("unrelated subject was rate-limited")
	}
}

func TestLimiterRefillsOverTime(t *testing.T) {
	l := New(10, 2)
	start := time.Unix(0, 0)
	now := start
	l.now = func() time.Time { return now }

	if !l.Allow("alice") || !l.Allow("alice") {
		t.Fatal("burst should allow two requests")
	}
	if l.Allow("alice") {
		t.Fatal("empty bucket should deny")
	}

	now = start.Add(100 * time.Millisecond) // +1 token at 10 rps
	if !l.Allow("alice") {
		t.Fatal("refilled token was denied")
	}
	if l.Allow("alice") {
		t.Fatal("second request after partial refill was allowed")
	}
}

func TestFromEnvDefaults(t *testing.T) {
	t.Setenv("QUOTA_RPS", "")
	t.Setenv("QUOTA_BURST", "")
	l := FromEnv()
	if l.rps != 20 || l.burst != 40 {
		t.Fatalf("defaults = rps=%v burst=%v", l.rps, l.burst)
	}
}
