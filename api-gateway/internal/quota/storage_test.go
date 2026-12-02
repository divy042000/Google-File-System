package quota

import "testing"

func TestStorageTrackerAllowAndRelease(t *testing.T) {
	s := NewStorage(100)
	if !s.Allow("u", 40) {
		t.Fatal("expected allow")
	}
	s.Add("u", 40)
	if s.Allow("u", 70) {
		t.Fatal("expected deny over limit")
	}
	s.Release("u", 20)
	if !s.Allow("u", 70) {
		t.Fatal("expected allow after release")
	}
	used, limit := s.Usage("u")
	if used != 20 || limit != 100 {
		t.Fatalf("usage=%d limit=%d", used, limit)
	}
}

func TestStorageDisabled(t *testing.T) {
	s := NewStorage(0)
	if !s.Allow("u", 1<<40) {
		t.Fatal("disabled tracker should allow")
	}
}
