package server

import "testing"

func TestSyncPrefixMatch(t *testing.T) {
	if !syncPrefixMatch("/sync", "/sync/a.txt") {
		t.Fatal("expected match")
	}
	if syncPrefixMatch("/sync", "/other/a.txt") {
		t.Fatal("unexpected match")
	}
	if !syncPrefixMatch("/", "/anything") {
		t.Fatal("root should match")
	}
}
