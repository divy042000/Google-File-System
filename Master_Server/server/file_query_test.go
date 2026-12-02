package server

import "testing"

func TestFileQueryScopesClient(t *testing.T) {
	q := fileQuery("notes.txt", "alice")
	if q["file_name"] != "notes.txt" || q["client_id"] != "alice" {
		t.Fatalf("scoped query: %#v", q)
	}
	open := fileQuery("notes.txt", "")
	if open["file_name"] != "notes.txt" {
		t.Fatalf("name: %#v", open)
	}
	if _, ok := open["client_id"]; ok {
		t.Fatal("empty client id must not filter every file out")
	}
	bob := fileQuery("notes.txt", "bob")
	if bob["client_id"] == q["client_id"] {
		t.Fatal("two users collapsed to the same query")
	}
}
