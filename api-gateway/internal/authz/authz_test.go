package authz

import "testing"

func TestAllowsMatchesRBACBoundaries(t *testing.T) {
	grants := []Grant{
		{Permission: "files:read", Resource: "/data/team-a"},
		{Permission: "files:write", Resource: "/data/team-a"},
		{Permission: "files:read", Resource: "*"},
	}
	if !Allows(grants, "files:read", "/data/team-a/notes.txt") {
		t.Fatal("prefix read")
	}
	if Allows(grants, "files:write", "/data/team-ab/file") {
		t.Fatal("write prefix must stop at a path boundary")
	}
	if !Allows(grants, "files:read", "/data/other/file") {
		t.Fatal("star read")
	}
	if Allows(grants, "files:delete", "/data/team-a/notes.txt") {
		t.Fatal("delete was not granted")
	}
	if !Allows(grants, "files:read", "") {
		t.Fatal("empty name is not resource scoped")
	}
	if Allows([]Grant{{Permission: "files:read", Resource: ""}}, "files:read", "a") {
		t.Fatal("empty resource")
	}
}
