package rbac

import "testing"

func TestAllowsPrefixAndStar(t *testing.T) {
	grants := []Grant{
		{Permission: PermFilesRead, Resource: "/data/team-a"},
		{Permission: PermFilesWrite, Resource: "/data/team-a"},
		{Permission: PermFilesRead, Resource: "*"},
	}
	if !Allows(grants, PermFilesRead, "/data/team-a/notes.txt") {
		t.Fatal("expected prefix read")
	}
	if Allows(grants, PermFilesWrite, "/data/other/file") {
		t.Fatal("write must not match a different prefix")
	}
	if !Allows(grants, PermFilesRead, "/data/other/file") {
		t.Fatal("star read should match")
	}
	if Allows(grants, PermFilesDelete, "/data/team-a/notes.txt") {
		t.Fatal("delete was not granted")
	}
	if !Allows(grants, PermFilesRead, "") {
		t.Fatal("empty file name skips resource match")
	}
}

func TestBuiltInRoles(t *testing.T) {
	admin, ok := BuiltInRolePermissions(RoleAdmin)
	if !ok || len(admin) != 5 {
		t.Fatalf("admin: %#v", admin)
	}
	for _, p := range []string{PermUsersManage, PermRolesManage, PermFilesRead, PermFilesWrite, PermFilesDelete} {
		if !containsPerm(admin, p) {
			t.Fatalf("admin missing %s", p)
		}
	}
	editor, ok := BuiltInRolePermissions(RoleEditor)
	if !ok || containsPerm(editor, PermUsersManage) || containsPerm(editor, PermRolesManage) {
		t.Fatalf("editor must not manage users or roles: %#v", editor)
	}
	for _, p := range []string{PermFilesRead, PermFilesWrite, PermFilesDelete} {
		if !containsPerm(editor, p) {
			t.Fatalf("editor missing %s", p)
		}
	}
	perms, ok := BuiltInRolePermissions(RoleViewer)
	if !ok || len(perms) != 1 || perms[0] != PermFilesRead {
		t.Fatalf("viewer: %#v ok=%v", perms, ok)
	}
	if _, ok := BuiltInRolePermissions("nope"); ok {
		t.Fatal("unknown role should fail")
	}
}

func TestResourceBoundaries(t *testing.T) {
	grants := []Grant{{Permission: PermFilesRead, Resource: "/data/team-a"}}
	cases := []struct {
		name string
		file string
		ok   bool
	}{
		{"child", "/data/team-a/notes.txt", true},
		{"exact", "/data/team-a", true},
		{"sibling", "/data/team-ab", false},
		{"parent", "/data/team", false},
		{"other", "/data/team-b/notes.txt", false},
	}
	for _, tc := range cases {
		if got := Allows(grants, PermFilesRead, tc.file); got != tc.ok {
			t.Fatalf("%s: got %v want %v", tc.name, got, tc.ok)
		}
	}

	star := []Grant{{Permission: PermFilesWrite, Resource: "/data/team-a*"}}
	if !Allows(star, PermFilesWrite, "/data/team-a/x") {
		t.Fatal("trailing star should be a prefix")
	}
	if Allows(star, PermFilesWrite, "/data/team-ab") {
		t.Fatal("trailing star must not swallow the next path segment")
	}
	slash := []Grant{{Permission: PermFilesRead, Resource: "/data/team-a/"}}
	if !Allows(slash, PermFilesRead, "/data/team-a/x") || Allows(slash, PermFilesRead, "/data/team-ab") {
		t.Fatal("explicit slash prefix failed")
	}
	if Allows([]Grant{{Permission: PermFilesRead, Resource: "  "}}, PermFilesRead, "a") {
		t.Fatal("blank resource must not match")
	}
	if Allows([]Grant{{Permission: PermFilesRead, Resource: "*"}}, PermFilesDelete, "a") {
		t.Fatal("star does not grant a different permission")
	}
}

func TestCanonicalRemote(t *testing.T) {
	got, err := CanonicalRemote(`\data\team-a\report.pdf`)
	if err != nil || got != "/data/team-a/report.pdf" {
		t.Fatalf("got %q err %v", got, err)
	}
	if _, err := CanonicalRemote(`C:\Users\report.pdf`); err == nil {
		t.Fatal("local path accepted")
	}
	got, err = CanonicalRemote("/data/team-a/../team-a/report.pdf")
	if err != nil || got != "/data/team-a/report.pdf" {
		t.Fatalf("cleaned %q err %v", got, err)
	}
}

func TestCustomRoleValidation(t *testing.T) {
	got, err := NormalizePermissions([]string{PermFilesRead, PermFilesWrite})
	if err != nil || len(got) != 2 {
		t.Fatalf("known permissions: %v %v", got, err)
	}
	if _, err := NormalizePermissions([]string{PermFilesRead, "roles:admin"}); err == nil {
		t.Fatal("unknown permission was accepted")
	}
	if _, err := NormalizePermissions(nil); err == nil {
		t.Fatal("empty permission list was accepted")
	}
	for _, name := range []string{RoleAdmin, RoleEditor, RoleViewer} {
		if err := BuiltInMutationError(name); err == nil {
			t.Fatalf("built-in role %s can be replaced", name)
		}
	}
	if err := BuiltInMutationError("analyst"); err != nil {
		t.Fatal(err)
	}
	if err := ValidRoleName("analyst"); err != nil {
		t.Fatal(err)
	}
	if err := ValidRoleName("bad/name"); err == nil {
		t.Fatal("slash in role name was accepted")
	}

	custom, ok := ResolvePermissions("analyst", []string{PermFilesRead, "not-a-permission"}, true)
	if !ok || len(custom) != 1 || custom[0] != PermFilesRead {
		t.Fatalf("stored custom role: %#v ok=%v", custom, ok)
	}
	if _, ok := ResolvePermissions("analyst", nil, false); ok {
		t.Fatal("missing custom role granted permissions")
	}
	admin, ok := ResolvePermissions(RoleAdmin, nil, false)
	if !ok || len(admin) != 5 {
		t.Fatalf("missing built-in document: %#v", admin)
	}
	storedAdmin, ok := ResolvePermissions(RoleAdmin, []string{PermFilesRead}, true)
	if !ok || len(storedAdmin) != 1 || storedAdmin[0] != PermFilesRead {
		t.Fatalf("stored role list was replaced by the code switch: %#v", storedAdmin)
	}
}

func containsPerm(perms []string, perm string) bool {
	for _, p := range perms {
		if p == perm {
			return true
		}
	}
	return false
}
