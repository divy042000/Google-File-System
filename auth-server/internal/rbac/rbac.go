package rbac

import (
	"fmt"
	"path"
	"strings"
)

const (
	PermUsersManage = "users:manage"
	PermRolesManage = "roles:manage"
	PermFilesRead   = "files:read"
	PermFilesWrite  = "files:write"
	PermFilesDelete = "files:delete"

	RoleAdmin  = "admin"
	RoleEditor = "editor"
	RoleViewer = "viewer"
)

// Grant is one permission on one resource pattern.
// Resource "*" matches every file name. Any other value is a path prefix.
type Grant struct {
	Permission string `json:"permission" bson:"permission"`
	Resource   string `json:"resource" bson:"resource"`
}

func BuiltInRolePermissions(role string) ([]string, bool) {
	switch role {
	case RoleAdmin:
		return []string{PermUsersManage, PermRolesManage, PermFilesRead, PermFilesWrite, PermFilesDelete}, true
	case RoleEditor:
		return []string{PermFilesRead, PermFilesWrite, PermFilesDelete}, true
	case RoleViewer:
		return []string{PermFilesRead}, true
	default:
		return nil, false
	}
}

// KnownPermission reports whether perm is one of the permission strings ShardFS checks.
func KnownPermission(perm string) bool {
	switch perm {
	case PermUsersManage, PermRolesManage, PermFilesRead, PermFilesWrite, PermFilesDelete:
		return true
	default:
		return false
	}
}

// NormalizePermissions returns a copy of perms containing only known permissions.
// Unknown and duplicate permissions are rejected. The list must be non-empty.
func NormalizePermissions(perms []string) ([]string, error) {
	if len(perms) == 0 {
		return nil, fmt.Errorf("permissions are required")
	}
	out := make([]string, 0, len(perms))
	seen := map[string]struct{}{}
	for _, p := range perms {
		p = strings.TrimSpace(p)
		if !KnownPermission(p) {
			return nil, fmt.Errorf("unknown permission %q", p)
		}
		if _, ok := seen[p]; ok {
			return nil, fmt.Errorf("duplicate permission %q", p)
		}
		seen[p] = struct{}{}
		out = append(out, p)
	}
	return out, nil
}

// ValidRoleName accepts the built-in names and custom names used in role URLs.
func ValidRoleName(name string) error {
	if name == "" || len(name) > 64 {
		return fmt.Errorf("role name is required")
	}
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-':
		default:
			return fmt.Errorf("role name %q contains unsupported characters", name)
		}
	}
	return nil
}

// BuiltInMutationError rejects rename, replace, and delete of admin, editor, and viewer.
func BuiltInMutationError(name string) error {
	if _, ok := BuiltInRolePermissions(name); ok {
		return fmt.Errorf("built-in role %q cannot be renamed, replaced, or deleted", name)
	}
	return nil
}

// ResolvePermissions expands a role.
// A stored document is the only source for that role, including custom roles.
// A missing built-in role falls back to its fixed list. A missing custom role
// returns ok=false so the caller grants nothing.
func ResolvePermissions(role string, stored []string, found bool) ([]string, bool) {
	if found {
		return filterKnown(stored), true
	}
	return BuiltInRolePermissions(role)
}

func filterKnown(perms []string) []string {
	out := make([]string, 0, len(perms))
	seen := map[string]struct{}{}
	for _, p := range perms {
		if !KnownPermission(p) {
			continue
		}
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		out = append(out, p)
	}
	return out
}

// Allows reports whether grants permit perm on fileName.
// An empty fileName is used for routes that are not file-scoped (user admin).
func Allows(grants []Grant, perm, fileName string) bool {
	for _, g := range grants {
		if g.Permission != perm {
			continue
		}
		if fileName == "" || resourceCovers(g.Resource, fileName) {
			return true
		}
	}
	return false
}

// CanonicalRemote turns a user-supplied remote path into the name stored and authorized.
// A local filesystem path is rejected so a grant for /data/team-a/ cannot be compared with C:\Users\... .
func CanonicalRemote(raw string) (string, error) {
	return canonicalRemote(raw)
}

func canonicalRemote(raw string) (string, error) {
	raw = strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	if raw == "" {
		return "", fmt.Errorf("remote path is required")
	}
	if strings.Contains(raw, ":") {
		return "", fmt.Errorf("remote path must be a logical path such as /data/team-a/report.pdf")
	}
	if !strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("remote path must start with /")
	}
	cleaned := path.Clean(raw)
	if cleaned == "/" || strings.Contains(cleaned, "..") {
		return "", fmt.Errorf("remote path must name a file")
	}
	return cleaned, nil
}

func resourceCovers(resource, fileName string) bool {
	resource = strings.TrimSpace(resource)
	if resource == "" || resource == "*" {
		return resource == "*"
	}
	resource = strings.TrimSuffix(resource, "*")
	if fileName == resource {
		return true
	}
	if !strings.HasSuffix(resource, "/") {
		resource += "/"
	}
	return strings.HasPrefix(fileName, resource)
}
