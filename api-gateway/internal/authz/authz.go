package authz

import (
	"fmt"
	"path"
	"strings"
)

type Grant struct {
	Permission string `json:"permission"`
	Resource   string `json:"resource"`
}

func Allows(grants []Grant, perm, fileName string) bool {
	for _, g := range grants {
		if g.Permission != perm {
			continue
		}
		if fileName == "" || covers(g.Resource, fileName) {
			return true
		}
	}
	return false
}

// CanonicalRemote is the file name used for RBAC, the capability, and the master record.
func CanonicalRemote(raw string) (string, error) {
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

func covers(resource, fileName string) bool {
	resource = strings.TrimSpace(resource)
	if resource == "*" {
		return true
	}
	if resource == "" {
		return false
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
