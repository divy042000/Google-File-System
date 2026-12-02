package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"time"
)

// record posts one gateway audit event. A missing service secret skips the post
// so file routes keep their existing status codes. The user access token is not sent.
func (s *Server) record(actor, action, resource string, success bool) {
	if s == nil || s.AuthURL == "" || s.ServiceSecret == "" || actor == "" || action == "" {
		return
	}
	body, err := json.Marshal(map[string]any{
		"actor":    actor,
		"action":   action,
		"resource": resource,
		"success":  success,
		"source":   "gateway",
	})
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, trimRightSlash(s.AuthURL)+"/v1/audit", bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Service-Secret", s.ServiceSecret)
	client := &http.Client{
		Timeout: 2 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		log.Printf("audit %s: %v", action, err)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		log.Printf("audit %s status %d", action, resp.StatusCode)
	}
}

func trimRightSlash(s string) string {
	for len(s) > 0 && s[len(s)-1] == '/' {
		s = s[:len(s)-1]
	}
	return s
}
