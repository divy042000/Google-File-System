package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/metadata"
)

// serviceTokens fetches short-lived service JWTs from the auth server.
// The private signing key stays on the auth server. This process only holds SERVICE_CLIENT_SECRET.
type serviceTokens struct {
	mu     sync.Mutex
	token  string
	until  time.Time
	client *http.Client
}

var masterServiceTokens = &serviceTokens{client: &http.Client{Timeout: 5 * time.Second}}

func serviceTokenContext(ctx context.Context) context.Context {
	tok, err := masterServiceTokens.tokenValue()
	if err != nil || tok == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+tok)
}

func (s *serviceTokens) tokenValue() (string, error) {
	authURL := strings.TrimRight(os.Getenv("AUTH_URL"), "/")
	secret := os.Getenv("SERVICE_CLIENT_SECRET")
	if authURL == "" || secret == "" {
		return "", nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.token != "" && time.Now().Before(s.until) {
		return s.token, nil
	}
	body := bytes.NewReader(nil)
	req, err := http.NewRequest(http.MethodPost, authURL+"/v1/service-token", body)
	if err != nil {
		return "", err
	}
	req.Header.Set("X-Service-Secret", secret)
	req.Header.Set("X-Service-Name", "master")
	resp, err := s.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	payload, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("service token status %d: %s", resp.StatusCode, payload)
	}
	var out struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if err := json.Unmarshal(payload, &out); err != nil {
		return "", err
	}
	ttl := time.Duration(out.ExpiresIn) * time.Second
	if ttl <= 0 {
		ttl = time.Hour
	}
	s.token = out.AccessToken
	s.until = time.Now().Add(ttl - 30*time.Second)
	return s.token, nil
}
