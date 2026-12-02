package master

import (
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ParseSeeds splits a comma-separated master seed list.
// Empty entries are dropped and duplicates are ignored. Order is preserved.
func ParseSeeds(raw string) []string {
	seen := map[string]bool{}
	var seeds []string
	for _, p := range strings.Split(raw, ",") {
		s := strings.TrimSpace(p)
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		seeds = append(seeds, s)
	}
	return seeds
}

// ResolveSeeds uses MASTER_SEEDS when it contains at least one address.
// Otherwise the single fallback (MASTER_ADDRESS) is the seed list.
func ResolveSeeds(raw, fallback string) []string {
	if seeds := ParseSeeds(raw); len(seeds) > 0 {
		return seeds
	}
	return ParseSeeds(fallback)
}

// IsNotPrimary reports whether err is the master's "not primary" rejection.
func IsNotPrimary(err error) bool {
	if err == nil {
		return false
	}
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.FailedPrecondition {
		return false
	}
	return strings.Contains(st.Message(), "not primary")
}

// IsRetriableMaster reports whether the gateway should rediscover primary and retry.
// Covers not-primary fencing and transient gRPC transport failures.
func IsRetriableMaster(err error) bool {
	if err == nil {
		return false
	}
	if IsNotPrimary(err) {
		return true
	}
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	switch st.Code() {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
		return true
	default:
		return false
	}
}
