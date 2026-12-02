package quota

import (
	"os"
	"strconv"
	"sync"
	"time"
)

// Limiter is a per-subject token-bucket rate limiter.
type Limiter struct {
	rps   float64
	burst float64
	mu    sync.Mutex
	bags  map[string]*bucket
	now   func() time.Time
}

type bucket struct {
	tokens float64
	last   time.Time
}

// New creates a limiter with the given sustained rate and burst capacity.
// rps and burst are clamped to at least 1.
func New(rps, burst float64) *Limiter {
	if rps < 1 {
		rps = 1
	}
	if burst < 1 {
		burst = 1
	}
	return &Limiter{
		rps:   rps,
		burst: burst,
		bags:  map[string]*bucket{},
		now:   time.Now,
	}
}

// FromEnv builds a limiter from QUOTA_RPS (default 20) and QUOTA_BURST (default 40).
func FromEnv() *Limiter {
	return New(envFloat("QUOTA_RPS", 20), envFloat("QUOTA_BURST", 40))
}

// Allow reports whether subject may proceed. Empty subjects share one bucket.
func (l *Limiter) Allow(subject string) bool {
	if l == nil {
		return true
	}
	if subject == "" {
		subject = "_"
	}
	now := l.clock()
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.bags[subject]
	if b == nil {
		b = &bucket{tokens: l.burst, last: now}
		l.bags[subject] = b
	}
	elapsed := now.Sub(b.last).Seconds()
	if elapsed > 0 {
		b.tokens += elapsed * l.rps
		if b.tokens > l.burst {
			b.tokens = l.burst
		}
		b.last = now
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

func (l *Limiter) clock() time.Time {
	if l.now != nil {
		return l.now()
	}
	return time.Now()
}

func envFloat(key string, def float64) float64 {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.ParseFloat(v, 64)
	if err != nil || n <= 0 {
		return def
	}
	return n
}
