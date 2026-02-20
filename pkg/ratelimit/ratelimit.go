package ratelimit

import (
	"sync"
	"time"
)

// TokenBucket implements a per-key token bucket rate limiter.
// Each key (e.g. client IP or connection ID) gets its own bucket.
type TokenBucket struct {
	rate            float64 // tokens added per second
	burst           int     // max tokens in bucket
	buckets         map[string]*bucket
	mu              sync.Mutex
	cleanupInterval time.Duration
}

type bucket struct {
	tokens    float64
	lastCheck time.Time
}

func NewTokenBucket(rate float64, burst int) *TokenBucket {
	tb := &TokenBucket{
		rate:            rate,
		burst:           burst,
		buckets:         make(map[string]*bucket),
		cleanupInterval: 5 * time.Minute,
	}
	go tb.cleanup()
	return tb
}

func (tb *TokenBucket) Allow(key string) bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	b, exists := tb.buckets[key]
	if !exists {
		b = &bucket{
			tokens:    float64(tb.burst),
			lastCheck: time.Now(),
		}
		tb.buckets[key] = b
	}

	now := time.Now()
	elapsed := now.Sub(b.lastCheck).Seconds()
	b.lastCheck = now

	// Refill tokens based on elapsed time
	b.tokens += elapsed * tb.rate
	if b.tokens > float64(tb.burst) {
		b.tokens = float64(tb.burst)
	}

	if b.tokens < 1 {
		return false
	}

	b.tokens--
	return true
}

// cleanup removes stale buckets to prevent unbounded memory growth
func (tb *TokenBucket) cleanup() {
	ticker := time.NewTicker(tb.cleanupInterval)
	defer ticker.Stop()

	for range ticker.C {
		tb.mu.Lock()
		now := time.Now()
		for key, b := range tb.buckets {
			if now.Sub(b.lastCheck) > tb.cleanupInterval {
				delete(tb.buckets, key)
			}
		}
		tb.mu.Unlock()
	}
}

// SlidingWindow implements a sliding window counter rate limiter.
// Better for APIs where you want to enforce "N requests per window".
type SlidingWindow struct {
	limit  int
	window time.Duration
	hits   map[string][]time.Time
	mu     sync.Mutex
}

func NewSlidingWindow(limit int, window time.Duration) *SlidingWindow {
	return &SlidingWindow{
		limit:  limit,
		window: window,
		hits:   make(map[string][]time.Time),
	}
}

func (sw *SlidingWindow) Allow(key string) bool {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	now := time.Now()
	cutoff := now.Add(-sw.window)

	// Trim expired entries
	timestamps := sw.hits[key]
	valid := timestamps[:0]
	for _, t := range timestamps {
		if t.After(cutoff) {
			valid = append(valid, t)
		}
	}

	if len(valid) >= sw.limit {
		sw.hits[key] = valid
		return false
	}

	sw.hits[key] = append(valid, now)
	return true
}
