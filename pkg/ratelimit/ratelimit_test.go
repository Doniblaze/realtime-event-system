package ratelimit

import (
	"testing"
	"time"
)

func TestTokenBucketAllow(t *testing.T) {
	// 10 tokens/sec, burst of 5
	tb := NewTokenBucket(10, 5)

	// Should allow burst
	for i := 0; i < 5; i++ {
		if !tb.Allow("client-1") {
			t.Errorf("request %d should be allowed (burst)", i)
		}
	}

	// 6th should be rejected — bucket is empty
	if tb.Allow("client-1") {
		t.Error("request should be rejected after burst exhausted")
	}
}

func TestTokenBucketRefill(t *testing.T) {
	tb := NewTokenBucket(10, 5)

	// Exhaust the bucket
	for i := 0; i < 5; i++ {
		tb.Allow("client-1")
	}

	// Wait for refill (100ms at 10/sec = 1 token)
	time.Sleep(150 * time.Millisecond)

	if !tb.Allow("client-1") {
		t.Error("should allow after refill period")
	}
}

func TestTokenBucketPerKey(t *testing.T) {
	tb := NewTokenBucket(10, 2)

	// Exhaust client-1's bucket
	tb.Allow("client-1")
	tb.Allow("client-1")

	// client-2 should still be able to send
	if !tb.Allow("client-2") {
		t.Error("client-2 should not be affected by client-1")
	}
}

func TestSlidingWindowAllow(t *testing.T) {
	sw := NewSlidingWindow(3, 1*time.Second)

	for i := 0; i < 3; i++ {
		if !sw.Allow("client-1") {
			t.Errorf("request %d should be allowed", i)
		}
	}

	if sw.Allow("client-1") {
		t.Error("4th request should be rejected within window")
	}
}

func TestSlidingWindowExpiry(t *testing.T) {
	sw := NewSlidingWindow(2, 200*time.Millisecond)

	sw.Allow("client-1")
	sw.Allow("client-1")

	// Wait for window to expire
	time.Sleep(250 * time.Millisecond)

	if !sw.Allow("client-1") {
		t.Error("should allow after window expires")
	}
}
