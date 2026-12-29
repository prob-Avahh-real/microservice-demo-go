package breaker

import (
	"testing"
	"time"
)

func TestBreakerOpensAfterMinimumFailures(t *testing.T) {
	b := New(Config{
		FailureRateThreshold:             50,
		SlidingWindowSize:                6,
		MinimumNumberOfCalls:             3,
		WaitDurationInOpenState:          50 * time.Millisecond,
		PermittedNumberOfCallsInHalfOpen: 2,
		Timeout:                          time.Second,
	})
	for i := 0; i < 3; i++ {
		if err := b.Allow(); err != nil {
			t.Fatalf("call %d should be allowed: %v", i, err)
		}
		b.Failure()
	}
	if b.State() != StateOpen {
		t.Fatalf("expected OPEN, got %s", b.State())
	}
	if err := b.Allow(); err != ErrCallNotPermitted {
		t.Fatalf("expected CallNotPermitted, got %v", err)
	}
}

func TestBreakerHalfOpenThenClose(t *testing.T) {
	b := New(Config{
		FailureRateThreshold:             50,
		SlidingWindowSize:                4,
		MinimumNumberOfCalls:             2,
		WaitDurationInOpenState:          20 * time.Millisecond,
		PermittedNumberOfCallsInHalfOpen: 2,
	})
	_ = b.Allow()
	b.Failure()
	_ = b.Allow()
	b.Failure()
	if b.State() != StateOpen {
		t.Fatalf("expected OPEN, got %s", b.State())
	}
	time.Sleep(30 * time.Millisecond)
	if err := b.Allow(); err != nil {
		t.Fatalf("half-open should allow probe: %v", err)
	}
	b.Success()
	if err := b.Allow(); err != nil {
		t.Fatalf("second probe should be allowed: %v", err)
	}
	b.Success()
	if b.State() != StateClosed {
		t.Fatalf("expected CLOSED after successful probes, got %s", b.State())
	}
}

func TestLocalFallbackDoesNotOpenQuickly(t *testing.T) {
	b := New(DefaultConfig())
	for i := 0; i < 5; i++ {
		if err := b.Allow(); err != nil {
			t.Fatalf("local fallback should still allow call %d", i)
		}
		b.Failure()
	}
	if b.State() != StateClosed {
		t.Fatalf("local fallback min calls is 100; breaker should stay CLOSED, got %s", b.State())
	}
}
