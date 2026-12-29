package breaker

import (
	"errors"
	"sync"
	"time"
)

var ErrCallNotPermitted = errors.New("CallNotPermitted")

type State int

const (
	StateClosed State = iota
	StateHalfOpen
	StateOpen
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "CLOSED"
	case StateHalfOpen:
		return "HALF_OPEN"
	case StateOpen:
		return "OPEN"
	default:
		return "UNKNOWN"
	}
}

type Config struct {
	FailureRateThreshold             float64
	SlidingWindowSize                int
	MinimumNumberOfCalls             int
	WaitDurationInOpenState          time.Duration
	PermittedNumberOfCallsInHalfOpen int
	Timeout                          time.Duration
}

func DefaultConfig() Config {
	return Config{
		FailureRateThreshold:             50,
		SlidingWindowSize:                100,
		MinimumNumberOfCalls:             100,
		WaitDurationInOpenState:          60 * time.Second,
		PermittedNumberOfCallsInHalfOpen: 2,
		Timeout:                          5 * time.Second,
	}
}

// Breaker is a concurrency-safe sliding-window circuit breaker.
type Breaker struct {
	mu sync.Mutex

	cfg Config

	state         State
	window        []bool
	windowPos     int
	windowFilled  int
	openedAt      time.Time
	halfOpenCalls int
	halfOpenOK    int
	halfOpenFail  int
	onStateChange func(State)
	now           func() time.Time
}

func New(cfg Config) *Breaker {
	if cfg.SlidingWindowSize <= 0 {
		cfg.SlidingWindowSize = 100
	}
	if cfg.MinimumNumberOfCalls <= 0 {
		cfg.MinimumNumberOfCalls = cfg.SlidingWindowSize
	}
	if cfg.FailureRateThreshold <= 0 {
		cfg.FailureRateThreshold = 50
	}
	if cfg.WaitDurationInOpenState <= 0 {
		cfg.WaitDurationInOpenState = 60 * time.Second
	}
	if cfg.PermittedNumberOfCallsInHalfOpen <= 0 {
		cfg.PermittedNumberOfCallsInHalfOpen = 2
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}
	return &Breaker{
		cfg:    cfg,
		state:  StateClosed,
		window: make([]bool, cfg.SlidingWindowSize),
		now:    time.Now,
	}
}

func (b *Breaker) SetOnStateChange(fn func(State)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.onStateChange = fn
}

func (b *Breaker) Config() Config {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.cfg
}

func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.maybeTransitionLocked()
	return b.state
}

func (b *Breaker) Allow() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.maybeTransitionLocked()
	switch b.state {
	case StateOpen:
		return ErrCallNotPermitted
	case StateHalfOpen:
		if b.halfOpenCalls >= b.cfg.PermittedNumberOfCallsInHalfOpen {
			return ErrCallNotPermitted
		}
		b.halfOpenCalls++
		return nil
	default:
		return nil
	}
}

func (b *Breaker) Success() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.maybeTransitionLocked()
	if b.state == StateHalfOpen {
		b.halfOpenOK++
		if b.halfOpenOK+b.halfOpenFail >= b.cfg.PermittedNumberOfCallsInHalfOpen {
			if b.halfOpenFail == 0 {
				b.transitionLocked(StateClosed)
			} else {
				b.transitionLocked(StateOpen)
			}
		}
		return
	}
	b.recordLocked(false)
}

func (b *Breaker) Failure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.maybeTransitionLocked()
	if b.state == StateHalfOpen {
		b.halfOpenFail++
		b.transitionLocked(StateOpen)
		return
	}
	b.recordLocked(true)
	b.evaluateLocked()
}

func (b *Breaker) recordLocked(failure bool) {
	b.window[b.windowPos] = failure
	b.windowPos = (b.windowPos + 1) % len(b.window)
	if b.windowFilled < len(b.window) {
		b.windowFilled++
	}
}

func (b *Breaker) evaluateLocked() {
	if b.state != StateClosed {
		return
	}
	if b.windowFilled < b.cfg.MinimumNumberOfCalls {
		return
	}
	failures := 0
	n := b.windowFilled
	for i := 0; i < n; i++ {
		if b.window[i] {
			failures++
		}
	}
	rate := float64(failures) * 100 / float64(n)
	if rate >= b.cfg.FailureRateThreshold {
		b.transitionLocked(StateOpen)
	}
}

func (b *Breaker) maybeTransitionLocked() {
	if b.state == StateOpen && b.now().Sub(b.openedAt) >= b.cfg.WaitDurationInOpenState {
		b.transitionLocked(StateHalfOpen)
	}
}

func (b *Breaker) transitionLocked(next State) {
	if b.state == next {
		if next == StateOpen {
			b.openedAt = b.now()
		}
		return
	}
	b.state = next
	switch next {
	case StateOpen:
		b.openedAt = b.now()
		b.halfOpenCalls, b.halfOpenOK, b.halfOpenFail = 0, 0, 0
	case StateHalfOpen:
		b.halfOpenCalls, b.halfOpenOK, b.halfOpenFail = 0, 0, 0
	case StateClosed:
		b.window = make([]bool, b.cfg.SlidingWindowSize)
		b.windowPos = 0
		b.windowFilled = 0
		b.halfOpenCalls, b.halfOpenOK, b.halfOpenFail = 0, 0, 0
	}
	if b.onStateChange != nil {
		b.onStateChange(next)
	}
}
