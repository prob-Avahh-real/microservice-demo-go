package order

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/breaker"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/observe"
)

type Chaos struct {
	mu                   sync.Mutex
	failAfterDeduct      bool
	interruptAfterDeduct bool
	tripCount            int
}

func (c *Chaos) FailAfterDeduct() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.failAfterDeduct
}

func (c *Chaos) InterruptAfterDeduct() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.interruptAfterDeduct
}

func (c *Chaos) ToggleFailAfterDeduct(on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failAfterDeduct = on
	if !on {
		c.tripCount = 0
	}
}

func (c *Chaos) ToggleInterruptAfterDeduct(on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.interruptAfterDeduct = on
}

func (c *Chaos) RecordTrip() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tripCount++
}

func (c *Chaos) Snapshot() map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	return map[string]any{
		"failAfterDeduct":      c.failAfterDeduct,
		"interruptAfterDeduct": c.interruptAfterDeduct,
		"tripCount":            c.tripCount,
	}
}

func (c *Chaos) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failAfterDeduct = false
	c.interruptAfterDeduct = false
	c.tripCount = 0
}

type Runtime struct {
	mu                  sync.RWMutex
	MaxQuantityPerOrder int
	RecoveryInterval    time.Duration
	RecoveryMinAge      time.Duration
	ConfigFingerprint   string
	FromConfigServer    bool
	ConfigSource        string
	Breaker             breaker.Config
}

func (r *Runtime) Snapshot() Runtime {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return Runtime{
		MaxQuantityPerOrder: r.MaxQuantityPerOrder,
		RecoveryInterval:    r.RecoveryInterval,
		RecoveryMinAge:      r.RecoveryMinAge,
		ConfigFingerprint:   r.ConfigFingerprint,
		FromConfigServer:    r.FromConfigServer,
		ConfigSource:        r.ConfigSource,
		Breaker:             r.Breaker,
	}
}

type Service struct {
	store   *Store
	client  InventoryClient
	breaker *breaker.Breaker
	chaos   *Chaos
	runtime *Runtime
	metrics *observe.Metrics
}

func NewService(store *Store, client InventoryClient, br *breaker.Breaker, chaos *Chaos, runtime *Runtime, metrics *observe.Metrics) *Service {
	return &Service{store: store, client: client, breaker: br, chaos: chaos, runtime: runtime, metrics: metrics}
}

func (s *Service) SetBreaker(br *breaker.Breaker) { s.breaker = br }

type ConflictError struct {
	Key string
}

func (e ConflictError) Error() string {
	return "Idempotency-Key " + e.Key + " was reused with a different payload"
}

func (s *Service) PlaceOrder(ctx context.Context, sku string, quantity int, idempotencyKey string) (api.OrderResult, error) {
	key, err := api.NormalizeIdempotencyKey(idempotencyKey)
	if err != nil {
		return api.OrderResult{}, err
	}
	fingerprint := api.Fingerprint(sku, quantity)

	if key != "" {
		lock := s.store.KeyLock(key)
		lock.Lock()
		defer lock.Unlock()
		if existing := s.store.ByKey(key); existing != nil {
			return s.replay(ctx, existing, fingerprint)
		}
	}

	maxQty := s.runtime.Snapshot().MaxQuantityPerOrder
	if maxQty <= 0 {
		maxQty = 1
	}
	if quantity <= 0 || quantity > maxQty {
		return s.persistTerminal(sku, quantity, api.StatusRejected, api.CodeInvalidRequest, "", -1, key, fingerprint), nil
	}

	rec := s.newPending(sku, quantity, key, fingerprint)
	if err := s.store.Insert(rec); err != nil {
		if key != "" {
			if winner := s.store.ByKey(key); winner != nil {
				return s.replay(ctx, winner, fingerprint)
			}
		}
		return api.OrderResult{}, err
	}
	return s.executeSaga(ctx, rec)
}

func (s *Service) RecoverStuck(ctx context.Context, cutoff time.Time) int {
	recovered := 0
	for _, rec := range s.store.Stuck(cutoff) {
		lock := s.store.OrderLock(rec.OrderNo)
		lock.Lock()
		current := s.store.ByNo(rec.OrderNo)
		if current == nil {
			lock.Unlock()
			continue
		}
		var err error
		if current.Status == api.StatusCompensating {
			_, err = s.compensate(ctx, current, current.ErrorType)
		} else if current.Status == api.StatusPending {
			errorType := current.ErrorType
			if errorType == "" {
				errorType = "Recovery"
			}
			_, err = s.reconcileUnknown(ctx, current, errorType)
		}
		lock.Unlock()
		if err != nil {
			observe.Logger(ctx).Warn("order.recover.failed", "orderNo", rec.OrderNo, "err", err.Error())
			continue
		}
		recovered++
	}
	return recovered
}

func (s *Service) List() []api.OrderResult { return s.store.List() }

func (s *Service) Find(orderNo string) *api.OrderResult {
	rec := s.store.ByNo(orderNo)
	if rec == nil {
		return nil
	}
	res := rec.Result()
	return &res
}

func (s *Service) Clear() int { return s.store.Clear() }

func (s *Service) replay(ctx context.Context, existing *Record, fingerprint string) (api.OrderResult, error) {
	if existing.Fingerprint != "" && existing.Fingerprint != fingerprint {
		return api.OrderResult{}, ConflictError{Key: existing.Idempotency}
	}
	if s.metrics != nil {
		s.metrics.IdempotentReplay.Inc()
	}
	observe.Logger(ctx).Info("order.idempotent.replay", "key", existing.Idempotency, "orderNo", existing.OrderNo, "status", existing.Status)

	switch existing.Status {
	case api.StatusPending:
		return s.reconcileUnknown(ctx, existing, existing.ErrorType)
	case api.StatusCompensating:
		return s.compensate(ctx, existing, existing.ErrorType)
	case api.StatusDegraded:
		existing.Status = api.StatusPending
		existing.Reason = api.CodeOK
		existing.ErrorType = ""
		existing.Remaining = -1
		existing.UpdatedAt = time.Now().UTC()
		s.store.Save(existing)
		return s.executeSaga(ctx, existing)
	default:
		return existing.Result(), nil
	}
}

func (s *Service) executeSaga(ctx context.Context, rec *Record) (api.OrderResult, error) {
	lock := s.store.OrderLock(rec.OrderNo)
	lock.Lock()
	defer lock.Unlock()

	if err := s.breaker.Allow(); err != nil {
		return s.reconcileUnknown(ctx, rec, "CallNotPermitted")
	}

	timeout := s.breaker.Config().Timeout
	callCtx := ctx
	var cancel context.CancelFunc
	if timeout > 0 {
		callCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	result, err := s.client.Deduct(callCtx, api.DeductCommand{SKU: rec.SKU, Quantity: rec.Quantity, DeductionID: rec.OrderNo})
	if err != nil {
		s.breaker.Failure()
		return s.reconcileUnknown(ctx, rec, errorType(err))
	}
	s.breaker.Success()

	if !result.Success {
		return s.transition(rec, api.StatusRejected, result.Reason, "", result.Remaining), nil
	}

	if s.chaos.FailAfterDeduct() {
		s.chaos.RecordTrip()
		observe.Logger(ctx).Warn("order.chaos.failAfterDeduct", "orderNo", rec.OrderNo, "sku", rec.SKU, "qty", rec.Quantity)
		return s.compensate(ctx, rec, "SimulatedPersistFailure")
	}
	if s.chaos.InterruptAfterDeduct() {
		s.chaos.RecordTrip()
		observe.Logger(ctx).Warn("order.chaos.interruptAfterDeduct", "orderNo", rec.OrderNo)
		return s.transition(rec, api.StatusPending, api.CodeOutcomeUnknown, "SimulatedInterrupt", -1), nil
	}
	return s.transition(rec, api.StatusCreated, api.CodeOK, "", result.Remaining), nil
}

func (s *Service) reconcileUnknown(ctx context.Context, rec *Record, errorType string) (api.OrderResult, error) {
	view, err := s.client.Deduction(ctx, rec.OrderNo)
	if err != nil {
		observe.Logger(ctx).Warn("order.reconcile.queryFailed", "orderNo", rec.OrderNo, "err", err.Error())
		return s.transition(rec, api.StatusPending, api.CodeOutcomeUnknown, errorType, -1), nil
	}
	if view.Found && view.Success && !view.Restored {
		if s.chaos.FailAfterDeduct() {
			s.chaos.RecordTrip()
			return s.compensate(ctx, rec, errorType)
		}
		observe.Logger(ctx).Info("order.reconcile.forward", "orderNo", rec.OrderNo, "remaining", view.Remaining)
		return s.transition(rec, api.StatusCreated, api.CodeOK, errorType, view.Remaining), nil
	}
	if view.Found && view.Restored {
		return s.transition(rec, api.StatusCompensated, api.CodeSagaCompensated, errorType, view.Remaining), nil
	}
	if view.Found && !view.Success {
		return s.transition(rec, api.StatusRejected, view.Reason, "", view.Remaining), nil
	}
	return s.transition(rec, api.StatusDegraded, api.CodeUpstreamUnavailable, errorType, -1), nil
}

func (s *Service) compensate(ctx context.Context, rec *Record, errorType string) (api.OrderResult, error) {
	s.transition(rec, api.StatusCompensating, api.CodeSagaCompensating, errorType, -1)
	restored, err := s.client.Restore(ctx, rec.OrderNo)
	if err == nil && restored.Found && (restored.Restored || restored.AlreadyDone) {
		if s.metrics != nil {
			s.metrics.SagaCompensation.WithLabelValues("applied").Inc()
		}
		observe.Logger(ctx).Info("order.compensate.done", "orderNo", rec.OrderNo, "remaining", restored.Remaining)
		return s.transition(rec, api.StatusCompensated, api.CodeSagaCompensated, errorType, restored.Remaining), nil
	}
	if err == nil && !restored.Found {
		return s.transition(rec, api.StatusDegraded, api.CodeUpstreamUnavailable, errorType, -1), nil
	}
	if s.metrics != nil {
		s.metrics.SagaCompensation.WithLabelValues("deferred").Inc()
	}
	if err != nil {
		observe.Logger(ctx).Warn("order.compensate.failed", "orderNo", rec.OrderNo, "err", err.Error())
	}
	return s.transition(rec, api.StatusCompensating, api.CodeSagaCompensating, errorType, -1), nil
}

func (s *Service) persistTerminal(sku string, quantity int, status, reason, errorType string, remaining int, key, fingerprint string) api.OrderResult {
	now := time.Now().UTC()
	rec := &Record{
		OrderNo: newOrderNo(), SKU: sku, Quantity: quantity, Status: status, Reason: reason,
		ErrorType: errorType, Remaining: remaining, CreatedAt: now, UpdatedAt: now,
		Idempotency: key, Fingerprint: fingerprint,
	}
	_ = s.store.Insert(rec)
	if s.metrics != nil {
		s.metrics.OrdersPlaced.WithLabelValues(status).Inc()
	}
	return rec.Result()
}

func (s *Service) newPending(sku string, quantity int, key, fingerprint string) *Record {
	now := time.Now().UTC()
	return &Record{
		OrderNo: newOrderNo(), SKU: sku, Quantity: quantity, Status: api.StatusPending,
		Reason: api.CodeOK, Remaining: -1, CreatedAt: now, UpdatedAt: now,
		Idempotency: key, Fingerprint: fingerprint,
	}
}

func (s *Service) transition(rec *Record, status, reason, errorType string, remaining int) api.OrderResult {
	rec.Status = status
	rec.Reason = reason
	rec.ErrorType = errorType
	rec.Remaining = remaining
	rec.UpdatedAt = time.Now().UTC()
	s.store.Save(rec)
	if s.metrics != nil {
		s.metrics.OrdersPlaced.WithLabelValues(status).Inc()
	}
	observe.Logger(context.Background()).Info("order.transition",
		"orderNo", rec.OrderNo, "sku", rec.SKU, "qty", rec.Quantity,
		"status", status, "reason", reason, "remaining", remaining)
	return rec.Result()
}

func newOrderNo() string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "ORD-" + strings.ToUpper(hex.EncodeToString([]byte(time.Now().Format("150405"))))[:8]
	}
	return "ORD-" + strings.ToUpper(hex.EncodeToString(b[:]))
}

func errorType(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, breaker.ErrCallNotPermitted) {
		return "CallNotPermitted"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "Timeout"
	}
	return "TechnicalFailure"
}

func (s *Service) Breaker() *breaker.Breaker { return s.breaker }
func (s *Service) Chaos() *Chaos             { return s.chaos }
func (s *Service) Runtime() *Runtime         { return s.runtime }
