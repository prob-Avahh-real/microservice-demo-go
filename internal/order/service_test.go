package order

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/breaker"
)

type fakeInventory struct {
	mu          sync.Mutex
	stock       map[string]int
	ledger      map[string]api.DeductionView
	deductErr   error
	lookupErr   error
	restoreErr  error
	deductCalls atomic.Int64
}

func newFake() *fakeInventory {
	return &fakeInventory{
		stock:  map[string]int{"APPLE": 100, "MONITOR": 1000, "PEAR": 3},
		ledger: map[string]api.DeductionView{},
	}
}

func (f *fakeInventory) Deduct(_ context.Context, cmd api.DeductCommand) (api.DeductResult, error) {
	f.deductCalls.Add(1)
	if f.deductErr != nil {
		return api.DeductResult{}, f.deductErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if existing, ok := f.ledger[cmd.DeductionID]; ok {
		return api.DeductResult{SKU: existing.SKU, Requested: existing.Quantity, Remaining: existing.Remaining, Success: existing.Success, Reason: existing.Reason, DeductionID: existing.DeductionID}, nil
	}
	avail := f.stock[cmd.SKU]
	if avail < cmd.Quantity {
		view := api.DeductionView{DeductionID: cmd.DeductionID, Found: true, Success: false, SKU: cmd.SKU, Quantity: cmd.Quantity, Remaining: avail, Reason: api.CodeInsufficientStock}
		f.ledger[cmd.DeductionID] = view
		return api.DeductResult{SKU: cmd.SKU, Requested: cmd.Quantity, Remaining: avail, Success: false, Reason: api.CodeInsufficientStock, DeductionID: cmd.DeductionID}, nil
	}
	f.stock[cmd.SKU] = avail - cmd.Quantity
	view := api.DeductionView{DeductionID: cmd.DeductionID, Found: true, Success: true, SKU: cmd.SKU, Quantity: cmd.Quantity, Remaining: f.stock[cmd.SKU], Reason: api.CodeOK}
	f.ledger[cmd.DeductionID] = view
	return api.DeductResult{SKU: cmd.SKU, Requested: cmd.Quantity, Remaining: view.Remaining, Success: true, Reason: api.CodeOK, DeductionID: cmd.DeductionID}, nil
}

func (f *fakeInventory) Deduction(_ context.Context, id string) (api.DeductionView, error) {
	if f.lookupErr != nil {
		return api.DeductionView{}, f.lookupErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if view, ok := f.ledger[id]; ok {
		return view, nil
	}
	return api.MissingDeduction(id), nil
}

func (f *fakeInventory) Restore(_ context.Context, id string) (api.RestoreResult, error) {
	if f.restoreErr != nil {
		return api.RestoreResult{}, f.restoreErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	view, ok := f.ledger[id]
	if !ok {
		return api.RestoreResult{DeductionID: id, Found: false, Remaining: -1, Reason: api.CodeDeductionNotFound}, nil
	}
	if view.Restored {
		return api.RestoreResult{DeductionID: id, SKU: view.SKU, Quantity: view.Quantity, Remaining: f.stock[view.SKU], AlreadyDone: true, Found: true, Reason: api.CodeOK}, nil
	}
	if !view.Success {
		return api.RestoreResult{DeductionID: id, Found: true, Remaining: -1, Reason: view.Reason}, nil
	}
	f.stock[view.SKU] += view.Quantity
	view.Restored = true
	view.Remaining = f.stock[view.SKU]
	f.ledger[id] = view
	return api.RestoreResult{DeductionID: id, SKU: view.SKU, Quantity: view.Quantity, Remaining: view.Remaining, Restored: true, Found: true, Reason: api.CodeOK}, nil
}

func newTestService(fake *fakeInventory) *Service {
	rt := DefaultRuntime()
	rt.MaxQuantityPerOrder = 20
	br := breaker.New(breaker.Config{MinimumNumberOfCalls: 100, SlidingWindowSize: 100, FailureRateThreshold: 50, WaitDurationInOpenState: time.Second, PermittedNumberOfCallsInHalfOpen: 2, Timeout: time.Second})
	return NewService(NewStore(), fake, br, &Chaos{}, rt, nil)
}

func TestPlaceOrderCreated(t *testing.T) {
	svc := newTestService(newFake())
	res, err := svc.PlaceOrder(context.Background(), "APPLE", 3, "")
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != api.StatusCreated || res.Remaining != 97 {
		t.Fatalf("got %+v", res)
	}
}

func TestPlaceOrderRejectedByBusiness(t *testing.T) {
	svc := newTestService(newFake())
	res, err := svc.PlaceOrder(context.Background(), "PEAR", 4, "")
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != api.StatusRejected || res.Reason != api.CodeInsufficientStock {
		t.Fatalf("got %+v", res)
	}
}

func TestPlaceOrderDegradedWhenLookupMisses(t *testing.T) {
	fake := newFake()
	fake.deductErr = errors.New("connection refused")
	svc := newTestService(fake)
	res, err := svc.PlaceOrder(context.Background(), "APPLE", 2, "")
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != api.StatusDegraded || res.Reason != api.CodeUpstreamUnavailable {
		t.Fatalf("got %+v", res)
	}
}

func TestPlaceOrderPendingWhenOutcomeUnknown(t *testing.T) {
	fake := newFake()
	fake.deductErr = errors.New("timeout")
	fake.lookupErr = errors.New("query failed")
	svc := newTestService(fake)
	res, err := svc.PlaceOrder(context.Background(), "APPLE", 2, "")
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != api.StatusPending || res.Remaining != -1 || res.Reason != api.CodeOutcomeUnknown {
		t.Fatalf("got %+v", res)
	}
}

func TestIdempotentReplayAndConflict(t *testing.T) {
	fake := newFake()
	svc := newTestService(fake)
	first, err := svc.PlaceOrder(context.Background(), "APPLE", 3, "idem-key-01")
	if err != nil {
		t.Fatal(err)
	}
	second, err := svc.PlaceOrder(context.Background(), "APPLE", 3, "idem-key-01")
	if err != nil {
		t.Fatal(err)
	}
	if first.OrderNo != second.OrderNo {
		t.Fatalf("replay produced a second order")
	}
	if fake.deductCalls.Load() != 1 {
		t.Fatalf("deduct called %d times", fake.deductCalls.Load())
	}
	_, err = svc.PlaceOrder(context.Background(), "APPLE", 4, "idem-key-01")
	if err == nil {
		t.Fatal("expected conflict")
	}
	if _, ok := err.(ConflictError); !ok {
		t.Fatalf("expected ConflictError, got %T", err)
	}
}

func TestCompensateWhenFailAfterDeduct(t *testing.T) {
	fake := newFake()
	svc := newTestService(fake)
	svc.Chaos().ToggleFailAfterDeduct(true)
	res, err := svc.PlaceOrder(context.Background(), "APPLE", 2, "")
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != api.StatusCompensated || res.Reason != api.CodeSagaCompensated {
		t.Fatalf("got %+v", res)
	}
	if fake.stock["APPLE"] != 100 {
		t.Fatalf("stock not restored: %d", fake.stock["APPLE"])
	}
}

type timeoutAfterCommit struct {
	*fakeInventory
}

func (t timeoutAfterCommit) Deduct(ctx context.Context, cmd api.DeductCommand) (api.DeductResult, error) {
	_, _ = t.fakeInventory.Deduct(ctx, cmd)
	return api.DeductResult{}, errors.New("read timeout")
}

func TestForwardRecoverWhenDeductionExists(t *testing.T) {
	fake := newFake()
	svc := newTestService(fake)
	svc.client = timeoutAfterCommit{fake}
	res, err := svc.PlaceOrder(context.Background(), "APPLE", 2, "")
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != api.StatusCreated || res.Remaining != 98 {
		t.Fatalf("expected forward recovery to CREATED, got %+v", res)
	}
	if fake.stock["APPLE"] != 98 {
		t.Fatalf("stock should stay deducted after forward recovery, got %d", fake.stock["APPLE"])
	}
}

func TestRecoveryCompletesInterruptedSaga(t *testing.T) {
	fake := newFake()
	svc := newTestService(fake)
	svc.Chaos().ToggleInterruptAfterDeduct(true)
	res, err := svc.PlaceOrder(context.Background(), "APPLE", 2, "interrupt-key-01")
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != api.StatusPending {
		t.Fatalf("expected PENDING interrupt, got %+v", res)
	}
	if fake.stock["APPLE"] != 98 {
		t.Fatalf("stock should already be deducted, got %d", fake.stock["APPLE"])
	}
	svc.Chaos().ToggleInterruptAfterDeduct(false)
	n := svc.RecoverStuck(context.Background(), time.Now().Add(time.Second))
	if n != 1 {
		t.Fatalf("recovered %d", n)
	}
	got := svc.Find(res.OrderNo)
	if got == nil || got.Status != api.StatusCreated {
		t.Fatalf("expected CREATED after recovery, got %+v", got)
	}
}

func TestConcurrentIdempotencyKeyCreatesOneOrder(t *testing.T) {
	fake := newFake()
	svc := newTestService(fake)
	const n = 40
	var wg sync.WaitGroup
	results := make([]api.OrderResult, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], errs[i] = svc.PlaceOrder(context.Background(), "MONITOR", 1, "concurrent-key-01")
		}(i)
	}
	wg.Wait()
	orderNo := ""
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("goroutine %d: %v", i, errs[i])
		}
		if orderNo == "" {
			orderNo = results[i].OrderNo
		}
		if results[i].OrderNo != orderNo {
			t.Fatalf("saw multiple order numbers: %s vs %s", orderNo, results[i].OrderNo)
		}
	}
	if fake.stock["MONITOR"] != 999 {
		t.Fatalf("stock deducted more than once: %d", fake.stock["MONITOR"])
	}
}

func TestConcurrentCompensationsRestoreStock(t *testing.T) {
	fake := newFake()
	svc := newTestService(fake)
	svc.Chaos().ToggleFailAfterDeduct(true)
	const n = 20
	var wg sync.WaitGroup
	var compensated atomic.Int64
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := svc.PlaceOrder(context.Background(), "APPLE", 1, "")
			if err == nil && res.Status == api.StatusCompensated {
				compensated.Add(1)
			}
		}()
	}
	wg.Wait()
	if compensated.Load() != n {
		t.Fatalf("compensated %d/%d", compensated.Load(), n)
	}
	if fake.stock["APPLE"] != 100 {
		t.Fatalf("stock leaked after concurrent compensations: %d", fake.stock["APPLE"])
	}
}

func TestOverLimitRejectedWithoutDeduct(t *testing.T) {
	fake := newFake()
	svc := newTestService(fake)
	res, err := svc.PlaceOrder(context.Background(), "APPLE", 21, "")
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != api.StatusRejected || res.Reason != api.CodeInvalidRequest {
		t.Fatalf("got %+v", res)
	}
	if fake.deductCalls.Load() != 0 {
		t.Fatal("over-limit order should not call inventory")
	}
}
