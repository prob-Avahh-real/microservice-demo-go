package inventory

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
)

func TestDeductAndQuery(t *testing.T) {
	s := NewStore(nil)
	s.SetLimits(5, 50)
	res := s.Deduct("APPLE", 3, "DED-1")
	if !res.Success || res.Remaining != 97 {
		t.Fatalf("unexpected deduct result: %+v", res)
	}
	view := s.Query("APPLE")
	if view.Available != 97 {
		t.Fatalf("available=%d", view.Available)
	}
}

func TestDeductionIdempotentReplay(t *testing.T) {
	s := NewStore(nil)
	first := s.Deduct("APPLE", 3, "DED-REPLAY")
	second := s.Deduct("APPLE", 3, "DED-REPLAY")
	if first.Remaining != second.Remaining {
		t.Fatalf("replay changed remaining: %d vs %d", first.Remaining, second.Remaining)
	}
	if s.Query("APPLE").Available != 97 {
		t.Fatalf("stock deducted twice")
	}
}

func TestRestoreIsIdempotent(t *testing.T) {
	s := NewStore(nil)
	s.Deduct("APPLE", 4, "DED-R")
	first := s.Restore("DED-R")
	second := s.Restore("DED-R")
	if !first.Restored || !second.AlreadyDone {
		t.Fatalf("restore results: %+v %+v", first, second)
	}
	if s.Query("APPLE").Available != 100 {
		t.Fatalf("stock not restored once: %d", s.Query("APPLE").Available)
	}
}

func TestConcurrentDeductDoesNotOversell(t *testing.T) {
	s := NewStore(nil)
	s.Reset()
	const stock = 50
	s.mu.Lock()
	s.items["RACE"] = &item{SKU: "RACE", Available: stock}
	s.mu.Unlock()

	var success atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res := s.Deduct("RACE", 1, "")
			if res.Success {
				success.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if success.Load() != stock {
		t.Fatalf("expected %d successful deducts, got %d", stock, success.Load())
	}
	if got := s.Query("RACE").Available; got != 0 {
		t.Fatalf("remaining stock %d, want 0", got)
	}
}

func TestConcurrentSameDeductionIDDeductsOnce(t *testing.T) {
	s := NewStore(nil)
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = s.Deduct("MONITOR", 2, "SAME-DED")
		}()
	}
	wg.Wait()
	if got := s.Query("MONITOR").Available; got != 998 {
		t.Fatalf("expected one deduction of 2, remaining=%d", got)
	}
}

func TestLowStockUsesThreshold(t *testing.T) {
	s := NewStore(nil)
	s.SetLimits(5, 50)
	if !s.Query("PEAR").LowStock {
		t.Fatal("PEAR with 3 units should be lowStock when threshold is 5")
	}
	s.SetLimits(2, 50)
	if s.Query("PEAR").LowStock {
		t.Fatal("PEAR with 3 units should not be lowStock when threshold is 2")
	}
}

func TestInsufficientStockIsBusinessRejection(t *testing.T) {
	s := NewStore(nil)
	res := s.Deduct("PEAR", 4, "DED-PEAR")
	if res.Success || res.Reason != api.CodeInsufficientStock {
		t.Fatalf("expected INSUFFICIENT_STOCK, got %+v", res)
	}
}
