package inventory

import (
	"crypto/rand"
	"encoding/hex"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/observe"
)

type item struct {
	SKU       string
	Available int
	Reserved  int
}

type deduction struct {
	ID        string
	SKU       string
	Quantity  int
	Remaining int
	Success   bool
	Restored  bool
	Reason    string
	CreatedAt time.Time
}

// Store is an in-memory, concurrency-safe inventory ledger.
type Store struct {
	mu                  sync.RWMutex
	items               map[string]*item
	ledger              map[string]*deduction
	lowStockThreshold   int
	maxDeductPerRequest int
	metrics             *observe.Metrics
}

func NewStore(metrics *observe.Metrics) *Store {
	s := &Store{
		items:               map[string]*item{},
		ledger:              map[string]*deduction{},
		lowStockThreshold:   999,
		maxDeductPerRequest: 50,
		metrics:             metrics,
	}
	s.seedLocked()
	return s
}

func (s *Store) SetLimits(lowStock, maxDeduct int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if lowStock > 0 {
		s.lowStockThreshold = lowStock
	}
	if maxDeduct > 0 {
		s.maxDeductPerRequest = maxDeduct
	}
}

func (s *Store) Limits() (int, int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lowStockThreshold, s.maxDeductPerRequest
}

func (s *Store) Query(sku string) api.InventoryView {
	s.mu.RLock()
	defer s.mu.RUnlock()
	it, ok := s.items[sku]
	if !ok {
		return api.InventoryView{SKU: sku}
	}
	return s.viewLocked(it)
}

func (s *Store) QueryAll() []api.InventoryView {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]api.InventoryView, 0, len(s.items))
	for _, it := range s.items {
		out = append(out, s.viewLocked(it))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].SKU < out[j].SKU })
	return out
}

func (s *Store) Deduct(sku string, quantity int, deductionID string) api.DeductResult {
	s.mu.Lock()
	defer s.mu.Unlock()

	id := strings.TrimSpace(deductionID)
	if id == "" {
		id = "DED-" + randomHex(8)
	}
	if existing, ok := s.ledger[id]; ok {
		if s.metrics != nil {
			s.metrics.InventoryReplay.Inc()
		}
		return replay(existing)
	}

	result := s.applyDeductLocked(sku, quantity, id)
	s.ledger[id] = &deduction{
		ID:        id,
		SKU:       sku,
		Quantity:  quantity,
		Remaining: result.Remaining,
		Success:   result.Success,
		Reason:    result.Reason,
		CreatedAt: time.Now().UTC(),
	}
	if s.metrics != nil {
		label := "rejected"
		if result.Success {
			label = "success"
		}
		s.metrics.InventoryDeduct.WithLabelValues(label).Inc()
	}
	return result
}

func (s *Store) Restore(deductionID string) api.RestoreResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := strings.TrimSpace(deductionID)
	rec, ok := s.ledger[id]
	if !ok {
		if s.metrics != nil {
			s.metrics.InventoryRestore.WithLabelValues("missing").Inc()
		}
		return api.RestoreResult{DeductionID: id, Remaining: -1, Found: false, Reason: api.CodeDeductionNotFound}
	}
	if !rec.Success {
		return api.RestoreResult{DeductionID: id, Remaining: -1, Found: true, Reason: rec.Reason}
	}
	if rec.Restored {
		if s.metrics != nil {
			s.metrics.InventoryRestore.WithLabelValues("replay").Inc()
		}
		remaining := rec.Remaining
		if it := s.items[rec.SKU]; it != nil {
			remaining = it.Available
		}
		return api.RestoreResult{
			DeductionID: rec.ID, SKU: rec.SKU, Quantity: rec.Quantity, Remaining: remaining,
			AlreadyDone: true, Found: true, Reason: api.CodeOK,
		}
	}
	it := s.items[rec.SKU]
	if it == nil {
		return api.RestoreResult{DeductionID: id, Remaining: -1, Found: true, Reason: api.CodeSKUNotFound}
	}
	it.Available += rec.Quantity
	rec.Restored = true
	rec.Remaining = it.Available
	if s.metrics != nil {
		s.metrics.InventoryRestore.WithLabelValues("applied").Inc()
	}
	return api.RestoreResult{
		DeductionID: rec.ID, SKU: rec.SKU, Quantity: rec.Quantity, Remaining: it.Available,
		Restored: true, Found: true, Reason: api.CodeOK,
	}
}

func (s *Store) FindDeduction(id string) api.DeductionView {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.ledger[id]
	if !ok {
		return api.MissingDeduction(id)
	}
	return api.DeductionView{
		DeductionID: rec.ID,
		Found:       true,
		Success:     rec.Success,
		Restored:    rec.Restored,
		SKU:         rec.SKU,
		Quantity:    rec.Quantity,
		Remaining:   rec.Remaining,
		Reason:      rec.Reason,
	}
}

func (s *Store) Reset() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items = map[string]*item{}
	s.ledger = map[string]*deduction{}
	s.seedLocked()
	return len(s.items)
}

func (s *Store) applyDeductLocked(sku string, quantity int, id string) api.DeductResult {
	if quantity <= 0 || quantity > s.maxDeductPerRequest {
		return api.DeductResult{SKU: sku, Requested: quantity, Remaining: 0, Success: false, Reason: api.CodeInvalidRequest, DeductionID: id}
	}
	it := s.items[sku]
	if it == nil {
		return api.DeductResult{SKU: sku, Requested: quantity, Remaining: 0, Success: false, Reason: api.CodeSKUNotFound, DeductionID: id}
	}
	if it.Available < quantity {
		return api.DeductResult{SKU: sku, Requested: quantity, Remaining: it.Available, Success: false, Reason: api.CodeInsufficientStock, DeductionID: id}
	}
	it.Available -= quantity
	return api.DeductResult{SKU: sku, Requested: quantity, Remaining: it.Available, Success: true, Reason: api.CodeOK, DeductionID: id}
}

func (s *Store) viewLocked(it *item) api.InventoryView {
	return api.InventoryView{
		SKU:       it.SKU,
		Available: it.Available,
		Reserved:  it.Reserved,
		LowStock:  it.Available < s.lowStockThreshold,
	}
}

func (s *Store) seedLocked() {
	seed := []item{
		{SKU: "APPLE", Available: 100},
		{SKU: "PEAR", Available: 3},
		{SKU: "BANANA", Available: 0},
		{SKU: "LAPTOP", Available: 12},
		{SKU: "MONITOR", Available: 1000},
	}
	for i := range seed {
		cp := seed[i]
		s.items[cp.SKU] = &cp
	}
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return hex.EncodeToString([]byte(time.Now().Format("150405.000")))
	}
	return hex.EncodeToString(b)
}

func replay(existing *deduction) api.DeductResult {
	if existing.Restored {
		return api.DeductResult{
			SKU: existing.SKU, Requested: existing.Quantity, Remaining: existing.Remaining,
			Success: false, Reason: api.CodeAlreadyRestored, DeductionID: existing.ID,
		}
	}
	if existing.Success {
		return api.DeductResult{
			SKU: existing.SKU, Requested: existing.Quantity, Remaining: existing.Remaining,
			Success: true, Reason: api.CodeOK, DeductionID: existing.ID,
		}
	}
	return api.DeductResult{
		SKU: existing.SKU, Requested: existing.Quantity, Remaining: existing.Remaining,
		Success: false, Reason: existing.Reason, DeductionID: existing.ID,
	}
}
