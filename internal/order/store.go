package order

import (
	"sync"
	"time"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
)

type Record struct {
	OrderNo     string
	SKU         string
	Quantity    int
	Status      string
	Reason      string
	ErrorType   string
	Remaining   int
	CreatedAt   time.Time
	UpdatedAt   time.Time
	Idempotency string
	Fingerprint string
}

func (r Record) Result() api.OrderResult {
	return api.OrderResult{
		OrderNo:   r.OrderNo,
		SKU:       r.SKU,
		Quantity:  r.Quantity,
		Status:    r.Status,
		Reason:    r.Reason,
		ErrorType: r.ErrorType,
		Remaining: r.Remaining,
		CreatedAt: r.CreatedAt,
	}
}

type Store struct {
	mu    sync.Mutex
	byNo  map[string]*Record
	byKey map[string]string
	order []string
	keyMu map[string]*sync.Mutex
	ordMu map[string]*sync.Mutex
}

func NewStore() *Store {
	return &Store{
		byNo:  map[string]*Record{},
		byKey: map[string]string{},
		keyMu: map[string]*sync.Mutex{},
		ordMu: map[string]*sync.Mutex{},
	}
}

func (s *Store) KeyLock(key string) *sync.Mutex {
	s.mu.Lock()
	defer s.mu.Unlock()
	if key == "" {
		return &sync.Mutex{}
	}
	m, ok := s.keyMu[key]
	if !ok {
		m = &sync.Mutex{}
		s.keyMu[key] = m
	}
	return m
}

func (s *Store) OrderLock(orderNo string) *sync.Mutex {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.ordMu[orderNo]
	if !ok {
		m = &sync.Mutex{}
		s.ordMu[orderNo] = m
	}
	return m
}

func (s *Store) Insert(rec *Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec.Idempotency != "" {
		if _, exists := s.byKey[rec.Idempotency]; exists {
			return errDuplicateKey
		}
		s.byKey[rec.Idempotency] = rec.OrderNo
	}
	cp := *rec
	s.byNo[rec.OrderNo] = &cp
	s.order = append(s.order, rec.OrderNo)
	return nil
}

func (s *Store) Save(rec *Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *rec
	s.byNo[rec.OrderNo] = &cp
}

func (s *Store) ByKey(key string) *Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	orderNo, ok := s.byKey[key]
	if !ok {
		return nil
	}
	rec := s.byNo[orderNo]
	if rec == nil {
		return nil
	}
	cp := *rec
	return &cp
}

func (s *Store) ByNo(orderNo string) *Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := s.byNo[orderNo]
	if rec == nil {
		return nil
	}
	cp := *rec
	return &cp
}

func (s *Store) List() []api.OrderResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]api.OrderResult, 0, len(s.order))
	for i := len(s.order) - 1; i >= 0; i-- {
		if rec := s.byNo[s.order[i]]; rec != nil {
			out = append(out, rec.Result())
		}
	}
	return out
}

func (s *Store) Stuck(cutoff time.Time) []*Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*Record
	for _, rec := range s.byNo {
		if (rec.Status == api.StatusPending || rec.Status == api.StatusCompensating) && rec.UpdatedAt.Before(cutoff) {
			cp := *rec
			out = append(out, &cp)
		}
	}
	return out
}

func (s *Store) Clear() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := len(s.byNo)
	s.byNo = map[string]*Record{}
	s.byKey = map[string]string{}
	s.order = nil
	s.keyMu = map[string]*sync.Mutex{}
	s.ordMu = map[string]*sync.Mutex{}
	return n
}

type duplicateKeyError struct{}

func (duplicateKeyError) Error() string { return "duplicate idempotency key" }

var errDuplicateKey = duplicateKeyError{}
