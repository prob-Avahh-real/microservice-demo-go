package inventory

import (
	"context"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/configclient"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/observe"
)

type Chaos struct {
	enabled              atomic.Bool
	timeoutAfterDeduct   atomic.Bool
	failLookup           atomic.Bool
	tripCount            atomic.Int64
	delay                time.Duration
	timeoutAfterDeductMs time.Duration
}

func NewChaos() *Chaos {
	return &Chaos{
		delay:                500 * time.Millisecond,
		timeoutAfterDeductMs: 2 * time.Second,
	}
}

func (c *Chaos) SetDelay(d, timeout time.Duration) {
	if d > 0 {
		c.delay = d
	}
	if timeout > 0 {
		c.timeoutAfterDeductMs = timeout
	}
}

func (c *Chaos) Guard(ctx context.Context) error {
	if !c.enabled.Load() {
		return nil
	}
	c.tripCount.Add(1)
	timer := time.NewTimer(c.delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return errChaos
	}
}

func (c *Chaos) MaybeDelayAfterDeduct(ctx context.Context) {
	if !c.timeoutAfterDeduct.Load() {
		return
	}
	c.tripCount.Add(1)
	timer := time.NewTimer(c.timeoutAfterDeductMs)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

type chaosError struct{}

func (chaosError) Error() string {
	return "chaos injection is ON: inventory-service is simulating an outage"
}

var errChaos = chaosError{}

type Runtime struct {
	mu                  sync.RWMutex
	LowStockThreshold   int
	MaxDeductPerRequest int
	ConfigFingerprint   string
	FromConfigServer    bool
	ConfigSource        string
}

type Server struct {
	store   *Store
	chaos   *Chaos
	runtime *Runtime
	metrics *observe.Metrics
	ready   *observe.ReadyFlag
}

func NewServer(store *Store, chaos *Chaos, runtime *Runtime, metrics *observe.Metrics, ready *observe.ReadyFlag) *Server {
	return &Server{store: store, chaos: chaos, runtime: runtime, metrics: metrics, ready: ready}
}

func (s *Server) ApplyConfig(merged map[string]any, fromServer bool, source string) {
	low := configclient.Int(merged, "demo.inventory.low-stock-threshold", 999)
	max := configclient.Int(merged, "demo.inventory.max-deduct-per-request", 50)
	s.store.SetLimits(low, max)
	s.chaos.SetDelay(
		time.Duration(configclient.Int(merged, "demo.chaos.delay-millis", 500))*time.Millisecond,
		time.Duration(configclient.Int(merged, "demo.chaos.timeout-after-deduct-millis", 2000))*time.Millisecond,
	)
	s.runtime.mu.Lock()
	s.runtime.LowStockThreshold = low
	s.runtime.MaxDeductPerRequest = max
	s.runtime.ConfigFingerprint = configclient.String(merged, "demo.info.config-fingerprint", "local-fallback")
	s.runtime.FromConfigServer = fromServer
	s.runtime.ConfigSource = source
	s.runtime.mu.Unlock()
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	observe.AttachPlatform(mux, s.metrics, s.ready)
	mux.HandleFunc("GET /inventory/_list", s.list)
	mux.HandleFunc("GET /inventory/deductions/{deductionId}", s.deduction)
	mux.HandleFunc("GET /inventory/{sku}", s.query)
	mux.HandleFunc("POST /inventory/deduct", s.deduct)
	mux.HandleFunc("POST /inventory/restore", s.restore)
	mux.HandleFunc("GET /inventory/chaos", s.chaosState)
	mux.HandleFunc("POST /inventory/chaos", s.toggleChaos)
	mux.HandleFunc("POST /inventory/chaos/timeout-after-deduct", s.toggleTimeout)
	mux.HandleFunc("POST /inventory/chaos/fail-lookup", s.toggleFailLookup)
	mux.HandleFunc("POST /inventory/_reset", s.reset)
	mux.HandleFunc("GET /diagnostics/config", s.diagnostics)
	return mux
}

func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	api.WriteJSON(w, http.StatusOK, api.OK(s.store.QueryAll()))
}

func (s *Server) query(w http.ResponseWriter, r *http.Request) {
	sku := r.PathValue("sku")
	api.WriteJSON(w, http.StatusOK, api.OK(s.store.Query(sku)))
}

func (s *Server) deduction(w http.ResponseWriter, r *http.Request) {
	if s.chaos.failLookup.Load() {
		s.chaos.tripCount.Add(1)
		api.WriteJSON(w, http.StatusServiceUnavailable, api.Fail[any](api.CodeChaosInjected, "chaos injection is ON: deduction lookup is failing"))
		return
	}
	id := r.PathValue("deductionId")
	api.WriteJSON(w, http.StatusOK, api.OK(s.store.FindDeduction(id)))
}

func (s *Server) deduct(w http.ResponseWriter, r *http.Request) {
	if err := s.chaos.Guard(r.Context()); err != nil {
		if err == errChaos {
			api.WriteJSON(w, http.StatusServiceUnavailable, api.Fail[any](api.CodeChaosInjected, err.Error()))
			return
		}
		api.WriteJSON(w, http.StatusGatewayTimeout, api.Fail[any](api.CodeUpstreamUnavailable, err.Error()))
		return
	}
	var cmd api.DeductCommand
	if err := api.DecodeJSON(r, &cmd); err != nil || cmd.SKU == "" {
		api.WriteJSON(w, http.StatusBadRequest, api.Fail[any](api.CodeInvalidRequest, "sku and quantity are required"))
		return
	}
	result := s.store.Deduct(cmd.SKU, cmd.Quantity, cmd.DeductionID)
	observe.Logger(r.Context()).Info("inventory.deduct",
		"deductionId", result.DeductionID, "sku", cmd.SKU, "qty", cmd.Quantity,
		"success", result.Success, "remaining", result.Remaining, "reason", result.Reason)
	s.chaos.MaybeDelayAfterDeduct(r.Context())
	api.WriteJSON(w, http.StatusOK, api.OK(result))
}

func (s *Server) restore(w http.ResponseWriter, r *http.Request) {
	var cmd api.RestoreCommand
	if err := api.DecodeJSON(r, &cmd); err != nil || cmd.DeductionID == "" {
		api.WriteJSON(w, http.StatusBadRequest, api.Fail[any](api.CodeInvalidRequest, "deductionId is required"))
		return
	}
	result := s.store.Restore(cmd.DeductionID)
	observe.Logger(r.Context()).Info("inventory.restore", "deductionId", cmd.DeductionID, "restored", result.Restored, "alreadyDone", result.AlreadyDone)
	api.WriteJSON(w, http.StatusOK, api.OK(result))
}

func (s *Server) chaosState(w http.ResponseWriter, _ *http.Request) {
	api.WriteJSON(w, http.StatusOK, api.OK(s.snapshotChaos()))
}

func (s *Server) toggleChaos(w http.ResponseWriter, r *http.Request) {
	enabled, err := strconv.ParseBool(r.URL.Query().Get("enabled"))
	if err != nil {
		api.WriteJSON(w, http.StatusBadRequest, api.Fail[any](api.CodeInvalidRequest, "enabled must be true or false"))
		return
	}
	s.chaos.enabled.Store(enabled)
	if !enabled {
		s.chaos.tripCount.Store(0)
	}
	api.WriteJSON(w, http.StatusOK, api.OK(s.snapshotChaos()))
}

func (s *Server) toggleTimeout(w http.ResponseWriter, r *http.Request) {
	enabled, err := strconv.ParseBool(r.URL.Query().Get("enabled"))
	if err != nil {
		api.WriteJSON(w, http.StatusBadRequest, api.Fail[any](api.CodeInvalidRequest, "enabled must be true or false"))
		return
	}
	s.chaos.timeoutAfterDeduct.Store(enabled)
	api.WriteJSON(w, http.StatusOK, api.OK(s.snapshotChaos()))
}

func (s *Server) toggleFailLookup(w http.ResponseWriter, r *http.Request) {
	enabled, err := strconv.ParseBool(r.URL.Query().Get("enabled"))
	if err != nil {
		api.WriteJSON(w, http.StatusBadRequest, api.Fail[any](api.CodeInvalidRequest, "enabled must be true or false"))
		return
	}
	s.chaos.failLookup.Store(enabled)
	api.WriteJSON(w, http.StatusOK, api.OK(s.snapshotChaos()))
}

func (s *Server) reset(w http.ResponseWriter, _ *http.Request) {
	s.chaos.enabled.Store(false)
	s.chaos.timeoutAfterDeduct.Store(false)
	s.chaos.failLookup.Store(false)
	s.chaos.tripCount.Store(0)
	api.WriteJSON(w, http.StatusOK, api.OK(s.store.Reset()))
}

func (s *Server) diagnostics(w http.ResponseWriter, _ *http.Request) {
	s.runtime.mu.RLock()
	defer s.runtime.mu.RUnlock()
	api.WriteJSON(w, http.StatusOK, api.OK(map[string]any{
		"service":                           api.ServiceInventory,
		"lowStockThreshold":                 s.runtime.LowStockThreshold,
		"maxDeductPerRequest":               s.runtime.MaxDeductPerRequest,
		"configFingerprint":                 s.runtime.ConfigFingerprint,
		"configServerPropertySourcePresent": s.runtime.FromConfigServer,
		"configServerPropertySource":        s.runtime.ConfigSource,
	}))
}

func (s *Server) snapshotChaos() map[string]any {
	return map[string]any{
		"enabled":            s.chaos.enabled.Load(),
		"timeoutAfterDeduct": s.chaos.timeoutAfterDeduct.Load(),
		"failLookup":         s.chaos.failLookup.Load(),
		"tripCount":          s.chaos.tripCount.Load(),
	}
}

func (s *Server) Store() *Store { return s.store }
