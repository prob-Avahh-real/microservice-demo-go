package order

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/breaker"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/configclient"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/observe"
)

type Server struct {
	svc     *Service
	metrics *observe.Metrics
	ready   *observe.ReadyFlag
}

func NewServer(svc *Service, metrics *observe.Metrics, ready *observe.ReadyFlag) *Server {
	return &Server{svc: svc, metrics: metrics, ready: ready}
}

func DefaultRuntime() *Runtime {
	return &Runtime{
		MaxQuantityPerOrder: 1,
		RecoveryInterval:    time.Second,
		RecoveryMinAge:      1500 * time.Millisecond,
		ConfigFingerprint:   "local-fallback",
		Breaker:             breaker.DefaultConfig(),
	}
}

func ApplyConfig(rt *Runtime, merged map[string]any, fromServer bool, source string) breaker.Config {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.MaxQuantityPerOrder = configclient.Int(merged, "demo.order.max-quantity-per-order", 1)
	rt.RecoveryInterval = time.Duration(configclient.Int(merged, "demo.order.recovery-interval-ms", 1000)) * time.Millisecond
	rt.RecoveryMinAge = time.Duration(configclient.Int(merged, "demo.order.recovery-min-age-ms", 1500)) * time.Millisecond
	rt.ConfigFingerprint = configclient.String(merged, "demo.info.config-fingerprint", "local-fallback")
	rt.FromConfigServer = fromServer
	rt.ConfigSource = source
	cfg := breaker.Config{
		FailureRateThreshold:             configclient.Float(merged, "demo.circuitbreaker.inventory.failure-rate-threshold", 50),
		SlidingWindowSize:                configclient.Int(merged, "demo.circuitbreaker.inventory.sliding-window-size", 100),
		MinimumNumberOfCalls:             configclient.Int(merged, "demo.circuitbreaker.inventory.minimum-number-of-calls", 100),
		WaitDurationInOpenState:          configclient.Duration(merged, "demo.circuitbreaker.inventory.wait-duration-in-open-state", 60*time.Second),
		PermittedNumberOfCallsInHalfOpen: configclient.Int(merged, "demo.circuitbreaker.inventory.permitted-number-of-calls-in-half-open-state", 2),
		Timeout:                          1500 * time.Millisecond,
	}
	rt.Breaker = cfg
	return cfg
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	observe.AttachPlatform(mux, s.metrics, s.ready)
	mux.HandleFunc("POST /orders", s.place)
	mux.HandleFunc("GET /orders", s.list)
	mux.HandleFunc("GET /orders/chaos", s.chaosState)
	mux.HandleFunc("POST /orders/chaos", s.toggleChaos)
	mux.HandleFunc("GET /orders/{orderNo}", s.find)
	mux.HandleFunc("POST /orders/_reset", s.reset)
	mux.HandleFunc("GET /diagnostics/config", s.diagnostics)
	return mux
}

func (s *Server) place(w http.ResponseWriter, r *http.Request) {
	var req api.PlaceOrderRequest
	if err := api.DecodeJSON(r, &req); err != nil {
		api.WriteJSON(w, http.StatusBadRequest, api.Fail[any](api.CodeInvalidRequest, "invalid JSON body"))
		return
	}
	if req.SKU == "" {
		api.WriteJSON(w, http.StatusBadRequest, api.Fail[any](api.CodeInvalidRequest, "sku must not be blank"))
		return
	}
	if req.Quantity <= 0 {
		api.WriteJSON(w, http.StatusBadRequest, api.Fail[any](api.CodeInvalidRequest, "quantity must be >= 1"))
		return
	}
	result, err := s.svc.PlaceOrder(r.Context(), req.SKU, req.Quantity, r.Header.Get(api.HeaderIdempotencyKey))
	if err != nil {
		if _, ok := err.(ConflictError); ok {
			api.WriteJSON(w, http.StatusConflict, api.Fail[any](api.CodeIdempotencyConflict, err.Error()))
			return
		}
		api.WriteJSON(w, http.StatusBadRequest, api.Fail[any](api.CodeInvalidRequest, err.Error()))
		return
	}
	api.WriteJSON(w, http.StatusOK, api.OK(result))
}

func (s *Server) list(w http.ResponseWriter, _ *http.Request) {
	api.WriteJSON(w, http.StatusOK, api.OK(s.svc.List()))
}

func (s *Server) find(w http.ResponseWriter, r *http.Request) {
	orderNo := r.PathValue("orderNo")
	result := s.svc.Find(orderNo)
	if result == nil {
		api.WriteJSON(w, http.StatusNotFound, api.Fail[any](api.CodeOrderNotFound, "no order with orderNo="+orderNo))
		return
	}
	api.WriteJSON(w, http.StatusOK, api.OK(result))
}

func (s *Server) chaosState(w http.ResponseWriter, _ *http.Request) {
	api.WriteJSON(w, http.StatusOK, api.OK(s.svc.Chaos().Snapshot()))
}

func (s *Server) toggleChaos(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if raw := q.Get("failAfterDeduct"); raw != "" {
		on, err := strconv.ParseBool(raw)
		if err != nil {
			api.WriteJSON(w, http.StatusBadRequest, api.Fail[any](api.CodeInvalidRequest, "failAfterDeduct must be true or false"))
			return
		}
		s.svc.Chaos().ToggleFailAfterDeduct(on)
	}
	if raw := q.Get("interruptAfterDeduct"); raw != "" {
		on, err := strconv.ParseBool(raw)
		if err != nil {
			api.WriteJSON(w, http.StatusBadRequest, api.Fail[any](api.CodeInvalidRequest, "interruptAfterDeduct must be true or false"))
			return
		}
		s.svc.Chaos().ToggleInterruptAfterDeduct(on)
	}
	api.WriteJSON(w, http.StatusOK, api.OK(s.svc.Chaos().Snapshot()))
}

func (s *Server) reset(w http.ResponseWriter, _ *http.Request) {
	s.svc.Chaos().Reset()
	api.WriteJSON(w, http.StatusOK, api.OK(s.svc.Clear()))
}

func (s *Server) diagnostics(w http.ResponseWriter, _ *http.Request) {
	rt := s.svc.Runtime().Snapshot()
	api.WriteJSON(w, http.StatusOK, api.OK(map[string]any{
		"service":                           api.ServiceOrder,
		"maxQuantityPerOrder":               rt.MaxQuantityPerOrder,
		"configFingerprint":                 rt.ConfigFingerprint,
		"configServerPropertySourcePresent": rt.FromConfigServer,
		"configServerPropertySource":        rt.ConfigSource,
		"circuitBreaker":                    s.svc.Breaker().State().String(),
		"minimumNumberOfCalls":              rt.Breaker.MinimumNumberOfCalls,
	}))
}
