package observe

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
)

type ctxKey int

const traceKey ctxKey = 1

func NewLogger(service string) *slog.Logger {
	handler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})
	logger := slog.New(handler).With("service", service)
	slog.SetDefault(logger)
	return logger
}

func NewTraceID() string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	return hex.EncodeToString(b[:])
}

func WithTraceID(ctx context.Context, traceID string) context.Context {
	if traceID == "" {
		traceID = NewTraceID()
	}
	return context.WithValue(ctx, traceKey, traceID)
}

func TraceID(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if v, ok := ctx.Value(traceKey).(string); ok {
		return v
	}
	return ""
}

func Logger(ctx context.Context) *slog.Logger {
	logger := slog.Default()
	if tid := TraceID(ctx); tid != "" {
		return logger.With("trace_id", tid)
	}
	return logger
}

func TraceFromRequest(r *http.Request) string {
	if tid := TraceID(r.Context()); tid != "" {
		return tid
	}
	return r.Header.Get(api.HeaderTraceID)
}

// Metrics holds per-process Prometheus instruments.
type Metrics struct {
	Registry *prometheus.Registry
	Requests *prometheus.CounterVec
	Latency  *prometheus.HistogramVec
	InFlight prometheus.Gauge

	OrdersPlaced     *prometheus.CounterVec
	IdempotentReplay prometheus.Counter
	SagaCompensation *prometheus.CounterVec
	InventoryDeduct  *prometheus.CounterVec
	InventoryReplay  prometheus.Counter
	InventoryRestore *prometheus.CounterVec
	BreakerState     prometheus.Gauge
	BreakerTrips     prometheus.Counter
}

func NewMetrics(service string) *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector())
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	m := &Metrics{Registry: reg}
	m.Requests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name:        "http_requests_total",
		Help:        "HTTP requests processed.",
		ConstLabels: prometheus.Labels{"service": service},
	}, []string{"method", "path", "code"})
	m.Latency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:        "http_request_duration_seconds",
		Help:        "HTTP request latency.",
		ConstLabels: prometheus.Labels{"service": service},
		Buckets:     prometheus.DefBuckets,
	}, []string{"method", "path"})
	m.InFlight = prometheus.NewGauge(prometheus.GaugeOpts{
		Name:        "http_in_flight_requests",
		Help:        "In-flight HTTP requests.",
		ConstLabels: prometheus.Labels{"service": service},
	})
	m.OrdersPlaced = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "orders_placed_total",
		Help: "Orders persisted by terminal or intermediate status.",
	}, []string{"status"})
	m.IdempotentReplay = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "orders_idempotent_replay_total",
		Help: "Idempotency-Key replays that returned an existing order.",
	})
	m.SagaCompensation = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "saga_compensations_total",
		Help: "Saga compensation attempts.",
	}, []string{"result"})
	m.InventoryDeduct = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "inventory_deduct_total",
		Help: "Inventory deduction attempts.",
	}, []string{"result"})
	m.InventoryReplay = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "inventory_deduct_replay_total",
		Help: "Idempotent deductionId replays.",
	})
	m.InventoryRestore = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "inventory_restore_total",
		Help: "Inventory compensation attempts.",
	}, []string{"result"})
	m.BreakerState = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "circuit_breaker_state",
		Help: "Circuit breaker state: 0 closed, 1 half-open, 2 open.",
	})
	m.BreakerTrips = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "circuit_breaker_trips_total",
		Help: "Times the circuit breaker opened.",
	})

	reg.MustRegister(
		m.Requests, m.Latency, m.InFlight,
		m.OrdersPlaced, m.IdempotentReplay, m.SagaCompensation,
		m.InventoryDeduct, m.InventoryReplay, m.InventoryRestore,
		m.BreakerState, m.BreakerTrips,
	)
	return m
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.code = code
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if s.code == 0 {
		s.code = http.StatusOK
	}
	return s.ResponseWriter.Write(b)
}

// Middleware injects/propagates X-Trace-Id, records metrics, and emits access logs.
func Middleware(metrics *Metrics, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		traceID := r.Header.Get(api.HeaderTraceID)
		if traceID == "" {
			traceID = NewTraceID()
		}
		ctx := WithTraceID(r.Context(), traceID)
		r = r.WithContext(ctx)
		r.Header.Set(api.HeaderTraceID, traceID)
		w.Header().Set(api.HeaderTraceID, traceID)

		rec := &statusRecorder{ResponseWriter: w, code: 0}
		if metrics != nil {
			metrics.InFlight.Inc()
			defer metrics.InFlight.Dec()
		}
		next.ServeHTTP(rec, r)
		if rec.code == 0 {
			rec.code = http.StatusOK
		}
		path := r.URL.Path
		if metrics != nil {
			metrics.Requests.WithLabelValues(r.Method, path, strconv.Itoa(rec.code)).Inc()
			metrics.Latency.WithLabelValues(r.Method, path).Observe(time.Since(start).Seconds())
		}
		Logger(ctx).Info("http.request",
			"method", r.Method,
			"path", path,
			"status", rec.code,
			"cost_ms", time.Since(start).Milliseconds(),
		)
	})
}

// ReadyFlag is a concurrent readiness bit used by /readyz.
type ReadyFlag struct {
	ready atomic.Bool
}

func (f *ReadyFlag) Set(v bool) { f.ready.Store(v) }
func (f *ReadyFlag) Get() bool  { return f.ready.Load() }

func Healthz(w http.ResponseWriter, _ *http.Request) {
	api.WriteJSON(w, http.StatusOK, api.OK(map[string]string{"status": "UP"}))
}

func Readyz(flag *ReadyFlag) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if flag != nil && !flag.Get() {
			api.WriteJSON(w, http.StatusServiceUnavailable, api.Fail[map[string]string](api.CodeNotReady, "service is not ready"))
			return
		}
		api.WriteJSON(w, http.StatusOK, api.OK(map[string]string{"status": "READY"}))
	}
}

func AttachPlatform(mux *http.ServeMux, metrics *Metrics, ready *ReadyFlag) {
	mux.HandleFunc("GET /healthz", Healthz)
	mux.HandleFunc("GET /readyz", Readyz(ready))
	mux.Handle("GET /metrics", metrics.Handler())
}
