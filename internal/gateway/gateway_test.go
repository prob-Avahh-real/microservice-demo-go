package gateway

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/discovery"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/observe"
)

func TestCORSAllowsLocalhostAndRejectsUnknownOrigin(t *testing.T) {
	metrics := observe.NewMetrics("gw-test")
	ready := &observe.ReadyFlag{}
	ready.Set(true)
	gw := New(discovery.New("http://127.0.0.1:1"), DefaultRoutes(), metrics, ready)
	h := gw.Handler()

	req := httptest.NewRequest(http.MethodOptions, "/api/orders", nil)
	req.Header.Set("Origin", "http://localhost:3000")
	req.Header.Set("Access-Control-Request-Method", "POST")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Header().Get("Access-Control-Allow-Origin") != "http://localhost:3000" {
		t.Fatalf("expected localhost origin to be allowed, got %q", rec.Header().Get("Access-Control-Allow-Origin"))
	}

	req = httptest.NewRequest(http.MethodOptions, "/api/orders", nil)
	req.Header.Set("Origin", "https://evil.example")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("evil origin should not be allowed")
	}
}

func TestGatewayPropagatesTraceIDOnLocalEndpoints(t *testing.T) {
	metrics := observe.NewMetrics("gw-test")
	ready := &observe.ReadyFlag{}
	ready.Set(true)
	gw := New(discovery.New("http://127.0.0.1:1"), DefaultRoutes(), metrics, ready)
	h := observe.Middleware(metrics, gw.Handler())

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	req.Header.Set("X-Trace-Id", "gw-trace-001")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Header().Get("X-Trace-Id") != "gw-trace-001" {
		t.Fatalf("trace header=%q", rec.Header().Get("X-Trace-Id"))
	}
}
