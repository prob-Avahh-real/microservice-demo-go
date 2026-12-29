package registry

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/observe"
)

func TestRegisterLookupAndEvict(t *testing.T) {
	metrics := observe.NewMetrics("discovery-test")
	ready := &observe.ReadyFlag{}
	ready.Set(true)
	srv := New(metrics, ready)
	defer srv.Close()
	h := srv.Handler()

	body, _ := json.Marshal(api.Instance{Service: "order-service", InstanceID: "order-1", Host: "localhost", Port: 8081, TTLSeconds: 1})
	req := httptest.NewRequest(http.MethodPost, "/v1/register", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("register HTTP %d %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/v1/services/order-service", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var envelope api.Response[[]api.Instance]
	if err := json.Unmarshal(rec.Body.Bytes(), &envelope); err != nil {
		t.Fatal(err)
	}
	if len(envelope.Data) != 1 {
		t.Fatalf("expected 1 instance, got %+v", envelope.Data)
	}

	time.Sleep(1200 * time.Millisecond)
	req = httptest.NewRequest(http.MethodGet, "/v1/services/order-service", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if err := json.Unmarshal(rec.Body.Bytes(), &envelope); err != nil {
		t.Fatal(err)
	}
	if len(envelope.Data) != 0 {
		t.Fatalf("expected eviction, got %+v", envelope.Data)
	}
}
