package configserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/configclient"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/observe"
)

func TestServesOrderConfigFromEmbeddedFiles(t *testing.T) {
	metrics := observe.NewMetrics("config-test")
	ready := &observe.ReadyFlag{}
	ready.Set(true)
	srv, err := New("", metrics, ready)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/order-service/default", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("HTTP %d %s", rec.Code, rec.Body.String())
	}
	var doc configclient.Document
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if got := configclient.Int(doc.Merged, "demo.order.max-quantity-per-order", 0); got != 20 {
		t.Fatalf("max-quantity-per-order=%d", got)
	}
	if got := configclient.String(doc.Merged, "demo.info.config-fingerprint", ""); got != "from-config-server" {
		t.Fatalf("fingerprint=%s", got)
	}
}
