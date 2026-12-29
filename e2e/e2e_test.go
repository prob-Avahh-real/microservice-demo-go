//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
)

type cluster struct {
	root    string
	binDir  string
	logDir  string
	cmds    []*exec.Cmd
	logFile map[string]*os.File
}

func TestMain(m *testing.M) {
	os.Exit(m.Run())
}

func TestDeterministicE2E(t *testing.T) {
	c := startCluster(t)
	defer c.stop()

	resetState(t)
	before := inventoryAvailable(t, "MONITOR")

	t.Run("happy path deducts stock", func(t *testing.T) {
		res := postOrder(t, "MONITOR", 3, "", "")
		if res.Data.Status != api.StatusCreated {
			t.Fatalf("status=%s body=%+v", res.Data.Status, res)
		}
		if res.Data.Remaining != before-3 {
			t.Fatalf("remaining=%d want %d", res.Data.Remaining, before-3)
		}
		after := inventoryAvailable(t, "MONITOR")
		if after != before-3 {
			t.Fatalf("stock did not actually drop: %d -> %d", before, after)
		}
	})

	t.Run("business rejection stays HTTP 200", func(t *testing.T) {
		res := postOrder(t, "PEAR", 4, "", "")
		if res.Data.Status != api.StatusRejected || res.Data.Reason != api.CodeInsufficientStock {
			t.Fatalf("got %+v", res.Data)
		}
	})

	t.Run("config server raises per-order limit", func(t *testing.T) {
		ok := postOrder(t, "MONITOR", 15, "", "")
		over := postOrder(t, "MONITOR", 25, "", "")
		if ok.Data.Status != api.StatusCreated {
			t.Fatalf("15 units should pass with config-server limit 20, got %+v", ok.Data)
		}
		if over.Data.Status != api.StatusRejected {
			t.Fatalf("25 units should be rejected, got %+v", over.Data)
		}
		inv := getJSON(t, "http://127.0.0.1:8082/diagnostics/config")
		ord := getJSON(t, "http://127.0.0.1:8081/diagnostics/config")
		if inv["data"].(map[string]any)["configServerPropertySourcePresent"] != true {
			t.Fatalf("inventory did not load config-server: %v", inv)
		}
		if ord["data"].(map[string]any)["maxQuantityPerOrder"] != float64(20) {
			t.Fatalf("order maxQuantityPerOrder=%v", ord["data"])
		}
		pear := getJSON(t, gateway()+"/api/inventory/PEAR")
		if pear["data"].(map[string]any)["lowStock"] != true {
			t.Fatalf("PEAR should be lowStock when threshold=5: %v", pear)
		}
	})

	t.Run("idempotency replay and 409 mismatch", func(t *testing.T) {
		stockBefore := inventoryAvailable(t, "MONITOR")
		first := postOrder(t, "MONITOR", 2, "e2e-idem-01", "")
		second := postOrder(t, "MONITOR", 2, "e2e-idem-01", "")
		if first.Data.OrderNo == "" || first.Data.OrderNo != second.Data.OrderNo {
			t.Fatalf("replay orderNo %s vs %s", first.Data.OrderNo, second.Data.OrderNo)
		}
		if inventoryAvailable(t, "MONITOR") != stockBefore-2 {
			t.Fatal("idempotent retry deducted stock twice")
		}
		code, body := postOrderRaw(t, "MONITOR", 3, "e2e-idem-01", "")
		if code != http.StatusConflict {
			t.Fatalf("expected 409, got %d %s", code, body)
		}
		var envelope map[string]any
		_ = json.Unmarshal(body, &envelope)
		if envelope["code"] != api.CodeIdempotencyConflict {
			t.Fatalf("expected IDEMPOTENCY_CONFLICT, got %v", envelope)
		}
	})

	t.Run("concurrent oversell protection", func(t *testing.T) {
		resetState(t)
		const workers = 24
		var created atomic.Int64
		var rejected atomic.Int64
		var failed atomic.Int64
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				res, err := postOrderQuiet("PEAR", 1, "", "")
				if err != nil {
					failed.Add(1)
					return
				}
				switch res.Data.Status {
				case api.StatusCreated:
					created.Add(1)
				case api.StatusRejected:
					rejected.Add(1)
				default:
					failed.Add(1)
				}
			}()
		}
		wg.Wait()
		if failed.Load() != 0 {
			t.Fatalf("concurrent orders failed: %d", failed.Load())
		}
		if created.Load() != 3 {
			t.Fatalf("PEAR stock is 3; created=%d rejected=%d", created.Load(), rejected.Load())
		}
		if inventoryAvailable(t, "PEAR") != 0 {
			t.Fatalf("PEAR remaining=%d", inventoryAvailable(t, "PEAR"))
		}
	})

	t.Run("saga compensation restores stock", func(t *testing.T) {
		resetState(t)
		before := inventoryAvailable(t, "MONITOR")
		mustPOST(t, gateway()+"/api/orders/chaos?failAfterDeduct=true")
		res := postOrder(t, "MONITOR", 2, "", "")
		mustPOST(t, gateway()+"/api/orders/chaos?failAfterDeduct=false")
		if res.Data.Status != api.StatusCompensated || res.Data.Reason != api.CodeSagaCompensated {
			t.Fatalf("got %+v", res.Data)
		}
		if inventoryAvailable(t, "MONITOR") != before {
			t.Fatalf("compensation did not restore stock")
		}
	})

	t.Run("interrupted saga is recovered in process", func(t *testing.T) {
		resetState(t)
		before := inventoryAvailable(t, "MONITOR")
		mustPOST(t, "http://127.0.0.1:8081/orders/chaos?interruptAfterDeduct=true")
		res := postOrder(t, "MONITOR", 1, "e2e-recover-01", "")
		mustPOST(t, "http://127.0.0.1:8081/orders/chaos?interruptAfterDeduct=false")
		if res.Data.Status != api.StatusPending {
			t.Fatalf("expected PENDING after interrupt, got %+v", res.Data)
		}
		deadline := time.Now().Add(8 * time.Second)
		var recovered api.OrderResult
		for time.Now().Before(deadline) {
			got := getJSON(t, "http://127.0.0.1:8081/orders/"+res.Data.OrderNo)
			raw, _ := json.Marshal(got["data"])
			_ = json.Unmarshal(raw, &recovered)
			if recovered.Status == api.StatusCreated {
				break
			}
			time.Sleep(300 * time.Millisecond)
		}
		if recovered.Status != api.StatusCreated {
			t.Fatalf("recovery did not complete order: %+v", recovered)
		}
		if inventoryAvailable(t, "MONITOR") != before-1 {
			t.Fatalf("recovered order should keep the deduction")
		}
	})

	t.Run("timeout after deduct forward-recovers", func(t *testing.T) {
		resetState(t)
		before := inventoryAvailable(t, "MONITOR")
		mustPOST(t, gateway()+"/api/inventory/chaos/timeout-after-deduct?enabled=true")
		res := postOrder(t, "MONITOR", 1, "e2e-unknown-01", "")
		mustPOST(t, gateway()+"/api/inventory/chaos/timeout-after-deduct?enabled=false")
		if res.Data.Status != api.StatusCreated {
			t.Fatalf("expected CREATED after ledger lookup, got %+v", res.Data)
		}
		if inventoryAvailable(t, "MONITOR") != before-1 {
			t.Fatal("forward recovery deducted the wrong amount")
		}
		retry := postOrder(t, "MONITOR", 1, "e2e-unknown-01", "")
		if retry.Data.OrderNo != res.Data.OrderNo {
			t.Fatal("retry created a second order")
		}
		if inventoryAvailable(t, "MONITOR") != before-1 {
			t.Fatal("retry deducted again")
		}
	})

	t.Run("chaos opens the circuit breaker", func(t *testing.T) {
		resetState(t)
		mustPOST(t, gateway()+"/api/inventory/chaos?enabled=true")
		var sawOpen bool
		degraded := 0
		for i := 0; i < 5; i++ {
			res := postOrder(t, "MONITOR", 1, "", "")
			if res.Data.Status == api.StatusDegraded && res.Data.Reason == api.CodeUpstreamUnavailable {
				degraded++
			}
			if strings.Contains(res.Data.ErrorType, "CallNotPermitted") {
				sawOpen = true
			}
		}
		mustPOST(t, gateway()+"/api/inventory/chaos?enabled=false")
		if degraded != 5 {
			t.Fatalf("expected 5 DEGRADED results, got %d", degraded)
		}
		if !sawOpen {
			t.Fatal("circuit breaker never reported CallNotPermitted")
		}
		time.Sleep(11 * time.Second)
	})

	t.Run("trace id propagates across hops", func(t *testing.T) {
		req, _ := http.NewRequest(http.MethodGet, gateway()+"/api/inventory/MONITOR", nil)
		req.Header.Set(api.HeaderTraceID, "e2e-trace-001")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if got := resp.Header.Values(api.HeaderTraceID); len(got) != 1 || got[0] != "e2e-trace-001" {
			t.Fatalf("gateway trace headers=%v", got)
		}

		code, _ := postOrderRaw(t, "MONITOR", 1, "e2e-feign-trace-01", "e2e-feign-trace")
		if code != 200 {
			t.Fatalf("order HTTP %d", code)
		}
		orderLog := readFile(t, filepath.Join(c.logDir, "order-service.log"))
		invLog := readFile(t, filepath.Join(c.logDir, "inventory-service.log"))
		if !strings.Contains(orderLog, "e2e-feign-trace") || !strings.Contains(invLog, "e2e-feign-trace") {
			t.Fatal("trace id missing from order or inventory logs")
		}
	})

	t.Run("prometheus metrics and discovery registry", func(t *testing.T) {
		for _, url := range []string{
			"http://127.0.0.1:8888/metrics",
			"http://127.0.0.1:8761/metrics",
			"http://127.0.0.1:8080/metrics",
			"http://127.0.0.1:8081/metrics",
			"http://127.0.0.1:8082/metrics",
		} {
			body := getRaw(t, url)
			if !strings.Contains(body, "http_requests_total") && !strings.Contains(body, "go_goroutines") {
				t.Fatalf("%s did not expose Prometheus metrics", url)
			}
		}
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			body := getJSON(t, "http://127.0.0.1:8761/v1/services")
			data, _ := body["data"].(map[string]any)
			if _, ok1 := data[api.ServiceOrder]; ok1 {
				if _, ok2 := data[api.ServiceInventory]; ok2 {
					if _, ok3 := data[api.ServiceGateway]; ok3 {
						return
					}
				}
			}
			time.Sleep(300 * time.Millisecond)
		}
		t.Fatal("discovery registry missing order, inventory, or gateway")
	})
}

func startCluster(t *testing.T) *cluster {
	t.Helper()
	root := repoRoot(t)
	binDir := t.TempDir()
	logDir := t.TempDir()
	c := &cluster{root: root, binDir: binDir, logDir: logDir, logFile: map[string]*os.File{}}

	services := []string{"config-server", "discovery-server", "inventory-service", "order-service", "api-gateway"}
	for _, name := range services {
		out := filepath.Join(binDir, binaryName(name))
		cmd := exec.Command("go", "build", "-o", out, "./cmd/"+name)
		cmd.Dir = root
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v\n%s", name, err, output)
		}
	}

	ports := map[string]string{
		"config-server":     "8888",
		"discovery-server":  "8761",
		"inventory-service": "8082",
		"order-service":     "8081",
		"api-gateway":       "8080",
	}
	for _, name := range services {
		logPath := filepath.Join(logDir, name+".log")
		f, err := os.Create(logPath)
		if err != nil {
			t.Fatal(err)
		}
		c.logFile[name] = f
		cmd := exec.Command(filepath.Join(binDir, binaryName(name)))
		cmd.Dir = root
		cmd.Stdout = f
		cmd.Stderr = f
		cmd.Env = append(os.Environ(),
			"CONFIG_DIR="+filepath.Join(root, "configs"),
			"CONFIG_SERVER_URL=http://127.0.0.1:8888",
			"DISCOVERY_URL=http://127.0.0.1:8761",
			"SERVICE_HOST=127.0.0.1",
		)
		if err := cmd.Start(); err != nil {
			t.Fatalf("start %s: %v", name, err)
		}
		c.cmds = append(c.cmds, cmd)
		waitHealthy(t, "http://127.0.0.1:"+ports[name]+"/healthz", 20*time.Second)
	}
	waitHealthy(t, gateway()+"/api/inventory/APPLE", 20*time.Second)
	return c
}

func (c *cluster) stop() {
	for _, cmd := range c.cmds {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
	}
	for _, f := range c.logFile {
		_ = f.Close()
	}
}

func waitHealthy(t *testing.T, url string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode < 500 {
				return
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", url)
}

func resetState(t *testing.T) {
	t.Helper()
	mustPOST(t, "http://127.0.0.1:8081/orders/_reset")
	mustPOST(t, "http://127.0.0.1:8082/inventory/_reset")
	mustPOST(t, gateway()+"/api/inventory/chaos?enabled=false")
	mustPOST(t, gateway()+"/api/inventory/chaos/timeout-after-deduct?enabled=false")
	mustPOST(t, gateway()+"/api/orders/chaos?failAfterDeduct=false")
}

type orderEnvelope struct {
	OK   bool            `json:"ok"`
	Code string          `json:"code"`
	Data api.OrderResult `json:"data"`
}

func postOrder(t *testing.T, sku string, qty int, key, trace string) orderEnvelope {
	t.Helper()
	code, body := postOrderRaw(t, sku, qty, key, trace)
	if code != 200 {
		t.Fatalf("POST /api/orders HTTP %d %s", code, body)
	}
	var env orderEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatal(err)
	}
	return env
}

func postOrderQuiet(sku string, qty int, key, trace string) (orderEnvelope, error) {
	payload, _ := json.Marshal(map[string]any{"sku": sku, "quantity": qty})
	req, _ := http.NewRequest(http.MethodPost, gateway()+"/api/orders", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set(api.HeaderIdempotencyKey, key)
	}
	if trace != "" {
		req.Header.Set(api.HeaderTraceID, trace)
	}
	client := &http.Client{Timeout: 20 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return orderEnvelope{}, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return orderEnvelope{}, fmt.Errorf("HTTP %d %s", resp.StatusCode, body)
	}
	var env orderEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		return orderEnvelope{}, err
	}
	return env, nil
}

func postOrderRaw(t *testing.T, sku string, qty int, key, trace string) (int, []byte) {
	t.Helper()
	payload, _ := json.Marshal(map[string]any{"sku": sku, "quantity": qty})
	req, _ := http.NewRequest(http.MethodPost, gateway()+"/api/orders", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set(api.HeaderIdempotencyKey, key)
	}
	if trace != "" {
		req.Header.Set(api.HeaderTraceID, trace)
	}
	client := &http.Client{Timeout: 20 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, body
}

func inventoryAvailable(t *testing.T, sku string) int {
	t.Helper()
	body := getJSON(t, gateway()+"/api/inventory/"+sku)
	data := body["data"].(map[string]any)
	return int(data["available"].(float64))
}

func getJSON(t *testing.T, url string) map[string]any {
	t.Helper()
	raw := getRaw(t, url)
	var out map[string]any
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		t.Fatalf("decode %s: %v body=%s", url, err, raw)
	}
	return out
}

func getRaw(t *testing.T, url string) string {
	t.Helper()
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 400 {
		t.Fatalf("GET %s HTTP %d %s", url, resp.StatusCode, body)
	}
	return string(body)
}

func mustPOST(t *testing.T, url string) {
	t.Helper()
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Post(url, "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("POST %s HTTP %d %s", url, resp.StatusCode, body)
	}
}

func gateway() string { return "http://127.0.0.1:8080" }

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Base(wd) == "e2e" {
		return filepath.Dir(wd)
	}
	return wd
}

func binaryName(name string) string {
	if runtime.GOOS == "windows" {
		return name + ".exe"
	}
	return name
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
