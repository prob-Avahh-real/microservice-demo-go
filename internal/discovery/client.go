package discovery

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
)

type Client struct {
	BaseURL string
	HTTP    *http.Client

	mu       sync.Mutex
	cache    map[string]cached
	counters sync.Map
}

type cached struct {
	instances []api.Instance
	expires   time.Time
}

func New(baseURL string) *Client {
	return &Client{
		BaseURL: strings.TrimRight(baseURL, "/"),
		HTTP:    &http.Client{Timeout: 2 * time.Second},
		cache:   map[string]cached{},
	}
}

func (c *Client) Register(ctx context.Context, inst api.Instance) error {
	return c.post(ctx, "/v1/register", inst)
}

func (c *Client) Heartbeat(ctx context.Context, inst api.Instance) error {
	return c.post(ctx, "/v1/heartbeat", inst)
}

func (c *Client) Deregister(ctx context.Context, service, instanceID string) error {
	url := fmt.Sprintf("%s/v1/instances/%s/%s", c.BaseURL, service, instanceID)
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, url, nil)
	if err != nil {
		return err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("deregister: HTTP %d", resp.StatusCode)
	}
	return nil
}

func (c *Client) Instances(ctx context.Context, service string) ([]api.Instance, error) {
	c.mu.Lock()
	if hit, ok := c.cache[service]; ok && time.Now().Before(hit.expires) {
		out := append([]api.Instance(nil), hit.instances...)
		c.mu.Unlock()
		return out, nil
	}
	c.mu.Unlock()

	url := fmt.Sprintf("%s/v1/services/%s", c.BaseURL, service)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("lookup %s: HTTP %d", service, resp.StatusCode)
	}
	var envelope api.Response[[]api.Instance]
	if err := json.Unmarshal(body, &envelope); err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.cache[service] = cached{instances: envelope.Data, expires: time.Now().Add(500 * time.Millisecond)}
	c.mu.Unlock()
	return envelope.Data, nil
}

func (c *Client) Pick(ctx context.Context, service string) (api.Instance, error) {
	instances, err := c.Instances(ctx, service)
	if err != nil {
		return api.Instance{}, err
	}
	if len(instances) == 0 {
		return api.Instance{}, fmt.Errorf("no instances for %s", service)
	}
	val, _ := c.counters.LoadOrStore(service, &atomic.Uint64{})
	n := val.(*atomic.Uint64).Add(1)
	return instances[int(n-1)%len(instances)], nil
}

func (c *Client) post(ctx context.Context, path string, payload any) error {
	buf, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+path, bytes.NewReader(buf))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s: HTTP %d", path, resp.StatusCode)
	}
	return nil
}

// HeartbeatLoop registers once, then heartbeats until ctx is cancelled.
func HeartbeatLoop(ctx context.Context, client *Client, inst api.Instance, interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	_ = client.Register(ctx, inst)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			dctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = client.Deregister(dctx, inst.Service, inst.InstanceID)
			cancel()
			return
		case <-ticker.C:
			if err := client.Heartbeat(ctx, inst); err != nil {
				_ = client.Register(ctx, inst)
			}
		}
	}
}
