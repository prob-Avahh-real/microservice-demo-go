package order

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/discovery"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/observe"
)

type InventoryClient interface {
	Deduct(ctx context.Context, cmd api.DeductCommand) (api.DeductResult, error)
	Deduction(ctx context.Context, deductionID string) (api.DeductionView, error)
	Restore(ctx context.Context, deductionID string) (api.RestoreResult, error)
}

type HTTPInventoryClient struct {
	Discovery   *discovery.Client
	FallbackURL string
	HTTP        *http.Client
}

func NewHTTPInventoryClient(disc *discovery.Client, fallback string, timeout time.Duration) *HTTPInventoryClient {
	if timeout <= 0 {
		timeout = 1500 * time.Millisecond
	}
	return &HTTPInventoryClient{
		Discovery:   disc,
		FallbackURL: fallback,
		HTTP: &http.Client{
			Timeout: timeout,
			Transport: &http.Transport{
				DialContext:           (&net.Dialer{Timeout: 800 * time.Millisecond}).DialContext,
				ResponseHeaderTimeout: timeout,
				IdleConnTimeout:       30 * time.Second,
			},
		},
	}
}

func (c *HTTPInventoryClient) baseURL(ctx context.Context) (string, error) {
	if c.Discovery != nil {
		inst, err := c.Discovery.Pick(ctx, api.ServiceInventory)
		if err == nil {
			return inst.BaseURL(), nil
		}
		if c.FallbackURL == "" {
			return "", err
		}
	}
	if c.FallbackURL == "" {
		return "", fmt.Errorf("inventory-service is unavailable")
	}
	return c.FallbackURL, nil
}

func (c *HTTPInventoryClient) Deduct(ctx context.Context, cmd api.DeductCommand) (api.DeductResult, error) {
	var envelope api.Response[api.DeductResult]
	if err := c.do(ctx, http.MethodPost, "/inventory/deduct", cmd, &envelope); err != nil {
		return api.DeductResult{}, err
	}
	if !envelope.OK {
		return api.DeductResult{}, fmt.Errorf("inventory deduct failed: %s", envelope.Code)
	}
	return envelope.Data, nil
}

func (c *HTTPInventoryClient) Deduction(ctx context.Context, deductionID string) (api.DeductionView, error) {
	var envelope api.Response[api.DeductionView]
	if err := c.do(ctx, http.MethodGet, "/inventory/deductions/"+deductionID, nil, &envelope); err != nil {
		return api.DeductionView{}, err
	}
	return envelope.Data, nil
}

func (c *HTTPInventoryClient) Restore(ctx context.Context, deductionID string) (api.RestoreResult, error) {
	var envelope api.Response[api.RestoreResult]
	if err := c.do(ctx, http.MethodPost, "/inventory/restore", api.RestoreCommand{DeductionID: deductionID}, &envelope); err != nil {
		return api.RestoreResult{}, err
	}
	return envelope.Data, nil
}

func (c *HTTPInventoryClient) do(ctx context.Context, method, path string, payload any, dest any) error {
	base, err := c.baseURL(ctx)
	if err != nil {
		return err
	}
	var body io.Reader
	if payload != nil {
		buf, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		body = bytes.NewReader(buf)
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, body)
	if err != nil {
		return err
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if tid := observe.TraceID(ctx); tid != "" {
		req.Header.Set(api.HeaderTraceID, tid)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode >= 500 {
		return fmt.Errorf("inventory HTTP %d: %s", resp.StatusCode, string(raw))
	}
	if resp.StatusCode >= 400 {
		return fmt.Errorf("inventory HTTP %d: %s", resp.StatusCode, string(raw))
	}
	if len(raw) == 0 {
		return fmt.Errorf("inventory-service returned an empty body")
	}
	return json.Unmarshal(raw, dest)
}
