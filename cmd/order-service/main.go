package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/bootstrap"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/breaker"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/httpserver"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/observe"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/order"
)

func main() {
	observe.NewLogger(api.ServiceOrder)
	metrics := observe.NewMetrics(api.ServiceOrder)
	ready := &observe.ReadyFlag{}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := bootstrap.LoadConfig(ctx, api.ServiceOrder)
	runtime := order.DefaultRuntime()
	brCfg := order.ApplyConfig(runtime, cfg.Merged, cfg.FromServer, cfg.Source)
	br := breaker.New(brCfg)
	br.SetOnStateChange(func(state breaker.State) {
		metrics.BreakerState.Set(float64(state))
		if state == breaker.StateOpen {
			metrics.BreakerTrips.Inc()
		}
		slog.Info("circuitbreaker.state", "state", state.String())
	})

	disc := bootstrap.StartHeartbeat(ctx, bootstrap.Instance(api.ServiceOrder, bootstrap.Port(api.PortOrder)))
	fallback := httpserver.EnvOr("INVENTORY_URL", "")
	client := order.NewHTTPInventoryClient(disc, fallback, 1500*time.Millisecond)
	svc := order.NewService(order.NewStore(), client, br, &order.Chaos{}, runtime, metrics)
	srv := order.NewServer(svc, metrics, ready)

	go recoverLoop(ctx, svc, runtime)
	go pollConfig(ctx, svc, runtime, metrics)

	ready.Set(true)
	port := bootstrap.Port(api.PortOrder)
	if err := bootstrap.Serve(api.ServiceOrder, port, srv.Handler(), metrics, func(context.Context) {
		cancel()
	}); err != nil {
		slog.Error("order-service.exit", "err", err.Error())
		os.Exit(1)
	}
}

func recoverLoop(ctx context.Context, svc *order.Service, runtime *order.Runtime) {
	for {
		rt := runtime.Snapshot()
		interval := rt.RecoveryInterval
		if interval <= 0 {
			interval = time.Second
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			minAge := rt.RecoveryMinAge
			if minAge <= 0 {
				minAge = 1500 * time.Millisecond
			}
			rctx := observe.WithTraceID(context.Background(), "recover-"+observe.NewTraceID())
			if n := svc.RecoverStuck(rctx, time.Now().Add(-minAge)); n > 0 {
				observe.Logger(rctx).Info("order.recover.batch", "size", n)
			}
		}
	}
}

func pollConfig(ctx context.Context, svc *order.Service, runtime *order.Runtime, metrics *observe.Metrics) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cfg := bootstrap.LoadConfig(ctx, api.ServiceOrder)
			if !cfg.FromServer {
				continue
			}
			prev := runtime.Snapshot()
			brCfg := order.ApplyConfig(runtime, cfg.Merged, true, cfg.Source)
			if prev.Breaker == brCfg {
				continue
			}
			br := breaker.New(brCfg)
			br.SetOnStateChange(func(state breaker.State) {
				metrics.BreakerState.Set(float64(state))
				if state == breaker.StateOpen {
					metrics.BreakerTrips.Inc()
				}
			})
			svc.SetBreaker(br)
		}
	}
}
