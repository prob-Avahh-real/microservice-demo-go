package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/bootstrap"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/inventory"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/observe"
)

func main() {
	observe.NewLogger(api.ServiceInventory)
	metrics := observe.NewMetrics(api.ServiceInventory)
	ready := &observe.ReadyFlag{}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := bootstrap.LoadConfig(ctx, api.ServiceInventory)
	store := inventory.NewStore(metrics)
	chaos := inventory.NewChaos()
	runtime := &inventory.Runtime{LowStockThreshold: 999, MaxDeductPerRequest: 50, ConfigFingerprint: "local-fallback"}
	srv := inventory.NewServer(store, chaos, runtime, metrics, ready)
	srv.ApplyConfig(cfg.Merged, cfg.FromServer, cfg.Source)

	port := bootstrap.Port(api.PortInventory)
	inst := bootstrap.Instance(api.ServiceInventory, port)
	bootstrap.StartHeartbeat(ctx, inst)

	go pollConfig(ctx, srv)

	ready.Set(true)
	if err := bootstrap.Serve(api.ServiceInventory, port, srv.Handler(), metrics, func(context.Context) {
		cancel()
	}); err != nil {
		slog.Error("inventory-service.exit", "err", err.Error())
		os.Exit(1)
	}
}

func pollConfig(ctx context.Context, srv *inventory.Server) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cfg := bootstrap.LoadConfig(ctx, api.ServiceInventory)
			if cfg.FromServer {
				srv.ApplyConfig(cfg.Merged, true, cfg.Source)
			}
		}
	}
}
