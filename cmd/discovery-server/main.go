package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/bootstrap"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/observe"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/registry"
)

func main() {
	observe.NewLogger(api.ServiceDiscovery)
	metrics := observe.NewMetrics(api.ServiceDiscovery)
	ready := &observe.ReadyFlag{}
	srv := registry.New(metrics, ready)
	ready.Set(true)
	port := bootstrap.Port(api.PortDiscovery)
	if err := bootstrap.Serve(api.ServiceDiscovery, port, srv.Handler(), metrics, func(context.Context) {
		srv.Close()
	}); err != nil {
		slog.Error("discovery-server.exit", "err", err.Error())
		os.Exit(1)
	}
}
