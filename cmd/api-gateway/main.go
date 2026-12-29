package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/bootstrap"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/gateway"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/observe"
)

func main() {
	observe.NewLogger(api.ServiceGateway)
	metrics := observe.NewMetrics(api.ServiceGateway)
	ready := &observe.ReadyFlag{}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_ = bootstrap.LoadConfig(ctx, api.ServiceGateway)
	port := bootstrap.Port(api.PortGateway)
	disc := bootstrap.StartHeartbeat(ctx, bootstrap.Instance(api.ServiceGateway, port))
	gw := gateway.New(disc, gateway.DefaultRoutes(), metrics, ready)
	ready.Set(true)

	if err := bootstrap.Serve(api.ServiceGateway, port, gw.Handler(), metrics, func(context.Context) {
		cancel()
	}); err != nil {
		slog.Error("api-gateway.exit", "err", err.Error())
		os.Exit(1)
	}
}
