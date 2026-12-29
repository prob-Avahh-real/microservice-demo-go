package main

import (
	"log/slog"
	"os"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/bootstrap"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/configserver"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/httpserver"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/observe"
)

func main() {
	observe.NewLogger(api.ServiceConfig)
	metrics := observe.NewMetrics(api.ServiceConfig)
	ready := &observe.ReadyFlag{}
	dir := httpserver.EnvOr("CONFIG_DIR", "configs")
	srv, err := configserver.New(dir, metrics, ready)
	if err != nil {
		slog.Error("config-server.start.failed", "err", err.Error())
		os.Exit(1)
	}
	ready.Set(true)
	port := bootstrap.Port(api.PortConfig)
	if err := bootstrap.Serve(api.ServiceConfig, port, srv.Handler(), metrics, nil); err != nil {
		slog.Error("config-server.exit", "err", err.Error())
		os.Exit(1)
	}
}
