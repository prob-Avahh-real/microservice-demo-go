package bootstrap

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/configclient"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/discovery"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/httpserver"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/observe"
)

type Options struct {
	Service     string
	DefaultPort int
	Register    bool
}

type LoadedConfig struct {
	Merged     map[string]any
	FromServer bool
	Source     string
}

func Port(defaultPort int) int {
	raw := httpserver.EnvOr("PORT", "")
	if raw == "" {
		return defaultPort
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return defaultPort
	}
	return n
}

func ConfigURL() string {
	return httpserver.EnvOr("CONFIG_SERVER_URL", fmt.Sprintf("http://localhost:%d", api.PortConfig))
}

func DiscoveryURL() string {
	return httpserver.EnvOr("DISCOVERY_URL", fmt.Sprintf("http://localhost:%d", api.PortDiscovery))
}

func LoadConfig(ctx context.Context, service string) LoadedConfig {
	client := configclient.New(ConfigURL())
	doc, err := client.Fetch(ctx, service, "default")
	if err != nil {
		slog.Warn("config.fallback", "service", service, "err", err.Error())
		return LoadedConfig{Merged: map[string]any{}, FromServer: false, Source: "local-fallback"}
	}
	slog.Info("config.loaded", "service", service, "source", "config-server")
	return LoadedConfig{Merged: doc.Merged, FromServer: true, Source: "config-server"}
}

func Instance(service string, port int) api.Instance {
	host := httpserver.EnvOr("SERVICE_HOST", "localhost")
	return api.Instance{
		Service:    service,
		InstanceID: fmt.Sprintf("%s-%d", service, port),
		Host:       host,
		Port:       port,
		TTLSeconds: 15,
	}
}

func StartHeartbeat(ctx context.Context, inst api.Instance) *discovery.Client {
	client := discovery.New(DiscoveryURL())
	go discovery.HeartbeatLoop(ctx, client, inst, 5*time.Second)
	return client
}

func Serve(name string, port int, handler http.Handler, metrics *observe.Metrics, onStop func(context.Context)) error {
	return httpserver.ListenAndServe(httpserver.Options{
		Name:    name,
		Addr:    fmt.Sprintf(":%d", port),
		Handler: observe.Middleware(metrics, handler),
		OnStop:  onStop,
	})
}
