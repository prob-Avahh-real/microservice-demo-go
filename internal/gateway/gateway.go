package gateway

import (
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/discovery"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/observe"
)

type Route struct {
	Prefix  string
	Service string
	Strip   string
}

func DefaultRoutes() []Route {
	return []Route{
		{Prefix: "/api/orders", Service: api.ServiceOrder, Strip: "/api"},
		{Prefix: "/api/inventory", Service: api.ServiceInventory, Strip: "/api"},
	}
}

type Gateway struct {
	discovery *discovery.Client
	routes    []Route
	metrics   *observe.Metrics
	ready     *observe.ReadyFlag
	proxy     *httputil.ReverseProxy
}

func New(disc *discovery.Client, routes []Route, metrics *observe.Metrics, ready *observe.ReadyFlag) *Gateway {
	if len(routes) == 0 {
		routes = DefaultRoutes()
	}
	g := &Gateway{discovery: disc, routes: routes, metrics: metrics, ready: ready}
	g.proxy = &httputil.ReverseProxy{
		Director:       func(*http.Request) {},
		ModifyResponse: g.modifyResponse,
		ErrorHandler:   g.errorHandler,
		Transport: &http.Transport{
			ResponseHeaderTimeout: 10 * time.Second,
			IdleConnTimeout:       30 * time.Second,
		},
	}
	return g
}

func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	observe.AttachPlatform(mux, g.metrics, g.ready)
	mux.HandleFunc("GET /diagnostics/routes", g.routeInfo)
	mux.HandleFunc("/", g.route)
	return CORS(mux)
}

func (g *Gateway) routeInfo(w http.ResponseWriter, _ *http.Request) {
	api.WriteJSON(w, http.StatusOK, api.OK(g.routes))
}

func (g *Gateway) route(w http.ResponseWriter, r *http.Request) {
	route, ok := g.match(r.URL.Path)
	if !ok {
		api.WriteJSON(w, http.StatusNotFound, api.Fail[any](api.CodeInvalidRequest, "no route for "+r.URL.Path))
		return
	}
	inst, err := g.discovery.Pick(r.Context(), route.Service)
	if err != nil {
		api.WriteJSON(w, http.StatusServiceUnavailable, api.Fail[any](api.CodeUpstreamUnavailable, err.Error()))
		return
	}
	target, err := url.Parse(inst.BaseURL())
	if err != nil {
		api.WriteJSON(w, http.StatusBadGateway, api.Fail[any](api.CodeUpstreamUnavailable, err.Error()))
		return
	}

	out := r.Clone(r.Context())
	out.URL.Scheme = target.Scheme
	out.URL.Host = target.Host
	out.Host = target.Host
	if route.Strip != "" && strings.HasPrefix(out.URL.Path, route.Strip) {
		out.URL.Path = strings.TrimPrefix(out.URL.Path, route.Strip)
		if out.URL.Path == "" {
			out.URL.Path = "/"
		}
	}
	if tid := observe.TraceID(r.Context()); tid != "" {
		out.Header.Set(api.HeaderTraceID, tid)
	}
	out.RequestURI = ""
	g.proxy.ServeHTTP(w, out)
}

func (g *Gateway) match(path string) (Route, bool) {
	for _, route := range g.routes {
		if path == route.Prefix || strings.HasPrefix(path, route.Prefix+"/") {
			return route, true
		}
	}
	return Route{}, false
}

func (g *Gateway) modifyResponse(resp *http.Response) error {
	// The gateway middleware already writes a single X-Trace-Id on the client
	// response. Drop the backend copy so ReverseProxy does not append a duplicate.
	resp.Header.Del(api.HeaderTraceID)
	return nil
}

func (g *Gateway) errorHandler(w http.ResponseWriter, r *http.Request, err error) {
	observe.Logger(r.Context()).Warn("gateway.proxy.error", "path", r.URL.Path, "err", err.Error())
	api.WriteJSON(w, http.StatusBadGateway, api.Fail[any](api.CodeUpstreamUnavailable, err.Error()))
}

func CORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if originAllowed(origin) {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Access-Control-Allow-Credentials", "true")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Accept, Idempotency-Key, X-Trace-Id")
			w.Header().Set("Access-Control-Expose-Headers", "X-Trace-Id, Idempotency-Key")
			w.Header().Set("Access-Control-Max-Age", "3600")
			w.Header().Add("Vary", "Origin")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func originAllowed(origin string) bool {
	if origin == "" {
		return false
	}
	switch origin {
	case "https://localhost", "capacitor://localhost", "ionic://localhost", "http://localhost":
		return true
	}
	prefixes := []string{
		"http://localhost:",
		"http://127.0.0.1:",
		"http://10.0.2.2:",
		"https://localhost:",
	}
	for _, p := range prefixes {
		if strings.HasPrefix(origin, p) {
			return true
		}
	}
	return false
}
