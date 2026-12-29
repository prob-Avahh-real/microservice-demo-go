package configserver

import (
	"embed"
	"encoding/json"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/configclient"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/observe"
)

//go:embed data/*.json
var embedded embed.FS

type Server struct {
	mu       sync.RWMutex
	docs     map[string]map[string]any
	overlays map[string]map[string]any
	ready    *observe.ReadyFlag
	metrics  *observe.Metrics
}

func New(configDir string, metrics *observe.Metrics, ready *observe.ReadyFlag) (*Server, error) {
	s := &Server{
		docs:     map[string]map[string]any{},
		overlays: map[string]map[string]any{},
		ready:    ready,
		metrics:  metrics,
	}
	if err := s.load(configDir); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Server) load(configDir string) error {
	loaded := false
	if configDir != "" {
		if err := s.loadDir(configDir); err == nil && len(s.docs) > 0 {
			loaded = true
		}
	}
	if !loaded {
		if err := s.loadFS(embedded, "data"); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) loadDir(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return err
		}
		if err := s.putDoc(strings.TrimSuffix(e.Name(), ".json"), raw); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) loadFS(fsys fs.FS, dir string) error {
	entries, err := fs.ReadDir(fsys, dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		raw, err := fs.ReadFile(fsys, dir+"/"+e.Name())
		if err != nil {
			return err
		}
		if err := s.putDoc(strings.TrimSuffix(e.Name(), ".json"), raw); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) putDoc(name string, raw []byte) error {
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return err
	}
	s.docs[name] = doc
	return nil
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	observe.AttachPlatform(mux, s.metrics, s.ready)
	mux.HandleFunc("GET /config", s.list)
	mux.HandleFunc("GET /config/{app}", s.getMerged)
	mux.HandleFunc("PUT /config/{app}", s.putOverlay)
	mux.HandleFunc("POST /config/{app}/reload", s.reload)
	mux.HandleFunc("GET /{app}/{profile}", s.springLike)
	return mux
}

func (s *Server) list(w http.ResponseWriter, _ *http.Request) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	names := make([]string, 0, len(s.docs))
	for name := range s.docs {
		names = append(names, name)
	}
	api.WriteJSON(w, http.StatusOK, api.OK(names))
}

func (s *Server) getMerged(w http.ResponseWriter, r *http.Request) {
	app := r.PathValue("app")
	doc, ok := s.document(app, "default")
	if !ok {
		api.WriteJSON(w, http.StatusNotFound, api.Fail[any](api.CodeInvalidRequest, "unknown application "+app))
		return
	}
	api.WriteJSON(w, http.StatusOK, api.OK(doc))
}

func (s *Server) springLike(w http.ResponseWriter, r *http.Request) {
	app := r.PathValue("app")
	profile := r.PathValue("profile")
	if app == "healthz" || app == "readyz" || app == "metrics" || app == "config" {
		http.NotFound(w, r)
		return
	}
	doc, ok := s.document(app, profile)
	if !ok {
		api.WriteJSON(w, http.StatusNotFound, api.Fail[any](api.CodeInvalidRequest, "unknown application "+app))
		return
	}
	api.WriteJSON(w, http.StatusOK, doc)
}

func (s *Server) putOverlay(w http.ResponseWriter, r *http.Request) {
	app := r.PathValue("app")
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		api.WriteJSON(w, http.StatusBadRequest, api.Fail[any](api.CodeInvalidRequest, "unable to read body"))
		return
	}
	var overlay map[string]any
	if err := json.Unmarshal(body, &overlay); err != nil {
		api.WriteJSON(w, http.StatusBadRequest, api.Fail[any](api.CodeInvalidRequest, "invalid JSON overlay"))
		return
	}
	s.mu.Lock()
	s.overlays[app] = overlay
	s.mu.Unlock()
	doc, _ := s.document(app, "default")
	api.WriteJSON(w, http.StatusOK, api.OK(doc))
}

func (s *Server) reload(w http.ResponseWriter, r *http.Request) {
	dir := os.Getenv("CONFIG_DIR")
	s.mu.Lock()
	s.docs = map[string]map[string]any{}
	err := s.load(dir)
	s.mu.Unlock()
	if err != nil {
		api.WriteJSON(w, http.StatusInternalServerError, api.Fail[any](api.CodeInternalError, err.Error()))
		return
	}
	s.getMerged(w, r)
}

func (s *Server) document(app, profile string) (*configclient.Document, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	shared, hasShared := s.docs["application"]
	specific, hasSpecific := s.docs[app]
	if !hasShared && !hasSpecific && app != "application" {
		return nil, false
	}
	sources := make([]configclient.PropertySource, 0, 3)
	if hasSpecific {
		sources = append(sources, configclient.PropertySource{Name: app + ".json", Source: cloneMap(specific)})
	}
	if overlay, ok := s.overlays[app]; ok {
		sources = append([]configclient.PropertySource{{Name: "runtime-overlay", Source: cloneMap(overlay)}}, sources...)
	}
	if hasShared && app != "application" {
		sources = append(sources, configclient.PropertySource{Name: "application.json", Source: cloneMap(shared)})
	}
	if app == "application" && hasShared {
		sources = []configclient.PropertySource{{Name: "application.json", Source: cloneMap(shared)}}
	}
	if profile == "" {
		profile = "default"
	}
	return &configclient.Document{
		Name:            app,
		Profiles:        []string{profile},
		PropertySources: sources,
		Merged:          configclient.Merge(sources),
	}, true
}

func cloneMap(in map[string]any) map[string]any {
	raw, _ := json.Marshal(in)
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	return out
}
