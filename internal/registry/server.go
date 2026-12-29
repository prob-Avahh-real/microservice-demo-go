package registry

import (
	"net/http"
	"sync"
	"time"

	"github.com/prob-Avahh-real/microservice-demo-go/internal/api"
	"github.com/prob-Avahh-real/microservice-demo-go/internal/observe"
)

type Server struct {
	mu        sync.RWMutex
	instances map[string]map[string]api.Instance
	ready     *observe.ReadyFlag
	metrics   *observe.Metrics
	stop      chan struct{}
}

func New(metrics *observe.Metrics, ready *observe.ReadyFlag) *Server {
	s := &Server{
		instances: map[string]map[string]api.Instance{},
		ready:     ready,
		metrics:   metrics,
		stop:      make(chan struct{}),
	}
	go s.evictLoop()
	return s
}

func (s *Server) Close() {
	select {
	case <-s.stop:
	default:
		close(s.stop)
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	observe.AttachPlatform(mux, s.metrics, s.ready)
	mux.HandleFunc("POST /v1/register", s.register)
	mux.HandleFunc("POST /v1/heartbeat", s.heartbeat)
	mux.HandleFunc("GET /v1/services", s.listServices)
	mux.HandleFunc("GET /v1/services/{service}", s.listInstances)
	mux.HandleFunc("DELETE /v1/instances/{service}/{instanceId}", s.deregister)
	return mux
}

func (s *Server) register(w http.ResponseWriter, r *http.Request) {
	var inst api.Instance
	if err := api.DecodeJSON(r, &inst); err != nil {
		api.WriteJSON(w, http.StatusBadRequest, api.Fail[any](api.CodeInvalidRequest, "invalid registration payload"))
		return
	}
	if inst.Service == "" || inst.InstanceID == "" || inst.Host == "" || inst.Port <= 0 {
		api.WriteJSON(w, http.StatusBadRequest, api.Fail[any](api.CodeInvalidRequest, "service, instanceId, host and port are required"))
		return
	}
	if inst.TTLSeconds <= 0 {
		inst.TTLSeconds = 15
	}
	inst.LastSeen = time.Now().UTC()
	s.mu.Lock()
	if s.instances[inst.Service] == nil {
		s.instances[inst.Service] = map[string]api.Instance{}
	}
	s.instances[inst.Service][inst.InstanceID] = inst
	s.mu.Unlock()
	observe.Logger(r.Context()).Info("registry.register", "service", inst.Service, "instance", inst.InstanceID, "addr", inst.BaseURL())
	api.WriteJSON(w, http.StatusOK, api.OK(inst))
}

func (s *Server) heartbeat(w http.ResponseWriter, r *http.Request) {
	var inst api.Instance
	if err := api.DecodeJSON(r, &inst); err != nil {
		api.WriteJSON(w, http.StatusBadRequest, api.Fail[any](api.CodeInvalidRequest, "invalid heartbeat payload"))
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	svc := s.instances[inst.Service]
	if svc == nil {
		api.WriteJSON(w, http.StatusNotFound, api.Fail[any](api.CodeInvalidRequest, "instance is not registered"))
		return
	}
	current, ok := svc[inst.InstanceID]
	if !ok {
		api.WriteJSON(w, http.StatusNotFound, api.Fail[any](api.CodeInvalidRequest, "instance is not registered"))
		return
	}
	current.LastSeen = time.Now().UTC()
	svc[inst.InstanceID] = current
	api.WriteJSON(w, http.StatusOK, api.OK(current))
}

func (s *Server) listServices(w http.ResponseWriter, _ *http.Request) {
	s.evictExpired()
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := map[string][]api.Instance{}
	for name, insts := range s.instances {
		list := make([]api.Instance, 0, len(insts))
		for _, inst := range insts {
			list = append(list, inst)
		}
		out[name] = list
	}
	api.WriteJSON(w, http.StatusOK, api.OK(out))
}

func (s *Server) listInstances(w http.ResponseWriter, r *http.Request) {
	s.evictExpired()
	service := r.PathValue("service")
	s.mu.RLock()
	defer s.mu.RUnlock()
	insts := s.instances[service]
	list := make([]api.Instance, 0, len(insts))
	for _, inst := range insts {
		list = append(list, inst)
	}
	api.WriteJSON(w, http.StatusOK, api.OK(list))
}

func (s *Server) deregister(w http.ResponseWriter, r *http.Request) {
	service := r.PathValue("service")
	id := r.PathValue("instanceId")
	s.mu.Lock()
	if svc := s.instances[service]; svc != nil {
		delete(svc, id)
		if len(svc) == 0 {
			delete(s.instances, service)
		}
	}
	s.mu.Unlock()
	api.WriteJSON(w, http.StatusOK, api.OK(map[string]string{"service": service, "instanceId": id}))
}

func (s *Server) evictLoop() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-ticker.C:
			s.evictExpired()
		}
	}
}

func (s *Server) evictExpired() {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for service, insts := range s.instances {
		for id, inst := range insts {
			ttl := time.Duration(inst.TTLSeconds) * time.Second
			if ttl <= 0 {
				ttl = 15 * time.Second
			}
			if now.Sub(inst.LastSeen) > ttl {
				delete(insts, id)
			}
		}
		if len(insts) == 0 {
			delete(s.instances, service)
		}
	}
}

func (s *Server) Snapshot() map[string][]api.Instance {
	s.evictExpired()
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := map[string][]api.Instance{}
	for name, insts := range s.instances {
		list := make([]api.Instance, 0, len(insts))
		for _, inst := range insts {
			list = append(list, inst)
		}
		out[name] = list
	}
	return out
}
