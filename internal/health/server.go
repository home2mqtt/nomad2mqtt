package health

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"nomad2mqtt/internal/engine"
)

// StatusProvider supplies component health and state counts to the HTTP server.
type StatusProvider interface {
	NomadConnected() bool
	LastNomadIndex() uint64
	ConsulEnabled() bool
	ConsulConnected() bool
	LastConsulIndex() uint64
	MQTTConnected() bool
	EngineStatus() engine.StatusSnapshot
}

type healthzResponse struct {
	Status string `json:"status"`
	Nomad  bool   `json:"nomad"`
	Consul *bool  `json:"consul,omitempty"`
	MQTT   bool   `json:"mqtt"`
}

type statusResponse struct {
	NomadConnected   bool   `json:"nomad_connected"`
	LastNomadIndex   uint64 `json:"last_nomad_index"`
	ConsulConnected  bool   `json:"consul_connected"`
	LastConsulIndex  uint64 `json:"last_consul_index"`
	MQTTConnected    bool   `json:"mqtt_connected"`
	TrackedJobs      int    `json:"tracked_jobs"`
	TrackedNodes     int    `json:"tracked_nodes"`
	ActiveAlerts     int    `json:"active_alerts"`
	PendingDebounces int    `json:"pending_debounces"`
}

// Server serves /healthz and /status endpoints.
type Server struct {
	provider StatusProvider
	logger   *slog.Logger
	httpSrv  *http.Server
}

// NewServer constructs an HTTP health server listening on listenAddr.
func NewServer(listenAddr string, provider StatusProvider, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	s := &Server{
		provider: provider,
		logger:   logger,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /status", s.handleStatus)

	s.httpSrv = &http.Server{
		Addr:              listenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	return s
}

// Handler returns the underlying HTTP handler (useful for testing).
func (s *Server) Handler() http.Handler {
	return s.httpSrv.Handler
}

// Start runs ListenAndServe and blocks until shutdown or error.
func (s *Server) Start() error {
	s.logger.Info("http health server listening", "addr", s.httpSrv.Addr)
	err := s.httpSrv.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown gracefully stops the HTTP server.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.httpSrv.Shutdown(ctx)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	nomadOK := s.provider.NomadConnected()
	mqttOK := s.provider.MQTTConnected()
	consulEnabled := s.provider.ConsulEnabled()
	consulOK := s.provider.ConsulConnected()

	healthy := nomadOK && mqttOK && (!consulEnabled || consulOK)
	code := http.StatusOK
	statusText := "ok"
	if !healthy {
		code = http.StatusServiceUnavailable
		statusText = "unhealthy"
	}

	resp := healthzResponse{
		Status: statusText,
		Nomad:  nomadOK,
		MQTT:   mqttOK,
	}
	if consulEnabled {
		resp.Consul = &consulOK
	}

	writeJSON(w, code, resp)
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request) {
	eng := s.provider.EngineStatus()
	resp := statusResponse{
		NomadConnected:   s.provider.NomadConnected(),
		LastNomadIndex:   s.provider.LastNomadIndex(),
		ConsulConnected:  s.provider.ConsulConnected(),
		LastConsulIndex:  s.provider.LastConsulIndex(),
		MQTTConnected:    s.provider.MQTTConnected(),
		TrackedJobs:      eng.TrackedJobs,
		TrackedNodes:     eng.TrackedNodes,
		ActiveAlerts:     eng.ActiveAlerts,
		PendingDebounces: eng.PendingDebounces,
	}
	writeJSON(w, http.StatusOK, resp)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

