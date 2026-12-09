package health

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"nomad2mqtt/internal/engine"
)

type stubProvider struct {
	nomadOK       bool
	nomadIndex    uint64
	consulEnabled bool
	consulOK      bool
	consulIndex   uint64
	mqttOK        bool
	eng           engine.StatusSnapshot
}

func (p stubProvider) NomadConnected() bool             { return p.nomadOK }
func (p stubProvider) LastNomadIndex() uint64           { return p.nomadIndex }
func (p stubProvider) ConsulEnabled() bool              { return p.consulEnabled }
func (p stubProvider) ConsulConnected() bool            { return p.consulOK }
func (p stubProvider) LastConsulIndex() uint64          { return p.consulIndex }
func (p stubProvider) MQTTConnected() bool              { return p.mqttOK }
func (p stubProvider) EngineStatus() engine.StatusSnapshot { return p.eng }

func TestHealthz(t *testing.T) {
	cases := []struct {
		name     string
		provider stubProvider
		wantCode int
	}{
		{
			name:     "all healthy with consul",
			provider: stubProvider{nomadOK: true, mqttOK: true, consulEnabled: true, consulOK: true},
			wantCode: http.StatusOK,
		},
		{
			name:     "healthy with consul disabled",
			provider: stubProvider{nomadOK: true, mqttOK: true, consulEnabled: false, consulOK: false},
			wantCode: http.StatusOK,
		},
		{
			name:     "nomad down",
			provider: stubProvider{nomadOK: false, mqttOK: true, consulEnabled: false},
			wantCode: http.StatusServiceUnavailable,
		},
		{
			name:     "mqtt down",
			provider: stubProvider{nomadOK: true, mqttOK: false, consulEnabled: false},
			wantCode: http.StatusServiceUnavailable,
		},
		{
			name:     "consul enabled and down",
			provider: stubProvider{nomadOK: true, mqttOK: true, consulEnabled: true, consulOK: false},
			wantCode: http.StatusServiceUnavailable,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := NewServer(":0", tc.provider, nil)
			req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			if rec.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d (body: %s)", rec.Code, tc.wantCode, rec.Body.String())
			}
		})
	}
}

func TestStatusEndpoint(t *testing.T) {
	prov := stubProvider{
		nomadOK:       true,
		nomadIndex:    1234,
		consulEnabled: true,
		consulOK:      true,
		consulIndex:   567,
		mqttOK:        true,
		eng: engine.StatusSnapshot{
			TrackedJobs:      12,
			TrackedNodes:     3,
			ActiveAlerts:     1,
			PendingDebounces: 2,
		},
	}

	srv := NewServer(":0", prov, nil)
	req := httptest.NewRequest(http.MethodGet, "/status", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", rec.Code)
	}

	var got statusResponse
	if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
		t.Fatalf("decode /status failed: %v", err)
	}
	if !got.NomadConnected || got.LastNomadIndex != 1234 ||
		!got.ConsulConnected || got.LastConsulIndex != 567 ||
		!got.MQTTConnected || got.TrackedJobs != 12 ||
		got.TrackedNodes != 3 || got.ActiveAlerts != 1 || got.PendingDebounces != 2 {
		t.Fatalf("unexpected /status payload: %+v", got)
	}
}

