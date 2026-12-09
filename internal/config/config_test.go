package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDefaultConfigValid(t *testing.T) {
	cfg := DefaultConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("DefaultConfig() validation failed: %v", err)
	}
	if cfg.Alerts.TextTopic != "infra/alerts/text" {
		t.Fatalf("unexpected default text_topic: %q", cfg.Alerts.TextTopic)
	}
	if len(cfg.Alerts.IgnoreChecks) != 1 || cfg.Alerts.IgnoreChecks[0] != "serfHealth" {
		t.Fatalf("unexpected default ignore_checks: %v", cfg.Alerts.IgnoreChecks)
	}
}

func TestParseYAMLAndEnvOverrides(t *testing.T) {
	t.Setenv("NOMAD_TOKEN", "env-nomad-tok")
	t.Setenv("CONSUL_TOKEN", "env-consul-tok")
	t.Setenv("MQTT_USERNAME", "env-user")
	t.Setenv("MQTT_PASSWORD", "env-pass")

	yamlData := `
nomad:
  addr: "http://nomad.internal:4646"
  token: "yaml-tok"
  read_timeout: 45s
consul:
  enabled: true
  addr: "http://consul.internal:8500"
  wait_time: 2m
mqtt:
  broker: "tcp://mqtt.internal:1883"
  topic_prefix: "/homelab/"
  qos: 1
alerts:
  debounce_default: 20s
  restart_threshold: 3
  ignore_checks: []
server:
  listen_addr: ":9090"
logging:
  level: "debug"
  format: "json"
`
	cfg, err := Parse([]byte(yamlData))
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}

	if cfg.Nomad.Token != "env-nomad-tok" {
		t.Errorf("expected NOMAD_TOKEN override, got %q", cfg.Nomad.Token)
	}
	if cfg.Consul.Token != "env-consul-tok" {
		t.Errorf("expected CONSUL_TOKEN override, got %q", cfg.Consul.Token)
	}
	if cfg.MQTT.Username != "env-user" || cfg.MQTT.Password != "env-pass" {
		t.Errorf("expected MQTT env overrides, got %q / %q", cfg.MQTT.Username, cfg.MQTT.Password)
	}
	if cfg.MQTT.TopicPrefix != "homelab" {
		t.Errorf("expected trimmed topic_prefix 'homelab', got %q", cfg.MQTT.TopicPrefix)
	}
	if cfg.Alerts.TextTopic != "homelab/alerts/text" {
		t.Errorf("expected text_topic derived from prefix, got %q", cfg.Alerts.TextTopic)
	}
	if len(cfg.Alerts.IgnoreChecks) != 0 {
		t.Errorf("expected empty ignore_checks, got %v", cfg.Alerts.IgnoreChecks)
	}
	if cfg.Nomad.ReadTimeout != 45*time.Second || cfg.Consul.WaitTime != 2*time.Minute {
		t.Errorf("unexpected durations: read_timeout=%v wait_time=%v", cfg.Nomad.ReadTimeout, cfg.Consul.WaitTime)
	}
	if cfg.Alerts.RestartThreshold != 3 {
		t.Errorf("expected restart_threshold=3, got %d", cfg.Alerts.RestartThreshold)
	}
}

func TestParseDisableTextTopic(t *testing.T) {
	yamlData := `
mqtt:
  topic_prefix: "custom"
alerts:
  text_topic: ""
`
	cfg, err := Parse([]byte(yamlData))
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if cfg.Alerts.TextTopic != "" {
		t.Errorf("expected empty text_topic when explicitly disabled, got %q", cfg.Alerts.TextTopic)
	}
}

func TestLoadFromFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("nomad:\n  addr: http://127.0.0.1:4646\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if cfg.Nomad.Addr != "http://127.0.0.1:4646" {
		t.Errorf("unexpected nomad addr: %q", cfg.Nomad.Addr)
	}
}

func TestValidationErrors(t *testing.T) {
	cases := []struct {
		name string
		yaml string
	}{
		{"empty nomad addr", "nomad:\n  addr: ''\n"},
		{"empty mqtt broker", "mqtt:\n  broker: ''\n"},
		{"invalid qos", "mqtt:\n  qos: 3\n"},
		{"invalid log level", "logging:\n  level: trace\n"},
		{"invalid log format", "logging:\n  format: xml\n"},
		{"negative debounce", "alerts:\n  debounce_default: -1s\n"},
		{"zero restart threshold", "alerts:\n  restart_threshold: 0\n"},
		{"consul enabled empty addr", "consul:\n  enabled: true\n  addr: ''\n"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Parse([]byte(tc.yaml)); err == nil {
				t.Errorf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

