package config

import (
	"fmt"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config holds the full application configuration.
type Config struct {
	Nomad   NomadConfig   `yaml:"nomad"`
	Consul  ConsulConfig  `yaml:"consul"`
	MQTT    MQTTConfig    `yaml:"mqtt"`
	Alerts  AlertsConfig  `yaml:"alerts"`
	Server  ServerConfig  `yaml:"server"`
	Logging LoggingConfig `yaml:"logging"`
}

// NomadConfig configures the Nomad HTTP API and event stream client.
type NomadConfig struct {
	Addr        string        `yaml:"addr"`
	Token       string        `yaml:"token"`
	Namespace   string        `yaml:"namespace"`
	Topics      []string      `yaml:"topics"`
	ReadTimeout time.Duration `yaml:"read_timeout"`
}

// ConsulConfig configures the optional Consul health check blocking watcher.
type ConsulConfig struct {
	Enabled  bool          `yaml:"enabled"`
	Addr     string        `yaml:"addr"`
	Token    string        `yaml:"token"`
	WaitTime time.Duration `yaml:"wait_time"`
}

// MQTTConfig configures the MQTT broker connection and topic formatting.
type MQTTConfig struct {
	Broker      string        `yaml:"broker"`
	ClientID    string        `yaml:"client_id"`
	Username    string        `yaml:"username"`
	Password    string        `yaml:"password"`
	TopicPrefix string        `yaml:"topic_prefix"`
	QoS         byte          `yaml:"qos"`
	Keepalive   time.Duration `yaml:"keepalive"`
}

// AlertsConfig configures debouncing, cooldowns, filtering, and alert output.
type AlertsConfig struct {
	AlertOnStartup         bool          `yaml:"alert_on_startup"`
	AlertNodeIneligible    bool          `yaml:"alert_node_ineligible"`
	DebounceDefault        time.Duration `yaml:"debounce_default"`
	DebounceWarning        time.Duration `yaml:"debounce_warning"`
	DebounceHardFailure    time.Duration `yaml:"debounce_hard_failure"`
	RestartThreshold       int           `yaml:"restart_threshold"`
	Cooldown               time.Duration `yaml:"cooldown"`
	EscalateDuringCooldown bool          `yaml:"escalate_during_cooldown"`
	EmitResolved           bool          `yaml:"emit_resolved"`
	EmitRawEvents          bool          `yaml:"emit_raw_events"`
	TextTopic              string        `yaml:"text_topic"`
	PruneAfter             time.Duration `yaml:"prune_after"`
	IgnoreJobs             []string      `yaml:"ignore_jobs"`
	IgnoreNodes            []string      `yaml:"ignore_nodes"`
	IgnoreServices         []string      `yaml:"ignore_services"`
	IgnoreChecks           []string      `yaml:"ignore_checks"`
}

// ServerConfig configures the HTTP health and status server.
type ServerConfig struct {
	ListenAddr string `yaml:"listen_addr"`
}

// LoggingConfig configures structured logging.
type LoggingConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

// DefaultConfig returns a Config populated with sensible defaults.
func DefaultConfig() *Config {
	return &Config{
		Nomad: NomadConfig{
			Addr:        "http://127.0.0.1:4646",
			Namespace:   "*",
			Topics:      []string{"Job", "Allocation", "Deployment", "Node"},
			ReadTimeout: 60 * time.Second,
		},
		Consul: ConsulConfig{
			Enabled:  false,
			Addr:     "http://127.0.0.1:8500",
			WaitTime: 5 * time.Minute,
		},
		MQTT: MQTTConfig{
			Broker:      "tcp://127.0.0.1:1883",
			ClientID:    "nomad2mqtt",
			TopicPrefix: "infra",
			QoS:         1,
			Keepalive:   30 * time.Second,
		},
		Alerts: AlertsConfig{
			AlertOnStartup:         false,
			AlertNodeIneligible:    false,
			DebounceDefault:        30 * time.Second,
			DebounceWarning:        60 * time.Second,
			DebounceHardFailure:    0,
			RestartThreshold:       2,
			Cooldown:               15 * time.Minute,
			EscalateDuringCooldown: true,
			EmitResolved:           true,
			EmitRawEvents:          false,
			TextTopic:              "infra/alerts/text",
			PruneAfter:             1 * time.Hour,
			IgnoreChecks:           []string{"serfHealth"},
		},
		Server: ServerConfig{
			ListenAddr: ":8080",
		},
		Logging: LoggingConfig{
			Level:  "info",
			Format: "text",
		},
	}
}

// Load reads, parses, applies environment overrides, and validates a YAML config file.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}
	return Parse(data)
}

// Parse unmarshals YAML bytes into a Config with defaults, env overrides, and validation.
func Parse(data []byte) (*Config, error) {
	cfg := DefaultConfig()

	// Track whether alerts.text_topic was explicitly specified so an omitted
	// field adapts to a custom topic_prefix while an explicit "" disables it.
	var raw struct {
		Alerts *struct {
			TextTopic *string `yaml:"text_topic"`
		} `yaml:"alerts"`
	}
	if err := yaml.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("parse config yaml: %w", err)
	}

	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("parse config yaml: %w", err)
	}

	cfg.MQTT.TopicPrefix = strings.Trim(cfg.MQTT.TopicPrefix, "/")
	if raw.Alerts == nil || raw.Alerts.TextTopic == nil {
		if cfg.MQTT.TopicPrefix != "" {
			cfg.Alerts.TextTopic = cfg.MQTT.TopicPrefix + "/alerts/text"
		} else {
			cfg.Alerts.TextTopic = "alerts/text"
		}
	} else {
		cfg.Alerts.TextTopic = *raw.Alerts.TextTopic
	}

	applyEnvOverrides(cfg)

	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func applyEnvOverrides(cfg *Config) {
	if v := os.Getenv("NOMAD_TOKEN"); v != "" {
		cfg.Nomad.Token = v
	}
	if v := os.Getenv("CONSUL_TOKEN"); v != "" {
		cfg.Consul.Token = v
	}
	if v := os.Getenv("MQTT_USERNAME"); v != "" {
		cfg.MQTT.Username = v
	}
	if v := os.Getenv("MQTT_PASSWORD"); v != "" {
		cfg.MQTT.Password = v
	}
}

// Validate verifies all configuration constraints.
func (c *Config) Validate() error {
	if strings.TrimSpace(c.Nomad.Addr) == "" {
		return fmt.Errorf("nomad.addr must not be empty")
	}
	if c.Nomad.ReadTimeout <= 0 {
		return fmt.Errorf("nomad.read_timeout must be positive")
	}
	if len(c.Nomad.Topics) == 0 {
		return fmt.Errorf("nomad.topics must not be empty")
	}
	if c.Consul.Enabled {
		if strings.TrimSpace(c.Consul.Addr) == "" {
			return fmt.Errorf("consul.addr must not be empty when consul.enabled is true")
		}
		if c.Consul.WaitTime <= 0 {
			return fmt.Errorf("consul.wait_time must be positive")
		}
	}
	if strings.TrimSpace(c.MQTT.Broker) == "" {
		return fmt.Errorf("mqtt.broker must not be empty")
	}
	if c.MQTT.QoS > 2 {
		return fmt.Errorf("mqtt.qos must be 0, 1, or 2 (got %d)", c.MQTT.QoS)
	}
	if c.MQTT.Keepalive <= 0 {
		return fmt.Errorf("mqtt.keepalive must be positive")
	}
	if c.Alerts.DebounceDefault < 0 {
		return fmt.Errorf("alerts.debounce_default must be non-negative")
	}
	if c.Alerts.DebounceWarning < 0 {
		return fmt.Errorf("alerts.debounce_warning must be non-negative")
	}
	if c.Alerts.DebounceHardFailure < 0 {
		return fmt.Errorf("alerts.debounce_hard_failure must be non-negative")
	}
	if c.Alerts.Cooldown < 0 {
		return fmt.Errorf("alerts.cooldown must be non-negative")
	}
	if c.Alerts.PruneAfter < 0 {
		return fmt.Errorf("alerts.prune_after must be non-negative")
	}
	if c.Alerts.RestartThreshold < 1 {
		return fmt.Errorf("alerts.restart_threshold must be >= 1")
	}

	switch strings.ToLower(c.Logging.Level) {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("invalid logging.level %q (expected debug, info, warn, error)", c.Logging.Level)
	}

	switch strings.ToLower(c.Logging.Format) {
	case "text", "json":
	default:
		return fmt.Errorf("invalid logging.format %q (expected text, json)", c.Logging.Format)
	}

	return nil
}

