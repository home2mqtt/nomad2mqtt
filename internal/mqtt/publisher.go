package mqtt

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"text/template"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"

	"nomad2mqtt/internal/config"
	"nomad2mqtt/internal/engine"
)

const defaultTextAlertTemplate = `{{- if eq .State "resolved" -}}
[RESOLVED] {{ .Entity }}{{ if .Details.Node }} ({{ .Details.Node }}){{ end }}: recovered after {{ .Duration }}
{{- else -}}
[{{ .SeverityUpper }}] {{ .Entity }}{{ if .Details.Node }} ({{ .Details.Node }}){{ end }}: {{ .Message }}{{ .MetaSuffix }}
{{- end -}}`

type textTemplateData struct {
	State         string
	SeverityUpper string
	Entity        string
	Details       engine.AlertDetails
	Message       string
	MetaSuffix    string
	Duration      string
}

// Publisher implements engine.Sink over MQTT using Eclipse Paho.
type Publisher struct {
	cfg         config.MQTTConfig
	textTopic   string
	logger      *slog.Logger
	client      paho.Client
	textTmpl    *template.Template
	onReconnect func()

	connected atomic.Bool
}

// NewPublisher creates a new MQTT Publisher configured with LWT and auto-reconnect.
func NewPublisher(cfg config.MQTTConfig, textTopic string, onReconnect func(), logger *slog.Logger) (*Publisher, error) {
	if logger == nil {
		logger = slog.Default()
	}
	tmpl, err := template.New("alert_text").Parse(defaultTextAlertTemplate)
	if err != nil {
		return nil, fmt.Errorf("parse text alert template: %w", err)
	}

	p := &Publisher{
		cfg:         cfg,
		textTopic:   strings.TrimSpace(textTopic),
		logger:      logger,
		textTmpl:    tmpl,
		onReconnect: onReconnect,
	}

	opts := paho.NewClientOptions()
	opts.AddBroker(cfg.Broker)
	if cfg.ClientID != "" {
		opts.SetClientID(cfg.ClientID)
	}
	if cfg.Username != "" {
		opts.SetUsername(cfg.Username)
	}
	if cfg.Password != "" {
		opts.SetPassword(cfg.Password)
	}
	opts.SetKeepAlive(cfg.Keepalive)
	opts.SetAutoReconnect(true)
	opts.SetConnectRetry(false)
	opts.SetOrderMatters(false)
	opts.SetWill(p.StatusTopic(), "offline", cfg.QoS, true)

	opts.SetOnConnectHandler(func(c paho.Client) {
		p.connected.Store(true)
		p.logger.Info("mqtt connected", "broker", cfg.Broker)
		tok := c.Publish(p.StatusTopic(), cfg.QoS, true, "online")
		go func() {
			if !tok.WaitTimeout(5 * time.Second) {
				p.logger.Warn("mqtt status online publish timed out")
			} else if tok.Error() != nil {
				p.logger.Warn("mqtt status online publish failed", "err", tok.Error())
			}
			if p.onReconnect != nil {
				p.onReconnect()
			}
		}()
	})

	opts.SetConnectionLostHandler(func(_ paho.Client, err error) {
		p.connected.Store(false)
		p.logger.Warn("mqtt connection lost", "err", err)
	})

	p.client = paho.NewClient(opts)
	return p, nil
}

// Connected reports whether the MQTT client currently has an active broker session.
func (p *Publisher) Connected() bool {
	return p.connected.Load()
}

// Start attempts the initial MQTT connection with exponential backoff until
// connected or ctx is cancelled. Subsequent disconnects are handled by Paho AutoReconnect.
func (p *Publisher) Start(ctx context.Context) {
	backoff := 1 * time.Second
	const maxBackoff = 30 * time.Second

	for {
		if ctx.Err() != nil {
			return
		}
		tok := p.client.Connect()
		done := make(chan struct{})
		go func() {
			tok.Wait()
			close(done)
		}()

		select {
		case <-ctx.Done():
			return
		case <-done:
			if tok.Error() == nil {
				return
			}
			p.logger.Warn("mqtt initial connect failed", "err", tok.Error(), "retry_in", backoff)
		}

		t := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

// Shutdown publishes "offline" to the liveness topic and disconnects cleanly.
func (p *Publisher) Shutdown(ctx context.Context) {
	if p.connected.Load() {
		tok := p.client.Publish(p.StatusTopic(), p.cfg.QoS, true, "offline")
		wait := 2 * time.Second
		if deadline, ok := ctx.Deadline(); ok {
			if rem := time.Until(deadline); rem < wait && rem > 0 {
				wait = rem
			}
		}
		tok.WaitTimeout(wait)
	}
	p.connected.Store(false)
	p.client.Disconnect(1000)
}

func (p *Publisher) topicPrefix(parts ...string) string {
	cleaned := make([]string, 0, len(parts)+1)
	if p.cfg.TopicPrefix != "" {
		cleaned = append(cleaned, strings.Trim(p.cfg.TopicPrefix, "/"))
	}
	cleaned = append(cleaned, parts...)
	return strings.Join(cleaned, "/")
}

// StatusTopic returns <prefix>/nomad2mqtt/status.
func (p *Publisher) StatusTopic() string {
	return p.topicPrefix("nomad2mqtt", "status")
}

// JobStateTopic returns <prefix>/nomad/job/<job_id>/state.
func (p *Publisher) JobStateTopic(jobID string) string {
	return p.topicPrefix("nomad", "job", SanitizeSegment(jobID), "state")
}

// NodeStateTopic returns <prefix>/nomad/node/<node_name>/state.
func (p *Publisher) NodeStateTopic(nodeName string) string {
	return p.topicPrefix("nomad", "node", SanitizeSegment(nodeName), "state")
}

// ConsulCheckStateTopic returns <prefix>/consul/check/<node>/<service>/<check_id>/state.
func (p *Publisher) ConsulCheckStateTopic(node, service, checkID string) string {
	return p.topicPrefix("consul", "check", SanitizeSegment(node), SanitizeSegment(service), SanitizeSegment(checkID), "state")
}

// AlertTopic returns <prefix>/alerts/<source>/<entity>.
func (p *Publisher) AlertTopic(source, entity string) string {
	return p.topicPrefix("alerts", SanitizeSegment(source), SanitizeSegment(entity))
}

// RawEventTopic returns <prefix>/nomad/events/<topic_lower>/<entity>.
func (p *Publisher) RawEventTopic(topic, entity string) string {
	return p.topicPrefix("nomad", "events", strings.ToLower(SanitizeSegment(topic)), SanitizeSegment(entity))
}

func (p *Publisher) PublishJobState(state engine.JobState) {
	p.publishJSON(p.JobStateTopic(state.JobID), true, state)
}

func (p *Publisher) ClearJobState(jobID string) {
	p.publishPayload(p.JobStateTopic(jobID), true, []byte{})
}

func (p *Publisher) PublishNodeState(state engine.NodeState) {
	p.publishJSON(p.NodeStateTopic(state.Name), true, state)
}

func (p *Publisher) ClearNodeState(nodeName string) {
	p.publishPayload(p.NodeStateTopic(nodeName), true, []byte{})
}

func (p *Publisher) PublishConsulCheckState(state engine.ConsulCheckState) {
	p.publishJSON(p.ConsulCheckStateTopic(state.Node, state.Service, state.CheckID), true, state)
}

func (p *Publisher) ClearConsulCheckState(node, service, checkID string) {
	p.publishPayload(p.ConsulCheckStateTopic(node, service, checkID), true, []byte{})
}

func (p *Publisher) PublishAlert(alert engine.Alert) {
	p.publishJSON(p.AlertTopic(alert.Source, alert.Entity), false, alert)
	if p.textTopic != "" {
		txt, err := p.FormatTextAlert(alert)
		if err != nil {
			p.logger.Warn("format text alert failed", "err", err)
			return
		}
		p.publishPayload(p.textTopic, false, []byte(txt))
	}
}

func (p *Publisher) PublishRawEvent(ev engine.RawEvent) {
	p.publishJSON(p.RawEventTopic(ev.Topic, ev.Entity), false, ev)
}

// FormatTextAlert renders a human-readable single-line alert message.
func (p *Publisher) FormatTextAlert(alert engine.Alert) (string, error) {
	msg := alert.Details.Message
	if msg == "" {
		msg = alert.Summary
	}

	var metaParts []string
	if alert.Details.ExitCode != nil {
		metaParts = append(metaParts, fmt.Sprintf("exit %d", *alert.Details.ExitCode))
	}
	if alert.Details.Restarts != nil && *alert.Details.Restarts > 0 {
		metaParts = append(metaParts, fmt.Sprintf("restarts: %d", *alert.Details.Restarts))
	}
	metaSuffix := ""
	if len(metaParts) > 0 {
		metaSuffix = " (" + strings.Join(metaParts, ", ") + ")"
	}

	dur := ""
	if alert.ResolvedAt != nil {
		dur = alert.ResolvedAt.Sub(alert.StartedAt).Round(time.Second).String()
	} else {
		dur = alert.EmittedAt.Sub(alert.StartedAt).Round(time.Second).String()
	}

	data := textTemplateData{
		State:         alert.State,
		SeverityUpper: strings.ToUpper(alert.Severity),
		Entity:        alert.Entity,
		Details:       alert.Details,
		Message:       msg,
		MetaSuffix:    metaSuffix,
		Duration:      dur,
	}
	var buf bytes.Buffer
	if err := p.textTmpl.Execute(&buf, data); err != nil {
		return "", err
	}
	return buf.String(), nil
}

func (p *Publisher) publishJSON(topic string, retained bool, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		p.logger.Warn("marshal mqtt payload failed", "topic", topic, "err", err)
		return
	}
	p.publishPayload(topic, retained, data)
}

func (p *Publisher) publishPayload(topic string, retained bool, payload []byte) {
	if !p.connected.Load() {
		p.logger.Debug("mqtt not connected, skipping publish", "topic", topic)
		return
	}
	tok := p.client.Publish(topic, p.cfg.QoS, retained, payload)
	if !tok.WaitTimeout(2 * time.Second) {
		p.logger.Warn("mqtt publish timed out", "topic", topic)
		return
	}
	if err := tok.Error(); err != nil {
		p.logger.Warn("mqtt publish failed", "topic", topic, "err", err)
	}
}

