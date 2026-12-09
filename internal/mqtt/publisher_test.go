package mqtt

import (
	"testing"
	"time"

	"nomad2mqtt/internal/config"
	"nomad2mqtt/internal/engine"
)

func TestSanitizeSegment(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"viber2mqtt", "viber2mqtt"},
		{"backup/periodic-123", "backup_periodic-123"},
		{"foo+bar#baz qux\t\n", "foo_bar_baz_qux__"},
		{"service:ahomepserver", "service:ahomepserver"},
		{"", "_"},
	}
	for _, tc := range cases {
		if got := SanitizeSegment(tc.in); got != tc.want {
			t.Errorf("SanitizeSegment(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestTopicBuilders(t *testing.T) {
	cfg := config.DefaultConfig().MQTT
	pub, err := NewPublisher(cfg, "infra/alerts/text", nil, nil)
	if err != nil {
		t.Fatalf("NewPublisher failed: %v", err)
	}

	if got := pub.StatusTopic(); got != "infra/nomad2mqtt/status" {
		t.Errorf("StatusTopic = %q", got)
	}
	if got := pub.JobStateTopic("backup/periodic-1"); got != "infra/nomad/job/backup_periodic-1/state" {
		t.Errorf("JobStateTopic = %q", got)
	}
	if got := pub.NodeStateTopic("f2rpi40"); got != "infra/nomad/node/f2rpi40/state" {
		t.Errorf("NodeStateTopic = %q", got)
	}
	if got := pub.ConsulCheckStateTopic("orangepi4pro", "a/b+c#d", "service:app/1"); got != "infra/consul/check/orangepi4pro/a_b_c_d/service:app_1/state" {
		t.Errorf("ConsulCheckStateTopic = %q", got)
	}
	if got := pub.AlertTopic("nomad", "viber2mqtt"); got != "infra/alerts/nomad/viber2mqtt" {
		t.Errorf("AlertTopic = %q", got)
	}
	if got := pub.RawEventTopic("Allocation", "viber2mqtt"); got != "infra/nomad/events/allocation/viber2mqtt" {
		t.Errorf("RawEventTopic = %q", got)
	}
}

func TestFormatTextAlert(t *testing.T) {
	pub, err := NewPublisher(config.DefaultConfig().MQTT, "infra/alerts/text", nil, nil)
	if err != nil {
		t.Fatalf("NewPublisher failed: %v", err)
	}

	exitCode := 137
	restarts := uint64(3)
	start := time.Date(2026, 12, 9, 15, 54, 30, 0, time.UTC)
	resolvedAt := start.Add(2*time.Minute + 15*time.Second)

	firing := engine.Alert{
		State:     "firing",
		Severity:  "critical",
		Entity:    "viber2mqtt",
		StartedAt: start,
		EmittedAt: start,
		Details: engine.AlertDetails{
			Node:     "f2rpi40",
			ExitCode: &exitCode,
			Restarts: &restarts,
			Message:  "OOM Killed",
		},
	}
	gotFiring, err := pub.FormatTextAlert(firing)
	if err != nil {
		t.Fatalf("FormatTextAlert firing failed: %v", err)
	}
	wantFiring := "[CRITICAL] viber2mqtt (f2rpi40): OOM Killed (exit 137, restarts: 3)"
	if gotFiring != wantFiring {
		t.Errorf("firing text = %q, want %q", gotFiring, wantFiring)
	}

	resolved := engine.Alert{
		State:      "resolved",
		Severity:   "critical",
		Entity:     "viber2mqtt",
		StartedAt:  start,
		EmittedAt:  resolvedAt,
		ResolvedAt: &resolvedAt,
		Details: engine.AlertDetails{
			Node: "f2rpi40",
		},
	}
	gotResolved, err := pub.FormatTextAlert(resolved)
	if err != nil {
		t.Fatalf("FormatTextAlert resolved failed: %v", err)
	}
	wantResolved := "[RESOLVED] viber2mqtt (f2rpi40): recovered after 2m15s"
	if gotResolved != wantResolved {
		t.Errorf("resolved text = %q, want %q", gotResolved, wantResolved)
	}

	noNode := engine.Alert{
		State:     "firing",
		Severity:  "warning",
		Entity:    "web",
		StartedAt: start,
		EmittedAt: start,
		Details:   engine.AlertDetails{Message: "deployment failed"},
	}
	gotNoNode, err := pub.FormatTextAlert(noNode)
	if err != nil {
		t.Fatalf("FormatTextAlert no-node failed: %v", err)
	}
	if gotNoNode != "[WARNING] web: deployment failed" {
		t.Errorf("no-node text = %q", gotNoNode)
	}
}

