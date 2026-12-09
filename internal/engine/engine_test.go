package engine

import (
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"nomad2mqtt/internal/config"
	"nomad2mqtt/internal/consul"
	"nomad2mqtt/internal/nomad"
)

type mockSink struct {
	mu           sync.Mutex
	jobStates    []JobState
	clearedJobs  []string
	nodeStates   []NodeState
	clearedNodes []string
	checkStates  []ConsulCheckState
	clearedCheck []string
	alerts       []Alert
	rawEvents    []RawEvent
}

func (s *mockSink) PublishJobState(st JobState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobStates = append(s.jobStates, st)
}

func (s *mockSink) ClearJobState(jobID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clearedJobs = append(s.clearedJobs, jobID)
}

func (s *mockSink) PublishNodeState(st NodeState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nodeStates = append(s.nodeStates, st)
}

func (s *mockSink) ClearNodeState(nodeName string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clearedNodes = append(s.clearedNodes, nodeName)
}

func (s *mockSink) PublishConsulCheckState(st ConsulCheckState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.checkStates = append(s.checkStates, st)
}

func (s *mockSink) ClearConsulCheckState(node, service, checkID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clearedCheck = append(s.clearedCheck, node+"/"+service+"/"+checkID)
}

func (s *mockSink) PublishAlert(a Alert) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.alerts = append(s.alerts, a)
}

func (s *mockSink) PublishRawEvent(ev RawEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rawEvents = append(s.rawEvents, ev)
}

func (s *mockSink) alertList() []Alert {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Alert, len(s.alerts))
	copy(out, s.alerts)
	return out
}

func newTestEngine(t *testing.T, modify func(*config.AlertsConfig)) (*Engine, *FakeClock, *mockSink) {
	t.Helper()
	cfg := config.DefaultConfig().Alerts
	if modify != nil {
		modify(&cfg)
	}
	clock := NewFakeClock(time.Date(2026, 12, 9, 15, 55, 0, 0, time.UTC))
	sink := &mockSink{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := New(cfg, clock, sink, logger)
	t.Cleanup(eng.Close)
	return eng, clock, sink
}

// 1. Normal rolling deploy (pending -> running, old alloc stop) -> retained state updates, 0 alerts.
func TestMatrix01_NormalRollingDeploy(t *testing.T) {
	eng, clock, sink := newTestEngine(t, nil)

	eng.HandleNomadBootstrap(nomad.Snapshot{
		Index: 10,
		Jobs: []nomad.JobInfo{{
			ID:           "ahomepserver",
			Name:         "ahomepserver",
			Type:         "service",
			Status:       "running",
			DesiredCount: 1,
		}},
		Allocations: []nomad.Allocation{{
			ID:            "alloc-v1",
			JobID:         "ahomepserver",
			JobType:       "service",
			TaskGroup:     "app",
			NodeName:      "f2rpi40",
			DesiredStatus: "run",
			ClientStatus:  "running",
			TaskStates:    map[string]*nomad.TaskState{"app": {State: "running"}},
		}},
	}, true)

	// New allocation starts pending
	eng.HandleNomadEvent(nomad.Event{
		Topic: "Allocation",
		Type:  "AllocationUpdated",
		Payload: nomad.EventPayload{
			Allocation: &nomad.Allocation{
				ID:            "alloc-v2",
				JobID:         "ahomepserver",
				JobType:       "service",
				TaskGroup:     "app",
				NodeName:      "f2rpi40",
				DesiredStatus: "run",
				ClientStatus:  "pending",
			},
		},
	})

	// Old allocation stopped by deploy
	eng.HandleNomadEvent(nomad.Event{
		Topic: "Allocation",
		Type:  "AllocationUpdated",
		Payload: nomad.EventPayload{
			Allocation: &nomad.Allocation{
				ID:            "alloc-v1",
				JobID:         "ahomepserver",
				JobType:       "service",
				TaskGroup:     "app",
				NodeName:      "f2rpi40",
				DesiredStatus: "stop",
				ClientStatus:  "complete",
				TaskStates:    map[string]*nomad.TaskState{"app": {State: "dead"}},
			},
		},
	})

	// New allocation becomes running
	eng.HandleNomadEvent(nomad.Event{
		Topic: "Allocation",
		Type:  "AllocationUpdated",
		Payload: nomad.EventPayload{
			Allocation: &nomad.Allocation{
				ID:            "alloc-v2",
				JobID:         "ahomepserver",
				JobType:       "service",
				TaskGroup:     "app",
				NodeName:      "f2rpi40",
				DesiredStatus: "run",
				ClientStatus:  "running",
				TaskStates:    map[string]*nomad.TaskState{"app": {State: "running"}},
			},
		},
	})

	clock.Advance(2 * time.Minute)

	if alerts := sink.alertList(); len(alerts) != 0 {
		t.Fatalf("expected 0 alerts on normal rolling deploy, got %+v", alerts)
	}
	if len(sink.jobStates) < 2 {
		t.Fatalf("expected retained job state updates, got %d", len(sink.jobStates))
	}
	last := sink.jobStates[len(sink.jobStates)-1]
	if last.RunningAllocs != 1 || last.DesiredAllocs != 1 || last.FailedAllocs != 0 {
		t.Fatalf("unexpected final job state: %+v", last)
	}
}

// 2. Transient flap (Consul check critical for 10s then passing, debounce 30s) -> 0 firing, 0 resolved.
func TestMatrix02_TransientFlap(t *testing.T) {
	eng, clock, sink := newTestEngine(t, nil)

	eng.HandleConsulSnapshot([]consul.HealthCheck{{
		Node:        "orangepi4pro",
		ServiceID:   "ahomepserver",
		ServiceName: "ahomepserver",
		CheckID:     "service:ahomepserver",
		Status:      "passing",
	}}, true)

	eng.HandleConsulSnapshot([]consul.HealthCheck{{
		Node:        "orangepi4pro",
		ServiceID:   "ahomepserver",
		ServiceName: "ahomepserver",
		CheckID:     "service:ahomepserver",
		Status:      "critical",
		Output:      "connection refused",
	}}, false)

	clock.Advance(10 * time.Second)

	eng.HandleConsulSnapshot([]consul.HealthCheck{{
		Node:        "orangepi4pro",
		ServiceID:   "ahomepserver",
		ServiceName: "ahomepserver",
		CheckID:     "service:ahomepserver",
		Status:      "passing",
		Output:      "HTTP 200 OK",
	}}, false)

	clock.Advance(1 * time.Minute)

	if alerts := sink.alertList(); len(alerts) != 0 {
		t.Fatalf("expected 0 alerts on transient flap, got %+v", alerts)
	}
}

// 3. Sustained failure + recovery (check critical for 45s then passing) -> 1 firing, then 1 resolved.
func TestMatrix03_SustainedFailureAndRecovery(t *testing.T) {
	eng, clock, sink := newTestEngine(t, nil)

	eng.HandleConsulSnapshot([]consul.HealthCheck{{
		Node:        "orangepi4pro",
		ServiceID:   "ahomepserver",
		ServiceName: "ahomepserver",
		CheckID:     "service:ahomepserver",
		Status:      "passing",
	}}, true)

	eng.HandleConsulSnapshot([]consul.HealthCheck{{
		Node:        "orangepi4pro",
		ServiceID:   "ahomepserver",
		ServiceName: "ahomepserver",
		CheckID:     "service:ahomepserver",
		Status:      "critical",
		Output:      "timeout",
	}}, false)

	clock.Advance(45 * time.Second)

	alerts := sink.alertList()
	if len(alerts) != 1 || alerts[0].State != "firing" || alerts[0].Severity != "critical" {
		t.Fatalf("expected 1 firing critical alert after 45s, got %+v", alerts)
	}
	if alerts[0].Fingerprint != "consul:check:orangepi4pro/ahomepserver/service:ahomepserver" {
		t.Fatalf("unexpected fingerprint: %q", alerts[0].Fingerprint)
	}

	eng.HandleConsulSnapshot([]consul.HealthCheck{{
		Node:        "orangepi4pro",
		ServiceID:   "ahomepserver",
		ServiceName: "ahomepserver",
		CheckID:     "service:ahomepserver",
		Status:      "passing",
		Output:      "HTTP 200 OK",
	}}, false)

	alerts = sink.alertList()
	if len(alerts) != 2 || alerts[1].State != "resolved" || alerts[1].ResolvedAt == nil {
		t.Fatalf("expected resolved alert with resolved_at, got %+v", alerts)
	}
	if !alerts[1].StartedAt.Equal(alerts[0].StartedAt) {
		t.Fatalf("expected resolved StartedAt=%v to match firing StartedAt=%v", alerts[1].StartedAt, alerts[0].StartedAt)
	}
}

// 4. OOM kill (OOMKilled task event) -> immediate (0s) critical alert with exit_code: 137 and oom_killed: true.
func TestMatrix04_OOMKill(t *testing.T) {
	eng, _, sink := newTestEngine(t, nil)

	eng.HandleNomadBootstrap(nomad.Snapshot{
		Index: 1,
		Jobs: []nomad.JobInfo{{
			ID:     "viber2mqtt",
			Name:   "viber2mqtt",
			Type:   "service",
			Status: "running",
		}},
	}, true)

	eng.HandleNomadEvent(nomad.Event{
		Topic: "Allocation",
		Type:  "AllocationUpdated",
		Payload: nomad.EventPayload{
			Allocation: &nomad.Allocation{
				ID:            "9f8e7d6c",
				JobID:         "viber2mqtt",
				JobType:       "service",
				TaskGroup:     "viber2mqtt",
				NodeName:      "f2rpi40",
				DesiredStatus: "run",
				ClientStatus:  "failed",
				TaskStates: map[string]*nomad.TaskState{
					"viber2mqtt": {
						State:    "dead",
						Failed:   true,
						Restarts: 3,
						Events: []*nomad.TaskEvent{{
							Type:           "Terminated",
							Time:           1000,
							DisplayMessage: "OOM Killed",
							Details: map[string]string{
								"oom_killed": "true",
								"exit_code":  "137",
							},
						}},
					},
				},
			},
		},
	})

	alerts := sink.alertList()
	if len(alerts) != 1 {
		t.Fatalf("expected immediate OOM alert without advancing clock, got %+v", alerts)
	}
	a := alerts[0]
	if a.State != "firing" || a.Severity != "critical" {
		t.Fatalf("expected firing critical alert, got %+v", a)
	}
	if a.Details.ExitCode == nil || *a.Details.ExitCode != 137 {
		t.Fatalf("expected exit_code 137, got %+v", a.Details.ExitCode)
	}
	if a.Details.OOMKilled == nil || !*a.Details.OOMKilled {
		t.Fatalf("expected oom_killed true, got %+v", a.Details.OOMKilled)
	}
	if a.Details.Restarts == nil || *a.Details.Restarts != 3 {
		t.Fatalf("expected restarts 3, got %+v", a.Details.Restarts)
	}
}

// 5. Crash loop cooldown (repeated restarts over 5m with 15m cooldown) -> 1 alert, subsequent suppressed until cooldown expires or recovery.
func TestMatrix05_CrashLoopCooldown(t *testing.T) {
	eng, clock, sink := newTestEngine(t, func(c *config.AlertsConfig) {
		c.RestartThreshold = 2
		c.DebounceDefault = 30 * time.Second
		c.Cooldown = 15 * time.Minute
	})

	eng.HandleNomadBootstrap(nomad.Snapshot{
		Index: 1,
		Jobs:  []nomad.JobInfo{{ID: "crasher", Type: "service", Status: "running"}},
	}, true)

	sendRestart := func(restarts uint64, ts int64) {
		eng.HandleNomadEvent(nomad.Event{
			Topic: "Allocation",
			Type:  "AllocationUpdated",
			Payload: nomad.EventPayload{
				Allocation: &nomad.Allocation{
					ID:            "alloc-crash",
					JobID:         "crasher",
					JobType:       "service",
					TaskGroup:     "app",
					NodeName:      "f2rpi40",
					DesiredStatus: "run",
					ClientStatus:  "running",
					TaskStates: map[string]*nomad.TaskState{
						"app": {
							State:    "pending",
							Restarts: restarts,
							Events: []*nomad.TaskEvent{{
								Type:           "Restarting",
								Time:           ts,
								DisplayMessage: "Task restarting in 10s",
							}},
						},
					},
				},
			},
		})
	}

	// Restart 1 -> below threshold
	sendRestart(1, 100)
	clock.Advance(40 * time.Second)
	if len(sink.alertList()) != 0 {
		t.Fatalf("expected 0 alerts below restart threshold")
	}

	// Restart 2 -> reaches threshold, fires after 30s debounce
	sendRestart(2, 200)
	clock.Advance(30 * time.Second)
	if alerts := sink.alertList(); len(alerts) != 1 || alerts[0].Severity != "warning" {
		t.Fatalf("expected 1 warning alert, got %+v", alerts)
	}

	// Repeated restarts over next 5m -> suppressed by 15m cooldown
	for i := uint64(3); i <= 7; i++ {
		clock.Advance(1 * time.Minute)
		sendRestart(i, int64(200+i*10))
	}
	clock.Advance(1 * time.Minute)
	if alerts := sink.alertList(); len(alerts) != 1 {
		t.Fatalf("expected subsequent crash-loop restarts suppressed during cooldown, got %d alerts", len(alerts))
	}

	// Advance past remaining 15m cooldown, then restart again -> fires 2nd alert
	clock.Advance(10 * time.Minute)
	sendRestart(8, 1000)
	clock.Advance(30 * time.Second)
	if alerts := sink.alertList(); len(alerts) != 2 {
		t.Fatalf("expected 2nd alert after cooldown expiry, got %d", len(alerts))
	}
}

// 6. Periodic batch job success (complete, exit 0) -> 0 alerts.
func TestMatrix06_PeriodicBatchSuccess(t *testing.T) {
	eng, clock, sink := newTestEngine(t, nil)

	eng.HandleNomadBootstrap(nomad.Snapshot{Index: 1}, true)

	eng.HandleNomadEvent(nomad.Event{
		Topic: "Job",
		Type:  "JobRegistered",
		Payload: nomad.EventPayload{
			Job: &nomad.Job{
				ID:       "backup/periodic-1700000000",
				ParentID: "backup",
				Type:     "batch",
				Status:   "dead",
			},
		},
	})

	eng.HandleNomadEvent(nomad.Event{
		Topic: "Allocation",
		Type:  "AllocationUpdated",
		Payload: nomad.EventPayload{
			Allocation: &nomad.Allocation{
				ID:            "batch-ok",
				JobID:         "backup/periodic-1700000000",
				JobType:       "batch",
				TaskGroup:     "backup",
				NodeName:      "f2rpi40",
				DesiredStatus: "stop",
				ClientStatus:  "complete",
				TaskStates: map[string]*nomad.TaskState{
					"backup": {
						State:  "dead",
						Failed: false,
						Events: []*nomad.TaskEvent{{
							Type:    "Terminated",
							Time:    100,
							Details: map[string]string{"exit_code": "0"},
						}},
					},
				},
			},
		},
	})

	clock.Advance(2 * time.Minute)

	if alerts := sink.alertList(); len(alerts) != 0 {
		t.Fatalf("expected 0 alerts for successful periodic batch job, got %+v", alerts)
	}
}

// 7. Periodic batch job failure (failed, exit 1) -> immediate alert.
func TestMatrix07_PeriodicBatchFailure(t *testing.T) {
	eng, _, sink := newTestEngine(t, nil)

	eng.HandleNomadBootstrap(nomad.Snapshot{Index: 1}, true)

	eng.HandleNomadEvent(nomad.Event{
		Topic: "Allocation",
		Type:  "AllocationUpdated",
		Payload: nomad.EventPayload{
			Allocation: &nomad.Allocation{
				ID:            "batch-fail",
				JobID:         "backup/periodic-1700000001",
				JobType:       "batch",
				TaskGroup:     "backup",
				NodeName:      "f2rpi40",
				DesiredStatus: "run",
				ClientStatus:  "failed",
				TaskStates: map[string]*nomad.TaskState{
					"backup": {
						State:  "dead",
						Failed: true,
						Events: []*nomad.TaskEvent{{
							Type:           "Terminated",
							Time:           100,
							DisplayMessage: "Exit Code 1",
							Details:        map[string]string{"exit_code": "1"},
						}},
					},
				},
			},
		},
	})

	alerts := sink.alertList()
	if len(alerts) != 1 || alerts[0].State != "firing" || alerts[0].Severity != "critical" {
		t.Fatalf("expected immediate critical alert for failed batch job, got %+v", alerts)
	}
	if alerts[0].Details.ExitCode == nil || *alerts[0].Details.ExitCode != 1 {
		t.Fatalf("expected exit_code 1, got %+v", alerts[0].Details.ExitCode)
	}
}

// 8. Node goes down then ready -> immediate critical alert, then resolved alert on return.
func TestMatrix08_NodeDownThenReady(t *testing.T) {
	eng, _, sink := newTestEngine(t, nil)

	eng.HandleNomadBootstrap(nomad.Snapshot{
		Index: 1,
		Nodes: []nomad.Node{{
			ID:                    "node-1",
			Name:                  "f2rpi40",
			Status:                "ready",
			SchedulingEligibility: "eligible",
		}},
	}, true)

	eng.HandleNomadEvent(nomad.Event{
		Topic: "Node",
		Type:  "NodeEvent",
		Payload: nomad.EventPayload{
			Node: &nomad.Node{
				ID:                    "node-1",
				Name:                  "f2rpi40",
				Status:                "down",
				SchedulingEligibility: "eligible",
			},
		},
	})

	alerts := sink.alertList()
	if len(alerts) != 1 || alerts[0].State != "firing" || alerts[0].Severity != "critical" || alerts[0].Fingerprint != "nomad:node:f2rpi40" {
		t.Fatalf("expected immediate critical node alert, got %+v", alerts)
	}

	eng.HandleNomadEvent(nomad.Event{
		Topic: "Node",
		Type:  "NodeEvent",
		Payload: nomad.EventPayload{
			Node: &nomad.Node{
				ID:                    "node-1",
				Name:                  "f2rpi40",
				Status:                "ready",
				SchedulingEligibility: "eligible",
			},
		},
	})

	alerts = sink.alertList()
	if len(alerts) != 2 || alerts[1].State != "resolved" {
		t.Fatalf("expected resolved node alert, got %+v", alerts)
	}
}

// 9. Clean service deregistration -> retained Consul check state cleared, 0 alerts.
func TestMatrix09_CleanServiceDeregistration(t *testing.T) {
	eng, clock, sink := newTestEngine(t, nil)

	eng.HandleConsulSnapshot([]consul.HealthCheck{{
		Node:        "orangepi4pro",
		ServiceID:   "ephemeral",
		ServiceName: "ephemeral",
		CheckID:     "service:ephemeral",
		Status:      "passing",
	}}, true)

	// Brief critical followed by clean deregistration before debounce expires.
	eng.HandleConsulSnapshot([]consul.HealthCheck{{
		Node:        "orangepi4pro",
		ServiceID:   "ephemeral",
		ServiceName: "ephemeral",
		CheckID:     "service:ephemeral",
		Status:      "critical",
	}}, false)

	clock.Advance(5 * time.Second)

	eng.HandleConsulSnapshot([]consul.HealthCheck{}, false)

	clock.Advance(1 * time.Minute)

	if len(sink.clearedCheck) != 1 || sink.clearedCheck[0] != "orangepi4pro/ephemeral/service:ephemeral" {
		t.Fatalf("expected cleared consul check state, got %v", sink.clearedCheck)
	}
	if alerts := sink.alertList(); len(alerts) != 0 {
		t.Fatalf("expected 0 alerts on clean deregistration, got %+v", alerts)
	}
}

// 10. Bootstrap with already-failed job (alert_on_startup: false) -> retained state published, 0 alerts.
func TestMatrix10_BootstrapAlreadyFailedNoAlert(t *testing.T) {
	eng, clock, sink := newTestEngine(t, func(c *config.AlertsConfig) {
		c.AlertOnStartup = false
	})

	eng.HandleNomadBootstrap(nomad.Snapshot{
		Index: 42,
		Jobs: []nomad.JobInfo{{
			ID:     "broken-svc",
			Name:   "broken-svc",
			Type:   "service",
			Status: "dead",
		}},
		Allocations: []nomad.Allocation{{
			ID:            "alloc-dead",
			JobID:         "broken-svc",
			JobType:       "service",
			TaskGroup:     "app",
			NodeName:      "f2rpi40",
			DesiredStatus: "run",
			ClientStatus:  "failed",
			TaskStates: map[string]*nomad.TaskState{
				"app": {
					State:    "dead",
					Failed:   true,
					Restarts: 5,
					Events: []*nomad.TaskEvent{{
						Type:           "Terminated",
						Time:           500,
						DisplayMessage: "OOM Killed",
						Details:        map[string]string{"oom_killed": "true", "exit_code": "137"},
					}},
				},
			},
		}},
		Nodes: []nomad.Node{{
			ID:     "n1",
			Name:   "f2rpi40",
			Status: "down",
		}},
	}, true)

	clock.Advance(5 * time.Minute)

	if len(sink.jobStates) != 1 || sink.jobStates[0].FailedAllocs != 1 || sink.jobStates[0].Status != "dead" {
		t.Fatalf("expected retained job state published, got %+v", sink.jobStates)
	}
	if len(sink.nodeStates) != 1 || sink.nodeStates[0].Status != "down" {
		t.Fatalf("expected retained node state published, got %+v", sink.nodeStates)
	}
	if alerts := sink.alertList(); len(alerts) != 0 {
		t.Fatalf("expected 0 alerts on startup when alert_on_startup=false, got %+v", alerts)
	}
}

func TestSeverityEscalationDuringCooldown(t *testing.T) {
	eng, clock, sink := newTestEngine(t, func(c *config.AlertsConfig) {
		c.EscalateDuringCooldown = true
		c.DebounceDefault = 30 * time.Second
		c.DebounceWarning = 30 * time.Second
		c.Cooldown = 15 * time.Minute
	})

	eng.HandleConsulSnapshot([]consul.HealthCheck{{
		Node:        "n1",
		ServiceID:   "svc",
		ServiceName: "svc",
		CheckID:     "service:svc",
		Status:      "warning",
		Output:      "slow",
	}}, false)
	clock.Advance(30 * time.Second)

	if alerts := sink.alertList(); len(alerts) != 1 || alerts[0].Severity != "warning" {
		t.Fatalf("expected warning alert, got %+v", alerts)
	}

	// Escalate to critical within cooldown -> fires after critical debounce
	eng.HandleConsulSnapshot([]consul.HealthCheck{{
		Node:        "n1",
		ServiceID:   "svc",
		ServiceName: "svc",
		CheckID:     "service:svc",
		Status:      "critical",
		Output:      "down",
	}}, false)
	clock.Advance(30 * time.Second)

	if alerts := sink.alertList(); len(alerts) != 2 || alerts[1].Severity != "critical" {
		t.Fatalf("expected escalated critical alert during cooldown, got %+v", alerts)
	}
}

func TestIgnorePatternsAndDeploymentAlertsAndResync(t *testing.T) {
	eng, _, sink := newTestEngine(t, func(c *config.AlertsConfig) {
		c.IgnoreJobs = []string{"canary-*"}
		c.EmitRawEvents = true
	})

	// serfHealth ignored by default
	eng.HandleConsulSnapshot([]consul.HealthCheck{{
		Node:    "n1",
		CheckID: "serfHealth",
		Status:  "critical",
	}}, false)

	// canary-* ignored
	eng.HandleNomadEvent(nomad.Event{
		Topic: "Deployment",
		Type:  "DeploymentStatusUpdate",
		Payload: nomad.EventPayload{
			Deployment: &nomad.Deployment{
				ID:     "dep-ignored",
				JobID:  "canary-app",
				Status: "failed",
			},
		},
	})

	if alerts := sink.alertList(); len(alerts) != 0 {
		t.Fatalf("expected ignored check/job to emit 0 alerts, got %+v", alerts)
	}
	if len(sink.rawEvents) != 1 {
		t.Fatalf("expected 1 raw event emitted, got %d", len(sink.rawEvents))
	}

	// Real deployment failure -> immediate alert, then successful -> resolved
	eng.HandleNomadEvent(nomad.Event{
		Topic: "Deployment",
		Type:  "DeploymentStatusUpdate",
		Payload: nomad.EventPayload{
			Deployment: &nomad.Deployment{
				ID:                "dep-real",
				JobID:             "prod-app",
				Status:            "failed",
				StatusDescription: "health check failed",
			},
		},
	})
	eng.HandleNomadEvent(nomad.Event{
		Topic: "Deployment",
		Type:  "DeploymentStatusUpdate",
		Payload: nomad.EventPayload{
			Deployment: &nomad.Deployment{
				ID:     "dep-real",
				JobID:  "prod-app",
				Status: "successful",
			},
		},
	})

	alerts := sink.alertList()
	if len(alerts) != 2 || alerts[0].State != "firing" || alerts[1].State != "resolved" {
		t.Fatalf("expected firing + resolved deployment alerts, got %+v", alerts)
	}

	prevChecks := len(sink.checkStates)
	eng.ResyncState()
	if len(sink.checkStates) != prevChecks+1 {
		t.Fatalf("expected ResyncState to re-publish check states")
	}
}

func TestPruneTerminalAllocs(t *testing.T) {
	eng, clock, _ := newTestEngine(t, func(c *config.AlertsConfig) {
		c.PruneAfter = 1 * time.Hour
	})

	eng.HandleNomadBootstrap(nomad.Snapshot{
		Index: 1,
		Jobs:  []nomad.JobInfo{{ID: "j1", Type: "service", Status: "running"}},
		Allocations: []nomad.Allocation{
			{ID: "old-complete", JobID: "j1", TaskGroup: "app", DesiredStatus: "stop", ClientStatus: "complete"},
			{ID: "active-run", JobID: "j1", TaskGroup: "app", DesiredStatus: "run", ClientStatus: "running"},
		},
	}, true)

	clock.Advance(2 * time.Hour)
	eng.Prune()

	eng.mu.Lock()
	_, hasOld := eng.allocs["old-complete"]
	_, hasActive := eng.allocs["active-run"]
	eng.mu.Unlock()

	if hasOld {
		t.Fatalf("expected old terminal allocation to be pruned")
	}
	if !hasActive {
		t.Fatalf("expected active allocation to remain after prune")
	}
}

