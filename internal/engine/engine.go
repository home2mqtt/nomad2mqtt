package engine

import (
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"nomad2mqtt/internal/config"
	"nomad2mqtt/internal/consul"
	"nomad2mqtt/internal/nomad"
)

type checkKey struct {
	Node      string
	ServiceID string
	CheckID   string
}

type taskKey struct {
	AllocID string
	Task    string
}

type taskMarker struct {
	Restarts      uint64
	LastEventTime int64
	LastOOMTime   int64
}

type trackedAlloc struct {
	Alloc      nomad.Allocation
	TerminalAt time.Time
}

type alertCandidate struct {
	Fingerprint string
	Severity    string
	Source      string
	Kind        string
	Entity      string
	Summary     string
	Details     AlertDetails
}

type pendingDebounce struct {
	Token     uint64
	Timer     Timer
	Deadline  time.Time
	StartedAt time.Time
	Candidate alertCandidate
}

type activeIncident struct {
	Severity      string
	StartedAt     time.Time
	CooldownUntil time.Time
	LastCandidate alertCandidate
}

// Engine tracks Nomad and Consul cluster state and synthesizes debounced alerts.
type Engine struct {
	cfg    config.AlertsConfig
	clock  Clock
	sink   Sink
	logger *slog.Logger

	mu              sync.Mutex
	jobs            map[string]nomad.JobInfo
	nodes           map[string]nomad.Node
	allocs          map[string]trackedAlloc
	checks          map[checkKey]consul.HealthCheck
	lastJobStates   map[string]JobState
	lastNodeStates  map[string]NodeState
	lastCheckStates map[checkKey]ConsulCheckState
	taskMarkers     map[taskKey]taskMarker
	pending         map[string]*pendingDebounce
	active          map[string]*activeIncident
	nextToken       uint64
	closed          bool
}

// New creates a new Engine using the provided config, clock, sink, and logger.
func New(cfg config.AlertsConfig, clock Clock, sink Sink, logger *slog.Logger) *Engine {
	if clock == nil {
		clock = RealClock{}
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Engine{
		cfg:             cfg,
		clock:           clock,
		sink:            sink,
		logger:          logger,
		jobs:            make(map[string]nomad.JobInfo),
		nodes:           make(map[string]nomad.Node),
		allocs:          make(map[string]trackedAlloc),
		checks:          make(map[checkKey]consul.HealthCheck),
		lastJobStates:   make(map[string]JobState),
		lastNodeStates:  make(map[string]NodeState),
		lastCheckStates: make(map[checkKey]ConsulCheckState),
		taskMarkers:     make(map[taskKey]taskMarker),
		pending:         make(map[string]*pendingDebounce),
		active:          make(map[string]*activeIncident),
	}
}

// Close cancels all pending debounce timers.
func (e *Engine) Close() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.closed = true
	for fp, p := range e.pending {
		if p.Timer != nil {
			p.Timer.Stop()
		}
		delete(e.pending, fp)
	}
}

// Status returns current tracked entity and alert counts.
func (e *Engine) Status() StatusSnapshot {
	e.mu.Lock()
	defer e.mu.Unlock()
	return StatusSnapshot{
		TrackedJobs:      len(e.jobs),
		TrackedNodes:     len(e.nodes),
		ActiveAlerts:     len(e.active),
		PendingDebounces: len(e.pending),
	}
}

// ResyncState re-publishes all retained state payloads (e.g., on MQTT reconnect).
func (e *Engine) ResyncState() {
	e.mu.Lock()
	var actions []func()
	for _, st := range e.lastJobStates {
		state := st
		actions = append(actions, func() { e.sink.PublishJobState(state) })
	}
	for _, st := range e.lastNodeStates {
		state := st
		actions = append(actions, func() { e.sink.PublishNodeState(state) })
	}
	for _, st := range e.lastCheckStates {
		state := st
		actions = append(actions, func() { e.sink.PublishConsulCheckState(state) })
	}
	e.mu.Unlock()

	runActions(actions)
}

// Prune removes terminal allocations older than cfg.PruneAfter.
func (e *Engine) Prune() {
	if e.cfg.PruneAfter <= 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	cutoff := e.clock.Now().Add(-e.cfg.PruneAfter)
	for id, ta := range e.allocs {
		if ta.TerminalAt.IsZero() || ta.TerminalAt.After(cutoff) {
			continue
		}
		fp := allocFingerprint(ta.Alloc.JobID, ta.Alloc.TaskGroup)
		if _, hasPending := e.pending[fp]; hasPending {
			continue
		}
		delete(e.allocs, id)
		for tk := range e.taskMarkers {
			if tk.AllocID == id {
				delete(e.taskMarkers, tk)
			}
		}
	}
}

// HandleNomadBootstrap ingests a full Nomad snapshot, publishes retained state,
// and optionally evaluates alerts.
func (e *Engine) HandleNomadBootstrap(snap nomad.Snapshot, initial bool) {
	e.mu.Lock()
	now := e.clock.Now()
	var actions []func()

	seenNodes := make(map[string]struct{}, len(snap.Nodes))
	for _, n := range snap.Nodes {
		seenNodes[n.ID] = struct{}{}
		e.nodes[n.ID] = n
		e.syncNodeStateLocked(n, now, &actions)
	}
	if !initial {
		for id, old := range e.nodes {
			if _, ok := seenNodes[id]; !ok {
				delete(e.nodes, id)
				if _, ok := e.lastNodeStates[old.Name]; ok {
					delete(e.lastNodeStates, old.Name)
					name := old.Name
					actions = append(actions, func() { e.sink.ClearNodeState(name) })
				}
				e.clearSilentLocked("nomad:node:" + old.Name)
			}
		}
	}

	seenJobs := make(map[string]struct{}, len(snap.Jobs))
	for _, j := range snap.Jobs {
		seenJobs[j.ID] = struct{}{}
		e.jobs[j.ID] = j
	}
	if !initial {
		for id := range e.jobs {
			if _, ok := seenJobs[id]; !ok {
				delete(e.jobs, id)
				if _, ok := e.lastJobStates[id]; ok {
					delete(e.lastJobStates, id)
					jobID := id
					actions = append(actions, func() { e.sink.ClearJobState(jobID) })
				}
				e.clearJobAlertsSilentLocked(id)
			}
		}
	}

	seenAllocs := make(map[string]struct{}, len(snap.Allocations))
	for _, a := range snap.Allocations {
		seenAllocs[a.ID] = struct{}{}
		e.upsertAllocLocked(a, now)
	}
	if !initial {
		for id := range e.allocs {
			if _, ok := seenAllocs[id]; !ok {
				delete(e.allocs, id)
				for tk := range e.taskMarkers {
					if tk.AllocID == id {
						delete(e.taskMarkers, tk)
					}
				}
			}
		}
	}

	for _, j := range e.jobs {
		e.syncJobStateLocked(j, now, &actions)
	}

	evaluate := !initial || e.cfg.AlertOnStartup
	if initial && !evaluate {
		for _, a := range snap.Allocations {
			e.recordAllocBaselineLocked(a)
		}
	} else if evaluate {
		for _, n := range snap.Nodes {
			e.evaluateNodeLocked(n, now, &actions)
		}
		for _, j := range snap.Jobs {
			e.evaluateJobLocked(j, now, &actions)
		}
		for _, a := range snap.Allocations {
			e.evaluateAllocLocked(a, now, &actions)
		}
	}

	e.mu.Unlock()
	runActions(actions)
}

// HandleNomadEvent processes a single Nomad event stream item.
func (e *Engine) HandleNomadEvent(ev nomad.Event) {
	e.mu.Lock()
	now := e.clock.Now()
	var actions []func()

	if e.cfg.EmitRawEvents {
		raw := RawEvent{
			Source:    "nomad",
			Topic:     ev.Topic,
			Type:      ev.Type,
			Entity:    rawEntityForEvent(ev),
			Index:     ev.Index,
			Timestamp: now,
			Payload:   ev.Payload,
		}
		actions = append(actions, func() { e.sink.PublishRawEvent(raw) })
	}

	switch ev.Topic {
	case "Node":
		if ev.Payload.Node != nil {
			n := *ev.Payload.Node
			if ev.Type == "NodeDeregistration" {
				delete(e.nodes, n.ID)
				if _, ok := e.lastNodeStates[n.Name]; ok {
					delete(e.lastNodeStates, n.Name)
					name := n.Name
					actions = append(actions, func() { e.sink.ClearNodeState(name) })
				}
				e.clearSilentLocked("nomad:node:" + n.Name)
			} else {
				e.nodes[n.ID] = n
				e.syncNodeStateLocked(n, now, &actions)
				e.evaluateNodeLocked(n, now, &actions)
			}
		}

	case "Deployment":
		if ev.Payload.Deployment != nil {
			e.evaluateDeploymentLocked(*ev.Payload.Deployment, now, &actions)
		}

	case "Job":
		if ev.Payload.Job != nil {
			j := ev.Payload.Job.ToJobInfo()
			if ev.Type == "JobDeregistered" || ev.Type == "JobBatchDeregistered" {
				delete(e.jobs, j.ID)
				if _, ok := e.lastJobStates[j.ID]; ok {
					delete(e.lastJobStates, j.ID)
					jobID := j.ID
					actions = append(actions, func() { e.sink.ClearJobState(jobID) })
				}
				e.clearJobAlertsSilentLocked(j.ID)
			} else {
				e.jobs[j.ID] = j
				e.syncJobStateLocked(j, now, &actions)
				e.evaluateJobLocked(j, now, &actions)
			}
		}

	case "Allocation":
		if ev.Payload.Allocation != nil {
			a := *ev.Payload.Allocation
			e.upsertAllocLocked(a, now)
			if j, ok := e.jobs[a.JobID]; ok {
				e.syncJobStateLocked(j, now, &actions)
			} else if a.Job != nil {
				ji := a.Job.ToJobInfo()
				e.jobs[ji.ID] = ji
				e.syncJobStateLocked(ji, now, &actions)
			}
			e.evaluateAllocLocked(a, now, &actions)
		}
	}

	e.mu.Unlock()
	runActions(actions)
}

// HandleConsulSnapshot diffs a Consul /v1/health/state/any snapshot against stored checks.
func (e *Engine) HandleConsulSnapshot(checks []consul.HealthCheck, initial bool) {
	e.mu.Lock()
	now := e.clock.Now()
	var actions []func()

	seen := make(map[checkKey]consul.HealthCheck, len(checks))
	for _, c := range checks {
		k := checkKey{Node: c.Node, ServiceID: c.ServiceID, CheckID: c.CheckID}
		seen[k] = c
	}

	// Detect disappeared checks (clean deregistration) before evaluating new ones.
	for k, old := range e.checks {
		if _, ok := seen[k]; !ok {
			delete(e.checks, k)
			delete(e.lastCheckStates, k)
			svcLabel := consulServiceLabel(old)
			node, checkID := old.Node, old.CheckID
			actions = append(actions, func() {
				e.sink.ClearConsulCheckState(node, svcLabel, checkID)
			})
			e.clearSilentLocked(consulFingerprint(old.Node, svcLabel, old.CheckID))
		}
	}

	evaluate := !initial || e.cfg.AlertOnStartup
	for k, c := range seen {
		e.checks[k] = c
		svcLabel := consulServiceLabel(c)
		st := ConsulCheckState{
			Node:      c.Node,
			Service:   svcLabel,
			CheckID:   c.CheckID,
			Status:    c.Status,
			Output:    c.Output,
			UpdatedAt: now,
		}
		if prev, ok := e.lastCheckStates[k]; !ok || !prev.equalIgnoringTime(st) {
			e.lastCheckStates[k] = st
			state := st
			actions = append(actions, func() { e.sink.PublishConsulCheckState(state) })
		}

		if !evaluate {
			continue
		}
		if e.isConsulCheckIgnored(c, svcLabel) {
			continue
		}

		fp := consulFingerprint(c.Node, svcLabel, c.CheckID)
		entity := svcLabel
		if entity == "_node" {
			entity = c.Node
		}

		switch c.Status {
		case "critical":
			cand := alertCandidate{
				Fingerprint: fp,
				Severity:    "critical",
				Source:      "consul",
				Kind:        "check",
				Entity:      entity,
				Summary:     fmt.Sprintf("Consul check %s on %s is critical: %s", c.CheckID, c.Node, strings.TrimSpace(c.Output)),
				Details: AlertDetails{
					Node:    c.Node,
					Service: svcLabel,
					CheckID: c.CheckID,
					Output:  strings.TrimSpace(c.Output),
					Message: strings.TrimSpace(c.Output),
				},
			}
			e.markUnhealthyLocked(fp, "critical", e.cfg.DebounceDefault, cand, now, &actions)
		case "warning":
			cand := alertCandidate{
				Fingerprint: fp,
				Severity:    "warning",
				Source:      "consul",
				Kind:        "check",
				Entity:      entity,
				Summary:     fmt.Sprintf("Consul check %s on %s is warning: %s", c.CheckID, c.Node, strings.TrimSpace(c.Output)),
				Details: AlertDetails{
					Node:    c.Node,
					Service: svcLabel,
					CheckID: c.CheckID,
					Output:  strings.TrimSpace(c.Output),
					Message: strings.TrimSpace(c.Output),
				},
			}
			e.markUnhealthyLocked(fp, "warning", e.cfg.DebounceWarning, cand, now, &actions)
		case "passing":
			e.markHealthyLocked(fp, now, &actions)
		}
	}

	e.mu.Unlock()
	runActions(actions)
}

func (e *Engine) upsertAllocLocked(a nomad.Allocation, now time.Time) {
	var termAt time.Time
	if a.ClientStatus == "complete" || a.ClientStatus == "failed" || a.ClientStatus == "lost" {
		if prev, ok := e.allocs[a.ID]; ok && !prev.TerminalAt.IsZero() {
			termAt = prev.TerminalAt
		} else {
			termAt = now
		}
	}
	e.allocs[a.ID] = trackedAlloc{Alloc: a, TerminalAt: termAt}
}

func (e *Engine) syncNodeStateLocked(n nomad.Node, now time.Time, actions *[]func()) {
	st := NodeState{
		NodeID:      n.ID,
		Name:        n.Name,
		Status:      n.Status,
		Eligibility: n.SchedulingEligibility,
		Drain:       n.IsDraining(),
		UpdatedAt:   now,
	}
	if prev, ok := e.lastNodeStates[n.Name]; !ok || !prev.equalIgnoringTime(st) {
		e.lastNodeStates[n.Name] = st
		*actions = append(*actions, func() { e.sink.PublishNodeState(st) })
	}
}

func (e *Engine) syncJobStateLocked(j nomad.JobInfo, now time.Time, actions *[]func()) {
	desired := 0
	running := 0
	failed := 0
	for _, ta := range e.allocs {
		a := ta.Alloc
		if a.JobID != j.ID {
			continue
		}
		if a.DesiredStatus == "run" {
			desired++
			if a.ClientStatus == "running" {
				running++
			}
		}
		if a.ClientStatus == "failed" || a.ClientStatus == "lost" {
			failed++
		}
	}
	if desired == 0 && !j.Stop && j.DesiredCount > 0 && !isBatchType(j.Type, j.Periodic) {
		desired = j.DesiredCount
	}

	st := JobState{
		JobID:         j.ID,
		Type:          j.Type,
		Status:        j.Status,
		DesiredAllocs: desired,
		RunningAllocs: running,
		FailedAllocs:  failed,
		UpdatedAt:     now,
	}
	if prev, ok := e.lastJobStates[j.ID]; !ok || !prev.equalIgnoringTime(st) {
		e.lastJobStates[j.ID] = st
		*actions = append(*actions, func() { e.sink.PublishJobState(st) })
	}
}

func (e *Engine) evaluateNodeLocked(n nomad.Node, now time.Time, actions *[]func()) {
	if matchAny(e.cfg.IgnoreNodes, n.Name, n.ID) {
		return
	}
	fp := "nomad:node:" + n.Name
	switch {
	case n.Status == "down":
		cand := alertCandidate{
			Fingerprint: fp,
			Severity:    "critical",
			Source:      "nomad",
			Kind:        "node",
			Entity:      n.Name,
			Summary:     fmt.Sprintf("Nomad node %s is down", n.Name),
			Details: AlertDetails{
				Node:    n.Name,
				Message: "node status is down",
			},
		}
		e.markUnhealthyLocked(fp, "critical", e.cfg.DebounceHardFailure, cand, now, actions)
	case e.cfg.AlertNodeIneligible && (n.SchedulingEligibility == "ineligible" || n.IsDraining()):
		reason := "ineligible"
		if n.IsDraining() {
			reason = "draining"
		}
		cand := alertCandidate{
			Fingerprint: fp,
			Severity:    "warning",
			Source:      "nomad",
			Kind:        "node",
			Entity:      n.Name,
			Summary:     fmt.Sprintf("Nomad node %s is %s", n.Name, reason),
			Details: AlertDetails{
				Node:    n.Name,
				Message: fmt.Sprintf("node is %s", reason),
			},
		}
		e.markUnhealthyLocked(fp, "warning", e.cfg.DebounceHardFailure, cand, now, actions)
	case n.Status == "ready":
		e.markHealthyLocked(fp, now, actions)
	}
}

func (e *Engine) evaluateDeploymentLocked(d nomad.Deployment, now time.Time, actions *[]func()) {
	if matchAny(e.cfg.IgnoreJobs, d.JobID) {
		return
	}
	fp := "nomad:deployment:" + d.JobID
	switch d.Status {
	case "failed", "cancelled":
		msg := d.StatusDescription
		if msg == "" {
			msg = "deployment " + d.Status
		}
		cand := alertCandidate{
			Fingerprint: fp,
			Severity:    "critical",
			Source:      "nomad",
			Kind:        "deployment",
			Entity:      d.JobID,
			Summary:     fmt.Sprintf("Nomad deployment %s for job %s: %s", d.Status, d.JobID, msg),
			Details: AlertDetails{
				JobID:        d.JobID,
				DeploymentID: d.ID,
				Message:      msg,
			},
		}
		e.markUnhealthyLocked(fp, "critical", e.cfg.DebounceHardFailure, cand, now, actions)
	case "successful":
		e.markHealthyLocked(fp, now, actions)
	}
}

func (e *Engine) evaluateJobLocked(j nomad.JobInfo, now time.Time, actions *[]func()) {
	if matchAny(e.cfg.IgnoreJobs, j.ID, j.ParentID, j.Name) {
		return
	}
	fp := "nomad:job:" + j.ID
	if j.Stop {
		e.clearJobAlertsSilentLocked(j.ID)
		return
	}
	if isBatchType(j.Type, j.Periodic) {
		return
	}
	switch j.Status {
	case "running":
		e.markHealthyLocked(fp, now, actions)
	case "pending", "dead":
		cand := alertCandidate{
			Fingerprint: fp,
			Severity:    "critical",
			Source:      "nomad",
			Kind:        "job",
			Entity:      j.ID,
			Summary:     fmt.Sprintf("Nomad %s job %s is %s", j.Type, j.ID, j.Status),
			Details: AlertDetails{
				JobID:   j.ID,
				JobType: j.Type,
				Message: fmt.Sprintf("job status is %s", j.Status),
			},
		}
		e.markUnhealthyLocked(fp, "critical", e.cfg.DebounceDefault, cand, now, actions)
	}
}

func (e *Engine) evaluateAllocLocked(a nomad.Allocation, now time.Time, actions *[]func()) {
	jobInfo, hasJob := e.jobs[a.JobID]
	parentID := ""
	if hasJob {
		parentID = jobInfo.ParentID
	} else if a.Job != nil {
		parentID = a.Job.ParentID
	}

	if matchAny(e.cfg.IgnoreJobs, a.JobID, parentID) || matchAny(e.cfg.IgnoreNodes, a.NodeName, a.NodeID) {
		return
	}

	if hasJob && jobInfo.Stop {
		e.clearSilentLocked(allocFingerprint(a.JobID, a.TaskGroup))
		return
	}

	jobType := a.EffectiveJobType()
	if jobType == "" && hasJob {
		jobType = jobInfo.Type
	}
	periodic := a.IsPeriodic() || (hasJob && jobInfo.Periodic)
	batch := isBatchType(jobType, periodic)
	fp := allocFingerprint(a.JobID, a.TaskGroup)

	// Intentional stop/evict during deploy or job stop must not alert.
	if a.DesiredStatus == "stop" || a.DesiredStatus == "evict" {
		if !batch && e.isServiceGroupHealthyLocked(a.JobID, a.TaskGroup) {
			e.markHealthyLocked(fp, now, actions)
		}
		return
	}

	// Check for any newly observed OOMKilled event first (0s debounce).
	if taskName, ts, ev, isNew := e.findNewOOMEventLocked(a); isNew {
		cand := buildAllocCandidate(fp, "critical", a, jobType, taskName, ts, ev, true)
		e.markUnhealthyLocked(fp, "critical", e.cfg.DebounceHardFailure, cand, now, actions)
		e.recordAllocBaselineLocked(a)
		return
	}

	if batch {
		failedTask, failedTS, failedEv := findFailedBatchTask(a)
		if a.ClientStatus == "failed" || a.ClientStatus == "lost" || failedTask != "" {
			cand := buildAllocCandidate(fp, "critical", a, jobType, failedTask, failedTS, failedEv, false)
			e.markUnhealthyLocked(fp, "critical", e.cfg.DebounceHardFailure, cand, now, actions)
		} else if a.ClientStatus == "complete" {
			e.markHealthyLocked(fp, now, actions)
		}
		e.recordAllocBaselineLocked(a)
		return
	}

	// Service / system jobs:
	if a.ClientStatus == "failed" || a.ClientStatus == "lost" {
		if !e.hasHealthyActiveAllocLocked(a.JobID, a.TaskGroup) {
			taskName, ts, ev := extractFailureContext(a)
			cand := buildAllocCandidate(fp, "critical", a, jobType, taskName, ts, ev, false)
			e.markUnhealthyLocked(fp, "critical", e.cfg.DebounceDefault, cand, now, actions)
		}
		e.recordAllocBaselineLocked(a)
		return
	}

	if taskName, ts, ev, sev, trigger := e.findRestartTriggerLocked(a); trigger {
		cand := buildAllocCandidate(fp, sev, a, jobType, taskName, ts, ev, false)
		e.markUnhealthyLocked(fp, sev, e.cfg.DebounceDefault, cand, now, actions)
		e.recordAllocBaselineLocked(a)
		return
	}

	e.recordAllocBaselineLocked(a)
	if e.isServiceGroupHealthyLocked(a.JobID, a.TaskGroup) {
		e.markHealthyLocked(fp, now, actions)
	}
}

func (e *Engine) findNewOOMEventLocked(a nomad.Allocation) (string, *nomad.TaskState, *nomad.TaskEvent, bool) {
	for taskName, ts := range a.TaskStates {
		if ts == nil {
			continue
		}
		marker := e.taskMarkers[taskKey{AllocID: a.ID, Task: taskName}]
		for i := len(ts.Events) - 1; i >= 0; i-- {
			ev := ts.Events[i]
			if ev == nil || !ev.IsOOMKilled() {
				continue
			}
			if ev.Time > marker.LastOOMTime || (ev.Time == 0 && marker.LastOOMTime == 0 && len(ts.Events) > 0 && marker.LastEventTime == 0) {
				return taskName, ts, ev, true
			}
		}
	}
	return "", nil, nil, false
}

func (e *Engine) findRestartTriggerLocked(a nomad.Allocation) (string, *nomad.TaskState, *nomad.TaskEvent, string, bool) {
	threshold := uint64(e.cfg.RestartThreshold)
	var bestTask string
	var bestTS *nomad.TaskState
	var bestEv *nomad.TaskEvent
	bestSev := ""

	for taskName, ts := range a.TaskStates {
		if ts == nil || ts.Restarts < threshold {
			continue
		}
		marker := e.taskMarkers[taskKey{AllocID: a.ID, Task: taskName}]
		latestEv := latestFailureOrAnyEvent(ts)
		var latestTime int64
		if latestEv != nil {
			latestTime = latestEv.Time
		}

		restartsIncreased := ts.Restarts > marker.Restarts
		newFailureEvent := latestEv != nil && (latestTime > marker.LastEventTime || marker.LastEventTime == 0) && isFailureEventType(latestEv.Type)
		if !restartsIncreased && !newFailureEvent && !ts.Failed {
			continue
		}

		sev := "warning"
		if ts.Failed || (latestEv != nil && isHardTaskFailureType(latestEv.Type)) {
			sev = "critical"
		}
		if severityRank(sev) > severityRank(bestSev) {
			bestTask = taskName
			bestTS = ts
			bestEv = latestEv
			bestSev = sev
		}
	}

	if bestTask == "" {
		return "", nil, nil, "", false
	}
	return bestTask, bestTS, bestEv, bestSev, true
}

func (e *Engine) recordAllocBaselineLocked(a nomad.Allocation) {
	for taskName, ts := range a.TaskStates {
		if ts == nil {
			continue
		}
		k := taskKey{AllocID: a.ID, Task: taskName}
		m := e.taskMarkers[k]
		if ts.Restarts > m.Restarts {
			m.Restarts = ts.Restarts
		}
		for _, ev := range ts.Events {
			if ev == nil {
				continue
			}
			if ev.Time > m.LastEventTime {
				m.LastEventTime = ev.Time
			} else if ev.Time == 0 && m.LastEventTime == 0 {
				m.LastEventTime = 1
			}
			if ev.IsOOMKilled() {
				if ev.Time > m.LastOOMTime {
					m.LastOOMTime = ev.Time
				} else if ev.Time == 0 && m.LastOOMTime == 0 {
					m.LastOOMTime = 1
				}
			}
		}
		e.taskMarkers[k] = m
	}
}

func (e *Engine) hasHealthyActiveAllocLocked(jobID, group string) bool {
	threshold := uint64(e.cfg.RestartThreshold)
	for _, ta := range e.allocs {
		a := ta.Alloc
		if a.JobID != jobID || a.TaskGroup != group || a.DesiredStatus != "run" {
			continue
		}
		if isAllocHealthy(a, threshold) {
			return true
		}
	}
	return false
}

func (e *Engine) isServiceGroupHealthyLocked(jobID, group string) bool {
	threshold := uint64(e.cfg.RestartThreshold)
	hasHealthy := false
	for _, ta := range e.allocs {
		a := ta.Alloc
		if a.JobID != jobID || a.TaskGroup != group || a.DesiredStatus != "run" {
			continue
		}
		if a.ClientStatus == "failed" || a.ClientStatus == "lost" {
			return false
		}
		for _, ts := range a.TaskStates {
			if ts != nil && (ts.Failed || ts.Restarts >= threshold) {
				return false
			}
		}
		if isAllocHealthy(a, threshold) {
			hasHealthy = true
		}
	}
	return hasHealthy
}

func (e *Engine) markUnhealthyLocked(fp, severity string, debounce time.Duration, cand alertCandidate, now time.Time, actions *[]func()) {
	if inc, ok := e.active[fp]; ok {
		inc.LastCandidate = cand
		escalate := e.cfg.EscalateDuringCooldown && severityRank(severity) > severityRank(inc.Severity)
		cooldownExpired := !now.Before(inc.CooldownUntil)
		if !escalate && !cooldownExpired {
			return
		}
		if debounce <= 0 {
			e.cancelPendingLocked(fp)
			e.fireIncidentLocked(fp, inc.StartedAt, cand, now, actions)
			return
		}
		e.scheduleDebounceLocked(fp, inc.StartedAt, severity, debounce, cand, now)
		return
	}

	if debounce <= 0 {
		startedAt := now
		if p, ok := e.pending[fp]; ok {
			startedAt = p.StartedAt
			e.cancelPendingLocked(fp)
		}
		e.fireIncidentLocked(fp, startedAt, cand, now, actions)
		return
	}

	e.scheduleDebounceLocked(fp, now, severity, debounce, cand, now)
}

func (e *Engine) scheduleDebounceLocked(fp string, startedAt time.Time, severity string, debounce time.Duration, cand alertCandidate, now time.Time) {
	newDeadline := now.Add(debounce)
	if existing, ok := e.pending[fp]; ok {
		// Preserve the higher severity and earliest start timestamp; never extend an existing deadline.
		if severityRank(existing.Candidate.Severity) > severityRank(severity) {
			cand.Severity = existing.Candidate.Severity
		}
		existing.Candidate = cand
		if !newDeadline.Before(existing.Deadline) {
			return
		}
		if existing.Timer != nil {
			existing.Timer.Stop()
		}
		startedAt = existing.StartedAt
	}

	e.nextToken++
	tok := e.nextToken
	p := &pendingDebounce{
		Token:     tok,
		Deadline:  newDeadline,
		StartedAt: startedAt,
		Candidate: cand,
	}
	p.Timer = e.clock.AfterFunc(debounce, func() {
		e.onDebounceFired(fp, tok)
	})
	e.pending[fp] = p
}

func (e *Engine) onDebounceFired(fp string, token uint64) {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	p, ok := e.pending[fp]
	if !ok || p.Token != token {
		e.mu.Unlock()
		return
	}
	delete(e.pending, fp)
	now := e.clock.Now()
	startedAt := p.StartedAt
	if inc, exists := e.active[fp]; exists {
		startedAt = inc.StartedAt
	}
	var actions []func()
	e.fireIncidentLocked(fp, startedAt, p.Candidate, now, &actions)
	e.mu.Unlock()

	runActions(actions)
}

func (e *Engine) fireIncidentLocked(fp string, startedAt time.Time, cand alertCandidate, now time.Time, actions *[]func()) {
	e.active[fp] = &activeIncident{
		Severity:      cand.Severity,
		StartedAt:     startedAt,
		CooldownUntil: now.Add(e.cfg.Cooldown),
		LastCandidate: cand,
	}
	alert := Alert{
		ID:          newAlertID(),
		Fingerprint: fp,
		State:       "firing",
		Severity:    cand.Severity,
		Source:      cand.Source,
		Kind:        cand.Kind,
		Entity:      cand.Entity,
		Summary:     cand.Summary,
		Details:     cand.Details,
		StartedAt:   startedAt,
		EmittedAt:   now,
	}
	*actions = append(*actions, func() { e.sink.PublishAlert(alert) })
}

func (e *Engine) markHealthyLocked(fp string, now time.Time, actions *[]func()) {
	e.cancelPendingLocked(fp)
	inc, ok := e.active[fp]
	if !ok {
		return
	}
	delete(e.active, fp)
	if !e.cfg.EmitResolved {
		return
	}
	resolvedAt := now
	cand := inc.LastCandidate
	alert := Alert{
		ID:          newAlertID(),
		Fingerprint: fp,
		State:       "resolved",
		Severity:    inc.Severity,
		Source:      cand.Source,
		Kind:        cand.Kind,
		Entity:      cand.Entity,
		Summary:     fmt.Sprintf("%s recovered after %s", cand.Entity, now.Sub(inc.StartedAt).Round(time.Second)),
		Details:     cand.Details,
		StartedAt:   inc.StartedAt,
		EmittedAt:   now,
		ResolvedAt:  &resolvedAt,
	}
	*actions = append(*actions, func() { e.sink.PublishAlert(alert) })
}

func (e *Engine) clearSilentLocked(fp string) {
	e.cancelPendingLocked(fp)
	delete(e.active, fp)
}

func (e *Engine) clearJobAlertsSilentLocked(jobID string) {
	e.clearSilentLocked("nomad:job:" + jobID)
	e.clearSilentLocked("nomad:deployment:" + jobID)
	prefix := "nomad:allocation:" + jobID + "/"
	for fp := range e.pending {
		if strings.HasPrefix(fp, prefix) {
			e.cancelPendingLocked(fp)
		}
	}
	for fp := range e.active {
		if strings.HasPrefix(fp, prefix) {
			delete(e.active, fp)
		}
	}
}

func (e *Engine) cancelPendingLocked(fp string) {
	if p, ok := e.pending[fp]; ok {
		if p.Timer != nil {
			p.Timer.Stop()
		}
		delete(e.pending, fp)
	}
}

func (e *Engine) isConsulCheckIgnored(c consul.HealthCheck, svcLabel string) bool {
	if matchAny(e.cfg.IgnoreNodes, c.Node) {
		return true
	}
	if matchAny(e.cfg.IgnoreServices, svcLabel, c.ServiceID, c.ServiceName) {
		return true
	}
	if matchAny(e.cfg.IgnoreChecks, c.CheckID, c.Name) {
		return true
	}
	return false
}

func runActions(actions []func()) {
	for _, fn := range actions {
		fn()
	}
}

func newAlertID() string {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.NewString()
	}
	return id.String()
}

func allocFingerprint(jobID, group string) string {
	return fmt.Sprintf("nomad:allocation:%s/%s", jobID, group)
}

func consulFingerprint(node, service, checkID string) string {
	return fmt.Sprintf("consul:check:%s/%s/%s", node, service, checkID)
}

func consulServiceLabel(c consul.HealthCheck) string {
	if c.ServiceName != "" {
		return c.ServiceName
	}
	if c.ServiceID != "" {
		return c.ServiceID
	}
	return "_node"
}

func isBatchType(jobType string, periodic bool) bool {
	return periodic || jobType == "batch" || jobType == "sysbatch"
}

func severityRank(s string) int {
	switch s {
	case "critical":
		return 2
	case "warning":
		return 1
	default:
		return 0
	}
}

func isAllocHealthy(a nomad.Allocation, restartThreshold uint64) bool {
	if a.ClientStatus != "running" {
		return false
	}
	if len(a.TaskStates) == 0 {
		return false
	}
	for _, ts := range a.TaskStates {
		if ts == nil || ts.State != "running" || ts.Failed || ts.Restarts >= restartThreshold {
			return false
		}
	}
	return true
}

func findFailedBatchTask(a nomad.Allocation) (string, *nomad.TaskState, *nomad.TaskEvent) {
	for taskName, ts := range a.TaskStates {
		if ts == nil {
			continue
		}
		ev := latestFailureOrAnyEvent(ts)
		if ts.Failed {
			return taskName, ts, ev
		}
		if ev != nil {
			if code, ok := ev.EffectiveExitCode(); ok && code != 0 {
				return taskName, ts, ev
			}
			if ev.FailsTask || ev.IsOOMKilled() {
				return taskName, ts, ev
			}
		}
	}
	return "", nil, nil
}

func extractFailureContext(a nomad.Allocation) (string, *nomad.TaskState, *nomad.TaskEvent) {
	var bestTask string
	var bestTS *nomad.TaskState
	var bestEv *nomad.TaskEvent
	var bestScore int

	for taskName, ts := range a.TaskStates {
		if ts == nil {
			continue
		}
		ev := latestFailureOrAnyEvent(ts)
		score := 1
		if ts.Failed {
			score += 2
		}
		if ev != nil {
			if ev.IsOOMKilled() {
				score += 4
			} else if isFailureEventType(ev.Type) {
				score += 2
			}
		}
		if score > bestScore {
			bestScore = score
			bestTask = taskName
			bestTS = ts
			bestEv = ev
		}
	}
	return bestTask, bestTS, bestEv
}

func latestFailureOrAnyEvent(ts *nomad.TaskState) *nomad.TaskEvent {
	if ts == nil || len(ts.Events) == 0 {
		return nil
	}
	for i := len(ts.Events) - 1; i >= 0; i-- {
		ev := ts.Events[i]
		if ev != nil && (ev.IsOOMKilled() || isFailureEventType(ev.Type)) {
			return ev
		}
	}
	return ts.Events[len(ts.Events)-1]
}

func isFailureEventType(t string) bool {
	switch t {
	case "Terminated", "Restarting", "Not Restarting", "Driver Failure", "Setup Failure", "Killed", "OOMKilled":
		return true
	default:
		return false
	}
}

func isHardTaskFailureType(t string) bool {
	switch t {
	case "Not Restarting", "Driver Failure", "Setup Failure", "OOMKilled":
		return true
	default:
		return false
	}
}

func buildAllocCandidate(fp, severity string, a nomad.Allocation, jobType, taskName string, ts *nomad.TaskState, ev *nomad.TaskEvent, forceOOM bool) alertCandidate {
	details := AlertDetails{
		JobID:         a.JobID,
		JobType:       jobType,
		Group:         a.TaskGroup,
		Task:          taskName,
		AllocID:       a.ID,
		Node:          a.NodeName,
		ClientStatus:  a.ClientStatus,
		DesiredStatus: a.DesiredStatus,
	}

	var msg string
	if ts != nil {
		restarts := ts.Restarts
		details.Restarts = &restarts
	}
	if ev != nil {
		details.EventType = ev.Type
		msg = ev.EffectiveMessage()
		if code, ok := ev.EffectiveExitCode(); ok {
			details.ExitCode = &code
		}
		if sig, ok := ev.EffectiveSignal(); ok {
			details.Signal = &sig
		}
		if forceOOM || ev.IsOOMKilled() {
			oom := true
			details.OOMKilled = &oom
			if msg == "" {
				msg = "OOM Killed"
			}
		}
	} else if forceOOM {
		oom := true
		details.OOMKilled = &oom
		msg = "OOM Killed"
	}

	if msg == "" {
		msg = a.ClientDescription
	}
	if msg == "" && a.ClientStatus != "" {
		msg = "allocation " + a.ClientStatus
	}
	details.Message = msg

	statusLabel := a.ClientStatus
	if statusLabel == "" {
		statusLabel = "unhealthy"
	}
	summary := fmt.Sprintf("Nomad allocation %s for job %s", statusLabel, a.JobID)
	if taskName != "" {
		summary += fmt.Sprintf(" (task %s)", taskName)
	}
	if msg != "" {
		summary += ": " + msg
	}

	return alertCandidate{
		Fingerprint: fp,
		Severity:    severity,
		Source:      "nomad",
		Kind:        "allocation",
		Entity:      a.JobID,
		Summary:     summary,
		Details:     details,
	}
}

func rawEntityForEvent(ev nomad.Event) string {
	switch {
	case ev.Payload.Job != nil && ev.Payload.Job.ID != "":
		return ev.Payload.Job.ID
	case ev.Payload.Allocation != nil && ev.Payload.Allocation.JobID != "":
		return ev.Payload.Allocation.JobID
	case ev.Payload.Node != nil && ev.Payload.Node.Name != "":
		return ev.Payload.Node.Name
	case ev.Payload.Deployment != nil && ev.Payload.Deployment.JobID != "":
		return ev.Payload.Deployment.JobID
	case ev.Key != "":
		return ev.Key
	default:
		return "unknown"
	}
}

