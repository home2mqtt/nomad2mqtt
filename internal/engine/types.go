package engine

import "time"

// JobState is the retained state payload published for a Nomad job.
type JobState struct {
	JobID         string    `json:"job_id"`
	Type          string    `json:"type"`
	Status        string    `json:"status"`
	DesiredAllocs int       `json:"desired_allocs"`
	RunningAllocs int       `json:"running_allocs"`
	FailedAllocs  int       `json:"failed_allocs"`
	UpdatedAt     time.Time `json:"updated_at"`
}

func (a JobState) equalIgnoringTime(b JobState) bool {
	return a.JobID == b.JobID &&
		a.Type == b.Type &&
		a.Status == b.Status &&
		a.DesiredAllocs == b.DesiredAllocs &&
		a.RunningAllocs == b.RunningAllocs &&
		a.FailedAllocs == b.FailedAllocs
}

// NodeState is the retained state payload published for a Nomad node.
type NodeState struct {
	NodeID      string    `json:"node_id"`
	Name        string    `json:"name"`
	Status      string    `json:"status"`
	Eligibility string    `json:"eligibility"`
	Drain       bool      `json:"drain"`
	UpdatedAt   time.Time `json:"updated_at"`
}

func (a NodeState) equalIgnoringTime(b NodeState) bool {
	return a.NodeID == b.NodeID &&
		a.Name == b.Name &&
		a.Status == b.Status &&
		a.Eligibility == b.Eligibility &&
		a.Drain == b.Drain
}

// ConsulCheckState is the retained state payload published for a Consul check.
type ConsulCheckState struct {
	Node      string    `json:"node"`
	Service   string    `json:"service"`
	CheckID   string    `json:"check_id"`
	Status    string    `json:"status"`
	Output    string    `json:"output"`
	UpdatedAt time.Time `json:"updated_at"`
}

func (a ConsulCheckState) equalIgnoringTime(b ConsulCheckState) bool {
	return a.Node == b.Node &&
		a.Service == b.Service &&
		a.CheckID == b.CheckID &&
		a.Status == b.Status &&
		a.Output == b.Output
}

// Alert is the debounced structured alert payload published to MQTT.
type Alert struct {
	ID          string       `json:"id"`
	Fingerprint string       `json:"fingerprint"`
	State       string       `json:"state"`
	Severity    string       `json:"severity"`
	Source      string       `json:"source"`
	Kind        string       `json:"kind"`
	Entity      string       `json:"entity"`
	Summary     string       `json:"summary"`
	Details     AlertDetails `json:"details"`
	StartedAt   time.Time    `json:"started_at"`
	EmittedAt   time.Time    `json:"emitted_at"`
	ResolvedAt  *time.Time   `json:"resolved_at,omitempty"`
}

// AlertDetails provides structured diagnostic context for an alert.
type AlertDetails struct {
	JobID         string  `json:"job_id,omitempty"`
	JobType       string  `json:"job_type,omitempty"`
	Group         string  `json:"group,omitempty"`
	Task          string  `json:"task,omitempty"`
	AllocID       string  `json:"alloc_id,omitempty"`
	Node          string  `json:"node,omitempty"`
	ClientStatus  string  `json:"client_status,omitempty"`
	DesiredStatus string  `json:"desired_status,omitempty"`
	ExitCode      *int    `json:"exit_code,omitempty"`
	Signal        *int    `json:"signal,omitempty"`
	OOMKilled     *bool   `json:"oom_killed,omitempty"`
	Restarts      *uint64 `json:"restarts,omitempty"`
	EventType     string  `json:"event_type,omitempty"`
	Message       string  `json:"message,omitempty"`
	DeploymentID  string  `json:"deployment_id,omitempty"`
	Service       string  `json:"service,omitempty"`
	CheckID       string  `json:"check_id,omitempty"`
	Output        string  `json:"output,omitempty"`
}

// RawEvent represents a normalized un-debounced Nomad transition event.
type RawEvent struct {
	Source    string    `json:"source"`
	Topic     string    `json:"topic"`
	Type      string    `json:"type"`
	Entity    string    `json:"entity"`
	Index     uint64    `json:"index"`
	Timestamp time.Time `json:"timestamp"`
	Payload   any       `json:"payload"`
}

// StatusSnapshot holds point-in-time counters exposed on /status.
type StatusSnapshot struct {
	TrackedJobs      int `json:"tracked_jobs"`
	TrackedNodes     int `json:"tracked_nodes"`
	ActiveAlerts     int `json:"active_alerts"`
	PendingDebounces int `json:"pending_debounces"`
}

// Sink receives state updates, alerts, and raw events emitted by Engine.
type Sink interface {
	PublishJobState(state JobState)
	ClearJobState(jobID string)
	PublishNodeState(state NodeState)
	ClearNodeState(nodeName string)
	PublishConsulCheckState(state ConsulCheckState)
	ClearConsulCheckState(node, service, checkID string)
	PublishAlert(alert Alert)
	PublishRawEvent(ev RawEvent)
}

