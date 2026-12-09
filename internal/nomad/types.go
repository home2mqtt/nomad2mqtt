package nomad

import (
	"encoding/json"
	"strconv"
	"strings"
	"time"
)

// JobListStub represents an entry returned by GET /v1/jobs.
type JobListStub struct {
	ID               string      `json:"ID"`
	ParentID         string      `json:"ParentID"`
	Name             string      `json:"Name"`
	Namespace        string      `json:"Namespace"`
	Type             string      `json:"Type"`
	Status           string      `json:"Status"`
	Periodic         bool        `json:"Periodic"`
	ParameterizedJob bool        `json:"ParameterizedJob"`
	Stop             bool        `json:"Stop"`
	CreateIndex      uint64      `json:"CreateIndex"`
	ModifyIndex      uint64      `json:"ModifyIndex"`
	JobSummary       *JobSummary `json:"JobSummary"`
}

// JobSummary summarizes allocation counts across task groups.
type JobSummary struct {
	JobID     string                      `json:"JobID"`
	Namespace string                      `json:"Namespace"`
	Summary   map[string]TaskGroupSummary `json:"Summary"`
}

// TaskGroupSummary represents per-task-group counts in JobSummary.
type TaskGroupSummary struct {
	Queued   int `json:"Queued"`
	Complete int `json:"Complete"`
	Failed   int `json:"Failed"`
	Running  int `json:"Running"`
	Starting int `json:"Starting"`
	Lost     int `json:"Lost"`
}

// Job represents a full Nomad job object from /v1/event/stream payloads.
type Job struct {
	ID          string          `json:"ID"`
	ParentID    string          `json:"ParentID"`
	Name        string          `json:"Name"`
	Namespace   string          `json:"Namespace"`
	Type        string          `json:"Type"`
	Status      string          `json:"Status"`
	Stop        bool            `json:"Stop"`
	Periodic    *PeriodicConfig `json:"Periodic"`
	TaskGroups  []*TaskGroup    `json:"TaskGroups"`
	CreateIndex uint64          `json:"CreateIndex"`
	ModifyIndex uint64          `json:"ModifyIndex"`
}

// PeriodicConfig indicates a periodic job configuration.
type PeriodicConfig struct {
	Enabled bool `json:"Enabled"`
}

// TaskGroup holds a job's task group count.
type TaskGroup struct {
	Name  string `json:"Name"`
	Count int    `json:"Count"`
}

// JobInfo is the normalized representation of a Nomad job across bootstrap and stream events.
type JobInfo struct {
	ID           string
	ParentID     string
	Name         string
	Namespace    string
	Type         string
	Status       string
	Stop         bool
	Periodic     bool
	DesiredCount int
	CreateIndex  uint64
	ModifyIndex  uint64
}

// ToJobInfo normalizes a JobListStub into JobInfo.
func (s JobListStub) ToJobInfo() JobInfo {
	desired := 0
	if s.JobSummary != nil {
		for _, tg := range s.JobSummary.Summary {
			desired += tg.Queued + tg.Running + tg.Starting
		}
	}
	return JobInfo{
		ID:           s.ID,
		ParentID:     s.ParentID,
		Name:         s.Name,
		Namespace:    s.Namespace,
		Type:         s.Type,
		Status:       s.Status,
		Stop:         s.Stop,
		Periodic:     s.Periodic,
		DesiredCount: desired,
		CreateIndex:  s.CreateIndex,
		ModifyIndex:  s.ModifyIndex,
	}
}

// ToJobInfo normalizes a full Job into JobInfo.
func (j Job) ToJobInfo() JobInfo {
	desired := 0
	for _, tg := range j.TaskGroups {
		if tg != nil {
			desired += tg.Count
		}
	}
	return JobInfo{
		ID:           j.ID,
		ParentID:     j.ParentID,
		Name:         j.Name,
		Namespace:    j.Namespace,
		Type:         j.Type,
		Status:       j.Status,
		Stop:         j.Stop,
		Periodic:     j.Periodic != nil && j.Periodic.Enabled,
		DesiredCount: desired,
		CreateIndex:  j.CreateIndex,
		ModifyIndex:  j.ModifyIndex,
	}
}

// Allocation represents a Nomad allocation from /v1/allocations or event stream.
type Allocation struct {
	ID                 string                `json:"ID"`
	Namespace          string                `json:"Namespace"`
	NodeID             string                `json:"NodeID"`
	NodeName           string                `json:"NodeName"`
	JobID              string                `json:"JobID"`
	JobType            string                `json:"JobType"`
	Job                *Job                  `json:"Job"`
	TaskGroup          string                `json:"TaskGroup"`
	DesiredStatus      string                `json:"DesiredStatus"`
	DesiredDescription string                `json:"DesiredDescription"`
	ClientStatus       string                `json:"ClientStatus"`
	ClientDescription  string                `json:"ClientDescription"`
	DeploymentID       string                `json:"DeploymentID"`
	TaskStates         map[string]*TaskState `json:"TaskStates"`
	CreateTime         int64                 `json:"CreateTime"`
	ModifyTime         int64                 `json:"ModifyTime"`
	CreateIndex        uint64                `json:"CreateIndex"`
	ModifyIndex        uint64                `json:"ModifyIndex"`
}

// EffectiveJobType returns the allocation's job type, falling back to embedded Job.Type.
func (a Allocation) EffectiveJobType() string {
	if a.JobType != "" {
		return a.JobType
	}
	if a.Job != nil {
		return a.Job.Type
	}
	return ""
}

// IsPeriodic reports whether the allocation's embedded Job is periodic.
func (a Allocation) IsPeriodic() bool {
	return a.Job != nil && a.Job.Periodic != nil && a.Job.Periodic.Enabled
}

// TaskState holds the runtime state and recent events for a task inside an allocation.
type TaskState struct {
	State       string       `json:"State"`
	Failed      bool         `json:"Failed"`
	Restarts    uint64       `json:"Restarts"`
	LastRestart time.Time    `json:"LastRestart"`
	StartedAt   time.Time    `json:"StartedAt"`
	FinishedAt  time.Time    `json:"FinishedAt"`
	Events      []*TaskEvent `json:"Events"`
}

// TaskEvent represents a Nomad task lifecycle event.
type TaskEvent struct {
	Type           string            `json:"Type"`
	Time           int64             `json:"Time"`
	DisplayMessage string            `json:"DisplayMessage"`
	Details        map[string]string `json:"Details"`
	ExitCode       int               `json:"ExitCode"`
	Signal         int               `json:"Signal"`
	Message        string            `json:"Message"`
	FailsTask      bool              `json:"FailsTask"`
	DriverError    string            `json:"DriverError"`
	SetupError     string            `json:"SetupError"`
	KillError      string            `json:"KillError"`
	KillReason     string            `json:"KillReason"`
	RestartReason  string            `json:"RestartReason"`
}

// IsOOMKilled reports whether this task event indicates an OOM kill.
func (e *TaskEvent) IsOOMKilled() bool {
	if e == nil {
		return false
	}
	if strings.EqualFold(e.Details["oom_killed"], "true") {
		return true
	}
	if strings.EqualFold(e.Type, "OOMKilled") {
		return true
	}
	for _, s := range []string{e.DisplayMessage, e.Message, e.KillReason} {
		lower := strings.ToLower(s)
		if strings.Contains(lower, "oom killed") || strings.Contains(lower, "oomkilled") || strings.Contains(lower, "out of memory") {
			return true
		}
	}
	return false
}

// EffectiveExitCode extracts the exit code from Details["exit_code"] or ExitCode.
func (e *TaskEvent) EffectiveExitCode() (int, bool) {
	if e == nil {
		return 0, false
	}
	if raw, ok := e.Details["exit_code"]; ok && raw != "" {
		if v, err := strconv.Atoi(raw); err == nil {
			return v, true
		}
	}
	if e.ExitCode != 0 {
		return e.ExitCode, true
	}
	if e.Type == "Terminated" && e.Details != nil {
		if _, ok := e.Details["exit_code"]; ok {
			return 0, true
		}
	}
	return 0, false
}

// EffectiveSignal extracts the signal number from Details["signal"] or Signal.
func (e *TaskEvent) EffectiveSignal() (int, bool) {
	if e == nil {
		return 0, false
	}
	if raw, ok := e.Details["signal"]; ok && raw != "" {
		if v, err := strconv.Atoi(raw); err == nil {
			return v, true
		}
	}
	if e.Signal != 0 {
		return e.Signal, true
	}
	return 0, false
}

// EffectiveMessage returns the most descriptive human message available on the task event.
func (e *TaskEvent) EffectiveMessage() string {
	if e == nil {
		return ""
	}
	for _, s := range []string{
		e.DisplayMessage,
		e.Details["message"],
		e.Message,
		e.DriverError,
		e.SetupError,
		e.KillError,
		e.KillReason,
		e.RestartReason,
		e.Type,
	} {
		if strings.TrimSpace(s) != "" {
			return s
		}
	}
	return ""
}

// Node represents a Nomad client node.
type Node struct {
	ID                    string          `json:"ID"`
	Name                  string          `json:"Name"`
	Status                string          `json:"Status"`
	SchedulingEligibility string          `json:"SchedulingEligibility"`
	Drain                 bool            `json:"Drain"`
	DrainStrategy         json.RawMessage `json:"DrainStrategy"`
	CreateIndex           uint64          `json:"CreateIndex"`
	ModifyIndex           uint64          `json:"ModifyIndex"`
}

// IsDraining reports whether the node is actively draining.
func (n Node) IsDraining() bool {
	if n.Drain {
		return true
	}
	trimmed := strings.TrimSpace(string(n.DrainStrategy))
	return trimmed != "" && trimmed != "null"
}

// Deployment represents a Nomad deployment.
type Deployment struct {
	ID                string `json:"ID"`
	Namespace         string `json:"Namespace"`
	JobID             string `json:"JobID"`
	JobVersion        uint64 `json:"JobVersion"`
	Status            string `json:"Status"`
	StatusDescription string `json:"StatusDescription"`
	CreateIndex       uint64 `json:"CreateIndex"`
	ModifyIndex       uint64 `json:"ModifyIndex"`
}

// EventFrame is one NDJSON line emitted by /v1/event/stream.
type EventFrame struct {
	Index  uint64  `json:"Index"`
	Events []Event `json:"Events"`
}

// Event is a single event inside an EventFrame.
type Event struct {
	Topic     string       `json:"Topic"`
	Type      string       `json:"Type"`
	Key       string       `json:"Key"`
	Namespace string       `json:"Namespace"`
	Index     uint64       `json:"Index"`
	Payload   EventPayload `json:"Payload"`
}

// EventPayload carries the typed Nomad entity for an event.
type EventPayload struct {
	Job        *Job        `json:"Job,omitempty"`
	Allocation *Allocation `json:"Allocation,omitempty"`
	Node       *Node       `json:"Node,omitempty"`
	Deployment *Deployment `json:"Deployment,omitempty"`
}

// Snapshot is the initial/reconciled cluster state returned by Bootstrap.
type Snapshot struct {
	Index       uint64
	Jobs        []JobInfo
	Allocations []Allocation
	Nodes       []Node
}

