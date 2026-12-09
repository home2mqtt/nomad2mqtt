# `nomad2mqtt` — Technical Specification

## 1. Overview

`nomad2mqtt` is a lightweight, standalone daemon that streams real-time cluster state transitions from **HashiCorp Nomad** (and optionally **Consul** health checks) to an **MQTT** broker.

It serves as the Phase 1 observability ingestion layer: publishing current cluster state, filtering out deploy/lifecycle chatter, debouncing transient blips, and emitting clean structured (and optionally human-readable) alerts for downstream consumers such as `viber2mqtt`, Home Assistant, or an incident-response agent (`ahomepserver`).

### Design Goals
- **Push/streaming first:** Use Nomad's `/v1/event/stream` and Consul's blocking queries — no polling loops.
- **Low noise by default:** Suppress normal deploys, rolling updates, transient flaps, and successful periodic batch jobs.
- **Tiny footprint:** Single static Go binary (`linux/arm64` & `linux/amd64`), < 30 MB RAM, no external database.
- **Resilient:** Survives Nomad, Consul, and MQTT restarts with automatic reconnection and state reconciliation.

### Non-Goals
- No web UI, historical storage, or metric aggregation.
- No remediation or agent orchestration logic (handled downstream).
- No direct messenger integrations (Viber/Telegram/etc. stay decoupled via MQTT).

---

## 2. Architecture

```text
┌─────────────────────────┐      ┌──────────────────────────┐
│ Nomad Server API        │      │ Consul Agent API (opt.)  │
│  - Bootstrap snapshot   │      │  - Blocking query        │
│  - GET /v1/event/stream │      │    /v1/health/state/any  │
└───────────┬─────────────┘      └────────────┬─────────────┘
            │                                 │
            └──────────────┬──────────────────┘
                           ▼
            ┌──────────────────────────────┐
            │   State & Alert Engine       │
            │  - In-memory state tracker   │
            │  - Noise & batch filtering   │
            │  - Debounce timers           │
            │  - Cooldown / dedup          │
            │  - Recovery correlation      │
            └──────────────┬───────────────┘
                           ▼
            ┌──────────────────────────────┐       ┌──────────────────┐
            │        MQTT Publisher        │──────►│ MQTT Broker      │
            │  - Retained state topics     │       │ (LWT + QoS 1)    │
            │  - Raw events (optional)     │       └──────────────────┘
            │  - Structured & text alerts  │
            └──────────────────────────────┘
                           │
            ┌──────────────┴───────────────┐
            │ HTTP Health Server (/healthz)│
            └──────────────────────────────┘
```

---

## 3. Data Sources

### 3.1 Nomad Event Stream (Required)
1. **Bootstrap Snapshot:** On startup (and whenever an index gap occurs), query:
   - `GET /v1/jobs`
   - `GET /v1/allocations`
   - `GET /v1/nodes`
   Seed the in-memory state store, capture the current `X-Nomad-Index`, and publish initial retained state topics **without** firing alerts for pre-existing states (unless `alert_on_startup: true`).
2. **Streaming:** Open a long-lived HTTP stream to:
   ```
   GET /v1/event/stream?topic=Job&topic=Allocation&topic=Deployment&topic=Node&index=<last_index+1>
   ```
   authenticated with `X-Nomad-Token`.
3. **Heartbeats & Reconnect:**
   - Ignore empty `{}` heartbeat frames, but reset a read deadline (e.g. `60s`) on every frame to detect dead TCP sockets.
   - Persist `last_index` in memory and reconnect with exponential backoff (`1s` → `30s`).
   - If Nomad drops the stream or the requested index is older than Nomad's `event_buffer_size`, re-run the bootstrap snapshot to reconcile.

#### Minimal Nomad ACL Policy
`nomad2mqtt` only needs read-only access:
```hcl
namespace "*" {
  policy = "read"
}

node {
  policy = "read"
}
```

### 3.2 Consul Health Checks (Optional, Recommended)
Nomad's event stream does not notify when a running task's Consul HTTP/TCP check turns `critical`. When `consul.enabled: true`:
1. Run a blocking query loop:
   ```
   GET /v1/health/state/any?index=<last_consul_index>&wait=5m
   ```
2. Diff the returned check list against in-memory state keyed by `(Node, ServiceID, CheckID)`.
3. Track transitions across `passing`, `warning`, and `critical`.
4. When a check disappears (clean deregistration), remove it from in-memory state, clear its retained MQTT state (publish empty payload with `retain: true`), and cancel any pending debounce timer without firing an alert.
5. Reset index to `0` if Consul returns an index lower than `last_consul_index` (cluster/Raft reset).

---

## 4. State Tracking, Filtering & Alert Engine

### 4.1 Job-Type Awareness
- **`service` and `system` jobs:** Expected to stay healthy. Track desired vs. running/failed allocations per `(job_id, task_group)`.
- **`batch`, `sysbatch`, and periodic jobs:**
  - Normal completion (`ClientStatus == "complete"` with exit code `0`) is **not** an error and must never emit an alert.
  - Emit an alert only if an allocation ends `failed` / `lost`, or a task dies with `Failed == true` / non-zero exit code / `OOMKilled`.
- **Intentional stops / deregistrations:** `JobDeregistered` or allocations stopped with `DesiredStatus == "stop"` during a normal deploy must not trigger failure alerts.

### 4.2 Events That Trigger Alert Evaluation

| Source | Kind | Condition | Default Debounce | Default Severity |
|---|---|---|---|---|
| Nomad | `node` | Node status becomes `down` | `0s` (immediate) | `critical` |
| Nomad | `node` | Node marked `ineligible` or `drain` | `0s` (info/warn, optional) | `warning` |
| Nomad | `deployment` | Deployment status becomes `failed` or `cancelled` | `0s` | `critical` |
| Nomad | `allocation` | Task `OOMKilled` event | `0s` | `critical` |
| Nomad | `allocation` | Allocation enters `failed` or `lost` | `30s` (`0s` for `batch`) | `critical` |
| Nomad | `allocation` | Task `Restarting` (crash loop / restart count increases) | `30s` (or `>= N` restarts) | `warning` / `critical` |
| Nomad | `job` | `service`/`system` job status leaves `running` (`pending`/`dead` while not intentionally stopped) | `30s` | `critical` |
| Consul | `check` | Check enters `critical` | `30s` | `critical` |
| Consul | `check` | Check enters `warning` | `60s` | `warning` |

### 4.3 Extracted Failure Context
When an allocation/task alert fires, extract the most relevant diagnostic fields from Nomad's `TaskStates[task].Events` (latest failure/restart/kill event):
- `job_id`, `job_type`, `group`, `task`, `alloc_id`, `node_name`
- `client_status`, `desired_status`, `restarts`
- `exit_code`, `signal`, `oom_killed`
- `event_type` (e.g. `Terminated`, `Restarting`, `Driver Failure`, `Not Restarting`) and `message` (`DisplayMessage`)

### 4.4 Debounce, Cooldown & Recovery Rules
Every alertable condition has a deterministic **fingerprint**:
```text
<source>:<kind>:<entity>
```
Examples:
- `nomad:allocation:viber2mqtt/viber2mqtt`
- `nomad:node:f2rpi40`
- `nomad:deployment:ahomepserver`
- `consul:check:orangepi4pro/ahomepserver/service:ahomepserver`

Rules:
1. **Debounce:** When a fingerprint transitions to unhealthy, start a timer for its configured debounce duration. If it returns to healthy before the timer expires, cancel the timer silently.
2. **Firing & Cooldown:** When the debounce timer expires and the condition is still unhealthy:
   - If the fingerprint is not in cooldown (default `15m`), publish a `firing` alert and mark the incident active.
   - While in cooldown, suppress duplicate `firing` publications for the same fingerprint (optionally allow severity escalation `warning` → `critical` to bypass cooldown).
3. **Recovery (`resolved`):** When a fingerprint transitions back to healthy:
   - **Only** publish a `resolved` alert if a `firing` alert was previously emitted for that active incident.
   - Clear the active incident state and cooldown timer.
4. **Ignore Filters:** Support glob patterns for `ignore_jobs`, `ignore_nodes`, `ignore_services`, and `ignore_checks` (e.g., default ignore `serfHealth` if Nomad `Node` alerts are already enabled to avoid double-alerting on a dead node).

---

## 5. MQTT Topic & Payload Specification

Default prefix: `infra` (configurable via `mqtt.topic_prefix`). All publishes use **QoS 1**.

### 5.1 Bridge Liveness (Retained + LWT)
- **Topic:** `<prefix>/nomad2mqtt/status` (`retain: true`)
- **LWT payload:** `offline`
- **On connect payload:** `online`
- **On graceful shutdown:** explicitly publish `offline` before disconnecting.

### 5.2 Retained Current State Topics (`retain: true`)
Published on bootstrap and whenever the entity's summarized state changes:

- **Job state:** `<prefix>/nomad/job/<job_id>/state`
  ```json
  {
    "job_id": "ahomepserver",
    "type": "service",
    "status": "running",
    "desired_allocs": 1,
    "running_allocs": 1,
    "failed_allocs": 0,
    "updated_at": "2026-12-09T15:55:00Z"
  }
  ```
- **Node state:** `<prefix>/nomad/node/<node_name>/state`
  ```json
  {
    "node_id": "a1b2c3d4-...",
    "name": "f2rpi40",
    "status": "ready",
    "eligibility": "eligible",
    "drain": false,
    "updated_at": "2026-12-09T15:55:00Z"
  }
  ```
- **Consul check state:** `<prefix>/consul/check/<node>/<service>/<check_id>/state`
  *(sanitize `/` and `+` and `#` in `<service>`/`<check_id>` to `_`)*
  ```json
  {
    "node": "orangepi4pro",
    "service": "ahomepserver",
    "check_id": "service:ahomepserver",
    "status": "passing",
    "output": "HTTP GET http://...: 200 OK",
    "updated_at": "2026-12-09T15:55:00Z"
  }
  ```

### 5.3 Debounced Structured Alert Topics (`retain: false`)
Primary machine-readable feed for `ahomepserver` / automation:

- **Nomad alerts:** `<prefix>/alerts/nomad/<job_or_node>`
- **Consul alerts:** `<prefix>/alerts/consul/<service_or_node>`

Payload schema:
```json
{
  "id": "0194f0c2-...",
  "fingerprint": "nomad:allocation:viber2mqtt/viber2mqtt",
  "state": "firing",
  "severity": "critical",
  "source": "nomad",
  "kind": "allocation",
  "entity": "viber2mqtt",
  "summary": "Nomad allocation failed for job viber2mqtt (task viber2mqtt): OOM Killed",
  "details": {
    "job_id": "viber2mqtt",
    "job_type": "service",
    "group": "viber2mqtt",
    "task": "viber2mqtt",
    "alloc_id": "9f8e7d6c",
    "node": "f2rpi40",
    "client_status": "failed",
    "exit_code": 137,
    "oom_killed": true,
    "restarts": 3,
    "message": "OOM Killed"
  },
  "started_at": "2026-12-09T15:54:30Z",
  "emitted_at": "2026-12-09T15:55:00Z"
}
```
On recovery, `state` is `"resolved"` and `resolved_at` is included.

### 5.4 Human-Readable Text Alert Topic (`retain: false`, Optional)
- **Topic:** `<prefix>/alerts/text` (configurable)
- Rendered via Go `text/template` so `viber2mqtt` can subscribe directly in Phase 1 without any intermediary:
  - Firing: `[CRITICAL] viber2mqtt (f2rpi40): OOM Killed (exit 137, restarts: 3)`
  - Resolved: `[RESOLVED] viber2mqtt (f2rpi40): recovered after 2m15s`

### 5.5 Raw Transition Events (`retain: false`, Optional, Default `false`)
- **Topic:** `<prefix>/nomad/events/<topic_lower>/<entity>`
- Emits normalized transition events (without debounce) for debugging or custom MQTT subscribers.

---

## 6. Configuration Schema (`config.yaml`)

Secrets may also be provided via environment variables (`NOMAD_TOKEN`, `CONSUL_TOKEN`, `MQTT_USERNAME`, `MQTT_PASSWORD`), which override YAML values.

```yaml
nomad:
  addr: "http://nomad.internal"
  token: ""                  # or env NOMAD_TOKEN
  namespace: "*"
  topics:
    - Job
    - Allocation
    - Deployment
    - Node
  read_timeout: 60s

consul:
  enabled: true
  addr: "http://127.0.0.1:8500"
  token: ""                  # or env CONSUL_TOKEN
  wait_time: 5m

mqtt:
  broker: "tcp://192.168.0.1:1883"
  client_id: "nomad2mqtt"
  username: ""               # or env MQTT_USERNAME
  password: ""               # or env MQTT_PASSWORD
  topic_prefix: "infra"
  qos: 1
  keepalive: 30s

alerts:
  alert_on_startup: false
  debounce_default: 30s
  debounce_warning: 60s
  debounce_hard_failure: 0s  # node down, OOMKilled, failed deployment, failed batch
  restart_threshold: 2       # alert if restarts >= N within window
  cooldown: 15m
  escalate_during_cooldown: true
  emit_resolved: true
  emit_raw_events: false
  text_topic: "infra/alerts/text"   # empty disables text output
  ignore_jobs: []
  ignore_nodes: []
  ignore_services: []
  ignore_checks:
    - "serfHealth"

server:
  listen_addr: ":8080"       # exposes /healthz and /status

logging:
  level: "info"              # debug | info | warn | error
  format: "text"             # text | json
```

---

## 7. HTTP Health & Observability Endpoints

- **`GET /healthz`**:
  - Returns `200 OK` when MQTT is connected AND the Nomad event stream is active (and Consul watcher is healthy if enabled).
  - Returns `503 Service Unavailable` otherwise, with a JSON body showing component statuses.
- **`GET /status`**:
  - Returns a compact JSON summary: `nomad_connected`, `last_nomad_index`, `consul_connected`, `last_consul_index`, `mqtt_connected`, `tracked_jobs`, `tracked_nodes`, `active_alerts`, `pending_debounces`.

---

## 8. Reliability & Edge Cases

1. **Startup Independence:** Never exit fatally on transient startup failures (e.g., MQTT or Nomad temporarily unreachable). Retry with exponential backoff while returning `503` on `/healthz`.
2. **MQTT Reconnect Reconciliation:** On MQTT reconnect, re-publish `"online"` to `<prefix>/nomad2mqtt/status` and re-sync retained state topics.
3. **Memory Bounds:** Periodically prune terminal allocations older than e.g. `1h` and expired cooldown entries so memory stays flat over months of uptime.
4. **Topic Sanitization:** Replace MQTT wildcard/separator characters (`/`, `+`, `#`, whitespace) in dynamic segment names (`job_id`, `service`, `check_id`) with `_`.
5. **Graceful Shutdown:** Handle `SIGINT` and `SIGTERM` — stop watchers, cancel debounce timers, publish `offline` to `<prefix>/nomad2mqtt/status`, disconnect MQTT cleanly within `5s`.

---

## 9. Suggested Go Project Layout & Dependencies

```text
nomad2mqtt/
├── cmd/nomad2mqtt/main.go
├── internal/
│   ├── config/        # YAML loading + env var overrides + validation
│   ├── nomad/         # Bootstrap + /v1/event/stream reader with reconnect
│   ├── consul/        # Blocking query watcher for /v1/health/state/any
│   ├── engine/        # State store, filtering, debounce, cooldown, alert synthesis
│   ├── mqtt/          # Paho client, LWT, topic sanitization, publishers
│   └── health/        # /healthz and /status HTTP server
├── configs/config.example.yaml
├── .github/workflows/ # (or .forgejo/workflows/) build arm64 + amd64 release binaries
├── go.mod
└── README.md
```

**Minimal Dependencies:**
- `github.com/hashicorp/nomad/api` (or stdlib `net/http` — Nomad's API is simple enough for either; official SDK gives typed event structs)
- `github.com/hashicorp/consul/api` (optional, or stdlib `net/http`)
- `github.com/eclipse/paho.mqtt.golang`
- `gopkg.in/yaml.v3`
- Standard library `log/slog` and `text/template`

---

## 10. Acceptance Test Matrix (Engine Unit Tests)

The `internal/engine` package should be tested deterministically with a fake clock and fixture events covering:
1. **Normal rolling deploy** (`pending` → `running`, old alloc `stop`) → retained state updates, **0 alerts**.
2. **Transient flap** (Consul check `critical` for 10s then `passing`, debounce 30s) → **0 firing, 0 resolved alerts**.
3. **Sustained failure + recovery** (check `critical` for 45s then `passing`) → **1 firing alert**, then **1 resolved alert**.
4. **OOM kill** (`OOMKilled` task event) → immediate (`0s`) `critical` alert with `exit_code: 137` and `oom_killed: true`.
5. **Crash loop cooldown** (repeated restarts over 5m with 15m cooldown) → **1 alert**, subsequent failures suppressed until cooldown expires or recovery.
6. **Periodic `batch` job success** (`complete`, exit 0) → **0 alerts**.
7. **Periodic `batch` job failure** (`failed`, exit 1) → immediate alert.
8. **Node goes `down` then `ready`** → immediate `critical` alert, then `resolved` alert on return.
9. **Clean service deregistration** → retained Consul check state cleared, **0 alerts**.
10. **Bootstrap with already-failed job** (`alert_on_startup: false`) → retained state published, **0 alerts**.

---

## 11. Deployment Fit (for `infrastructure` Repo Later)

Once `nomad2mqtt` publishes a `nomad2mqtt-linux-arm64` release binary, deploying it into your cluster will follow the exact pattern of [viber2mqtt.nomad.j2](file:///home/balazsgrill/git/infrastructure/viber2mqtt/viber2mqtt.nomad.j2) and [ahomepserver.nomad.j2](file:///home/balazsgrill/git/infrastructure/ahomepserver/ahomepserver.nomad.j2):
- `raw_exec` Nomad job (`cpu = 100`, `memory = 64`), fetching the release binary as an artifact.
- Consul template injects the `mqtt` service address/port and `NOMAD_PORT_http`.
- Minimal read-only Nomad ACL token stored in an Ansible-Vault-encrypted `keys.yml`.
- Consul HTTP health check against `/healthz`.