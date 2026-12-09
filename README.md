# nomad2mqtt

Lightweight daemon that streams real-time HashiCorp Nomad state transitions (and optional Consul health checks) to an MQTT broker with noise filtering, debouncing, cooldowns, and recovery correlation.

See [specification.md](specification.md) for the full design specification.

## Building

```bash
go build -o nomad2mqtt ./cmd/nomad2mqtt
```

Static cross-compilation for `linux/arm64` and `linux/amd64`:

```bash
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o nomad2mqtt-linux-amd64 ./cmd/nomad2mqtt
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -ldflags="-s -w" -o nomad2mqtt-linux-arm64 ./cmd/nomad2mqtt
```

## Running

```bash
cp configs/config.example.yaml config.yaml
./nomad2mqtt -config config.yaml
```

You can also set the config path via `NOMAD2MQTT_CONFIG` and override secrets via environment variables:

- `NOMAD_TOKEN`
- `CONSUL_TOKEN`
- `MQTT_USERNAME`
- `MQTT_PASSWORD`

### Minimal Nomad ACL Policy

```hcl
namespace "*" {
  policy = "read"
}

node {
  policy = "read"
}
```

## MQTT Topics

Default prefix is `infra` (`mqtt.topic_prefix`), all published with QoS 1:

- `<prefix>/nomad2mqtt/status` (retained, LWT `"offline"`, `"online"` when connected)
- `<prefix>/nomad/job/<job_id>/state` (retained JSON)
- `<prefix>/nomad/node/<node_name>/state` (retained JSON)
- `<prefix>/consul/check/<node>/<service>/<check_id>/state` (retained JSON)
- `<prefix>/alerts/nomad/<entity>` (structured JSON alerts)
- `<prefix>/alerts/consul/<entity>` (structured JSON alerts)
- `<prefix>/alerts/text` (human-readable text alerts, configurable via `alerts.text_topic`)
- `<prefix>/nomad/events/<topic_lower>/<entity>` (optional raw events when `alerts.emit_raw_events: true`)

## HTTP Endpoints

- `GET /healthz`: `200 OK` when MQTT and Nomad stream (and Consul watcher if enabled) are connected; `503 Service Unavailable` otherwise.
- `GET /status`: JSON status summary (`nomad_connected`, `last_nomad_index`, `consul_connected`, `last_consul_index`, `mqtt_connected`, `tracked_jobs`, `tracked_nodes`, `active_alerts`, `pending_debounces`).

## Testing

```bash
go vet ./...
go test -v -race ./...
```

