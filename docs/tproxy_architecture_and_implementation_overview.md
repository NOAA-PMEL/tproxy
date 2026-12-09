# `tproxy` (`telemetry-proxy`) Architecture and Implementation Overview

## 1. Purpose and Context

`tproxy` (`telemetry-proxy`) is a standalone, payload-agnostic Go MQTT transport proxy designed for edge-to-cloud and cloud-to-edge telemetry bridging in `envds` and multi-environment GitOps/ArgoCD deployments. It replaces the legacy `telemetry-proxy-go` service with length-prefixed binary batch framing, bounded decompression, configurable topic-prefix unpacking for downstream inspection (such as `tscan`), and a standalone repository/CI workflow.

Key design goals established for the service:
* **Payload Immutability:** Incoming MQTT payload bytes are deep-copied and framed verbatim without parsing, flattening, or modifying underlying payload structures (such as CF-compliant / netCDF JSON structures). Unpacked payloads are re-published byte-for-byte to their original topics (or under an optional prefix).
* **Bandwidth Efficiency & Transport Security:** Local messages are aggregated into batches up to 128 KiB, serialized in a compact length-prefixed binary format, compressed with `zlib` (level 6), and encrypted with `ChaCha20-Poly1305` AEAD before publishing to the bridge topic.
* **Backpressure & Backfill Handling:** Bounded in-memory channels protect the process under constrained or intermittent links. When the live outbound queue fills, oldest batches are shifted to a dedicated backfill queue and drained opportunistically when the live queue clears.
* **GitOps / ArgoCD Separation:** Application source code, `Dockerfile`, and example manifests reside in the `tproxy` repository, while environment-specific Kustomize overlays (e.g., `mspmain01-system` edge and `pmel-dev-system` server) are maintained in the GitOps repository.

---

## 2. Repository and Deployment Layout

### Application Repository (`tproxy`)

```text
tproxy/
├── .github/
│   └── workflows/
│       └── tproxy-build.yml
├── code/
│   ├── Dockerfile
│   ├── go.mod
│   ├── go.sum
│   ├── main.go
│   └── VERSION
├── docs/
│   └── tproxy_architecture_implementation_overview.md
├── gitops-example/
│   └── apps/
│       └── tproxy/
│           ├── base/
│           │   ├── kustomization.yaml
│           │   ├── tproxy-deployment.yaml
│           │   ├── tproxy-hpa.yaml
│           │   └── tproxy-service.yaml
│           └── overlays/
│               ├── edge/
│               │   ├── kustomization.yaml
│               │   └── tproxy-sealedsecret.yaml
│               └── server/
│                   ├── kustomization.yaml
│                   └── tproxy-sealedsecret.yaml
├── LICENSE
└── README.md
```

### GitOps Repository (Production / Dev Overlays)

```text
gitops-repo/
└── apps/
    └── tproxy/
        ├── base/
        │   ├── kustomization.yaml
        │   ├── tproxy-deployment.yaml
        │   ├── tproxy-hpa.yaml
        │   └── tproxy-service.yaml
        └── overlays/
            ├── mspmain01/
            │   ├── kustomization.yaml
            │   └── telemetry-proxy-sealedsecret.yaml
            └── pmel-dev/
                ├── kustomization.yaml
                └── telemetry-proxy-sealedsecret.yaml
```

---

## 3. Core Components and Behavior

### MQTT Transport & Subscriptions (`code/main.go`)

* **Client:** Uses `github.com/eclipse/paho.golang/autopaho` (MQTT v5) with a 30-second keepalive and automatic reconnection.
* **Subscriptions:**
  * Subscribes to `TPROXY_BRIDGE_TOPIC_IN` (QoS 0) for inbound encrypted batches from the remote peer.
  * Subscribes to each comma-separated filter in `TPROXY_LOCAL_INTERCEPT_TOPICS` using shared subscriptions (`$share/proxy_group/<topic>`, QoS 0) to support horizontal scaling.
* **Buffer Safety:** Deep-copies `Packet.Payload` (and `Packet.Properties.User` for bridge messages) inside `OnPublishReceived` before queuing.

### Outbound Batching, Framing, Compression & Encryption (`batchAggregatorWorker` / `flushBatch`)

* **Batch Aggregation:** Drains `localBatchChan` (capacity 5,000) on a cadence of `1 / TPROXY_TRANSMISSION_RATE_HZ` seconds, flushing early if accumulated framed bytes reach `128 KiB` (`maxBatchBytes`).
* **Binary Wire Format:** Each item is framed as:
  * `uint16` (big-endian): topic byte length (items with topic length > 65,535 are skipped)
  * `[]byte`: UTF-8 topic string
  * `uint32` (big-endian): payload byte length
  * `[]byte`: raw payload bytes
* **Compression & AEAD Encryption:**
  * Compresses the framed buffer using `zlib` at level 6.
  * Encrypts with `ChaCha20-Poly1305` using a 32-byte key derived from `TPROXY_AES_ENCRYPTION_KEY` (zero-padded if shorter) and a fresh 12-byte random nonce prepended to the ciphertext.
* **CloudEvents Metadata:** Publishes to `TPROXY_BRIDGE_TOPIC_OUT` (QoS 0) with `ContentType: application/octet-stream` and MQTT v5 user properties: `ce-specversion` (`1.0`), `ce-id` (ULID), `ce-type` (`tproxy.transport.batch`), `ce-source` (`tproxy.<TPROXY_DAQ_ID>`), and `txratehz`.

### Backpressure & Backfill Workers (`publisherWorker` / `backfillPublisherWorker`)

* **Live Outbound Queue (`outboundChan`, capacity 10):** Served by 3 concurrent `publisherWorker` goroutines with a 1-second publish timeout.
* **Backfill Queue (`backfillChan`, capacity 10,000):** When `outboundChan` is full, the oldest queued batch is shifted into `backfillChan` (dropping permanently only if `backfillChan` is also full). `backfillPublisherWorker` waits until `outboundChan` is empty, publishes one backfill batch (1-second timeout), and paces subsequent backfill publishes at 5-second intervals.

### Inbound Unpacking & Optional Topic Prefix (`inboundProcessorWorker`)

* **Decryption & Bounded Decompression:** Reads from `inboundChan` (capacity 100), splits the 12-byte nonce, decrypts with `ChaCha20-Poly1305`, and decompresses via `zlib` with an `io.LimitReader` cap of `1 MiB` (`1024 * 1024` bytes) to guard against zip bombs.
* **Unpacking & Re-publish:** Iterates length-prefixed frames and publishes each raw payload (QoS 0, 2-second timeout) to:
  * `<topic>` when `TPROXY_UNPACK_TOPIC_PREFIX` is empty.
  * `<TPROXY_UNPACK_TOPIC_PREFIX>/<topic>` when set (e.g., `tscan/in` to route unpacked telemetry through `tscan`).

### Bandwidth Monitoring & HTTP Endpoints

* **Bandwidth Monitor (`bandwidthMonitorWorker`):** Logs 1-minute, daily, and monthly outbound/inbound byte and MB totals plus compression reduction percentage every 60 seconds.
* **HTTP Server (`TPROXY_HOST:TPROXY_PORT`, default `0.0.0.0:8081`):**
  * `GET /health`: Returns `200 OK` for Kubernetes liveness/readiness probes.
  * `POST /events/inbound`: Logs request metadata, parses an incoming HTTP CloudEvent, extracts the `destpath` extension attribute, marshals the event JSON, enqueues it to `localBatchChan`, and returns `204 No Content` (`400 Bad Request` on parse error).

### Container & CI/CD Build (`code/Dockerfile`, `.github/workflows/tproxy-build.yml`)

* Multi-stage `Dockerfile`: builds a static binary (`CGO_ENABLED=0 GOOS=linux go build -trimpath`) on `golang:1.22-alpine` and copies it with CA certificates into a `scratch` image running as non-root `USER 65534:65534`.
* GitHub Actions workflow builds multi-platform images (`linux/amd64`, `linux/arm64`) on pushes/PRs to `main` and pushes `ghcr.io/noaa-pmel/tproxy/tproxy:<VERSION>` and `:latest` on non-PR builds.

---

## 4. Configuration Reference

### Environment Variables (`code/main.go`)

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `TPROXY_HOST` | `0.0.0.0` | HTTP server bind address |
| `TPROXY_PORT` | `8081` | HTTP server TCP port (`/health`, `/events/inbound`) |
| `TPROXY_DAQ_ID` | `default` | Identifier used in outbound `ce-source` (`tproxy.<id>`) |
| `TPROXY_LOG_LEVEL` | `INFO` | Log verbosity setting |
| `TPROXY_TRANSMISSION_RATE_HZ` | `5.0` | Batch flush frequency in Hz |
| `TPROXY_MQTT_BROKER` | `mosquitto.default` | Local MQTT broker hostname |
| `TPROXY_MQTT_PORT` | `1883` | Local MQTT broker TCP port |
| `TPROXY_MQTT_CLIENT_ID` | `tproxy-<ulid>` | MQTT client identifier |
| `TPROXY_LOCAL_INTERCEPT_TOPICS` | `""` | Comma-separated local topic filters to intercept (shared group `proxy_group`) |
| `TPROXY_BRIDGE_TOPIC_OUT` | `tproxy/transport/out` | Bridge topic for outbound encrypted batches |
| `TPROXY_BRIDGE_TOPIC_IN` | `tproxy/transport/in` | Bridge topic for inbound encrypted batches |
| `TPROXY_UNPACK_TOPIC_PREFIX` | `""` | Optional prefix prepended to unpacked inbound topics (e.g., `tscan/in`) |
| `TPROXY_AES_ENCRYPTION_KEY` | `""` | Shared 32-byte ChaCha20-Poly1305 key (must match remote peer) |

### Kubernetes Resource Baselines (`base/`)

* `tproxy` `Deployment`: `replicas: 1`, image `ghcr.io/noaa-pmel/tproxy/tproxy:0.1.0`, `imagePullSecrets: [ghcr-ro-secret]`, container port `8081`, requests `250m` CPU / `512Mi` memory, limits `500m` CPU / `1Gi` memory.
* `tproxy` `Service`: Exposes TCP port `80` targeting container port `8081`.
* `tproxy-hpa` `HorizontalPodAutoscaler`: `minReplicas: 1`, `maxReplicas: 5`, target average CPU utilization `70%`.
* **Overlays (`mspmain01-system` & `pmel-dev-system`):** Use Kustomize `configMapGenerator` (`name: tproxy`) to trigger pod rollouts on config changes, and a strategic merge patch to reuse the existing `telemetry-proxy-secret` `SealedSecret` (`encryption_key`) without re-sealing.

---

## 5. Cutover Notes & Open Items

* **Coordinated Edge/Server Cutover:** Because `tproxy` replaces `telemetry-proxy-go`'s JSON `[]BatchItem` framing with length-prefixed binary framing, edge (`mspmain01-system`) and server (`pmel-dev-system`) deployments must be upgraded together.
* **Environment Variable Prefix Shift:** Deployments must map ConfigMap/Secret keys to `TPROXY_*` rather than `PROXY_*`. Existing `ConfigMap` key names (`mqtt_broker`, `bridge_topic_out`, etc.) and `SealedSecret` (`telemetry-proxy-secret`) remain compatible.
* **Optional `tscan` Integration:** On the server overlay (`pmel-dev-system`), setting `unpack_topic_prefix=tscan/in` in `configMapGenerator` routes unpacked edge telemetry into `tscan` before downstream consumption. Edge-side `tscan` deployment is deferred.