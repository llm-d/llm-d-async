# Deployment


To deploy the Async Processor into your K8S cluster, follow these steps:
- Create an `.env` file with `export` statements overrides. E.g.:
```bash
IMAGE_TAG_BASE=<if needed to override for a private registry>
DEPLOY_LLM_D=false
DEPLOY_REDIS=false
DEPLOY_PROMETHEUS=false
AP_IMAGE_PULL_POLICY=Always
```
- Run:
```bash
make deploy-ap-on-k8s
```
- To test a request with the `redis-pubsub` transport, use the request and result
  channel names from your transport configuration (the examples below use
  `request-queue` and `result-queue`). For the recommended `redis-sortedset`
  transport, use a [producer](development.md#development) instead of `PUBLISH`.
    - Subscribing to the result channel (different terminal window):
    ```bash
       export REDIS_IP=....
       kubectl run -i subscriberbox --rm --image=redis --restart=Never -- /usr/local/bin/redis-cli -h "$REDIS_IP" SUBSCRIBE result-queue
    ```
    - Publishing a request, replacing `food-review-1` with a model served by your
      inference gateway. Direct broker messages must use the
      [internal wire format](transports.md#internal-wire-format):
    ```bash
       export REDIS_IP=....
       export MODEL=food-review-1
       DEADLINE=$(($(date +%s) + 300))
       REQUEST="{\"request_kind\":\"plain\",\"data\":{\"id\":\"testmsg\",\"payload\":{\"model\":\"$MODEL\",\"prompt\":\"Hi, good morning\",\"max_tokens\":16},\"deadline\":$DEADLINE}}"
       kubectl run --rm -i publishmsgbox --image=redis --restart=Never -- /usr/local/bin/redis-cli -h "$REDIS_IP" PUBLISH request-queue "$REQUEST"
     ```

## Command Line Parameters

**Core:**

| Flag | Default | Description |
|------|---------|-------------|
| `concurrency` | `64` | Number of concurrent workers (per pool if unspecified). The processor is I/O-bound (each worker holds one in-flight request for its full duration), so in-flight concurrency caps throughput — see [Queues, Topics, and Worker Pools](../README.md#queues-topics-and-worker-pools). |
| `gate-wait-timeout` | `5m` | Maximum time a worker parks one request at a pool gate before recoverably re-enqueueing it. Independent of `request-timeout`; `0` waits until the request's own deadline. |
| `transport` | `redis-pubsub` | The transport (message queue) implementation. One of `redis-pubsub` (**deprecated**: it still works but will be removed in a future release), `redis-sortedset`, `gcp-pubsub`, `sql` (**experimental**). Gating is configured per queue/topic via `gate_type` in the transport config (this replaces the former `gcp-pubsub-gated` implementation). |
| `transport-config` | — | Inline JSON transport configuration. See [Transport Configuration](transports.md#transport-configuration). Mutually exclusive with `transport-config-file`; exactly one of the two is required. |
| `transport-config-file` | — | Path to a JSON file with the transport configuration. Mutually exclusive with `transport-config`. |
| `transport-url-file` | — | Path to a file containing the Redis or SQL URL. Used when the transport config does not set a non-empty `url`; takes precedence over `REDIS_URL` or `SQL_URL`. Requires `redis-pubsub`, `redis-sortedset`, or `sql`. |
| `transport-config-watch-interval` | `0` | For `redis-sortedset` only, periodically reloads the `queues` field from `transport-config-file`. The file must contain a complete valid transport configuration. Changes to other transport fields, including the URL from `--transport-url-file`, require a restart. |
| `pool-config-file` | — | Path to the JSON worker pool definitions. If omitted, a single `"default"` worker pool is created with concurrency determined by the global `concurrency` flag. See [Worker Pools Configuration](#worker-pools-configuration). |
| `request-merge-policy-config-file` | — | Path to the JSON request merge policy specification (`type` and `parameters`). If not specified, defaults to the `random-robin` policy. The older `--request-merge-policy-config` name is a deprecated alias. |
| `transform-config-file` | — | Path to the JSON request body transform configuration. Empty disables transforms. See [Request Body Transform Reference](request-body-transforms.md#request-body-transform-reference). |

**Gating and Prometheus:**

| Flag | Default | Description |
|------|---------|-------------|
| `prometheus-url` | — | Prometheus server URL for metric-based gates (e.g., http://localhost:9090). Required when using metric-based gates (`prometheus-saturation`, `prometheus-budget`, `prometheus-query`). For Google Managed Prometheus (GMP), point this directly at the GMP endpoint (e.g. `https://monitoring.googleapis.com/v1/projects/PROJECT/location/global/prometheus`); the processor authenticates with GCP Application Default Credentials — no sidecar or proxy required. GMP URLs must be `https://` and must have usable ADC: gate creation fails closed with an actionable error otherwise, and authentication failures are not cached, so once credentials are fixed the config-reload retry picks them up without a restart. |
| `prometheus-cache-ttl` | `5s` | TTL for cached Prometheus metric sources (e.g. `1m`, `0s` to disable). Increasing this reduces Prometheus load but also reduces the responsiveness of dispatch gates to metric changes. With multiple replicas, each process has an independent cache: at peak gate-evaluation rate `A` per replica, an aligned open reading can create approximately `replicas × A × TTL` stale-open opportunities after the source closes. Choose the smallest TTL the metric backend can sustain; the default is not an aggregate safety bound. Counted `endpoint-scrape` admission requires a positive TTL. |
| `prometheus-bearer-token-file` | — | Path to a file holding a bearer token sent with every Prometheus query. The file must exist at startup and is re-read on each request, so rotated tokens (e.g. projected service account tokens) apply without a restart. Use an `https://` `prometheus-url` with it; over `http://` the token is sent unencrypted. |
| `prometheus-ca-cert` | — | Path to a CA certificate file (PEM) for verifying the Prometheus server. Must exist at startup; reloaded when the file changes. For a `prometheus-url` pointing at Google Managed Prometheus, this flag alone does not carry credentials and overrides GMP's ADC authentication — gate queries would get HTTP 401 unless `prometheus-bearer-token-file` is set too, so the binary fails at startup rather than send unauthenticated queries. To keep ADC on GMP, omit both flags. |

These two flags let metric gates query a Prometheus API that requires a bearer token and a private CA, such as OpenShift's Thanos Querier. On OpenShift, grant the Async Processor's service account `cluster-monitoring-view` (cluster-wide metrics read), set `prometheus-url` to `https://thanos-querier.openshift-monitoring.svc:9091`, and point the flags at the service account mount (`/var/run/secrets/kubernetes.io/serviceaccount/token` and `.../service-ca.crt`). In the Helm chart these are `ap.prometheusAuth.bearerTokenFile` and `ap.prometheusAuth.caCertFile`. The chart only passes the paths; it does not mount the files, so on other platforms provide them through your own volume.

**Timeouts and draining:**

| Flag | Default | Description |
|------|---------|-------------|
| `request-timeout` | `5m` | Timeout for one inference attempt. An attempt it cuts off is retried with backoff while the request's own deadline is ahead; only the deadline ends a request as `DEADLINE_EXCEEDED`. A `redis-sortedset` or `sql` queue can set its own with [`request_timeout_seconds`](transports.md). |
| `drain-timeout` | `2m` | Maximum time to wait for in-flight requests to complete after SIGTERM. |

`request-timeout` trade-off: a generation that needs longer than `request-timeout` never completes. Each attempt is cut off and retried until the request's own deadline, and every attempt holds a worker slot for the full timeout; with the `5m` default and a 24h deadline that is about 250 attempts. Set `request-timeout` above the longest generation you expect.

**Ports and endpoints:**

| Flag | Default | Description |
|------|---------|-------------|
| `metrics-port` | `9090` | Port serving Prometheus metrics. |
| `metrics-endpoint-auth` | `true` | Enables authentication and authorization of the metrics endpoint. |
| `health-port` | `8081` | The health probe port. |
| `metrics-backlog-poll-interval` | `15s` | Interval to poll the broker for queue backlog metrics (`0` disables). Only applies to transports that support it (`redis-sortedset`, `gcp-pubsub`, `sql`). |

The Helm chart can create an optional NetworkPolicy that allows ingress to the health and metrics ports. It is disabled by default; set `ap.networkPolicy.enabled=true` to create it. When enabled, the policy allows those ports from any source.

**TLS (inference gateway, Redis/Valkey, and PostgreSQL):**

| Flag | Default | Description |
|------|---------|-------------|
| `tls-ca-cert` | — | Path to CA certificate file (PEM) for verifying the inference gateway. |
| `tls-cert` / `tls-key` | — | Paths to client certificate/key files (PEM) for mTLS. Must be provided together. |
| `tls-insecure-skip-verify` | `false` | Skip TLS certificate verification (dev/test only). |
| `tls-min-version` | `1.3` | Minimum TLS version for the inference gateway, Redis/Valkey, and PostgreSQL. |

`tls-ca-cert`, `tls-cert`, and `tls-key` apply only to the inference gateway. Async checks them when dispatching requests, but no more often than once every 5 seconds. When their contents change, Async builds a new HTTP transport for new TLS handshakes, closes idle connections from the old transport, and lets in-flight requests finish on the old transport. A rotated mounted Secret therefore applies without restarting the Async pod.

`tls-min-version` does not enable TLS. Use `https://` for the inference gateway,
`rediss://` for Redis/Valkey, and PostgreSQL `sslmode=require`, `sslmode=verify-ca`,
or `sslmode=verify-full`. PostgreSQL `sslmode=prefer` (the default when omitted)
and `sslmode=allow` are rejected because they can use plaintext. With the TLS 1.3
default, Async cannot connect to an
endpoint that supports only TLS 1.2, such as an older Redis server. Set
`--tls-min-version=1.2`, or Helm value `ap.tls.minVersion: "1.2"`, for that
endpoint. For PostgreSQL without TLS, use `sslmode=disable`.

**Logging:**

| Flag | Default | Description |
|------|---------|-------------|
| `v` | `2` | Log level verbosity. |
| `zap-*` | — | Standard controller-runtime zap flags (`zap-devel`, `zap-encoder`, `zap-log-level`, `zap-stacktrace-level`, `zap-time-encoding`). |
| `otel-json-logs` | `false` | Write logs to stdout as OpenTelemetry JSON records instead of the `zap-encoder` format. See [OpenTelemetry JSON Logs](observability.md#opentelemetry-json-logs). |

> **Deprecated:** The per-backend flags — `--message-queue-impl`, `--redis.url`, `--redis.*`, `--redis.ss.*`, `--pubsub.*`, `--redis-tracing`, and `--request-merge-policy-config` — still work for backwards compatibility but are deprecated. When used, the processor logs a warning and translates them into the transport config. `--transport`/`--transport-config` take precedence when both are set. The legacy flags are documented per backend under [Implementations](transports.md#implementations).

## Worker Pools Configuration

When using multiple queues or topics, the worker capacities and pool-level gates for named pools can be configured via a dedicated worker pools file (`--pool-config-file`).

**JSON Schema:**
```json
[
  {
    "id": "qwen-pool",
    "workers": 4,
    "gate_type": "local-max-concurrency",
    "gate_params": {
      "limit": "2"
    }
  }
]
```

**Fields:**
- `id` (required): Unique pool identifier referenced by queue/topic configurations.
- `workers` (required): Number of concurrent workers dedicated to this pool. Must be positive.
- `gate_type` (optional): The type of dispatch gate to apply to the pool (e.g. `local-max-concurrency`, `prometheus-saturation`, `response-feedback`).
- `gate_params` (optional): Key-value parameters configuring the gate.
- `deadline_scaling` (optional): **Experimental.** Publishes `llm_d_async_async_pool_deadline_required_replicas` for the pool (see [Deadline Scaling](deadline-scaling.md#worker-pools)), on the `redis-sortedset` and `sql` transports only; on other transports, or with backlog polling off, the processor logs a warning and ignores it. Fields: `throughput_rps` (items one replica finishes per second; a queue's own `deadline_scaling.throughput_rps` overrides it for that queue), `cold_start_seconds`, `max_replicas`, and optional `safety_factor` in (0, 1].
