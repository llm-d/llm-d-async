# Observability


## Prometheus Metrics

The Async Processor exposes Prometheus metrics under the `llm_d_async` subsystem on the metrics port (default `9090`). Per-queue metrics carry `queue_id`, `queue_name`, and `pool_name` labels unless noted otherwise.

For deployments with more than one processor, see the
[multi-replica aggregation contract](metrics-aggregation.md) before combining
series across pods. Process-local state generally uses `sum`; shared broker
observations such as backlog must be deduplicated.

**Request lifecycle:**

| Metric | Type | Description |
|--------|------|-------------|
| `llm_d_async_async_request_total` | Counter | New async requests (first attempt only) |
| `llm_d_async_async_dispatched_requests_total` | Counter | Downstream inference dispatch attempts, including retries. Apply `rate()` to observe actual admitted request rate. |
| `llm_d_async_async_successful_requests_total` | Counter | Requests that received a successful inference response |
| `llm_d_async_async_tokens_total` | Counter | Tokens processed by successfully-dispatched requests, by `direction`: `input` (prompt_tokens) and `output` (completion_tokens). Parsed best-effort from the OpenAI `usage` object in 2xx response bodies; no-op when usage is absent or the body is not parseable (e.g. streaming responses). Non-OpenAI gateways undercount by design. |
| `llm_d_async_async_failed_requests_total` | Counter | Requests that failed with a fatal or non-retryable error |
| `llm_d_async_async_shedded_requests_total` | Counter | Requests shedded due to rate limiting (429 / capacity) |
| `llm_d_async_async_exceeded_deadline_requests_total` | Counter | Requests that exceeded their deadline before completion |
| `llm_d_async_async_request_retries_total` | Counter | Retry attempts |

**Latency and deadlines:**

| Metric | Type | Description |
|--------|------|-------------|
| `llm_d_async_async_message_latency_time_millis` | Histogram | End-to-end message latency in milliseconds (publish to successful processing). Only registered when the transport supports message latency (GCP Pub/Sub only). |
| `llm_d_async_async_inference_latency_time_millis` | Histogram | Time in milliseconds spent calling `llm-d-router` (or other inference gateway), measured around each request attempt. Isolates "model time" from "queue time". Always registered. Carries a trace exemplar; see [Trace exemplars](#trace-exemplars). |
| `llm_d_async_async_queue_residence_time_millis` | Histogram | Time in milliseconds a message spent buffered in-process, from broker ingestion until a worker pulled it for processing. Measures the async delay introduced by the system (queue time). Always registered. |
| `llm_d_async_async_deadline_proximity_millis` | Histogram | Snapshot histogram of time in milliseconds remaining until each queued item's deadline, rebuilt once per backlog poll from exact cumulative counts per bucket (`le="0.0"` holds items past their deadline but still queued, `le="0"` when Prometheus 2.x scrapes the classic text format; higher buckets are cumulative, so every item counts in each bucket it expires in). `redis-sortedset` and `sql` transports only; Cloud Pub/Sub cannot expose per-item deadlines. Because each poll replaces the snapshot, the series is not monotonic — `rate()` is meaningless; use `histogram_quantile` per scrape. The `_sum` is estimated from bucket midpoints. |
| `llm_d_async_async_deadline_required_replicas` | Gauge | **Experimental.** Replicas a queue needs to finish its queued items before their deadlines, not rounded (0.4 is 40% of one replica's time), recomputed independently by each processor during its backlog poll from the deadline-proximity counts and the queue's [`deadline_scaling`](deadline-scaling.md) settings. Use `max()` to de-duplicate processor replicas' independently timed snapshots. The value is per queue, so it is right only when each queue has its own deployment; for queues that share one, use the pool gauge below. Meant as a KEDA trigger with threshold 1. Carries only `queue_id` and `queue_name`. |
| `llm_d_async_async_pool_deadline_required_replicas` | Gauge | **Experimental.** Replicas a worker pool's deployment needs to finish the queued items of all its queues before their deadlines: as the per-queue gauge, but with B(t) / R summed across the pool's queues before the division by (t − C) · s, using the pool's `deadline_scaling` settings and a queue's own `throughput_rps` where it has one. A failed deadline read on any of the pool's queues drops the series for that poll (see `ignoreNullValues` in [Deadline Scaling](deadline-scaling.md#scaling-with-keda)); a pool with no queues reads 0. Only pools with [`deadline_scaling`](deadline-scaling.md#worker-pools), on the `redis-sortedset` and `sql` transports. Carries only `pool_name`; aggregate processor replicas with `max()`. |

**Capacity and backlog:**

| Metric | Type | Description |
|--------|------|-------------|
| `llm_d_async_async_queue_depth` | Gauge | Requests received from the broker and buffered in-process awaiting an available worker |
| `llm_d_async_async_gate_waiting_requests` | Gauge | Requests currently held by workers waiting for the pool dispatch gate to admit them (blocked in gate-wait). |
| `llm_d_async_async_inflight_requests` | Gauge | Requests currently being processed by workers (dispatched to inference, awaiting a response) |
| `llm_d_async_async_broker_backlog` | Gauge | Undelivered/pending messages held by the broker queue (polled every `metrics-backlog-poll-interval`; `redis-sortedset`, `sql`, and `gcp-pubsub` only). A zero is trustworthy only when the matching source-availability gauge is `1`. Replicas independently poll the same logical queue, so use `max` rather than `sum` to deduplicate successful observations. The result is not an exact instantaneous depth because poll times can differ. |
| `llm_d_async_async_broker_backlog_source_available` | Gauge | `1` when the most recent broker-backlog read succeeded; `0` when the source was unavailable or errored. |
| `llm_d_async_async_unrecognized_requests` | Gauge | Requests held in Redis because the processor does not know their `request_kind` (extra label), for example after a rollback; `redis-sortedset` only. See [Durable dequeue](guides/durable-dequeue.md#requests-of-a-newer-version). |
| `llm_d_async_async_pool_worker_limit` | Gauge | Configured worker concurrency limit for a pool (carries only the `pool_name` label). Compare against `llm_d_async_async_inflight_requests` to compute worker utilization. |

**Gates:**

| Metric | Type | Description |
|--------|------|-------------|
| `llm_d_async_async_dispatch_budget` | Gauge | Last normalized dispatch budget [0.0–1.0] returned by this replica's queue-gate evaluation. It represents the gate's estimate of available capacity and is applied locally by this replica; `0` closes dispatch. Keep `pod` when diagnosing replicas and do not sum this gauge. |
| `llm_d_async_async_gate_wait_requeues_total` | Counter | Recoverable requeues caused by the configured pool gate wait timeout. Public request deadlines and shutdown requeues are excluded. |
| `llm_d_async_async_drain_limit_rps` | Gauge | Maximum dispatch-attempt RPS in the valid lease seen by the most recent gate evaluation. Zero with observed `lease_valid=1` is an explicit pause. Carries only `pool_name`. |
| `llm_d_async_async_drain_limit_lease_valid` | Gauge | `1` when the most recent gate evaluation observed a valid, unexpired external drain-limit lease; otherwise `0`. This observation does not self-expire while no requests evaluate the gate; combine it with `valid_until_seconds > time()` for current validity. Carries only `pool_name`. |
| `llm_d_async_async_drain_limit_valid_until_seconds` | Gauge | Unix timestamp when the most recently observed valid external drain-limit lease expires, or zero when that evaluation observed no valid lease. The drain-limit gauges initialize to zero/invalid when the gate starts. Carries only `pool_name`. |
| `llm_d_async_async_gate_decisions_total` | Counter | Count of gate decisions that prevented dispatch, by `reason`: `gate_closed` (no dispatch budget), `quota_exhausted` (a quota gate in blocking mode refused an over-quota request; a saturation gate holding an overflow-classified request is `gate_closed`), `dropped` (gate permanently rejected the request), `error` (gate evaluation failed). `quota_exhausted`, `dropped` and `error` count individual messages refused after being dequeued. `gate_closed` counts those plus every dequeue round in which the budget shrank the batch to zero — the way budget-based gates (`prometheus-budget`/`-saturation`/`-query`) shed work *before* a message is dequeued — so its rate reflects throttled dispatch opportunities, not messages. All four `reason` series are created at 0 when a queue or gated worker pool starts, so a query returns 0 rather than an empty vector. |
| `llm_d_async_async_gate_metric_value` | Gauge | Raw metric value a metric-based gate (`prometheus-saturation`/`-budget`/`-query`) last read — the number compared against the threshold below. For the saturation gate this is `1 - saturation`. |
| `llm_d_async_async_gate_metric_threshold` | Gauge | Threshold the value above is compared against. The gate closes when `value <= threshold`, which is what drives `async_dispatch_budget` to 0. |
| `llm_d_async_async_gate_metric_source_available` | Gauge | Whether the gate's last evaluation got a reading from any metric source (1) or fell back to `fallback` (0) |
| `llm_d_async_async_gate_instance_metric_value` | Gauge | Last usable reading for one configured metric gate. |
| `llm_d_async_async_gate_instance_metric_threshold` | Gauge | Threshold compared with that instance's reading. |
| `llm_d_async_async_gate_instance_metric_source_available` | Gauge | Whether that instance obtained a reading (1) or used its fallback (0). During fallback, its value and threshold retain the last usable sample. |
| `llm_d_async_async_feedback_window` | Gauge | Current per-band concurrency limit maintained by a `response-feedback` pool gate. Keyed by `pool_name` and `band`. |
| `llm_d_async_async_feedback_paused` | Gauge | `1` when a `response-feedback` band was paused for `429`/`502`/`503`/`504` backoff on its last admission check or outcome; `0` otherwise. Does not self-clear while idle with no admission checks or outcomes. Keyed by `pool_name` and `band`. |

**Labels:**

| Label | Description |
|-------|-------------|
| `queue_id` | Queue identifier. For `redis-sortedset` and `sql`, from the queue config `id` field (defaults to the queue name); other transports use the queue name / subscriber ID. |
| `queue_name` | Logical queue name (Redis sorted set name, channel name, or Pub/Sub subscriber ID) |
| `pool_name` | Async worker pool that owns the series; it never identifies the InferencePool queried by a gate |
| `reason` | Gate-decision reason (only on `async_gate_decisions_total`): `gate_closed`, `quota_exhausted`, `dropped`, `error` |
| `inference_pool` | InferencePool a gate queries (on both the `async_gate_metric_*` and `async_gate_instance_metric_*` gauges), from the gate's `pool` param. Empty when the gate does not name one. |
| `gate_type` | Configured metric gate type on the instance gauges, for example `prometheus-query`. |
| `gate_index` | Zero-based child positions from the root, separated by dots. The root uses an empty string. For a composite inside `wait-on-refuse`, its two children are `0.0` and `0.1`. Reordering children changes their indexes. |
| `direction` | Token direction (only on `async_tokens_total`): `input` or `output` |
| `band` | Per-band key (`classification:tier`, for example `overflow:batch`) on `async_feedback_window` and `async_feedback_paused` |

The four-label `async_gate_metric_*` gauges keep their v1 label names. An `endpoint-scrape` gate reports its queue and worker-pool labels on both gauge families. With `admission: counted`, the instance value is the free-slot estimate from the last successful scrape and the threshold is zero.
Gates with the same owner and inference pool share the last usable value and threshold, and the availability of the last evaluation.
Use the six-label instance gauges to distinguish children of a composite, including two gates of the same type.
Replacing or removing a sorted-set queue retires its instance series. Retiring an individual gate leaves the shared gauges intact for its siblings.
The number of instances is bounded by the configured gate tree.


`pool_name` always names the **async worker pool** that owns the series, never the
InferencePool a gate happens to query — that is what `inference_pool` is for. Every
per-queue series therefore carries the same `queue_id`/`queue_name`/`pool_name`
triple and joins on it, including the gate gauges. A **pool-level** gate (one
configured on a worker pool rather than a queue) has no single queue, so its gauges
and `async_gate_decisions_total` counter carry an empty `queue_id` and `queue_name`
and are keyed by `pool_name` alone (except when a `response-feedback` pool gate runs
pre-claim on `redis-sortedset`, where pre-claim refusals are recorded with the
evaluating queue's `queue_id` and `queue_name`). The pool worker limit, the leased drain-limit
gauges and `async_pool_deadline_required_replicas` are always keyed by `pool_name` alone.
Among per-queue series, `async_deadline_required_replicas` is the exception: it is keyed by
`queue_id` and `queue_name` alone, since a sum of it by pool over-counts.

**Example PromQL queries:**

```promql
# Actual downstream dispatch-attempt rate by async worker pool
sum by (pool_name) (rate(llm_d_async_async_dispatched_requests_total[30s]))

# Broker backlog only where the most recent source read is trustworthy
llm_d_async_async_broker_backlog
and
(llm_d_async_async_broker_backlog_source_available == 1)

# Requested cap, validity, and remaining lease lifetime by pool
llm_d_async_async_drain_limit_rps
and
(llm_d_async_async_drain_limit_lease_valid == 1)
and
(llm_d_async_async_drain_limit_valid_until_seconds > time())

# Remaining lease lifetime (negative means the last-observed lease has expired)
llm_d_async_async_drain_limit_valid_until_seconds - time()

# Per-queue success ratio over the last 5 minutes
rate(llm_d_async_async_successful_requests_total[5m]) / rate(llm_d_async_async_request_total[5m])

# Which queues are getting rate-limited?
rate(llm_d_async_async_shedded_requests_total[5m])

# Retry ratio by queue
rate(llm_d_async_async_request_retries_total[5m]) / rate(llm_d_async_async_request_total[5m])

# p95 llm-d-router / inference gateway latency by queue (model time, excluding queue time)
histogram_quantile(0.95, sum by (queue_name, le) (rate(llm_d_async_async_inference_latency_time_millis_bucket[5m])))

# p95 queue residence time by queue (async delay, excluding model time)
histogram_quantile(0.95, sum by (queue_name, le) (rate(llm_d_async_async_queue_residence_time_millis_bucket[5m])))

# Worker utilization per pool across replicas
sum by (pool_name) (llm_d_async_async_inflight_requests)
/
sum by (pool_name) (llm_d_async_async_pool_worker_limit)

# Why is a queue's gate closed? The gauges join on the queue triple, so you can
# put the budget, the value it came from, and the threshold on one panel.
llm_d_async_async_dispatch_budget
llm_d_async_async_gate_metric_value
llm_d_async_async_gate_metric_threshold

# Headroom per configured gate. Suppress stale readings while its source is unavailable.
(llm_d_async_async_gate_instance_metric_value - llm_d_async_async_gate_instance_metric_threshold)
and (llm_d_async_async_gate_instance_metric_source_available == 1)

# Throttling rate against the pool it is throttling
sum by (pool_name) (rate(llm_d_async_async_gate_decisions_total{reason="gate_closed"}[5m]))

# Aggregate response-feedback concurrency window per pool and band, and bands paused on backoff
sum by (pool_name, band) (llm_d_async_async_feedback_window)
max by (pool_name, band) (llm_d_async_async_feedback_paused) == 1
```

### Trace exemplars

`llm_d_async_async_inference_latency_time_millis` attaches the request's trace to
each observation as a Prometheus exemplar when the trace is sampled: `trace_id`,
plus the `span_id` of the request's `process-request` span (see
[OpenTelemetry Tracing](#opentelemetry-tracing)). Grafana turns it into a link
from a point on a latency panel to that trace when the Prometheus data source has
an exemplar link to the traces backend. The chart's dashboard
(`charts/llm-d-async/dashboards/llm-d-async.json`) shows them on the p99 line of
its Inference Latency panel.

- **The scrape must use OpenMetrics.** The metrics endpoint serves it to scrapers
  that ask for it, and Prometheus does by default; others get the classic text
  format as before. No series is renamed, since every counter already ends in
  `_total`. On Prometheus 2.x, an OpenMetrics scrape stores whole-number bucket
  bounds as `le="10.0"` rather than `le="10"` (Prometheus 3 stores `10.0` either
  way), which only matters to queries that match `le` exactly, such as
  `le="0"` on `llm_d_async_async_deadline_proximity_millis`, which becomes
  `le="0.0"`.
- **Prometheus must store exemplars.** It drops them unless it runs with
  `--enable-feature=exemplar-storage`.

## OpenTelemetry Tracing

The Async Processor supports distributed tracing via [OpenTelemetry](https://opentelemetry.io/). When enabled, it exports traces to an OTLP-compatible collector (e.g., Jaeger, Grafana Tempo, OpenTelemetry Collector).

**Spans emitted:**

| Span Name | Description |
|-----------|-------------|
| `process-request` | Per-request span covering validation, dispatch, and result routing |
| `http-request` | Child span for the outgoing HTTP call to `llm-d-router` (via `otelhttp`) |
| `re-enqueue` | Linked span created when a request is re-enqueued during graceful shutdown |

**Span attributes:**

The GenAI model attribute uses OpenTelemetry semantic conventions
[`v1.41.0`](https://pkg.go.dev/go.opentelemetry.io/otel/semconv/v1.41.0).
The request ID attribute matches llm-d-router's `gen_ai.request.id` extension;
internal attributes use the `llm_d.async.*` namespace.

| Attribute | Deprecated alias | Description |
|-----------|------------------|-------------|
| `gen_ai.request.id` | `request.id` | Request identifier on `process-request` and `re-enqueue` spans |
| `gen_ai.request.model` | — | The request's `model` field on `process-request` spans, or else a non-empty string `model` from the request payload; omitted when neither is set |
| `llm_d.async.queue.id` | `queue.id` | Queue identifier (matches Prometheus `queue_id` label); omitted when empty |
| `llm_d.async.queue.name` | `queue.name` | Queue name (matches Prometheus `queue_name` label); omitted when empty |
| `llm_d.async.retry_count` | `retry.count` | Current retry attempt (0 for first attempt) |
| `llm_d.async.error.category` | `error.category` | Error classification on failure (`RATE_LIMIT`, `SERVER_ERROR`, `UNKNOWN`, etc.) |

Deprecated aliases are emitted alongside the new attributes with identical values
for one release, then removed. Update trace queries and dashboards to use the new
attribute names during this migration window.

**Trace context propagation:**

Producers can inject W3C Trace Context (`traceparent`/`tracestate`) and Baggage into the request's `metadata` field. The processor extracts it and creates child spans under the producer's trace, enabling end-to-end distributed tracing across the queue boundary.

```json
{
    "id": "req-123",
    "deadline": 1764045130,
    "payload": {"model": "my-model", "prompt": "hello"},
    "metadata": {
        "traceparent": "00-a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6-1234567890abcdef-01"
    }
}
```

The processor also injects trace context into outgoing inference requests via W3C headers, so `llm-d-router` can continue the trace.

**Log correlation:**

From the start of its `process-request` span, a request's log lines carry the span's `trace_id` and `span_id`, the keys `llm-d-router` logs, so a query by `trace_id` returns the lines of both components for one request. With tracing disabled the keys are absent.

**Configuration:**

Tracing is controlled via standard OpenTelemetry environment variables. Set `OTEL_EXPORTER_OTLP_ENDPOINT` to enable; leave it empty to disable (no-op).

| Environment Variable | Description | Default |
|---------------------|-------------|---------|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | OTLP gRPC collector endpoint (e.g., `http://jaeger:4317`). Empty disables tracing. | _(disabled)_ |
| `OTEL_EXPORTER_OTLP_INSECURE` | Use plaintext gRPC connection | SDK default (secure); Helm chart sets `true` |
| `OTEL_SERVICE_NAME` | Service name for traces, and `service.name` of [OpenTelemetry JSON logs](#opentelemetry-json-logs) | `llm-d-async` |
| `OTEL_TRACES_SAMPLER` | Sampling strategy (`always_on`, `parentbased_traceidratio`, etc.) | SDK default (`parentbased_always_on`); Helm chart sets `parentbased_traceidratio` |
| `OTEL_TRACES_SAMPLER_ARG` | Sampling ratio (0.0–1.0) | Helm chart sets `1.0` |

The binary itself reads `OTEL_EXPORTER_OTLP_ENDPOINT` and `OTEL_SERVICE_NAME`; the remaining variables are handled by the OpenTelemetry SDK, and the defaults shown as "Helm chart sets" apply when deploying with the provided chart.

**Redis command tracing:**

- `enable_tracing` (transport config): Enable per-command Redis tracing spans via `redisotel`. Produces high span volume — use only for debugging. Default: `false`. Set it in the Redis `--transport-config` (the older `--redis-tracing` CLI flag is a deprecated alias).

**Helm chart:**

```yaml
ap:
  otel:
    endpoint: "http://jaeger:4317"  # leave empty to disable
    insecure: true
    sampler: "parentbased_traceidratio"
    samplerArg: "1.0"
    redisTracing: false
```

## OpenTelemetry JSON Logs

With `--otel-json-logs` (off by default), the processor writes each log line to stdout as the OpenTelemetry JSON record that `llm-d-router` writes ([`docs/otel-json-stdout.md`](https://github.com/llm-d/llm-d-router/blob/main/docs/otel-json-stdout.md) there), so one collector mapping covers both components. Without the flag, logs keep zap's format on stderr, set by the `--zap-*` flags.

| Field | Value |
|-------|-------|
| `timestamp` | RFC 3339 time in UTC |
| `severity_text`, `severity_number` | `DEBUG`/5 for `V(1)` and above, `INFO`/9 for `V(0)`, `ERROR`/17 for errors |
| `body` | The log message |
| `service.name` | `OTEL_SERVICE_NAME`, or `llm-d-async` when it is unset: the service name of the processor's traces |
| `logger` | The logger's name, such as `setup` |
| `trace_id`, `span_id` | On a request's lines from the start of its `process-request` span; absent with tracing disabled |

Every other key of a line stays a field of the record, for the collector to keep as an attribute. At the default `-v=2`, `V(1)` and `V(2)` lines are written as `DEBUG`/5, so a collector filter on `severity_number >= 9` drops them. `--zap-encoder` and `--zap-time-encoding` have no effect with the flag.

With the Helm chart, set `ap.otel.jsonLogs: true`. It does not need `ap.otel.endpoint`, which turns tracing on.
