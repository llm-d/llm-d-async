# Multi-replica metrics aggregation

Every Async Processor pod exports its own metrics endpoint. Some series measure
process-local state, while others independently observe shared broker or
control-plane state. Summing every series therefore over-counts shared state.

Apply this contract only after selecting the current pods of one Async Processor
deployment whose replicas use the same queue configuration. The chart's
PodMonitor copies the release identity to the `llm_d_async_instance` scrape
label. Deployments using another scrape configuration need an equivalent stable
label. During rollout or scale transitions, also restrict queries to current
Kubernetes pods; an instance-prefix pod regex can include series retained from
terminated pods.

The bundled Grafana dashboard uses this release label. The chart's
`PrometheusRule` remains namespace-scoped because it can be enabled with an
external scrape configuration that does not attach `llm_d_async_instance`.
Avoid installing duplicate copies of those rules in one namespace, and scope
custom alerts with an equivalent stable deployment label when multiple Async
Processor releases share a namespace.

| Metric family | Meaning across replicas | Aggregate |
|---|---|---|
| Request, dispatch, result, retry, requeue, shed, token, and gate-decision counters | Each event belongs to the pod that handled it. This includes `async_gate_wait_requeues_total`. | `sum` after `rate`/`increase` |
| Latency and residence histograms | Each observation belongs to the pod that handled it. | `sum` buckets by `le` before `histogram_quantile` |
| `async_queue_depth` | In-process buffered requests. | `sum` |
| `async_gate_waiting_requests` | In-process gate waiters. | `sum` |
| `async_inflight_requests` | In-process downstream requests. | `sum` |
| `async_pool_worker_limit` | Configured workers in one pod. | `sum` |
| `async_broker_backlog` | Each replica independently polls the same logical broker queue. | After filtering for a successful source, use `max` by queue to avoid replica multiplication. This is a de-duplicated snapshot estimate, not an exact instantaneous depth or guaranteed bound. |
| `async_broker_backlog_source_available` | Success of each pod's most recent backlog read. | Keep `pod` for diagnosis. `min` describes the selected series only; separately verify that every expected current replica has a series. |
| `async_unrecognized_requests` | Each replica independently counts the same held requests in Redis. | Use `max` by queue and `request_kind`. |
| `async_deadline_proximity_millis` | Each replica independently polls deadline buckets from the same Redis sorted-set or SQL queue. | Use `max` for matching buckets to avoid replica multiplication. Independently timed snapshots are not exact current queue state. |
| `async_deadline_required_replicas` | Each replica independently derives a per-queue requirement from its latest deadline snapshot. It is keyed by `(queue_id, queue_name)`, without `pool_name`. | Use `max` by queue to de-duplicate independently timed replica snapshots. Do not sum queues that share a deployment. |
| `async_pool_deadline_required_replicas` | Each replica independently derives a per-pool requirement from its latest deadline snapshots of the pool's queues. It is keyed by `pool_name` only. | Use `max` by pool to de-duplicate independently timed replica snapshots. |
| `async_dispatch_budget` | Last normalized budget returned by this replica's queue-gate evaluation and applied locally by that replica. | Keep `pod`; do not sum. `min` may be used only to find the smallest observed budget among a complete current replica set. |
| Budget-style gate metric value and threshold gauges | The last value and comparison threshold recorded independently by each pod and `MetricDispatchGate` instance. | Keep `pod` and the complete gate identity. Do not aggregate value and threshold separately; compare `value <= threshold` per pod and gate instance. |
| Counted `endpoint-scrape` value and threshold gauges | The value is the free-slot estimate from the last successful scrape and the threshold is `0`. Local claims against `floor(value)` determine when the gate closes, so the recorded value is not a live unclaimed-slot count. | Keep `pod` and the complete gate identity. Do not infer current closure from `value <= threshold`; inspect `async_dispatch_budget` for the locally applied open/closed state. |
| Gate metric source-availability gauges | Whether a pod's last gate evaluation used a real reading or its configured fallback. | Keep `pod`; `0` is a distinct fallback state, not a more restrictive reading. The value gauge is stale while this is `0`; inspect the resulting dispatch budget and fallback configuration. |
| Drain-limit gauges | Replicated observation of one leased command. | Do not sum. Keep `pod` to detect stale or disagreeing replicas. |
| Queue-config reload counters | Reload attempts made independently by each pod. | `sum` for fleet attempts; keep `pod` for rollout diagnosis. |
| Queue-config last-success timestamp | Last successful reload in each pod. | `min` to find the least recently updated replica. |

Prometheus adds the `pod`, `namespace`, and deployment identity labels during
service discovery; they are not emitted by the process itself. Preserve `pod`
when diagnosing disagreement and remove it only through the aggregation
appropriate for the series. An aggregate over fewer series than the expected
ready-replica count cannot establish deployment-wide health.

## PromQL examples

```promql
# Deployment worker capacity and utilization. Restrict to one release.
sum by (pool_name) (
  llm_d_async_async_pool_worker_limit{
    namespace="$namespace", llm_d_async_instance=~"$instance"
  }
)

sum by (pool_name) (
  llm_d_async_async_inflight_requests{
    namespace="$namespace", llm_d_async_instance=~"$instance"
  }
)
/
sum by (pool_name) (
  llm_d_async_async_pool_worker_limit{
    namespace="$namespace", llm_d_async_instance=~"$instance"
  }
)

# Shared broker backlog, using only successful observations and deduplicating pods.
max by (queue_id, queue_name, pool_name) (
  llm_d_async_async_broker_backlog{
    namespace="$namespace", llm_d_async_instance=~"$instance"
  }
  and on (pod, queue_id, queue_name, pool_name)
  (llm_d_async_async_broker_backlog_source_available{
    namespace="$namespace", llm_d_async_instance=~"$instance"
  } == 1)
)

# Lowest availability among selected series. Separately compare the series
# count with the expected current ready-replica count.
min by (queue_id, queue_name, pool_name) (
  llm_d_async_async_broker_backlog_source_available{
    namespace="$namespace", llm_d_async_instance=~"$instance"
  }
)

# Budget-style MetricDispatchGate closure from a real reading, evaluated per
# pod and matching gate labels. This does not apply to counted endpoint-scrape.
(
  llm_d_async_async_gate_metric_value{
    namespace="$namespace", llm_d_async_instance=~"$instance"
  }
  <= bool
  llm_d_async_async_gate_metric_threshold{
    namespace="$namespace", llm_d_async_instance=~"$instance"
  }
)
and
(
  llm_d_async_async_gate_metric_source_available{
    namespace="$namespace", llm_d_async_instance=~"$instance"
  } == 1
)

# Deployment dispatch-attempt rate.
sum by (pool_name) (
  rate(llm_d_async_async_dispatched_requests_total{
    namespace="$namespace", llm_d_async_instance=~"$instance"
  }[5m])
)

# Deployment p95 inference latency.
histogram_quantile(
  0.95,
  sum by (pool_name, le) (
    rate(llm_d_async_async_inference_latency_time_millis_bucket{
      namespace="$namespace", llm_d_async_instance=~"$instance"
    }[5m])
  )
)
```

Do not use `sum(async_broker_backlog)`: with `N` healthy replicas polling a
stable queue it reports approximately `N` times the real queue depth. Conversely,
do not use `max(async_inflight_requests)` for deployment load because that
discards work owned by every other replica. `max(async_broker_backlog)` avoids
replica multiplication, but independently timed polls mean it can be above or
below the instantaneous broker depth.
