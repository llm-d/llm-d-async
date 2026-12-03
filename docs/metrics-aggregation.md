# Multi-replica metrics aggregation

Every Async Processor pod exports its own metrics endpoint. Some series measure
process-local state, while others repeat one observation of a shared broker or
control-plane value. Summing every series therefore over-counts shared state.

The table below is the aggregation contract for pods that belong to one Async
Processor deployment and use the same queue configuration.

| Metric family | Meaning across replicas | Aggregate |
|---|---|---|
| Request, dispatch, result, retry, shed, token, and gate-decision counters | Each event belongs to the pod that handled it. | `sum` after `rate`/`increase` |
| Latency and residence histograms | Each observation belongs to the pod that handled it. | `sum` buckets by `le` before `histogram_quantile` |
| `async_queue_depth` | In-process buffered requests. | `sum` |
| `async_gate_waiting_requests` | In-process gate waiters. | `sum` |
| `async_inflight_requests` | In-process downstream requests. | `sum` |
| `async_pool_worker_limit` | Configured workers in one pod. | `sum` |
| `async_broker_backlog` | Replicated observation of the same broker queue. | `max` by queue after filtering for an available source |
| `async_broker_backlog_source_available` | Success of each pod's most recent backlog read. | Keep the `pod` label for diagnosis; use `min` to require every replica to be healthy. |
| `async_deadline_proximity_millis` | Replicated snapshot of the same Redis queue. | Deduplicate matching replica snapshots; do not sum. |
| Dispatch-budget and gate-reading gauges | Last value observed independently by each pod. | Do not sum. Keep `pod`, or use `min` for the most restrictive current observation. |
| Drain-limit gauges | Replicated observation of one leased command. | Do not sum. Keep `pod` to detect stale or disagreeing replicas. |
| Queue-config reload counters | Reload attempts made independently by each pod. | `sum` for fleet attempts; keep `pod` for rollout diagnosis. |
| Queue-config last-success timestamp | Last successful reload in each pod. | `min` to find the least recently updated replica. |

Prometheus adds the `pod` label during service discovery; it is not emitted by
the process itself. Preserve that label when diagnosing disagreement and remove
it only through the aggregation appropriate for the series.

## PromQL examples

```promql
# Deployment worker capacity and utilization.
sum by (pool_name) (llm_d_async_async_pool_worker_limit)

sum by (pool_name) (llm_d_async_async_inflight_requests)
/
sum by (pool_name) (llm_d_async_async_pool_worker_limit)

# Shared broker backlog, using only successful observations and deduplicating pods.
max by (queue_id, queue_name, pool_name) (
  llm_d_async_async_broker_backlog
  and on (pod, queue_id, queue_name, pool_name)
  (llm_d_async_async_broker_backlog_source_available == 1)
)

# Require all replicas to have a working backlog source.
min by (queue_id, queue_name, pool_name) (
  llm_d_async_async_broker_backlog_source_available
)

# Deployment dispatch-attempt rate.
sum by (pool_name) (
  rate(llm_d_async_async_dispatched_requests_total[5m])
)

# Deployment p95 inference latency.
histogram_quantile(
  0.95,
  sum by (pool_name, le) (
    rate(llm_d_async_async_inference_latency_time_millis_bucket[5m])
  )
)
```

Do not use `sum(async_broker_backlog)`: with `N` healthy replicas it reports
approximately `N` times the real queue depth. Conversely, do not use
`max(async_inflight_requests)` for deployment load because that discards work
owned by every other replica.
