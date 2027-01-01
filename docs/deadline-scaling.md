# Deadline Scaling

> **Experimental:** opt in per queue or per worker pool with a `deadline_scaling` block. The settings and the gauges they enable may change between releases without a deprecation period.

A queue with a `deadline_scaling` block gets the gauge `llm_d_async_async_deadline_required_replicas`: the replicas its deployment needs to finish the queue's queued items before their deadlines. A worker pool with one gets `llm_d_async_async_pool_deadline_required_replicas`, the same number for all of the pool's queues together, for queues that share a deployment. Both are meant as the trigger of an autoscaler such as KEDA. The block only adds the gauge; dispatch is the same with or without it.

## Configuration

`deadline_scaling` is a field of a queue entry on the `redis-sortedset` and `sql` transports, the two that can read per-item deadlines (see [Queue and Topic Entry Fields](transports.md#queue-and-topic-entry-fields)):

```json
{
  "queue_name": "batch_queue",
  "igw_base_url": "http://localhost:30800",
  "deadline_scaling": {
    "throughput_rps": 2,
    "cold_start_seconds": 120,
    "max_replicas": 8,
    "safety_factor": 0.8
  }
}
```

| Field | Required | Default | Description |
|-------|----------|---------|-------------|
| `throughput_rps` | yes | — | Items of this queue that one replica finishes per second (R). Must be positive. |
| `cold_start_seconds` | no | `0` | Seconds a new replica takes to start serving (C): scheduling, image pull and model load. Zero or more. |
| `max_replicas` | yes | — | Cap on the gauge, normally the deployment's maximum replica count. At least 1. |
| `safety_factor` | no | `1` | In (0, 1]; 0 or omitted means 1. The share of a replica's serving time before each bucket boundary that counts as usable (s), to absorb the coarseness of the buckets. Lower values scale up sooner. |

The block is checked when the configuration loads and, for `redis-sortedset`, on each queue hot reload. An invalid block fails startup, or fails the reload and leaves the last good configuration in effect.

### Worker pools

For queues that share a deployment, put a block with the same four fields on their [worker pool](deployment.md#worker-pools-configuration):

```json
[
  {
    "id": "batch-pool",
    "workers": 8,
    "deadline_scaling": {
      "throughput_rps": 2,
      "cold_start_seconds": 120,
      "max_replicas": 8,
      "safety_factor": 0.8
    }
  }
]
```

The pool gauge counts only its own pool's queues: if two worker pools send to one deployment, it may need more replicas than either gauge says. It also needs the `redis-sortedset` or `sql` transport. On another transport, or with backlog polling off, the processor still checks the block at startup, but logs a warning and publishes no pool gauge.

The pool's `throughput_rps` applies to each of its queues. A queue with its own `deadline_scaling` block uses that block's `throughput_rps` instead. That block must be complete and valid (`max_replicas` at least 1, for example), but the pool gauge ignores its other fields, and it also turns on the per-queue gauge for the queue.

## How the value is computed

Each backlog poll (`--metrics-backlog-poll-interval`, default `15s`; `0` turns polling and the gauge off) reads the deadline-proximity counts. For each bucket boundary t (1s, 5s, 15s, 30s, 1m, 2m, 5m, 10m, 30m, 1h, 2h, 6h and 24h), B(t) is the number of the queue's items due within t that haven't expired. A replica added now serves from C on, so by t it finishes R · (t − C) items, scaled down by s. The gauge is the largest need over the boundaries:

```text
max over t of  B(t) / (R · (t − C) · s)
```

capped at `max_replicas`. It isn't rounded. Below 1, one replica started now would finish early, so an autoscaler can wait (see [Waiting until a replica is needed](#waiting-until-a-replica-is-needed)). For a pool, B(t) / R is summed over its queues, each with its own R, before the division by (t − C) · s; C, s and the cap are the pool's.

- Items past their deadline don't count: no number of replicas makes them on time.
- Items that may be due before a new replica could start set the gauge to `max_replicas`. A bucket doesn't tell when within it an item is due, so this covers the whole bucket that C falls in: here `cold_start_seconds` rounds up to the next boundary. With 120 it covers the items due within 2m, with 180 those due within 5m, and with 601 those due within 30m.
- A queue with nothing due within 24 hours reads 0. Items due later don't count until they are within 24 hours. A pool with no queues reads 0.
- A failed deadline read drops the queue's series for that poll, rather than reporting 0 from zeroed counts, and the series of its pool, whose sum would be too low. Removing the block on a reload, or removing the queue, removes the queue's series.

## Scaling with KEDA

The per-queue value is right only when each queue has its own deployment: summing the gauges of queues that share one over-counts, so scale that deployment on the pool gauge instead. The per-queue gauge carries only `queue_id` and `queue_name` for that reason, and the pool gauge only `pool_name`. Every processor replica reads the whole queue and publishes the same value, so aggregate across them with `max()`. With `threshold: "1"`, the HPA aims for the gauge rounded up:

```yaml
triggers:
  - type: prometheus
    metadata:
      serverAddress: http://prometheus.monitoring.svc:9090
      query: max(llm_d_async_async_deadline_required_replicas{queue_id="batch_queue"})
      threshold: "1"
      ignoreNullValues: "false"
```

For queues that share a deployment, the trigger differs only in its query:

```yaml
      query: max(llm_d_async_async_pool_deadline_required_replicas{pool_name="batch-pool"})
```

KEDA reads an empty query result as 0 by default. `ignoreNullValues: "false"` makes it an error instead, so that a ScaledObject's `fallback` takes over when the series stays missing, for example after repeated failed deadline reads or while no processor is running.

The HPA leaves the replica count alone while the gauge is within 10% of it (its default tolerance): at 2 replicas, a need of 2.15 adds none. A `safety_factor` of 0.9 or less makes up for that.

### Waiting until a replica is needed

By default KEDA starts the first replica as soon as the gauge is above 0. An `activationThreshold` just below 1 leaves the deployment at zero until the queue needs nearly the whole of one replica:

```yaml
      threshold: "1"
      activationThreshold: "0.85"
```

For example, with the default `safety_factor` of 1, 40,000 items at 15 per second with a cold start of 10 minutes read 0.03 while they are due within 24 hours, 0.13 within 6 hours, 0.40 within 2 hours and 0.89 within 1 hour. KEDA starts a replica there, which needs 10 minutes to start and 45 for the items. With a `safety_factor` of 0.9 the last value is 0.99, and with the 0.8 of the configuration above it is 1.11.

As that replica works, the gauge falls again. Once it stays at or below `activationThreshold` for KEDA's `cooldownPeriod` (5 minutes by default), KEDA goes back to zero with items still queued. To keep a replica while requests are in flight, put the floor in the query:

```yaml
      query: |
        clamp_min(
          max(llm_d_async_async_deadline_required_replicas{queue_id="batch_queue"}),
          scalar((sum(llm_d_async_async_inflight_requests{queue_id="batch_queue"}) or vector(0)) > bool 0)
        )
```

`activationThreshold` has to stay below 1 for this. KEDA's Prometheus scaler is active only while the value is above it, so at 1 the floor wouldn't keep the replica.

For the pool gauge, select both series by `pool_name`. Leave `llm_d_async_async_gate_waiting_requests` and `llm_d_async_async_queue_depth` out. While a pool gate holds requests back at zero replicas, the first counts those that wait in the gate, and the second those buffered behind the waiting workers. Either one would start the first replica right away.
