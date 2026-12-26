# Multi-replica deployments

Multi-replica Async Processor deployments are supported with the Redis sorted
set transport on standalone Redis 8 and Valkey 8, subject to the gate and
ordering semantics below. GCP Pub/Sub and SQL remain experimental multi-replica
configurations. Deprecated Redis Pub/Sub is unsupported with more than one
replica.

## Support matrix

| Area | Status | Coverage |
|---|---|---|
| `redis-sortedset` with standalone Valkey 8 | Supported | Nightly E2E runs 2–3 replicas, scales during active dispatch, kills a claim owner, exercises same-build rolling replacement and node drain, and checks simulator dispatches and terminal records by request ID. Redis Cluster and Sentinel are not covered. |
| `redis-sortedset` with standalone Redis 8 | Supported | The same nightly E2E suite runs against Redis. Redis Cluster and Sentinel are not covered. |
| `gcp-pubsub` | Experimental | Emulator E2E runs three ready subscribers against one subscription, bounds an active subscriber by its outstanding-message limit, and force-deletes a confirmed owner of an unacked request to verify survivor redelivery and a unique terminal result. Concurrent load distribution and production GCP are not covered. |
| `sql` | Experimental | A Postgres-backed store-level test starts three independent connections concurrently on an empty schema, verifies exclusive approximately even partition ownership, bounds in-flight graceful handoff by its configured timeout, and permits crash takeover only after lease expiry with stale-result fencing. Processor/simulator E2E remains unvalidated. |
| `redis-pubsub` | Unsupported | The transport is deprecated and is intentionally excluded from multi-replica validation. |
| `redis` budget | Supported | Every replica applies the same normalized budget to local dequeue capacity; it is not an absolute deployment-wide request limit. |
| `redis-leased-rate` | Supported | Three replicas share one Redis token bucket; aggregate rate, bounded burst, and deployment-wide pause are covered by E2E. |
| `redis-quota` | Supported | Three replicas share concurrency slots and rate-window admissions. Scaling replicas does not multiply either limit. |
| `sql-quota` | Experimental | The gate shares exact counters through Postgres, but multi-replica processor E2E is not covered. |
| `local-max-concurrency` | Supported | The limit is per replica, so deployment capacity is `replicas × limit`. |
| `response-feedback` | Experimental | Unit tests (`testing/synctest`) and local Kind checks verify multi-replica window convergence; nightly multi-replica E2E coverage is not added yet. |
| `prometheus-saturation` | Supported with cache semantics | Three replicas stop and resume together, but independent caches can admit stale-open work until their TTL expires. |
| Other metric gates | Experimental | Cache tests characterize stale-open decisions and endpoint-scrape load but do not establish a workload-independent production overshoot bound. |
| Random-robin and tier-priority fairness | Supported per replica | Three-replica E2E verifies early progress without claiming global ordering or an exact deployment-wide ratio. |
| Metrics aggregation | Supported | Process-local series are summed; replicated observations of shared queue state are deduplicated. |

The chart defaults to one replica. For a validated transport configuration,
set the replica count and optional disruption budget explicitly:

```yaml
ap:
  replicaCount: 3
  podDisruptionBudget:
    enabled: true
    minAvailable: 2
```

Multi-replica Deployments use a rolling strategy with zero unavailable pods
and one surge pod. They also receive a soft hostname topology-spread constraint
so the scheduler prefers different nodes without making the Deployment
unschedulable on a single-node cluster. Set `ap.topologySpread.enabled=false`
to disable that default, or use `ap.affinity` when placement must be strict.

The PDB is opt-in because it can block node maintenance when replacement
capacity is unavailable. Its `minAvailable` value must be at least one and
smaller than `replicaCount`. The chart rejects `redis-pubsub` with more than one
replica; that deprecated transport broadcasts each request to every subscriber
instead of sharing work between replicas.

## Concurrency and gates

Worker concurrency is local to a process. With `N` ready replicas and `W`
workers configured in each replica, the deployment has up to `N × W` workers.
The multi-replica E2E verifies the aggregate
`llm_d_async_async_pool_worker_limit` series at two and three replicas.

That multiplication does not make every gate global:

- `local-max-concurrency` is per replica, so its effective deployment limit is
  `N × max_concurrency`. Scaling a deployment changes that effective limit.
- `response-feedback` runs per replica with no shared Redis state. Because
  every replica observes the same router queue delay `q`, their per-band
  windows converge independently toward equal shares totaling `C + N` (one
  ready request queued in the router per replica; see
  [Response Feedback Gate](../response-feedback.md)).
- `redis-leased-rate` and `redis-quota` keep their counters in Redis. Replicas
  using the same control/state or quota keys therefore share one absolute
  rate, burst, concurrency, or rate-window limit. Scaling replicas does not
  reset or multiply those limits.
- The plain `redis` gate distributes a normalized budget read from one key.
  Each replica applies that budget to its own dequeue capacity, so it must not
  be interpreted as an absolute deployment-wide request limit.
- Metric gates read the same signal independently. Cache timing can let several
  replicas act on one observation, and `endpoint-scrape` multiplies scrape load
  by the replica count. With an aligned cache and a fixed peak gate-evaluation
  rate `A` per replica, the deterministic test observes approximately
  `replicas × A × cache TTL` stale-open admission opportunities after the
  source closes. Actual extra dispatches also depend on queue availability,
  workers, request latency, and cache phase, so this relation is planning
  guidance rather than a strict production bound.

  There is no workload-independent safe TTL. If at most `B` stale-open
  opportunities are tolerable at `N` replicas, start with
  `TTL <= B / (N × A)` and validate it at the deployment's peak evaluation
  rate. Use `0s` when rapid closure matters and the metric backend can sustain
  one query per evaluation; otherwise choose the smallest TTL that meets the
  backend-load budget. The default `5s` can preserve an open reading for up to
  five seconds in every replica and is not an aggregate safety bound. The
  `endpoint-scrape` counted-admission mode is an exception: it requires a
  positive TTL because the TTL defines its reading interval.
- Gate-wait state and merge-policy state live in each process. Fairness is
  therefore per replica unless a shared mechanism explicitly provides a global
  guarantee.

The Redis-backed guarantees above assume the server preserves gate and transport
state as required by the [Redis deployment requirements](../redis.md), especially
`maxmemory-policy noeviction`. The E2E evidence uses one standalone Redis or
Valkey server; it does not cover Redis Cluster or Sentinel deployments.

## Ordering

`redis-sortedset` selects pending requests by score, which is normally the
request deadline. Atomic claims ensure that only one replica owns a particular
request generation at a time. With several consumers, however, multiple
requests can be claimed and dispatched concurrently. The result queue reflects
completion order, not a globally serialized deadline order.

Consequently, earlier-deadline work is selected first from the broker (except
on a queue with [`defer_late_requests`](../transports.md#dispatch-order)), but
strict result ordering is not guaranteed across replicas. Requests with equal
deadlines may complete in any order. Applications that require ordered output
must reorder results using application-level sequence data.

Random-robin selection is also local to each processor. Under a continuously
backlogged, balanced two-queue workload, the multi-replica E2E requires both
queues to make progress in the early half of completions. It intentionally does
not assert an exact global ratio or ordering: independent replicas, request
latency, and scheduler timing can change the combined completion order.

The same limitation applies to `tier-priority`: each processor prioritizes its
own buffered lanes. The E2E therefore checks aggregate early progress for
reserved traffic and exact completion, not a strict deployment-wide ordering
between reserved and overflow traffic.

## Failure and scaling behavior under test

The Redis/Valkey E2E exercises these invariants:

1. A workload starts dispatching on two replicas, scales to three while all
   replicas have active requests, then scales back to two under the same load.
2. Per-pod and aggregate worker, dispatch, and in-flight metrics match the
   ready replicas, and the simulator observes each request ID exactly once.
3. A single replica claims a delayed request; a survivor is added; the claim
   owner is force-deleted; and the survivor completes the request after the
   recorded lease expiry, within the remaining TTL plus reclaim interval and a
   bounded scheduling allowance.
4. A three-replica saturation-gate deployment leaves the full batch pending
   and unclaimed while saturated and completes it after the signal clears.
5. A same-build rolling update starts after all three replicas reach their
   configured in-flight capacity. The first original pod begins terminating
   before the queued batch completes, every original pod is replaced, and
   every tracked request completes successfully exactly once.
6. In a dedicated two-worker Kind topology, a test-only PodDisruptionBudget
   with `minAvailable: 2` allows the first eviction from the worker holding two
   replicas, blocks the second until a replacement is ready, and preserves two
   ready replicas. The drain completes, and every tracked request completes
   successfully exactly once.

These checks establish Redis/Valkey support for same-build scaling and
disruption. They do not cover cross-version upgrades or rollback compatibility,
involuntary node failure, or larger production topologies. A PDB constrains
voluntary eviction; it does not guarantee that replicas run on separate nodes.
The chart's soft topology spread is a placement preference, so deployments that
require failure-domain separation need a stricter topology-spread or
anti-affinity policy.

The Pub/Sub emulator E2E adds transport-specific evidence: three ready replicas
can share one subscription and complete a backlog without duplicate terminal
records, while an active subscriber stays at its `batch_size`
`MaxOutstandingMessages` limit below its worker capacity. A separate scenario
observes one request in flight on its exact owner before force-deleting that
pod, then verifies redelivery to a live subscriber without a duplicate terminal
record. The emulator concentrated held work on one subscriber, so this evidence
does not establish concurrent load distribution and does not replace a
production-GCP run.

The experimental SQL transport is also exercised with three independent stores
sharing one Postgres schema, matching separate processor connection pools. The
store-level test covers concurrent migrations, 1-to-3 partition rebalance, a
bounded in-flight 3-to-2 handoff with redelivery and stale-owner fencing, and
takeover of an in-flight request after the dead owner's lease expires. It does
not exercise the full processor/simulator path, remains experimental, and is
not yet a production support claim.

## Metrics aggregation

The complete [multi-replica metrics aggregation contract](../metrics-aggregation.md)
classifies every public metric family and provides PromQL examples. In-process
gauges such as queue depth, gate waiting, in-flight requests, and worker limits
need `sum()` for a deployment total. Broker backlog and deadline proximity are
replicated observations of shared queue state and must be deduplicated rather
than summed.
