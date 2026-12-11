# Multi-replica deployments

Multi-replica Async Processor deployments are under validation and are not yet
a generally supported production configuration. Use one replica unless you are
participating in validation and can tolerate the limitations below.

## Current validation matrix

| Area | Status | Current coverage |
|---|---|---|
| `redis-sortedset` with Valkey 8 | Validation in progress | E2E runs 2–3 replicas, scales during active dispatch, kills a claim owner, and checks simulator dispatches and terminal records by request ID. |
| `redis-sortedset` with Redis 8 | Validation in progress | The same nightly E2E suite runs against Redis. |
| `gcp-pubsub` | Unvalidated | Multi-replica load balancing, nack, and redelivery are not covered yet. |
| `sql` | Unvalidated/experimental | Partition rebalance, handoff, and concurrent startup are not covered yet. |
| `redis-pubsub` | Unsupported | The transport is deprecated and is intentionally excluded from multi-replica validation. |
| `prometheus-saturation` | Validation in progress | A representative metric-gate E2E verifies that three replicas leave the full batch pending and unclaimed, then complete it when saturation clears. |
| `redis` budget | Validation in progress | Every replica observes the same budget key. The value is a normalized per-replica dispatch budget, not an absolute deployment-wide request limit. |
| `redis-leased-rate` | Validation in progress | Three replicas share one Redis token bucket; the E2E checks a deployment-wide rate, bounded burst, and an explicit deployment-wide pause. |
| `redis-quota` | Validation in progress | Three replicas share concurrency slots and rate-window admissions for the same attribute value. Scaling replicas does not multiply either limit. |
| `local-max-concurrency` | Validation in progress | The E2E checks the intentionally local limit at two and three replicas; deployment capacity is `replicas × limit`. |
| Other metric gates | Unvalidated | Do not infer an overshoot bound from the representative saturation test. |
| Metric-gate cache behavior | Validation in progress | A deterministic 1/2/3-replica matrix at two cache TTLs closes one shared signal, holds the admission-opportunity cadence constant, and counts stale-open decisions until each cache expires. A separate endpoint-scrape test quantifies replica-multiplied source load and the cache bound. These are gate-decision measurements, not a production dispatch-rate benchmark. |
| Cross-replica merge fairness | Validation in progress | Balanced workloads verify early progress with three independent random-robin policies and strong early reserved-tier progress with three independent tier-priority policies. Neither is a global ordering guarantee. |
| Other shared gates | Unvalidated | Do not infer support from the representative saturation and cache tests. |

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
capacity is unavailable. Its `minAvailable` value must be smaller than
`replicaCount`. The chart rejects `redis-pubsub` with more than one replica;
that deprecated transport broadcasts each request to every subscriber instead
of sharing work between replicas.

## Concurrency and gates

Worker concurrency is local to a process. With `N` ready replicas and `W`
workers configured in each replica, the deployment has up to `N × W` workers.
The multi-replica E2E verifies the aggregate
`llm_d_async_async_pool_worker_limit` series at two and three replicas.

That multiplication does not make every gate global:

- `local-max-concurrency` is per replica, so its effective deployment limit is
  `N × max_concurrency`. Scaling a deployment changes that effective limit.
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

Consequently, earlier-deadline work is selected first from the broker, but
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

These checks establish focused Redis/Valkey evidence. They do not yet cover
cross-version upgrades or rollback compatibility, involuntary node failure, or
larger production topologies. A PDB constrains voluntary eviction; it does not
guarantee that replicas run on separate nodes. The chart's soft topology spread
is a placement preference, so deployments that require failure-domain
separation need a stricter topology-spread or anti-affinity policy.

## Metrics aggregation

In-process gauges such as queue depth, gate waiting, in-flight requests, and
worker limits describe one replica and generally need `sum()` for a deployment
total. A broker backlog is observed independently by every replica; summing it
would multiply the same broker value by the replica count. Until the metric is
made single-writer or gains a replica-independent aggregation contract, use a
de-duplicating aggregation such as `max()` for replicas observing the same
queue.
