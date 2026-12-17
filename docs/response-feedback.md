# Response Feedback Gate

The `response-feedback` worker-pool gate adapts per-band concurrency directly
from HTTP headers emitted by `llm-d-router` (`x-llm-d-flow-queue-duration-ms`,
`x-llm-d-request-dropped-reason`, and `Retry-After`), with no Prometheus server
and no fixed millisecond latency target. Each `(classification, tier)` band
maintains an independent concurrency window `W`, so saturation in a
lower-priority band does not starve sibling bands.

For configuration parameters and a minimal `worker-pools.json` example, see
[Dispatch Gate Reference](dispatch-gates.md#admission-gates).

```mermaid
flowchart LR
    Broker[("Message queue")] --> Gate{"Pool gate (pre-claim on redis-sortedset, worker-side on sql/pubsub)"}
    Gate -- "Refuse (leave pending)" --> Broker
    Gate -- "Admit while unpaused and inFlight < round(W)" --> Worker["Worker pool"]
    Worker -- "HTTP request" --> Plant["Plant: llm-d-router queue + model pool (C, S)"]
    Plant -- "2xx (q, D), 429 evicted* (D), 429/502/503/504 + Retry-After" --> Ctrl["Per-band controller (W, S, pausedUntil)"]
    Ctrl -. "updates W and pause" .-> Gate
```

## Control laws

Each band tracks six fields: concurrency window `W` (initialized to
`min_window`), `inFlight`, `pausedUntil`, `lastCutAt`, smoothed service time
`S`, and startup flag `probing` (`true`). Admission succeeds when
`now >= pausedUntil` and `inFlight < limit`, where
`limit = clamp(round(W), min_window, max_window)`.

1. **Service-time estimate (`2xx`):** From total attempt duration `D` and
   router queue wait `q`, compute service time `s = max(1ms, D - q)` and update
   `S += (s - S) / max(1, W)` (an ~1-RTT EWMA time constant across all window
   sizes).
2. **Completed requests (`2xx`):** Let the dimensionless queue fraction be
   `f = q / (q + S)`.
   - While `probing` and `W * f < 0.5`, grow `W += 1` per completion when
     `inFlight * 2 > limit`.
   - Otherwise set `probing = false` and update `W += 1/W - f`, applying
     negative steps unconditionally and positive steps only when
     `inFlight * 2 > limit` (so an application-limited trickle does not inflate
     `W`).
   - At equilibrium (`1/W - f = 0`), `W * q/(q + S) = 1`: by Little's Law, the
     replica holds one ready request queued in the router (`W = C + 1` for one
     replica on a pool of capacity `C`).
3. **In-flight evictions (`429 evicted*`):** Set `probing = false` and pull
   back by `W -= D / (D + S)`, the same dimensionless non-productive fraction
   as `q / (q + S)` without the `+1/W` completion credit.
4. **Backpressure and outages:** Cuts are deduplicated once per in-flight wave
   (`sentAt > lastCutAt`); same-wave responses arriving while a pause is active
   still extend `pausedUntil`, while stale responses arriving after recovery are
   ignored:
   - `429 rejected-saturated`, any other unrecognized `429`, `502`/`503`/`504`,
     `rejected-shutting-down`, transport errors (`StatusCode == 0`), `2xx`
     mid-body resets, or per-attempt timeouts: halve `W` (`probing = false`)
     and pause for `min(Retry-After, max_retry_after)` plus 0-25% jitter
     (default base pause is `1s` for `429` and `max_retry_after` for
     `5xx`/transport errors).
   - `503 rejected-no-endpoints`: reset `W = min_window`, re-enable
     `probing = true`, and pause. If a bare `503` or connection reset already
     paused the same wave (`now < pausedUntil`), the outage reason upgrades
     that pause to a full `min_window` reset.
   - `429 rejected-ttl-expired`: halve `W` without pausing.
5. **Ignored outcomes:** `rejected-flow-limit`, `rejected-over-quota`,
   `rejected-size-limit`, `rejected-context-cancelled`, worker shutdowns,
   client cancellations, caller deadline expiries, and generic `4xx`/`500`
   responses leave the band unchanged.

## Worked example

Consider a pool with capacity `C = 10` slots served by one Async Processor
replica:

- **Fast model (`S = 2s`):** At `W = 11` (10 running, 1 queued), Little's Law
  gives `q = (1 / 10) * 2s = 200ms`. Then `f = 0.2 / (0.2 + 2) = 1/11` and
  `1/W - f = 1/11 - 1/11 = 0`.
- **Slow model (`S = 120s`):** At `W = 11` (10 running, 1 queued),
  `q = (1 / 10) * 120s = 12,000ms`. Then `f = 12 / (12 + 120) = 1/11` and
  `1/W - f = 1/11 - 1/11 = 0`. Both models settle at one queued request with
  identical defaults.
- **Multi-replica (`N` replicas, no shared state):** Every replica observes the
  same router queue delay `q`, so `1/W_i - f = 0` drives every replica to
  `W_i = 1/f = (C + N) / N`, totaling `sum(W_i) = C + N` (one ready request
  queued per replica).

## Failure modes

- **Router flow control disabled (`x-llm-d-flow-queue-duration-ms` absent):**
  `q` reads `0`, so after the first `429`/`503` halving cut the band falls back
  to additive `+1/W` recovery (+1 slot per round trip).
- **In-flight evictions under mixed realtime traffic:** Brief micro-gap
  evictions (`D << S`) barely reduce `W` and preserve slack capacity; sustained
  evictions under full realtime load (`D ~ S`) drain `W` to `min_window` in
  `O(log C)` round trips.
- **Scale-to-zero outage (`503 rejected-no-endpoints`):** `W` stays at
  `min_window` while probing at most once per jittered `max_retry_after` pause,
  then ramps exponentially (`+1` per completion while `W * f < 0.5`) once
  endpoints return.
- **Idle `async_feedback_paused` gauge:** `llm_d_async_async_feedback_paused`
  updates on admission checks and outcomes rather than a background timer, so
  an idle band retains `1` until the next check or outcome (see
  [Observability](observability.md#prometheus-metrics)).
- **Pre-claim `rate-limit` quota interaction:** On `redis-sortedset`, a direct
  `response-feedback` pool gate evaluates inside `ApplyChain` after the queue
  gate before claiming from Redis, avoiding claim-and-requeue churn and waking
  the queue loop on completion or retry; workers also refuse already-buffered
  messages back to Redis while their band is actively paused. A
  `concurrency`-mode `redis-quota` queue gate rolls back on refusal; a
  `rate-limit`-mode queue gate does not undo its window charge on refusal.
  Transports without pre-claim support (`sql`, `gcp-pubsub`) and supported
  combinators (`composite`, `wait-on-refuse`) run on workers and forward
  response feedback. `tier-priority-admission` rejects `response-feedback`
  (direct or nested) as `saturation_gate` because it drops `overflow`
  `interactive` requests with HTTP 429 on any refusal. Inside `composite`,
  place `response-feedback` after any classifying quota gate so admission and
  outcome observation share the same `(classification, tier)` band key.
