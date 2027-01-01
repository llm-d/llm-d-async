# Transports

## Transport Configuration

The transport (message queue) is selected with `--transport` and configured with a single JSON document, supplied either inline via `--transport-config` or from a file via `--transport-config-file` (the two are mutually exclusive; exactly one is required). This is the recommended configuration surface for all backends.

**`redis-pubsub` (deprecated — prefer `redis-sortedset` for new deployments):**
```json
{
  "url": "redis://user:pass@host:6379/0",
  "retry_queue_name": "retry-sortedset",
  "result_queue_name": "result-queue",
  "enable_tracing": false,
  "queues": [ { "queue_name": "request-queue", "igw_base_url": "http://localhost:30800" } ]
}
```

**`redis-sortedset`:**
```json
{
  "url": "redis://user:pass@host:6379/0",
  "result_queue_name": "result-list",
  "retry_queue_name": "retry-sortedset",
  "poll_interval_ms": 1000,
  "batch_size": 10,
  "enable_tracing": false,
  "queues": [ { "queue_name": "request-sortedset", "igw_base_url": "http://localhost:30800", "gate_type": "redis", "gate_params": { "address": "localhost:6379" } } ]
}
```

Queue hot reload is enabled with `--transport redis-sortedset --transport-config-file FILE --transport-config-watch-interval INTERVAL`. Only `queues` may change; URL, retry/result queue names, polling, batch, tracing, and any other transport fields are rejected until restart. The URL supplied by `--transport-url-file` is re-read on each reload, and a URL change requires a processor restart. An empty `queues` array drains all queues, and queues may be added again by a later reload. Inline `--transport-config` and deprecated per-backend queue configuration do not support hot reload.

**`sql`:**
```json
{
  "url": "postgres://user:pass@host:5432/db?sslmode=disable",
  "result_queue_name": "result-sql",
  "poll_interval_ms": 1000,
  "batch_size": 10,
  "result_batch_size": 32,
  "lease_ttl_seconds": 30,
  "handoff_timeout_seconds": 900,
  "queues": [ { "queue_name": "request-sql", "igw_base_url": "http://localhost:30800", "gate_type": "constant", "gate_params": {} } ]
}
```

The `sql` transport stores requests, results, and partition leases in tables it creates on startup (`async_requests`, `async_results`, `async_partitions`, `async_dispatchers`, and the `async_quota_*` tables behind `sql-quota`). Each request hashes by ID into one of 64 partitions per queue, and processors sharing a database split the partitions evenly between them, so they never contend for the same requests. Each processor dispatches earliest-deadline-first from its own partitions. When a processor joins or stops, the partitions it gives up stop taking new work and move once their in-flight requests finish, so a rolling restart redelivers nothing. If a processor dies, its partitions move after `lease_ttl_seconds` and the new owner redelivers whatever it had in flight. A processor that is alive but not dispatching (its gate closed, its workers stuck) keeps its partitions, so requests hashed to them wait even when peers are idle. A request its queue gate refuses is held back past the next poll before it is offered again, so refused requests at the head of the queue do not block the ones behind them. `url` accepts `postgres://` (via pgx). Producers use the `producer-sql` module against the same database and can submit a batch of requests in one transaction with `SubmitRequests`.

Producers read results one of two ways. `GetResult`/`GetResults` delete the results they return, so a consumer that fails before recording one loses it. `ReceiveResult`/`ReceiveResults` instead lease results to the caller and leave them in `async_results` until `AckResult`; a delivery that is not acknowledged within `ResultLeaseTTL` (default five minutes) is delivered again, to the same or another producer, and the late acknowledgement of the original receiver returns `ErrResultDeliveryOwnershipLost`. Leases run on the database clock. Delivery is at least once, so consumers must deduplicate by `(Result.ID, Result.Routing.RequestToken)` before producing output. Unlike `redis-sortedset`, the two read paths may share a route: `GetResults` skips results held under a live lease, and takes them once the lease lapses. See [durable result delivery](guides/durable-result-delivery.md).

**`gcp-pubsub`:**
```json
{
  "project_id": "my-project",
  "result_topic_id": "results",
  "batch_size": 10,
  "topics": [ { "subscriber_id": "requests-sub", "igw_base_url": "http://localhost:30800", "gate_type": "constant", "gate_params": {} } ]
}
```

**Top-level fields:**

| Field | Transports | Default | Description |
|-------|-----------|---------|-------------|
| `url` | redis-* | — | Redis/Valkey URL (e.g. `redis://user:pass@host:port/db`, `rediss://...` for TLS). Required. Provide it inline, through `--transport-url-file`, or through the `REDIS_URL` fallback. An inline `url` wins over `--transport-url-file`, which wins over `REDIS_URL`. Credentials, TLS and client tuning in the URL apply to every `mode`. |
| `mode` | redis-* | `standalone` | Redis topology: `standalone`, `cluster` or `sentinel`. See [Redis Cluster and Sentinel](#redis-cluster-and-sentinel). |
| `addrs` | redis-* | — | Additional cluster seed nodes or sentinel addresses (`host:port`) beyond the host in `url`. Only valid with `mode: cluster` or `mode: sentinel`. |
| `master_name` | redis-* | — | Sentinel-monitored master name. Required with `mode: sentinel`. |
| `url` | sql | — | Postgres DSN with an explicit `sslmode`, such as `postgres://user:pass@host:port/db?sslmode=require`. Omitting `sslmode` means `prefer`, which the TLS 1.3 default rejects. Required. Provide it inline, through `--transport-url-file`, or through the `SQL_URL` fallback. An inline `url` wins over `--transport-url-file`, which wins over `SQL_URL`. |
| `retry_queue_name` | redis-* | `retry-sortedset` | Sorted set used for retry scheduling. |
| `result_queue_name` | redis-pubsub | `result-queue` | Channel for results. |
| `result_queue_name` | redis-sortedset | `result-list` | List for results. |
| `result_queue_name` | sql | `result-sql` | Default result route. |
| `result_batch_size` | sql | `32` | Most results written per transaction. If a write fails after retries, up to this many requests are redelivered and run inference again; lower values bound that cost at some throughput. |
| `cancel_check_batch_size` | sql | `256` | Most cancellation checks coalesced into one query. Workers check before sending each request and about once a second while it executes; batching keeps these checks off the per-request round-trip path. Size it near the worker count. |
| `cancel_check_linger_ms` | sql | `5` | How long a partial batch of cancellation checks waits for more before querying. |
| `max_connections` | sql | `32` | Most Postgres connections the processor opens; it keeps that many idle so bursts reuse them instead of starting a new backend per statement. Budget this times the processor count against the server's `max_connections`. |
| `lease_ttl_seconds` | sql | `30` | How long a processor that stopped heartbeating keeps its partitions before peers take them over and redeliver its in-flight requests. |
| `handoff_timeout_seconds` | sql | `900` | How long a processor handing partitions to a peer waits for its in-flight requests before the peer redelivers them. Set above the longest a worker can hold a request (gate wait plus `request-timeout`). |
| `poll_interval_ms` | redis-sortedset, sql | `1000` | Poll interval in milliseconds. |
| `batch_size` | redis-sortedset, sql, gcp-pubsub | `10` | Messages per poll (sortedset, sql) / inflight messages (Pub/Sub). |
| `enable_tracing` | redis-* | `false` | Per-command Redis tracing spans via `redisotel`. High span volume — debugging only. |
| `enable_tracing` | sql | `false` | Per-statement Postgres tracing spans via `otelpgx`. High span volume, debugging only. |
| `project_id` | gcp-pubsub | — | GCP project ID (required). |
| `result_topic_id` | gcp-pubsub | — | Default results topic ID. Required unless every topic entry sets its own `result_topic_id`. |
| `queues` / `topics` | all | — | Array of queue/topic entries (at least one required). See below. |

## Queue and Topic Entry Fields

Each entry in `queues`/`topics` describes one request source and where its requests dispatch to:

```json
{
   "queue_name": "batch_queue",
   "igw_base_url": "http://localhost:30800",
   "request_path_url": "/v1/completions",
   "inference_objective": "batch-task",
   "worker_pool_id": "qwen-pool",
   "gate_type": "prometheus-saturation",
   "gate_params": { "pool": "inference_pool_1", "threshold": "0.8" },
   "labels": { "tier": "batch", "team": "billing" }
}
```

**Common fields (all transports):**

| Field | Required | Default | Description |
|-------|----------|---------|-------------|
| `queue_name` (Redis) / `subscriber_id` (Pub/Sub) | yes | — | The Redis channel/sorted-set name, or the GCP Pub/Sub subscriber ID. The full `projects/<project>/subscriptions/<name>` path also works, and is needed for a subscription in another project. |
| `igw_base_url` | yes | — | Base URL of `llm-d-router`, an inference gateway, or target model server. |
| `request_path_url` | no | `/v1/completions` | Request path (e.g. `/v1/chat/completions`). |
| `inference_objective` | no | — | InferenceObjective for requests (set as the HTTP header `x-llm-d-inference-objective` if not empty). |
| `worker_pool_id` | no | `default` | The worker pool to route to (defined in the [worker pools configuration](deployment.md#worker-pools-configuration)). |
| `labels` | no | — | Key-value string pairs injected as routing metadata (`Labels`) into the internal request envelope at ingestion/pull time. Used e.g. for the `tier` label. |

**Gate fields (`redis-sortedset`, `sql`, and `gcp-pubsub` only):**

| Field | Required | Description |
|-------|----------|-------------|
| `gate_type` | no | The dispatch gate type for this queue/topic. See [Dispatch Gate Reference](dispatch-gates.md#dispatch-gate-reference). |
| `gate_params` | no | Key-value parameters for the gate. |

> **Note:** The ephemeral `redis-pubsub` transport does not support per-queue dispatch gates — `gate_type`/`gate_params` on its queue entries are ignored. Use `redis-sortedset` for per-queue gating.

**Additional fields (`redis-sortedset` and `sql` only):**

| Field | Required | Default | Description |
|-------|----------|---------|-------------|
| `id` | no | `queue_name` | Unique queue identifier; becomes the `queue_id` metric label. |
| `result_queue_name` | no | top-level `result_queue_name` | Per-queue result destination override. |
| `result_ttl_seconds` | no | `0` (no expiry) | When > 0, sets an expiry on the result destination each time results are pushed. Used for per-request result keys (frontend enqueue mode) so unfetched results are cleaned up. |
| `deadline_scaling` | no | — | **Experimental.** Publishes the replicas the queue's deployment needs to meet its deadlines, as a gauge for an autoscaler. See [Deadline Scaling](deadline-scaling.md). |
| `defer_late_requests` | no | `false` | **Experimental.** `redis-sortedset` only. When `true`, requests that have less time left than recent requests took are dispatched last while the ones behind them are about to run out of time too. See [Dispatch order](#dispatch-order). |

**Additional fields (`gcp-pubsub` only):**

| Field | Required | Default | Description |
|-------|----------|---------|-------------|
| `result_topic_id` | no | top-level `result_topic_id` | Per-topic result destination override. |

**Result routing precedence (`redis-sortedset` and `gcp-pubsub`):** the per-queue/per-topic result destination wins; otherwise the per-message `ResultQueueName` (`result_queue_name` on `api.RedisRequest` / `api.PubSubRequest`; a result topic on `gcp-pubsub`) is used; otherwise results go to the top-level default.

## Message Formats

### Request Messages

The async processor expects request messages to have the following format:

```json
{
    "id": "unique identifier for result mapping",
    "created": "created timestamp in Unix seconds",
    "deadline": "deadline in Unix seconds",
    "payload": {"regular inference payload"}
}
```

**Fields:**

| Field | Type | Description |
|-------|------|-------------|
| `id` | string | Unique identifier for result mapping (required) |
| `created` | int64 | Created timestamp in Unix seconds |
| `deadline` | int64 | Deadline in Unix seconds (required, must be positive) |
| `payload` | object | Inference request payload, forwarded to the inference gateway byte-for-byte |
| `metadata` | map[string]string | Optional caller-supplied pass-through data (e.g. tracing IDs, user labels) |
| `headers` | map[string]string | Optional HTTP headers forwarded on the outgoing dispatch request |
| `endpoint` | string | Optional per-request dispatch path; overrides the queue-level default when set |
| `model` | string | Optional model name, reported as `gen_ai.request.model` on traces. Does not change the dispatched body. |

**Example:**

```json
{
    "id": "19933123533434",
    "created": 1764044000,
    "deadline": 1764045130,
    "payload": {"model": "food-review", "prompt": "hi", "max_tokens": 10, "temperature": 0},
    "metadata": {"user": "batch-job-42"}
}
```

Producers handle wrapping these into the internal wire format used for persistence and routing.

### Result Messages

Results are written to the result queue/topic with the following structure:

```json
{
    "id": "id mapped to the request",
    "status_code": 200,
    "payload": "inference result payload"
}
```

**Fields:**

| Field | Type | Description |
|-------|------|-------------|
| `id` | string | The originating request's `id` |
| `status_code` | int | HTTP status code of the inference response. Present (> 0) whenever an HTTP response was received — including error statuses. |
| `payload` | string | The response body. On non-HTTP failures it carries a JSON `{"error": "<message>"}` object. |
| `payload_encoding` | string | Absent when `payload` is the body itself. `base64` when the body was not valid UTF-8 (audio, images) and `payload` holds its standard base64. Go consumers can call `ResultMessage.Body()`. |
| `content_type` | string | The inference response's `Content-Type` header, when it had one. |
| `headers` | object | Inference response headers matching `--result-header-prefixes` (chart: `ap.resultHeaderPrefixes`), keyed by lowercase name. Repeated headers are joined with `, `. Absent when none match. |
| `error_code` | string | Set for non-HTTP failures (when `status_code` is absent): `DEADLINE_EXCEEDED`, `CANCELLED`, `GATE_DROPPED`, `GATE_ERROR`, `INFERENCE_ERROR`, `INVALID_REQUEST`, `AUTH_ERROR`, `PARSE_ERROR`, `PAYLOAD_UNAVAILABLE`. See [request transform failures](request-body-transforms.md#failures) for the category mapping. A response larger than `--max-response-bytes` (chart: `ap.maxResponseBytes`) is not retried and yields `INFERENCE_ERROR`. |
| `error_message` | string | Human-readable description accompanying `error_code` |

Only `Transform` and `TransformContext` can produce `AUTH_ERROR` or `PARSE_ERROR`. For a terminal dispatch failure, the worker reports the HTTP `status_code` if it received a response. Without a response, it reports `INFERENCE_ERROR` for a non-retryable failure or `DEADLINE_EXCEEDED` when retries reach the deadline.

`--max-response-bytes` limits the response body before encoding. A base64-encoded body is about 4/3 of that size on the result transport, so size the limit to what the transport can deliver:

- `redis-pubsub`: Redis disconnects a subscriber whose output buffer passes 32 MB, or stays above 8 MB for 60 seconds (the default `client-output-buffer-limit pubsub 32mb 8mb 60`), and the result is lost. Keep binary results under about 6 MB (`--max-response-bytes=6000000`), or raise the Redis limit.
- `gcp-pubsub`: a message is at most 10 MB, so keep binary results under about 7 MB (`--max-response-bytes=7000000`).
- `redis-sortedset` (a Redis value is at most 512 MB) and `sql` (a `TEXT` value is at most 1 GB) store results without a lower limit.

[`examples/speech`](../examples/speech/main.go) submits a `/v1/audio/speech` request and writes the audio from its result to a file.

### Internal Wire Format

On the broker itself, messages travel in a tagged envelope carrying the request kind and internal routing (producers create this automatically):

```json
{"request_kind": "plain", "data": { "id": "...", "deadline": 1764045130, "payload": {} }}
```

You only need this format when publishing directly to the broker, bypassing a producer (see [Development](development.md#development)).

## Backend Compatibility

The Async Processor uses the Redis wire protocol for its message queue implementations (`redis-sortedset`, `redis-pubsub`) and dispatch gates (`redis`, `redis-leased-rate`, `redis-quota`). Redis-protocol-compatible backends such as [Valkey](https://valkey.io/) can be used with the existing Redis configuration surface.

The `url` field in the transport configuration (see [Transport Configuration](#transport-configuration)), `--transport-url-file`, the `REDIS_URL` environment variable, and the deprecated `--redis.*` CLI flags all work unchanged with Valkey — point them at your Valkey endpoint the same way you would with Redis.

> **Note:** The `url`/`redis.*` naming is retained because it refers to the wire protocol, not a specific product.

### Licensing

llm-d-async does not include or distribute a Redis or Valkey server. The container image holds only the processor binary, and the Helm chart connects to a server you provide. The client library, [go-redis](https://github.com/redis/go-redis), is BSD-2-Clause.

The server's license is that of the server you run. Valkey is BSD-3-Clause. Redis is BSD-3-Clause up to 7.2, RSALv2 or SSPLv1 for 7.4 to 7.8, and RSALv2, SSPLv1 or AGPLv3 from 8.0 (see [Redis licenses](https://redis.io/legal/licenses/)). The e2e tests and `deploy/install.sh` use Valkey.

### Redis Cluster and Sentinel

The Redis transports connect to a standalone server by default. Set `mode` in the transport config to use a different topology; the deprecated `--redis.*` flags are standalone only.

```json
{ "url": "rediss://user:pass@node-1:7000", "mode": "cluster", "addrs": ["node-2:7000", "node-3:7000"], "...": "..." }
{ "url": "redis://:pass@sentinel-1:26379/0", "mode": "sentinel", "addrs": ["sentinel-2:26379"], "master_name": "mymaster", "...": "..." }
```

- **`cluster`** builds a go-redis cluster client that follows `MOVED`/`ASK` redirections and slot migrations. A single configuration endpoint (for example an ElastiCache or Memorystore cluster endpoint) is enough; `addrs` adds seed nodes. Clusters serve database 0 only, so the URL must not select another database.
- **`sentinel`** builds a failover client: `url` and `addrs` are sentinel addresses, `master_name` is the monitored master, and the client follows a failover to the newly promoted master.

Producers must use the same topology: `producer.RedisSortedSetConfig` has matching `RedisMode`, `RedisAddrs` and `RedisMasterName` fields, and an injected cluster client is detected automatically.

In cluster mode every multi-key Lua script must stay within one hash slot. The shared keys keep their names: request queues, the retry queue, result lists and the per-request `request-active:<id>` / `request-cancel:<id>` markers, `request-generations:<id>` / `request-cancelled-generations:<id>` sets and `request-payload:<id>:<token>` keys are exactly what they are in standalone mode. The private bookkeeping keys are hash-tagged onto the shared key they belong to, so a queue named `request-sortedset` keeps its claims under `{request-sortedset}:claimed` rather than `request-sortedset:claimed` (a tagged key hashes like the bare key, so the pair shares a slot). The producer's per-queue `request-seq:<queue>:<deadline>` counters, which expire an hour after their deadline, and its `request-enqueued:<queue>:<token>` enqueue guards, one per submitted request for 2 minutes, follow the same rule. Standalone and sentinel deployments keep today's key names, so switching an existing deployment to cluster mode is a cutover: drain the queues first, because in-flight claims under the old names are not migrated.

A result list usually lands in a different slot than its request queue. Publishing a result then takes two single-slot steps instead of one atomic script: the dispatcher renews its lease, pushes the record, then drops the claim. A crash between the push and the drop leaves the claim to expire and be redelivered, so a consumer can see that result twice. This is within the transport's documented at-least-once contract, and [durable result delivery](guides/durable-result-delivery.md) de-duplicates it by `(ID, RequestToken)`; name the result list with the queue's hash tag (for example `{request-sortedset}:results`) if you want the atomic path back. A payload stored apart with `WithPayloadKeys` lives in its own slot too, so in cluster mode it is deleted with a separate command after the ack, and the producer writes it before the enqueue; a payload key that outlives a crash expires on its own.

The `redis`, `redis-quota` and `redis-leased-rate` gates reuse this transport's client, including its credentials and database, when their `address` matches (see [dispatch gates](dispatch-gates.md)); otherwise they open a standalone connection. Against a cluster, point standalone gates at a node that owns the key's slot or front them with a proxy, because a `MOVED` response fails the gate closed.

## Implementations

### Redis Sorted Set (Persisted)

A persisted implementation based on Redis SortedSets. Recommended for production: it offers persistence, priority sorting, and per-queue dispatch gates.

![Async Processor - Redis Sorted Set architecture](/docs/images/redis_sortedset_architecture.png "AP - Redis SortedSet")

#### Dispatch order

Each poll dispatches the requests with the earliest deadlines first. When requests arrive faster than they complete for long enough, the earliest deadlines are too close to meet, and the requests behind them are not dispatched until theirs are too close as well.

With `defer_late_requests: true` on a queue, each replica estimates how long a request takes from the last 128 it dispatched that completed or missed their deadline. The estimate is 1.25 times the longest completed one, from claim to result. If more of the 128 missed their deadline than completed, it is at least twice the most time a missed one had left. A request with less time left than the estimate is late.

- While the next request that is not late has at least twice the estimate left, dispatch stays by deadline. Every late request is over by the time that request would become late.
- When it has less, a poll dispatches the requests that are not late first, by deadline, and gives late ones what is left of the batch.

No request is ended before its deadline. One long request raises the estimate for the whole queue, so give requests of very different lengths separate queues.

#### Payload storage

The producer writes each payload inline in the queued request. With `producer.WithPayloadKeys()` it stores the payload under its own key, `request-payload:<id>:<token>`, deleted when the result is recorded.

- Enable `WithPayloadKeys` only once every dispatcher on the queue understands payload keys. An older dispatcher dispatches a `null` body.
- Run this Redis with `maxmemory-policy noeviction`. A request whose payload key was evicted ends with `PAYLOAD_UNAVAILABLE`.
- Before rolling dispatchers back to an older version, disable `WithPayloadKeys` and drain the request and retry queues: requests and retries written with it carry only the reference.

#### Legacy Redis Sorted Set command line parameters

> **Deprecated:** Prefer `--transport redis-sortedset` with `--transport-config`/`--transport-config-file` (see [Transport Configuration](#transport-configuration)). The `--redis.ss.*` and `--redis.url` flags below still work but are deprecated aliases translated into the transport config: `--redis.url` → `url`, `--redis.ss.poll-interval-ms` → `poll_interval_ms`, `--redis.ss.batch-size` → `batch_size`, `--redis.ss.result-queue-name` → `result_queue_name`, and the single-queue `--redis.ss.igw-base-url`/`--redis.ss.request-queue-name`/`--redis.ss.request-path-url`/`--redis.ss.inference-objective`/`--redis.ss.gate-type`/`--redis.ss.gate-params` (or `--redis.ss.queues-config`/`--redis.ss.queues-config-file`) → the `queues` array.

- `redis.url`: Redis/Valkey URL (e.g. `redis://user:pass@host:port/db` or `rediss://...` for TLS). Supports Redis-protocol-compatible backends such as Valkey. Can also be set via `REDIS_URL` env var.
- `redis.ss.igw-base-url`: Base URL of the IGW (e.g. https://localhost:30800).<br> Mutually exclusive with `redis.ss.queues-config-file` flag.
- `redis.ss.request-path-url`: Request path url (e.g.: "/v1/completions"). <br> Mutually exclusive with `redis.ss.queues-config-file` flag.
- `redis.ss.inference-objective`: InferenceObjective to use for requests (set as the HTTP header x-llm-d-inference-objective if not empty).  <br> Mutually exclusive with `redis.ss.queues-config-file` flag.
- `redis.ss.request-queue-name`: The name of the sorted-set for the requests. Default is <u>request-sortedset</u>.  <br> Mutually exclusive with `redis.ss.queues-config-file` flag.
- `redis.ss.result-queue-name`: The name of the list for the results. Default is <u>result-list</u>.
- `redis.ss.queues-config-file`: The configuration file name when using multiple queues — a JSON array of [queue entries](#queue-and-topic-entry-fields). <br> Mutually exclusive with `redis.ss.igw-base-url`, `redis.ss.request-queue-name`, `redis.ss.request-path-url` and `redis.ss.inference-objective` flags.
- `redis.ss.poll-interval-ms`: Poll interval in milliseconds. Default is <u>1000</u>.
- `redis.ss.batch-size`: Number of messages to process per poll. Default is <u>10</u>.
- `redis.ss.gate-type`: Gate type for single-queue mode (e.g., `redis`, `prometheus-saturation`). Only used when `redis.ss.queues-config-file` is not set.
- `redis.ss.gate-params`: JSON-encoded gate params map for single-queue mode (e.g., `{"address":"localhost:6379"}`). Only used when `redis.ss.queues-config-file` is not set.

### Redis Channels (Ephemeral)

<u>NOTE:</u> Consider using the [Redis Sorted Set](#redis-sorted-set-persisted) implementation for production use,
as it offers persistence and priority sorting.

An example implementation based on Redis channels is provided.

- Redis Channels as the request queues.
- Redis Sorted Set as the retry exponential backoff implementation.
- Redis Channel as the result queue.

This transport does not support per-queue dispatch gates (see [Queue and Topic Entry Fields](#queue-and-topic-entry-fields)).

![Async Processor - Redis architecture](/docs/images/redis_pubsub_architecture.png "AP - Redis")

#### Legacy Redis Channels command line parameters

> **Deprecated:** Prefer `--transport redis-pubsub` with `--transport-config`/`--transport-config-file` (see [Transport Configuration](#transport-configuration)). The `--redis.*` and `--redis.url` flags below still work but are deprecated aliases translated into the transport config: `--redis.url` → `url`, `--redis.retry-queue-name` → `retry_queue_name`, `--redis.result-queue-name` → `result_queue_name`, and the single-queue `--redis.igw-base-url`/`--redis.request-queue-name`/`--redis.request-path-url`/`--redis.inference-objective` (or `--redis.queues-config`/`--redis.queues-config-file`) → the `queues` array.

- `redis.url`: Redis/Valkey URL (e.g. `redis://user:pass@host:port/db` or `rediss://...` for TLS). Supports Redis-protocol-compatible backends such as Valkey. Can also be set via `REDIS_URL` env var.
- `redis.igw-base-url`: Base URL of the IGW (e.g. https://localhost:30800).<br> Mutually exclusive with `redis.queues-config-file` flag.
- `redis.request-path-url`: Request path url (e.g.: "/v1/completions"). <br> Mutually exclusive with `redis.queues-config-file` flag.
- `redis.inference-objective`: InferenceObjective to use for requests (set as the HTTP header x-llm-d-inference-objective if not empty).  <br> Mutually exclusive with `redis.queues-config-file` flag.
- `redis.request-queue-name`: The name of the channel for the requests. Default is <u>request-queue</u>.  <br> Mutually exclusive with `redis.queues-config-file` flag.
- `redis.retry-queue-name`: The name of the channel for the retries. Default is <u>retry-sortedset</u>.
- `redis.result-queue-name`: The name of the channel for the results. Default is <u>result-queue</u>.
- `redis.queues-config-file`: The configuration file name when using multiple queues — a JSON array of [queue entries](#queue-and-topic-entry-fields). <br> Mutually exclusive with `redis.igw-base-url`, `redis.request-queue-name`, `redis.request-path-url` and `redis.inference-objective` flags.

### SQL (Postgres)

> **Experimental:** opt in with `--transport sql`. Its config may change between releases without a deprecation period. The schema is versioned: the processor applies pending migrations at startup, and a producer refuses to start against a database that is missing the schema or behind it. See [SQL Transport Schema Migrations](sql-migrations.md).

A persisted implementation on Postgres, selected with `--transport sql`. It keeps the `redis-sortedset` semantics (earliest-deadline-first dispatch, fenced claims with lease-based redelivery, per-queue gates, exact backlog and deadline-proximity metrics) without a Redis dependency: several processors share one database. Producers submit with the `producer-sql` module against the same database. The `redis` and `redis-leased-rate` gate types still need Redis; use `sql-quota` in place of `redis-quota`. Every other gate type works unchanged.

### GCP Pub/Sub

The GCP PubSub implementation requires the user to configure the following:

- Requests Topic and a **Subscription** having the following configurations:
    - Exactly once delivery.
    - Retries with exponential backoff.
    - Dead Letter Queue (DLQ).
- Results Topic.

<u>Note:</u> If DLQ is NOT configured for the request topic, retried messages will be counted multiple times in the #_of_requests metric.

![Async Processor - GCP PubSub Architecture](/docs/images/gcp_pubsub_architecture.png "AP - GCP PubSub")

#### Legacy GCP PubSub command line parameters

> **Deprecated:** Prefer `--transport gcp-pubsub` with `--transport-config`/`--transport-config-file` (see [Transport Configuration](#transport-configuration)). The `--pubsub.*` flags below still work but are deprecated aliases translated into the transport config: `--pubsub.project-id` → `project_id`, `--pubsub.result-topic-id` → `result_topic_id`, `--pubsub.batch-size` → `batch_size`, and the single-topic `--pubsub.request-subscriber-id`/`--pubsub.igw-base-url`/`--pubsub.request-path-url`/`--pubsub.inference-objective` (or `--pubsub.topics-config-file`) → the `topics` array. Per-topic gating (formerly the `gcp-pubsub-gated` implementation) is now configured with `gate_type`/`gate_params` in each topic entry.

- `pubsub.project-id`: The name GCP project ID using the PubSub API.
- `pubsub.igw-base-url`: Base URL of the IGW (e.g. https://localhost:30800).<br> Mutually exclusive with `pubsub.topics-config-file` flag.
- `pubsub.request-path-url`: Request path url (e.g.: "/v1/completions"). <br> Mutually exclusive with `pubsub.topics-config-file` flag.
- `pubsub.inference-objective`: InferenceObjective to use for requests (set as the HTTP header x-llm-d-inference-objective if not empty). <br> Mutually exclusive with `pubsub.topics-config-file` flag.
- `pubsub.request-subscriber-id`: The subscriber ID for the requests topic.<br> Mutually exclusive with `pubsub.topics-config-file` flag.
- `pubsub.result-topic-id`: The results topic ID.
- `pubsub.batch-size`: Number of inflight messages. Default is <u>10</u>.
- `pubsub.topics-config-file`: The configuration file name when using multiple topics — a JSON array of [topic entries](#queue-and-topic-entry-fields). <br> Mutually exclusive with `pubsub.request-subscriber-id`, `pubsub.request-path-url` and `pubsub.inference-objective` flags.
