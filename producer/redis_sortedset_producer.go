package producer

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/llm-d/llm-d-async/api"
	"github.com/redis/go-redis/v9"
)

var (
	_ Producer              = (*RedisSortedSetProducer)(nil)
	_ DurableResultProducer = (*RedisSortedSetProducer)(nil)
)

// RedisSortedSetProducer implements Producer using Redis sorted set for requests
// and Redis list for results.
type RedisSortedSetProducer struct {
	client        redis.UniversalClient
	managedClient bool
	// clusterKeys selects the hash-tagged layout for private keys (enqueue
	// sequence, result claims) so each script stays within one Redis
	// Cluster slot, and splits the per-request markers out of scripts.
	clusterKeys                bool
	requestQueueName           string
	resultQueueName            string
	resultClaimLeaseTTL        time.Duration
	resultClaimReclaimInterval time.Duration
	payloadKeys                bool
}

const (
	cancellationMarkerTTL = 7 * 24 * time.Hour
	payloadTTLGrace       = 10 * time.Minute
)

// submitRequestScript assigns the enqueue sequence and enqueues the request
// as ARGV[4] .. seq .. ARGV[5], scored as api.InternalRequest.QueueScore.
// Standalone only: its keys span several cluster slots.
// KEYS[4] is the enqueue guard (see enqueueGuardKey). KEYS[5] collects the
// tokens of the ID's generations for CancelRequests and lives until the latest
// deadline among them. KEYS[6], when present, is the payload key.
var submitRequestScript = redis.NewScript(`
if not redis.call("SET", KEYS[4], "1", "NX", "PX", ARGV[7]) then
  return 0
end
local seq = redis.call("INCR", KEYS[1])
redis.call("EXPIREAT", KEYS[1], ARGV[3])
redis.call("SET", KEYS[2], ARGV[1], "PX", ARGV[2])
redis.call("SADD", KEYS[5], ARGV[1])
if redis.call("PTTL", KEYS[5]) < tonumber(ARGV[2]) then
  redis.call("PEXPIRE", KEYS[5], ARGV[2])
end
local score = tonumber(ARGV[6]) + math.min(seq, 2097151) / 2097152
redis.call("ZADD", KEYS[3], string.format("%.17g", score), ARGV[4] .. seq .. ARGV[5])
if KEYS[6] then
  redis.call("SET", KEYS[6], ARGV[8], "PX", ARGV[9])
end
return seq
`)

// addGenerationsScript adds generation tokens to a set and extends its TTL to
// at least ttlMillis. One script, so a racing or retried call can neither
// shorten the set's life nor leave it without an expiry.
// KEYS: set. ARGV: ttlMillis, token...
var addGenerationsScript = redis.NewScript(`
for i = 2, #ARGV do
  redis.call("SADD", KEYS[1], ARGV[i])
end
if redis.call("PTTL", KEYS[1]) < tonumber(ARGV[1]) then
  redis.call("PEXPIRE", KEYS[1], ARGV[1])
end
return 1
`)

// enqueueRequestScript is the cluster-mode half of submitRequestScript: the
// sequence counter, the enqueue guard and the queue share a slot, while the
// per-request markers are written beforehand with single-key commands.
// KEYS: seq, queue, guard. ARGV: seqExpireAt, jsonBefore, jsonAfter, deadline,
// guardTTLMillis.
var enqueueRequestScript = redis.NewScript(`
if not redis.call("SET", KEYS[3], "1", "NX", "PX", ARGV[5]) then
  return 0
end
local seq = redis.call("INCR", KEYS[1])
redis.call("EXPIREAT", KEYS[1], ARGV[1])
local score = tonumber(ARGV[4]) + math.min(seq, 2097151) / 2097152
redis.call("ZADD", KEYS[2], string.format("%.17g", score), ARGV[2] .. seq .. ARGV[3])
return seq
`)

const (
	enqueueSeqPlaceholder     = -1
	enqueueSeqFieldJSON       = `"enqueue_seq":`
	enqueueSeqPlaceholderJSON = enqueueSeqFieldJSON + "-1"
	enqueueSeqGrace           = time.Hour
	// enqueueGuardTTL outlasts the retries of one script run. Under the
	// go-redis defaults the last retry runs at most about 53s after the first
	// attempt: the first attempt's 5s read timeout, then three retries of up
	// to 16s each (pool wait, dial and write timeouts). A read_timeout above
	// about 14s or a larger max_retries in the Redis URL can push the retries
	// past this TTL. It is relative and independent of the deadline: a server
	// clock ahead of the producer cannot expire the guard before a retry, and
	// guards do not accumulate for the length of a long deadline after their
	// requests complete.
	enqueueGuardTTL = 2 * time.Minute
)

// enqueueSeqKey names the per-queue, per-deadline sequence counter. In
// cluster mode the queue segment is hash-tagged so the counter shares the
// queue's slot and the enqueue stays atomic.
func enqueueSeqKey(queueName string, deadline int64, cluster bool) string {
	return fmt.Sprintf("request-seq:%s:%d", slotKey(queueName, cluster), deadline)
}

// enqueueGuardKey marks that the submit holding token has enqueued. go-redis
// retries a command whose reply was lost, so the enqueue script can run twice
// for one SubmitRequest; the guard keeps the retry from adding a second queue
// member. It shares the queue's slot like the sequence counter.
func enqueueGuardKey(queueName, token string, cluster bool) string {
	return fmt.Sprintf("request-enqueued:%s:%s", slotKey(queueName, cluster), token)
}

// ProducerOption is a functional option for NewRedisSortedSetProducer.
type ProducerOption func(*RedisSortedSetProducer) error

// WithRedisClient injects a pre-configured client (standalone, cluster or
// failover), allowing callers to instrument it (e.g. with OpenTelemetry
// tracing/metrics hooks) before use. When provided, RedisURL and the other
// Redis* fields in the config are not required.
// The caller retains ownership of the client; Close() will not close it.
func WithRedisClient(client redis.UniversalClient) ProducerOption {
	return func(p *RedisSortedSetProducer) error {
		if client == nil {
			return errors.New("WithRedisClient: client must not be nil")
		}
		p.client = client
		return nil
	}
}

// WithResultClaimLeaseTTL configures the crash-detection window for durable
// result deliveries. The default is five minutes.
func WithResultClaimLeaseTTL(ttl time.Duration) ProducerOption {
	return func(p *RedisSortedSetProducer) error {
		if ttl <= 0 {
			return errors.New("WithResultClaimLeaseTTL: duration must be positive")
		}
		p.resultClaimLeaseTTL = ttl
		return nil
	}
}

// WithResultClaimReclaimInterval configures how often ReceiveResult checks for
// pending results and expired claims. The default is one second.
func WithResultClaimReclaimInterval(interval time.Duration) ProducerOption {
	return func(p *RedisSortedSetProducer) error {
		if interval <= 0 {
			return errors.New("WithResultClaimReclaimInterval: duration must be positive")
		}
		p.resultClaimReclaimInterval = interval
		return nil
	}
}

// WithPayloadKeys stores each request's payload under its own Redis key.
func WithPayloadKeys() ProducerOption {
	return func(p *RedisSortedSetProducer) error {
		p.payloadKeys = true
		return nil
	}
}

// RedisSortedSetConfig contains configuration for the Redis sorted set producer.
type RedisSortedSetConfig struct {
	// RedisURL is a Redis URL (e.g. "redis://user:pass@host:port/db" or "rediss://..." for TLS).
	// Required unless a client is injected via WithRedisClient.
	RedisURL string

	// RedisMode selects the topology: RedisModeStandalone (default),
	// RedisModeCluster or RedisModeSentinel. Credentials, TLS and tuning
	// still come from RedisURL. Ignored when a client is injected.
	RedisMode string

	// RedisAddrs lists additional cluster seed nodes or sentinel addresses
	// beyond the host in RedisURL. Only valid with cluster or sentinel mode.
	RedisAddrs []string

	// RedisMasterName is the sentinel-monitored master. Required in
	// sentinel mode.
	RedisMasterName string

	// RequestQueueName is the name of the Redis sorted set for requests.
	// Typically shared across all tenants.
	// Default: "request-sortedset"
	RequestQueueName string

	// ResultQueueName is the full Redis list key for results.
	// Must match the dispatcher/consumer result_queue_name configuration.
	// Example: "llm-d-async:results:pool-a:$batch"
	ResultQueueName string
}

// NewRedisSortedSetProducer creates a new producer using Redis sorted set.
// Use WithRedisClient to inject a pre-configured client (e.g. with tracing hooks).
func NewRedisSortedSetProducer(config RedisSortedSetConfig, opts ...ProducerOption) (*RedisSortedSetProducer, error) {
	if config.ResultQueueName == "" {
		return nil, errors.New("ResultQueueName is required")
	}

	if config.RequestQueueName == "" {
		config.RequestQueueName = "request-sortedset"
	}

	p := &RedisSortedSetProducer{
		requestQueueName:           config.RequestQueueName,
		resultQueueName:            config.ResultQueueName,
		resultClaimLeaseTTL:        defaultResultClaimLeaseTTL,
		resultClaimReclaimInterval: defaultResultClaimReclaimInterval,
	}

	for _, opt := range opts {
		if err := opt(p); err != nil {
			return nil, err
		}
	}

	if p.client == nil {
		client, err := newRedisClient(config)
		if err != nil {
			return nil, err
		}
		p.client = client
		p.managedClient = true
	}
	p.clusterKeys = isClusterClient(p.client)

	// Test connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := p.client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("failed to connect to Redis: %w", err)
	}

	return p, nil
}

// toInternalRequest builds an InternalRequest with routing merged from the concrete
// *RedisRequest / *PubSubRequest, or a *RequestMessage / default Request message view.
func toInternalRequest(req api.Request) *api.InternalRequest {
	ir := &api.InternalRequest{InternalRouting: api.InternalRouting{}}
	switch v := req.(type) {
	case *api.RequestMessage:
		if v == nil {
			return ir
		}
		cp := *v
		ir.PublicRequest = &cp
		return ir
	case *api.RedisRequest:
		if v == nil {
			return ir
		}
		ir2 := *v
		if ir2.RequestQueueName != "" {
			ir.RequestQueueName = ir2.RequestQueueName
		}
		if ir2.ResultQueueName != "" {
			ir.ResultQueueName = ir2.ResultQueueName
		}
		ir.PublicRequest = &ir2
		return ir
	case *api.PubSubRequest:
		if v == nil {
			return ir
		}
		ir2 := *v
		if ir2.PubSubID != "" {
			ir.TransportCorrelationID = ir2.PubSubID
		}
		ir.PublicRequest = &ir2
		return ir
	default:
		ir.PublicRequest = &api.RequestMessage{
			ID:       req.ReqID(),
			Created:  req.ReqCreated(),
			Deadline: req.ReqDeadline(),
			Payload:  req.ReqPayload(),
			Metadata: req.ReqMetadata(),
			Headers:  req.ReqHeaders(),
			Endpoint: req.ReqEndpoint(),
			Model:    req.ReqModel(),
		}
		return ir
	}
}

// SubmitRequest adds a request to the Redis sorted set, scored by QueueScore.
func (p *RedisSortedSetProducer) SubmitRequest(ctx context.Context, req api.Request) error {
	if req == nil {
		return errors.New("request is required")
	}
	ir := toInternalRequest(req)
	r := ir.PublicRequest
	if r == nil {
		return errors.New("request is required")
	}

	if r.ReqID() == "" {
		return errors.New("request ID is required")
	}

	deadline := r.ReqDeadline()
	if deadline <= 0 {
		return errors.New("deadline is required and must be a positive Unix timestamp")
	}
	// The queue score keeps the enqueue order of requests sharing a deadline
	// only for deadlines below 2^32 seconds; a deadline in milliseconds is past it.
	if deadline >= 1<<32 {
		return fmt.Errorf("deadline %d is too large for Unix seconds; is it in milliseconds?", deadline)
	}

	// Apply producer-level defaults for queue routing if not set by caller
	if ir.ResultQueueName == "" {
		ir.ResultQueueName = p.resultQueueName
	}

	if ir.RequestQueueName == "" {
		ir.RequestQueueName = p.requestQueueName
	}
	activeTTL := time.Until(time.Unix(deadline, 0))
	if activeTTL <= 0 {
		return errors.New("deadline has already expired")
	}
	token, err := newRequestToken()
	if err != nil {
		return fmt.Errorf("failed to create request token: %w", err)
	}
	ir.RequestToken = token
	ir.EnqueueSeq = enqueueSeqPlaceholder

	if payload := r.ReqPayload(); payload != nil {
		trimmed := bytes.TrimSpace(payload)
		if !json.Valid(trimmed) || (trimmed[0] != '{' && string(trimmed) != "null") {
			return errors.New("invalid payload: must be a JSON object or null")
		}
	}

	var envelope, payload []byte
	if p.payloadKeys {
		ir.PayloadRef = api.RequestPayloadKey(r.ReqID(), token)
		envelope, payload, err = api.SplitPayload(ir)
	} else {
		envelope, err = json.Marshal(ir)
	}
	if err != nil {
		return fmt.Errorf("failed to marshal request: %w", err)
	}
	at := bytes.Index(envelope, []byte(enqueueSeqPlaceholderJSON))
	if at < 0 {
		return errors.New("marshaled request is missing the enqueue_seq placeholder")
	}

	// Neither path deletes a cancellation marker left by an earlier generation
	// of this request ID. The marker holds that generation's token, which the
	// dispatcher does not match against this request, and expires after
	// cancellationMarkerTTL. Deleting it would un-cancel the earlier generation
	// while it is still queued, and a retried cluster pipeline could remove a
	// cancel issued between the attempts.
	targetQueue := ir.RequestQueueName
	seqExpireAt := time.Unix(deadline, 0).Add(enqueueSeqGrace).Unix()
	payloadTTL := activeTTL + payloadTTLGrace
	if p.clusterKeys {
		err = p.enqueueCluster(ctx, r.ReqID(), ir.RequestToken, targetQueue, deadline, activeTTL, seqExpireAt,
			envelope[:at+len(enqueueSeqFieldJSON)], envelope[at+len(enqueueSeqPlaceholderJSON):],
			ir.PayloadRef, payload, payloadTTL)
	} else {
		keys := []string{
			enqueueSeqKey(targetQueue, deadline, false),
			api.RequestActiveTokenKey(r.ReqID()),
			targetQueue,
			enqueueGuardKey(targetQueue, ir.RequestToken, false),
			api.RequestGenerationsKey(r.ReqID()),
		}
		args := []any{
			ir.RequestToken,
			max(activeTTL.Milliseconds(), 1),
			seqExpireAt,
			envelope[:at+len(enqueueSeqFieldJSON)],
			envelope[at+len(enqueueSeqPlaceholderJSON):],
			deadline,
			enqueueGuardTTL.Milliseconds(),
		}
		if ir.PayloadRef != "" {
			keys = append(keys, ir.PayloadRef)
			args = append(args, payload, payloadTTL.Milliseconds())
		}
		err = submitRequestScript.Run(ctx, p.client, keys, args...).Err()
	}
	if err != nil {
		return fmt.Errorf("failed to add request to queue: %w", err)
	}

	return nil
}

// enqueueCluster is SubmitRequest's write path when the keys cannot share a
// slot. The generations set, the active-token marker and the payload are
// written first with single-key commands, then the sequence stamp and ZADD run
// in one script on the queue's slot. If the script fails, they merely outlive
// a request that never enqueued, and expire with the deadline.
func (p *RedisSortedSetProducer) enqueueCluster(ctx context.Context, reqID, token, queue string, deadline int64, activeTTL time.Duration, seqExpireAt int64, jsonBefore, jsonAfter []byte, payloadRef string, payload []byte, payloadTTL time.Duration) error {
	// The generations set keeps the latest deadline among its generations, so
	// a resubmission with an earlier deadline cannot expire an older one that
	// is still queued.
	if err := addGenerationsScript.Run(ctx, p.client, []string{api.RequestGenerationsKey(reqID)},
		max(activeTTL.Milliseconds(), 1), token).Err(); err != nil {
		return fmt.Errorf("failed to add a generation of request %q: %w", reqID, err)
	}
	pipe := p.client.Pipeline()
	pipe.Set(ctx, api.RequestActiveTokenKey(reqID), token, activeTTL)
	if payloadRef != "" {
		pipe.Set(ctx, payloadRef, payload, payloadTTL)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return err
	}
	return enqueueRequestScript.Run(ctx, p.client,
		[]string{enqueueSeqKey(queue, deadline, true), queue, enqueueGuardKey(queue, token, true)},
		seqExpireAt, jsonBefore, jsonAfter, deadline, enqueueGuardTTL.Milliseconds(),
	).Err()
}

// CancelRequests marks request IDs as cancelled so dequeue/dispatch paths can
// drop them. It cancels every generation of an ID submitted before the call,
// queued or already claimed; a later submission reusing the ID is not cancelled.
func (p *RedisSortedSetProducer) CancelRequests(ctx context.Context, requestIDs []string) error {
	if len(requestIDs) == 0 {
		return nil
	}

	// The tokens in the generations set are added to the cancelled-generations
	// set, which the dispatcher checks next to the marker. The marker still
	// copies the active generation token, for dispatchers that read only the
	// marker. Single-key steps rather than one script: the keys sit in
	// different cluster slots, and a resubmission racing the copy is left out
	// of it, as a submission after the call is.
	for _, requestID := range requestIDs {
		if requestID == "" {
			continue
		}
		reads := p.client.Pipeline()
		activeCmd := reads.Get(ctx, api.RequestActiveTokenKey(requestID))
		generationsCmd := reads.SMembers(ctx, api.RequestGenerationsKey(requestID))
		_, _ = reads.Exec(ctx)
		active, err := activeCmd.Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return fmt.Errorf("failed to mark request %q as cancelled: %w", requestID, err)
		}
		generations, err := generationsCmd.Result()
		if err != nil {
			return fmt.Errorf("failed to mark request %q as cancelled: %w", requestID, err)
		}
		// An older producer writes only the active token.
		if active != "" && !slices.Contains(generations, active) {
			generations = append(generations, active)
		}
		if len(generations) == 0 {
			continue
		}
		args := []any{cancellationMarkerTTL.Milliseconds()}
		for _, token := range generations {
			args = append(args, token)
		}
		writes := p.client.Pipeline()
		// EVAL, not EVALSHA: a pipelined script cannot fall back on NOSCRIPT.
		addGenerationsScript.Eval(ctx, writes, []string{api.RequestCancelledGenerationsKey(requestID)}, args...)
		if active != "" {
			writes.Set(ctx, api.RequestCancellationKey(requestID), active, cancellationMarkerTTL)
		}
		if _, err := writes.Exec(ctx); err != nil {
			return fmt.Errorf("failed to mark request %q as cancelled: %w", requestID, err)
		}
	}
	return nil
}

func newRequestToken() (string, error) {
	token := make([]byte, 16)
	if _, err := rand.Read(token); err != nil {
		return "", err
	}
	return hex.EncodeToString(token), nil
}

// GetResult retrieves a result from the Redis list, blocking until one is available.
// Cancellation is checked between one-second blocking waits, so an empty queue
// can delay observing cancellation by approximately one second.
func (p *RedisSortedSetProducer) GetResult(ctx context.Context) (*api.ResultMessage, error) {
	// A zero BRPOP timeout blocks indefinitely: go-redis does not interrupt an
	// in-flight read when the context is cancelled. Bound each empty wait so we
	// can check the context without leaving a background pop consuming results.
	for {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("failed to get result: %w", err)
		}
		result, err := p.client.BRPop(ctx, time.Second, p.resultQueueName).Result()
		if errors.Is(err, redis.Nil) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("failed to get result: %w", err)
		}

		// BRPOP returns [queueName, value]
		if len(result) != 2 {
			return nil, errors.New("unexpected BRPOP result format")
		}

		return p.parseResult(result[1])
	}
}

// parseResult parses a JSON result message.
func (p *RedisSortedSetProducer) parseResult(data string) (*api.ResultMessage, error) {
	return parseInternalResult(data)
}

// Close closes the Redis connection if the client was created internally.
// Externally injected clients (via WithRedisClient) are not closed.
func (p *RedisSortedSetProducer) Close() error {
	if p.managedClient {
		return p.client.Close()
	}
	return nil
}

// RequestQueueDepth returns the number of pending requests in the queue.
func (p *RedisSortedSetProducer) RequestQueueDepth(ctx context.Context) (int64, error) {
	return p.client.ZCard(ctx, p.requestQueueName).Result()
}

// ResultQueueDepth returns the number of results waiting to be consumed.
func (p *RedisSortedSetProducer) ResultQueueDepth(ctx context.Context) (int64, error) {
	return p.client.LLen(ctx, p.resultQueueName).Result()
}

// ClearRequestQueue removes all pending requests from the queue.
func (p *RedisSortedSetProducer) ClearRequestQueue(ctx context.Context) error {
	return p.client.Del(ctx, p.requestQueueName).Err()
}

// ClearResultQueue removes all results from the queue.
func (p *RedisSortedSetProducer) ClearResultQueue(ctx context.Context) error {
	keys := newResultClaimKeys(p.resultQueueName, p.clusterKeys)
	// One DEL per key: a multi-key DEL across slots is illegal in cluster
	// mode, and the pending list never shares a slot with the others there.
	for _, key := range []string{keys.pending, keys.claimed, keys.owners, keys.idx, keys.tombstones} {
		if err := p.client.Del(ctx, key).Err(); err != nil {
			return err
		}
	}
	return nil
}
