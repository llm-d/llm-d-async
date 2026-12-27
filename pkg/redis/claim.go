package redis

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/llm-d/llm-d-async/api"
	"github.com/redis/go-redis/v9"
	"sigs.k8s.io/controller-runtime/pkg/log"
	logutil "sigs.k8s.io/gateway-api-inference-extension/pkg/common/observability/logging"
)

// Claim-based durable dequeue for the sorted-set transport.
//
// Requests leave the pending zset only when claimed under a lease; the claim
// is dropped exactly once per terminal outcome (ack, release, or expiry
// redelivery). Delivery is at-least-once across crashes; only the current
// lease owner may ack, so stale completions are fenced. Requires Redis
// persistence (AOF/replication). See docs/guides/durable-dequeue.md.

const (
	// reclaimGraceAfterDeadline extends leases past the request deadline
	// so a claim never expires into an already-expired request; it must
	// exceed the worker's request timeout to avoid racing real results.
	reclaimGraceAfterDeadline = 5 * time.Minute

	// reclaimBatchSize bounds how many expired claims one reclaimer pass
	// releases, keeping each tick's Redis work bounded under backlog.
	reclaimBatchSize = 100

	// claimTokenBytes is the entropy of the per-claim ownership token.
	claimTokenBytes = 8

	// parkedClaimDropTimeout is half the ~10s a full 2m drain leaves of a 130s grace period.
	parkedClaimDropTimeout = 5 * time.Second

	// parkedDropStarvationPollInterval and parkedDropStarvationTicks bound how
	// long an original-client parked drop may sit waiting for a pooled socket
	// before switching to the isolated shutdown recovery client.
	parkedDropStarvationPollInterval = 25 * time.Millisecond
	parkedDropStarvationTicks        = 3
)

// claimKeys bundles the Redis keys implementing claims for one queue. The
// pending zset is the shared contract with producers and keeps its name; the
// other three are private to the dispatcher and, in cluster mode, are
// hash-tagged into the pending key's slot (see slotKey).
type claimKeys struct {
	pending string // zset: reqID-scored members awaiting dispatch
	claimed string // hash: claimKey -> original member JSON
	owners  string // hash: claimKey -> ownership token
	idx     string // zset: claimKey -> lease expiry unix seconds
}

func newClaimKeys(queueName string, cluster bool) claimKeys {
	base := slotKey(queueName, cluster)
	return claimKeys{
		pending: queueName,
		claimed: base + ":claimed",
		owners:  base + ":claim-owners",
		idx:     base + ":claims-idx",
	}
}

// CLAIM moves one member from pending to claimed. Returns 0 when another
// consumer won. Overwrites an existing self-claim (retried requests re-enter
// pending while still owned).
var claimScript = redis.NewScript(`
if redis.call('ZREM', KEYS[1], ARGV[2]) == 0 then
  return 0
end
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
redis.call('HSET', KEYS[3], ARGV[1], ARGV[3])
redis.call('ZADD', KEYS[4], ARGV[4], ARGV[1])
return 1
`)

// RELEASE hands a claimed request back to pending at its queue score.
// Token-guarded: a stale owner must not drop the new owner's claim.
var releaseClaimScript = redis.NewScript(`
if redis.call('HGET', KEYS[3], ARGV[1]) ~= ARGV[4] then
  return 0
end
redis.call('ZADD', KEYS[1], tonumber(ARGV[3]), ARGV[2])
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('HDEL', KEYS[3], ARGV[1])
redis.call('ZREM', KEYS[4], ARGV[1])
return 1
`)

// ACKRESULT records a terminal result and drops the claim atomically.
// Only the current owner may publish; stale owners are fenced. Missing
// owners or token mismatches return 0, preventing duplicate pushes.
// Requires the result list to share a slot with the claim keys; see
// ackResultCrossSlot for the cluster-mode alternative.
//
// KEYS: claimed, owners, idx, resultList, [payload]
// ARGV: id, resultJSON, token, listTTLSeconds
// Returns 1 when the result was recorded, 0 when fenced as stale.
var ackResultScript = redis.NewScript(`
local owner = redis.call('HGET', KEYS[2], ARGV[1])
if not owner or owner ~= ARGV[3] or ARGV[3] == "" then
  return 0
end
redis.call('LPUSH', KEYS[4], ARGV[2])
local listTTL = tonumber(ARGV[4])
if listTTL > 0 then
  redis.call('EXPIRE', KEYS[4], listTTL)
end
redis.call('HDEL', KEYS[1], ARGV[1])
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[3], ARGV[1])
if KEYS[5] then
  redis.call('DEL', KEYS[5])
end
return 1
`)

// PUSHRESULT appends a result record and applies the list TTL. Second step
// of the cross-slot ack.
var pushResultScript = redis.NewScript(`
redis.call('LPUSH', KEYS[1], ARGV[1])
local listTTL = tonumber(ARGV[2])
if listTTL > 0 then
  redis.call('EXPIRE', KEYS[1], listTTL)
end
return 1
`)

// DROPCLAIM removes a claim whose result has already been pushed. Token-
// guarded like RELEASE so a stale owner cannot drop a redelivered claim.
// Third step of the cross-slot ack.
var dropClaimScript = redis.NewScript(`
if redis.call('HGET', KEYS[2], ARGV[1]) ~= ARGV[2] then
  return 0
end
redis.call('HDEL', KEYS[1], ARGV[1])
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[3], ARGV[1])
return 1
`)

// DROPPARKEDCLAIM drops the claim of a request parked for retry, owner-fenced
// like DROPCLAIM, but only while the parked member is still in the retry set
// or back in its request queue. Otherwise the claim is kept, so it lapses and
// the reclaimer redelivers the request.
//
// KEYS: claimed, owners, idx, pending, [retry]
// ARGV: id, token, member
// Returns 1 when dropped, 0 when not the owner, -1 when kept.
var dropParkedClaimScript = redis.NewScript(`
if redis.call('HGET', KEYS[2], ARGV[1]) ~= ARGV[2] then
  return 0
end
if not (KEYS[5] and redis.call('ZSCORE', KEYS[5], ARGV[3])) and not redis.call('ZSCORE', KEYS[4], ARGV[3]) then
  return -1
end
redis.call('HDEL', KEYS[1], ARGV[1])
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[3], ARGV[1])
return 1
`)

// RECLAIMIFEXPIRED redelivers an expired claim back to pending at its queue
// score; renewed claims and ghosts are left alone.
var reclaimExpiredScript = redis.NewScript(`
local exp = redis.call('ZSCORE', KEYS[4], ARGV[1])
if not exp then
  return 0
end
if tonumber(exp) > tonumber(ARGV[3]) then
  return 0
end
local payload = redis.call('HGET', KEYS[2], ARGV[1])
if not payload then
  redis.call('ZREM', KEYS[4], ARGV[1])
  return 0
end
redis.call('ZADD', KEYS[1], tonumber(ARGV[2]), payload)
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('HDEL', KEYS[3], ARGV[1])
redis.call('ZREM', KEYS[4], ARGV[1])
return 1
`)

// RENEWCLAIM extends a live claim's lease. Token-guarded: stale owners
// cannot extend a claim they no longer own. Returns 1 on success, -1 on
// token mismatch, 0 if no claim exists. Verified via HGET owners vs token
// — old replica heartbeat after takeover gets -1 and deletes local handle.
var renewClaimScript = redis.NewScript(`
if redis.call('HGET', KEYS[3], ARGV[1]) ~= ARGV[3] then
  if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 1 then
    return -1
  end
  return 0
end
redis.call('ZADD', KEYS[2], tonumber(ARGV[2]), ARGV[1])
return 1
`)

// PARKRETRY extends a claim's lease and parks its retry in one step.
// Token-guarded like RENEWCLAIM: only the claim's owner may park a retry.
// Requires the retry set to share a slot with the claim keys.
//
// KEYS: claimed, owners, idx, retry
// ARGV: id, token, lease expiry, retry score, member
// Returns 1 when parked, -1 on token mismatch, 0 if no claim exists.
var parkRetryScript = redis.NewScript(`
if redis.call('HGET', KEYS[2], ARGV[1]) ~= ARGV[2] then
  if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 1 then
    return -1
  end
  return 0
end
redis.call('ZADD', KEYS[3], tonumber(ARGV[3]), ARGV[1])
redis.call('ZADD', KEYS[4], tonumber(ARGV[4]), ARGV[5])
return 1
`)

// newClaimToken generates the per-claim ownership token that lets ack/release
// distinguish "my claim" from "a claim redelivered to another instance".
func newClaimToken() (string, error) {
	buf := make([]byte, claimTokenBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate claim token: %w", err)
	}
	return hex.EncodeToString(buf), nil
}

// claimKey returns the generation-scoped map key. RequestToken is the
// per-enqueue generation UUID; ReqID alone may be reused across
// submissions (see redis_sortedset_producer.go:206-208).
func claimKey(requestID, requestToken string) string {
	if requestToken == "" {
		return requestID
	}
	return requestID + "\x00" + requestToken
}

// claimHandle is what this instance tracks per in-flight request: the
// ownership proof plus everything the heartbeater needs to renew the claim
// without re-reading Redis state.
type claimHandle struct {
	token        string
	queue        string
	deadline     float64
	requestID    string
	requestToken string
	// retryMember is the retry set member the retry worker parked this request
	// as, empty if it is not parked. Only that worker sets it; Shutdown reads it
	// after the worker has exited.
	retryMember string
}

// claimExpiry computes the lease deadline for a request claimed now: the
// lease TTL, capped so it never outlives the request deadline plus grace —
// an expired request must terminate through the deadline-exceeded path, not
// linger claimed.
func (r *RedisSortedSetFlow) claimExpiry(deadline float64) float64 {
	now := float64(time.Now().Unix())
	expiry := now + r.claimLeaseTTL.Seconds()
	if grace := float64(reclaimGraceAfterDeadline.Seconds()); deadline > 0 && deadline+grace < expiry {
		expiry = deadline + grace
	}
	return expiry
}

// claimRequestHandle claims one peeked request and returns its immutable
// ownership handle so callers never re-read the latest handle at dispatch.
func (r *RedisSortedSetFlow) claimRequestHandle(ctx context.Context, queueName string, ir *api.InternalRequest, member string, deadline float64) (*claimHandle, bool, error) {
	token, err := newClaimToken()
	if err != nil {
		return nil, false, err
	}
	keys := newClaimKeys(queueName, r.clusterKeys)
	// Key Redis claim state by generation (ID + RequestToken) so concurrent
	// submissions with the same ReqID cannot overwrite each other's claim.
	reqID := ir.PublicRequest.ReqID()
	reqToken := ir.RequestToken
	claimID := claimKey(reqID, reqToken)
	res, err := claimScript.Run(ctx, r.rdb, []string{
		keys.pending, keys.claimed, keys.owners, keys.idx,
	}, claimID, member, token, r.claimExpiry(deadline)).Int()
	if err != nil {
		return nil, false, fmt.Errorf("claim request %q on queue %q: %w", reqID, queueName, err)
	}
	if res == 0 {
		return nil, false, nil
	}
	h := &claimHandle{
		token:        token,
		queue:        queueName,
		deadline:     deadline,
		requestID:    reqID,
		requestToken: reqToken,
	}
	r.claimTokens.Store(claimID, h)
	return h, true, nil
}

// claimRequest claims one peeked request. On success the caller owns the
// request until it acks a terminal result, releases it, or dies.
func (r *RedisSortedSetFlow) claimRequest(ctx context.Context, queueName string, ir *api.InternalRequest, member string, deadline float64) (token string, ok bool, err error) {
	h, ok, err := r.claimRequestHandle(ctx, queueName, ir, member, deadline)
	if !ok || err != nil {
		return "", ok, err
	}
	return h.token, true, nil
}

// releaseClaim returns a claimed request to pending during graceful shutdown.
func (r *RedisSortedSetFlow) releaseClaim(ctx context.Context, queueName string, requestID string, requestToken string, member string, score float64, token string) error {
	keys := newClaimKeys(queueName, r.clusterKeys)
	claimID := claimKey(requestID, requestToken)
	err := releaseClaimScript.Run(ctx, r.rdb, []string{
		keys.pending, keys.claimed, keys.owners, keys.idx,
	}, claimID, member, score, token).Err()
	if err != nil {
		return fmt.Errorf("release claim for %q on queue %q: %w", requestID, queueName, err)
	}
	r.claimTokens.Delete(claimID)
	return nil
}

// releaseClaimHandle returns a claimed request to pending and drops only the
// exact local handle so a reclaimed or cross-queue successor keeps its token.
func (r *RedisSortedSetFlow) releaseClaimHandle(ctx context.Context, queueName string, handle *claimHandle, member string, score float64) error {
	if handle == nil {
		return nil
	}
	keys := newClaimKeys(queueName, r.clusterKeys)
	claimID := claimKey(handle.requestID, handle.requestToken)
	err := releaseClaimScript.Run(ctx, r.rdb, []string{
		keys.pending, keys.claimed, keys.owners, keys.idx,
	}, claimID, member, score, handle.token).Err()
	if err != nil {
		return fmt.Errorf("release claim for %q on queue %q: %w", handle.requestID, queueName, err)
	}
	r.claimTokens.CompareAndDelete(claimID, handle)
	return nil
}

// ackResult records a terminal result (idempotently) and drops this flow's
// claim. claimQueueName hosts the claim bookkeeping; resultList is the
// resolved destination. pushed=false means a stale owner was fenced.
func (r *RedisSortedSetFlow) ackResult(ctx context.Context, claimQueueName string, resultList string, requestID string, requestToken string, payloadRef string, resultJSON string, listTTL time.Duration) (pushed bool, err error) {
	// Peek the token rather than consuming it: if the script errors the
	// caller may retry this ack, and the ownership proof must survive.
	claimID := claimKey(requestID, requestToken)
	var token string
	var deadline float64
	if v, ok := r.claimTokens.Load(claimID); ok {
		if h, ok := v.(*claimHandle); ok {
			token = h.token
			deadline = h.deadline
		}
	}
	keys := newClaimKeys(claimQueueName, r.clusterKeys)
	listTTLSec := int64(0)
	if listTTL > 0 {
		listTTLSec = int64(listTTL.Seconds())
	}
	if r.clusterKeys {
		// The payload key is keyed by request, never by queue, so no script
		// may touch it alongside the claim keys; it is dropped afterwards.
		pushed, err := r.ackResultCluster(ctx, keys, resultList, claimID, requestID, deadline, token, resultJSON, listTTLSec)
		if err == nil && pushed && payloadRef != "" {
			if derr := r.opsClient().Del(ctx, payloadRef).Err(); derr != nil {
				// The payload expires with the request on its own.
				log.FromContext(ctx).V(logutil.DEFAULT).Error(derr, "Result acked but payload key not deleted; it expires on its own", "id", requestID)
			}
		}
		return pushed, err
	}
	scriptKeys := []string{keys.claimed, keys.owners, keys.idx, resultList}
	if payloadRef != "" {
		scriptKeys = append(scriptKeys, payloadRef)
	}
	res, err := ackResultScript.Run(ctx, r.opsClient(), scriptKeys, claimID, resultJSON, token, listTTLSec).Int()
	if err != nil {
		return false, fmt.Errorf("ack result for %q: %w", requestID, err)
	}
	r.claimTokens.Delete(claimID)
	if res == 0 {
		return false, nil
	}
	return true, nil
}

// ackResultCluster is the cluster-mode ack. When the result list shares the
// queue's slot it runs the atomic script; otherwise no single script may touch
// both, so it renews the lease under the owner fence (the reclaimer cannot
// redeliver mid-ack), pushes the record, then drops the claim. A crash between
// push and drop leaves the claim to lapse and be redelivered, so a consumer
// can see the record twice; that is the at-least-once contract the transport
// already documents, and durable result delivery de-duplicates by generation.
func (r *RedisSortedSetFlow) ackResultCluster(ctx context.Context, keys claimKeys, resultList, claimID, requestID string, deadline float64, token, resultJSON string, listTTLSec int64) (bool, error) {
	if sameHashSlot(keys.owners, resultList) {
		res, err := ackResultScript.Run(ctx, r.opsClient(), []string{keys.claimed, keys.owners, keys.idx, resultList},
			claimID, resultJSON, token, listTTLSec).Int()
		if err != nil {
			return false, fmt.Errorf("ack result for %q: %w", requestID, err)
		}
		r.claimTokens.Delete(claimID)
		return res == 1, nil
	}
	res, err := renewClaimScript.Run(ctx, r.opsClient(), []string{keys.claimed, keys.idx, keys.owners},
		claimID, r.claimExpiry(deadline), token).Int()
	if err != nil {
		return false, fmt.Errorf("fence claim for %q: %w", requestID, err)
	}
	if res != 1 {
		r.claimTokens.Delete(claimID)
		return false, nil
	}
	if err := pushResultScript.Run(ctx, r.opsClient(), []string{resultList}, resultJSON, listTTLSec).Err(); err != nil {
		return false, fmt.Errorf("push result for %q: %w", requestID, err)
	}
	r.claimTokens.Delete(claimID)
	if err := dropClaimScript.Run(ctx, r.opsClient(), []string{keys.claimed, keys.owners, keys.idx}, claimID, token).Err(); err != nil {
		// The record is delivered. Without its handle the claim lapses and
		// the reclaimer redelivers it, so the consumer de-duplicates rather
		// than the caller retrying a push that already succeeded.
		log.FromContext(ctx).V(logutil.DEFAULT).Error(err, "Result pushed but claim drop failed; claim left to expire", "id", requestID)
	}
	return true, nil
}

// renewClaim extends the lease of a request being sent to retry. Ownership is
// retained across the backoff; the eventual terminal result acks and releases.
func (r *RedisSortedSetFlow) renewClaim(ctx context.Context, queueName string, requestID string, requestToken string, deadline float64, token string) (int, error) {
	keys := newClaimKeys(queueName, r.clusterKeys)
	claimID := claimKey(requestID, requestToken)
	res, err := renewClaimScript.Run(ctx, r.opsClient(), []string{keys.claimed, keys.idx, keys.owners},
		claimID, r.claimExpiry(deadline), token).Int()
	if err != nil {
		return 0, fmt.Errorf("renew claim for %q on queue %q: %w", requestID, queueName, err)
	}
	return res, nil
}

// reclaimExpiredClaims releases every claim whose lease has lapsed, returning
// each request to its queue's pending zset for redelivery. Runs on whichever
// instance holds the transport open; instances that died cannot run it, which
// is precisely the point — survivors take over their in-flight work.
func (r *RedisSortedSetFlow) reclaimExpiredClaims(ctx context.Context) (released int, err error) {
	logger := log.FromContext(ctx)
	now := float64(time.Now().Unix())

	for _, ch := range r.queueSnapshot() {
		queueName := ch.queueName
		keys := newClaimKeys(queueName, r.clusterKeys)
		expiredIDs, err := r.rdb.ZRangeArgs(ctx, redis.ZRangeArgs{
			Key: keys.idx, ByScore: true,
			Start: "-inf", Stop: fmt.Sprintf("%f", now),
			Count: reclaimBatchSize, Offset: 0,
		}).Result()
		if err != nil {
			return released, fmt.Errorf("read expired claims on queue %q: %w", queueName, err)
		}
		for _, id := range expiredIDs {
			payload, err := r.rdb.HGet(ctx, keys.claimed, id).Result()
			if err != nil && err != redis.Nil {
				return released, fmt.Errorf("read claim payload for %q: %w", id, err)
			}
			score := float64(0)
			if err == nil {
				var ir api.InternalRequest
				if jsonErr := json.Unmarshal([]byte(payload), &ir); jsonErr == nil && ir.PublicRequest != nil {
					score = ir.QueueScore()
				}
			}
			res, err := reclaimExpiredScript.Run(ctx, r.rdb, []string{
				keys.pending, keys.claimed, keys.owners, keys.idx,
			}, id, score, now).Int()
			if err != nil {
				return released, fmt.Errorf("reclaim claim for %q on queue %q: %w", id, queueName, err)
			}
			if res == 1 {
				released++
				logger.V(logutil.DEBUG).Info("Reclaimed expired claim, redelivering", "id", id, "queue", queueName)
			}
		}
	}
	return released, nil
}

// startReclaimer launches the background loop that redelivers lapsed claims.
// It runs on the drain context so it keeps working through the graceful
// shutdown window, catching claims abandoned by workers that hit DrainTimeout.
func (r *RedisSortedSetFlow) startReclaimer(ctx context.Context) {
	logger := log.FromContext(ctx)
	interval := r.claimReclaimInterval
	if interval <= 0 {
		interval = 15 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := r.reclaimExpiredClaims(ctx); err != nil {
				logger.V(logutil.DEFAULT).Error(err, "Failed to reclaim expired claims")
			}
		}
	}
}

// heartbeatInterval is how often live claims are renewed: a third of the
// lease TTL, clamped so ticks are neither sub-second spam nor multi-minute
// gaps.
func (r *RedisSortedSetFlow) heartbeatInterval() time.Duration {
	hb := r.claimLeaseTTL / 3
	if hb < time.Second {
		hb = time.Second
	}
	if hb > 30*time.Second {
		hb = 30 * time.Second
	}
	return hb
}

// heartbeatClaims renews every held claim so slow-but-alive work is not
// treated as dead. Acked/released ids leave the map and are skipped.
// Any result other than 1 (0 = missing, -1 = stolen) means the handle is
// stale and is deleted to prevent leaks and wasted renewals. Only the renewed
// handle is deleted: if this instance claimed the request again while the
// renewal was in flight, the map holds the new handle, which must survive.
func (r *RedisSortedSetFlow) heartbeatClaims(ctx context.Context) {
	logger := log.FromContext(ctx)
	r.claimTokens.Range(func(key, value any) bool {
		id, _ := key.(string)
		h, ok := value.(*claimHandle)
		if !ok || h == nil || id == "" {
			return true
		}
		reqID := h.requestID
		if reqID == "" {
			reqID = id
		}
		res, err := r.renewClaim(ctx, h.queue, reqID, h.requestToken, h.deadline, h.token)
		if err != nil {
			logger.V(logutil.DEBUG).Error(err, "Failed to renew claim lease", "id", id)
			return true
		}
		if res != 1 {
			r.claimTokens.CompareAndDelete(id, h)
		}
		return true
	})
}

// startHeartbeat renews held claims until the flow's drain context closes.
// It runs alongside the reclaimer: the reclaimer catches owners that died,
// the heartbeater proves this owner is not one of them.
func (r *RedisSortedSetFlow) startHeartbeat(ctx context.Context) {
	ticker := time.NewTicker(r.heartbeatInterval())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.heartbeatClaims(ctx)
		}
	}
}

func isPoolStarvationErr(err error) bool {
	return errors.Is(err, redis.ErrPoolTimeout) || errors.Is(err, redis.ErrPoolExhausted)
}

func clientPipelinePoolSaturated(c *redis.Client) bool {
	if c == nil {
		return false
	}
	opts := c.Options()
	if opts == nil {
		return false
	}
	stats := c.PoolStats()
	if stats == nil {
		return false
	}
	// When PipelinePoolSize >= 0, Pipeline() tries the dedicated pipeline pool
	// first and only spills to the main connPool when the pipeline pool is full.
	if opts.PipelinePoolSize >= 0 && stats.PipelineStats != nil {
		pLimit := opts.PipelinePoolSize
		if pLimit == 0 {
			pLimit = redis.DefaultPipelinePoolSize
		}
		if stats.PipelineStats.PendingRequests == 0 &&
			(stats.PipelineStats.IdleConns > 0 || int(stats.PipelineStats.TotalConns) < pLimit) {
			return false
		}
	}
	limit := opts.PoolSize
	if limit <= 0 {
		limit = 10 * runtime.GOMAXPROCS(0)
	}
	if opts.MaxActiveConns > 0 && opts.MaxActiveConns < limit {
		limit = opts.MaxActiveConns
	}
	return (stats.IdleConns == 0 && int(stats.TotalConns) >= limit) || stats.PendingRequests > 0
}

func clusterPipelinePoolSaturated(ctx context.Context, cc *redis.ClusterClient) bool {
	if cc == nil {
		return false
	}
	probeCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	var saturated atomic.Bool
	if err := cc.ForEachShard(probeCtx, func(_ context.Context, shard *redis.Client) error {
		if clientPipelinePoolSaturated(shard) {
			saturated.Store(true)
		}
		return nil
	}); err != nil {
		return true
	}
	return saturated.Load()
}

func (r *RedisSortedSetFlow) isOriginalPipelinePoolSaturated(ctx context.Context) bool {
	switch c := r.rdb.(type) {
	case *redis.Client:
		return clientPipelinePoolSaturated(c)
	case *redis.ClusterClient:
		return clusterPipelinePoolSaturated(ctx, c)
	default:
		return false
	}
}

func syncMapNonEmpty(m *sync.Map) bool {
	nonEmpty := false
	m.Range(func(_, _ any) bool {
		nonEmpty = true
		return false
	})
	return nonEmpty
}

func (r *RedisSortedSetFlow) usesSharedPipelinePool() bool {
	switch c := r.rdb.(type) {
	case *redis.Client:
		opts := c.Options()
		return opts != nil && opts.PipelinePoolSize < 0
	case *redis.ClusterClient:
		opts := c.Options()
		return opts != nil && opts.PipelinePoolSize < 0
	default:
		return false
	}
}

func (r *RedisSortedSetFlow) hasCompetingShutdownWork() bool {
	if syncMapNonEmpty(&r.activeReleases) ||
		syncMapNonEmpty(&r.deliveryClaims) ||
		syncMapNonEmpty(&r.inFlightDeliveryClaims) {
		return true
	}
	r.undeliveredMu.Lock()
	busy := len(r.releaseQ) > 0 || len(r.claimQ) > 0 || len(r.inFlightReleaseGates) > 0
	r.undeliveredMu.Unlock()
	return busy
}

func clientPoolCheckoutBlocked(limit int, stats *redis.PoolStats) bool {
	if stats == nil || stats.PendingRequests == 0 {
		return false
	}
	return (stats.IdleConns == 0 && int(stats.TotalConns) >= limit) || int(stats.PendingRequests) > limit
}

func clientPipelineCheckoutBlocked(c *redis.Client) bool {
	if c == nil {
		return false
	}
	opts := c.Options()
	if opts == nil {
		return false
	}
	stats := c.PoolStats()
	if stats == nil {
		return false
	}
	if opts.PipelinePoolSize >= 0 && stats.PipelineStats != nil {
		pLimit := opts.PipelinePoolSize
		if pLimit == 0 {
			pLimit = redis.DefaultPipelinePoolSize
		}
		if clientPoolCheckoutBlocked(pLimit, (*redis.PoolStats)(stats.PipelineStats)) {
			return true
		}
		if stats.PendingRequests == 0 && (stats.PipelineStats.IdleConns > 0 || int(stats.PipelineStats.TotalConns) < pLimit) {
			return false
		}
	}
	limit := opts.PoolSize
	if limit <= 0 {
		limit = 10 * runtime.GOMAXPROCS(0)
	}
	if opts.MaxActiveConns > 0 && opts.MaxActiveConns < limit {
		limit = opts.MaxActiveConns
	}
	return clientPoolCheckoutBlocked(limit, stats)
}

func clusterPipelineCheckoutBlocked(cc *redis.ClusterClient) bool {
	if cc == nil {
		return false
	}
	opts := cc.Options()
	if opts == nil {
		return false
	}
	stats := cc.PoolStats()
	if stats == nil {
		return false
	}
	if opts.PipelinePoolSize >= 0 && stats.PipelineStats != nil {
		pLimit := opts.PipelinePoolSize
		if pLimit == 0 {
			pLimit = redis.DefaultPipelinePoolSize
		}
		if stats.PipelineStats.PendingRequests > 0 {
			return true
		}
		if stats.PendingRequests == 0 && int(stats.PipelineStats.TotalConns) < pLimit {
			return false
		}
	}
	return stats.PendingRequests > 0
}

func (r *RedisSortedSetFlow) isOriginalPipelineCheckoutBlocked() bool {
	switch c := r.rdb.(type) {
	case *redis.Client:
		return clientPipelineCheckoutBlocked(c)
	case *redis.ClusterClient:
		return clusterPipelineCheckoutBlocked(c)
	default:
		return false
	}
}

func (r *RedisSortedSetFlow) execParkedDropAttempt(
	dropCtx context.Context,
	client redis.UniversalClient,
	watchCheckout bool,
	build func(context.Context, redis.Pipeliner),
) (error, bool) {
	if !watchCheckout {
		pipe := client.Pipeline()
		build(dropCtx, pipe)
		_, err := pipe.Exec(dropCtx)
		if err != nil {
			err = fmt.Errorf("exec parked claim drop pipeline: %w", err)
		}
		return err, false
	}

	execCtx, attemptCancel := context.WithCancel(dropCtx)
	defer attemptCancel()

	var blocked atomic.Bool
	stopWatch := make(chan struct{})
	var watchWg sync.WaitGroup
	watchWg.Add(1)
	go func() {
		defer watchWg.Done()
		ticker := time.NewTicker(parkedDropStarvationPollInterval)
		defer ticker.Stop()
		blockedTicks := 0
		for {
			select {
			case <-stopWatch:
				return
			case <-dropCtx.Done():
				return
			case <-ticker.C:
				if r.isOriginalPipelineCheckoutBlocked() {
					blockedTicks++
					if blockedTicks >= parkedDropStarvationTicks {
						blocked.Store(true)
						attemptCancel()
						return
					}
				} else {
					blockedTicks = 0
				}
			}
		}
	}()

	pipe := client.Pipeline()
	build(execCtx, pipe)
	_, err := pipe.Exec(execCtx)
	close(stopWatch)
	watchWg.Wait()
	if err != nil {
		err = fmt.Errorf("exec parked claim drop pipeline: %w", err)
	}
	return err, blocked.Load()
}

// dropParkedClaims drops the claims of requests parked for retry: while the
// retry is queued, a claim left to lapse would redeliver a duplicate. A claim
// whose retry is in neither sorted set is kept and lapses (dropParkedClaimScript).
func (r *RedisSortedSetFlow) dropParkedClaims(ctx context.Context) {
	type parkedClaim struct {
		id   string
		h    *claimHandle
		keys []string
	}
	var parked []parkedClaim
	r.claimTokens.Range(func(key, value any) bool {
		id, _ := key.(string)
		h, ok := value.(*claimHandle)
		if !ok || h == nil || h.retryMember == "" {
			return true
		}
		keys := newClaimKeys(h.queue, r.clusterKeys)
		scriptKeys := []string{keys.claimed, keys.owners, keys.idx, keys.pending}
		// In cluster mode the script cannot read a retry set in another slot,
		// so there only a retry back in its queue lets the claim go.
		if !r.clusterKeys || sameHashSlot(keys.owners, r.retryQueue()) {
			scriptKeys = append(scriptKeys, r.retryQueue())
		}
		parked = append(parked, parkedClaim{id: id, h: h, keys: scriptKeys})
		return true
	})
	if len(parked) == 0 {
		return
	}

	logger := log.FromContext(ctx)
	dropCtx, cancel := context.WithTimeout(ctx, parkedClaimDropTimeout)
	defer cancel()
	recovery, hasRecovery := r.ensureShutdownOpsClient()
	client := r.rdb
	if hasRecovery && (r.claimWorkerAbort.Load() ||
		r.isOriginalPipelinePoolSaturated(dropCtx) ||
		(r.usesSharedPipelinePool() && r.hasCompetingShutdownWork())) {
		client = recovery
	}
	res := make([]*redis.Cmd, len(parked))
	var lastErr error
	switched := false
	for attempt := 0; attempt < maxRetries; {
		if dropCtx.Err() != nil {
			if lastErr == nil {
				lastErr = dropCtx.Err()
			}
			break
		}
		watchCheckout := hasRecovery && !switched && client != recovery
		err, checkoutBlocked := r.execParkedDropAttempt(dropCtx, client, watchCheckout, func(cmdCtx context.Context, pipe redis.Pipeliner) {
			for i, p := range parked {
				// EVAL, not EVALSHA: a pipelined script cannot fall back on NOSCRIPT.
				res[i] = dropParkedClaimScript.Eval(cmdCtx, pipe, p.keys, p.id, p.h.token, p.h.retryMember)
			}
		})
		if err == nil {
			lastErr = nil
			break
		}
		lastErr = err
		if hasRecovery && !switched && client != recovery && dropCtx.Err() == nil &&
			(checkoutBlocked || isPoolStarvationErr(err) || r.claimWorkerAbort.Load() || r.isOriginalPipelinePoolSaturated(dropCtx)) {
			client = recovery
			switched = true
			continue
		}
		attempt++
		if attempt >= maxRetries || dropCtx.Err() != nil {
			break
		}
		timer := time.NewTimer(time.Duration(1<<uint(attempt-1)) * 100 * time.Millisecond)
		select {
		case <-timer.C:
		case <-dropCtx.Done():
			timer.Stop()
		}
	}
	if lastErr != nil {
		logger.V(logutil.DEFAULT).Error(lastErr, "Failed to drop the claims of parked retries; they lapse and are redelivered")
		return
	}
	for i, p := range parked {
		if n, _ := res[i].Int(); n == -1 {
			logger.V(logutil.DEFAULT).Info("Kept the claim of a parked retry that is in neither sorted set; it lapses and is redelivered", "id", p.h.requestID)
		}
		r.claimTokens.CompareAndDelete(p.id, p.h)
	}
}
