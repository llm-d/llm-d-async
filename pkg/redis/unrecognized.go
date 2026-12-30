package redis

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/log"
	logutil "sigs.k8s.io/gateway-api-inference-extension/pkg/common/observability/logging"
)

// Requests of a request_kind that this version does not know.
//
// After a rollback the queues can hold requests that only the newer version can
// read. They move to one hash per queue and kind, out of the way of the poll.
// The next processor that knows the kind puts them back into the queue.

const (
	// unrecognizedTTL is far past the deadline of the last held request. It
	// keeps a mistyped request_kind from filling Redis.
	unrecognizedTTL = 7 * 24 * time.Hour

	// restoreScanCount is the page size when held requests are read back.
	restoreScanCount = 100
)

// unrecognizedKindsKey names the set of the kinds that are held for a queue.
// Both keys share the queue's slot in cluster mode.
func unrecognizedKindsKey(queueName string, cluster bool) string {
	return slotKey(queueName, cluster) + ":unrecognized"
}

// unrecognizedKey names the hash of the held requests of one kind, from request
// token to member JSON.
func unrecognizedKey(queueName, kind string, cluster bool) string {
	return unrecognizedKindsKey(queueName, cluster) + ":" + kind
}

// unrecognizedKind returns the request_kind of member if this version does not
// know it. The returned envelope then has its routing fields only.
func unrecognizedKind(member string) (ir api.InternalRequest, kind string, unknown bool) {
	var kindErr *api.UnknownRequestKindError
	if !errors.As(json.Unmarshal([]byte(member), &ir), &kindErr) {
		return ir, "", false
	}
	return ir, kindErr.Kind, true
}

// knowsRequestKind reports whether this version can read requests of kind.
func knowsRequestKind(kind string) bool {
	envelope, err := json.Marshal(map[string]any{"request_kind": kind, "data": struct{}{}})
	if err != nil {
		return false
	}
	_, _, unknown := unrecognizedKind(string(envelope))
	return !unknown
}

// holdUnrecognized keeps member, a request of a kind this version does not know,
// for a version that does. With inQueue it also takes the member out of the
// queue, unless another consumer was faster.
func (r *RedisSortedSetFlow) holdUnrecognized(ctx context.Context, queueName, kind, requestToken, member string, inQueue bool) error {
	if requestToken == "" {
		sum := sha256.Sum256([]byte(member))
		requestToken = hex.EncodeToString(sum[:])
	}
	keys := []string{unrecognizedKindsKey(queueName, r.clusterKeys), unrecognizedKey(queueName, kind, r.clusterKeys)}
	if inQueue {
		keys = append(keys, queueName)
	}
	// The set of kinds outlives the last hash, so that its gauge falls to 0.
	ttl := int(unrecognizedTTL.Seconds())
	err := holdUnrecognizedScript.Run(ctx, r.rdb, keys, kind, requestToken, member, ttl, 2*ttl).Err()
	if err != nil {
		return fmt.Errorf("hold request of kind %q on queue %q: %w", kind, queueName, err)
	}
	return nil
}

// startUnrecognizedRestorer restores held requests at once and then on every
// reclaim interval. It stops with the consumers: a processor that drains for a
// rollback would only hand requests to one that holds them again.
func (r *RedisSortedSetFlow) startUnrecognizedRestorer(ctx context.Context) {
	logger := log.FromContext(ctx)
	interval := r.claimReclaimInterval
	if interval <= 0 {
		interval = 15 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := r.restoreUnrecognized(ctx); err != nil && ctx.Err() == nil {
			logger.V(logutil.DEFAULT).Error(err, "Failed to restore held requests")
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// restoreUnrecognized puts held requests of the kinds this version knows back
// into their queues, and reports how many of each kind are still held.
func (r *RedisSortedSetFlow) restoreUnrecognized(ctx context.Context) error {
	var errs []error
	for _, q := range r.queueSnapshot() {
		kinds, err := r.rdb.SMembers(ctx, unrecognizedKindsKey(q.queueName, r.clusterKeys)).Result()
		if err != nil {
			errs = append(errs, fmt.Errorf("read held kinds of queue %q: %w", q.queueName, err))
			continue
		}
		for _, kind := range kinds {
			if knowsRequestKind(kind) {
				if err := r.restoreKind(ctx, q.queueName, kind); err != nil {
					errs = append(errs, err)
				}
			}
			held, err := r.rdb.HLen(ctx, unrecognizedKey(q.queueName, kind, r.clusterKeys)).Result()
			if err != nil {
				errs = append(errs, fmt.Errorf("count held requests of kind %q on queue %q: %w", kind, q.queueName, err))
				continue
			}
			metrics.SetUnrecognizedRequests(q.queueID, q.queueName, q.channel.WorkerPoolID, kind, held)
		}
	}
	return errors.Join(errs...)
}

func (r *RedisSortedSetFlow) restoreKind(ctx context.Context, queueName, kind string) error {
	held := unrecognizedKey(queueName, kind, r.clusterKeys)
	keys := []string{unrecognizedKindsKey(queueName, r.clusterKeys), held, queueName}
	var cursor uint64
	for {
		page, next, err := r.rdb.HScan(ctx, held, cursor, "", restoreScanCount).Result()
		if err != nil {
			return fmt.Errorf("read held requests of kind %q on queue %q: %w", kind, queueName, err)
		}
		for entry := range slices.Chunk(page, 2) {
			token, member := entry[0], entry[1]
			// A member that still cannot be read goes to the front of the
			// queue, where the poll drops it like any other.
			var score float64
			var ir api.InternalRequest
			if err := json.Unmarshal([]byte(member), &ir); err == nil {
				score = ir.QueueScore()
			}
			if err := restoreUnrecognizedScript.Run(ctx, r.rdb, keys, kind, token, member, score).Err(); err != nil {
				return fmt.Errorf("restore request of kind %q on queue %q: %w", kind, queueName, err)
			}
		}
		if next == 0 {
			return nil
		}
		cursor = next
	}
}
