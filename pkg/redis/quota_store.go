package redis

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// QuotaStore keeps quota counters in Redis. A concurrency counter expires
// after slotTTL without an acquire, a release or a refresh by a dispatcher that
// holds a slot, which frees slots a crashed dispatcher never returned.
type QuotaStore struct {
	rdb     redis.UniversalClient
	slotTTL time.Duration
}

func NewQuotaStore(rdb redis.UniversalClient, slotTTL time.Duration) *QuotaStore {
	return &QuotaStore{rdb: rdb, slotTTL: slotTTL}
}

// quotaCallTimeout bounds one script call, retries included. go-redis checks
// the context before it hands an attempt a connection, so no retry starts
// after this deadline.
const quotaCallTimeout = 30 * time.Second

// quotaRollbackTimeout limits the retry budget for synchronous best-effort cleanup.
const quotaRollbackTimeout = 2 * time.Second

// quotaCallGuardTTL outlasts the retries of one script call. The last attempt
// starts within quotaCallTimeout of the first. The remaining 90s cover that
// attempt's connection handshake and write, unless the Redis URL raises
// read_timeout or write_timeout past them. It does not follow slotTTL or how
// long a slot is held.
const quotaCallGuardTTL = 2 * time.Minute

// quotaCallGuardKey marks that the call holding token has changed the counter
// at key. go-redis retries a command whose reply was lost, so a counter script
// can run twice for one call; the guard keeps the retry from counting again.
// The hash tag keeps it in the counter's slot on a cluster client.
func quotaCallGuardKey(key, token string) string {
	return fmt.Sprintf("quota-call:%s:%s", slotKey(key, true), token)
}

func (s *QuotaStore) AcquireSlot(ctx context.Context, key string, limit int) (func(), bool, error) {
	// Use Lua script for atomic check and increment
	script := `
		local guard = redis.call("GET", KEYS[2])
		if guard then
			return tonumber(guard)
		end
		local current = redis.call("GET", KEYS[1])
		if current and tonumber(current) >= tonumber(ARGV[1]) then
			return 0
		end
		redis.call("SET", KEYS[2], "1", "PX", ARGV[3])
		local count = redis.pcall("INCR", KEYS[1])
		if type(count) == "table" then
			-- A failed increment must not be mistaken for a grant.
			redis.call("SET", KEYS[2], "0", "PX", ARGV[3])
			return count
		end
		-- Refresh the TTL on every acquire so the counter cannot expire while
		-- requests are still in flight (#311 sibling). The key then expires only
		-- after ARGV[2] seconds of total inactivity (crash-orphan cleanup).
		redis.call("EXPIRE", KEYS[1], ARGV[2])
		return 1
	`
	// Default to 5m when no TTL is configured.
	ttl := int(s.slotTTL.Seconds())
	if ttl <= 0 {
		ttl = 300
	}

	token, err := newClaimToken()
	if err != nil {
		return nil, false, fmt.Errorf("acquire concurrency quota: %w", err)
	}
	keys := []string{key, quotaCallGuardKey(key, token)}
	callCtx, cancel := context.WithTimeout(ctx, quotaCallTimeout)
	defer cancel()
	if err := callCtx.Err(); err != nil {
		return nil, false, fmt.Errorf("acquire concurrency quota: %w", err)
	}
	res, err := s.rdb.Eval(callCtx, script, keys, limit, ttl, quotaCallGuardTTL.Milliseconds()).Int64()
	if err != nil {
		s.rollbackAcquire(keys, ttl)
		return nil, false, fmt.Errorf("acquire concurrency quota: %w", err)
	}
	if res == 0 {
		return nil, false, nil
	}

	stopRefresh := s.refreshWhileHeld(key, time.Duration(ttl)*time.Second)
	release := func() {
		stopRefresh()
		// Use a background context for release to ensure it runs even if the request context is canceled
		remaining, err := s.releaseSlot(context.Background(), key, ttl)
		switch {
		case err != nil:
			log.Log.Error(err, "Failed to release concurrency quota", "key", key)
		case remaining < 0:
			// The counter was gone before this reservation was returned: it
			// expired (window of total inactivity) or was reset externally.
			// Nothing to decrement, so the gate under-counts for a moment at
			// worst; informational, not an error.
			log.Log.V(1).Info("Concurrency quota counter missing on release", "key", key)
		}
	}
	return release, true, nil
}

// refreshWhileHeld refreshes key's TTL every third of it until stop is called,
// so the counter outlives a slot held for longer than the TTL while every other
// acquire is refused. A refused acquire does not refresh the TTL: the slots of a
// crashed dispatcher would stay counted for as long as requests keep coming.
func (s *QuotaStore) refreshWhileHeld(key string, ttl time.Duration) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		ticker := time.NewTicker(ttl / 3)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := s.rdb.Expire(ctx, key, ttl).Err(); err != nil && ctx.Err() == nil {
					log.Log.Error(err, "Failed to refresh concurrency quota", "key", key)
				}
			}
		}
	}()
	return cancel
}

// rollbackAcquire reuses the acquire guard to undo its grant at most once.
func (s *QuotaStore) rollbackAcquire(keys []string, ttl int) {
	script := `
		local guard = redis.call("GET", KEYS[2])
		if guard == "0" then
			return 0
		end
		local remaining = redis.call("PTTL", KEYS[2])
		-- Fence a delayed acquire with the same token, even if it has not run.
		redis.call("SET", KEYS[2], "0", "PX", ARGV[2])
		-- The guard can outlive the counter. Only roll back while the original
		-- counter's TTL still guarantees it has not expired and been recreated.
		if guard == "1" and remaining > 0 and tonumber(ARGV[2]) - remaining < tonumber(ARGV[1]) * 1000 then
			local current = redis.call("GET", KEYS[1])
			if current and tonumber(current) > 0 then
				redis.call("DECR", KEYS[1])
			end
		end
		return 0
	`
	// The acquire context may be canceled even when the increment succeeded.
	ctx, cancel := context.WithTimeout(context.Background(), quotaRollbackTimeout)
	defer cancel()
	if err := s.rdb.Eval(ctx, script, keys, ttl, quotaCallGuardTTL.Milliseconds()).Err(); err != nil {
		log.Log.Error(err, "Failed to roll back concurrency quota acquire", "key", keys[0])
	}
}

// releaseSlot returns one reservation on key and reports the count
// that remains, or -1 when the counter did not exist (or was already zero).
//
// The script always returns a value. A Lua script that falls off its end
// replies with a Null Bulk, which go-redis surfaces as redis.Nil, so a
// release that completed successfully would otherwise look like an error.
func (s *QuotaStore) releaseSlot(ctx context.Context, key string, ttl int) (int64, error) {
	releaseScript := `
		local current = redis.call("GET", KEYS[1])
		if not redis.call("SET", KEYS[2], "1", "NX", "PX", ARGV[2]) then
			return tonumber(current or "0")
		end
		if not current or tonumber(current) <= 0 then
			return -1
		end
		local remaining = redis.call("DECR", KEYS[1])
		if remaining > 0 then
			-- Keep the key alive while reservations remain in flight.
			redis.call("EXPIRE", KEYS[1], ARGV[1])
		end
		return remaining
	`
	token, err := newClaimToken()
	if err != nil {
		return 0, fmt.Errorf("release concurrency quota: %w", err)
	}
	keys := []string{key, quotaCallGuardKey(key, token)}
	callCtx, cancel := context.WithTimeout(ctx, quotaCallTimeout)
	defer cancel()
	res, err := s.rdb.Eval(callCtx, releaseScript, keys, ttl, quotaCallGuardTTL.Milliseconds()).Int64()
	if err != nil && !errors.Is(err, redis.Nil) {
		return 0, fmt.Errorf("release concurrency quota: %w", err)
	}
	return res, nil
}

func (s *QuotaStore) Admit(ctx context.Context, key string, limit int, window time.Duration) (bool, error) {
	// Sliding window rate limit using Sorted Set
	now := time.Now().UnixNano()
	min := now - window.Nanoseconds()

	// A go-redis retry resends the same now, so a member that is already
	// present means an earlier attempt of this call was admitted.
	script := `
		redis.call("ZREMRANGEBYSCORE", KEYS[1], 0, ARGV[1])
		if redis.call("ZSCORE", KEYS[1], ARGV[3]) then
			return 1
		end
		local count = redis.call("ZCARD", KEYS[1])
		if count >= tonumber(ARGV[2]) then
			return 0
		end
		redis.call("ZADD", KEYS[1], ARGV[3], ARGV[3])
		redis.call("EXPIRE", KEYS[1], ARGV[4])
		return 1
	`
	// TTL is window size plus some buffer (e.g., 2x window)
	ttl := int(window.Seconds()) * 2
	if ttl <= 0 {
		ttl = 3600
	}

	res, err := s.rdb.Eval(ctx, script, []string{key}, min, limit, now, ttl).Int64()
	if err != nil {
		return false, fmt.Errorf("admit rate quota: %w", err)
	}
	return res == 1, nil
}
