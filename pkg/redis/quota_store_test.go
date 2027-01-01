package redis

import (
	"bytes"
	"context"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func newQuotaStore(t *testing.T, slotTTL time.Duration) (*QuotaStore, *miniredis.Miniredis) {
	t.Helper()
	s := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: s.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return NewQuotaStore(rdb, slotTTL), s
}

func TestQuotaStoreSlots(t *testing.T) {
	store, _ := newQuotaStore(t, 10*time.Second)
	ctx := context.Background()

	release1, ok, err := store.AcquireSlot(ctx, "quota:userid:user1", 2)
	require.NoError(t, err)
	require.True(t, ok)
	release2, ok, err := store.AcquireSlot(ctx, "quota:userid:user1", 2)
	require.NoError(t, err)
	require.True(t, ok)

	release3, ok, err := store.AcquireSlot(ctx, "quota:userid:user1", 2)
	require.NoError(t, err)
	require.False(t, ok, "a third slot exceeds the limit")
	require.Nil(t, release3)

	_, ok, err = store.AcquireSlot(ctx, "quota:userid:user2", 2)
	require.NoError(t, err)
	require.True(t, ok, "another key has its own slots")

	release1()
	release4, ok, err := store.AcquireSlot(ctx, "quota:userid:user1", 2)
	require.NoError(t, err)
	require.True(t, ok, "a released slot is available again")
	release2()
	release4()
}

// TestQuotaStoreSlotsTTLRefresh is a regression test for the #311 sibling
// over-admission bug: in concurrency mode the counter's TTL was set only on the
// first acquire (new_val==1) and never refreshed, so under sustained load the
// key expired mid-flight, the counter reset to 0, and further requests were
// admitted beyond the limit. Every acquire must refresh the TTL so the counter
// survives as long as there is activity (and only expires after the TTL of
// total inactivity, as crash-orphan cleanup).
func TestQuotaStoreSlotsTTLRefresh(t *testing.T) {
	store, s := newQuotaStore(t, 10*time.Second)
	ctx := context.Background()

	// Acquire slot 1 (counter=1, TTL=10s); hold it.
	_, ok, err := store.AcquireSlot(ctx, "quota:userid:user1", 2)
	require.NoError(t, err)
	require.True(t, ok)

	// Advance below the TTL, then acquire slot 2 — this must refresh the TTL.
	s.FastForward(9 * time.Second)
	_, ok, err = store.AcquireSlot(ctx, "quota:userid:user1", 2)
	require.NoError(t, err)
	require.True(t, ok)

	// Advance past the ORIGINAL first-acquire TTL (18s total > 10s) but within the
	// refreshed TTL. Both slots are still held, so the counter must remain at the
	// limit and a 3rd acquire must be refused. Before the fix the key would have
	// expired at ~10s, resetting the counter and wrongly admitting this request.
	s.FastForward(9 * time.Second)
	_, ok, err = store.AcquireSlot(ctx, "quota:userid:user1", 2)
	require.NoError(t, err)
	require.False(t, ok, "counter reset mid-flight → over-admission (TTL not refreshed)")
}

// A request can hold the last slot for longer than the TTL. Every other acquire
// is refused then and refreshes nothing, so the holder has to.
func TestQuotaStoreHeldSlotOutlivesTheTTL(t *testing.T) {
	const key = "quota:userid:user1"
	const ttl = time.Second
	store, s := newQuotaStore(t, ttl)
	ctx := context.Background()

	release, ok, err := store.AcquireSlot(ctx, key, 1)
	require.NoError(t, err)
	require.True(t, ok)
	for range 3 {
		s.FastForward(ttl * 3 / 4)
		require.Eventually(t, func() bool { return s.TTL(key) == ttl }, 5*time.Second, 10*time.Millisecond,
			"the holder refreshes the counter")
		_, ok, err = store.AcquireSlot(ctx, key, 1)
		require.NoError(t, err)
		require.False(t, ok, "the slot is still held")
	}

	release()
	s.FastForward(ttl / 2)
	require.Never(t, func() bool { return s.TTL(key) > ttl/2 }, ttl*2/3, 10*time.Millisecond,
		"nobody holds a slot any more")
}

// The slots of a crashed dispatcher are free after the TTL, also when refused
// acquires keep coming (#336).
func TestQuotaStoreRefusedAcquireKeepsTheTTL(t *testing.T) {
	const key = "quota:userid:user1"
	store, s := newQuotaStore(t, 10*time.Second)
	require.NoError(t, s.Set(key, "1"))
	s.SetTTL(key, 10*time.Second)

	for _, admitted := range []bool{false, false, true} {
		s.FastForward(4 * time.Second)
		_, ok, err := store.AcquireSlot(context.Background(), key, 1)
		require.NoError(t, err)
		require.Equal(t, admitted, ok)
	}
}

func TestQuotaStoreAdmit(t *testing.T) {
	store, _ := newQuotaStore(t, 0)
	ctx := context.Background()

	for i := range 2 {
		ok, err := store.Admit(ctx, "quota:userid:user1", 2, time.Second)
		require.NoError(t, err)
		require.True(t, ok, "admit %d", i)
	}
	ok, err := store.Admit(ctx, "quota:userid:user1", 2, time.Second)
	require.NoError(t, err)
	require.False(t, ok, "a third request in the window exceeds the limit")

	time.Sleep(1100 * time.Millisecond)
	ok, err = store.Admit(ctx, "quota:userid:user1", 2, time.Second)
	require.NoError(t, err)
	require.True(t, ok, "the window has passed")
}

// Releasing a reservation must not report an error: the release script has to
// return a value (a script that falls off its end replies Null Bulk, which
// go-redis turns into redis.Nil) and the remaining count must be accurate.
func TestQuotaStoreReleaseSlotReturnsRemaining(t *testing.T) {
	store, s := newQuotaStore(t, time.Minute)
	ctx := context.Background()
	key := "quota:user:alice"

	for i := 0; i < 2; i++ {
		_, ok, err := store.AcquireSlot(ctx, key, 5)
		require.NoError(t, err)
		require.True(t, ok, "acquire %d", i)
	}

	remaining, err := store.releaseSlot(ctx, key, 60)
	require.NoError(t, err)
	require.EqualValues(t, 1, remaining)
	require.Positive(t, s.TTL(key), "key TTL kept alive while a reservation remains")

	remaining, err = store.releaseSlot(ctx, key, 60)
	require.NoError(t, err)
	require.EqualValues(t, 0, remaining)

	// Counter expired or never existed: not an error, reported as -1.
	s.Del(key)
	remaining, err = store.releaseSlot(ctx, key, 60)
	require.NoError(t, err)
	require.EqualValues(t, -1, remaining)
}

// dropEvalReplyConn fails the reply read of the first EVAL written on it with
// io.EOF after the server has answered, as a connection reset after the
// script ran would. go-redis then retries the EVAL.
type dropEvalReplyConn struct {
	net.Conn
	armed *atomic.Bool
	drop  bool
}

func (c *dropEvalReplyConn) Write(b []byte) (int, error) {
	if bytes.Contains(bytes.ToLower(b), []byte("\r\neval\r\n")) && c.armed.CompareAndSwap(true, false) {
		c.drop = true
	}
	return c.Conn.Write(b)
}

func (c *dropEvalReplyConn) Read(b []byte) (int, error) {
	if c.drop {
		_, _ = c.Conn.Read(b) // the reply arrived, so the script ran
		_ = c.Close()
		return 0, io.EOF
	}
	return c.Conn.Read(b)
}

// forEachClientLosingAReply runs fn for a standalone and a cluster client. The
// reply to the next EVAL after armed is set is lost.
func forEachClientLosingAReply(t *testing.T, fn func(t *testing.T, store *QuotaStore, mr *miniredis.Miniredis, armed *atomic.Bool)) {
	t.Helper()
	for name, cluster := range map[string]bool{"standalone": false, "cluster": true} {
		t.Run(name, func(t *testing.T) {
			mr := miniredis.RunT(t)
			var armed atomic.Bool
			dialer := func(ctx context.Context, network, addr string) (net.Conn, error) {
				conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
				if err != nil {
					return nil, err
				}
				return &dropEvalReplyConn{Conn: conn, armed: &armed}, nil
			}
			var client redis.UniversalClient = redis.NewClient(&redis.Options{Addr: mr.Addr(), Dialer: dialer})
			if cluster {
				client = redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{mr.Addr()}, Dialer: dialer})
			}
			t.Cleanup(func() { _ = client.Close() })
			fn(t, NewQuotaStore(client, time.Minute), mr, &armed)
		})
	}
}

func TestQuotaStoreAcquireRetryAfterLostReplyTakesOneSlot(t *testing.T) {
	forEachClientLosingAReply(t, func(t *testing.T, store *QuotaStore, mr *miniredis.Miniredis, armed *atomic.Bool) {
		armed.Store(true)
		release, ok, err := store.AcquireSlot(context.Background(), "quota:k", 5)
		require.NoError(t, err)
		require.True(t, ok)
		require.False(t, armed.Load(), "the acquire reply was dropped")

		count, err := mr.Get("quota:k")
		require.NoError(t, err)
		require.Equal(t, "1", count)

		release()
		count, err = mr.Get("quota:k")
		require.NoError(t, err)
		require.Equal(t, "0", count, "no slot is held after the release")
	})
}

func TestQuotaStoreAcquireRetryAfterLostReplyAtTheLastSlotIsAdmitted(t *testing.T) {
	forEachClientLosingAReply(t, func(t *testing.T, store *QuotaStore, mr *miniredis.Miniredis, armed *atomic.Bool) {
		armed.Store(true)
		_, ok, err := store.AcquireSlot(context.Background(), "quota:k", 1)
		require.NoError(t, err)
		require.False(t, armed.Load(), "the acquire reply was dropped")
		require.True(t, ok, "the first attempt took the slot, so the retry must report it")

		count, err := mr.Get("quota:k")
		require.NoError(t, err)
		require.Equal(t, "1", count)
	})
}

func TestQuotaStoreReleaseRetryAfterLostReplyReturnsOneSlot(t *testing.T) {
	forEachClientLosingAReply(t, func(t *testing.T, store *QuotaStore, mr *miniredis.Miniredis, armed *atomic.Bool) {
		ctx := context.Background()
		_, ok, err := store.AcquireSlot(ctx, "quota:k", 2)
		require.NoError(t, err)
		require.True(t, ok)
		_, ok, err = store.AcquireSlot(ctx, "quota:k", 2)
		require.NoError(t, err)
		require.True(t, ok)

		armed.Store(true)
		remaining, err := store.releaseSlot(ctx, "quota:k", 60)
		require.NoError(t, err)
		require.False(t, armed.Load(), "the release reply was dropped")
		require.EqualValues(t, 1, remaining)

		count, err := mr.Get("quota:k")
		require.NoError(t, err)
		require.Equal(t, "1", count, "the other holder keeps its slot")
	})
}

type quotaEvalClient struct {
	redis.UniversalClient
	eval func(context.Context, string, []string, ...any) *redis.Cmd
}

func (c quotaEvalClient) Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	return c.eval(ctx, script, keys, args...)
}

func TestQuotaStoreCanceledAcquireSkipsEval(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	evals := 0
	store := NewQuotaStore(quotaEvalClient{eval: func(context.Context, string, []string, ...any) *redis.Cmd {
		evals++
		return redis.NewCmdResult(nil, context.Canceled)
	}}, time.Minute)

	release, ok, err := store.AcquireSlot(ctx, "quota:k", 2)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, ok)
	require.Nil(t, release)
	require.Zero(t, evals, "neither acquire nor rollback should call Redis")
}

func TestQuotaStoreFailedIncrementMarksGuardAborted(t *testing.T) {
	const key = "quota:k"
	store, mr := newQuotaStore(t, time.Minute)
	// This parses as a Lua number below the limit, but Redis INCR rejects it.
	require.NoError(t, mr.Set(key, "1.5"))

	client := store.rdb
	evals := 0
	store.rdb = quotaEvalClient{UniversalClient: client, eval: func(
		ctx context.Context, script string, keys []string, args ...any,
	) *redis.Cmd {
		evals++
		result := client.Eval(ctx, script, keys, args...)
		if evals == 1 {
			require.Error(t, result.Err())
			guard, err := mr.Get(keys[1])
			require.NoError(t, err)
			require.Equal(t, "0", guard, "the acquire must abort its guard before rollback")
		}
		return result
	}}

	release, ok, err := store.AcquireSlot(context.Background(), key, 2)
	require.Error(t, err)
	require.False(t, ok)
	require.Nil(t, release)
	require.Equal(t, 2, evals)
	count, err := mr.Get(key)
	require.NoError(t, err)
	require.Equal(t, "1.5", count)
}

func TestQuotaStoreFailedAcquireReturnsOnlyItsSlot(t *testing.T) {
	const key = "quota:k"
	const ttl = 10 * time.Second
	for _, tc := range []struct {
		name    string
		applied bool
		expired bool
	}{
		{name: "grant", applied: true},
		{name: "no grant"},
		{name: "expired counter", applied: true, expired: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, mr := newQuotaStore(t, ttl)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			_, ok, err := store.AcquireSlot(ctx, key, 2)
			require.NoError(t, err)
			require.True(t, ok)

			var acquire func() *redis.Cmd
			client := quotaEvalClient{UniversalClient: store.rdb, eval: func(
				ctx context.Context, script string, keys []string, args ...any,
			) *redis.Cmd {
				if acquire != nil {
					require.NoError(t, ctx.Err(), "cleanup must outlive the canceled acquire")
					deadline, hasDeadline := ctx.Deadline()
					require.True(t, hasDeadline, "cleanup must have its own deadline")
					require.LessOrEqual(t, time.Until(deadline), quotaRollbackTimeout)
					result := store.rdb.Eval(ctx, script, keys, args...)
					require.NoError(t, result.Err())
					require.NoError(t, store.rdb.Eval(ctx, script, keys, args...).Err(), "cleanup can be retried")
					return result
				}

				acquire = func() *redis.Cmd {
					return store.rdb.Eval(context.Background(), script, keys, args...)
				}
				if tc.applied {
					result, err := acquire().Int64()
					require.NoError(t, err)
					require.EqualValues(t, 1, result)
				}
				if tc.expired {
					mr.FastForward(ttl)
					_, ok, err := store.AcquireSlot(ctx, key, 2)
					require.NoError(t, err)
					require.True(t, ok)
				}

				cancel()
				return redis.NewCmdResult(nil, context.Canceled)
			}}
			release, ok, err := NewQuotaStore(client, ttl).AcquireSlot(ctx, key, 2)
			require.ErrorIs(t, err, context.Canceled)
			require.False(t, ok)
			require.Nil(t, release)

			if !tc.applied {
				result, err := acquire().Int64()
				require.NoError(t, err)
				require.Zero(t, result, "a late acquire must not take a slot")
			}
			count, err := mr.Get(key)
			require.NoError(t, err)
			require.Equal(t, "1", count, "the other holder keeps its slot")
		})
	}
}

func TestQuotaStoreAdmitRetryAfterLostReplyAtTheLastTokenIsAdmitted(t *testing.T) {
	forEachClientLosingAReply(t, func(t *testing.T, store *QuotaStore, mr *miniredis.Miniredis, armed *atomic.Bool) {
		ctx := context.Background()
		armed.Store(true)
		ok, err := store.Admit(ctx, "rate:k", 1, time.Minute)
		require.NoError(t, err)
		require.False(t, armed.Load(), "the admit reply was dropped")
		require.True(t, ok, "the first attempt spent the token, so the retry must report it")

		members, err := mr.ZMembers("rate:k")
		require.NoError(t, err)
		require.Len(t, members, 1)

		ok, err = store.Admit(ctx, "rate:k", 1, time.Minute)
		require.NoError(t, err)
		require.False(t, ok, "a later call is still limited")
	})
}

// scriptDeadlineHook records the time left before the context deadline of
// each script call, or -1 when the call has no deadline.
type scriptDeadlineHook struct {
	remaining []time.Duration
}

func (h *scriptDeadlineHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *scriptDeadlineHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *scriptDeadlineHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if strings.HasPrefix(cmd.Name(), "eval") {
			remaining := time.Duration(-1)
			if deadline, ok := ctx.Deadline(); ok {
				remaining = time.Until(deadline)
			}
			h.remaining = append(h.remaining, remaining)
		}
		return next(ctx, cmd)
	}
}

func TestQuotaStoreSlotScriptCallsHaveADeadline(t *testing.T) {
	forEachClientLosingAReply(t, func(t *testing.T, store *QuotaStore, _ *miniredis.Miniredis, _ *atomic.Bool) {
		hook := &scriptDeadlineHook{}
		store.rdb.AddHook(hook)

		release, ok, err := store.AcquireSlot(context.Background(), "quota:k", 2)
		require.NoError(t, err)
		require.True(t, ok)
		release()

		require.Len(t, hook.remaining, 2, "one acquire and one release")
		for _, remaining := range hook.remaining {
			require.Positive(t, remaining, "the script call has a deadline")
			require.LessOrEqual(t, remaining, quotaCallTimeout)
		}
	})
}

func TestQuotaCallGuardKeySharesTheCounterSlot(t *testing.T) {
	for _, key := range []string{"quota:userid:u1", "{tenant}quota:userid:u1", "quota:{"} {
		require.True(t, sameHashSlot(key, quotaCallGuardKey(key, "token")), key)
	}
}

func TestQuotaStoreCallGuardsExpire(t *testing.T) {
	store, mr := newQuotaStore(t, 24*time.Hour)
	release, ok, err := store.AcquireSlot(context.Background(), "quota:k", 2)
	require.NoError(t, err)
	require.True(t, ok)
	release()

	guards := 0
	for _, key := range mr.Keys() {
		if key == "quota:k" {
			continue
		}
		guards++
		require.Equal(t, quotaCallGuardTTL, mr.TTL(key), key)
	}
	require.Equal(t, 2, guards)
}
