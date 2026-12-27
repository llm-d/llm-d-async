package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/go-logr/logr"
	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReleaseUndelivered_StaleDeliveryDoesNotStealReclaimedOrCrossQueueClaim(t *testing.T) {
	t.Run("reclaim_same_id_and_request_token", func(t *testing.T) {
		mr := miniredis.RunT(t)
		rdb := goredis.NewClient(&goredis.Options{Addr: mr.Addr(), ContextTimeoutEnabled: true})
		t.Cleanup(func() { _ = rdb.Close() })

		cfg := SortedSetConfig{
			URL: "redis://" + mr.Addr(), PollIntervalMs: 50, BatchSize: 10,
			Queues: []SortedSetQueueConfig{{ID: "q1", QueueName: "q1", WorkerPoolID: "default", IGWBaseURL: "http://gw"}},
		}
		cfg.ApplyDefaults()
		flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
		require.NoError(t, err)
		defer flow.Shutdown()

		ctx := context.Background()
		now := time.Now()
		ir := api.NewInternalRequest(api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok-1"}, &api.RequestMessage{
			ID: "job-1", Created: now.Unix(), Deadline: now.Add(time.Hour).Unix(),
		})
		raw, err := json.Marshal(ir)
		require.NoError(t, err)
		require.NoError(t, rdb.ZAdd(ctx, "q1", goredis.Z{Score: ir.QueueScore(), Member: string(raw)}).Err())

		var slots atomic.Int64
		slots.Store(1)
		hA, ok, err := flow.claimRequestHandle(ctx, "q1", ir, string(raw), float64(ir.PublicRequest.ReqDeadline()))
		require.NoError(t, err)
		require.True(t, ok)
		msgCh := make(chan *api.InternalRequest, 2)
		irA := *ir
		var relACount atomic.Int64
		require.True(t, flow.dispatchWithClaim(ctx, msgCh, &irA, hA, []pipeline.GateReleaseFunc{func() {
			relACount.Add(1)
			slots.Add(-1)
		}}))
		gotA := <-msgCh

		keys := newClaimKeys("q1", false)
		cid := claimKey("job-1", "tok-1")
		require.NoError(t, rdb.ZAdd(ctx, keys.idx, goredis.Z{Score: 1, Member: cid}).Err())
		released, err := flow.reclaimExpiredClaims(ctx)
		require.NoError(t, err)
		require.Equal(t, 1, released)

		slots.Add(1)
		hB, ok, err := flow.claimRequestHandle(ctx, "q1", ir, string(raw), float64(ir.PublicRequest.ReqDeadline()))
		require.NoError(t, err)
		require.True(t, ok)
		require.NotEqual(t, hA.token, hB.token)
		irB := *ir
		var relBCount atomic.Int64
		require.True(t, flow.dispatchWithClaim(ctx, msgCh, &irB, hB, []pipeline.GateReleaseFunc{func() {
			relBCount.Add(1)
			slots.Add(-1)
		}}))
		<-msgCh

		flow.enqueueUndelivered(gotA)
		flow.enqueueUndelivered(gotA)
		require.Eventually(t, func() bool {
			return relACount.Load() == 1
		}, 2*time.Second, 5*time.Millisecond)
		flow.settleUndeliveredClaim(ctx, undeliveredItem{deliveryToken: gotA.DeliveryToken, queueID: "q1"})
		flow.settleUndeliveredRelease(undeliveredItem{deliveryToken: gotA.DeliveryToken, queueID: "q1"})

		assert.EqualValues(t, 1, relACount.Load(), "A's slot must release exactly once")
		assert.Zero(t, relBCount.Load(), "B's slot must remain held")
		assert.EqualValues(t, 1, slots.Load(), "total held slots must stay 1 for B")

		owner, err := rdb.HGet(ctx, keys.owners, cid).Result()
		require.NoError(t, err)
		assert.Equal(t, hB.token, owner, "B's Redis claim owner must stay intact")

		pending, err := rdb.ZCard(ctx, "q1").Result()
		require.NoError(t, err)
		assert.Zero(t, pending, "B must not be pushed back to pending")

		hv, ok := flow.claimTokens.Load(cid)
		require.True(t, ok, "B's local claimTokens handle must stay intact")
		assert.Equal(t, hB.token, hv.(*claimHandle).token)

		pushed, err := flow.ackResult(ctx, "q1", "results", "job-1", "tok-1", "", `{"ok":true}`, time.Minute)
		require.NoError(t, err)
		assert.True(t, pushed)
	})

	t.Run("legacy_empty_request_token_cross_queue", func(t *testing.T) {
		mr := miniredis.RunT(t)
		rdb := goredis.NewClient(&goredis.Options{Addr: mr.Addr(), ContextTimeoutEnabled: true})
		t.Cleanup(func() { _ = rdb.Close() })

		cfg := SortedSetConfig{
			URL: "redis://" + mr.Addr(), PollIntervalMs: 50, BatchSize: 10,
			Queues: []SortedSetQueueConfig{
				{ID: "q1", QueueName: "q1", WorkerPoolID: "default", IGWBaseURL: "http://gw"},
				{ID: "q2", QueueName: "q2", WorkerPoolID: "default", IGWBaseURL: "http://gw"},
			},
		}
		cfg.ApplyDefaults()
		flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
		require.NoError(t, err)
		defer flow.Shutdown()

		ctx := context.Background()
		now := time.Now()
		mkReq := func(q string) (*api.InternalRequest, string) {
			ir := api.NewInternalRequest(api.InternalRouting{RequestQueueName: q, QueueID: q}, &api.RequestMessage{
				ID: "legacy-1", Created: now.Unix(), Deadline: now.Add(time.Hour).Unix(),
			})
			raw, merr := json.Marshal(ir)
			require.NoError(t, merr)
			require.NoError(t, rdb.ZAdd(ctx, q, goredis.Z{Score: ir.QueueScore(), Member: string(raw)}).Err())
			return ir, string(raw)
		}
		irA, rawA := mkReq("q1")
		irB, rawB := mkReq("q2")

		hA, ok, err := flow.claimRequestHandle(ctx, "q1", irA, rawA, float64(irA.PublicRequest.ReqDeadline()))
		require.NoError(t, err)
		require.True(t, ok)
		msgCh := make(chan *api.InternalRequest, 2)
		require.True(t, flow.dispatchWithClaim(ctx, msgCh, irA, hA, nil))
		gotA := <-msgCh

		hB, ok, err := flow.claimRequestHandle(ctx, "q2", irB, rawB, float64(irB.PublicRequest.ReqDeadline()))
		require.NoError(t, err)
		require.True(t, ok)
		require.True(t, flow.dispatchWithClaim(ctx, msgCh, irB, hB, nil))
		<-msgCh

		flow.enqueueUndelivered(gotA)
		flow.enqueueUndelivered(gotA)
		require.Eventually(t, func() bool {
			p, perr := rdb.ZCard(ctx, "q1").Result()
			return perr == nil && p == 1
		}, 2*time.Second, 5*time.Millisecond)

		keys2 := newClaimKeys("q2", false)
		owner2, err := rdb.HGet(ctx, keys2.owners, claimKey("legacy-1", "")).Result()
		require.NoError(t, err)
		assert.Equal(t, hB.token, owner2, "q2's claim owner must remain intact")
		hv, ok := flow.claimTokens.Load(claimKey("legacy-1", ""))
		require.True(t, ok, "q2's local claim handle must remain intact")
		assert.Equal(t, hB.token, hv.(*claimHandle).token)
	})
}

func TestLegacyBatch_SameIDEmptyTokenDoesNotStealSecondClaim(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := goredis.NewClient(&goredis.Options{Addr: mr.Addr(), ContextTimeoutEnabled: true})
	t.Cleanup(func() { _ = rdb.Close() })

	qCfg := SortedSetQueueConfig{ID: "q1", QueueName: "q1", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
	cfg := SortedSetConfig{URL: "redis://" + mr.Addr(), PollIntervalMs: 50, BatchSize: 10, Queues: []SortedSetQueueConfig{qCfg}}
	cfg.ApplyDefaults()
	flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
	require.NoError(t, err)
	defer flow.Shutdown()

	ctx := context.Background()
	now := time.Now()
	for i, ref := range []string{"pref-1", "pref-2"} {
		require.NoError(t, mr.Set(ref, `{"model":"m"}`))
		ir := api.NewInternalRequest(api.InternalRouting{RequestQueueName: "q1", QueueID: "q1"}, &api.RequestMessage{
			ID: "legacy-batch", Created: now.Unix() + int64(i), Deadline: now.Add(time.Hour).Unix(),
		})
		ir.PayloadRef = ref
		raw, merr := json.Marshal(ir)
		require.NoError(t, merr)
		require.NoError(t, rdb.ZAdd(ctx, "q1", goredis.Z{Score: float64(now.Unix() + int64(i)), Member: string(raw)}).Err())
	}

	// Single poll must claim only 1 member for the duplicate legacy claimID and leave the 2nd pending.
	msgCh := make(chan *api.InternalRequest, 4)
	flow.processMessagesWithConfig(ctx, msgCh, "q1", "q1", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
	require.Len(t, msgCh, 1)
	first := <-msgCh
	pending, err := rdb.ZCard(ctx, "q1").Result()
	require.NoError(t, err)
	assert.EqualValues(t, 1, pending, "second duplicate legacy member must stay in pending for the next poll")

	// Settle first via ack; second poll claims the second member cleanly.
	pushed, err := flow.ackResult(ctx, "q1", "results", "legacy-batch", "", "", `{"ok":true}`, time.Minute)
	require.NoError(t, err)
	require.True(t, pushed)

	flow.processMessagesWithConfig(ctx, msgCh, "q1", "q1", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
	require.Len(t, msgCh, 1)
	second := <-msgCh
	keys := newClaimKeys("q1", false)
	ownerBefore, err := rdb.HGet(ctx, keys.owners, claimKey("legacy-batch", "")).Result()
	require.NoError(t, err)

	// Late undelivered callback for first must NOT steal or release second's claim.
	flow.settleUndeliveredClaim(ctx, undeliveredItem{deliveryToken: first.DeliveryToken, queueID: "q1"})
	ownerAfter, err := rdb.HGet(ctx, keys.owners, claimKey("legacy-batch", "")).Result()
	require.NoError(t, err)
	assert.Equal(t, ownerBefore, ownerAfter)
	assert.NotEqual(t, first.DeliveryToken, second.DeliveryToken)
}

type pauseFirstMGetHook struct {
	armed   atomic.Bool
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (h *pauseFirstMGetHook) DialHook(next goredis.DialHook) goredis.DialHook { return next }
func (h *pauseFirstMGetHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}
func (h *pauseFirstMGetHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		if h.armed.Load() && cmd.Name() == "mget" {
			h.once.Do(func() {
				close(h.entered)
				<-h.release
			})
		}
		return next(ctx, cmd)
	}
}

func TestPreDispatchOwnership_PausedMGETReclaimAndCrossQueue(t *testing.T) {
	t.Run("same_queue_reclaim", func(t *testing.T) {
		mr := miniredis.RunT(t)
		rdb := goredis.NewClient(&goredis.Options{Addr: mr.Addr(), ContextTimeoutEnabled: true})
		t.Cleanup(func() { _ = rdb.Close() })

		qCfg := SortedSetQueueConfig{ID: "q1", QueueName: "q1", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
		cfg := SortedSetConfig{URL: "redis://" + mr.Addr(), PollIntervalMs: 50, BatchSize: 10, Queues: []SortedSetQueueConfig{qCfg}}
		cfg.ApplyDefaults()
		flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
		require.NoError(t, err)
		defer flow.Shutdown()

		hook := &pauseFirstMGetHook{entered: make(chan struct{}), release: make(chan struct{})}
		hook.armed.Store(true)
		flow.rdb.AddHook(hook)

		ctx := context.Background()
		now := time.Now()
		require.NoError(t, mr.Set("pref-a", `{"model":"m"}`))
		ir := api.NewInternalRequest(api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok-a"}, &api.RequestMessage{
			ID: "job-paused", Created: now.Unix(), Deadline: now.Add(time.Hour).Unix(),
		})
		ir.PayloadRef = "pref-a"
		raw, err := json.Marshal(ir)
		require.NoError(t, err)
		require.NoError(t, rdb.ZAdd(ctx, "q1", goredis.Z{Score: ir.QueueScore(), Member: string(raw)}).Err())

		msgChA := make(chan *api.InternalRequest, 2)
		pollADone := make(chan struct{})
		go func() {
			defer close(pollADone)
			flow.processMessagesWithConfig(ctx, msgChA, "q1", "q1", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
		}()
		<-hook.entered

		// Expire A's lease, reclaim, and let B claim the same claimID while A is paused in MGET.
		keys := newClaimKeys("q1", false)
		cid := claimKey("job-paused", "tok-a")
		require.NoError(t, rdb.ZAdd(ctx, keys.idx, goredis.Z{Score: 1, Member: cid}).Err())
		reclaimed, err := flow.reclaimExpiredClaims(ctx)
		require.NoError(t, err)
		require.Equal(t, 1, reclaimed)

		hook.armed.Store(false)
		msgChB := make(chan *api.InternalRequest, 2)
		flow.processMessagesWithConfig(ctx, msgChB, "q1", "q1", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
		require.Len(t, msgChB, 1)
		<-msgChB
		tokB, err := rdb.HGet(ctx, keys.owners, cid).Result()
		require.NoError(t, err)

		close(hook.release)
		<-pollADone
		require.Len(t, msgChA, 1)
		gotA := <-msgChA

		// Returning A must never steal B's Redis owner or local claimTokens handle.
		flow.settleUndeliveredClaim(ctx, undeliveredItem{deliveryToken: gotA.DeliveryToken, queueID: "q1"})
		ownerAfter, err := rdb.HGet(ctx, keys.owners, cid).Result()
		require.NoError(t, err)
		assert.Equal(t, tokB, ownerAfter)
		hv, ok := flow.claimTokens.Load(cid)
		require.True(t, ok)
		assert.Equal(t, tokB, hv.(*claimHandle).token)
	})

	t.Run("two_queue_legacy", func(t *testing.T) {
		mr := miniredis.RunT(t)
		rdb := goredis.NewClient(&goredis.Options{Addr: mr.Addr(), ContextTimeoutEnabled: true})
		t.Cleanup(func() { _ = rdb.Close() })

		q1 := SortedSetQueueConfig{ID: "q1", QueueName: "q1", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
		q2 := SortedSetQueueConfig{ID: "q2", QueueName: "q2", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
		cfg := SortedSetConfig{URL: "redis://" + mr.Addr(), PollIntervalMs: 50, BatchSize: 10, Queues: []SortedSetQueueConfig{q1, q2}}
		cfg.ApplyDefaults()
		flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
		require.NoError(t, err)
		defer flow.Shutdown()

		hook := &pauseFirstMGetHook{entered: make(chan struct{}), release: make(chan struct{})}
		hook.armed.Store(true)
		flow.rdb.AddHook(hook)

		ctx := context.Background()
		now := time.Now()
		require.NoError(t, mr.Set("pref-q1", `{"model":"m"}`))
		irA := api.NewInternalRequest(api.InternalRouting{RequestQueueName: "q1", QueueID: "q1"}, &api.RequestMessage{
			ID: "legacy-cross", Created: now.Unix(), Deadline: now.Add(time.Hour).Unix(),
		})
		irA.PayloadRef = "pref-q1"
		rawA, err := json.Marshal(irA)
		require.NoError(t, err)
		require.NoError(t, rdb.ZAdd(ctx, "q1", goredis.Z{Score: irA.QueueScore(), Member: string(rawA)}).Err())

		irB := api.NewInternalRequest(api.InternalRouting{RequestQueueName: "q2", QueueID: "q2"}, &api.RequestMessage{
			ID: "legacy-cross", Created: now.Unix(), Deadline: now.Add(time.Hour).Unix(),
		})
		rawB, err := json.Marshal(irB)
		require.NoError(t, err)
		require.NoError(t, rdb.ZAdd(ctx, "q2", goredis.Z{Score: irB.QueueScore(), Member: string(rawB)}).Err())

		msgChA := make(chan *api.InternalRequest, 2)
		pollADone := make(chan struct{})
		go func() {
			defer close(pollADone)
			flow.processMessagesWithConfig(ctx, msgChA, "q1", "q1", pipeline.ConstOpenGate(), logr.Discard(), q1)
		}()
		<-hook.entered

		// Claim B on q2 with the same empty-RequestToken legacy ID while A is paused in MGET.
		msgChB := make(chan *api.InternalRequest, 2)
		flow.processMessagesWithConfig(ctx, msgChB, "q2", "q2", pipeline.ConstOpenGate(), logr.Discard(), q2)
		require.Len(t, msgChB, 1)
		<-msgChB
		keys2 := newClaimKeys("q2", false)
		cid := claimKey("legacy-cross", "")
		tokB, err := rdb.HGet(ctx, keys2.owners, cid).Result()
		require.NoError(t, err)

		close(hook.release)
		<-pollADone
		require.Len(t, msgChA, 1)
		gotA := <-msgChA

		// Returning A must still return q1 cleanly while keeping q2's owner and handle intact.
		flow.settleUndeliveredClaim(ctx, undeliveredItem{deliveryToken: gotA.DeliveryToken, queueID: "q1"})
		p1, err := rdb.ZCard(ctx, "q1").Result()
		require.NoError(t, err)
		assert.EqualValues(t, 1, p1, "q1 must return to pending using A's captured handle")
		c1, err := rdb.HLen(ctx, newClaimKeys("q1", false).claimed).Result()
		require.NoError(t, err)
		assert.Zero(t, c1)

		owner2, err := rdb.HGet(ctx, keys2.owners, cid).Result()
		require.NoError(t, err)
		assert.Equal(t, tokB, owner2)
		hv, ok := flow.claimTokens.Load(cid)
		require.True(t, ok)
		assert.Equal(t, tokB, hv.(*claimHandle).token)
	})
}

type testQuotaStoreGate struct {
	store *QuotaStore
	key   string
	limit int
}

func (g *testQuotaStoreGate) Budget(context.Context) float64 { return 1.0 }
func (g *testQuotaStoreGate) BeginReleaseShutdown(ctx context.Context) {
	g.store.BeginReleaseShutdown(ctx)
}
func (g *testQuotaStoreGate) Apply(ctx context.Context, _ *api.InternalRequest, rels *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	rel, ok, err := g.store.AcquireSlot(ctx, g.key, g.limit)
	if err != nil {
		return pipeline.Verdict{}, err
	}
	if !ok {
		return pipeline.Refuse(), nil
	}
	*rels = append(*rels, rel)
	return pipeline.Continue(), nil
}

func TestReleaseBudget_SlowSlotReleaseDoesNotStarveClaimReturnOrOverrunShutdown(t *testing.T) {
	claimMR := miniredis.RunT(t)
	slotMR := miniredis.RunT(t)

	// Proxy forwarding to slotMR that delays responses by 6.2s once armed.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	var delayArmed atomic.Bool
	go func() {
		for {
			conn, aerr := ln.Accept()
			if aerr != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				up, derr := net.Dial("tcp", slotMR.Addr())
				if derr != nil {
					return
				}
				defer up.Close()
				go func() { _, _ = io.Copy(up, c) }()
				buf := make([]byte, 4096)
				for {
					n, rerr := up.Read(buf)
					if n > 0 {
						if delayArmed.Load() {
							time.Sleep(6200 * time.Millisecond)
						}
						if _, werr := c.Write(buf[:n]); werr != nil {
							return
						}
					}
					if rerr != nil {
						return
					}
				}
			}(conn)
		}
	}()

	slotRDB := goredis.NewClient(&goredis.Options{
		Addr: ln.Addr().String(), ReadTimeout: 10 * time.Second, ContextTimeoutEnabled: false, MaxRetries: -1,
	})
	t.Cleanup(func() { _ = slotRDB.Close() })
	// Warm connection before arming the 6.2s release delay.
	require.NoError(t, slotRDB.Ping(context.Background()).Err())
	slotStore := NewQuotaStore(slotRDB, time.Minute)
	gate := &testQuotaStoreGate{store: slotStore, key: "quota:team:slow", limit: 10}

	claimRDB := goredis.NewClient(&goredis.Options{Addr: claimMR.Addr(), ContextTimeoutEnabled: true})
	t.Cleanup(func() { _ = claimRDB.Close() })

	qCfg := SortedSetQueueConfig{ID: "q1", QueueName: "q1", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
	cfg := SortedSetConfig{URL: "redis://" + claimMR.Addr(), PollIntervalMs: 50, BatchSize: 10, Queues: []SortedSetQueueConfig{qCfg}}
	cfg.ApplyDefaults()
	flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
	require.NoError(t, err)
	flow.undeliveredShutdownBudget = 1200 * time.Millisecond

	ctx := context.Background()
	now := time.Now()
	const n = 2
	for i := range n {
		ir := api.NewInternalRequest(api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok-" + string(rune('a'+i))}, &api.RequestMessage{
			ID: "job-" + string(rune('a'+i)), Created: now.Unix(), Deadline: now.Add(time.Hour).Unix(),
		})
		raw, merr := json.Marshal(ir)
		require.NoError(t, merr)
		require.NoError(t, claimRDB.ZAdd(ctx, "q1", goredis.Z{Score: float64(now.Unix() + int64(i)), Member: string(raw)}).Err())
	}

	msgCh := make(chan *api.InternalRequest, n)
	flow.processMessagesWithConfig(ctx, msgCh, "q1", "q1", gate, logr.Discard(), qCfg)
	require.Len(t, msgCh, n)
	first := <-msgCh
	second := <-msgCh

	// Arm 6.2s slow slot release; enqueue two separate batches.
	delayArmed.Store(true)
	flow.enqueueUndelivered(first)
	time.Sleep(30 * time.Millisecond)
	flow.enqueueUndelivered(second)

	// Healthy claims MUST return immediately despite the 6.2s blocked slot releases.
	require.Eventually(t, func() bool {
		p, perr := claimRDB.ZCard(ctx, "q1").Result()
		c, cerr := claimRDB.HLen(ctx, newClaimKeys("q1", false).claimed).Result()
		return perr == nil && p == n && cerr == nil && c == 0
	}, 2*time.Second, 10*time.Millisecond, "claim return must not block behind slow slot releases")

	start := time.Now()
	flow.Shutdown()
	elapsed := time.Since(start)
	assert.Less(t, elapsed, 3500*time.Millisecond, "Shutdown must bound slow slot releases instead of waiting 6.2s")
}

func TestDoubleShutdown_RedisSequentialAndConcurrent(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := goredis.NewClient(&goredis.Options{Addr: mr.Addr(), ContextTimeoutEnabled: true})
	t.Cleanup(func() { _ = rdb.Close() })

	cfg := SortedSetConfig{
		URL: "redis://" + mr.Addr(), PollIntervalMs: 50, BatchSize: 10,
		Queues: []SortedSetQueueConfig{{ID: "q1", QueueName: "q1", WorkerPoolID: "default", IGWBaseURL: "http://gw"}},
	}
	cfg.ApplyDefaults()
	flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
	require.NoError(t, err)

	ctx := context.Background()
	now := time.Now()
	ir := api.NewInternalRequest(api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok-dbl"}, &api.RequestMessage{
		ID: "job-dbl", Created: now.Unix(), Deadline: now.Add(time.Hour).Unix(),
	})
	raw, err := json.Marshal(ir)
	require.NoError(t, err)
	require.NoError(t, rdb.ZAdd(ctx, "q1", goredis.Z{Score: ir.QueueScore(), Member: string(raw)}).Err())
	h, ok, err := flow.claimRequestHandle(ctx, "q1", ir, string(raw), float64(ir.PublicRequest.ReqDeadline()))
	require.NoError(t, err)
	require.True(t, ok)
	msgCh := make(chan *api.InternalRequest, 1)
	var released atomic.Int64
	require.True(t, flow.dispatchWithClaim(ctx, msgCh, ir, h, []pipeline.GateReleaseFunc{func() { released.Add(1) }}))
	flow.enqueueUndelivered(<-msgCh)

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			require.NotPanics(t, flow.Shutdown)
		}()
	}
	wg.Wait()
	require.NotPanics(t, flow.Shutdown)
	assert.EqualValues(t, 1, released.Load())
}

type stage2fGateFactory struct{ store *QuotaStore }

func (f stage2fGateFactory) CreateGate(pipeline.GateConfig) (pipeline.Gate, error) {
	return &testQuotaStoreGate{store: f.store}, nil
}

func TestTrackGates_NoLeakAcrossReloadsAndRejections(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := goredis.NewClient(&goredis.Options{Addr: mr.Addr(), ContextTimeoutEnabled: true})
	t.Cleanup(func() { _ = rdb.Close() })

	q := SortedSetQueueConfig{
		ID: "a", QueueName: "a-queue", WorkerPoolID: "default", IGWBaseURL: "http://gw",
		GateConfig: pipeline.GateConfig{GateType: "redis-quota"},
	}
	cfg := SortedSetConfig{URL: "redis://" + mr.Addr(), PollIntervalMs: 10, BatchSize: 5, Queues: []SortedSetQueueConfig{q}}
	cfg.ApplyDefaults()
	flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, stage2fGateFactory{store: NewQuotaStore(rdb, time.Minute)})
	require.NoError(t, err)
	defer flow.Shutdown()

	for i := range 1000 {
		q.Labels = map[string]string{"priority": strconv.Itoa(i)}
		_, rerr := flow.ReconfigureQueues([]SortedSetQueueConfig{q}, nil)
		require.NoError(t, rerr)
	}
	assert.Equal(t, 1, flow.retainedReleaseGateCount(), "only live queue gate should be retained")

	q.Labels = map[string]string{"priority": "bad"}
	for range 1000 {
		_, rerr := flow.ReconfigureQueues([]SortedSetQueueConfig{q}, func([]pipeline.RequestChannel) error { return context.Canceled })
		require.ErrorIs(t, rerr, context.Canceled)
	}
	_, err = flow.ReconfigureQueues(nil, nil)
	require.NoError(t, err)
	assert.Zero(t, len(flow.queues))
	assert.Zero(t, flow.retainedReleaseGateCount(), "deleted queues and rejected reloads must retain zero release gates")
}

type holdMGetHook struct {
	hits    atomic.Int64
	entered chan struct{}
	release chan struct{}
}

func (h *holdMGetHook) DialHook(next goredis.DialHook) goredis.DialHook { return next }
func (h *holdMGetHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}
func (h *holdMGetHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		if strings.EqualFold(cmd.Name(), "mget") && h.hits.Add(1) == 1 {
			close(h.entered)
			<-h.release
		}
		return next(ctx, cmd)
	}
}

func TestCancelBeforeDispatch_PreservesSuccessorHandle(t *testing.T) {
	for _, legacy := range []bool{true, false} {
		name := "reclaim"
		if legacy {
			name = "legacy_cross_queue"
		}
		t.Run(name, func(t *testing.T) {
			mr := miniredis.RunT(t)
			ctx := context.Background()
			qA := SortedSetQueueConfig{ID: "a", QueueName: "a-queue", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
			qB := SortedSetQueueConfig{ID: "b", QueueName: "b-queue", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
			cfg := SortedSetConfig{URL: "redis://" + mr.Addr(), PollIntervalMs: 50, BatchSize: 10, Queues: []SortedSetQueueConfig{qA, qB}}
			cfg.ApplyDefaults()
			flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
			require.NoError(t, err)
			defer flow.Shutdown()

			hook := &holdMGetHook{entered: make(chan struct{}), release: make(chan struct{})}
			flow.rdb.AddHook(hook)

			q1, q2 := "a-queue", "a-queue"
			q2Cfg := qA
			id, tok := "same", "generation"
			if legacy {
				tok = ""
				q2 = "b-queue"
				q2Cfg = qB
			}
			add := func(q string) {
				ir := api.NewInternalRequest(
					api.InternalRouting{RequestToken: tok, PayloadRef: q + "-body"},
					&api.RequestMessage{ID: id, Created: 1, Deadline: time.Now().Add(time.Hour).Unix(), Payload: json.RawMessage(`{"x":1}`)},
				)
				member, payload, serr := api.SplitPayload(ir)
				require.NoError(t, serr)
				require.NoError(t, mr.Set(ir.PayloadRef, string(payload)))
				_, zerr := mr.ZAdd(q, ir.QueueScore(), string(member))
				require.NoError(t, zerr)
			}
			add(q1)

			ctxA, cancelA := context.WithCancel(ctx)
			chA, chB := make(chan *api.InternalRequest), make(chan *api.InternalRequest, 1)
			doneA := make(chan struct{})
			go func() {
				defer close(doneA)
				flow.processMessagesWithConfig(ctxA, chA, q1, "a", pipeline.ConstOpenGate(), logr.Discard(), qA)
			}()
			select {
			case <-hook.entered:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for mget")
			}

			cid := claimKey(id, tok)
			oldOwner := mr.HGet(q1+":claim-owners", cid)
			require.NotEmpty(t, oldOwner)
			if legacy {
				add(q2)
			} else {
				_, zerr := mr.ZAdd(q1+":claims-idx", 1, cid)
				require.NoError(t, zerr)
				n, rerr := flow.reclaimExpiredClaims(ctx)
				require.NoError(t, rerr)
				require.Equal(t, 1, n)
			}
			flow.processMessagesWithConfig(ctx, chB, q2, "b", pipeline.ConstOpenGate(), logr.Discard(), q2Cfg)
			require.Len(t, chB, 1)
			b := <-chB
			newOwner := mr.HGet(q2+":claim-owners", cid)
			require.NotEmpty(t, newOwner)
			require.NotEqual(t, oldOwner, newOwner)

			cancelA()
			close(hook.release)
			<-doneA

			assert.Equal(t, newOwner, mr.HGet(q2+":claim-owners", cid))
			_, held := flow.claimTokens.Load(cid)
			require.True(t, held, "pre-dispatch canceled release must not delete successor handle")
			pushed, aerr := flow.ackResult(ctx, q2, "result", id, tok, b.PayloadRef, "{}", time.Minute)
			require.NoError(t, aerr)
			assert.True(t, pushed, "successor ack must succeed")
		})
	}
}

func runSlowSlotSweepSubtest(t *testing.T, budget, slotDelay time.Duration, maxRetries int, cluster bool) time.Duration {
	t.Helper()
	mr := miniredis.RunT(t)
	ctx := context.Background()
	qCfg := SortedSetQueueConfig{ID: "a", QueueName: "a-queue", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
	cfg := SortedSetConfig{URL: "redis://" + mr.Addr(), PollIntervalMs: 50, BatchSize: 10, Queues: []SortedSetQueueConfig{qCfg}}
	cfg.ApplyDefaults()
	flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
	require.NoError(t, err)
	flow.undeliveredShutdownBudget = budget

	slotMR := miniredis.RunT(t)
	var client goredis.UniversalClient
	if cluster {
		client = goredis.NewClusterClient(&goredis.ClusterOptions{
			Addrs:                 []string{slotMR.Addr()},
			MaxRedirects:          -1,
			ContextTimeoutEnabled: true,
			ReadTimeout:           10 * time.Second,
			ClusterSlots: func(context.Context) ([]goredis.ClusterSlot, error) {
				return []goredis.ClusterSlot{{Start: 0, End: 16383, Nodes: []goredis.ClusterNode{{Addr: slotMR.Addr()}}}}, nil
			},
		})
	} else {
		client = goredis.NewClient(&goredis.Options{
			Addr:                  slotMR.Addr(),
			ContextTimeoutEnabled: true,
			ReadTimeout:           10 * time.Second,
			MaxRetries:            maxRetries,
		})
	}
	t.Cleanup(func() { _ = client.Close() })

	store := NewQuotaStore(client, time.Minute)
	gate := &testQuotaStoreGate{store: store}
	rel, ok, err := store.AcquireSlot(ctx, "slot", 1)
	require.NoError(t, err)
	require.True(t, ok)

	entered := make(chan struct{})
	unblock := make(chan struct{})
	var once sync.Once
	var unblockOnce sync.Once
	t.Cleanup(func() { unblockOnce.Do(func() { close(unblock) }) })
	slotMR.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "eval") && len(args) > 2 && args[2] == "slot" {
			once.Do(func() { close(entered) })
			timer := time.NewTimer(slotDelay)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-unblock:
			}
		}
		return false
	})

	q := "a-queue"
	for i, id := range []string{"one", "two"} {
		ir := api.NewInternalRequest(api.InternalRouting{RequestToken: id + "tok"}, &api.RequestMessage{
			ID: id, Created: 1, Deadline: time.Now().Add(time.Hour).Unix() + int64(i),
		})
		raw, merr := json.Marshal(ir)
		require.NoError(t, merr)
		_, zerr := mr.ZAdd(q, ir.QueueScore(), string(raw))
		require.NoError(t, zerr)
	}

	ch := make(chan *api.InternalRequest, 2)
	flow.processMessagesWithConfig(ctx, ch, q, "a", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
	require.Len(t, ch, 2)
	a, b := <-ch, <-ch
	flow.activeReleases.Store(a.DeliveryToken, activeReleaseEntry{
		releases: []pipeline.GateReleaseFunc{rel},
		gates:    collectShutdownGates(gate),
	})
	flow.enqueueUndelivered(a)
	<-entered
	require.Eventually(t, func() bool { return flow.rdb.ZCard(ctx, q).Val() == 1 }, time.Second, time.Millisecond)

	lateDone := make(chan struct{})
	go func() {
		defer close(lateDone)
		for {
			flow.undeliveredMu.Lock()
			closed := flow.undeliveredClosed
			flow.undeliveredMu.Unlock()
			if closed {
				flow.enqueueUndelivered(b)
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	flow.Shutdown()
	elapsed := time.Since(start)
	<-lateDone

	members, zerr := mr.ZMembers(q)
	require.NoError(t, zerr)
	assert.Len(t, members, 2, "both claims must return to pending even when slot release stalls")
	assert.False(t, mr.Exists(q+":claimed"), "no claim should remain orphaned in claimed hash")
	return elapsed
}

func TestShutdownSweep_TightBudgetAndCluster(t *testing.T) {
	t.Run("tight_budget_250ms", func(t *testing.T) {
		elapsed := runSlowSlotSweepSubtest(t, 250*time.Millisecond, 1250*time.Millisecond, -1, false)
		assert.Less(t, elapsed, 700*time.Millisecond)
	})
	t.Run("default_retries_bounded_budget", func(t *testing.T) {
		elapsed := runSlowSlotSweepSubtest(t, 600*time.Millisecond, 2500*time.Millisecond, 0, false)
		assert.Less(t, elapsed, 1200*time.Millisecond)
	})
	t.Run("cluster_client_slow_slot_release", func(t *testing.T) {
		elapsed := runSlowSlotSweepSubtest(t, 400*time.Millisecond, 3000*time.Millisecond, 0, true)
		assert.Less(t, elapsed, 1000*time.Millisecond)
	})
}

type lostReplyEvalHook struct {
	count atomic.Int64
}

func (h *lostReplyEvalHook) DialHook(next goredis.DialHook) goredis.DialHook { return next }
func (h *lostReplyEvalHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}
func (h *lostReplyEvalHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		err := next(ctx, cmd)
		if err == nil && strings.EqualFold(cmd.Name(), "eval") && h.count.Add(1) == 1 {
			return context.DeadlineExceeded
		}
		return err
	}
}

func TestQuotaStore_ReleaseLostReplyRetriesIdempotently(t *testing.T) {
	mr := miniredis.RunT(t)
	c := goredis.NewClient(&goredis.Options{Addr: mr.Addr(), MaxRetries: -1})
	t.Cleanup(func() { _ = c.Close() })

	store := NewQuotaStore(c, time.Minute)
	rel, ok, err := store.AcquireSlot(context.Background(), "slot", 2)
	require.NoError(t, err)
	require.True(t, ok)
	_, ok, err = store.AcquireSlot(context.Background(), "slot", 2)
	require.NoError(t, err)
	require.True(t, ok)

	h := &lostReplyEvalHook{}
	c.AddHook(h)
	rel()
	assert.EqualValues(t, 2, h.count.Load())
	assert.Equal(t, "1", c.Get(context.Background(), "slot").Val())
}

func runWorkerDrainSubtest(t *testing.T, retryMode bool, budget, slotDelay time.Duration) (elapsed time.Duration, attempts int64) {
	t.Helper()
	mr := miniredis.RunT(t)
	ctx := context.Background()
	qCfg := SortedSetQueueConfig{
		ID: "a", QueueName: "a-queue", ResultQueueName: "results",
		WorkerPoolID: "default", IGWBaseURL: "http://gw",
	}
	cfg := SortedSetConfig{
		URL: "redis://" + mr.Addr(), PollIntervalMs: 50, BatchSize: 10,
		Queues: []SortedSetQueueConfig{qCfg},
	}
	cfg.ApplyDefaults()
	flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
	require.NoError(t, err)
	flow.undeliveredShutdownBudget = budget

	slotMR := miniredis.RunT(t)
	slotClient := goredis.NewClient(&goredis.Options{
		Addr:                  slotMR.Addr(),
		ContextTimeoutEnabled: true,
		ReadTimeout:           10 * time.Second,
		MaxRetries:            -1,
	})
	t.Cleanup(func() { _ = slotClient.Close() })

	store := NewQuotaStore(slotClient, time.Minute)
	gate := &testQuotaStoreGate{store: store, key: "slot", limit: 2}
	require.True(t, flow.RegisterPreClaimPoolGate("default", gate))

	var attemptCount atomic.Int64
	entered := make(chan struct{})
	unblock := make(chan struct{})
	var enteredOnce sync.Once
	var unblockOnce sync.Once
	t.Cleanup(func() { unblockOnce.Do(func() { close(unblock) }) })
	slotMR.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "eval") && len(args) > 2 && args[2] == "slot" && strings.Contains(args[0], "DECR") {
			attemptCount.Add(1)
			enteredOnce.Do(func() { close(entered) })
			timer := time.NewTimer(slotDelay)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-unblock:
			}
		}
		return false
	})

	q := "a-queue"
	for i, id := range []string{"one", "two"} {
		ir := api.NewInternalRequest(api.InternalRouting{RequestToken: id + "tok"}, &api.RequestMessage{
			ID: id, Created: 1, Deadline: time.Now().Add(time.Hour).Unix() + int64(i),
		})
		raw, merr := json.Marshal(ir)
		require.NoError(t, merr)
		_, zerr := mr.ZAdd(q, ir.QueueScore(), string(raw))
		require.NoError(t, zerr)
	}

	ch := make(chan *api.InternalRequest, 2)
	flow.processMessagesWithConfig(ctx, ch, q, "a", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
	require.Len(t, ch, 2)
	a, b := <-ch, <-ch

	flow.Start(ctx)
	flow.StopConsuming()
	if retryMode {
		flow.RetryChannel() <- pipeline.RetryMessage{
			EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: a},
			BackoffDurationSeconds:   60,
		}
	} else {
		flow.ResultChannel() <- api.NewHTTPResult(a.PublicRequest, a.InternalRouting, 200, []byte("{}"))
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("worker release did not start")
	}

	start := time.Now()
	flow.Shutdown()
	elapsed = time.Since(start)
	attempts = attemptCount.Load()

	members, zerr := mr.ZMembers(q)
	require.NoError(t, zerr)
	assert.Len(t, members, 1, "second outstanding claim must return to pending")
	if retryMode {
		// Retry keeps the retried request's claim lease alive while parked in retryQueue.
		bClaimID := claimKey(b.PublicRequest.ReqID(), b.RequestToken)
		assert.Empty(t, mr.HGet(q+":claimed", bClaimID), "second outstanding claim must not remain in claimed hash")
		if slotDelay < time.Second {
			assert.True(t, mr.Exists(flow.retryQueue()), "retry should be persisted under healthy latency")
		}
	} else {
		assert.False(t, mr.Exists(q+":claimed"), "no claim should remain orphaned in claimed hash")
		if slotDelay < time.Second {
			assert.True(t, mr.Exists("results"), "result should be persisted under healthy latency")
		}
	}
	return elapsed, attempts
}

func TestResultDrain_AndRetryDrain_BoundedAndNoSubRTTRetryStorm(t *testing.T) {
	t.Run("result_tight_budget_250ms_slow_3s", func(t *testing.T) {
		elapsed, attempts := runWorkerDrainSubtest(t, false, 250*time.Millisecond, 3*time.Second)
		assert.Less(t, elapsed, 700*time.Millisecond)
		assert.LessOrEqual(t, attempts, int64(1))
	})
	t.Run("result_default_budget_steady_400ms", func(t *testing.T) {
		elapsed, attempts := runWorkerDrainSubtest(t, false, 0, 400*time.Millisecond)
		assert.Less(t, elapsed, 2500*time.Millisecond)
		assert.LessOrEqual(t, attempts, int64(2))
	})
	t.Run("retry_tight_budget_250ms_slow_3s", func(t *testing.T) {
		elapsed, attempts := runWorkerDrainSubtest(t, true, 250*time.Millisecond, 3*time.Second)
		assert.Less(t, elapsed, 700*time.Millisecond)
		assert.LessOrEqual(t, attempts, int64(1))
	})
	t.Run("retry_default_budget_steady_400ms", func(t *testing.T) {
		elapsed, attempts := runWorkerDrainSubtest(t, true, 0, 400*time.Millisecond)
		assert.Less(t, elapsed, 2500*time.Millisecond)
		assert.LessOrEqual(t, attempts, int64(2))
	})
}

type embeddedInterfaceGate struct {
	pipeline.Gate
	called *atomic.Int64
}

func (g embeddedInterfaceGate) BeginReleaseShutdown(context.Context) {
	if g.called != nil {
		g.called.Add(1)
	}
}

type sliceShutdownGate struct {
	tags   []string
	called *atomic.Int64
}

func (g sliceShutdownGate) Apply(context.Context, *api.InternalRequest, *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	return pipeline.Verdict{Action: pipeline.ActionContinue}, nil
}

func (g sliceShutdownGate) Budget(context.Context) float64 { return 1 }

func (g sliceShutdownGate) BeginReleaseShutdown(context.Context) {
	if g.called != nil {
		g.called.Add(1)
	}
}

func TestDynamicGate_UnhashableValueWrappersDoNotPanic(t *testing.T) {
	mr := miniredis.RunT(t)
	cfg := SortedSetConfig{
		URL: "redis://" + mr.Addr(), PollIntervalMs: 50, BatchSize: 10,
		Queues: []SortedSetQueueConfig{{ID: "a", QueueName: "a-queue", WorkerPoolID: "default", IGWBaseURL: "http://gw"}},
	}
	cfg.ApplyDefaults()
	flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
	require.NoError(t, err)

	var embeddedCalls, sliceCalls atomic.Int64
	require.True(t, flow.RegisterPreClaimPoolGate("default", embeddedInterfaceGate{
		Gate:   pipeline.ConstOpenGate(),
		called: &embeddedCalls,
	}))
	flow.gate = sliceShutdownGate{tags: []string{"uncomparable"}, called: &sliceCalls}

	require.NotPanics(t, func() {
		assert.Equal(t, 2, flow.retainedReleaseGateCount())
	})
	require.NotPanics(t, flow.Shutdown)
	assert.EqualValues(t, 1, embeddedCalls.Load())
	assert.EqualValues(t, 1, sliceCalls.Load())
}

func TestClusterDefault_ContextTimeoutDisabledEnforcesShutdownBudget(t *testing.T) {
	newCluster := func(t *testing.T, addr string) *goredis.ClusterClient {
		t.Helper()
		cc := goredis.NewClusterClient(&goredis.ClusterOptions{
			Addrs:                 []string{addr},
			MaxRedirects:          -1,
			ContextTimeoutEnabled: false,
			ReadTimeout:           10 * time.Second,
			ClusterSlots: func(context.Context) ([]goredis.ClusterSlot, error) {
				return []goredis.ClusterSlot{{Start: 0, End: 16383, Nodes: []goredis.ClusterNode{{Addr: addr}}}}, nil
			},
		})
		t.Cleanup(func() { _ = cc.Close() })
		return cc
	}

	armSlowRelease := func(t *testing.T, slotMR *miniredis.Miniredis, slotDelay time.Duration) <-chan struct{} {
		t.Helper()
		entered := make(chan struct{})
		unblock := make(chan struct{})
		var enteredOnce sync.Once
		var unblockOnce sync.Once
		t.Cleanup(func() { unblockOnce.Do(func() { close(unblock) }) })
		slotMR.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
			if strings.EqualFold(cmd, "eval") && len(args) > 2 && args[2] == "slot" && strings.Contains(args[0], "DECR") {
				enteredOnce.Do(func() { close(entered) })
				timer := time.NewTimer(slotDelay)
				defer timer.Stop()
				select {
				case <-timer.C:
				case <-unblock:
				}
			}
			return false
		})
		return entered
	}

	t.Run("inflight_interrupted_by_shutdown", func(t *testing.T) {
		mr := miniredis.RunT(t)
		ctx := context.Background()
		qCfg := SortedSetQueueConfig{ID: "a", QueueName: "a-queue", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
		cfg := SortedSetConfig{URL: "redis://" + mr.Addr(), PollIntervalMs: 50, BatchSize: 10, Queues: []SortedSetQueueConfig{qCfg}}
		cfg.ApplyDefaults()
		flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
		require.NoError(t, err)
		flow.undeliveredShutdownBudget = 400 * time.Millisecond

		slotMR := miniredis.RunT(t)
		cc := newCluster(t, slotMR.Addr())
		store := NewQuotaStore(cc, time.Minute)
		gate := &testQuotaStoreGate{store: store}
		rel, ok, err := store.AcquireSlot(ctx, "slot", 1)
		require.NoError(t, err)
		require.True(t, ok)
		entered := armSlowRelease(t, slotMR, 3*time.Second)

		q := "a-queue"
		for i, id := range []string{"one", "two"} {
			ir := api.NewInternalRequest(api.InternalRouting{RequestToken: id + "tok"}, &api.RequestMessage{
				ID: id, Created: 1, Deadline: time.Now().Add(time.Hour).Unix() + int64(i),
			})
			raw, merr := json.Marshal(ir)
			require.NoError(t, merr)
			_, zerr := mr.ZAdd(q, ir.QueueScore(), string(raw))
			require.NoError(t, zerr)
		}

		ch := make(chan *api.InternalRequest, 2)
		flow.processMessagesWithConfig(ctx, ch, q, "a", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
		require.Len(t, ch, 2)
		a, b := <-ch, <-ch
		flow.activeReleases.Store(a.DeliveryToken, activeReleaseEntry{
			releases: []pipeline.GateReleaseFunc{rel},
			gates:    collectShutdownGates(gate),
		})
		flow.enqueueUndelivered(a)
		<-entered
		require.Eventually(t, func() bool { return flow.rdb.ZCard(ctx, q).Val() == 1 }, time.Second, time.Millisecond)

		lateDone := make(chan struct{})
		go func() {
			defer close(lateDone)
			for {
				flow.undeliveredMu.Lock()
				closed := flow.undeliveredClosed
				flow.undeliveredMu.Unlock()
				if closed {
					flow.enqueueUndelivered(b)
					return
				}
				time.Sleep(time.Millisecond)
			}
		}()
		time.Sleep(100 * time.Millisecond)
		start := time.Now()
		flow.Shutdown()
		elapsed := time.Since(start)
		<-lateDone

		assert.Less(t, elapsed, time.Second)
		assert.False(t, cc.Options().ContextTimeoutEnabled, "caller ClusterClient options must not be mutated")
		members, zerr := mr.ZMembers(q)
		require.NoError(t, zerr)
		assert.Len(t, members, 2)
		assert.False(t, mr.Exists(q+":claimed"))
	})

	t.Run("started_after_shutdown_notification", func(t *testing.T) {
		slotMR := miniredis.RunT(t)
		cc := newCluster(t, slotMR.Addr())
		store := NewQuotaStore(cc, time.Minute)
		rel, ok, err := store.AcquireSlot(context.Background(), "slot", 1)
		require.NoError(t, err)
		require.True(t, ok)
		armSlowRelease(t, slotMR, 3*time.Second)

		sdCtx, sdCancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
		defer sdCancel()
		store.BeginReleaseShutdown(sdCtx)

		start := time.Now()
		rel()
		elapsed := time.Since(start)
		assert.Less(t, elapsed, time.Second)
		assert.False(t, cc.Options().ContextTimeoutEnabled, "caller ClusterClient options must not be mutated")
	})
}

type countingShutdownGate struct {
	pipeline.Gate
	calls   atomic.Int64
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (g *countingShutdownGate) BeginReleaseShutdown(context.Context) {
	g.calls.Add(1)
	if g.entered != nil {
		g.once.Do(func() { close(g.entered) })
	}
	if g.release != nil {
		<-g.release
	}
}

func TestCountGate_ComparableGateNotifiedOnceAcrossPoolAndActiveReleases(t *testing.T) {
	mr := miniredis.RunT(t)
	qCfg := SortedSetQueueConfig{ID: "a", QueueName: "a-queue", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
	cfg := SortedSetConfig{URL: "redis://" + mr.Addr(), PollIntervalMs: 50, BatchSize: 10, Queues: []SortedSetQueueConfig{qCfg}}
	cfg.ApplyDefaults()
	flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
	require.NoError(t, err)

	g := &countingShutdownGate{
		Gate:    pipeline.ConstOpenGate(),
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	require.True(t, flow.RegisterPreClaimPoolGate("default", g))

	var releases atomic.Int64
	tokens := make([]uint64, 4)
	for i := range 4 {
		ir := &api.InternalRequest{}
		ch := make(chan *api.InternalRequest, 1)
		require.True(t, flow.dispatchWithClaim(context.Background(), ch, ir, nil, []pipeline.GateReleaseFunc{func() { releases.Add(1) }}, g))
		tokens[i] = ir.DeliveryToken
	}

	flow.undeliveredMu.Lock()
	assert.Nil(t, flow.shutdownGateCalls, "shutdownGateCalls must stay nil during normal operation")
	flow.undeliveredMu.Unlock()

	shutDone := make(chan struct{})
	go func() {
		defer close(shutDone)
		flow.Shutdown()
	}()
	<-g.entered

	// Invoke runReleaseEntry concurrently while BeginReleaseShutdown is in flight.
	var lateWg sync.WaitGroup
	var lateFinished atomic.Bool
	if val, ok := flow.activeReleases.LoadAndDelete(tokens[0]); ok {
		lateWg.Add(1)
		go func() {
			defer lateWg.Done()
			flow.runReleaseEntry(tokens[0], val)
			lateFinished.Store(true)
		}()
	}
	time.Sleep(20 * time.Millisecond)
	assert.False(t, lateFinished.Load(), "late runReleaseEntry must wait until gate shutdown notification completes")

	close(g.release)
	lateWg.Wait()
	<-shutDone

	assert.EqualValues(t, 4, releases.Load())
	assert.EqualValues(t, 1, g.calls.Load())
	flow.undeliveredMu.Lock()
	assert.Nil(t, flow.shutdownGateCalls, "shutdownGateCalls must be cleared after shutdown")
	flow.undeliveredMu.Unlock()
}

func runSharedPoolDrainSubtest(t *testing.T, retryMode bool, budget, slotDelay time.Duration) time.Duration {
	t.Helper()
	mr := miniredis.RunT(t)
	ctx := context.Background()
	qCfg := SortedSetQueueConfig{
		ID: "a", QueueName: "a-queue", ResultQueueName: "results",
		WorkerPoolID: "default", IGWBaseURL: "http://gw",
	}
	cfg := SortedSetConfig{
		URL:            "redis://" + mr.Addr() + "?pool_size=1&max_active_conns=1&read_timeout=10s&pool_timeout=4s&max_retries=-1",
		PollIntervalMs: 50, BatchSize: 10,
		Queues: []SortedSetQueueConfig{qCfg},
	}
	cfg.ApplyDefaults()
	flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
	require.NoError(t, err)
	flow.undeliveredShutdownBudget = budget

	observer := goredis.NewClient(&goredis.Options{Addr: mr.Addr(), MaxRetries: -1, ContextTimeoutEnabled: true})
	t.Cleanup(func() { _ = observer.Close() })

	store := NewQuotaStore(flow.rdb, time.Minute)
	gate := &testQuotaStoreGate{store: store, key: "slot", limit: 2}
	require.True(t, flow.RegisterPreClaimPoolGate("default", gate))

	entered := make(chan struct{})
	unblock := make(chan struct{})
	var enteredOnce sync.Once
	var unblockOnce sync.Once
	t.Cleanup(func() { unblockOnce.Do(func() { close(unblock) }) })
	mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "eval") && len(args) > 2 && args[2] == "slot" && strings.Contains(args[0], "DECR") {
			enteredOnce.Do(func() { close(entered) })
			timer := time.NewTimer(slotDelay)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-unblock:
			}
		}
		return false
	})

	q := "a-queue"
	for i, id := range []string{"one", "two"} {
		ir := api.NewInternalRequest(api.InternalRouting{RequestToken: id + "tok"}, &api.RequestMessage{
			ID: id, Created: 1, Deadline: time.Now().Add(time.Hour).Unix() + int64(i),
		})
		raw, merr := json.Marshal(ir)
		require.NoError(t, merr)
		_, zerr := mr.ZAdd(q, ir.QueueScore(), string(raw))
		require.NoError(t, zerr)
	}

	ch := make(chan *api.InternalRequest, 2)
	flow.processMessagesWithConfig(ctx, ch, q, "a", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
	require.Len(t, ch, 2)
	a, b := <-ch, <-ch

	flow.Start(ctx)
	flow.StopConsuming()
	if retryMode {
		flow.RetryChannel() <- pipeline.RetryMessage{
			EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: a},
			BackoffDurationSeconds:   60,
		}
	} else {
		flow.ResultChannel() <- api.NewHTTPResult(a.PublicRequest, a.InternalRouting, 200, []byte("{}"))
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("worker release did not start")
	}

	pc, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	require.NoError(t, observer.Ping(pc).Err())
	cancel()
	require.Equal(t, 1, flow.rdb.(*goredis.Client).Options().PoolSize)

	start := time.Now()
	flow.Shutdown()
	elapsed := time.Since(start)

	members, zerr := mr.ZMembers(q)
	require.NoError(t, zerr)
	assert.Len(t, members, 1, "second claim B must return to pending")
	bClaimID := claimKey(b.PublicRequest.ReqID(), b.RequestToken)
	if retryMode {
		assert.True(t, mr.Exists(flow.retryQueue()), "retry must be persisted")
		assert.Empty(t, mr.HGet(q+":claimed", bClaimID))
		assert.Empty(t, mr.HGet(q+":claim-owners", bClaimID))
	} else {
		assert.True(t, mr.Exists("results"), "result must be persisted")
		assert.False(t, mr.Exists(q+":claimed"))
		assert.False(t, mr.Exists(q+":claim-owners"))
	}
	return elapsed
}

func TestSharedTransportPool_ResultAndRetryDrainBounded(t *testing.T) {
	t.Run("result_250ms_slow_1500ms", func(t *testing.T) {
		elapsed := runSharedPoolDrainSubtest(t, false, 250*time.Millisecond, 1500*time.Millisecond)
		assert.Less(t, elapsed, 700*time.Millisecond)
	})
	t.Run("retry_250ms_slow_1500ms", func(t *testing.T) {
		elapsed := runSharedPoolDrainSubtest(t, true, 250*time.Millisecond, 1500*time.Millisecond)
		assert.Less(t, elapsed, 700*time.Millisecond)
	})
	t.Run("result_default_5s_slow_6500ms", func(t *testing.T) {
		elapsed := runSharedPoolDrainSubtest(t, false, 0, 6500*time.Millisecond)
		assert.Less(t, elapsed, 5600*time.Millisecond)
	})
}

type closeNotifyConn struct {
	net.Conn
	onClose func()
	once    sync.Once
}

func (c *closeNotifyConn) Close() error {
	c.once.Do(c.onClose)
	return c.Conn.Close()
}

func TestClusterReleaseIO_IsolatedAndCleanedAcrossAllModes(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		custom, enabled, before bool
		timeout                 time.Duration
	}{
		{"default_after", false, false, false, -1},
		{"default_before", false, false, true, -1},
		{"custom_after", true, false, false, -1},
		{"enabled_after", false, true, false, 10 * time.Second},
		{"default_finite_after", false, false, false, 10 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mr := miniredis.RunT(t)
			var created atomic.Int64
			var mu sync.Mutex
			var dialed []*closeNotifyConn
			var closedCount atomic.Int64

			dialer := func(dctx context.Context, network, addr string) (net.Conn, error) {
				conn, err := (&net.Dialer{}).DialContext(dctx, network, addr)
				if err != nil {
					return nil, err
				}
				cn := &closeNotifyConn{
					Conn:    conn,
					onClose: func() { closedCount.Add(1) },
				}
				mu.Lock()
				dialed = append(dialed, cn)
				mu.Unlock()
				return cn, nil
			}
			opt := &goredis.ClusterOptions{
				Addrs:                 []string{mr.Addr()},
				MaxRedirects:          -1,
				PoolSize:              1,
				MaxActiveConns:        1,
				PoolTimeout:           90 * time.Millisecond,
				ReadTimeout:           tc.timeout,
				ContextTimeoutEnabled: tc.enabled,
				Dialer:                dialer,
				ClusterSlots: func(context.Context) ([]goredis.ClusterSlot, error) {
					return []goredis.ClusterSlot{{Start: 0, End: 16383, Nodes: []goredis.ClusterNode{{Addr: mr.Addr()}}}}, nil
				},
			}
			if tc.custom {
				opt.NewClient = func(o *goredis.Options) *goredis.Client {
					created.Add(1)
					return goredis.NewClient(o)
				}
			}
			cc := goredis.NewClusterClient(opt)
			t.Cleanup(func() { _ = cc.Close() })
			store := NewQuotaStore(cc, time.Minute)
			rel, ok, err := store.AcquireSlot(ctx, "slot", 1)
			require.NoError(t, err)
			require.True(t, ok)
			node, err := cc.MasterForKey(ctx, "slot")
			require.NoError(t, err)

			mu.Lock()
			baseDials := len(dialed)
			mu.Unlock()

			started := make(chan struct{})
			allow := make(chan struct{})
			var once, clean sync.Once
			t.Cleanup(func() { clean.Do(func() { close(allow) }) })
			mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
				if strings.EqualFold(cmd, "eval") && len(args) > 2 && args[2] == "slot" && strings.Contains(args[0], "DECR") {
					once.Do(func() { close(started) })
					<-allow
				}
				return false
			})

			done := make(chan struct{})
			launch := func() { go func() { defer close(done); rel() }() }
			waitEntered := func() {
				select {
				case <-started:
				case <-time.After(time.Second):
					t.Fatal("slot release did not start")
				}
			}
			if tc.before {
				launch()
				waitEntered()
			}
			sd, cancel := context.WithTimeout(ctx, 120*time.Millisecond)
			defer cancel()
			start := time.Now()
			store.BeginReleaseShutdown(sd)
			if !tc.before {
				launch()
				waitEntered()
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("release caller blocked past shutdown budget")
			}
			elapsed := time.Since(start)
			assert.Less(t, elapsed, 450*time.Millisecond)
			assert.Equal(t, tc.enabled, cc.Options().ContextTimeoutEnabled, "caller ClusterClient options must not be mutated")

			// Verify isolated release sockets closed before t.Cleanup closes cc.
			if !tc.enabled {
				mu.Lock()
				extraDials := len(dialed) - baseDials
				mu.Unlock()
				assert.Positive(t, extraDials, "disabled-timeout cluster release must use isolated transport")
				assert.Eventually(t, func() bool {
					return closedCount.Load() >= int64(extraDials)
				}, 500*time.Millisecond, 5*time.Millisecond, "isolated release socket must close on timeout")
				if tc.custom {
					assert.GreaterOrEqual(t, created.Load(), int64(2), "custom factory must be preserved on isolated cluster client")
				}
			}

			pingCtx, pingCancel := context.WithTimeout(ctx, 160*time.Millisecond)
			defer pingCancel()
			assert.NoError(t, node.Ping(pingCtx).Err(), "caller sole node connection must remain immediately usable")
			clean.Do(func() { close(allow) })
		})
	}
}

func runEarlyPreShutdownClaimSubtest(t *testing.T, retryMode bool, budget, slotDelay time.Duration) time.Duration {
	t.Helper()
	mr := miniredis.RunT(t)
	ctx := context.Background()
	qCfg := SortedSetQueueConfig{
		ID: "a", QueueName: "a-queue", ResultQueueName: "results",
		WorkerPoolID: "default", IGWBaseURL: "http://gw",
	}
	cfg := SortedSetConfig{
		URL:            "redis://" + mr.Addr() + "?pool_size=1&max_active_conns=1&read_timeout=10s&pool_timeout=4s&max_retries=-1",
		PollIntervalMs: 50, BatchSize: 10,
		Queues: []SortedSetQueueConfig{qCfg},
	}
	cfg.ApplyDefaults()
	flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
	require.NoError(t, err)
	flow.undeliveredShutdownBudget = budget

	store := NewQuotaStore(flow.rdb, time.Minute)
	gate := &testQuotaStoreGate{store: store, key: "slot", limit: 2}
	require.True(t, flow.RegisterPreClaimPoolGate("default", gate))

	entered := make(chan struct{})
	unblock := make(chan struct{})
	var enteredOnce sync.Once
	var unblockOnce sync.Once
	t.Cleanup(func() { unblockOnce.Do(func() { close(unblock) }) })
	mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "eval") && len(args) > 2 && args[2] == "slot" && strings.Contains(args[0], "DECR") {
			enteredOnce.Do(func() { close(entered) })
			timer := time.NewTimer(slotDelay)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-unblock:
			}
		}
		return false
	})

	q := "a-queue"
	for i, id := range []string{"one", "two"} {
		ir := api.NewInternalRequest(api.InternalRouting{RequestToken: id + "tok"}, &api.RequestMessage{
			ID: id, Created: 1, Deadline: time.Now().Add(time.Hour).Unix() + int64(i),
		})
		raw, merr := json.Marshal(ir)
		require.NoError(t, merr)
		_, zerr := mr.ZAdd(q, ir.QueueScore(), string(raw))
		require.NoError(t, zerr)
	}

	ch := make(chan *api.InternalRequest, 2)
	flow.processMessagesWithConfig(ctx, ch, q, "a", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
	require.Len(t, ch, 2)
	a, b := <-ch, <-ch

	flow.Start(ctx)
	flow.StopConsuming()
	if retryMode {
		flow.RetryChannel() <- pipeline.RetryMessage{
			EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: a},
			BackoffDurationSeconds:   60,
		}
	} else {
		flow.ResultChannel() <- api.NewHTTPResult(a.PublicRequest, a.InternalRouting, 200, []byte("{}"))
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("worker release did not start")
	}

	// Enqueue B's undelivered claim return BEFORE shutdown so its worker
	// picks B up and blocks on the original 1-connection pool.
	flow.enqueueUndelivered(b)
	require.Eventually(t, func() bool {
		_, ok := flow.deliveryClaims.Load(b.DeliveryToken)
		return !ok
	}, time.Second, time.Millisecond)
	time.Sleep(30 * time.Millisecond)

	start := time.Now()
	flow.Shutdown()
	elapsed := time.Since(start)

	members, zerr := mr.ZMembers(q)
	require.NoError(t, zerr)
	assert.Len(t, members, 1, "pre-shutdown claim B must be recovered into pending")
	bClaimID := claimKey(b.PublicRequest.ReqID(), b.RequestToken)
	if retryMode {
		assert.True(t, mr.Exists(flow.retryQueue()), "retry must be persisted")
		assert.Empty(t, mr.HGet(q+":claimed", bClaimID))
		assert.Empty(t, mr.HGet(q+":claim-owners", bClaimID))
	} else {
		assert.True(t, mr.Exists("results"), "result must be persisted")
		assert.False(t, mr.Exists(q+":claimed"))
		assert.False(t, mr.Exists(q+":claim-owners"))
	}
	return elapsed
}

func TestSharedTransportPool_EarlyPreShutdownClaimReturnRecovered(t *testing.T) {
	t.Run("result_250ms_slow_1500ms", func(t *testing.T) {
		elapsed := runEarlyPreShutdownClaimSubtest(t, false, 250*time.Millisecond, 1500*time.Millisecond)
		assert.Less(t, elapsed, 700*time.Millisecond)
	})
	t.Run("retry_250ms_slow_1500ms", func(t *testing.T) {
		elapsed := runEarlyPreShutdownClaimSubtest(t, true, 250*time.Millisecond, 1500*time.Millisecond)
		assert.Less(t, elapsed, 700*time.Millisecond)
	})
	t.Run("result_default_5s_slow_6500ms", func(t *testing.T) {
		elapsed := runEarlyPreShutdownClaimSubtest(t, false, 0, 6500*time.Millisecond)
		assert.Less(t, elapsed, 5600*time.Millisecond)
	})
}

func TestClusterReleaseIO_NoDeadlineReadTimeoutCases(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		rt                      time.Duration
		before, enabled, custom bool
	}{
		{"no_set_before", -2, true, false, false},
		{"no_set_enabled_after", -2, false, true, false},
		{"custom_infinite_before", -1, true, false, true},
		{"no_set_after", -2, false, false, false},
		{"enabled_after", 10 * time.Second, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mr := miniredis.RunT(t)
			var made, closed atomic.Int64
			opt := &goredis.ClusterOptions{
				Addrs:                 []string{mr.Addr()},
				MaxRedirects:          -1,
				PoolSize:              1,
				MaxActiveConns:        1,
				PoolTimeout:           80 * time.Millisecond,
				ReadTimeout:           tc.rt,
				ContextTimeoutEnabled: tc.enabled,
				Dialer: func(dctx context.Context, network, addr string) (net.Conn, error) {
					conn, derr := (&net.Dialer{}).DialContext(dctx, network, addr)
					if derr != nil {
						return nil, derr
					}
					made.Add(1)
					return &closeNotifyConn{Conn: conn, onClose: func() { closed.Add(1) }}, nil
				},
				ClusterSlots: func(context.Context) ([]goredis.ClusterSlot, error) {
					return []goredis.ClusterSlot{{Start: 0, End: 16383, Nodes: []goredis.ClusterNode{{Addr: mr.Addr()}}}}, nil
				},
			}
			if tc.custom {
				opt.NewClient = func(o *goredis.Options) *goredis.Client { return goredis.NewClient(o) }
			}
			cc := goredis.NewClusterClient(opt)
			t.Cleanup(func() { _ = cc.Close() })
			store := NewQuotaStore(cc, time.Minute)
			rel, ok, err := store.AcquireSlot(ctx, "slot", 1)
			require.NoError(t, err)
			require.True(t, ok)
			node, err := cc.MasterForKey(ctx, "slot")
			require.NoError(t, err)

			allow := make(chan struct{})
			t.Cleanup(func() { close(allow) })
			entered := make(chan struct{})
			var once sync.Once
			mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
				if strings.EqualFold(cmd, "eval") && len(args) > 2 && args[2] == "slot" && strings.Contains(args[0], "DECR") {
					once.Do(func() { close(entered) })
					<-allow
				}
				return false
			})

			done := make(chan struct{})
			launch := func() {
				go func() { defer close(done); rel() }()
				select {
				case <-entered:
				case <-time.After(time.Second):
					t.Fatal("release did not enter server")
				}
			}
			if tc.before {
				launch()
			}
			sd, cancel := context.WithTimeout(ctx, 120*time.Millisecond)
			defer cancel()
			start := time.Now()
			store.BeginReleaseShutdown(sd)
			if !tc.before {
				launch()
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("release blocked past shutdown budget")
			}
			assert.Less(t, time.Since(start), 450*time.Millisecond)
			assert.Eventually(t, func() bool { return closed.Load() >= 1 }, 500*time.Millisecond, 5*time.Millisecond,
				"release socket must close before caller cleanup")

			pingCtx, pingCancel := context.WithTimeout(ctx, 160*time.Millisecond)
			defer pingCancel()
			assert.NoError(t, node.Ping(pingCtx).Err(), "caller sole node connection must remain usable")
			assert.GreaterOrEqual(t, made.Load(), int64(2))

			store.releaseMu.Lock()
			assert.Empty(t, store.activeTransports)
			store.releaseMu.Unlock()

			select {
			case <-store.releaseBaseContext().Done():
			case <-time.After(500 * time.Millisecond):
				t.Fatal("shutdown terminal cleanup did not complete within 500ms")
			}

			store.releaseMu.Lock()
			assert.Empty(t, store.activeTransports)
			assert.Empty(t, store.watchedDone)
			assert.Empty(t, store.releaseWatches)
			assert.Nil(t, store.releaseTimer)
			store.releaseMu.Unlock()
		})
	}
}

func isReleaseUndeliveredClaimCmd(cmd goredis.Cmder) bool {
	args := cmd.Args()
	if len(args) < 2 {
		return false
	}
	if cmd.Name() == "evalsha" {
		return args[1] == releaseUndeliveredClaimScript.Hash()
	}
	if cmd.Name() == "eval" {
		s, ok := args[1].(string)
		return ok && strings.Contains(s, "local member = redis.call('HGET', KEYS[2], ARGV[1])")
	}
	return false
}

type stage2jClaimFailHook struct {
	attempts   atomic.Int64
	persistent bool
}

func (h *stage2jClaimFailHook) DialHook(next goredis.DialHook) goredis.DialHook { return next }
func (h *stage2jClaimFailHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}
func (h *stage2jClaimFailHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		if isReleaseUndeliveredClaimCmd(cmd) {
			n := h.attempts.Add(1)
			if h.persistent || n == 1 {
				return errors.New("injected claim return failure")
			}
		}
		return next(ctx, cmd)
	}
}

type stage2jLostReplyHook struct{}

func (stage2jLostReplyHook) DialHook(next goredis.DialHook) goredis.DialHook { return next }
func (stage2jLostReplyHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}
func (stage2jLostReplyHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		err := next(ctx, cmd)
		if err == nil && isReleaseUndeliveredClaimCmd(cmd) {
			return fmt.Errorf("reply lost after commit")
		}
		return err
	}
}

type wrappedUniversalClient struct {
	*goredis.Client
}

func TestUndeliveredClaim_NormalTransientRetryAndPersistentLeaseRecovery(t *testing.T) {
	t.Run("transient_retry", func(t *testing.T) {
		mr := miniredis.RunT(t)
		ctx := context.Background()
		cfg := SortedSetConfig{
			URL: "redis://" + mr.Addr(), PollIntervalMs: 50, BatchSize: 10,
			Queues: []SortedSetQueueConfig{{ID: "q1", QueueName: "q1", WorkerPoolID: "default", IGWBaseURL: "http://gw"}},
		}
		cfg.ApplyDefaults()
		f, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
		require.NoError(t, err)
		f.claimLeaseTTL = 3 * time.Second
		f.claimReclaimInterval = 250 * time.Millisecond
		defer f.Shutdown()

		ir := api.NewInternalRequest(
			api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok"},
			&api.RequestMessage{ID: "job", Created: time.Now().Unix(), Deadline: time.Now().Add(time.Hour).Unix()},
		)
		raw, err := json.Marshal(ir)
		require.NoError(t, err)
		_, err = mr.ZAdd("q1", ir.QueueScore(), string(raw))
		require.NoError(t, err)

		h, ok, err := f.claimRequestHandle(ctx, "q1", ir, string(raw), float64(ir.PublicRequest.ReqDeadline()))
		require.NoError(t, err)
		require.True(t, ok)
		ch := make(chan *api.InternalRequest, 1)
		require.True(t, f.dispatchWithClaim(ctx, ch, ir, h, nil))
		cid := claimKey("job", "tok")

		hook := &stage2jClaimFailHook{persistent: false}
		require.NoError(t, releaseUndeliveredClaimScript.Load(ctx, f.rdb).Err())
		f.rdb.AddHook(hook)
		f.Start(ctx)
		f.StopConsuming()
		f.RequestChannels()[0].OnUndelivered(<-ch)

		require.Eventually(t, func() bool {
			if !mr.Exists("q1") || mr.Exists("q1:claimed") {
				return false
			}
			_, inflight := f.inFlightDeliveryClaims.Load(ir.DeliveryToken)
			return !inflight
		}, time.Second, 5*time.Millisecond, "transient failure should recover via bounded retry without shutdown")
		assert.EqualValues(t, 2, hook.attempts.Load())
		_, held := f.claimTokens.Load(cid)
		assert.False(t, held)
		_, inflight := f.inFlightDeliveryClaims.Load(ir.DeliveryToken)
		assert.False(t, inflight)
	})

	t.Run("persistent_failure_lease_recovery", func(t *testing.T) {
		mr := miniredis.RunT(t)
		ctx := context.Background()
		cfg := SortedSetConfig{
			URL: "redis://" + mr.Addr(), PollIntervalMs: 50, BatchSize: 10,
			Queues: []SortedSetQueueConfig{{ID: "q1", QueueName: "q1", WorkerPoolID: "default", IGWBaseURL: "http://gw"}},
		}
		cfg.ApplyDefaults()
		f, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
		require.NoError(t, err)
		f.claimLeaseTTL = 2 * time.Second
		f.claimReclaimInterval = 100 * time.Millisecond
		defer f.Shutdown()

		ir := api.NewInternalRequest(
			api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok"},
			&api.RequestMessage{ID: "job", Created: time.Now().Unix(), Deadline: time.Now().Add(time.Hour).Unix()},
		)
		raw, err := json.Marshal(ir)
		require.NoError(t, err)
		_, err = mr.ZAdd("q1", ir.QueueScore(), string(raw))
		require.NoError(t, err)

		h, ok, err := f.claimRequestHandle(ctx, "q1", ir, string(raw), float64(ir.PublicRequest.ReqDeadline()))
		require.NoError(t, err)
		require.True(t, ok)
		ch := make(chan *api.InternalRequest, 1)
		require.True(t, f.dispatchWithClaim(ctx, ch, ir, h, nil))
		cid := claimKey("job", "tok")
		initial, err := mr.ZScore("q1:claims-idx", cid)
		require.NoError(t, err)

		hook := &stage2jClaimFailHook{persistent: true}
		f.rdb.AddHook(hook)
		f.Start(ctx)
		f.StopConsuming()
		f.RequestChannels()[0].OnUndelivered(<-ch)

		require.Eventually(t, func() bool {
			if hook.attempts.Load() < 2 {
				return false
			}
			_, inflight := f.inFlightDeliveryClaims.Load(ir.DeliveryToken)
			return !inflight
		}, time.Second, 5*time.Millisecond, "persistent failure should purge inFlightDeliveryClaims after retry exhaustion")
		_, held := f.claimTokens.Load(cid)
		assert.False(t, held, "abandoned claim handle must stop heartbeating")

		f.heartbeatClaims(ctx)
		current, _ := mr.ZScore("q1:claims-idx", cid)
		if mr.Exists("q1:claims-idx") && current != 0 {
			assert.Equal(t, initial, current, "heartbeat must not renew abandoned claim")
		}

		require.Eventually(t, func() bool {
			return mr.Exists("q1") && !mr.Exists("q1:claimed")
		}, 4*time.Second, 25*time.Millisecond, "reclaimExpiredClaims must redeliver after claimLeaseTTL")
		assert.EqualValues(t, 2, hook.attempts.Load())
	})
}

func TestUndeliveredClaim_LostReplyAfterCommitPurgesInFlight(t *testing.T) {
	mr := miniredis.RunT(t)
	ctx := context.Background()
	cfg := SortedSetConfig{
		URL: "redis://" + mr.Addr(), PollIntervalMs: 50, BatchSize: 10,
		Queues: []SortedSetQueueConfig{{ID: "q1", QueueName: "q1", WorkerPoolID: "default", IGWBaseURL: "http://gw"}},
	}
	cfg.ApplyDefaults()
	f, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
	require.NoError(t, err)
	defer f.Shutdown()
	f.rdb.AddHook(stage2jLostReplyHook{})

	for i := range 100 {
		ir := api.NewInternalRequest(
			api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok"},
			&api.RequestMessage{ID: fmt.Sprint(i), Created: time.Now().Unix(), Deadline: time.Now().Add(time.Hour).Unix()},
		)
		raw, merr := json.Marshal(ir)
		require.NoError(t, merr)
		_, zerr := mr.ZAdd("q1", ir.QueueScore(), string(raw))
		require.NoError(t, zerr)
		h, ok, cerr := f.claimRequestHandle(ctx, "q1", ir, string(raw), float64(ir.PublicRequest.ReqDeadline()))
		require.NoError(t, cerr)
		require.True(t, ok)
		ch := make(chan *api.InternalRequest, 1)
		require.True(t, f.dispatchWithClaim(ctx, ch, ir, h, nil))
		f.settleUndeliveredClaim(ctx, undeliveredItem{deliveryToken: ir.DeliveryToken})
	}
	f.heartbeatClaims(ctx)

	inflight := 0
	f.inFlightDeliveryClaims.Range(func(_, _ any) bool { inflight++; return true })
	held := 0
	f.claimTokens.Range(func(_, _ any) bool { held++; return true })
	members, err := mr.ZMembers("q1")
	require.NoError(t, err)
	assert.Len(t, members, 100)
	assert.Zero(t, held)
	assert.Zero(t, inflight, "lost replies after commit must not leave stale inFlightDeliveryClaims entries")
}

func TestUndeliveredClaim_PreShutdownBlockedReadRecoversPromptly(t *testing.T) {
	for _, tc := range []struct {
		name   string
		budget time.Duration
	}{
		{name: "short_250ms", budget: 250 * time.Millisecond},
		{name: "default_5s", budget: 5 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mr := miniredis.RunT(t)
			ctx := context.Background()
			cfg := SortedSetConfig{
				URL: "redis://" + mr.Addr() + "?max_retries=-1&read_timeout=10s", PollIntervalMs: 50, BatchSize: 10,
				Queues: []SortedSetQueueConfig{{ID: "q1", QueueName: "q1", WorkerPoolID: "default", IGWBaseURL: "http://gw"}},
			}
			cfg.ApplyDefaults()
			f, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
			require.NoError(t, err)
			f.claimLeaseTTL = 3 * time.Second
			f.claimReclaimInterval = 5 * time.Second
			defer f.Shutdown()

			ir := api.NewInternalRequest(
				api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok"},
				&api.RequestMessage{ID: "job", Created: time.Now().Unix(), Deadline: time.Now().Add(time.Hour).Unix()},
			)
			raw, err := json.Marshal(ir)
			require.NoError(t, err)
			_, err = mr.ZAdd("q1", ir.QueueScore(), string(raw))
			require.NoError(t, err)
			h, ok, err := f.claimRequestHandle(ctx, "q1", ir, string(raw), float64(ir.PublicRequest.ReqDeadline()))
			require.NoError(t, err)
			require.True(t, ok)
			ch := make(chan *api.InternalRequest, 1)
			require.True(t, f.dispatchWithClaim(ctx, ch, ir, h, nil))
			cid := claimKey("job", "tok")

			f.undeliveredShutdownBudget = tc.budget
			entered := make(chan struct{})
			unblock := make(chan struct{})
			var unblockOnce sync.Once
			defer unblockOnce.Do(func() { close(unblock) })
			var attempts atomic.Int64
			mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
				if strings.EqualFold(cmd, "evalsha") && len(args) > 0 && args[0] == releaseUndeliveredClaimScript.Hash() && attempts.Add(1) == 1 {
					close(entered)
					<-unblock
				}
				return false
			})

			f.Start(ctx)
			f.StopConsuming()
			f.RequestChannels()[0].OnUndelivered(<-ch)
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("early release did not enter server")
			}

			client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
			defer func() { _ = client.Close() }()
			require.NoError(t, client.Ping(ctx).Err())

			start := time.Now()
			f.Shutdown()
			elapsed := time.Since(start)
			unblockOnce.Do(func() { close(unblock) })

			_, inflight := f.inFlightDeliveryClaims.Load(ir.DeliveryToken)
			assert.Less(t, elapsed, 700*time.Millisecond)
			assert.EqualValues(t, 2, attempts.Load())
			assert.True(t, mr.Exists("q1"), "claim must return to pending before shutdown returns")
			assert.Empty(t, mr.HGet("q1:claim-owners", cid))
			assert.False(t, inflight)
		})
	}
}

func TestUndeliveredClaim_DuplicateBatchItemsPreserveInFlightOnCancel(t *testing.T) {
	mr := miniredis.RunT(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rdb := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	defer func() { _ = rdb.Close() }()
	f := &RedisSortedSetFlow{rdb: rdb}

	for token := uint64(1); token <= 1000; token++ {
		rec := &deliveryClaimRecord{claimID: "job", queueName: "q", token: "proof", handle: &claimHandle{token: "proof"}}
		f.deliveryClaims.Store(token, rec)
		item := undeliveredItem{deliveryToken: token}
		f.processUndeliveredClaimBatch(ctx, []undeliveredItem{item, item})
	}
	got := 0
	f.inFlightDeliveryClaims.Range(func(_, _ any) bool { got++; return true })
	assert.Equal(t, 1000, got)
}

func TestUndeliveredClaim_CustomUniversalClientShutdownRecovers(t *testing.T) {
	mr := miniredis.RunT(t)
	ctx := context.Background()
	cfg := SortedSetConfig{
		URL: "redis://" + mr.Addr(), PollIntervalMs: 50, BatchSize: 10,
		Queues: []SortedSetQueueConfig{{ID: "q1", QueueName: "q1", WorkerPoolID: "default", IGWBaseURL: "http://gw"}},
	}
	cfg.ApplyDefaults()
	f, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
	require.NoError(t, err)
	rawClient, ok := f.rdb.(*goredis.Client)
	require.True(t, ok)
	f.rdb = wrappedUniversalClient{Client: rawClient}

	ir := api.NewInternalRequest(
		api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok"},
		&api.RequestMessage{ID: "job-custom", Created: time.Now().Unix(), Deadline: time.Now().Add(time.Hour).Unix()},
	)
	raw, err := json.Marshal(ir)
	require.NoError(t, err)
	_, err = mr.ZAdd("q1", ir.QueueScore(), string(raw))
	require.NoError(t, err)

	h, claimed, err := f.claimRequestHandle(ctx, "q1", ir, string(raw), float64(ir.PublicRequest.ReqDeadline()))
	require.NoError(t, err)
	require.True(t, claimed)
	ch := make(chan *api.InternalRequest, 1)
	require.True(t, f.dispatchWithClaim(ctx, ch, ir, h, nil))
	<-ch

	val, loaded := f.deliveryClaims.LoadAndDelete(ir.DeliveryToken)
	require.True(t, loaded)
	f.inFlightDeliveryClaims.Store(ir.DeliveryToken, val)

	f.Shutdown()

	cid := claimKey("job-custom", "tok")
	_, inflight := f.inFlightDeliveryClaims.Load(ir.DeliveryToken)
	assert.True(t, mr.Exists("q1"), "shutdown without recovery client must not self-cancel claim recovery")
	assert.Empty(t, mr.HGet("q1:claim-owners", cid))
	assert.False(t, inflight)
}

func TestUndeliveredClaim_MultiRequestBlockedReadClearsQueue(t *testing.T) {
	mr := miniredis.RunT(t)
	ctx := context.Background()
	cfg := SortedSetConfig{
		URL: "redis://" + mr.Addr() + "?max_retries=-1&read_timeout=10s", PollIntervalMs: 50, BatchSize: 10,
		Queues: []SortedSetQueueConfig{{ID: "q1", QueueName: "q1", WorkerPoolID: "default", IGWBaseURL: "http://gw"}},
	}
	cfg.ApplyDefaults()
	f, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
	require.NoError(t, err)
	defer f.Shutdown()
	f.undeliveredShutdownBudget = 500 * time.Millisecond

	ch := make(chan *api.InternalRequest, 32)
	for i := range 32 {
		ir := api.NewInternalRequest(
			api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok"},
			&api.RequestMessage{ID: fmt.Sprint(i), Created: time.Now().Unix(), Deadline: time.Now().Add(time.Hour).Unix()},
		)
		raw, merr := json.Marshal(ir)
		require.NoError(t, merr)
		_, zerr := mr.ZAdd("q1", ir.QueueScore(), string(raw))
		require.NoError(t, zerr)
		h, ok, cerr := f.claimRequestHandle(ctx, "q1", ir, string(raw), float64(ir.PublicRequest.ReqDeadline()))
		require.NoError(t, cerr)
		require.True(t, ok)
		require.True(t, f.dispatchWithClaim(ctx, ch, ir, h, nil))
	}

	entered := make(chan struct{})
	block := make(chan struct{})
	var blockOnce sync.Once
	defer blockOnce.Do(func() { close(block) })
	var first atomic.Bool
	mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "evalsha") && len(args) > 0 && args[0] == releaseUndeliveredClaimScript.Hash() && first.CompareAndSwap(false, true) {
			close(entered)
			<-block
		}
		return false
	})

	f.Start(ctx)
	f.StopConsuming()
	enqueue := f.RequestChannels()[0].OnUndelivered
	enqueue(<-ch)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("first release did not block in server")
	}
	for len(ch) > 0 {
		enqueue(<-ch)
	}

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			f.Shutdown()
		}()
	}
	wg.Wait()
	blockOnce.Do(func() { close(block) })

	members, err := mr.ZMembers("q1")
	require.NoError(t, err)
	assert.Len(t, members, 32)
	assert.False(t, mr.Exists("q1:claimed"))
	assert.False(t, mr.Exists("q1:claims-idx"))
	assert.False(t, mr.Exists("q1:claim-owners"))
	for _, m := range []*sync.Map{&f.claimTokens, &f.inFlightDeliveryClaims, &f.deliveryClaims} {
		m.Range(func(k, _ any) bool {
			t.Errorf("unexpected remaining record %v", k)
			return false
		})
	}
	assert.Nil(t, f.shutdownOpsClient.Load())
	assert.True(t, f.claimWorkerAbort.Load())
	f.undeliveredMu.Lock()
	assert.Empty(t, f.claimQ)
	assert.Empty(t, f.releaseQ)
	f.undeliveredMu.Unlock()
}

func TestShutdown_ParkedRetryDropAndUndeliveredRecoveryCoexist(t *testing.T) {
	t.Run("all_claim_states_and_quota_release", func(t *testing.T) {
		mr := miniredis.RunT(t)
		ctx := context.Background()
		qCfg := SortedSetQueueConfig{ID: "q1", QueueName: "q1", ResultQueueName: "results", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
		cfg := SortedSetConfig{
			URL: "redis://" + mr.Addr(), PollIntervalMs: 50, BatchSize: 10,
			Queues: []SortedSetQueueConfig{qCfg},
		}
		cfg.ApplyDefaults()
		flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
		require.NoError(t, err)
		flow.claimLeaseTTL = -time.Minute
		flow.claimReclaimInterval = time.Minute

		slotRDB := goredis.NewClient(&goredis.Options{Addr: mr.Addr(), ContextTimeoutEnabled: true})
		t.Cleanup(func() { _ = slotRDB.Close() })
		store := NewQuotaStore(slotRDB, time.Minute)
		gate := &testQuotaStoreGate{store: store, key: "coexist-slot", limit: 4}

		now := time.Now()
		addReq := func(id, tok string, offset int64) (*api.InternalRequest, string) {
			ir := api.NewInternalRequest(
				api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: tok},
				&api.RequestMessage{ID: id, Created: now.Unix(), Deadline: now.Add(time.Hour).Unix() + offset},
			)
			raw, merr := json.Marshal(ir)
			require.NoError(t, merr)
			_, zerr := mr.ZAdd("q1", ir.QueueScore(), string(raw))
			require.NoError(t, zerr)
			return ir, string(raw)
		}

		irQueued, _ := addReq("r-parked-queued", "tok-q", 0)
		irMissing, _ := addReq("r-parked-missing", "tok-m", 1)
		irUndeliv, _ := addReq("r-undelivered", "tok-u", 2)

		ch := make(chan *api.InternalRequest, 3)
		flow.processMessagesWithConfig(ctx, ch, "q1", "q1", gate, logr.Discard(), qCfg)
		require.Len(t, ch, 3)
		msgQueued := <-ch
		msgMissing := <-ch
		msgUndeliv := <-ch

		irLive, rawLive := addReq("r-live-unparked", "tok-l", 3)
		_, ok, err := flow.claimRequestHandle(ctx, "q1", irLive, rawLive, float64(irLive.PublicRequest.ReqDeadline()))
		require.NoError(t, err)
		require.True(t, ok)

		flow.Start(ctx)
		flow.StopConsuming()

		// 1. r-parked-queued: parked through retryWorker (quota slot released, retryMember set).
		flow.RetryChannel() <- pipeline.RetryMessage{
			EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: msgQueued},
			BackoffDurationSeconds:   60,
		}
		require.Eventually(t, func() bool {
			return mr.Exists(flow.retryQueue())
		}, 2*time.Second, 5*time.Millisecond)
		queuedMembers, err := mr.ZMembers(flow.retryQueue())
		require.NoError(t, err)
		require.Len(t, queuedMembers, 1)

		// 2. r-parked-missing: parked directly via flushRetryBatch then removed from retryQueue.
		cidMissing := claimKey(irMissing.PublicRequest.ReqID(), irMissing.RequestToken)
		flow.flushRetryBatch(ctx, []pipeline.RetryMessage{{
			EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: msgMissing},
			BackoffDurationSeconds:   60,
		}})
		hv, loaded := flow.claimTokens.Load(cidMissing)
		require.True(t, loaded)
		missingMember := hv.(*claimHandle).retryMember
		require.NotEmpty(t, missingMember)
		removed, err := mr.ZRem(flow.retryQueue(), missingMember)
		require.NoError(t, err)
		require.True(t, removed)

		// 3. r-undelivered: returned via OnUndelivered.
		flow.RequestChannels()[0].OnUndelivered(msgUndeliv)

		flow.Shutdown()

		cidQueued := claimKey(irQueued.PublicRequest.ReqID(), irQueued.RequestToken)
		cidUndeliv := claimKey(irUndeliv.PublicRequest.ReqID(), irUndeliv.RequestToken)
		cidLive := claimKey(irLive.PublicRequest.ReqID(), irLive.RequestToken)

		assert.Empty(t, mr.HGet("q1:claimed", cidQueued))
		assert.Empty(t, mr.HGet("q1:claim-owners", cidQueued))
		assert.NotEmpty(t, mr.HGet("q1:claimed", cidMissing))
		assert.NotEmpty(t, mr.HGet("q1:claim-owners", cidMissing))
		assert.Empty(t, mr.HGet("q1:claimed", cidUndeliv))
		assert.Empty(t, mr.HGet("q1:claim-owners", cidUndeliv))
		assert.NotEmpty(t, mr.HGet("q1:claimed", cidLive))
		assert.NotEmpty(t, mr.HGet("q1:claim-owners", cidLive))

		retryAfter, err := mr.ZMembers(flow.retryQueue())
		require.NoError(t, err)
		assert.Equal(t, queuedMembers, retryAfter)

		pendingAfter, err := mr.ZMembers("q1")
		require.NoError(t, err)
		require.Len(t, pendingAfter, 1)
		assert.Contains(t, pendingAfter[0], "r-undelivered")

		// All 3 dispatched requests' quota slots must be released so all 4 slots can be acquired.
		verifyStore := NewQuotaStore(slotRDB, time.Minute)
		for range 4 {
			rel, acquired, qerr := verifyStore.AcquireSlot(ctx, "coexist-slot", 4)
			require.NoError(t, qerr)
			require.True(t, acquired)
			defer rel()
		}

		// Successor reclaimer must redeliver only r-parked-missing and r-live-unparked (no duplicate for r-parked-queued).
		next, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
		require.NoError(t, err)
		defer next.Shutdown()
		released, err := next.reclaimExpiredClaims(ctx)
		require.NoError(t, err)
		assert.Equal(t, 2, released)

		finalPending, err := mr.ZMembers("q1")
		require.NoError(t, err)
		assert.Len(t, finalPending, 3)
		for _, m := range finalPending {
			assert.NotContains(t, m, "r-parked-queued")
		}
	})

	t.Run("blocked_read_and_parked_retry_on_constrained_pool", func(t *testing.T) {
		mr := miniredis.RunT(t)
		ctx := context.Background()
		qCfg := SortedSetQueueConfig{ID: "q1", QueueName: "q1", ResultQueueName: "results", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
		cfg := SortedSetConfig{
			URL:            "redis://" + mr.Addr() + "?pool_size=1&max_active_conns=1&read_timeout=10s&pool_timeout=4s&max_retries=-1",
			PollIntervalMs: 50, BatchSize: 10,
			Queues: []SortedSetQueueConfig{qCfg},
		}
		cfg.ApplyDefaults()
		flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
		require.NoError(t, err)
		defer flow.Shutdown()
		flow.undeliveredShutdownBudget = 250 * time.Millisecond
		flow.claimLeaseTTL = 3 * time.Second
		flow.claimReclaimInterval = 5 * time.Second

		now := time.Now()
		ch := make(chan *api.InternalRequest, 2)
		for i, id := range []string{"r-retry", "r-blocked"} {
			ir := api.NewInternalRequest(
				api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok-" + id},
				&api.RequestMessage{ID: id, Created: now.Unix(), Deadline: now.Add(time.Hour).Unix() + int64(i)},
			)
			raw, merr := json.Marshal(ir)
			require.NoError(t, merr)
			_, zerr := mr.ZAdd("q1", ir.QueueScore(), string(raw))
			require.NoError(t, zerr)
			h, ok, cerr := flow.claimRequestHandle(ctx, "q1", ir, string(raw), float64(ir.PublicRequest.ReqDeadline()))
			require.NoError(t, cerr)
			require.True(t, ok)
			require.True(t, flow.dispatchWithClaim(ctx, ch, ir, h, nil))
		}
		msgRetry := <-ch
		msgBlocked := <-ch

		flow.Start(ctx)
		flow.StopConsuming()
		flow.RetryChannel() <- pipeline.RetryMessage{
			EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: msgRetry},
			BackoffDurationSeconds:   60,
		}
		require.Eventually(t, func() bool {
			return mr.Exists(flow.retryQueue())
		}, 2*time.Second, 5*time.Millisecond)

		entered := make(chan struct{})
		unblock := make(chan struct{})
		var unblockOnce sync.Once
		defer unblockOnce.Do(func() { close(unblock) })
		var first atomic.Bool
		mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
			if strings.EqualFold(cmd, "evalsha") && len(args) > 0 && args[0] == releaseUndeliveredClaimScript.Hash() && first.CompareAndSwap(false, true) {
				close(entered)
				<-unblock
			}
			return false
		})

		flow.RequestChannels()[0].OnUndelivered(msgBlocked)
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("blocked claim return did not enter server")
		}

		start := time.Now()
		flow.Shutdown()
		elapsed := time.Since(start)
		unblockOnce.Do(func() { close(unblock) })

		assert.Less(t, elapsed, 700*time.Millisecond)
		pending, err := mr.ZMembers("q1")
		require.NoError(t, err)
		require.Len(t, pending, 1)
		assert.Contains(t, pending[0], "r-blocked")
		retryMembers, err := mr.ZMembers(flow.retryQueue())
		require.NoError(t, err)
		require.Len(t, retryMembers, 1)
		assert.Contains(t, retryMembers[0], "r-retry")
		assert.False(t, mr.Exists("q1:claimed"))
		assert.False(t, mr.Exists("q1:claim-owners"))
		assert.False(t, mr.Exists("q1:claims-idx"))
		for _, m := range []*sync.Map{&flow.claimTokens, &flow.inFlightDeliveryClaims, &flow.deliveryClaims} {
			m.Range(func(k, _ any) bool {
				t.Errorf("unexpected remaining record %v", k)
				return false
			})
		}
		assert.Nil(t, flow.shutdownOpsClient.Load())
		assert.True(t, flow.claimWorkerAbort.Load())
		flow.undeliveredMu.Lock()
		assert.Empty(t, flow.claimQ)
		assert.Empty(t, flow.releaseQ)
		flow.undeliveredMu.Unlock()
	})
}

func runSharedPoolParkedDropSubtest(t *testing.T, urlQuery string, cluster bool) {
	t.Helper()
	mr := miniredis.RunT(t)
	ctx := context.Background()
	qCfg := SortedSetQueueConfig{ID: "q1", QueueName: "q1", ResultQueueName: "results", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
	cfg := SortedSetConfig{
		URL:            "redis://" + mr.Addr() + urlQuery,
		PollIntervalMs: 50, BatchSize: 10,
		Queues: []SortedSetQueueConfig{qCfg},
	}
	cfg.ApplyDefaults()
	flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
	require.NoError(t, err)
	if cluster {
		origRDB := flow.rdb
		_ = origRDB.Close()
		cc := goredis.NewClusterClient(&goredis.ClusterOptions{
			Addrs:                 []string{mr.Addr()},
			PoolSize:              1,
			MaxActiveConns:        1,
			PipelinePoolSize:      -1,
			ReadTimeout:           12 * time.Second,
			PoolTimeout:           300 * time.Millisecond,
			MaxRedirects:          -1,
			MaxRetries:            -1,
			ContextTimeoutEnabled: true,
			ClusterSlots: func(context.Context) ([]goredis.ClusterSlot, error) {
				return []goredis.ClusterSlot{{Start: 0, End: 16383, Nodes: []goredis.ClusterNode{{Addr: mr.Addr()}}}}, nil
			},
		})
		flow.rdb = cc
		flow.clusterKeys = true
		flow.retryQueueName = "{q1}:retry"
		require.True(t, sameHashSlot("{q1}:claim-owners", "{q1}:retry"))
	}
	defer flow.Shutdown()
	flow.undeliveredShutdownBudget = 250 * time.Millisecond
	flow.claimLeaseTTL = -time.Minute
	flow.claimReclaimInterval = time.Minute

	store := NewQuotaStore(flow.rdb, time.Minute)
	gate := &testQuotaStoreGate{store: store, key: "park-slot", limit: 2}
	require.True(t, flow.RegisterPreClaimPoolGate("default", gate))

	ir := api.NewInternalRequest(
		api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok"},
		&api.RequestMessage{ID: "park", Created: time.Now().Unix(), Deadline: time.Now().Add(time.Hour).Unix()},
	)
	raw, err := json.Marshal(ir)
	require.NoError(t, err)
	_, err = mr.ZAdd("q1", ir.QueueScore(), string(raw))
	require.NoError(t, err)

	ch := make(chan *api.InternalRequest, 1)
	flow.processMessagesWithConfig(ctx, ch, "q1", "q1", gate, logr.Discard(), qCfg)
	require.Len(t, ch, 1)
	msg := <-ch

	entered := make(chan struct{})
	unblock := make(chan struct{})
	var enteredOnce, unblockOnce sync.Once
	defer unblockOnce.Do(func() { close(unblock) })
	mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "eval") && len(args) > 2 && args[2] == "park-slot" && strings.Contains(args[0], "DECR") {
			enteredOnce.Do(func() { close(entered) })
			<-unblock
		}
		return false
	})

	flow.Start(ctx)
	flow.StopConsuming()
	flow.RetryChannel() <- pipeline.RetryMessage{
		EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: msg},
		BackoffDurationSeconds:   60,
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("quota DECR did not enter server")
	}

	start := time.Now()
	flow.Shutdown()
	elapsed := time.Since(start)
	unblockOnce.Do(func() { close(unblock) })

	keys := newClaimKeys("q1", cluster)
	cid := claimKey("park", "tok")
	assert.False(t, flow.claimWorkerAbort.Load(), "must recover without an aborted claim worker")
	assert.Less(t, elapsed, 1000*time.Millisecond)
	assert.True(t, mr.Exists(flow.retryQueue()), "retry must be persisted")
	assert.Empty(t, mr.HGet(keys.owners, cid), "parked claim owner must be dropped")
	assert.Empty(t, mr.HGet(keys.claimed, cid), "parked claim entry must be dropped")

	// Force claim index expiry if still present and confirm successor reclaim produces no duplicate.
	if mr.Exists(keys.owners) {
		_, err = mr.ZAdd(keys.idx, 1, cid)
		require.NoError(t, err)
	}
	next, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
	require.NoError(t, err)
	if cluster {
		_ = next.rdb.Close()
		next.rdb = goredis.NewClusterClient(&goredis.ClusterOptions{
			Addrs:        []string{mr.Addr()},
			MaxRedirects: -1,
			ClusterSlots: func(context.Context) ([]goredis.ClusterSlot, error) {
				return []goredis.ClusterSlot{{Start: 0, End: 16383, Nodes: []goredis.ClusterNode{{Addr: mr.Addr()}}}}, nil
			},
		})
		next.clusterKeys = true
		next.retryQueueName = "{q1}:retry"
	}
	defer next.Shutdown()

	released, err := next.reclaimExpiredClaims(ctx)
	require.NoError(t, err)
	assert.Zero(t, released, "queued retry must not be duplicated by successor reclaim")
	assert.False(t, mr.Exists("q1"), "pending queue must remain empty")
	assert.True(t, mr.Exists(flow.retryQueue()), "retry queue must still contain the parked retry")
}

func TestDropParkedClaims_SharedPoolStarvationStandaloneAndCluster(t *testing.T) {
	t.Run("standalone_max_active_2_shared_pipeline", func(t *testing.T) {
		runSharedPoolParkedDropSubtest(t, "?pool_size=1&max_active_conns=2&read_timeout=12s&pool_timeout=300ms&max_retries=-1&pipeline_pool_size=-1", false)
	})
	t.Run("standalone_max_active_neg1_shared_pipeline", func(t *testing.T) {
		runSharedPoolParkedDropSubtest(t, "?pool_size=1&max_active_conns=-1&read_timeout=12s&pool_timeout=300ms&max_retries=-1&pipeline_pool_size=-1", false)
	})
	t.Run("standalone_default_separate_pipeline_control", func(t *testing.T) {
		runSharedPoolParkedDropSubtest(t, "?pool_size=1&max_active_conns=2&read_timeout=12s&pool_timeout=300ms&max_retries=-1", false)
	})
	t.Run("cluster_shared_pipeline_same_slot_retry", func(t *testing.T) {
		runSharedPoolParkedDropSubtest(t, "?max_retries=-1", true)
	})
}

func TestShutdown_BoundedWithinPostDrainGraceAndPreservesParkedBound(t *testing.T) {
	t.Run("all_three_stalled_under_default_budgets", func(t *testing.T) {
		mr := miniredis.RunT(t)
		ctx := context.Background()
		qCfg := SortedSetQueueConfig{ID: "q1", QueueName: "q1", ResultQueueName: "results", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
		cfg := SortedSetConfig{
			URL:            "redis://" + mr.Addr() + "?read_timeout=30s&max_retries=-1",
			PollIntervalMs: 50, BatchSize: 10,
			Queues: []SortedSetQueueConfig{qCfg},
		}
		cfg.ApplyDefaults()
		flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
		require.NoError(t, err)
		defer flow.Shutdown()
		flow.claimLeaseTTL = 3 * time.Second
		flow.claimReclaimInterval = 5 * time.Second
		require.NoError(t, releaseUndeliveredClaimScript.Load(ctx, flow.rdb).Err())

		store := NewQuotaStore(flow.rdb, time.Minute)
		gate := &testQuotaStoreGate{store: store, key: "grace-slot", limit: 4}
		require.True(t, flow.RegisterPreClaimPoolGate("default", gate))

		now := time.Now()
		ch := make(chan *api.InternalRequest, 3)
		for i, id := range []string{"r-parked", "r-quota", "r-undelivered"} {
			ir := api.NewInternalRequest(
				api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok-" + id},
				&api.RequestMessage{ID: id, Created: now.Unix(), Deadline: now.Add(time.Hour).Unix() + int64(i)},
			)
			raw, merr := json.Marshal(ir)
			require.NoError(t, merr)
			_, zerr := mr.ZAdd("q1", ir.QueueScore(), string(raw))
			require.NoError(t, zerr)
		}
		flow.processMessagesWithConfig(ctx, ch, "q1", "q1", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
		require.Len(t, ch, 3)
		msgParked := <-ch
		msgQuota := <-ch
		<-ch // r-undelivered left in deliveryClaims

		flow.Start(ctx)
		flow.StopConsuming()
		flow.RetryChannel() <- pipeline.RetryMessage{
			EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: msgParked},
			BackoffDurationSeconds:   60,
		}
		require.Eventually(t, func() bool {
			return mr.Exists(flow.retryQueue())
		}, 2*time.Second, 5*time.Millisecond)

		decrEntered := make(chan struct{})
		unblock := make(chan struct{})
		var decrOnce, unblockOnce sync.Once
		var decrSeen, claimSeen, dropSeen atomic.Bool
		defer unblockOnce.Do(func() { close(unblock) })
		mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
			if strings.EqualFold(cmd, "eval") && len(args) > 2 && args[2] == "grace-slot" && strings.Contains(args[0], "DECR") {
				decrSeen.Store(true)
				decrOnce.Do(func() { close(decrEntered) })
				<-unblock
				return true
			} else if len(args) > 0 && ((strings.EqualFold(cmd, "evalsha") && args[0] == releaseUndeliveredClaimScript.Hash()) ||
				(strings.EqualFold(cmd, "eval") && strings.Contains(args[0], "local member = redis.call('HGET', KEYS[2], ARGV[1])"))) {
				claimSeen.Store(true)
				<-unblock
				return true
			} else if strings.EqualFold(cmd, "eval") && len(args) > 0 && strings.Contains(args[0], "ZSCORE") {
				dropSeen.Store(true)
				<-unblock
				return true
			}
			return false
		})

		flow.ResultChannel() <- api.NewHTTPResult(msgQuota.PublicRequest, msgQuota.InternalRouting, 200, []byte("{}"))
		select {
		case <-decrEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("quota DECR did not enter server")
		}

		start := time.Now()
		flow.Shutdown()
		elapsed := time.Since(start)
		unblockOnce.Do(func() { close(unblock) })

		assert.True(t, decrSeen.Load(), "quota DECR stall must have been exercised")
		assert.True(t, claimSeen.Load(), "undelivered claim release stall must have been exercised")
		assert.True(t, dropSeen.Load(), "parked retry drop stall must have been exercised")
		assert.GreaterOrEqual(t, elapsed, 5*time.Second)
		assert.Less(t, elapsed, 8500*time.Millisecond)
		assert.Nil(t, flow.shutdownOpsClient.Load())
		flow.shutdownOpsMu.Lock()
		assert.True(t, flow.shutdownOpsDone)
		assert.Nil(t, flow.shutdownOpsClose)
		flow.shutdownOpsMu.Unlock()
	})

	t.Run("parked_only_stalled_preserves_5s_bound_with_short_undelivered_budget", func(t *testing.T) {
		mr := miniredis.RunT(t)
		ctx := context.Background()
		qCfg := SortedSetQueueConfig{ID: "q1", QueueName: "q1", ResultQueueName: "results", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
		cfg := SortedSetConfig{
			URL:            "redis://" + mr.Addr() + "?read_timeout=30s&max_retries=-1",
			PollIntervalMs: 50, BatchSize: 10,
			Queues: []SortedSetQueueConfig{qCfg},
		}
		cfg.ApplyDefaults()
		flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
		require.NoError(t, err)
		defer flow.Shutdown()
		flow.undeliveredShutdownBudget = 250 * time.Millisecond
		flow.claimLeaseTTL = 3 * time.Second
		flow.claimReclaimInterval = 5 * time.Second

		ir := api.NewInternalRequest(
			api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok-p"},
			&api.RequestMessage{ID: "p-only", Created: time.Now().Unix(), Deadline: time.Now().Add(time.Hour).Unix()},
		)
		raw, err := json.Marshal(ir)
		require.NoError(t, err)
		_, err = mr.ZAdd("q1", ir.QueueScore(), string(raw))
		require.NoError(t, err)
		ch := make(chan *api.InternalRequest, 1)
		flow.processMessagesWithConfig(ctx, ch, "q1", "q1", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
		require.Len(t, ch, 1)
		flow.flushRetryBatch(ctx, []pipeline.RetryMessage{{
			EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: <-ch},
			BackoffDurationSeconds:   60,
		}})

		unblock := make(chan struct{})
		var unblockOnce sync.Once
		var dropAttempts atomic.Int64
		defer unblockOnce.Do(func() { close(unblock) })
		mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
			if strings.EqualFold(cmd, "eval") && len(args) > 0 && strings.Contains(args[0], "ZSCORE") {
				dropAttempts.Add(1)
				<-unblock
				return true
			}
			return false
		})

		start := time.Now()
		flow.Shutdown()
		elapsed := time.Since(start)

		cid := claimKey("p-only", "tok-p")
		assert.GreaterOrEqual(t, elapsed, 4500*time.Millisecond)
		assert.Less(t, elapsed, 6000*time.Millisecond)
		assert.EqualValues(t, 1, dropAttempts.Load())
		assert.NotEmpty(t, mr.HGet("q1:claim-owners", cid))
	})
}

type pipelineBarrierHook struct {
	match   func([]goredis.Cmder) bool
	onEnter func()
	waitCh  <-chan struct{}
	hit     atomic.Bool
	once    sync.Once
}

func (h *pipelineBarrierHook) DialHook(next goredis.DialHook) goredis.DialHook {
	return next
}

func (h *pipelineBarrierHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return next
}

func (h *pipelineBarrierHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []goredis.Cmder) error {
		if h.match == nil || h.match(cmds) {
			triggered := false
			h.once.Do(func() {
				triggered = true
				h.hit.Store(true)
			})
			if triggered {
				if h.onEnter != nil {
					h.onEnter()
				}
				if h.waitCh != nil {
					<-h.waitCh
				}
			}
		}
		return next(ctx, cmds)
	}
}

func isParkedDropPipeline(cmds []goredis.Cmder) bool {
	for _, cmd := range cmds {
		args := cmd.Args()
		if len(args) < 2 {
			continue
		}
		name, _ := args[0].(string)
		script, _ := args[1].(string)
		if strings.EqualFold(name, "eval") && strings.Contains(script, "ZSCORE") {
			return true
		}
	}
	return false
}

func newLateStarvationTestFlow(t *testing.T, mr *miniredis.Miniredis, cluster bool) (*RedisSortedSetFlow, SortedSetConfig) {
	t.Helper()
	qCfg := SortedSetQueueConfig{ID: "q1", QueueName: "q1", ResultQueueName: "results", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
	urlQuery := "?pool_size=1&max_active_conns=1&pipeline_pool_size=-1&pool_timeout=9s&read_timeout=30s&max_retries=-1"
	if cluster {
		urlQuery = "?max_retries=-1"
	}
	cfg := SortedSetConfig{
		URL:            "redis://" + mr.Addr() + urlQuery,
		PollIntervalMs: 50, BatchSize: 10,
		Queues: []SortedSetQueueConfig{qCfg},
	}
	cfg.ApplyDefaults()
	flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
	require.NoError(t, err)
	if cluster {
		_ = flow.rdb.Close()
		flow.rdb = goredis.NewClusterClient(&goredis.ClusterOptions{
			Addrs:                 []string{mr.Addr()},
			PoolSize:              1,
			MaxActiveConns:        1,
			PipelinePoolSize:      -1,
			PoolTimeout:           9 * time.Second,
			ReadTimeout:           30 * time.Second,
			MaxRedirects:          -1,
			MaxRetries:            -1,
			ContextTimeoutEnabled: true,
			ClusterSlots: func(context.Context) ([]goredis.ClusterSlot, error) {
				return []goredis.ClusterSlot{{Start: 0, End: 16383, Nodes: []goredis.ClusterNode{{Addr: mr.Addr()}}}}, nil
			},
		})
		flow.clusterKeys = true
		flow.retryQueueName = "{q1}:retry"
		require.True(t, sameHashSlot("{q1}:claim-owners", "{q1}:retry"))
	}
	t.Cleanup(flow.Shutdown)
	flow.claimLeaseTTL = -time.Minute
	flow.claimReclaimInterval = time.Minute
	return flow, cfg
}

func newLateStarvationSuccessorFlow(t *testing.T, mr *miniredis.Miniredis, cfg SortedSetConfig, cluster bool) *RedisSortedSetFlow {
	t.Helper()
	next, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
	require.NoError(t, err)
	if cluster {
		_ = next.rdb.Close()
		next.rdb = goredis.NewClusterClient(&goredis.ClusterOptions{
			Addrs:        []string{mr.Addr()},
			MaxRedirects: -1,
			ClusterSlots: func(context.Context) ([]goredis.ClusterSlot, error) {
				return []goredis.ClusterSlot{{Start: 0, End: 16383, Nodes: []goredis.ClusterNode{{Addr: mr.Addr()}}}}, nil
			},
		})
		next.clusterKeys = true
		next.retryQueueName = "{q1}:retry"
	}
	t.Cleanup(next.Shutdown)
	return next
}

func runLateCompetingReleaseSubtest(t *testing.T, cluster bool) {
	t.Helper()
	mr := miniredis.RunT(t)
	ctx := context.Background()
	flow, cfg := newLateStarvationTestFlow(t, mr, cluster)
	qCfg := cfg.Queues[0]

	now := time.Now()
	parkIR := api.NewInternalRequest(
		api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok"},
		&api.RequestMessage{ID: "park", Created: now.Unix(), Deadline: now.Add(time.Hour).Unix()},
	)
	parkRaw, err := json.Marshal(parkIR)
	require.NoError(t, err)
	_, err = mr.ZAdd("q1", parkIR.QueueScore(), string(parkRaw))
	require.NoError(t, err)
	parkCh := make(chan *api.InternalRequest, 1)
	flow.processMessagesWithConfig(ctx, parkCh, "q1", "q1", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
	require.Len(t, parkCh, 1)
	flow.flushRetryBatch(ctx, []pipeline.RetryMessage{{
		EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: <-parkCh},
		BackoffDurationSeconds:   60,
	}})

	store := NewQuotaStore(flow.rdb, time.Minute)
	gate := &testQuotaStoreGate{store: store, key: "late-slot", limit: 2}
	require.True(t, flow.RegisterPreClaimPoolGate("default", gate))

	quotaIR := api.NewInternalRequest(
		api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok-q"},
		&api.RequestMessage{ID: "r-quota", Created: now.Unix(), Deadline: now.Add(time.Hour).Unix() + 1},
	)
	quotaRaw, err := json.Marshal(quotaIR)
	require.NoError(t, err)
	_, err = mr.ZAdd("q1", quotaIR.QueueScore(), string(quotaRaw))
	require.NoError(t, err)
	quotaCh := make(chan *api.InternalRequest, 1)
	flow.processMessagesWithConfig(ctx, quotaCh, "q1", "q1", gate, logr.Discard(), qCfg)
	require.Len(t, quotaCh, 1)
	<-quotaCh // left in activeReleases and deliveryClaims while flow.rdb stays idle

	decrEntered := make(chan struct{})
	dropEntered := make(chan struct{})
	unblockDecr := make(chan struct{})
	var decrOnce, dropOnce, unblockOnce sync.Once
	defer unblockOnce.Do(func() { close(unblockDecr) })

	// Scheduling barrier if dropParkedClaims ever selects flow.rdb: wait until
	// the competing shutdown quota DECR has taken the sole socket. No error is injected.
	flow.rdb.AddHook(&pipelineBarrierHook{
		match:  isParkedDropPipeline,
		waitCh: decrEntered,
	})

	mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "eval") && len(args) > 2 && args[2] == "late-slot" && strings.Contains(args[0], "DECR") {
			decrOnce.Do(func() { close(decrEntered) })
			<-unblockDecr
			return false
		}
		if strings.EqualFold(cmd, "eval") && len(args) > 0 && strings.Contains(args[0], "ZSCORE") {
			dropOnce.Do(func() { close(dropEntered) })
			return false
		}
		return false
	})

	keys := newClaimKeys("q1", cluster)
	cid := claimKey("park", "tok")
	shutdownDone := make(chan time.Duration, 1)
	go func() {
		start := time.Now()
		flow.Shutdown()
		shutdownDone <- time.Since(start)
	}()

	select {
	case <-decrEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("competing shutdown quota DECR did not enter server")
	}
	select {
	case <-dropEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("parked drop EVAL did not enter server while DECR held the sole socket")
	}
	require.Eventually(t, func() bool {
		return mr.HGet(keys.owners, cid) == ""
	}, 2*time.Second, 5*time.Millisecond, "parked claim owner must drop while DECR is still blocked")

	unblockOnce.Do(func() { close(unblockDecr) })
	var elapsed time.Duration
	select {
	case elapsed = <-shutdownDone:
	case <-time.After(4 * time.Second):
		t.Fatal("Shutdown did not complete promptly after DECR unblocked")
	}

	assert.Less(t, elapsed, 2*time.Second)
	assert.False(t, flow.claimWorkerAbort.Load(), "must recover without an aborted claim worker")
	assert.Empty(t, mr.HGet(keys.owners, cid), "parked claim owner must be dropped")
	assert.Empty(t, mr.HGet(keys.claimed, cid), "parked claim entry must be dropped")
	assert.True(t, mr.Exists(flow.retryQueue()), "retry must remain queued")

	if mr.HGet(keys.owners, cid) != "" {
		_, err = mr.ZAdd(keys.idx, 1, cid)
		require.NoError(t, err)
	}
	next := newLateStarvationSuccessorFlow(t, mr, cfg, cluster)
	released, err := next.reclaimExpiredClaims(ctx)
	require.NoError(t, err)
	assert.Zero(t, released, "queued retry must not be duplicated by successor reclaim")
	if mr.Exists("q1") {
		pending, zerr := mr.ZMembers("q1")
		require.NoError(t, zerr)
		for _, m := range pending {
			assert.NotContains(t, m, "\"id\":\"park\"")
		}
	}
	assert.True(t, mr.Exists(flow.retryQueue()), "retry queue must still contain the parked retry")
}

func runLateExternalGetSubtest(t *testing.T, cluster bool) {
	t.Helper()
	mr := miniredis.RunT(t)
	ctx := context.Background()
	flow, cfg := newLateStarvationTestFlow(t, mr, cluster)
	qCfg := cfg.Queues[0]

	parkIR := api.NewInternalRequest(
		api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok"},
		&api.RequestMessage{ID: "park", Created: time.Now().Unix(), Deadline: time.Now().Add(time.Hour).Unix()},
	)
	parkRaw, err := json.Marshal(parkIR)
	require.NoError(t, err)
	_, err = mr.ZAdd("q1", parkIR.QueueScore(), string(parkRaw))
	require.NoError(t, err)
	parkCh := make(chan *api.InternalRequest, 1)
	flow.processMessagesWithConfig(ctx, parkCh, "q1", "q1", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
	require.Len(t, parkCh, 1)
	flow.flushRetryBatch(ctx, []pipeline.RetryMessage{{
		EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: <-parkCh},
		BackoffDurationSeconds:   60,
	}})

	holdKey := "hold"
	if cluster {
		holdKey = "{q1}:hold"
	}
	dropInHook := make(chan struct{})
	allowDropExec := make(chan struct{})
	holdEntered := make(chan struct{})
	unblockHold := make(chan struct{})
	holdDone := make(chan struct{})
	var holdStarted atomic.Bool
	var allowOnce, holdOnce, unblockOnce sync.Once
	defer func() {
		allowOnce.Do(func() { close(allowDropExec) })
		unblockOnce.Do(func() { close(unblockHold) })
		if holdStarted.Load() {
			<-holdDone
		}
	}()

	barrier := &pipelineBarrierHook{
		match:   isParkedDropPipeline,
		onEnter: func() { close(dropInHook) },
		waitCh:  allowDropExec,
	}
	flow.rdb.AddHook(barrier)

	mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "get") && len(args) > 0 && args[0] == holdKey {
			holdOnce.Do(func() { close(holdEntered) })
			<-unblockHold
			return true
		}
		return false
	})

	shutdownDone := make(chan time.Duration, 1)
	go func() {
		start := time.Now()
		flow.Shutdown()
		shutdownDone <- time.Since(start)
	}()

	select {
	case <-dropInHook:
	case <-time.After(2 * time.Second):
		t.Fatal("dropParkedClaims did not select flow.rdb before barrier")
	}

	holdStarted.Store(true)
	go func() {
		defer close(holdDone)
		_ = flow.rdb.Get(context.Background(), holdKey).Err()
	}()
	select {
	case <-holdEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("external GET did not acquire flow.rdb's sole socket")
	}

	allowOnce.Do(func() { close(allowDropExec) })

	var elapsed time.Duration
	select {
	case elapsed = <-shutdownDone:
	case <-time.After(4 * time.Second):
		t.Fatal("Shutdown did not finish via recovery while external GET held the sole socket")
	}

	keys := newClaimKeys("q1", cluster)
	cid := claimKey("park", "tok")
	assert.True(t, barrier.hit.Load(), "barrier hook must have run on flow.rdb")
	assert.Less(t, elapsed, 2*time.Second)
	assert.False(t, flow.claimWorkerAbort.Load(), "must recover without an aborted claim worker")
	assert.Empty(t, mr.HGet(keys.owners, cid), "parked claim owner must be dropped while GET is still blocked")
	assert.Empty(t, mr.HGet(keys.claimed, cid), "parked claim entry must be dropped while GET is still blocked")
	assert.False(t, mr.Exists("q1"), "pending queue must remain empty")
	assert.True(t, mr.Exists(flow.retryQueue()), "retry must remain queued")

	if mr.HGet(keys.owners, cid) != "" {
		_, err = mr.ZAdd(keys.idx, 1, cid)
		require.NoError(t, err)
	}
	next := newLateStarvationSuccessorFlow(t, mr, cfg, cluster)
	released, err := next.reclaimExpiredClaims(ctx)
	require.NoError(t, err)
	assert.Zero(t, released, "queued retry must not be duplicated by successor reclaim")
	assert.False(t, mr.Exists("q1"), "pending queue must remain empty after successor reclaim")
	assert.True(t, mr.Exists(flow.retryQueue()), "retry queue must still contain the parked retry")
}

func TestDropParkedClaims_LatePoolStarvationStandaloneAndCluster(t *testing.T) {
	t.Run("standalone_late_competing_release", func(t *testing.T) {
		runLateCompetingReleaseSubtest(t, false)
	})
	t.Run("cluster_late_competing_release", func(t *testing.T) {
		runLateCompetingReleaseSubtest(t, true)
	})
	t.Run("standalone_late_external_get", func(t *testing.T) {
		runLateExternalGetSubtest(t, false)
	})
	t.Run("cluster_late_external_get", func(t *testing.T) {
		runLateExternalGetSubtest(t, true)
	})
}

func runDedicatedPipelineSpilloverSubtest(t *testing.T, cluster bool, pipelinePoolSize int, disconnectPipePeer bool) {
	t.Helper()
	mr := miniredis.RunT(t)
	ctx := context.Background()
	qCfg := SortedSetQueueConfig{ID: "q1", QueueName: "q1", ResultQueueName: "results", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
	urlQuery := fmt.Sprintf("?pool_size=1&max_active_conns=1&pipeline_pool_size=%d&pool_timeout=9s&read_timeout=30s&max_retries=-1", pipelinePoolSize)
	if cluster {
		urlQuery = "?max_retries=-1"
	}
	cfg := SortedSetConfig{
		URL:            "redis://" + mr.Addr() + urlQuery,
		PollIntervalMs: 50, BatchSize: 10,
		Queues: []SortedSetQueueConfig{qCfg},
	}
	cfg.ApplyDefaults()
	flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
	require.NoError(t, err)
	if cluster {
		_ = flow.rdb.Close()
		flow.rdb = goredis.NewClusterClient(&goredis.ClusterOptions{
			Addrs:                 []string{mr.Addr()},
			PoolSize:              1,
			MaxActiveConns:        1,
			PipelinePoolSize:      pipelinePoolSize,
			PoolTimeout:           9 * time.Second,
			ReadTimeout:           30 * time.Second,
			MaxRedirects:          -1,
			MaxRetries:            -1,
			ContextTimeoutEnabled: true,
			ClusterSlots: func(context.Context) ([]goredis.ClusterSlot, error) {
				return []goredis.ClusterSlot{{Start: 0, End: 16383, Nodes: []goredis.ClusterNode{{Addr: mr.Addr()}}}}, nil
			},
		})
		flow.clusterKeys = true
		flow.retryQueueName = "{q1}:retry"
		require.True(t, sameHashSlot("{q1}:claim-owners", "{q1}:retry"))
	}
	t.Cleanup(flow.Shutdown)
	flow.claimLeaseTTL = -time.Minute
	flow.claimReclaimInterval = time.Minute

	parkIR := api.NewInternalRequest(
		api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok"},
		&api.RequestMessage{ID: "park", Created: time.Now().Unix(), Deadline: time.Now().Add(time.Hour).Unix()},
	)
	parkRaw, err := json.Marshal(parkIR)
	require.NoError(t, err)
	_, err = mr.ZAdd("q1", parkIR.QueueScore(), string(parkRaw))
	require.NoError(t, err)
	parkCh := make(chan *api.InternalRequest, 1)
	flow.processMessagesWithConfig(ctx, parkCh, "q1", "q1", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
	require.Len(t, parkCh, 1)
	flow.flushRetryBatch(ctx, []pipeline.RetryMessage{{
		EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: <-parkCh},
		BackoffDurationSeconds:   60,
	}})
	require.True(t, mr.Exists(flow.retryQueue()))

	numPipes := pipelinePoolSize
	if numPipes == 0 {
		numPipes = goredis.DefaultPipelinePoolSize
	}
	pipeHoldKey := "pipe-hold"
	mainHoldKey := "main-hold"
	if cluster {
		pipeHoldKey = "{q1}:pipe-hold"
		mainHoldKey = "{q1}:main-hold"
	}

	var pipeEnteredCount atomic.Int64
	allPipesEntered := make(chan struct{})
	unblockPipes := make(chan struct{})
	pipesDone := make(chan struct{})
	var pipesStarted, mainHoldStarted atomic.Bool
	mainHoldEntered := make(chan struct{})
	unblockMain := make(chan struct{})
	mainHoldDone := make(chan struct{})
	dropInHook := make(chan struct{})
	allowDropExec := make(chan struct{})
	var allPipesOnce, unblockPipesOnce, mainOnce, unblockMainOnce, allowOnce sync.Once
	defer func() {
		allowOnce.Do(func() { close(allowDropExec) })
		unblockPipesOnce.Do(func() { close(unblockPipes) })
		unblockMainOnce.Do(func() { close(unblockMain) })
		if pipesStarted.Load() {
			<-pipesDone
		}
		if mainHoldStarted.Load() {
			<-mainHoldDone
		}
	}()

	mr.Server().SetPreHook(func(peer *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "get") && len(args) > 0 {
			if args[0] == pipeHoldKey {
				if pipeEnteredCount.Add(1) == int64(numPipes) {
					allPipesOnce.Do(func() { close(allPipesEntered) })
				}
				<-unblockPipes
				if disconnectPipePeer {
					peer.Close()
					return true
				}
				return false
			}
			if args[0] == mainHoldKey {
				mainOnce.Do(func() { close(mainHoldEntered) })
				<-unblockMain
				return true
			}
		}
		return false
	})

	pipesStarted.Store(true)
	var pipeWg sync.WaitGroup
	pipeWg.Add(numPipes)
	for range numPipes {
		go func() {
			defer pipeWg.Done()
			pipe := flow.rdb.Pipeline()
			pipe.Get(context.Background(), pipeHoldKey)
			_, _ = pipe.Exec(context.Background())
		}()
	}
	go func() {
		pipeWg.Wait()
		close(pipesDone)
	}()

	select {
	case <-allPipesEntered:
	case <-time.After(2 * time.Second):
		t.Fatalf("expected all %d pipelined GETs to enter server", numPipes)
	}

	barrier := &pipelineBarrierHook{
		match:   isParkedDropPipeline,
		onEnter: func() { close(dropInHook) },
		waitCh:  allowDropExec,
	}
	flow.rdb.AddHook(barrier)

	shutdownDone := make(chan time.Duration, 1)
	go func() {
		start := time.Now()
		flow.Shutdown()
		shutdownDone <- time.Since(start)
	}()

	select {
	case <-dropInHook:
	case <-time.After(2 * time.Second):
		t.Fatal("dropParkedClaims did not select flow.rdb before barrier")
	}

	mainHoldStarted.Store(true)
	go func() {
		defer close(mainHoldDone)
		_ = flow.rdb.Get(context.Background(), mainHoldKey).Err()
	}()
	select {
	case <-mainHoldEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("external main GET did not acquire flow.rdb's sole main socket")
	}

	allowOnce.Do(func() { close(allowDropExec) })

	// Wait until the spilled parked drop is actively waiting on main-pool Get,
	// then immediately release (or disconnect) the unrelated dedicated pipeline
	// connection(s) before the watcher's 3rd 25ms poll while keeping main GET blocked.
	require.Eventually(t, func() bool {
		return flow.rdb.PoolStats().PendingRequests >= 1
	}, 2*time.Second, time.Millisecond, "spilled parked drop must block on main pool")
	unblockPipesOnce.Do(func() { close(unblockPipes) })
	select {
	case <-pipesDone:
	case <-time.After(2 * time.Second):
		t.Fatal("dedicated pipeline GETs did not finish after unblock")
	}

	var elapsed time.Duration
	select {
	case elapsed = <-shutdownDone:
	case <-time.After(4 * time.Second):
		t.Fatal("Shutdown did not finish via recovery while main GET remained blocked")
	}

	keys := newClaimKeys("q1", cluster)
	cid := claimKey("park", "tok")
	assert.True(t, barrier.hit.Load(), "barrier hook must have run on flow.rdb")
	assert.Less(t, elapsed, 2*time.Second)
	assert.False(t, flow.claimWorkerAbort.Load(), "must recover without an aborted claim worker")
	assert.Empty(t, mr.HGet(keys.owners, cid), "parked claim owner must be dropped while main GET is still blocked")
	assert.Empty(t, mr.HGet(keys.claimed, cid), "parked claim entry must be dropped while main GET is still blocked")
	assert.False(t, mr.Exists("q1"), "pending queue must remain empty")
	assert.True(t, mr.Exists(flow.retryQueue()), "retry must remain queued")

	if mr.HGet(keys.owners, cid) != "" {
		_, err = mr.ZAdd(keys.idx, 1, cid)
		require.NoError(t, err)
	}
	next := newLateStarvationSuccessorFlow(t, mr, cfg, cluster)
	released, err := next.reclaimExpiredClaims(ctx)
	require.NoError(t, err)
	assert.Zero(t, released, "queued retry must not be duplicated by successor reclaim")
	assert.False(t, mr.Exists("q1"), "pending queue must remain empty after successor reclaim")
	assert.True(t, mr.Exists(flow.retryQueue()), "retry queue must still contain the parked retry")
}

func TestDropParkedClaims_DedicatedPipelineSpilloverStandaloneAndCluster(t *testing.T) {
	t.Run("standalone_pipeline_pool_1_returned", func(t *testing.T) {
		runDedicatedPipelineSpilloverSubtest(t, false, 1, false)
	})
	t.Run("standalone_pipeline_pool_default_10_returned", func(t *testing.T) {
		runDedicatedPipelineSpilloverSubtest(t, false, 0, false)
	})
	t.Run("cluster_pipeline_pool_1_peer_disconnected", func(t *testing.T) {
		runDedicatedPipelineSpilloverSubtest(t, true, 1, true)
	})
}

func TestFlushRetryBatch_UnownedRetryClearsDeliveryClaimOnShutdown(t *testing.T) {
	setup := func(t *testing.T, id, reqTok string) (*miniredis.Miniredis, *RedisSortedSetFlow, *api.InternalRequest, string, *atomic.Int64) {
		t.Helper()
		mr := miniredis.RunT(t)
		ctx := context.Background()
		qCfg := SortedSetQueueConfig{ID: "q1", QueueName: "q1", ResultQueueName: "results", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
		cfg := SortedSetConfig{
			URL:            "redis://" + mr.Addr(),
			PollIntervalMs: 50, BatchSize: 10,
			Queues: []SortedSetQueueConfig{qCfg},
		}
		cfg.ApplyDefaults()
		flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
		require.NoError(t, err)
		t.Cleanup(flow.Shutdown)

		var parkEvals atomic.Int64
		mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
			if strings.EqualFold(cmd, "eval") && len(args) > 0 && strings.Contains(args[0], "ARGV[5]") {
				parkEvals.Add(1)
			}
			return false
		})

		ir := api.NewInternalRequest(
			api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: reqTok},
			&api.RequestMessage{ID: id, Created: time.Now().Unix(), Deadline: time.Now().Add(time.Hour).Unix()},
		)
		raw, err := json.Marshal(ir)
		require.NoError(t, err)
		_, err = mr.ZAdd("q1", ir.QueueScore(), string(raw))
		require.NoError(t, err)

		ch := make(chan *api.InternalRequest, 1)
		flow.processMessagesWithConfig(ctx, ch, "q1", "q1", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
		require.Len(t, ch, 1)
		msg := <-ch
		require.NotZero(t, msg.DeliveryToken)
		rec, loaded := flow.deliveryClaims.Load(msg.DeliveryToken)
		require.True(t, loaded)
		flow.inFlightDeliveryClaims.Store(msg.DeliveryToken, rec)
		_, inFlightLoaded := flow.inFlightDeliveryClaims.Load(msg.DeliveryToken)
		require.True(t, inFlightLoaded)
		parkEvals.Store(0)
		return mr, flow, msg, claimKey(id, reqTok), &parkEvals
	}

	t.Run("no_local_handle_clears_delivery_claim", func(t *testing.T) {
		mr, flow, msg, cid, parkEvals := setup(t, "r-unowned", "tok-u")
		flow.claimTokens.Delete(cid)
		mr.HSet("q1:claim-owners", cid, "successor-token")

		flow.flushRetryBatch(context.Background(), []pipeline.RetryMessage{{
			EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: msg},
			BackoffDurationSeconds:   60,
		}})

		assert.EqualValues(t, 0, parkEvals.Load(), "unowned retry must not execute parkRetryScript")
		assert.False(t, mr.Exists(flow.retryQueue()), "unowned retry must be dropped")
		_, inDelivery := flow.deliveryClaims.Load(msg.DeliveryToken)
		_, inFlight := flow.inFlightDeliveryClaims.Load(msg.DeliveryToken)
		assert.False(t, inDelivery, "deliveryClaims must be cleared for unowned retry")
		assert.False(t, inFlight, "inFlightDeliveryClaims must be cleared for unowned retry")

		flow.Shutdown()
		assert.False(t, mr.Exists("q1"), "shutdownUndelivered must not re-enqueue dropped retry to pending")
		assert.False(t, mr.Exists(flow.retryQueue()), "retry queue must remain empty")
		assert.Equal(t, "successor-token", mr.HGet("q1:claim-owners", cid))
	})

	t.Run("stale_token_refused_clears_delivery_claim", func(t *testing.T) {
		mr, flow, msg, cid, parkEvals := setup(t, "r-stolen", "tok-s")
		mr.HSet("q1:claim-owners", cid, "other-worker-token")

		flow.flushRetryBatch(context.Background(), []pipeline.RetryMessage{{
			EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: msg},
			BackoffDurationSeconds:   60,
		}})

		assert.EqualValues(t, 1, parkEvals.Load(), "stale-token retry must execute parkRetryScript once")
		assert.False(t, mr.Exists(flow.retryQueue()), "stale-token retry must be refused by parkRetryScript")
		_, hasHandle := flow.claimTokens.Load(cid)
		_, inDelivery := flow.deliveryClaims.Load(msg.DeliveryToken)
		_, inFlight := flow.inFlightDeliveryClaims.Load(msg.DeliveryToken)
		assert.False(t, hasHandle, "refused retry must drop stale local handle")
		assert.False(t, inDelivery, "deliveryClaims must be cleared for refused retry")
		assert.False(t, inFlight, "inFlightDeliveryClaims must be cleared for refused retry")

		flow.Shutdown()
		assert.False(t, mr.Exists("q1"), "shutdownUndelivered must not re-enqueue refused retry to pending")
		assert.False(t, mr.Exists(flow.retryQueue()), "retry queue must remain empty")
		assert.Equal(t, "other-worker-token", mr.HGet("q1:claim-owners", cid))
	})
}

func TestShutdown_SlowDrainStillDropsParkedClaims(t *testing.T) {
	newFlow := func(t *testing.T, mr *miniredis.Miniredis) (*RedisSortedSetFlow, SortedSetConfig) {
		t.Helper()
		qCfg := SortedSetQueueConfig{ID: "q1", QueueName: "q1", ResultQueueName: "results", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
		cfg := SortedSetConfig{
			URL:                    "redis://" + mr.Addr() + "?pool_size=1&max_active_conns=1&pipeline_pool_size=-1&pool_timeout=9s&read_timeout=15s&max_retries=-1",
			PollIntervalMs:         50,
			BatchSize:              10,
			ClaimLeaseTTLSeconds:   12,
			ClaimReclaimIntervalMs: 60000,
			Queues:                 []SortedSetQueueConfig{qCfg},
		}
		cfg.ApplyDefaults()
		flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
		require.NoError(t, err)
		t.Cleanup(flow.Shutdown)
		return flow, cfg
	}

	t.Run("slow_park_retry_eval_8_3s", func(t *testing.T) {
		t.Parallel()
		mr := miniredis.RunT(t)
		ctx := context.Background()
		flow, cfg := newFlow(t, mr)
		qCfg := cfg.Queues[0]

		ir := api.NewInternalRequest(
			api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok-p"},
			&api.RequestMessage{ID: "r-park", Created: time.Now().Unix(), Deadline: time.Now().Add(time.Hour).Unix()},
		)
		raw, err := json.Marshal(ir)
		require.NoError(t, err)
		_, err = mr.ZAdd("q1", ir.QueueScore(), string(raw))
		require.NoError(t, err)

		ch := make(chan *api.InternalRequest, 1)
		flow.processMessagesWithConfig(ctx, ch, "q1", "q1", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
		require.Len(t, ch, 1)
		msg := <-ch

		parkEntered := make(chan struct{})
		releasePark := make(chan struct{})
		var parkOnce, releaseOnce sync.Once
		var dropEvals atomic.Int64
		defer releaseOnce.Do(func() { close(releasePark) })

		mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
			if strings.EqualFold(cmd, "eval") && len(args) > 0 {
				if strings.Contains(args[0], "ARGV[5]") {
					parkOnce.Do(func() { close(parkEntered) })
					<-releasePark
					return false
				}
				if strings.Contains(args[0], "ZSCORE") {
					dropEvals.Add(1)
					return false
				}
			}
			return false
		})

		flow.Start(ctx)
		flow.StopConsuming()
		flow.RetryChannel() <- pipeline.RetryMessage{
			EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: msg},
			BackoffDurationSeconds:   60,
		}
		select {
		case <-parkEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("parkRetryScript EVAL did not enter server")
		}

		shutdownDone := make(chan time.Duration, 1)
		go func() {
			start := time.Now()
			flow.Shutdown()
			shutdownDone <- time.Since(start)
		}()
		time.Sleep(8300 * time.Millisecond)
		releaseOnce.Do(func() { close(releasePark) })

		var elapsed time.Duration
		select {
		case elapsed = <-shutdownDone:
		case <-time.After(4 * time.Second):
			t.Fatal("Shutdown did not finish after slow parkRetryScript settled")
		}
		shutdownEnd := time.Now()

		cid := claimKey("r-park", "tok-p")
		assert.EqualValues(t, 1, dropEvals.Load(), "parked drop EVAL must still run after slow drain")
		assert.GreaterOrEqual(t, elapsed, 8300*time.Millisecond)
		assert.Less(t, elapsed, 10*time.Second)
		assert.Empty(t, mr.HGet("q1:claim-owners", cid))
		assert.Empty(t, mr.HGet("q1:claimed", cid))
		assert.True(t, mr.Exists(flow.retryQueue()))
		assert.False(t, mr.Exists("q1"))

		// Wait past natural 12s lease expiry without mutating claim-index scores.
		if wait := time.Until(shutdownEnd.Add(13 * time.Second)); wait > 0 {
			time.Sleep(wait)
		}
		next, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
		require.NoError(t, err)
		t.Cleanup(next.Shutdown)
		released, err := next.reclaimExpiredClaims(ctx)
		require.NoError(t, err)
		assert.Zero(t, released, "successor reclaim must find zero expired parked claims after natural expiry")
		assert.False(t, mr.Exists("q1"))
		assert.True(t, mr.Exists(flow.retryQueue()))
	})

	t.Run("slow_result_srem_8_3s", func(t *testing.T) {
		t.Parallel()
		mr := miniredis.RunT(t)
		ctx := context.Background()
		flow, cfg := newFlow(t, mr)
		qCfg := cfg.Queues[0]

		now := time.Now()
		for i, item := range []struct{ id, tok string }{{"r-park", "tok-p"}, {"r-res", "tok-r"}} {
			ir := api.NewInternalRequest(
				api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: item.tok},
				&api.RequestMessage{ID: item.id, Created: now.Unix(), Deadline: now.Add(time.Hour).Unix() + int64(i)},
			)
			raw, merr := json.Marshal(ir)
			require.NoError(t, merr)
			_, zerr := mr.ZAdd("q1", ir.QueueScore(), string(raw))
			require.NoError(t, zerr)
		}
		ch := make(chan *api.InternalRequest, 2)
		flow.processMessagesWithConfig(ctx, ch, "q1", "q1", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
		require.Len(t, ch, 2)
		msgPark := <-ch
		msgRes := <-ch

		flow.Start(ctx)
		flow.StopConsuming()
		flow.RetryChannel() <- pipeline.RetryMessage{
			EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: msgPark},
			BackoffDurationSeconds:   60,
		}
		require.Eventually(t, func() bool {
			return mr.Exists(flow.retryQueue())
		}, 2*time.Second, 5*time.Millisecond)

		sremEntered := make(chan struct{})
		releaseSRem := make(chan struct{})
		var firstSRem atomic.Bool
		var sremOnce, releaseOnce sync.Once
		var dropEvals atomic.Int64
		defer releaseOnce.Do(func() { close(releaseSRem) })

		mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
			if strings.EqualFold(cmd, "srem") && firstSRem.CompareAndSwap(false, true) {
				sremOnce.Do(func() { close(sremEntered) })
				<-releaseSRem
				return false
			}
			if strings.EqualFold(cmd, "eval") && len(args) > 0 && strings.Contains(args[0], "ZSCORE") {
				dropEvals.Add(1)
				return false
			}
			return false
		})

		flow.ResultChannel() <- api.NewHTTPResult(msgRes.PublicRequest, msgRes.InternalRouting, 200, []byte("{}"))
		select {
		case <-sremEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("result cleanup SREM did not enter server")
		}

		shutdownDone := make(chan time.Duration, 1)
		go func() {
			start := time.Now()
			flow.Shutdown()
			shutdownDone <- time.Since(start)
		}()
		time.Sleep(8300 * time.Millisecond)
		releaseOnce.Do(func() { close(releaseSRem) })

		var elapsed time.Duration
		select {
		case elapsed = <-shutdownDone:
		case <-time.After(4 * time.Second):
			t.Fatal("Shutdown did not finish after slow result SREM settled")
		}
		shutdownEnd := time.Now()

		cidPark := claimKey("r-park", "tok-p")
		assert.EqualValues(t, 1, dropEvals.Load(), "parked drop EVAL must still run after slow result SREM")
		assert.GreaterOrEqual(t, elapsed, 8300*time.Millisecond)
		assert.Less(t, elapsed, 10*time.Second)
		assert.Empty(t, mr.HGet("q1:claim-owners", cidPark))
		assert.Empty(t, mr.HGet("q1:claimed", cidPark))
		assert.True(t, mr.Exists(flow.retryQueue()))
		assert.False(t, mr.Exists("q1"))

		// Wait past natural 12s lease expiry without mutating claim-index scores.
		if wait := time.Until(shutdownEnd.Add(13 * time.Second)); wait > 0 {
			time.Sleep(wait)
		}
		next, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
		require.NoError(t, err)
		t.Cleanup(next.Shutdown)
		released, err := next.reclaimExpiredClaims(ctx)
		require.NoError(t, err)
		assert.Zero(t, released, "successor reclaim must find zero expired parked claims after natural expiry")
		assert.False(t, mr.Exists("q1"))
		assert.True(t, mr.Exists(flow.retryQueue()))
	})

	t.Run("slow_park_retry_eval_8_9s_delayed_drop_clamped_under_10s", func(t *testing.T) {
		t.Parallel()
		mr := miniredis.RunT(t)
		ctx := context.Background()
		flow, cfg := newFlow(t, mr)
		qCfg := cfg.Queues[0]

		ir := api.NewInternalRequest(
			api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok-p"},
			&api.RequestMessage{ID: "r-park-late", Created: time.Now().Unix(), Deadline: time.Now().Add(time.Hour).Unix()},
		)
		raw, err := json.Marshal(ir)
		require.NoError(t, err)
		_, err = mr.ZAdd("q1", ir.QueueScore(), string(raw))
		require.NoError(t, err)

		ch := make(chan *api.InternalRequest, 1)
		flow.processMessagesWithConfig(ctx, ch, "q1", "q1", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
		require.Len(t, ch, 1)
		msg := <-ch

		parkEntered := make(chan struct{})
		releasePark := make(chan struct{})
		unblockDrop := make(chan struct{})
		var parkOnce, releaseOnce, unblockDropOnce sync.Once
		var dropEvals atomic.Int64
		defer releaseOnce.Do(func() { close(releasePark) })
		defer unblockDropOnce.Do(func() { close(unblockDrop) })

		mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
			if strings.EqualFold(cmd, "eval") && len(args) > 0 {
				if strings.Contains(args[0], "ARGV[5]") {
					parkOnce.Do(func() { close(parkEntered) })
					<-releasePark
					return false
				}
				if strings.Contains(args[0], "ZSCORE") {
					dropEvals.Add(1)
					timer := time.NewTimer(1350 * time.Millisecond)
					defer timer.Stop()
					select {
					case <-timer.C:
						return false
					case <-unblockDrop:
						return true
					}
				}
			}
			return false
		})

		flow.Start(ctx)
		flow.StopConsuming()
		flow.RetryChannel() <- pipeline.RetryMessage{
			EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: msg},
			BackoffDurationSeconds:   60,
		}
		select {
		case <-parkEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("parkRetryScript EVAL did not enter server")
		}

		shutdownDone := make(chan time.Duration, 1)
		go func() {
			start := time.Now()
			flow.Shutdown()
			shutdownDone <- time.Since(start)
		}()
		time.Sleep(8900 * time.Millisecond)
		releaseOnce.Do(func() { close(releasePark) })

		var elapsed time.Duration
		select {
		case elapsed = <-shutdownDone:
		case <-time.After(3 * time.Second):
			t.Fatal("Shutdown exceeded outer grace clamp on 8.9s slow park + 1.35s delayed drop")
		}
		assert.EqualValues(t, 1, dropEvals.Load())
		assert.GreaterOrEqual(t, elapsed, 8900*time.Millisecond)
		assert.LessOrEqual(t, elapsed, 9800*time.Millisecond)
	})

	t.Run("slow_result_srem_8_9s_delayed_drop_clamped_under_10s", func(t *testing.T) {
		t.Parallel()
		mr := miniredis.RunT(t)
		ctx := context.Background()
		flow, cfg := newFlow(t, mr)
		qCfg := cfg.Queues[0]

		now := time.Now()
		for i, item := range []struct{ id, tok string }{{"r-park-late", "tok-p"}, {"r-res-late", "tok-r"}} {
			ir := api.NewInternalRequest(
				api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: item.tok},
				&api.RequestMessage{ID: item.id, Created: now.Unix(), Deadline: now.Add(time.Hour).Unix() + int64(i)},
			)
			raw, merr := json.Marshal(ir)
			require.NoError(t, merr)
			_, zerr := mr.ZAdd("q1", ir.QueueScore(), string(raw))
			require.NoError(t, zerr)
		}
		ch := make(chan *api.InternalRequest, 2)
		flow.processMessagesWithConfig(ctx, ch, "q1", "q1", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
		require.Len(t, ch, 2)
		msgPark := <-ch
		msgRes := <-ch

		flow.Start(ctx)
		flow.StopConsuming()
		flow.RetryChannel() <- pipeline.RetryMessage{
			EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: msgPark},
			BackoffDurationSeconds:   60,
		}
		require.Eventually(t, func() bool {
			return mr.Exists(flow.retryQueue())
		}, 2*time.Second, 5*time.Millisecond)

		sremEntered := make(chan struct{})
		releaseSRem := make(chan struct{})
		unblockDrop := make(chan struct{})
		var firstSRem atomic.Bool
		var sremOnce, releaseOnce, unblockDropOnce sync.Once
		var dropEvals atomic.Int64
		defer releaseOnce.Do(func() { close(releaseSRem) })
		defer unblockDropOnce.Do(func() { close(unblockDrop) })

		mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
			if strings.EqualFold(cmd, "srem") && firstSRem.CompareAndSwap(false, true) {
				sremOnce.Do(func() { close(sremEntered) })
				<-releaseSRem
				return false
			}
			if strings.EqualFold(cmd, "eval") && len(args) > 0 && strings.Contains(args[0], "ZSCORE") {
				dropEvals.Add(1)
				timer := time.NewTimer(1350 * time.Millisecond)
				defer timer.Stop()
				select {
				case <-timer.C:
					return false
				case <-unblockDrop:
					return true
				}
			}
			return false
		})

		flow.ResultChannel() <- api.NewHTTPResult(msgRes.PublicRequest, msgRes.InternalRouting, 200, []byte("{}"))
		select {
		case <-sremEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("result cleanup SREM did not enter server")
		}

		shutdownDone := make(chan time.Duration, 1)
		go func() {
			start := time.Now()
			flow.Shutdown()
			shutdownDone <- time.Since(start)
		}()
		time.Sleep(8900 * time.Millisecond)
		releaseOnce.Do(func() { close(releaseSRem) })

		var elapsed time.Duration
		select {
		case elapsed = <-shutdownDone:
		case <-time.After(3 * time.Second):
			t.Fatal("Shutdown exceeded outer grace clamp on 8.9s slow SREM + 1.35s delayed drop")
		}
		assert.EqualValues(t, 1, dropEvals.Load())
		assert.GreaterOrEqual(t, elapsed, 8900*time.Millisecond)
		assert.LessOrEqual(t, elapsed, 9800*time.Millisecond)
	})
}

func TestShutdown_PostAckClearsGenerationsOnCancelledWorkerContext(t *testing.T) {
	for _, tc := range []struct {
		name         string
		cluster      bool
		resultQueue  string
		wantSameSlot bool
	}{
		{name: "standalone", cluster: false, resultQueue: "results"},
		{name: "cluster_same_slot", cluster: true, resultQueue: "{q1}:results", wantSameSlot: true},
		{name: "cluster_cross_slot", cluster: true, resultQueue: "results", wantSameSlot: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mr := miniredis.RunT(t)
			ctx := context.Background()
			qCfg := SortedSetQueueConfig{ID: "q1", QueueName: "q1", ResultQueueName: tc.resultQueue, WorkerPoolID: "default", IGWBaseURL: "http://gw"}
			urlQuery := "?pool_size=1&max_active_conns=1&pipeline_pool_size=-1&pool_timeout=9s&read_timeout=15s&max_retries=-1"
			if tc.cluster {
				urlQuery = "?max_retries=-1"
			}
			cfg := SortedSetConfig{
				URL:             "redis://" + mr.Addr() + urlQuery,
				ResultQueueName: tc.resultQueue,
				PollIntervalMs:  50,
				BatchSize:       10,
				Queues:          []SortedSetQueueConfig{qCfg},
			}
			cfg.ApplyDefaults()
			flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
			require.NoError(t, err)
			if tc.cluster {
				_ = flow.rdb.Close()
				flow.rdb = goredis.NewClusterClient(&goredis.ClusterOptions{
					Addrs:                 []string{mr.Addr()},
					PoolSize:              1,
					MaxActiveConns:        1,
					PipelinePoolSize:      -1,
					PoolTimeout:           9 * time.Second,
					ReadTimeout:           15 * time.Second,
					MaxRedirects:          -1,
					MaxRetries:            -1,
					ContextTimeoutEnabled: true,
					ClusterSlots: func(context.Context) ([]goredis.ClusterSlot, error) {
						return []goredis.ClusterSlot{{Start: 0, End: 16383, Nodes: []goredis.ClusterNode{{Addr: mr.Addr()}}}}, nil
					},
				})
				flow.clusterKeys = true
				require.Equal(t, tc.wantSameSlot, sameHashSlot(newClaimKeys("q1", true).owners, tc.resultQueue))
			}
			t.Cleanup(flow.Shutdown)
			flow.undeliveredShutdownBudget = 250 * time.Millisecond

			store := NewQuotaStore(flow.rdb, time.Minute)
			gate := &testQuotaStoreGate{store: store, key: "post-ack-slot", limit: 2}
			require.True(t, flow.RegisterPreClaimPoolGate("default", gate))

			ir := api.NewInternalRequest(
				api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok"},
				&api.RequestMessage{ID: "r-ack", Created: time.Now().Unix(), Deadline: time.Now().Add(time.Hour).Unix()},
			)
			raw, err := json.Marshal(ir)
			require.NoError(t, err)
			_, err = mr.ZAdd("q1", ir.QueueScore(), string(raw))
			require.NoError(t, err)

			ch := make(chan *api.InternalRequest, 1)
			flow.processMessagesWithConfig(ctx, ch, "q1", "q1", gate, logr.Discard(), qCfg)
			require.Len(t, ch, 1)
			msg := <-ch

			genKey := api.RequestGenerationsKey("r-ack")
			cancelledGenKey := api.RequestCancelledGenerationsKey("r-ack")
			activeKey := api.RequestActiveTokenKey("r-ack")
			cancelKey := api.RequestCancellationKey("r-ack")
			_, err = mr.SAdd(genKey, "tok", "later")
			require.NoError(t, err)
			_, err = mr.SAdd(cancelledGenKey, "tok", "later")
			require.NoError(t, err)
			require.NoError(t, mr.Set(activeKey, "later"))
			require.NoError(t, mr.Set(cancelKey, "tok"))

			decrEntered := make(chan struct{})
			unblockDecr := make(chan struct{})
			var decrOnce, unblockOnce sync.Once
			var sremCount atomic.Int64
			defer unblockOnce.Do(func() { close(unblockDecr) })

			mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
				if strings.EqualFold(cmd, "eval") && len(args) > 2 && args[2] == "post-ack-slot" && strings.Contains(args[0], "DECR") {
					decrOnce.Do(func() { close(decrEntered) })
					<-unblockDecr
					return true
				}
				if strings.EqualFold(cmd, "srem") && len(args) > 0 && (args[0] == genKey || args[0] == cancelledGenKey) {
					sremCount.Add(1)
					return false
				}
				return false
			})

			flow.Start(ctx)
			flow.StopConsuming()
			flow.ResultChannel() <- api.NewHTTPResult(msg.PublicRequest, msg.InternalRouting, 200, []byte("{}"))
			select {
			case <-decrEntered:
			case <-time.After(2 * time.Second):
				t.Fatal("quota DECR did not enter server")
			}

			flow.Shutdown()

			keys := newClaimKeys("q1", tc.cluster)
			cid := claimKey("r-ack", "tok")
			results, err := mr.List(tc.resultQueue)
			require.NoError(t, err)
			assert.Len(t, results, 1)
			assert.Empty(t, mr.HGet(keys.owners, cid))
			assert.Empty(t, mr.HGet(keys.claimed, cid))
			assert.EqualValues(t, 2, sremCount.Load(), "both generation-set SREMs must run after ack")

			genMembers, err := mr.Members(genKey)
			require.NoError(t, err)
			assert.Equal(t, []string{"later"}, genMembers)
			cancelledMembers, err := mr.Members(cancelledGenKey)
			require.NoError(t, err)
			assert.Equal(t, []string{"later"}, cancelledMembers)
			activeVal, err := mr.Get(activeKey)
			require.NoError(t, err)
			assert.Equal(t, "later", activeVal)
			assert.False(t, mr.Exists(cancelKey), "old cancellation marker tok must be deleted")
		})
	}
}

type cleanupFuncHook struct {
	process func(ctx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error
}

func (h *cleanupFuncHook) DialHook(next goredis.DialHook) goredis.DialHook { return next }
func (h *cleanupFuncHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		return h.process(ctx, cmd, next)
	}
}
func (h *cleanupFuncHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}

func TestCleanupResultStateAfterAck(t *testing.T) {
	newUnitFlow := func(t *testing.T, id string) (*miniredis.Miniredis, *RedisSortedSetFlow, api.ResultMessage) {
		t.Helper()
		mr := miniredis.RunT(t)
		qCfg := SortedSetQueueConfig{ID: "q1", QueueName: "q1", ResultQueueName: "results", WorkerPoolID: "default", IGWBaseURL: "http://gw"}
		cfg := SortedSetConfig{
			URL:            "redis://" + mr.Addr(),
			PollIntervalMs: 50,
			BatchSize:      10,
			Queues:         []SortedSetQueueConfig{qCfg},
		}
		cfg.ApplyDefaults()
		flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
		require.NoError(t, err)
		t.Cleanup(flow.Shutdown)

		_, err = mr.SAdd(api.RequestGenerationsKey(id), "tok", "later")
		require.NoError(t, err)
		_, err = mr.SAdd(api.RequestCancelledGenerationsKey(id), "tok", "later")
		require.NoError(t, err)
		require.NoError(t, mr.Set(api.RequestActiveTokenKey(id), "later"))
		require.NoError(t, mr.Set(api.RequestCancellationKey(id), "tok"))

		res := api.NewHTTPResult(
			&api.RequestMessage{ID: id, Created: time.Now().Unix(), Deadline: time.Now().Add(time.Hour).Unix()},
			api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok"},
			200,
			[]byte("{}"),
		)
		return mr, flow, res
	}

	t.Run("mid_call_context_canceled_retries_once_bounded", func(t *testing.T) {
		mr, flow, res := newUnitFlow(t, "u-mid-cancel")
		opsCli, isolated := flow.ensureShutdownOpsClient()
		require.True(t, isolated)

		ctx, cancel := context.WithCancel(context.Background())
		var calls atomic.Int64
		var sawBoundedDeadline atomic.Bool
		opsCli.AddHook(&cleanupFuncHook{
			process: func(callCtx context.Context, cmd goredis.Cmder, next goredis.ProcessHook) error {
				if strings.EqualFold(cmd.Name(), "evalsha") || strings.EqualFold(cmd.Name(), "eval") {
					if calls.Add(1) == 1 {
						cancel()
						return fmt.Errorf("wrapped: %w", context.Canceled)
					}
					if dl, ok := callCtx.Deadline(); ok && time.Until(dl) > 0 && time.Until(dl) <= shutdownPostAckCleanupTimeout {
						sawBoundedDeadline.Store(true)
					}
				}
				return next(callCtx, cmd)
			},
		})

		err := flow.cleanupResultStateAfterAck(ctx, res)
		require.NoError(t, err)
		assert.GreaterOrEqual(t, calls.Load(), int64(2))
		assert.True(t, sawBoundedDeadline.Load(), "retried cleanup must use a live bounded deadline")
		genMembers, merr := mr.Members(api.RequestGenerationsKey("u-mid-cancel"))
		require.NoError(t, merr)
		assert.Equal(t, []string{"later"}, genMembers)
		cancelledMembers, merr := mr.Members(api.RequestCancelledGenerationsKey("u-mid-cancel"))
		require.NoError(t, merr)
		assert.Equal(t, []string{"later"}, cancelledMembers)
		assert.False(t, mr.Exists(api.RequestCancellationKey("u-mid-cancel")))
	})

	t.Run("non_canceled_redis_error_zero_retries", func(t *testing.T) {
		_, flow, res := newUnitFlow(t, "u-wrongtype")
		opsCli, isolated := flow.ensureShutdownOpsClient()
		require.True(t, isolated)

		ctx, cancel := context.WithCancel(context.Background())
		var calls atomic.Int64
		opsCli.AddHook(&cleanupFuncHook{
			process: func(_ context.Context, cmd goredis.Cmder, _ goredis.ProcessHook) error {
				if strings.EqualFold(cmd.Name(), "evalsha") || strings.EqualFold(cmd.Name(), "eval") {
					calls.Add(1)
					cancel()
					return errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
				}
				return nil
			},
		})

		err := flow.cleanupResultStateAfterAck(ctx, res)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "WRONGTYPE")
		assert.EqualValues(t, 1, calls.Load())
	})

	t.Run("no_shutdown_ops_client_zero_retries", func(t *testing.T) {
		_, flow, res := newUnitFlow(t, "u-no-ops")
		assert.Nil(t, flow.shutdownOpsClient.Load())

		// Pre-canceled context without isolated shutdown client must not detach.
		preCanceled, preCancel := context.WithCancel(context.Background())
		preCancel()
		err := flow.cleanupResultStateAfterAck(preCanceled, res)
		require.ErrorIs(t, err, context.Canceled)

		// Mid-call cancellation without isolated shutdown client must not retry.
		midCtx, midCancel := context.WithCancel(context.Background())
		var calls atomic.Int64
		flow.rdb.AddHook(&cleanupFuncHook{
			process: func(_ context.Context, cmd goredis.Cmder, _ goredis.ProcessHook) error {
				if strings.EqualFold(cmd.Name(), "evalsha") || strings.EqualFold(cmd.Name(), "eval") {
					calls.Add(1)
					midCancel()
					return context.Canceled
				}
				return nil
			},
		})
		err = flow.cleanupResultStateAfterAck(midCtx, res)
		require.ErrorIs(t, err, context.Canceled)
		assert.EqualValues(t, 1, calls.Load())
	})
}

func TestShutdown_BatchPostAckPrioritizesAcksUnderSharedDeadline(t *testing.T) {
	newBatchFlow := func(t *testing.T, mr *miniredis.Miniredis, cluster bool, resultQueue string) (*RedisSortedSetFlow, SortedSetQueueConfig) {
		t.Helper()
		qCfg := SortedSetQueueConfig{ID: "q1", QueueName: "q1", ResultQueueName: resultQueue, WorkerPoolID: "default", IGWBaseURL: "http://gw"}
		urlQuery := "?pool_size=1&max_active_conns=1&pipeline_pool_size=-1&pool_timeout=9s&read_timeout=15s&max_retries=-1"
		if cluster {
			urlQuery = "?max_retries=-1"
		}
		cfg := SortedSetConfig{
			URL:             "redis://" + mr.Addr() + urlQuery,
			ResultQueueName: resultQueue,
			PollIntervalMs:  50,
			BatchSize:       16,
			Queues:          []SortedSetQueueConfig{qCfg},
		}
		cfg.ApplyDefaults()
		flow, err := NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, nil)
		require.NoError(t, err)
		if cluster {
			_ = flow.rdb.Close()
			flow.rdb = goredis.NewClusterClient(&goredis.ClusterOptions{
				Addrs:                 []string{mr.Addr()},
				PoolSize:              1,
				MaxActiveConns:        1,
				PipelinePoolSize:      -1,
				PoolTimeout:           9 * time.Second,
				ReadTimeout:           15 * time.Second,
				MaxRedirects:          -1,
				MaxRetries:            -1,
				ContextTimeoutEnabled: true,
				ClusterSlots: func(context.Context) ([]goredis.ClusterSlot, error) {
					return []goredis.ClusterSlot{{Start: 0, End: 16383, Nodes: []goredis.ClusterNode{{Addr: mr.Addr()}}}}, nil
				},
			})
			flow.clusterKeys = true
			require.True(t, sameHashSlot(newClaimKeys("q1", true).owners, resultQueue))
		}
		t.Cleanup(flow.Shutdown)
		return flow, qCfg
	}

	seedGenSets := func(t *testing.T, mr *miniredis.Miniredis, id string) {
		t.Helper()
		_, err := mr.SAdd(api.RequestGenerationsKey(id), "tok", "later")
		require.NoError(t, err)
		_, err = mr.SAdd(api.RequestCancelledGenerationsKey(id), "tok", "later")
		require.NoError(t, err)
		require.NoError(t, mr.Set(api.RequestActiveTokenKey(id), "later"))
		require.NoError(t, mr.Set(api.RequestCancellationKey(id), "tok"))
	}

	runSlowBatch := func(t *testing.T, cluster bool, resultQueue string) {
		t.Parallel()
		mr := miniredis.RunT(t)
		ctx := context.Background()
		flow, qCfg := newBatchFlow(t, mr, cluster, resultQueue)

		store := NewQuotaStore(flow.rdb, time.Minute)
		gate := &testQuotaStoreGate{store: store, key: "batch-slow-slot", limit: 16}

		now := time.Now()
		allIDs := make([]string, 0, 8)
		allIDs = append(allIDs, "lead")
		for i := range 7 {
			allIDs = append(allIDs, fmt.Sprintf("b-%d", i))
		}
		addReq := func(i int, id string) {
			ir := api.NewInternalRequest(
				api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok"},
				&api.RequestMessage{ID: id, Created: now.Unix(), Deadline: now.Add(time.Hour).Unix() + int64(i)},
			)
			raw, err := json.Marshal(ir)
			require.NoError(t, err)
			_, err = mr.ZAdd("q1", ir.QueueScore(), string(raw))
			require.NoError(t, err)
		}
		// Seed lead + b-0..b-5 first and claim them ungated so openCh never blocks
		// and only b-6 acquires a quota-store release.
		for i := range 7 {
			addReq(i, allIDs[i])
		}
		openCh := make(chan *api.InternalRequest, 7)
		flow.processMessagesWithConfig(ctx, openCh, "q1", "q1", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
		require.Len(t, openCh, 7)
		var leadMsg *api.InternalRequest
		queued := make([]*api.InternalRequest, 0, 7)
		for len(openCh) > 0 {
			m := <-openCh
			if m.PublicRequest.ReqID() == "lead" {
				leadMsg = m
			} else {
				queued = append(queued, m)
			}
		}
		require.NotNil(t, leadMsg)
		// Register the quota-store pool gate only before claiming b-6.
		require.True(t, flow.RegisterPreClaimPoolGate("default", gate))
		addReq(7, allIDs[7])
		gatedCh := make(chan *api.InternalRequest, 1)
		flow.processMessagesWithConfig(ctx, gatedCh, "q1", "q1", gate, logr.Discard(), qCfg)
		require.Len(t, gatedCh, 1)
		queued = append([]*api.InternalRequest{<-gatedCh}, queued...)
		require.Len(t, queued, 7)
		// Seed generation sets and cancellation markers after claiming so dispatch is not cancelled.
		for _, id := range allIDs {
			seedGenSets(t, mr, id)
		}

		leadGenKey := api.RequestGenerationsKey("lead")
		leadEntered := make(chan struct{})
		releaseLead := make(chan struct{})
		decrEntered := make(chan struct{})
		unblockDecr := make(chan struct{})
		var leadOnce, decrOnce, releaseLeadOnce, unblockDecrOnce sync.Once
		var sremCount atomic.Int64
		var delayedKeys sync.Map
		defer releaseLeadOnce.Do(func() { close(releaseLead) })
		defer unblockDecrOnce.Do(func() { close(unblockDecr) })

		mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
			if strings.EqualFold(cmd, "eval") && len(args) > 2 && args[2] == "batch-slow-slot" && strings.Contains(args[0], "DECR") {
				decrOnce.Do(func() { close(decrEntered) })
				<-unblockDecr
				return true
			}
			if strings.EqualFold(cmd, "srem") && len(args) > 0 {
				sremCount.Add(1)
				if args[0] == leadGenKey {
					leadOnce.Do(func() { close(leadEntered) })
					<-releaseLead
					return false
				}
				if strings.Contains(args[0], "request-generations:") {
					if _, loaded := delayedKeys.LoadOrStore(args[0], true); !loaded {
						timer := time.NewTimer(1100 * time.Millisecond)
						defer timer.Stop()
						select {
						case <-timer.C:
						case <-unblockDecr:
						}
					}
				}
				return false
			}
			return false
		})

		flow.Start(ctx)
		flow.StopConsuming()
		flow.ResultChannel() <- api.NewHTTPResult(leadMsg.PublicRequest, leadMsg.InternalRouting, 200, []byte("{}"))
		select {
		case <-leadEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("lead result SREM did not enter server")
		}
		for _, m := range queued {
			flow.ResultChannel() <- api.NewHTTPResult(m.PublicRequest, m.InternalRouting, 200, []byte("{}"))
		}
		releaseLeadOnce.Do(func() { close(releaseLead) })

		select {
		case <-decrEntered:
		case <-time.After(3 * time.Second):
			t.Fatal("queued quota DECR did not enter server")
		}

		start := time.Now()
		flow.Shutdown()
		elapsed := time.Since(start)

		results, err := mr.List(resultQueue)
		require.NoError(t, err)
		assert.Len(t, results, 8, "all 8 results must be published before 10s")
		assert.EqualValues(t, 16, sremCount.Load(), "all 16 generation-set SREMs must complete")
		assert.Less(t, elapsed, 10*time.Second)
		for _, id := range allIDs {
			gm, merr := mr.Members(api.RequestGenerationsKey(id))
			require.NoError(t, merr)
			assert.Equal(t, []string{"later"}, gm)
			cm, merr := mr.Members(api.RequestCancelledGenerationsKey(id))
			require.NoError(t, merr)
			assert.Equal(t, []string{"later"}, cm)
			assert.False(t, mr.Exists(api.RequestCancellationKey(id)))
		}
	}

	t.Run("standalone_7_slow_1_1s_srems", func(t *testing.T) {
		runSlowBatch(t, false, "results")
	})
	t.Run("cluster_same_slot_7_slow_1_1s_srems", func(t *testing.T) {
		runSlowBatch(t, true, "{q1}:results")
	})

	t.Run("standalone_7_stalled_srems", func(t *testing.T) {
		t.Parallel()
		mr := miniredis.RunT(t)
		ctx := context.Background()
		flow, qCfg := newBatchFlow(t, mr, false, "results")

		store := NewQuotaStore(flow.rdb, time.Minute)
		gate := &testQuotaStoreGate{store: store, key: "batch-stall-slot", limit: 16}
		require.True(t, flow.RegisterPreClaimPoolGate("default", gate))

		now := time.Now()
		ids := make([]string, 7)
		addStallReq := func(i int) {
			ids[i] = fmt.Sprintf("s-%d", i)
			ir := api.NewInternalRequest(
				api.InternalRouting{RequestQueueName: "q1", QueueID: "q1", RequestToken: "tok"},
				&api.RequestMessage{ID: ids[i], Created: now.Unix(), Deadline: now.Add(time.Hour).Unix() + int64(i)},
			)
			raw, err := json.Marshal(ir)
			require.NoError(t, err)
			_, err = mr.ZAdd("q1", ir.QueueScore(), string(raw))
			require.NoError(t, err)
		}
		addStallReq(0)
		gatedCh := make(chan *api.InternalRequest, 1)
		flow.processMessagesWithConfig(ctx, gatedCh, "q1", "q1", gate, logr.Discard(), qCfg)
		require.Len(t, gatedCh, 1)
		gatedMsg := <-gatedCh
		for i := 1; i < 7; i++ {
			addStallReq(i)
		}
		openCh := make(chan *api.InternalRequest, 6)
		flow.processMessagesWithConfig(ctx, openCh, "q1", "q1", pipeline.ConstOpenGate(), logr.Discard(), qCfg)
		require.Len(t, openCh, 6)
		batchMsgs := make([]*api.InternalRequest, 0, 7)
		batchMsgs = append(batchMsgs, gatedMsg)
		for len(openCh) > 0 {
			batchMsgs = append(batchMsgs, <-openCh)
		}
		for _, id := range ids {
			seedGenSets(t, mr, id)
		}

		decrEntered := make(chan struct{})
		unblockDecr := make(chan struct{})
		unblockSRem := make(chan struct{})
		var decrOnce, unblockDecrOnce, unblockSRemOnce sync.Once
		defer unblockDecrOnce.Do(func() { close(unblockDecr) })
		defer unblockSRemOnce.Do(func() { close(unblockSRem) })

		mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
			if strings.EqualFold(cmd, "eval") && len(args) > 2 && args[2] == "batch-stall-slot" && strings.Contains(args[0], "DECR") {
				decrOnce.Do(func() { close(decrEntered) })
				<-unblockDecr
				return true
			}
			if strings.EqualFold(cmd, "srem") {
				<-unblockSRem
				return true
			}
			return false
		})

		for _, m := range batchMsgs {
			flow.ResultChannel() <- api.NewHTTPResult(m.PublicRequest, m.InternalRouting, 200, []byte("{}"))
		}
		flow.Start(ctx)
		flow.StopConsuming()
		select {
		case <-decrEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("quota DECR did not enter server")
		}

		start := time.Now()
		flow.Shutdown()
		elapsed := time.Since(start)

		results, err := mr.List("results")
		require.NoError(t, err)
		assert.Len(t, results, 7, "all 7 results must be published despite stalled SREMs")
		assert.Less(t, elapsed, 8500*time.Millisecond)
	})
}
