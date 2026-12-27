package tenantpriority

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/async/inference/flowcontrol"
	"github.com/llm-d/llm-d-async/pkg/metrics"
	"github.com/llm-d/llm-d-async/pkg/plugins"
	redisflow "github.com/llm-d/llm-d-async/pkg/redis"
	"github.com/prometheus/client_golang/prometheus"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type stubQuotaStore struct {
	mu      sync.Mutex
	used    map[string]int64
	calls   atomic.Int64
	checked chan struct{}
}

func newStubQuotaStore() *stubQuotaStore {
	return &stubQuotaStore{used: make(map[string]int64), checked: make(chan struct{}, 16)}
}

func (s *stubQuotaStore) AcquireSlot(_ context.Context, key string, limit int) (func(), bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.used[key] >= int64(limit) {
		return nil, false, nil
	}
	s.used[key]++
	return func() {
		s.mu.Lock()
		s.used[key]--
		s.mu.Unlock()
	}, true, nil
}
func (s *stubQuotaStore) Admit(context.Context, string, int, time.Duration) (bool, error) {
	return true, nil
}
func (s *stubQuotaStore) CheckUsageBatch(_ context.Context, slotKeys, rateKeys []string, _ []time.Duration) ([]int64, []int64, error) {
	s.calls.Add(1)
	s.mu.Lock()
	slots := make([]int64, len(slotKeys))
	for i, k := range slotKeys {
		slots[i] = s.used[k]
	}
	rates := make([]int64, len(rateKeys))
	for i, k := range rateKeys {
		rates[i] = s.used[k]
	}
	s.mu.Unlock()
	select {
	case s.checked <- struct{}{}:
	default:
	}
	return slots, rates, nil
}

type pointerReusingFactory struct {
	mu    sync.Mutex
	inner pipeline.GateFactory
	gates map[string]pipeline.Gate
}

func (f *pointerReusingFactory) CreateGate(cfg pipeline.GateConfig) (pipeline.Gate, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if g, ok := f.gates[cfg.Owner.QueueID]; ok {
		return g, nil
	}
	g, err := f.inner.CreateGate(cfg)
	if err != nil {
		return nil, err
	}
	f.gates[cfg.Owner.QueueID] = g
	return g, nil
}

func (f *pointerReusingFactory) RegisterRedisClient(c goredis.UniversalClient, o *goredis.UniversalOptions) {
	if r, ok := f.inner.(redisflow.RedisClientRegistrar); ok {
		r.RegisterRedisClient(c, o)
	}
}

func makeIR(id string, class api.QuotaClassification, metadata, headers map[string]string) *api.InternalRequest {
	routing := api.InternalRouting{}
	if class != api.ClassificationNone {
		routing.SetClassification(class)
	}
	return api.NewInternalRequest(routing, &api.RequestMessage{
		ID: id, Created: 1, Deadline: 9999999999, Metadata: metadata, Headers: headers,
	})
}

func recvMsg(t *testing.T, ch <-chan pipeline.EmbelishedRequestMessage) pipeline.EmbelishedRequestMessage {
	t.Helper()
	select {
	case msg, ok := <-ch:
		require.True(t, ok, "merged channel closed unexpectedly")
		return msg
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for merged message")
		return pipeline.EmbelishedRequestMessage{}
	}
}

func TestConfigValidationAndPluginRegistration(t *testing.T) {
	factory, ok := plugins.Lookup("tenant-priority")
	require.True(t, ok)

	p, err := factory("test", nil, nil)
	require.NoError(t, err)
	tp := p.(*TenantPriorityPolicy)
	defer tp.Close()
	assert.Equal(t, plugins.TypedName{Type: "tenant-priority", Name: "test"}, tp.TypedName())
	assert.Equal(t, DefaultQuotaPrecheckInterval, tp.quotaPrecheckInterval)

	p, err = factory("test", json.RawMessage(`{"quota_precheck_interval":"0s","default_priority":-5,"drain_timeout":"50ms"}`), nil)
	require.NoError(t, err)
	tp2 := p.(*TenantPriorityPolicy)
	defer tp2.Close()
	assert.Zero(t, tp2.quotaPrecheckInterval)
	assert.Equal(t, -5, tp2.defaultPriority)
	assert.Equal(t, 50*time.Millisecond, tp2.drainTimeout)

	cases := []struct {
		name   string
		params string
		errMsg string
	}{
		{"bad per_queue_buffer", `{"per_queue_buffer":0}`, "per_queue_buffer"},
		{"negative interval", `{"quota_precheck_interval":"-1s"}`, "quota_precheck_interval"},
		{"negative drain_timeout", `{"drain_timeout":"-1s"}`, "drain_timeout"},
		{"bad priority_header", `{"priority_header":"bad header"}`, "priority_header"},
		{"bad objective_header", `{"objective_header":"bad header"}`, "objective_header"},
		{"bad fairness_header", `{"fairness_header":"bad header"}`, "fairness_header"},
		{"unknown classification key", `{"classification_objectives":{"interactive":"obj"}}`, "unknown classification_objectives key"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := factory("test", json.RawMessage(tc.params), nil)
			require.ErrorContains(t, err, tc.errMsg)
		})
	}
}

func TestScheduler_ArbitraryPrioritiesAndStrictReservedPrecedence(t *testing.T) {
	s := newPoolScheduler("priority")
	entries := []*queueEntry{
		{ch: pipeline.RequestChannel{QueueID: "ovf-high"}, priority: -10, hasStaticPri: true, maxBuf: 4, notFullCh: make(chan struct{}, 1)},
		{ch: pipeline.RequestChannel{QueueID: "res-low"}, priority: 999, hasStaticPri: true, maxBuf: 4, notFullCh: make(chan struct{}, 1)},
		{ch: pipeline.RequestChannel{QueueID: "res-neg"}, priority: -5, hasStaticPri: true, maxBuf: 4, notFullCh: make(chan struct{}, 1)},
		{ch: pipeline.RequestChannel{QueueID: "res-mid"}, priority: 50, hasStaticPri: true, maxBuf: 4, notFullCh: make(chan struct{}, 1)},
		{ch: pipeline.RequestChannel{QueueID: "ovf-low"}, priority: 200, hasStaticPri: true, maxBuf: 4, notFullCh: make(chan struct{}, 1)},
		{ch: pipeline.RequestChannel{QueueID: "unclassified"}, priority: 0, hasStaticPri: true, maxBuf: 4, notFullCh: make(chan struct{}, 1)},
	}
	s.Enqueue(entries[0], makeIR("ovf-pri-neg10", api.ClassificationOverflow, nil, nil))
	s.Enqueue(entries[1], makeIR("res-pri-999", api.ClassificationReserved, nil, nil))
	s.Enqueue(entries[2], makeIR("res-pri-neg5", api.ClassificationReserved, nil, nil))
	s.Enqueue(entries[3], makeIR("res-pri-50", api.ClassificationReserved, nil, nil))
	s.Enqueue(entries[4], makeIR("ovf-pri-200", api.ClassificationOverflow, nil, nil))
	s.Enqueue(entries[5], makeIR("unc-pri-0", api.ClassificationNone, nil, nil))

	want := []string{"res-pri-neg5", "res-pri-50", "res-pri-999", "ovf-pri-neg10", "unc-pri-0", "ovf-pri-200"}
	got := make([]string, 0, len(want))
	for range want {
		mm, ok := s.TryPop()
		require.True(t, ok)
		got = append(got, mm.ir.PublicRequest.ReqID())
	}
	assert.Equal(t, want, got)
	assert.Empty(t, s.reserved.byPri)
	assert.Empty(t, s.overflow.byPri)
}

func TestScheduler_EqualPriorityRoundRobinAcross120Tenants(t *testing.T) {
	const tenants = 120
	const rounds = 3
	s := newPoolScheduler("priority")
	for i := range tenants {
		e := &queueEntry{ch: pipeline.RequestChannel{QueueID: fmt.Sprintf("t-%d", i)}, priority: 42, hasStaticPri: true, maxBuf: rounds, notFullCh: make(chan struct{}, 1)}
		for r := range rounds {
			s.Enqueue(e, makeIR(fmt.Sprintf("t-%d-r-%d", i, r), api.ClassificationReserved, nil, nil))
		}
	}
	for r := range rounds {
		seen := make(map[string]int, tenants)
		for range tenants {
			mm, ok := s.TryPop()
			require.True(t, ok)
			parts := strings.Split(mm.ir.PublicRequest.ReqID(), "-r-")
			require.Len(t, parts, 2)
			assert.Equal(t, strconv.Itoa(r), parts[1])
			seen[parts[0]]++
		}
		assert.Len(t, seen, tenants)
	}
}

func TestEqualPriorityFairnessUnderInterruption(t *testing.T) {
	t.Run("scheduler_direct", func(t *testing.T) {
		ctx := context.Background()
		s := newPoolScheduler("priority")
		qA := &queueEntry{ch: pipeline.RequestChannel{QueueID: "A"}, priority: 10, hasStaticPri: true, maxBuf: 4, notFullCh: make(chan struct{}, 1)}
		qB := &queueEntry{ch: pipeline.RequestChannel{QueueID: "B"}, priority: 10, hasStaticPri: true, maxBuf: 4, notFullCh: make(chan struct{}, 1)}
		qR := &queueEntry{ch: pipeline.RequestChannel{QueueID: "R"}, priority: 999, hasStaticPri: true, maxBuf: 4, notFullCh: make(chan struct{}, 1)}

		counts := map[string]int{}
		for i := range 100 {
			s.Enqueue(qA, makeIR(fmt.Sprintf("a-%d", i), api.ClassificationOverflow, nil, nil))
			s.Enqueue(qB, makeIR(fmt.Sprintf("b-%d", i), api.ClassificationOverflow, nil, nil))
			mm, ok := s.PopOrWait(ctx)
			require.True(t, ok)
			// Reserved interrupts the tentative overflow offer before every handoff.
			s.Enqueue(qR, makeIR(fmt.Sprintf("r-%d", i), api.ClassificationReserved, nil, nil))
			require.False(t, s.RequeueFront(mm))
			rmm, ok := s.PopOrWait(ctx)
			require.True(t, ok)
			assert.Equal(t, "R", rmm.chMeta.QueueID)
			s.CommitOffer()
			omm, ok := s.PopOrWait(ctx)
			require.True(t, ok)
			counts[omm.chMeta.QueueID]++
			s.CommitOffer()
		}
		assert.Equal(t, 50, counts["A"], "interrupted equal-priority queue A must not starve")
		assert.Equal(t, 50, counts["B"], "interrupted equal-priority queue B must not starve")
	})

	t.Run("full_policy", func(t *testing.T) {
		pools := map[string]pipeline.WorkerPoolConfig{"p": {ID: "p", Workers: 1}}
		pol, err := NewTenantPriorityPolicy("fair-interrupt", Config{PerQueueBuffer: 2, QuotaPrecheckInterval: 0})
		require.NoError(t, err)
		defer pol.Close()
		chA := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 120), WorkerPoolID: "p", IGWBaseURL: "http://gw", QueueID: "A", Labels: map[string]string{"priority": "10"}}
		chB := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 120), WorkerPoolID: "p", IGWBaseURL: "http://gw", QueueID: "B", Labels: map[string]string{"priority": "10"}}
		chR := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 2), WorkerPoolID: "p", IGWBaseURL: "http://gw", QueueID: "R", Labels: map[string]string{"priority": "999"}}
		// Keep both equal-priority overflow queues continuously buffered across all 100 turns.
		for i := range 110 {
			chA.Channel <- makeIR(fmt.Sprintf("a-%d", i), api.ClassificationOverflow, nil, nil)
			chB.Channel <- makeIR(fmt.Sprintf("b-%d", i), api.ClassificationOverflow, nil, nil)
		}
		merged := pol.MergeRequestChannels([]pipeline.RequestChannel{chA, chB, chR}, pools).Channels["p"]
		pm := pol.pools["p"]

		counts := map[string]int{}
		for i := range 100 {
			require.Eventually(t, func() bool {
				ph, _, active := pm.scheduler.OfferedPrecedence()
				return active && ph == phaseOverflow && pm.scheduler.Buffered() >= 3
			}, 2*time.Second, 100*time.Microsecond)

			chR.Channel <- makeIR(fmt.Sprintf("r-%d", i), api.ClassificationReserved, nil, nil)
			require.Eventually(t, func() bool {
				ph, _, active := pm.scheduler.OfferedPrecedence()
				return active && ph == phaseReserved
			}, 2*time.Second, 100*time.Microsecond)

			assert.True(t, strings.HasPrefix(recvMsg(t, merged).PublicRequest.ReqID(), "r-"), "reserved message must preempt overflow")
			id := recvMsg(t, merged).PublicRequest.ReqID()
			if strings.HasPrefix(id, "a-") {
				counts["A"]++
			} else if strings.HasPrefix(id, "b-") {
				counts["B"]++
			} else {
				t.Fatalf("unexpected overflow id %q", id)
			}
		}
		assert.Equal(t, 100, counts["A"]+counts["B"])
		assert.GreaterOrEqual(t, counts["A"], 45, "equal-priority queue A starved under preemption: %v", counts)
		assert.GreaterOrEqual(t, counts["B"], 45, "equal-priority queue B starved under preemption: %v", counts)
	})
}

func TestRevocableHandoff_ReservedPreemptsBlockedOverflow(t *testing.T) {
	pools := map[string]pipeline.WorkerPoolConfig{"p": {ID: "p", Workers: 1}}
	pol, err := NewTenantPriorityPolicy("test", Config{PerQueueBuffer: 2, QuotaPrecheckInterval: 0})
	require.NoError(t, err)
	defer pol.Close()

	ovfCh := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 2), WorkerPoolID: "p", IGWBaseURL: "http://gw", QueueID: "ovf", Labels: map[string]string{"priority": "-5"}}
	resCh := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 2), WorkerPoolID: "p", IGWBaseURL: "http://gw", QueueID: "res", Labels: map[string]string{"priority": "999"}}
	merged := pol.MergeRequestChannels([]pipeline.RequestChannel{ovfCh, resCh}, pools).Channels["p"]
	pm := pol.pools["p"]

	ovfCh.Channel <- makeIR("ovf-first", api.ClassificationOverflow, nil, nil)
	require.Eventually(t, func() bool {
		ph, pri, active := pm.scheduler.OfferedPrecedence()
		return active && ph == phaseOverflow && pri == -5
	}, 2*time.Second, time.Millisecond)

	resCh.Channel <- makeIR("res-preempt", api.ClassificationReserved, nil, nil)
	require.Eventually(t, func() bool {
		ph, pri, active := pm.scheduler.OfferedPrecedence()
		return active && ph == phaseReserved && pri == 999
	}, 2*time.Second, time.Millisecond)

	assert.Equal(t, "res-preempt", recvMsg(t, merged).PublicRequest.ReqID())
	assert.Equal(t, "ovf-first", recvMsg(t, merged).PublicRequest.ReqID())
}

func TestRevocableHandoff_ScrapeLockDuringIncQueueDepth(t *testing.T) {
	// Pre-seed two series so QueueDepth.Collect blocks holding m.mtx.RLock()
	// on an unbuffered channel send while IncQueueDepth creates a fresh series.
	metrics.QueueDepth.WithLabelValues("scrape-seed-1", "scrape-seed-1", "p").Set(1)
	metrics.QueueDepth.WithLabelValues("scrape-seed-2", "scrape-seed-2", "p").Set(1)
	t.Cleanup(func() {
		metrics.QueueDepth.DeleteLabelValues("scrape-seed-1", "scrape-seed-1", "p")
		metrics.QueueDepth.DeleteLabelValues("scrape-seed-2", "scrape-seed-2", "p")
	})

	ovfWins := 0
	for iter := range 30 {
		pools := map[string]pipeline.WorkerPoolConfig{"p": {ID: "p", Workers: 1}}
		pol, err := NewTenantPriorityPolicy("scrape-race", Config{PerQueueBuffer: 2, QuotaPrecheckInterval: 0})
		require.NoError(t, err)
		ovfID := fmt.Sprintf("scrape-ovf-%d-%d", time.Now().UnixNano(), iter)
		resID := fmt.Sprintf("scrape-res-%d-%d", time.Now().UnixNano(), iter)
		ovfCh := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 2), WorkerPoolID: "p", IGWBaseURL: "http://gw", QueueID: ovfID, Labels: map[string]string{"priority": "-5"}}
		resCh := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 2), WorkerPoolID: "p", IGWBaseURL: "http://gw", QueueID: resID, Labels: map[string]string{"priority": "999"}}
		merged := pol.MergeRequestChannels([]pipeline.RequestChannel{ovfCh, resCh}, pools).Channels["p"]
		pm := pol.pools["p"]

		collectCh := make(chan prometheus.Metric)
		collectDone := make(chan struct{})
		go func() {
			defer close(collectDone)
			metrics.QueueDepth.Collect(collectCh)
		}()
		<-collectCh // Collect now holds m.mtx.RLock()

		ovfIR := makeIR("ovf", api.ClassificationOverflow, nil, nil)
		ovfIR.QueueID, ovfIR.RequestQueueName = ovfID, ovfID
		ovfCh.Channel <- ovfIR
		require.Eventually(t, func() bool {
			ph, pri, active := pm.scheduler.OfferedPrecedence()
			return active && ph == phaseOverflow && pri == -5
		}, 2*time.Second, 100*time.Microsecond)
		time.Sleep(2 * time.Millisecond) // dispatcher parks in IncQueueDepth on m.mtx.Lock()

		resIR := makeIR("res", api.ClassificationReserved, nil, nil)
		resIR.QueueID, resIR.RequestQueueName = resID, resID
		resCh.Channel <- resIR
		require.Eventually(t, func() bool {
			return pm.scheduler.Buffered() == 1
		}, 2*time.Second, 100*time.Microsecond)

		firstCh := make(chan string, 1)
		secondCh := make(chan string, 1)
		go func() {
			firstCh <- (<-merged).PublicRequest.ReqID()
			secondCh <- (<-merged).PublicRequest.ReqID()
		}()
		// Release the scrape lock.
		for {
			select {
			case <-collectCh:
			case <-collectDone:
				goto released
			}
		}
	released:
		first := <-firstCh
		<-secondCh
		if first != "res" {
			ovfWins++
		}
		pol.Close()
		<-pm.doneCh
		metrics.QueueDepth.DeleteLabelValues(ovfID, ovfID, "p")
		metrics.QueueDepth.DeleteLabelValues(resID, resID, "p")
	}
	assert.Zero(t, ovfWins, "reserved must win 30/30 against overflow stalled in IncQueueDepth")
}

func TestGracefulShutdown_RealRedisFlowDrainsAndReleasesSlots(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := goredis.NewClient(&goredis.Options{Addr: mr.Addr(), ContextTimeoutEnabled: true})
	t.Cleanup(func() { _ = rdb.Close() })

	gateFactory := flowcontrol.NewGateFactory("")
	t.Cleanup(func() { _ = gateFactory.Close() })

	cfg := redisflow.SortedSetConfig{
		URL: "redis://" + mr.Addr(), PollIntervalMs: 10, BatchSize: 10,
		Queues: []redisflow.SortedSetQueueConfig{{
			ID: "q1", QueueName: "q1", WorkerPoolID: "default", IGWBaseURL: "http://gw",
			GateConfig: pipeline.GateConfig{
				GateType: "redis-quota",
				GateParams: map[string]any{
					"address": mr.Addr(), "attribute": "team_id", "attribute_value": "t1",
					"mode": "concurrency", "limit": 3, "window": "1m", "prefix": "q:",
				},
			},
		}},
	}
	cfg.ApplyDefaults()
	flow, err := redisflow.NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, gateFactory)
	require.NoError(t, err)
	defer flow.Shutdown()

	now := time.Now()
	for i := range 3 {
		ir := api.NewInternalRequest(api.InternalRouting{RequestToken: fmt.Sprintf("tok-%d", i)}, &api.RequestMessage{
			ID: fmt.Sprintf("job-%d", i), Created: now.Unix(), Deadline: now.Add(time.Hour).Unix(),
		})
		raw, merr := json.Marshal(ir)
		require.NoError(t, merr)
		require.NoError(t, rdb.ZAdd(context.Background(), "q1", goredis.Z{Score: float64(now.Unix() + int64(i)), Member: string(raw)}).Err())
	}

	ctx, cancel := context.WithCancel(context.Background())
	pol, err := NewTenantPriorityPolicy("drain-test", Config{
		Context: ctx, PerQueueBuffer: 1, QuotaPrecheckInterval: 50 * time.Millisecond, DrainTimeout: 500 * time.Millisecond,
	})
	require.NoError(t, err)
	merged := pol.MergeRequestChannels(flow.RequestChannels(), map[string]pipeline.WorkerPoolConfig{"default": {ID: "default", Workers: 1}}).Channels["default"]
	flow.Start(ctx)

	pm := pol.pools["default"]
	first := recvMsg(t, merged)
	require.Eventually(t, func() bool {
		v, gerr := mr.Get("q:team_id:t1")
		_, _, offering := pm.scheduler.OfferedPrecedence()
		return gerr == nil && v == "3" && offering && pm.scheduler.Buffered() == 1
	}, 3*time.Second, 5*time.Millisecond, "all 3 requests must be accepted into worker/dispatcher/scheduler with held quota slots")

	cancel()
	got := []string{first.PublicRequest.ReqID()}
	flow.RetryChannel() <- pipeline.RetryMessage{EmbelishedRequestMessage: first}
	for msg := range merged {
		got = append(got, msg.PublicRequest.ReqID())
		flow.RetryChannel() <- pipeline.RetryMessage{EmbelishedRequestMessage: msg}
	}
	flow.StopConsuming()

	assert.Len(t, got, 3, "graceful drain must deliver 100%% of accepted messages")
	require.Eventually(t, func() bool {
		v, gerr := mr.Get("q:team_id:t1")
		return gerr == nil && v == "0"
	}, 3*time.Second, 10*time.Millisecond, "all held Redis concurrency slots must release immediately before TTL expiry")
}

func TestGracefulShutdown_DelayedWorkerExceedsDrainTimeoutReleasesAllSlotsAndClaims(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := goredis.NewClient(&goredis.Options{Addr: mr.Addr(), ContextTimeoutEnabled: true})
	t.Cleanup(func() { _ = rdb.Close() })

	gateFactory := flowcontrol.NewGateFactory("")
	t.Cleanup(func() { _ = gateFactory.Close() })

	cfg := redisflow.SortedSetConfig{
		URL: "redis://" + mr.Addr(), PollIntervalMs: 10, BatchSize: 10,
		Queues: []redisflow.SortedSetQueueConfig{{
			ID: "q1", QueueName: "q1", WorkerPoolID: "default", IGWBaseURL: "http://gw",
			GateConfig: pipeline.GateConfig{
				GateType: "redis-quota",
				GateParams: map[string]any{
					"address": mr.Addr(), "attribute": "team_id", "attribute_value": "t1",
					"mode": "concurrency", "limit": 3, "window": "1m", "prefix": "q:",
				},
			},
		}},
	}
	cfg.ApplyDefaults()
	flow, err := redisflow.NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, gateFactory)
	require.NoError(t, err)
	defer flow.Shutdown()

	now := time.Now()
	for i := range 3 {
		ir := api.NewInternalRequest(api.InternalRouting{RequestToken: fmt.Sprintf("tok-%d", i)}, &api.RequestMessage{
			ID: fmt.Sprintf("job-%d", i), Created: now.Unix(), Deadline: now.Add(time.Hour).Unix(),
		})
		raw, merr := json.Marshal(ir)
		require.NoError(t, merr)
		require.NoError(t, rdb.ZAdd(context.Background(), "q1", goredis.Z{Score: float64(now.Unix() + int64(i)), Member: string(raw)}).Err())
	}

	ctx, cancel := context.WithCancel(context.Background())
	pol, err := NewTenantPriorityPolicy("drain-timeout-test", Config{
		Context: ctx, PerQueueBuffer: 1, QuotaPrecheckInterval: 50 * time.Millisecond, DrainTimeout: 200 * time.Millisecond,
	})
	require.NoError(t, err)
	merged := pol.MergeRequestChannels(flow.RequestChannels(), map[string]pipeline.WorkerPoolConfig{"default": {ID: "default", Workers: 1}}).Channels["default"]
	flow.Start(ctx)

	pm := pol.pools["default"]
	first := recvMsg(t, merged)
	require.Eventually(t, func() bool {
		v, gerr := mr.Get("q:team_id:t1")
		_, _, offering := pm.scheduler.OfferedPrecedence()
		return gerr == nil && v == "3" && offering && pm.scheduler.Buffered() == 1
	}, 3*time.Second, 5*time.Millisecond)

	// Cancel policy AND stop consuming while worker stays busy for 350ms (> 200ms DrainTimeout).
	cancel()
	flow.StopConsuming()

	select {
	case <-pm.doneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("dispatcher did not finish after DrainTimeout")
	}

	// Simulate busy worker completing job-0 after 350ms delay.
	time.Sleep(150 * time.Millisecond)
	flow.ResultChannel() <- api.ResultMessage{
		ID:      first.PublicRequest.ReqID(),
		Routing: first.InternalRouting,
		Payload: `{"ok":true}`,
	}

	require.Eventually(t, func() bool {
		v, gerr := mr.Get("q:team_id:t1")
		pending, perr := rdb.ZCard(context.Background(), "q1").Result()
		claimed, cerr := rdb.HLen(context.Background(), "q1:claimed").Result()
		idx, ierr := rdb.ZCard(context.Background(), "q1:claims-idx").Result()
		return gerr == nil && v == "0" && perr == nil && pending == 2 && cerr == nil && claimed == 0 && ierr == nil && idx == 0
	}, 3*time.Second, 10*time.Millisecond, "OnUndelivered must return undelivered claims and release all slots immediately")
}

func TestHeaderStampingPrecedenceAndInvalidStaticTenant(t *testing.T) {
	store := newStubQuotaStore()
	teamGate := flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeConcurrency, 2, 0, "q:").WithAttributeValue("team-acme")
	userGate := flowcontrol.NewQuotaGate(store, "userid", flowcontrol.QuotaModeConcurrency, 2, 0, "q:").WithAttributeValue("user-fixed")
	badGate := flowcontrol.NewQuotaGate(store, "userid", flowcontrol.QuotaModeConcurrency, 2, 0, "q:").WithAttributeValue(strings.Repeat("x", 300))
	pools := map[string]pipeline.WorkerPoolConfig{"p": {ID: "p", Workers: 1}}

	t.Run("static gate matching fairness_attribute overrides spoofed caller header", func(t *testing.T) {
		pol, err := NewTenantPriorityPolicy("test", Config{
			PriorityHeader: "x-pri", FairnessHeader: api.FairnessIDHeader, FairnessAttribute: "team_id",
			ClassificationObjectives: map[string]string{"reserved": "obj-reserved", "overflow": "obj-overflow"},
		})
		require.NoError(t, err)
		defer pol.Close()
		ch := pipeline.RequestChannel{
			Channel: make(chan *api.InternalRequest, 1), WorkerPoolID: "p", IGWBaseURL: "http://gw",
			RequestPathURL: "/v1/completions", InferenceObjective: "obj-queue", Gate: teamGate, Labels: map[string]string{"priority": "7"},
		}
		ch.Channel <- makeIR("m1", api.ClassificationReserved, map[string]string{"team_id": "caller-meta"},
			map[string]string{"X-LLM-D-Inference-Fairness-ID": "spoofed", "X-Keep": "yes"})
		close(ch.Channel)
		msg := recvMsg(t, pol.MergeRequestChannels([]pipeline.RequestChannel{ch}, pools).Channels["p"])
		assert.Equal(t, "team-acme", msg.HttpHeaders[api.FairnessIDHeader])
		assert.Equal(t, "obj-reserved", msg.HttpHeaders[api.ObjectiveHeader])
		assert.Equal(t, "7", msg.HttpHeaders["x-pri"])
		assert.Equal(t, "yes", msg.HttpHeaders["X-Keep"])
		assert.Equal(t, "http://gw/v1/completions", msg.RequestURL)
	})

	t.Run("non-matching fairness_attribute falls back to metadata", func(t *testing.T) {
		pol, err := NewTenantPriorityPolicy("test", Config{FairnessHeader: api.FairnessIDHeader, FairnessAttribute: "userid"})
		require.NoError(t, err)
		defer pol.Close()
		ch := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 1), WorkerPoolID: "p", IGWBaseURL: "http://gw", InferenceObjective: "obj-queue", Gate: teamGate}
		ch.Channel <- makeIR("m2", api.ClassificationOverflow, map[string]string{"userid": "meta-user"}, nil)
		close(ch.Channel)
		msg := recvMsg(t, pol.MergeRequestChannels([]pipeline.RequestChannel{ch}, pools).Channels["p"])
		assert.Equal(t, "meta-user", msg.HttpHeaders[api.FairnessIDHeader])
		assert.Equal(t, "obj-queue", msg.HttpHeaders[api.ObjectiveHeader])
	})

	t.Run("empty fairness_header disables stamping even with matching static gate", func(t *testing.T) {
		pol, err := NewTenantPriorityPolicy("test", Config{FairnessHeader: "", FairnessAttribute: "userid"})
		require.NoError(t, err)
		defer pol.Close()
		ch := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 1), WorkerPoolID: "p", IGWBaseURL: "http://gw", Gate: userGate}
		ch.Channel <- makeIR("m3", api.ClassificationReserved, map[string]string{"userid": "meta-user"}, nil)
		close(ch.Channel)
		msg := recvMsg(t, pol.MergeRequestChannels([]pipeline.RequestChannel{ch}, pools).Channels["p"])
		_, stamped := msg.HttpHeaders[api.FairnessIDHeader]
		assert.False(t, stamped)
	})

	t.Run("invalid matching static attribute_value strips caller header and metadata", func(t *testing.T) {
		pol, err := NewTenantPriorityPolicy("test", Config{FairnessHeader: api.FairnessIDHeader, FairnessAttribute: "userid"})
		require.NoError(t, err)
		defer pol.Close()
		ch := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 1), WorkerPoolID: "p", IGWBaseURL: "http://gw", Gate: badGate}
		ch.Channel <- makeIR("m4", api.ClassificationReserved, map[string]string{"userid": "spoofed-meta"},
			map[string]string{"x-llm-d-inference-fairness-id": "spoofed-header"})
		close(ch.Channel)
		msg := recvMsg(t, pol.MergeRequestChannels([]pipeline.RequestChannel{ch}, pools).Channels["p"])
		for k := range msg.HttpHeaders {
			assert.False(t, strings.EqualFold(k, api.FairnessIDHeader), "no fairness header variant must survive, got %q", k)
		}
	})
}

func TestHotReload_EmptyPoolSharedGateReuseRollbackAndShutdown(t *testing.T) {
	pools := map[string]pipeline.WorkerPoolConfig{"p": {ID: "p", Workers: 1}}
	store := newStubQuotaStore()
	store.used["q:team_id:shared"] = 1
	sharedGate := flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").WithAttributeValue("shared")

	pol, err := NewTenantPriorityPolicy("test", Config{
		QuotaPrecheckInterval: time.Hour, PerQueueBuffer: 2, DrainTimeout: 20 * time.Millisecond,
	})
	require.NoError(t, err)
	defer pol.Close()

	merged := pol.MergeRequestChannels(nil, pools).Channels["p"]
	pm := pol.pools["p"]

	validCh := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 1), WorkerPoolID: "p", IGWBaseURL: "http://gw"}
	require.ErrorContains(t, pol.AddRequestChannels([]pipeline.RequestChannel{
		validCh, {Channel: make(chan *api.InternalRequest, 1), WorkerPoolID: "p", Labels: map[string]string{"priority": ""}},
	}, pools), "invalid priority label")
	require.ErrorContains(t, pol.AddRequestChannels([]pipeline.RequestChannel{
		validCh, {Channel: make(chan *api.InternalRequest, 1), WorkerPoolID: "p", Labels: map[string]string{"priority": "bad"}},
	}, pools), "invalid priority label")
	require.ErrorContains(t, pol.AddRequestChannels([]pipeline.RequestChannel{
		validCh, {Channel: make(chan *api.InternalRequest, 1), WorkerPoolID: "missing"},
	}, pools), "not found")
	pm.topoMu.Lock()
	assert.Empty(t, pm.entries)
	pm.topoMu.Unlock()

	ch1 := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 2), WorkerPoolID: "p", IGWBaseURL: "http://gw", Gate: sharedGate, Labels: map[string]string{"priority": "10"}}
	require.NoError(t, pol.AddRequestChannels([]pipeline.RequestChannel{ch1}, pools))
	select {
	case <-store.checked:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for immediate precheck wake")
	}
	require.Eventually(t, func() bool { return sharedGate.Budget(context.Background()) == 0.0 }, 2*time.Second, 5*time.Millisecond)

	require.NoError(t, pol.AddRequestChannels([]pipeline.RequestChannel{ch1}, pools))
	ch2 := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 2), WorkerPoolID: "p", IGWBaseURL: "http://gw", Gate: sharedGate, Labels: map[string]string{"priority": "5"}}
	require.NoError(t, pol.AddRequestChannels([]pipeline.RequestChannel{ch2}, pools))
	close(ch1.Channel)
	require.Eventually(t, func() bool {
		pm.topoMu.Lock()
		defer pm.topoMu.Unlock()
		return len(pm.entries) == 1
	}, 2*time.Second, 5*time.Millisecond)
	assert.Len(t, pol.snapshotPollGates(), 1)

	close(ch2.Channel)
	require.Eventually(t, func() bool {
		pm.topoMu.Lock()
		defer pm.topoMu.Unlock()
		return len(pm.entries) == 0
	}, 2*time.Second, 5*time.Millisecond)

	var undelivered atomic.Int64
	ch3 := pipeline.RequestChannel{
		Channel: make(chan *api.InternalRequest, 4), WorkerPoolID: "p", IGWBaseURL: "http://gw",
		OnUndelivered: func(*api.InternalRequest) { undelivered.Add(1) },
	}
	require.NoError(t, pol.AddRequestChannels([]pipeline.RequestChannel{ch3}, pools))
	ch3.Channel <- makeIR("after-reload", api.ClassificationReserved, nil, nil)
	assert.Equal(t, "after-reload", recvMsg(t, merged).PublicRequest.ReqID())

	ch3.Channel <- makeIR("fill-1", api.ClassificationReserved, nil, nil)
	ch3.Channel <- makeIR("fill-2", api.ClassificationReserved, nil, nil)
	ch3.Channel <- makeIR("fill-3", api.ClassificationReserved, nil, nil)
	require.Eventually(t, func() bool {
		_, _, offering := pm.scheduler.OfferedPrecedence()
		return offering && pm.scheduler.Buffered() == 2
	}, 2*time.Second, time.Millisecond)

	pol.Close()
	select {
	case <-pm.doneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("deadlocked shutting down policy with full buffer and no consumer")
	}
	assert.Zero(t, pm.scheduler.Buffered(), "ClearAll must drop buffered items after drain timeout")
	assert.EqualValues(t, 3, undelivered.Load(), "all 3 undelivered messages must invoke OnUndelivered")
	select {
	case _, ok := <-merged:
		assert.False(t, ok, "merged channel must close after DrainTimeout with no consumer")
	default:
		t.Fatal("merged channel was not closed when dispatcher exited")
	}
}

func TestHotReload_ReconfigureQueuesPointerReusingGateFactory(t *testing.T) {
	mr := miniredis.RunT(t)
	require.NoError(t, mr.Set("q:team_id:reuse", "1"))
	inner := flowcontrol.NewGateFactory("")
	t.Cleanup(func() { _ = inner.Close() })
	factory := &pointerReusingFactory{inner: inner, gates: make(map[string]pipeline.Gate)}

	qCfg := redisflow.SortedSetQueueConfig{
		ID: "q1", QueueName: "q1", WorkerPoolID: "default", IGWBaseURL: "http://gw",
		Labels: map[string]string{"priority": "10"},
		GateConfig: pipeline.GateConfig{
			GateType: "redis-quota",
			GateParams: map[string]any{
				"address": mr.Addr(), "attribute": "team_id", "attribute_value": "reuse",
				"mode": "concurrency", "limit": 1, "window": "1m", "prefix": "q:",
			},
		},
	}
	cfg := redisflow.SortedSetConfig{URL: "redis://" + mr.Addr(), PollIntervalMs: 50, BatchSize: 1, Queues: []redisflow.SortedSetQueueConfig{qCfg}}
	cfg.ApplyDefaults()
	pools := map[string]pipeline.WorkerPoolConfig{"default": {ID: "default", Workers: 1}}
	flow, err := redisflow.NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{pools["default"]}, factory)
	require.NoError(t, err)
	defer flow.Shutdown()

	pol, err := NewTenantPriorityPolicy("reuse-test", Config{QuotaPrecheckInterval: time.Hour})
	require.NoError(t, err)
	defer pol.Close()
	pol.MergeRequestChannels(flow.RequestChannels(), pools)

	gates := pol.snapshotPollGates()
	require.Len(t, gates, 1)
	qg := gates[0]
	require.Eventually(t, func() bool { return qg.Budget(context.Background()) == 0.0 }, 2*time.Second, 5*time.Millisecond)

	// Label-only replacement with pointer-reusing GateFactory must NOT retire surviving gate.
	qCfg.Labels = map[string]string{"priority": "5"}
	_, err = flow.ReconfigureQueues([]redisflow.SortedSetQueueConfig{qCfg}, func(added []pipeline.RequestChannel) error {
		return pol.AddRequestChannels(added, pools)
	})
	require.NoError(t, err)
	assert.False(t, qg.IsRetired(), "reused gate must remain active after label-only reload")
	assert.Len(t, pol.snapshotPollGates(), 1)
	assert.Equal(t, 0.0, qg.Budget(context.Background()), "surviving reused gate must remain exhausted in precheck")

	// Final queue deletion retires the gate and removes poll targets.
	_, err = flow.ReconfigureQueues(nil, nil)
	require.NoError(t, err)
	assert.True(t, qg.IsRetired(), "final deletion must retire reused gate")
	assert.Empty(t, pol.snapshotPollGates())
}

func TestHotReload_SaturatedRetirementUnderSustainedReservedTraffic(t *testing.T) {
	pools := map[string]pipeline.WorkerPoolConfig{"p": {ID: "p", Workers: 1}}
	store := newStubQuotaStore()
	pol, err := NewTenantPriorityPolicy("sat-retire", Config{PerQueueBuffer: 1, QuotaPrecheckInterval: time.Hour})
	require.NoError(t, err)
	defer pol.Close()
	merged := pol.MergeRequestChannels(nil, pools).Channels["p"]
	pm := pol.pools["p"]

	resCh := pipeline.RequestChannel{
		Channel: make(chan *api.InternalRequest, 128), WorkerPoolID: "p", IGWBaseURL: "http://gw",
		QueueID: "res", Labels: map[string]string{"priority": "1"},
	}
	require.NoError(t, pol.AddRequestChannels([]pipeline.RequestChannel{resCh}, pools))
	// Hold one reserved offer in the dispatcher before adding overflow queues so
	// all 100 overflow items stay inside the scheduler rings and are evicted via OnUndelivered.
	resCh.Channel <- makeIR("res-seed", api.ClassificationReserved, nil, nil)
	require.Eventually(t, func() bool {
		ph, _, offering := pm.scheduler.OfferedPrecedence()
		return offering && ph == phaseReserved
	}, 2*time.Second, time.Millisecond)

	const n = 100
	var undelivered atomic.Int64
	gates := make([]*flowcontrol.QuotaGate, n)
	channels := make([]pipeline.RequestChannel, n)
	for i := range n {
		gates[i] = flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").WithAttributeValue(fmt.Sprintf("ovf-%d", i))
		channels[i] = pipeline.RequestChannel{
			Channel: make(chan *api.InternalRequest, 2), WorkerPoolID: "p", IGWBaseURL: "http://gw",
			QueueID: fmt.Sprintf("ovf-%d", i), Gate: gates[i], Labels: map[string]string{"priority": "500"},
			OnUndelivered: func(*api.InternalRequest) { undelivered.Add(1) },
		}
		channels[i].Channel <- makeIR(fmt.Sprintf("ovf-msg-%d", i), api.ClassificationOverflow, nil, nil)
	}
	require.NoError(t, pol.AddRequestChannels(channels, pools))
	require.Eventually(t, func() bool {
		return pm.scheduler.Buffered() == n
	}, 2*time.Second, 2*time.Millisecond)

	// Retire all 100 saturated overflow gates while res-seed keeps the dispatcher
	// pinned on reserved traffic (so readers are blocked in WaitSpace and cannot exit
	// by draining). Every overflow item must evict immediately via OnUndelivered.
	for i := range n {
		metrics.RetireGateMetrics(gates[i])
		close(channels[i].Channel)
	}

	var entryCount int
	var ovfBuffered int
	var readers, undel int64
	var pollCount int
	ok := assert.Eventually(t, func() bool {
		pm.topoMu.Lock()
		entryCount = len(pm.entries)
		pm.topoMu.Unlock()
		pm.scheduler.mu.Lock()
		ovfBuffered = pm.scheduler.overflow.total
		pm.scheduler.mu.Unlock()
		readers = pm.activeReaders.Load()
		pollCount = len(pol.snapshotPollGates())
		undel = undelivered.Load()
		return entryCount == 1 && readers == 1 && pollCount == 0 && ovfBuffered == 0 && undel == n
	}, 3*time.Second, 5*time.Millisecond)
	require.True(t, ok, "entries=%d readers=%d poll=%d ovfBuffered=%d undelivered=%d",
		entryCount, readers, pollCount, ovfBuffered, undel)

	// Resume continuous reserved traffic and verify 100+ reserved dispatches with 0 overflow leaks.
	stopRes := make(chan struct{})
	var resServed, ovfServed atomic.Int64
	go func() {
		for {
			select {
			case <-stopRes:
				return
			case msg, ok := <-merged:
				if !ok {
					return
				}
				if strings.HasPrefix(msg.PublicRequest.ReqID(), "res-") {
					resServed.Add(1)
				} else {
					ovfServed.Add(1)
				}
			}
		}
	}()
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stopRes:
				return
			case resCh.Channel <- makeIR(fmt.Sprintf("res-%d", i), api.ClassificationReserved, nil, nil):
			}
		}
	}()
	require.Eventually(t, func() bool {
		return resServed.Load() >= 100
	}, 3*time.Second, 2*time.Millisecond)
	close(stopRes)
	assert.Zero(t, ovfServed.Load(), "no retired overflow item may be delivered after eviction")
}

func TestPolicyScopedPrecheck_CrossPoolInvalidationAndMigration(t *testing.T) {
	ctx := context.Background()
	pools := map[string]pipeline.WorkerPoolConfig{
		"poolA": {ID: "poolA", Workers: 1},
		"poolB": {ID: "poolB", Workers: 1},
	}
	store := newStubQuotaStore()
	clsGateA := flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").
		WithAttributeValue("shared").WithGatingMode(flowcontrol.GatingModeClassifying)
	blkGateA := flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").
		WithAttributeValue("shared").WithGatingMode(flowcontrol.GatingModeBlocking)
	blkGateB := flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").
		WithAttributeValue("shared").WithGatingMode(flowcontrol.GatingModeBlocking)

	pol, err := NewTenantPriorityPolicy("cross-pool", Config{QuotaPrecheckInterval: time.Hour})
	require.NoError(t, err)
	defer pol.Close()
	pol.MergeRequestChannels(nil, pools)

	chClsA := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 1), WorkerPoolID: "poolA", QueueID: "cls-a", Gate: clsGateA}
	chBlkA := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 1), WorkerPoolID: "poolA", QueueID: "blk-a", Gate: blkGateA}
	chBlkB := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 1), WorkerPoolID: "poolB", QueueID: "blk-b", Gate: blkGateB}
	require.NoError(t, pol.AddRequestChannels([]pipeline.RequestChannel{chClsA, chBlkA, chBlkB}, pools))

	// Only the two blocking gates are polled; clsGateA is bound solely for release invalidation.
	assert.Len(t, pol.snapshotPollGates(), 2)

	// Acquire the single slot through clsGateA.Apply so its wrapped release exercises BindPrecheck.
	var rels []pipeline.GateReleaseFunc
	verdict, err := clsGateA.Apply(ctx, makeIR("c1", api.ClassificationNone, nil, nil), &rels)
	require.NoError(t, err)
	require.Equal(t, pipeline.ActionContinue, verdict.Action)
	require.Len(t, rels, 1)
	pol.notifyPrecheck()
	require.Eventually(t, func() bool {
		return blkGateA.Budget(ctx) == 0.0 && blkGateB.Budget(ctx) == 0.0
	}, 2*time.Second, 5*time.Millisecond)

	// Releasing via Pool A's classifying gate must invalidate both same-pool and cross-pool peers immediately.
	rels[0]()
	assert.Equal(t, 1.0, blkGateA.Budget(ctx), "same-pool classifying release must invalidate blocking peer")
	assert.Equal(t, 1.0, blkGateB.Budget(ctx), "cross-pool classifying release must invalidate blocking peer")

	// Migrate blk-b from Pool B to Pool A and verify single policy cache tracks and invalidates it.
	metrics.RetireGateMetrics(blkGateB)
	close(chBlkB.Channel)
	var rels2 []pipeline.GateReleaseFunc
	_, err = clsGateA.Apply(ctx, makeIR("c2", api.ClassificationNone, nil, nil), &rels2)
	require.NoError(t, err)
	require.Len(t, rels2, 1)
	blkGateAMigrated := flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").
		WithAttributeValue("shared").WithGatingMode(flowcontrol.GatingModeBlocking)
	chBMigrated := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 1), WorkerPoolID: "poolA", QueueID: "blk-b", Gate: blkGateAMigrated}
	require.NoError(t, pol.AddRequestChannels([]pipeline.RequestChannel{chBMigrated}, pools))
	require.Eventually(t, func() bool { return blkGateAMigrated.Budget(ctx) == 0.0 }, 2*time.Second, 5*time.Millisecond)
	rels2[0]()
	assert.Equal(t, 1.0, blkGateAMigrated.Budget(ctx), "migrated gate must reflect classifying release immediately")
}

func TestHotReload_DisabledAndClassifyingOnlyPrecheck(t *testing.T) {
	pools := map[string]pipeline.WorkerPoolConfig{"p": {ID: "p", Workers: 1}}
	pol, err := NewTenantPriorityPolicy("disabled", Config{QuotaPrecheckInterval: 0})
	require.NoError(t, err)
	defer pol.Close()
	pol.MergeRequestChannels(nil, pools)
	assert.Nil(t, pol.precheck)

	store := newStubQuotaStore()
	g := flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").WithAttributeValue("t1")
	ch := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 1), WorkerPoolID: "p", Gate: g}
	require.NoError(t, pol.AddRequestChannels([]pipeline.RequestChannel{ch}, pools))
	assert.Equal(t, 1.0, g.Budget(context.Background()))
	assert.Zero(t, store.calls.Load())

	clsPol, err := NewTenantPriorityPolicy("cls-only", Config{QuotaPrecheckInterval: 20 * time.Millisecond})
	require.NoError(t, err)
	defer clsPol.Close()
	clsPol.MergeRequestChannels(nil, pools)
	clsStore := newStubQuotaStore()
	clsGate := flowcontrol.NewQuotaGate(clsStore, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").
		WithAttributeValue("t-cls").WithGatingMode(flowcontrol.GatingModeClassifying)
	clsCh := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 1), WorkerPoolID: "p", Gate: clsGate}
	require.NoError(t, clsPol.AddRequestChannels([]pipeline.RequestChannel{clsCh}, pools))
	assert.Empty(t, clsPol.snapshotPollGates())
	time.Sleep(60 * time.Millisecond)
	assert.Zero(t, clsStore.calls.Load())
}

func TestHotReload_RealRedisFlowBufferedReplacementAndDeletionNoDeadlock(t *testing.T) {
	for _, tc := range []struct {
		name   string
		delete bool
	}{
		{name: "label_change_replacement", delete: false},
		{name: "full_deletion", delete: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mr := miniredis.RunT(t)
			rdb := goredis.NewClient(&goredis.Options{Addr: mr.Addr(), ContextTimeoutEnabled: true})
			t.Cleanup(func() { _ = rdb.Close() })

			gateFactory := flowcontrol.NewGateFactory("")
			t.Cleanup(func() { _ = gateFactory.Close() })

			qCfg := redisflow.SortedSetQueueConfig{
				ID: "q1", QueueName: "q1", WorkerPoolID: "default", IGWBaseURL: "http://gw",
				Labels: map[string]string{"priority": "10"},
				GateConfig: pipeline.GateConfig{
					GateType: "redis-quota",
					GateParams: map[string]any{
						"address": mr.Addr(), "attribute": "team_id", "attribute_value": "t1",
						"mode": "concurrency", "limit": 3, "window": "1m", "prefix": "q:",
					},
				},
			}
			cfg := redisflow.SortedSetConfig{
				URL: "redis://" + mr.Addr(), PollIntervalMs: 10, BatchSize: 10,
				Queues: []redisflow.SortedSetQueueConfig{qCfg},
			}
			cfg.ApplyDefaults()
			pools := map[string]pipeline.WorkerPoolConfig{"default": {ID: "default", Workers: 1}}
			flow, err := redisflow.NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{pools["default"]}, gateFactory)
			require.NoError(t, err)
			defer flow.Shutdown()

			now := time.Now()
			for i := range 3 {
				ir := api.NewInternalRequest(api.InternalRouting{RequestToken: fmt.Sprintf("tok-%d", i)}, &api.RequestMessage{
					ID: fmt.Sprintf("job-%d", i), Created: now.Unix(), Deadline: now.Add(time.Hour).Unix(),
				})
				raw, merr := json.Marshal(ir)
				require.NoError(t, merr)
				require.NoError(t, rdb.ZAdd(context.Background(), "q1", goredis.Z{Score: float64(now.Unix() + int64(i)), Member: string(raw)}).Err())
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			pol, err := NewTenantPriorityPolicy("reload-lock-test", Config{
				Context: ctx, PerQueueBuffer: 1, QuotaPrecheckInterval: 50 * time.Millisecond, DrainTimeout: 200 * time.Millisecond,
			})
			require.NoError(t, err)
			defer pol.Close()
			merged := pol.MergeRequestChannels(flow.RequestChannels(), pools).Channels["default"]
			flow.Start(ctx)

			pm := pol.pools["default"]
			first := recvMsg(t, merged)
			require.Eventually(t, func() bool {
				v, gerr := mr.Get("q:team_id:t1")
				_, _, offering := pm.scheduler.OfferedPrecedence()
				return gerr == nil && v == "3" && offering && pm.scheduler.Buffered() == 1
			}, 3*time.Second, 5*time.Millisecond)

			reconfDone := make(chan error, 1)
			go func() {
				var next []redisflow.SortedSetQueueConfig
				var beforeCommit func([]pipeline.RequestChannel) error
				if !tc.delete {
					updated := qCfg
					updated.Labels = map[string]string{"priority": "5"}
					next = []redisflow.SortedSetQueueConfig{updated}
					beforeCommit = func(added []pipeline.RequestChannel) error {
						return pol.AddRequestChannels(added, pools)
					}
				}
				_, rerr := flow.ReconfigureQueues(next, beforeCommit)
				reconfDone <- rerr
			}()

			select {
			case rerr := <-reconfDone:
				require.NoError(t, rerr)
			case <-time.After(5 * time.Second):
				t.Fatal("ReconfigureQueues deadlocked on queueMu while returning buffered reservation")
			}

			// Complete job-0; evicted jobs must release slots and return to pending (or be re-consumed).
			flow.ResultChannel() <- api.ResultMessage{
				ID:      first.PublicRequest.ReqID(),
				Routing: first.InternalRouting,
				Payload: `{"ok":true}`,
			}

			if tc.delete {
				flow.StopConsuming()
				require.Eventually(t, func() bool {
					v, gerr := mr.Get("q:team_id:t1")
					pending, perr := rdb.ZCard(context.Background(), "q1").Result()
					return gerr == nil && v == "0" && perr == nil && pending == 2
				}, 3*time.Second, 10*time.Millisecond, "deleted queue must release all slots and return both buffered claims")
			} else {
				// Replacement queue must continue consuming the returned jobs cleanly.
				second := recvMsg(t, merged)
				third := recvMsg(t, merged)
				for _, m := range []pipeline.EmbelishedRequestMessage{second, third} {
					flow.ResultChannel() <- api.ResultMessage{
						ID:      m.PublicRequest.ReqID(),
						Routing: m.InternalRouting,
						Payload: `{"ok":true}`,
					}
				}
				flow.StopConsuming()
				require.Eventually(t, func() bool {
					v, gerr := mr.Get("q:team_id:t1")
					return gerr == nil && v == "0"
				}, 3*time.Second, 10*time.Millisecond, "replacement queue must finish re-consumed jobs and free all slots")
			}
		})
	}
}

func TestGracefulShutdown_DelayedRedisCleanupCompletesBeforeShutdownClosesClient(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := goredis.NewClient(&goredis.Options{Addr: mr.Addr(), ContextTimeoutEnabled: true})
	t.Cleanup(func() { _ = rdb.Close() })

	var delayArmed atomic.Bool
	mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
		if !delayArmed.Load() {
			return false
		}
		if !strings.EqualFold(cmd, "EVALSHA") && !strings.EqualFold(cmd, "EVAL") {
			return false
		}
		for _, a := range args {
			if a == "q1:claimed" {
				time.Sleep(650 * time.Millisecond)
				return false
			}
		}
		return false
	})
	t.Cleanup(func() { mr.Server().SetPreHook(nil) })

	gateFactory := flowcontrol.NewGateFactory("")
	t.Cleanup(func() { _ = gateFactory.Close() })

	cfg := redisflow.SortedSetConfig{
		URL: "redis://" + mr.Addr(), PollIntervalMs: 10, BatchSize: 10,
		Queues: []redisflow.SortedSetQueueConfig{{
			ID: "q1", QueueName: "q1", WorkerPoolID: "default", IGWBaseURL: "http://gw",
			GateConfig: pipeline.GateConfig{
				GateType: "redis-quota",
				GateParams: map[string]any{
					"address": mr.Addr(), "attribute": "team_id", "attribute_value": "t1",
					"mode": "concurrency", "limit": 3, "window": "1m", "prefix": "q:",
				},
			},
		}},
	}
	cfg.ApplyDefaults()
	flow, err := redisflow.NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, gateFactory)
	require.NoError(t, err)

	now := time.Now()
	for i := range 3 {
		ir := api.NewInternalRequest(api.InternalRouting{RequestToken: fmt.Sprintf("tok-%d", i)}, &api.RequestMessage{
			ID: fmt.Sprintf("job-%d", i), Created: now.Unix(), Deadline: now.Add(time.Hour).Unix(),
		})
		raw, merr := json.Marshal(ir)
		require.NoError(t, merr)
		require.NoError(t, rdb.ZAdd(context.Background(), "q1", goredis.Z{Score: float64(now.Unix() + int64(i)), Member: string(raw)}).Err())
	}

	ctx, cancel := context.WithCancel(context.Background())
	pol, err := NewTenantPriorityPolicy("lag-shutdown-test", Config{
		Context: ctx, PerQueueBuffer: 1, QuotaPrecheckInterval: 50 * time.Millisecond, DrainTimeout: 200 * time.Millisecond,
	})
	require.NoError(t, err)
	merged := pol.MergeRequestChannels(flow.RequestChannels(), map[string]pipeline.WorkerPoolConfig{"default": {ID: "default", Workers: 1}}).Channels["default"]
	flow.Start(ctx)

	pm := pol.pools["default"]
	first := recvMsg(t, merged)
	require.Eventually(t, func() bool {
		v, gerr := mr.Get("q:team_id:t1")
		_, _, offering := pm.scheduler.OfferedPrecedence()
		return gerr == nil && v == "3" && offering && pm.scheduler.Buffered() == 1
	}, 3*time.Second, 5*time.Millisecond)

	// Arm 650ms Redis cleanup lag, stop intake, finish worker at 350ms, wait 100ms idle,
	// then call flow.Shutdown() directly WITHOUT waiting on pm.doneCh.
	delayArmed.Store(true)
	cancel()
	flow.StopConsuming()
	time.Sleep(350 * time.Millisecond)
	flow.ResultChannel() <- api.ResultMessage{
		ID:      first.PublicRequest.ReqID(),
		Routing: first.InternalRouting,
		Payload: `{"ok":true}`,
	}
	time.Sleep(100 * time.Millisecond)
	flow.Shutdown()

	slotsVal, gerr := mr.Get("q:team_id:t1")
	require.NoError(t, gerr)
	assert.Equal(t, "0", slotsVal, "all held slots must be released before flow.Shutdown returns")
	pending, err := rdb.ZCard(context.Background(), "q1").Result()
	require.NoError(t, err)
	assert.EqualValues(t, 2, pending, "both undelivered jobs must return to pending before flow.Shutdown returns")
	claimed, err := rdb.HLen(context.Background(), "q1:claimed").Result()
	require.NoError(t, err)
	assert.Zero(t, claimed)
	idx, err := rdb.ZCard(context.Background(), "q1:claims-idx").Result()
	require.NoError(t, err)
	assert.Zero(t, idx)
}

func TestHotReload_SaturatedDynamicAndUngatedRetirementViaRetiredChannel(t *testing.T) {
	pools := map[string]pipeline.WorkerPoolConfig{"p": {ID: "p", Workers: 1}}
	store := newStubQuotaStore()
	pol, err := NewTenantPriorityPolicy("dyn-retire", Config{PerQueueBuffer: 1, QuotaPrecheckInterval: time.Hour})
	require.NoError(t, err)
	defer pol.Close()
	merged := pol.MergeRequestChannels(nil, pools).Channels["p"]
	pm := pol.pools["p"]

	resCh := pipeline.RequestChannel{
		Channel: make(chan *api.InternalRequest, 128), WorkerPoolID: "p", IGWBaseURL: "http://gw",
		QueueID: "res", Labels: map[string]string{"priority": "1"},
	}
	require.NoError(t, pol.AddRequestChannels([]pipeline.RequestChannel{resCh}, pools))
	resCh.Channel <- makeIR("res-seed", api.ClassificationReserved, nil, nil)
	require.Eventually(t, func() bool {
		ph, _, offering := pm.scheduler.OfferedPrecedence()
		return offering && ph == phaseReserved
	}, 2*time.Second, time.Millisecond)

	const n = 100
	var undelivered atomic.Int64
	retiredChs := make([]chan struct{}, n)
	channels := make([]pipeline.RequestChannel, n)
	for i := range n {
		retiredChs[i] = make(chan struct{})
		gate := pipeline.ConstOpenGate()
		if i < n/2 {
			// Dynamic quota gate (no attribute_value).
			gate = flowcontrol.NewQuotaGate(store, "userid", flowcontrol.QuotaModeConcurrency, 1, 0, "q:")
		}
		channels[i] = pipeline.RequestChannel{
			Channel: make(chan *api.InternalRequest, 2), WorkerPoolID: "p", IGWBaseURL: "http://gw",
			QueueID: fmt.Sprintf("ovf-%d", i), Gate: gate, Labels: map[string]string{"priority": "500"},
			Retired:       retiredChs[i],
			OnUndelivered: func(*api.InternalRequest) { undelivered.Add(1) },
		}
		channels[i].Channel <- makeIR(fmt.Sprintf("ovf-msg-%d", i), api.ClassificationOverflow, nil, nil)
	}
	require.NoError(t, pol.AddRequestChannels(channels, pools))
	require.Eventually(t, func() bool {
		return pm.scheduler.Buffered() == n
	}, 2*time.Second, 2*time.Millisecond)

	for i := range n {
		close(retiredChs[i])
		close(channels[i].Channel)
	}
	require.Eventually(t, func() bool {
		pm.topoMu.Lock()
		entryCount := len(pm.entries)
		pm.topoMu.Unlock()
		pm.scheduler.mu.Lock()
		ovfBuffered := pm.scheduler.overflow.total
		pm.scheduler.mu.Unlock()
		return entryCount == 1 && pm.activeReaders.Load() == 1 && ovfBuffered == 0 && undelivered.Load() == n
	}, 3*time.Second, 5*time.Millisecond)

	stopRes := make(chan struct{})
	var resServed, ovfServed atomic.Int64
	go func() {
		for {
			select {
			case <-stopRes:
				return
			case msg, ok := <-merged:
				if !ok {
					return
				}
				if strings.HasPrefix(msg.PublicRequest.ReqID(), "res-") {
					resServed.Add(1)
				} else {
					ovfServed.Add(1)
				}
			}
		}
	}()
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stopRes:
				return
			case resCh.Channel <- makeIR(fmt.Sprintf("res-%d", i), api.ClassificationReserved, nil, nil):
			}
		}
	}()
	require.Eventually(t, func() bool { return resServed.Load() >= 100 }, 3*time.Second, 2*time.Millisecond)
	close(stopRes)
	assert.Zero(t, ovfServed.Load())
}

func TestHotReload_SharedStaticGateRetireOneOfTwoOwners(t *testing.T) {
	pools := map[string]pipeline.WorkerPoolConfig{"p": {ID: "p", Workers: 1}}
	store := newStubQuotaStore()
	store.used["q:team_id:shared"] = 1
	sharedGate := flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").WithAttributeValue("shared")

	pol, err := NewTenantPriorityPolicy("shared-owner", Config{PerQueueBuffer: 1, QuotaPrecheckInterval: time.Hour})
	require.NoError(t, err)
	defer pol.Close()
	pol.MergeRequestChannels(nil, pools)
	pm := pol.pools["p"]

	resCh := pipeline.RequestChannel{
		Channel: make(chan *api.InternalRequest, 2), WorkerPoolID: "p", IGWBaseURL: "http://gw",
		QueueID: "res", Labels: map[string]string{"priority": "1"},
	}
	require.NoError(t, pol.AddRequestChannels([]pipeline.RequestChannel{resCh}, pools))
	resCh.Channel <- makeIR("res-seed", api.ClassificationReserved, nil, nil)
	require.Eventually(t, func() bool {
		ph, _, offering := pm.scheduler.OfferedPrecedence()
		return offering && ph == phaseReserved
	}, 2*time.Second, time.Millisecond)

	retired1 := make(chan struct{})
	retired2 := make(chan struct{})
	var undel1 atomic.Int64
	ch1 := pipeline.RequestChannel{
		Channel: make(chan *api.InternalRequest, 2), WorkerPoolID: "p", IGWBaseURL: "http://gw",
		QueueID: "owner-1", Gate: sharedGate, Labels: map[string]string{"priority": "500"},
		Retired: retired1, OnUndelivered: func(*api.InternalRequest) { undel1.Add(1) },
	}
	ch2 := pipeline.RequestChannel{
		Channel: make(chan *api.InternalRequest, 2), WorkerPoolID: "p", IGWBaseURL: "http://gw",
		QueueID: "owner-2", Gate: sharedGate, Labels: map[string]string{"priority": "500"},
		Retired: retired2,
	}
	ch1.Channel <- makeIR("ovf-1", api.ClassificationOverflow, nil, nil)
	require.NoError(t, pol.AddRequestChannels([]pipeline.RequestChannel{ch1, ch2}, pools))
	require.Eventually(t, func() bool {
		return pm.scheduler.Buffered() == 1 && sharedGate.Budget(context.Background()) == 0.0
	}, 2*time.Second, 5*time.Millisecond)

	// Retire owner-1 only; owner-2 and sharedGate must stay active and polled.
	close(retired1)
	metrics.RetireGateMetrics(sharedGate)
	close(ch1.Channel)
	require.Eventually(t, func() bool {
		pm.topoMu.Lock()
		cnt := len(pm.entries)
		pm.topoMu.Unlock()
		return cnt == 2 && pm.activeReaders.Load() == 2 && pm.scheduler.Buffered() == 0 && undel1.Load() == 1
	}, 2*time.Second, 5*time.Millisecond)
	assert.False(t, sharedGate.IsRetired())
	assert.Len(t, pol.snapshotPollGates(), 1)
	assert.Equal(t, 0.0, sharedGate.Budget(context.Background()))
}

func TestPolicyScopedPrecheck_RemoveThenAddMigrationInvalidation(t *testing.T) {
	ctx := context.Background()
	pools := map[string]pipeline.WorkerPoolConfig{
		"poolA": {ID: "poolA", Workers: 1},
		"poolB": {ID: "poolB", Workers: 1},
	}
	store := newStubQuotaStore()
	clsGateA := flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").
		WithAttributeValue("mig").WithGatingMode(flowcontrol.GatingModeClassifying)

	pol, err := NewTenantPriorityPolicy("rm-add-mig", Config{QuotaPrecheckInterval: time.Hour})
	require.NoError(t, err)
	defer pol.Close()
	pol.MergeRequestChannels(nil, pools)

	// Start classifying-only in Pool A; acquire 1 slot while delivery stays in-flight (0 batch reads).
	retiredA := make(chan struct{})
	chA := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 1), WorkerPoolID: "poolA", QueueID: "mig-a", Gate: clsGateA, Retired: retiredA}
	require.NoError(t, pol.AddRequestChannels([]pipeline.RequestChannel{chA}, pools))
	var rels []pipeline.GateReleaseFunc
	_, err = clsGateA.Apply(ctx, makeIR("inflight-a", api.ClassificationNone, nil, nil), &rels)
	require.NoError(t, err)
	require.Len(t, rels, 1)
	assert.Empty(t, pol.snapshotPollGates())
	assert.Zero(t, store.calls.Load())

	// Remove Pool A BEFORE Pool B blocking is added.
	close(retiredA)
	metrics.RetireGateMetrics(clsGateA)
	close(chA.Channel)
	require.Eventually(t, func() bool {
		return pol.pools["poolA"].activeReaders.Load() == 0
	}, 2*time.Second, 5*time.Millisecond)

	// Add Pool B blocking on the same (backend, key); it must observe Budget() == 0.0.
	blkGateB := flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").
		WithAttributeValue("mig").WithGatingMode(flowcontrol.GatingModeBlocking)
	chB := pipeline.RequestChannel{Channel: make(chan *api.InternalRequest, 1), WorkerPoolID: "poolB", QueueID: "mig-b", Gate: blkGateB}
	require.NoError(t, pol.AddRequestChannels([]pipeline.RequestChannel{chB}, pools))
	require.Eventually(t, func() bool { return blkGateB.Budget(ctx) == 0.0 }, 2*time.Second, 5*time.Millisecond)

	// Complete Pool A's still-in-flight classifying delivery; Pool B must immediately flip to 1.0.
	rels[0]()
	assert.Equal(t, 1.0, blkGateB.Budget(ctx), "in-flight retired classifying delivery must still invalidate newly added blocking peer")
}

func BenchmarkTenantPriorityScheduler(b *testing.B) {
	runAllActive := func(b *testing.B, tenants int, mixed bool) {
		s := newPoolScheduler("priority")
		entries := make([]*queueEntry, tenants)
		msgs := make([]*api.InternalRequest, tenants)
		for i := range tenants {
			pri := 10
			class := api.ClassificationReserved
			if mixed {
				pri = i % 20
				if i%3 == 0 {
					class = api.ClassificationOverflow
				}
			}
			entries[i] = &queueEntry{
				ch: pipeline.RequestChannel{QueueID: fmt.Sprintf("q-%d", i)}, priority: pri,
				hasStaticPri: true, maxBuf: DefaultPerQueueBuffer, notFullCh: make(chan struct{}, 1),
			}
			msgs[i] = makeIR(fmt.Sprintf("m-%d", i), class, nil, nil)
			s.Enqueue(entries[i], msgs[i])
		}
		seen := make(map[string]struct{}, tenants)
		for range tenants {
			mm, ok := s.TryPop()
			if !ok {
				b.Fatal("expected item")
			}
			seen[mm.chMeta.QueueID] = struct{}{}
			s.Enqueue(mm.entry, mm.ir)
		}
		if !mixed && len(seen) != tenants {
			b.Fatalf("expected %d distinct queues served, got %d", tenants, len(seen))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			mm, _ := s.TryPop()
			s.Enqueue(mm.entry, mm.ir)
		}
	}

	b.Run("100_tenants_all_active_equal_pri", func(b *testing.B) { runAllActive(b, 100, false) })
	b.Run("500_tenants_all_active_equal_pri", func(b *testing.B) { runAllActive(b, 500, false) })
	b.Run("500_tenants_steady_reserved_mixed_pri", func(b *testing.B) { runAllActive(b, 500, true) })

	b.Run("500_tenants_drain_and_refill_mixed_phase", func(b *testing.B) {
		const tenants = 500
		s := newPoolScheduler("priority")
		entries := make([]*queueEntry, tenants)
		msgs := make([]*api.InternalRequest, tenants)
		wantRes, wantOvf := 0, 0
		for i := range tenants {
			class := api.ClassificationReserved
			if i%2 == 1 {
				class = api.ClassificationOverflow
				wantOvf++
			} else {
				wantRes++
			}
			entries[i] = &queueEntry{
				ch: pipeline.RequestChannel{QueueID: fmt.Sprintf("dr-%d", i)}, priority: i % 25,
				hasStaticPri: true, maxBuf: 1, notFullCh: make(chan struct{}, 1),
			}
			msgs[i] = makeIR(fmt.Sprintf("dm-%d", i), class, nil, nil)
		}
		refill := func() {
			for i := range tenants {
				s.Enqueue(entries[i], msgs[i])
			}
		}
		// Verify both reserved and overflow phases drain distinct queues outside timing.
		refill()
		seenRes := make(map[string]struct{}, wantRes)
		seenOvf := make(map[string]struct{}, wantOvf)
		for range tenants {
			mm, ok := s.TryPop()
			if !ok {
				b.Fatal("expected item during mixed-phase drain")
			}
			if mm.phase == phaseReserved {
				seenRes[mm.chMeta.QueueID] = struct{}{}
			} else {
				seenOvf[mm.chMeta.QueueID] = struct{}{}
			}
		}
		if len(seenRes) != wantRes || len(seenOvf) != wantOvf {
			b.Fatalf("expected reserved=%d overflow=%d, got reserved=%d overflow=%d", wantRes, wantOvf, len(seenRes), len(seenOvf))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if s.Buffered() == 0 {
				refill()
			}
			_, _ = s.TryPop()
		}
	})

	b.Run("100_tenants_saturated_concurrent", func(b *testing.B) {
		const tenants = 100
		ctx, cancel := context.WithCancel(context.Background())
		s := newPoolScheduler("priority")
		var wg sync.WaitGroup
		for i := range tenants {
			e := &queueEntry{
				ch: pipeline.RequestChannel{QueueID: fmt.Sprintf("sat-%d", i)}, priority: i % 5,
				hasStaticPri: true, maxBuf: DefaultPerQueueBuffer, notFullCh: make(chan struct{}, 1),
			}
			ir := makeIR(fmt.Sprintf("m-%d", i), api.ClassificationReserved, nil, nil)
			for range DefaultPerQueueBuffer {
				s.Enqueue(e, ir)
			}
			wg.Add(1)
			go func(entry *queueEntry, msg *api.InternalRequest) {
				defer wg.Done()
				for s.WaitSpace(ctx, entry) {
					s.Enqueue(entry, msg)
				}
			}(e, ir)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _ = s.PopOrWait(ctx)
			s.CommitOffer()
		}
		b.StopTimer()
		cancel()
		wg.Wait()
	})
}
