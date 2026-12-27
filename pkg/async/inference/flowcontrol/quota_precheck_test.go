package flowcontrol_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/async/inference/flowcontrol"
	"github.com/llm-d/llm-d-async/pkg/metrics"
	redisgate "github.com/llm-d/llm-d-async/pkg/redis"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeBatchStore struct {
	mu           sync.Mutex
	slotUsed     map[string]int64
	rateUsed     map[string]int64
	err          error
	slotReleases int
	onCheck      func(slots, rates []int64)
}

func (f *fakeBatchStore) AcquireSlot(_ context.Context, key string, limit int) (func(), bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.slotUsed == nil {
		f.slotUsed = make(map[string]int64)
	}
	if f.slotUsed[key] >= int64(limit) {
		return nil, false, nil
	}
	f.slotUsed[key]++
	return func() {
		f.mu.Lock()
		f.slotUsed[key]--
		f.slotReleases++
		f.mu.Unlock()
	}, true, nil
}

func (f *fakeBatchStore) Admit(_ context.Context, key string, limit int, _ time.Duration) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.rateUsed == nil {
		f.rateUsed = make(map[string]int64)
	}
	if f.rateUsed[key] >= int64(limit) {
		return false, nil
	}
	f.rateUsed[key]++
	return true, nil
}

func (f *fakeBatchStore) CheckUsageBatch(_ context.Context, slotKeys, rateKeys []string, _ []time.Duration) ([]int64, []int64, error) {
	f.mu.Lock()
	cb := f.onCheck
	err := f.err
	slots := make([]int64, len(slotKeys))
	for i, k := range slotKeys {
		slots[i] = f.slotUsed[k]
	}
	rates := make([]int64, len(rateKeys))
	for i, k := range rateKeys {
		rates[i] = f.rateUsed[k]
	}
	f.mu.Unlock()
	if cb != nil {
		cb(slots, rates)
	}
	if err != nil {
		return nil, nil, err
	}
	return slots, rates, nil
}

type unsupportedStore struct {
	used map[string]int64
}

func (u *unsupportedStore) AcquireSlot(context.Context, string, int) (func(), bool, error) {
	return func() {}, true, nil
}
func (u *unsupportedStore) Admit(context.Context, string, int, time.Duration) (bool, error) {
	return true, nil
}

type uncomparableBatchStore struct {
	tags  []string
	check func(slotKeys, rateKeys []string, rateWindows []time.Duration) ([]int64, []int64, error)
}

func (u uncomparableBatchStore) AcquireSlot(context.Context, string, int) (func(), bool, error) {
	return nil, true, nil
}
func (u uncomparableBatchStore) Admit(context.Context, string, int, time.Duration) (bool, error) {
	return true, nil
}
func (u uncomparableBatchStore) CheckUsageBatch(_ context.Context, s, r []string, w []time.Duration) ([]int64, []int64, error) {
	return u.check(s, r, w)
}

// dynamicUncomparableStore is statically comparable (field is any) but holds
// a runtime-unhashable []string value.
type dynamicUncomparableStore struct {
	meta  any
	count int64
}

func (d dynamicUncomparableStore) AcquireSlot(context.Context, string, int) (func(), bool, error) {
	return nil, true, nil
}
func (d dynamicUncomparableStore) Admit(context.Context, string, int, time.Duration) (bool, error) {
	return true, nil
}
func (d dynamicUncomparableStore) CheckUsageBatch(_ context.Context, s, _ []string, _ []time.Duration) ([]int64, []int64, error) {
	out := make([]int64, len(s))
	for i := range s {
		out[i] = d.count
	}
	return out, nil, nil
}

type factoryPipelineHook struct {
	dataPipelines atomic.Int64
}

func (h *factoryPipelineHook) DialHook(next goredis.DialHook) goredis.DialHook          { return next }
func (h *factoryPipelineHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook { return next }
func (h *factoryPipelineHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []goredis.Cmder) error {
		handshake := len(cmds) > 0
		for _, c := range cmds {
			if c.Name() != "client" {
				handshake = false
				break
			}
		}
		if !handshake {
			h.dataPipelines.Add(1)
		}
		return next(ctx, cmds)
	}
}

func TestGateFactory_BatchesAllQueuesIntoSinglePipeline(t *testing.T) {
	for _, n := range []int{120, 500} {
		t.Run(fmt.Sprintf("%d_tenants", n), func(t *testing.T) {
			mr := miniredis.RunT(t)
			rdb := goredis.NewClient(&goredis.Options{Addr: mr.Addr(), ContextTimeoutEnabled: true})
			t.Cleanup(func() { _ = rdb.Close() })
			hook := &factoryPipelineHook{}
			rdb.AddHook(hook)

			factory := flowcontrol.NewGateFactory("")
			factory.RegisterRedisClient(rdb, &goredis.UniversalOptions{Addrs: []string{mr.Addr()}})
			t.Cleanup(func() { _ = factory.Close() })

			gates := make([]*flowcontrol.QuotaGate, 0, n)
			cache := flowcontrol.NewQuotaPrecheckCache()
			for i := range n {
				mode := "concurrency"
				window := "0s"
				gating := "blocking"
				if i%3 == 0 {
					mode = "rate-limit"
					window = fmt.Sprintf("%ds", 10+(i%5)*10)
				}
				if i%5 == 0 {
					gating = "classifying"
				}
				g, err := factory.CreateGate(pipeline.GateConfig{
					GateType: "redis-quota",
					GateParams: map[string]any{
						"address":         mr.Addr(),
						"attribute":       "team_id",
						"attribute_value": fmt.Sprintf("t-%d", i),
						"mode":            mode,
						"window":          window,
						"limit":           1,
						"gating_mode":     gating,
					},
				})
				require.NoError(t, err)
				for _, qg := range flowcontrol.FindStaticQuotas(g) {
					qg.BindPrecheck(cache)
					gates = append(gates, qg)
				}
			}
			require.NoError(t, mr.Set("quota:team_id:t-1", "1"))
			require.NoError(t, cache.Refresh(context.Background(), gates))
			assert.EqualValues(t, 1, hook.dataPipelines.Load(), "GateFactory-created gates sharing one client must collapse into 1 pipeline")
			assert.Equal(t, 0.0, gates[1].Budget(context.Background()))
			assert.Equal(t, 1.0, gates[2].Budget(context.Background()))
		})
	}
}

func TestQuotaPrecheckCache_CrossBackendIsolationAndUnsupportedStore(t *testing.T) {
	mrA := miniredis.RunT(t)
	mrB := miniredis.RunT(t)
	clientA := goredis.NewClient(&goredis.Options{Addr: mrA.Addr(), ContextTimeoutEnabled: true})
	clientB := goredis.NewClient(&goredis.Options{Addr: mrB.Addr(), ContextTimeoutEnabled: true})
	t.Cleanup(func() { _ = clientA.Close(); _ = clientB.Close() })
	require.NoError(t, mrB.Set("quota:userid:A", "1")) // A empty, B full

	storeA := redisgate.NewQuotaStore(clientA, time.Minute)
	storeB := redisgate.NewQuotaStore(clientB, time.Minute)
	unsup := &unsupportedStore{used: map[string]int64{"quota:userid:A": 99}}

	gateA := flowcontrol.NewQuotaGate(storeA, "userid", flowcontrol.QuotaModeConcurrency, 1, 0, "quota:").WithAttributeValue("A")
	gateB := flowcontrol.NewQuotaGate(storeB, "userid", flowcontrol.QuotaModeConcurrency, 1, 0, "quota:").WithAttributeValue("A")
	gateU := flowcontrol.NewQuotaGate(unsup, "userid", flowcontrol.QuotaModeConcurrency, 1, 0, "quota:").WithAttributeValue("A")

	cache := flowcontrol.NewQuotaPrecheckCache()
	for _, g := range []*flowcontrol.QuotaGate{gateA, gateB, gateU} {
		g.BindPrecheck(cache)
	}

	// Both registration orders must isolate empty A from full B and leave unsupported open.
	require.NoError(t, cache.Refresh(context.Background(), []*flowcontrol.QuotaGate{gateA, gateB, gateU}))
	assert.Equal(t, 1.0, gateA.Budget(context.Background()))
	assert.Equal(t, 0.0, gateB.Budget(context.Background()))
	assert.Equal(t, 1.0, gateU.Budget(context.Background()))

	require.NoError(t, cache.Refresh(context.Background(), []*flowcontrol.QuotaGate{gateB, gateA, gateU}))
	assert.Equal(t, 1.0, gateA.Budget(context.Background()))
	assert.Equal(t, 0.0, gateB.Budget(context.Background()))
	assert.Equal(t, 1.0, gateU.Budget(context.Background()))

	// Failing A must leave A open without affecting full B.
	mrA.Close()
	err := cache.Refresh(context.Background(), []*flowcontrol.QuotaGate{gateA, gateB, gateU})
	require.Error(t, err)
	assert.Equal(t, 1.0, gateA.Budget(context.Background()))
	assert.Equal(t, 0.0, gateB.Budget(context.Background()))
	assert.Equal(t, 1.0, gateU.Budget(context.Background()))
}

func TestQuotaPrecheckCache_SlowBackendDoesNotBlockHealthySibling(t *testing.T) {
	slow := &fakeBatchStore{
		slotUsed: map[string]int64{"q:team_id:slow": 1},
		onCheck: func(_, _ []int64) {
			time.Sleep(150 * time.Millisecond)
		},
	}
	healthy := &fakeBatchStore{slotUsed: map[string]int64{"q:team_id:ok": 1}}

	gSlow := flowcontrol.NewQuotaGate(slow, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").WithAttributeValue("slow")
	gHealthy := flowcontrol.NewQuotaGate(healthy, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").WithAttributeValue("ok")
	cache := flowcontrol.NewQuotaPrecheckCache()
	gSlow.BindPrecheck(cache)
	gHealthy.BindPrecheck(cache)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := cache.Refresh(ctx, []*flowcontrol.QuotaGate{gSlow, gHealthy})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, 1.0, gSlow.Budget(context.Background()), "late expired backend result must be discarded")
	assert.Equal(t, 0.0, gHealthy.Budget(context.Background()), "healthy sibling completing in time must still publish")
}

func TestQuotaPrecheckCache_HealthyBackendPublishesBeforeSlowSibling(t *testing.T) {
	slowEntered := make(chan struct{})
	releaseSlow := make(chan struct{})
	slow := &fakeBatchStore{
		slotUsed: map[string]int64{"q:team_id:slow": 1},
		onCheck: func(_, _ []int64) {
			close(slowEntered)
			<-releaseSlow
		},
	}
	healthy := &fakeBatchStore{slotUsed: map[string]int64{"q:team_id:ok": 1}}

	gSlow := flowcontrol.NewQuotaGate(slow, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").WithAttributeValue("slow")
	gHealthy := flowcontrol.NewQuotaGate(healthy, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").WithAttributeValue("ok")
	cache := flowcontrol.NewQuotaPrecheckCache()
	gSlow.BindPrecheck(cache)
	gHealthy.BindPrecheck(cache)

	// Prime healthy backend to 0.0 (full), then flip it to 0 used (1.0 open).
	require.NoError(t, cache.Refresh(context.Background(), []*flowcontrol.QuotaGate{gHealthy}))
	require.Equal(t, 0.0, gHealthy.Budget(context.Background()))
	healthy.mu.Lock()
	healthy.slotUsed["q:team_id:ok"] = 0
	healthy.mu.Unlock()

	refreshDone := make(chan error, 1)
	go func() {
		rctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		refreshDone <- cache.Refresh(rctx, []*flowcontrol.QuotaGate{gSlow, gHealthy})
	}()
	<-slowEntered

	// Healthy backend must publish 1.0 BEFORE slow backend barrier is released.
	require.Eventually(t, func() bool {
		return gHealthy.Budget(context.Background()) == 1.0
	}, time.Second, time.Millisecond, "healthy sibling must publish independently of blocked slow backend")

	err := <-refreshDone
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, 1.0, gSlow.Budget(context.Background()), "timed-out slow backend must fail open")
	close(releaseSlow)
}

type countingUncooperativeStore struct {
	calls   atomic.Int64
	entered chan struct{}
	release chan struct{}
	used    atomic.Int64
}

func (c *countingUncooperativeStore) AcquireSlot(context.Context, string, int) (func(), bool, error) {
	return nil, true, nil
}
func (c *countingUncooperativeStore) Admit(context.Context, string, int, time.Duration) (bool, error) {
	return true, nil
}
func (c *countingUncooperativeStore) CheckUsageBatch(_ context.Context, slotKeys, _ []string, _ []time.Duration) ([]int64, []int64, error) {
	if c.calls.Add(1) == 1 {
		close(c.entered)
		<-c.release
	}
	out := make([]int64, len(slotKeys))
	for i := range slotKeys {
		out[i] = c.used.Load()
	}
	return out, nil, nil
}

func TestQuotaPrecheckCache_SingleFlightPreventsUncooperativePileup(t *testing.T) {
	store := &countingUncooperativeStore{entered: make(chan struct{}), release: make(chan struct{})}
	store.used.Store(1)
	g := flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").WithAttributeValue("hung")
	cache := flowcontrol.NewQuotaPrecheckCache()
	g.BindPrecheck(cache)

	for i := range 5 {
		rctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		err := cache.Refresh(rctx, []*flowcontrol.QuotaGate{g})
		cancel()
		if i == 0 {
			require.ErrorIs(t, err, context.DeadlineExceeded)
			<-store.entered
		} else {
			require.NoError(t, err)
		}
		assert.Equal(t, 1.0, g.Budget(context.Background()), "in-flight uncooperative backend must fail open")
	}
	assert.EqualValues(t, 1, store.calls.Load(), "single-flight must prevent duplicate goroutines for hung backend")

	close(store.release)
	require.Eventually(t, func() bool {
		return cache.Refresh(context.Background(), []*flowcontrol.QuotaGate{g}) == nil && g.Budget(context.Background()) == 0.0
	}, time.Second, 5*time.Millisecond)
}

func TestQuotaPrecheckCache_ConsecutiveRefreshNeverFailsOpen(t *testing.T) {
	store := &fakeBatchStore{slotUsed: map[string]int64{"q:team_id:full": 1}}
	g := flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").WithAttributeValue("full")
	cache := flowcontrol.NewQuotaPrecheckCache()
	g.BindPrecheck(cache)

	ctx := context.Background()
	gates := []*flowcontrol.QuotaGate{g}
	falseOpens := 0
	for range 30000 {
		require.NoError(t, cache.Refresh(ctx, gates))
		if g.Budget(ctx) != 0.0 {
			falseOpens++
		}
	}
	assert.Zero(t, falseOpens, "completed refresh must clear inFlight strictly before signaling done")
}

func TestQuotaPrecheckCache_ConcurrentEmptyRefreshAndReaddCannotPublishStaleFull(t *testing.T) {
	for range 20 {
		entered := make(chan struct{})
		release := make(chan struct{})
		var first atomic.Bool
		first.Store(true)
		store := &fakeBatchStore{
			slotUsed: map[string]int64{"q:team_id:k": 1},
			onCheck: func(_, _ []int64) {
				if first.CompareAndSwap(true, false) {
					close(entered)
					<-release
				}
			},
		}
		g := flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").WithAttributeValue("k")
		cache := flowcontrol.NewQuotaPrecheckCache()
		g.BindPrecheck(cache)

		ctx := context.Background()
		doneA := make(chan error, 1)
		go func() {
			doneA <- cache.Refresh(ctx, []*flowcontrol.QuotaGate{g})
		}()
		<-entered

		// Local release drops usage to 0 and invalidates while Refresh A holds stale full=1.
		store.mu.Lock()
		store.slotUsed["q:team_id:k"] = 0
		store.mu.Unlock()
		bk, ok := g.BackendKey()
		require.True(t, ok)
		cache.Invalidate(bk, "q:team_id:k")

		// Concurrent empty refresh followed by re-add refresh before Refresh A completes.
		require.NoError(t, cache.Refresh(ctx, nil))
		require.NoError(t, cache.Refresh(ctx, []*flowcontrol.QuotaGate{g}))

		close(release)
		require.NoError(t, <-doneA)
		assert.Equal(t, 1.0, g.Budget(ctx), "removed busy generation must never republish stale full usage")
	}

	// Partial key-set change must preserve invalidations for keys still publishable by an active read.
	t.Run("partial_key_set_retains_invalidation", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		var first atomic.Bool
		first.Store(true)
		store := &fakeBatchStore{
			slotUsed: map[string]int64{"q:team_id:k1": 1, "q:team_id:k2": 1},
			onCheck: func(_, _ []int64) {
				if first.CompareAndSwap(true, false) {
					close(entered)
					<-release
				}
			},
		}
		g1 := flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").WithAttributeValue("k1")
		g2 := flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").WithAttributeValue("k2")
		cache := flowcontrol.NewQuotaPrecheckCache()
		g1.BindPrecheck(cache)
		g2.BindPrecheck(cache)

		ctx := context.Background()
		doneA := make(chan error, 1)
		go func() {
			doneA <- cache.Refresh(ctx, []*flowcontrol.QuotaGate{g1, g2})
		}()
		<-entered

		store.mu.Lock()
		store.slotUsed["q:team_id:k2"] = 0
		store.mu.Unlock()
		bk, ok := g2.BackendKey()
		require.True(t, ok)
		cache.Invalidate(bk, "q:team_id:k2")

		// Refresh with only g1 (backend remains active & publishable) must NOT prune k2's invalidation.
		require.NoError(t, cache.Refresh(ctx, []*flowcontrol.QuotaGate{g1}))

		close(release)
		require.NoError(t, <-doneA)
		assert.Equal(t, 1.0, g2.Budget(ctx), "invalidation for k2 must protect against older publishable read A")
		assert.Equal(t, 0.0, g1.Budget(ctx))
	})
}

func TestQuotaGate_StaticAttributeValueAntiSpoofingAndDuplicateRelease(t *testing.T) {
	s := miniredis.RunT(t)
	rdb := goredis.NewClient(&goredis.Options{Addr: s.Addr(), ContextTimeoutEnabled: true})
	t.Cleanup(func() { _ = rdb.Close() })
	store := redisgate.NewQuotaStore(rdb, 10*time.Second)

	factory := flowcontrol.NewGateFactory("")
	gate, err := factory.CreateGate(pipeline.GateConfig{
		GateType: "redis-quota",
		GateParams: map[string]any{
			"address":         s.Addr(),
			"attribute":       "team_id",
			"attribute_value": "team-alpha",
			"mode":            "concurrency",
			"limit":           2,
			"prefix":          "q:",
			"gating_mode":     "blocking",
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = factory.Close() })

	first := apply(t, gate, nil)
	second := apply(t, gate, map[string]string{"team_id": "team-other"})
	require.Equal(t, pipeline.ActionContinue, first.verdict.Action)
	require.Equal(t, pipeline.ActionContinue, second.verdict.Action)
	val, err := s.Get("q:team_id:team-alpha")
	require.NoError(t, err)
	require.Equal(t, "2", val)

	// Duplicate concurrent calls to first.release() must decrement only once.
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			first.release()
		}()
	}
	wg.Wait()
	val, err = s.Get("q:team_id:team-alpha")
	require.NoError(t, err)
	assert.Equal(t, "1", val, "duplicate release must not free slot 2")
	second.release()

	// ClassificationScope ignores metadata when attribute_value is static.
	qg := flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").
		WithAttributeValue("team-alpha").
		WithGatingMode(flowcontrol.GatingModeClassifying)
	assert.Equal(t, "1:team-alpha", qg.ClassificationScope(api.NewInternalRequest(api.InternalRouting{}, &api.RequestMessage{
		Metadata: map[string]string{"team_id": "spoofed"},
	})))
}

func TestFindStaticQuotas_AndRetirement(t *testing.T) {
	store := &fakeBatchStore{slotUsed: map[string]int64{"quota:team_id:team-a": 2}}
	slotGate := flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeConcurrency, 2, 0, "quota:").WithAttributeValue("team-a")
	rateGate := flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeRateLimit, 5, time.Minute, "rate:").WithAttributeValue("team-a")
	dynGate := flowcontrol.NewQuotaGate(store, "userid", flowcontrol.QuotaModeRateLimit, 5, time.Minute, "dyn:")
	wrapped := flowcontrol.NewWaitOnRefuseGate(flowcontrol.NewTierPriorityAdmissionGate(rateGate, "tier"))
	comp := flowcontrol.NewCompositeGate(slotGate, dynGate, wrapped)

	found := flowcontrol.FindStaticQuotas(comp)
	require.Len(t, found, 2)
	assert.Same(t, slotGate, found[0])
	assert.Same(t, rateGate, found[1])

	cache := flowcontrol.NewQuotaPrecheckCache()
	slotGate.BindPrecheck(cache)
	require.NoError(t, cache.Refresh(context.Background(), found))
	assert.Equal(t, 0.0, slotGate.Budget(context.Background()))

	metrics.RetireGateMetrics(comp)
	assert.True(t, slotGate.IsRetired())
	assert.True(t, rateGate.IsRetired())
	assert.Equal(t, 1.0, slotGate.Budget(context.Background()), "retired gate must fail open")
	require.NoError(t, cache.Refresh(context.Background(), found))

	// Refcounted retirement for pointer-reusing reloads (PR #662 semantics).
	shared := flowcontrol.NewQuotaGate(store, "team_id", flowcontrol.QuotaModeConcurrency, 2, 0, "quota:").WithAttributeValue("team-a")
	var notified atomic.Int64
	unreg1 := shared.AttachOwner(func() { notified.Add(1) })
	_ = shared.AttachOwner(func() { notified.Add(1) })
	unreg1()
	metrics.RetireGateMetrics(shared)
	assert.False(t, shared.IsRetired(), "surviving owner must keep shared gate active")
	assert.Zero(t, notified.Load())
	metrics.RetireGateMetrics(shared)
	assert.True(t, shared.IsRetired(), "final owner retirement must retire shared gate")
	assert.EqualValues(t, 1, notified.Load(), "only surviving listener must fire once")
}

func TestQuotaPrecheckCache_UncomparableAndTypedNilStoresDoNotPanic(t *testing.T) {
	s1 := uncomparableBatchStore{
		tags:  []string{"a"},
		check: func(_, _ []string, _ []time.Duration) ([]int64, []int64, error) { return []int64{1}, nil, nil },
	}
	s2 := dynamicUncomparableStore{meta: []string{"unhashable"}, count: 1}
	var typedNil *redisgate.QuotaStore
	emptyRedisStore := &redisgate.QuotaStore{}

	g1 := flowcontrol.NewQuotaGate(s1, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").WithAttributeValue("t1")
	g2 := flowcontrol.NewQuotaGate(s2, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").WithAttributeValue("t2")
	gNil := flowcontrol.NewQuotaGate(typedNil, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").WithAttributeValue("t3")
	gEmpty := flowcontrol.NewQuotaGate(emptyRedisStore, "team_id", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").WithAttributeValue("t4")

	cache := flowcontrol.NewQuotaPrecheckCache()
	for _, g := range []*flowcontrol.QuotaGate{g1, g2, gNil, gEmpty} {
		g.BindPrecheck(cache)
	}
	require.NoError(t, cache.Refresh(context.Background(), []*flowcontrol.QuotaGate{g1, g2, gNil, gEmpty}))
	assert.Equal(t, 0.0, g1.Budget(context.Background()))
	assert.Equal(t, 0.0, g2.Budget(context.Background()))
	assert.Equal(t, 1.0, gNil.Budget(context.Background()))
	assert.Equal(t, 1.0, gEmpty.Budget(context.Background()))
}

type blockingCaptureStore struct {
	used    atomic.Int64
	read    chan int64
	proceed chan struct{}
}

func (s *blockingCaptureStore) AcquireSlot(context.Context, string, int) (func(), bool, error) {
	s.used.Add(1)
	var once sync.Once
	return func() {
		once.Do(func() { s.used.Add(-1) })
	}, true, nil
}

func (s *blockingCaptureStore) Admit(context.Context, string, int, time.Duration) (bool, error) {
	return true, nil
}

func (s *blockingCaptureStore) CheckUsageBatch(_ context.Context, slotKeys, _ []string, _ []time.Duration) ([]int64, []int64, error) {
	val := s.used.Load()
	select {
	case s.read <- val:
	default:
	}
	<-s.proceed
	slots := make([]int64, len(slotKeys))
	for i := range slots {
		slots[i] = val
	}
	return slots, nil, nil
}

func TestQuotaPrecheckCache_PartialRefreshPreservesInvalidation(t *testing.T) {
	cache := flowcontrol.NewQuotaPrecheckCache()
	ctx := context.Background()
	s := &blockingCaptureStore{read: make(chan int64, 1), proceed: make(chan struct{})}
	other := &blockingCaptureStore{read: make(chan int64, 1), proceed: make(chan struct{})}

	mk := func(store *blockingCaptureStore, v string) *flowcontrol.QuotaGate {
		g := flowcontrol.NewQuotaGate(store, "userid", flowcontrol.QuotaModeConcurrency, 1, 0, "q:").WithAttributeValue(v)
		g.BindPrecheck(cache)
		return g
	}
	a, b, x := mk(s, "A"), mk(s, "B"), mk(other, "X")

	var rs []pipeline.GateReleaseFunc
	_, err := a.Apply(ctx, &api.InternalRequest{}, &rs)
	require.NoError(t, err)
	require.Len(t, rs, 1)

	start := func(gs ...*flowcontrol.QuotaGate) chan error {
		done := make(chan error, 1)
		go func() { done <- cache.Refresh(ctx, gs) }()
		return done
	}

	first := start(a)
	require.EqualValues(t, 1, <-s.read)
	rs[0]()

	second := start(b, x)
	<-other.read
	require.NoError(t, cache.Refresh(ctx, []*flowcontrol.QuotaGate{a, x}))

	close(s.proceed)
	require.NoError(t, <-first)
	assert.Equal(t, 1.0, a.Budget(ctx))

	close(other.proceed)
	require.NoError(t, <-second)
	assert.Equal(t, 1.0, a.Budget(ctx), "partial refresh settling must not prune invalidation protecting live older snapshot")
}
