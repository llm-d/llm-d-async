package redis

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type recordedPipeline struct {
	names []string
	args  [][]any
}

type pipelineCountHook struct {
	mu    sync.Mutex
	calls []recordedPipeline
}

func (h *pipelineCountHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *pipelineCountHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return next
}
func (h *pipelineCountHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		handshakeOnly := len(cmds) > 0
		names := make([]string, len(cmds))
		args := make([][]any, len(cmds))
		for i, c := range cmds {
			names[i] = c.Name()
			args[i] = c.Args()
			if names[i] != "client" {
				handshakeOnly = false
			}
		}
		if !handshakeOnly {
			h.mu.Lock()
			h.calls = append(h.calls, recordedPipeline{names: names, args: args})
			h.mu.Unlock()
		}
		return next(ctx, cmds)
	}
}

func (h *pipelineCountHook) snapshot() []recordedPipeline {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]recordedPipeline(nil), h.calls...)
}

func newBatchClient(t *testing.T, cluster bool) (*QuotaStore, *miniredis.Miniredis, redis.UniversalClient) {
	t.Helper()
	mr := miniredis.RunT(t)
	var client redis.UniversalClient
	if cluster {
		client = redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{mr.Addr()}, ContextTimeoutEnabled: true})
	} else {
		client = redis.NewClient(&redis.Options{Addr: mr.Addr(), ContextTimeoutEnabled: true})
	}
	t.Cleanup(func() { _ = client.Close() })
	return NewQuotaStore(client, time.Minute), mr, client
}

func TestCheckUsageBatch_SlotsAndRates(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cluster bool
	}{
		{name: "standalone", cluster: false},
		{name: "cluster", cluster: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, mr, client := newBatchClient(t, tc.cluster)
			ctx := context.Background()

			rel1, ok, err := store.AcquireSlot(ctx, "quota:team_id:a", 5)
			require.NoError(t, err)
			require.True(t, ok)
			defer rel1()
			rel2, ok, err := store.AcquireSlot(ctx, "quota:team_id:a", 5)
			require.NoError(t, err)
			require.True(t, ok)
			defer rel2()
			require.NoError(t, mr.Set("quota:team_id:neg", "-3"))

			// Seed rate entries via real Admit() to verify end-to-end key/score parity.
			admitted, err := store.Admit(ctx, "rate:team_id:r", 10, 5*time.Second)
			require.NoError(t, err)
			require.True(t, admitted)
			time.Sleep(350 * time.Millisecond)
			admitted, err = store.Admit(ctx, "rate:team_id:r", 10, 5*time.Second)
			require.NoError(t, err)
			require.True(t, admitted)

			slotKeys := []string{"quota:team_id:a", "quota:team_id:missing", "quota:team_id:neg"}
			rateKeys := []string{"rate:team_id:r", "rate:team_id:r", "rate:team_id:missing"}
			rateWindows := []time.Duration{200 * time.Millisecond, 5 * time.Second, time.Second}

			hook := &pipelineCountHook{}
			client.AddHook(hook)

			slots, rates, err := store.CheckUsageBatch(ctx, slotKeys, rateKeys, rateWindows)
			require.NoError(t, err)
			require.Equal(t, []int64{2, 0, 0}, slots)
			require.Equal(t, []int64{1, 2, 0}, rates)

			calls := hook.snapshot()
			require.NotEmpty(t, calls)
			if !tc.cluster {
				require.Len(t, calls, 1, "standalone batch must use a single pipeline RTT")
				require.Equal(t, []string{"mget", "zcount", "zcount", "zcount"}, calls[0].names)
				for _, idx := range []int{1, 2, 3} {
					minArg, ok := calls[0].args[idx][2].(string)
					require.True(t, ok && strings.HasPrefix(minArg, "("), "zcount lower bound must be exclusive: %v", calls[0].args[idx])
				}
			} else {
				var sawGet, sawMGet bool
				var zcountArgs [][]any
				for _, call := range calls {
					for i, name := range call.names {
						switch name {
						case "get":
							sawGet = true
						case "mget":
							sawMGet = true
						case "zcount":
							zcountArgs = append(zcountArgs, call.args[i])
						}
					}
				}
				require.True(t, sawGet, "cluster mode must use per-key GET commands")
				require.False(t, sawMGet, "cluster mode must never use MGET across unrelated slots")
				require.Len(t, zcountArgs, 3)
				for _, a := range zcountArgs {
					minArg, ok := a[2].(string)
					require.True(t, ok && strings.HasPrefix(minArg, "("), "zcount lower bound must be exclusive: %v", a)
				}
			}
		})
	}
}

func TestCheckUsageBatch_ManyKeysSinglePipeline(t *testing.T) {
	store, mr, client := newBatchClient(t, false)
	hook := &pipelineCountHook{}
	client.AddHook(hook)

	const n = 120
	slotKeys := make([]string, n)
	rateKeys := make([]string, n)
	rateWindows := make([]time.Duration, n)
	for i := range n {
		slotKeys[i] = fmt.Sprintf("quota:team_id:t-%d", i)
		rateKeys[i] = fmt.Sprintf("rate:team_id:t-%d", i)
		rateWindows[i] = time.Minute
		if i%2 == 0 {
			require.NoError(t, mr.Set(slotKeys[i], fmt.Sprintf("%d", i%5+1)))
			ok, err := store.Admit(context.Background(), rateKeys[i], 10, time.Minute)
			require.NoError(t, err)
			require.True(t, ok)
		}
	}

	slots, rates, err := store.CheckUsageBatch(context.Background(), slotKeys, rateKeys, rateWindows)
	require.NoError(t, err)
	require.Len(t, slots, n)
	require.Len(t, rates, n)
	require.Len(t, hook.snapshot(), 1, "120 tenants must execute in exactly 1 pipeline RTT")
	for i := range n {
		if i%2 == 0 {
			require.Equal(t, int64(i%5+1), slots[i])
			require.Equal(t, int64(1), rates[i])
		} else {
			require.Zero(t, slots[i])
			require.Zero(t, rates[i])
		}
	}
}

func TestCheckUsageBatch_EdgeCasesAndErrors(t *testing.T) {
	t.Run("empty slices skip redis", func(t *testing.T) {
		store, _, client := newBatchClient(t, false)
		hook := &pipelineCountHook{}
		client.AddHook(hook)

		slots, rates, err := store.CheckUsageBatch(context.Background(), nil, nil, nil)
		require.NoError(t, err)
		require.Nil(t, slots)
		require.Nil(t, rates)
		require.Empty(t, hook.snapshot())
	})

	t.Run("nil store and client rejected", func(t *testing.T) {
		var nilStore *QuotaStore
		require.Nil(t, nilStore.BatchGroupKey())
		_, _, err := nilStore.CheckUsageBatch(context.Background(), []string{"k1"}, nil, nil)
		require.ErrorContains(t, err, "nil")
		_, _, err = (&QuotaStore{}).CheckUsageBatch(context.Background(), []string{"k1"}, nil, nil)
		require.ErrorContains(t, err, "nil")
	})

	t.Run("mismatched rate slices", func(t *testing.T) {
		store, _, _ := newBatchClient(t, false)
		_, _, err := store.CheckUsageBatch(context.Background(), nil, []string{"r1", "r2"}, []time.Duration{time.Second})
		require.ErrorContains(t, err, "does not match")
	})

	t.Run("non-positive rate window", func(t *testing.T) {
		store, _, _ := newBatchClient(t, false)
		_, _, err := store.CheckUsageBatch(context.Background(), nil, []string{"r1"}, []time.Duration{0})
		require.ErrorContains(t, err, "positive window")
	})

	t.Run("canceled context", func(t *testing.T) {
		store, _, _ := newBatchClient(t, false)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, _, err := store.CheckUsageBatch(ctx, []string{"k1"}, nil, nil)
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("closed redis propagates error", func(t *testing.T) {
		store, mr, _ := newBatchClient(t, false)
		mr.Close()
		_, _, err := store.CheckUsageBatch(context.Background(), []string{"k1"}, nil, nil)
		require.Error(t, err)
	})

	t.Run("missing key followed by later error surfaces error", func(t *testing.T) {
		for _, cluster := range []bool{false, true} {
			store, mr, _ := newBatchClient(t, cluster)
			require.NoError(t, mr.Set("quota:team_id:bad", "not-an-int"))
			_, _, err := store.CheckUsageBatch(context.Background(), []string{"quota:team_id:missing", "quota:team_id:bad"}, nil, nil)
			require.ErrorContains(t, err, "parse counter")
		}
	})
}

func TestCheckUsageBatch_RespectsContextDeadlineWithoutContextTimeoutEnabled(t *testing.T) {
	mr := miniredis.RunT(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	var delayNext sync.Mutex
	armed := false
	go func() {
		for {
			conn, aerr := ln.Accept()
			if aerr != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				up, derr := net.Dial("tcp", mr.Addr())
				if derr != nil {
					return
				}
				defer up.Close()
				go func() { _, _ = io.Copy(up, c) }()
				buf := make([]byte, 4096)
				for {
					n, rerr := up.Read(buf)
					if n > 0 {
						delayNext.Lock()
						shouldDelay := armed
						delayNext.Unlock()
						if shouldDelay {
							time.Sleep(450 * time.Millisecond)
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

	// Plain client without ContextTimeoutEnabled to prove quota_batch.go enforces ctx deadline.
	rdb := redis.NewClient(&redis.Options{Addr: ln.Addr().String(), ContextTimeoutEnabled: false, MaxRetries: -1})
	t.Cleanup(func() { _ = rdb.Close() })
	require.NoError(t, rdb.Set(context.Background(), "quota:team_id:slow", "1", 0).Err())

	// Warm up tightRDB before arming delay so the handshake is not delayed.
	tightRDB := redis.NewClient(&redis.Options{Addr: ln.Addr().String(), ContextTimeoutEnabled: false, ReadTimeout: 80 * time.Millisecond, MaxRetries: -1})
	t.Cleanup(func() { _ = tightRDB.Close() })
	require.NoError(t, tightRDB.Ping(context.Background()).Err())

	delayNext.Lock()
	armed = true
	delayNext.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, _, err = NewQuotaStore(rdb, time.Minute).CheckUsageBatch(ctx, []string{"quota:team_id:slow"}, nil, nil)
	elapsed := time.Since(start)
	require.Error(t, err)
	require.Less(t, elapsed, 350*time.Millisecond, "CheckUsageBatch must abort near ctx deadline, not wait for slow reply")

	// A tighter client ReadTimeout must not be loosened by a longer ctx deadline.
	longCtx, longCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer longCancel()
	start = time.Now()
	_, _, err = NewQuotaStore(tightRDB, time.Minute).CheckUsageBatch(longCtx, []string{"quota:team_id:slow"}, nil, nil)
	elapsed = time.Since(start)
	require.Error(t, err)
	require.Less(t, elapsed, 350*time.Millisecond, "CheckUsageBatch must not loosen a tighter client ReadTimeout")
}

func TestBeginReleaseShutdown_TighteningAndCancelledMonotonicity(t *testing.T) {
	t.Run("tightening_deadlines", func(t *testing.T) {
		ctx := context.Background()
		mr := miniredis.RunT(t)
		c := redis.NewClient(&redis.Options{Addr: mr.Addr(), ContextTimeoutEnabled: true, ReadTimeout: 3 * time.Second, MaxRetries: -1})
		t.Cleanup(func() { _ = c.Close() })
		s := NewQuotaStore(c, time.Minute)
		rel, ok, err := s.AcquireSlot(ctx, "slot", 1)
		require.NoError(t, err)
		require.True(t, ok)

		entered, allow := make(chan struct{}), make(chan struct{})
		t.Cleanup(func() { close(allow) })
		var once sync.Once
		mr.Server().SetPreHook(func(_ *server.Peer, cmd string, args ...string) bool {
			if strings.EqualFold(cmd, "eval") {
				once.Do(func() { close(entered) })
				<-allow
			}
			return false
		})

		a, ca := context.WithTimeout(ctx, 2*time.Second)
		defer ca()
		s.BeginReleaseShutdown(a)
		done := make(chan struct{})
		go func() { defer close(done); rel() }()
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("release did not start")
		}

		b, cb := context.WithTimeout(ctx, 750*time.Millisecond)
		defer cb()
		s.BeginReleaseShutdown(b)
		shortest, cs := context.WithTimeout(ctx, 80*time.Millisecond)
		defer cs()
		at := time.Now()
		s.BeginReleaseShutdown(shortest)

		var wg sync.WaitGroup
		for range 16 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				s.BeginReleaseShutdown(a)
				s.BeginReleaseShutdown(shortest)
			}()
		}
		wg.Wait()

		select {
		case <-done:
		case <-time.After(1500 * time.Millisecond):
			t.Fatal("release did not honor tightest 80ms deadline")
		}
		assert.Less(t, time.Since(at), 350*time.Millisecond)
	})

	t.Run("cancelled_then_live_stays_cancelled", func(t *testing.T) {
		ctx := context.Background()
		s := NewQuotaStore(nil, time.Minute)
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		s.BeginReleaseShutdown(canceled)
		require.ErrorIs(t, s.releaseBaseContext().Err(), context.Canceled)

		live, stop := context.WithTimeout(ctx, 2*time.Second)
		defer stop()
		s.BeginReleaseShutdown(live)
		assert.ErrorIs(t, s.releaseBaseContext().Err(), context.Canceled)
	})
}

func TestNewShutdownClusterClient_PreservesOptionsWithoutMutatingCaller(t *testing.T) {
	tlsConf := &tls.Config{MinVersion: tls.VersionTLS12}
	slotsFn := func(context.Context) ([]redis.ClusterSlot, error) { return nil, nil }
	cc := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:           []string{"127.0.0.1:6379"},
		Username:        "example",
		Password:        "placeholder",
		TLSConfig:       tlsConf,
		MaxRedirects:    -1,
		MinRetryBackoff: -1,
		MaxRetryBackoff: -1,
		MinIdleConns:    3,
		ClusterSlots:    slotsFn,
	})
	t.Cleanup(func() { _ = cc.Close() })

	clone := newShutdownClusterClient(cc, 120*time.Millisecond)
	t.Cleanup(func() { _ = clone.Close() })

	p, q := cc.Options(), clone.Options()
	require.NotNil(t, p.NewClient)
	require.NotNil(t, q.NewClient)
	assert.Equal(t, 0, q.MaxRedirects)
	assert.Equal(t, p.Username, q.Username)
	assert.Equal(t, p.Password, q.Password)
	assert.Same(t, tlsConf, q.TLSConfig)
	assert.Equal(t, reflect.ValueOf(p.ClusterSlots).Pointer(), reflect.ValueOf(q.ClusterSlots).Pointer())
	assert.Equal(t, reflect.ValueOf(p.NewClient).Pointer(), reflect.ValueOf(q.NewClient).Pointer())
	assert.True(t, q.ContextTimeoutEnabled)
	assert.False(t, p.ContextTimeoutEnabled)
	assert.Zero(t, q.MinIdleConns)
	assert.Equal(t, 3, p.MinIdleConns)
	assert.NotSame(t, &p.Addrs[0], &q.Addrs[0])
	assert.Equal(t, 120*time.Millisecond, q.ReadTimeout)
	assert.Zero(t, q.MinRetryBackoff)
	assert.Zero(t, q.MaxRetryBackoff)
}

func TestClusterRelease_SlowCustomFactoryBounded(t *testing.T) {
	mr := miniredis.RunT(t)
	var calls atomic.Int64
	cc := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:          []string{mr.Addr()},
		MaxRedirects:   -1,
		PoolSize:       1,
		MaxActiveConns: 1,
		PoolTimeout:    80 * time.Millisecond,
		ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
			return []redis.ClusterSlot{{Start: 0, End: 16383, Nodes: []redis.ClusterNode{{Addr: mr.Addr()}}}}, nil
		},
		NewClient: func(opt *redis.Options) *redis.Client {
			if calls.Add(1) > 1 {
				time.Sleep(850 * time.Millisecond)
			}
			return redis.NewClient(opt)
		},
	})
	t.Cleanup(func() { _ = cc.Close() })

	store := NewQuotaStore(cc, time.Minute)
	rel, ok, err := store.AcquireSlot(context.Background(), "slot", 1)
	require.NoError(t, err)
	require.True(t, ok)

	sd, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()
	store.BeginReleaseShutdown(sd)

	start := time.Now()
	rel()
	elapsed := time.Since(start)
	assert.GreaterOrEqual(t, calls.Load(), int64(2))
	assert.Less(t, elapsed, 450*time.Millisecond, "slow custom factory must not block caller past shutdown cleanup bound")
}

type unhashableValueConn struct {
	net.Conn
	tags []string
}

type countingCloseConn struct {
	net.Conn
	calls atomic.Int64
}

func (c *countingCloseConn) Close() error {
	c.calls.Add(1)
	return c.Conn.Close()
}

func TestTrackedReleaseTransport_UnhashableValueConnAndCloseOnce(t *testing.T) {
	t.Run("unhashable_value_conn", func(t *testing.T) {
		mr := miniredis.RunT(t)
		cc := redis.NewClusterClient(&redis.ClusterOptions{
			Addrs:          []string{mr.Addr()},
			MaxRedirects:   -1,
			PoolSize:       1,
			MaxActiveConns: 1,
			PoolTimeout:    80 * time.Millisecond,
			ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
				return []redis.ClusterSlot{{Start: 0, End: 16383, Nodes: []redis.ClusterNode{{Addr: mr.Addr()}}}}, nil
			},
			Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
				conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
				if err != nil {
					return nil, err
				}
				return unhashableValueConn{Conn: conn, tags: []string{"tag"}}, nil
			},
		})
		t.Cleanup(func() { _ = cc.Close() })

		store := NewQuotaStore(cc, time.Minute)
		rel, ok, err := store.AcquireSlot(context.Background(), "slot", 1)
		require.NoError(t, err)
		require.True(t, ok)

		sd, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		store.BeginReleaseShutdown(sd)
		require.NotPanics(t, rel)
		assert.Equal(t, "0", cc.Get(context.Background(), "slot").Val())
	})

	t.Run("interrupt_and_close_once", func(t *testing.T) {
		c1, c2 := net.Pipe()
		t.Cleanup(func() { _ = c2.Close() })
		cc := &countingCloseConn{Conn: c1}
		tr := &trackedReleaseTransport{}
		w, err := tr.wrapDialer(func(context.Context, string, string) (net.Conn, error) { return cc, nil })(context.Background(), "", "")
		require.NoError(t, err)
		tr.interrupt()
		_ = w.Close()
		assert.EqualValues(t, 1, cc.calls.Load())
	})
}
