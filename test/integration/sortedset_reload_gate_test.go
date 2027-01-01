//go:build integration

package integration_test

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/async/inference/flowcontrol"
	"github.com/llm-d/llm-d-async/pkg/deadlinescaling"
	"github.com/llm-d/llm-d-async/pkg/redis"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func localGateConfig(limit int, mode string) pipeline.GateConfig {
	return pipeline.GateConfig{GateType: "local-max-concurrency", GateParams: map[string]any{"limit": limit, "gating_mode": mode}}
}

func reloadGate(t *testing.T, flow *redis.RedisSortedSetFlow, q redis.SortedSetQueueConfig) pipeline.Gate {
	t.Helper()
	result, err := flow.ReconfigureQueues([]redis.SortedSetQueueConfig{q}, nil)
	require.NoError(t, err)
	require.Len(t, result.Added, 1)
	require.Len(t, result.Removed, 1)
	return result.Added[0].Gate
}

func acquireSlot(t *testing.T, gate pipeline.Gate) func() {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var rel []pipeline.GateReleaseFunc
	v, err := gate.Apply(ctx, &api.InternalRequest{}, &rel)
	require.NoError(t, err)
	require.Equal(t, pipeline.ActionContinue, v.Action)
	return func() { pipeline.ReleaseGateReleases(rel) }
}

func TestSortedSetReload_NonGateEdits(t *testing.T) {
	for _, mode := range []string{"classifying", "blocking"} {
		t.Run(mode, func(t *testing.T) {
			flow, q, _ := reloadFlow(t, localGateConfig(1, mode))
			gate := flow.RequestChannels()[0].Gate
			release := acquireSlot(t, gate)
			for _, edit := range []func(){
				func() { q.Labels = map[string]string{"tier": "batch"} },
				func() { q.DeadlineScaling = &deadlinescaling.Config{ThroughputRPS: 10, MaxReplicas: 2} },
				func() { q.ResultTTLSeconds = 60 },
				func() { q.WorkerPoolID = "other" },
				func() { q.IGWBaseURL = "http://new" },
			} {
				edit()
				current := reloadGate(t, flow, q)
				require.Same(t, gate, current)
				require.Zero(t, current.Budget(t.Context()))
			}
			release()
			require.Equal(t, 1.0, gate.Budget(t.Context()))
		})
	}
}

func TestSortedSetReload_WorkerPoolMove(t *testing.T) {
	for _, tc := range []struct {
		name       string
		poolID     any
		wrap       string
		wantPool   string
		wantBudget float64
	}{
		{"implicit", nil, "", "b", 1},
		{"empty", "", "", "b", 1},
		{"composite", nil, "composite", "b", .5},
		{"nested", "", "wait-on-refuse", "b", 1},
		{"explicit", "a", "", "a", 1},
		{"explicit_composite", "a", "composite", "a", .5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := miniredis.RunT(t)
			now := time.Now()
			s.SetTime(now)
			s.HSet("lease", "api_version", api.DispatchRateLimitAPIVersion, "pool_id", "a",
				"max_admission_rps", "10", "valid_until_unix_ms", strconv.FormatInt(now.Add(time.Minute).UnixMilli(), 10),
				"decision_id", "move")
			params := map[string]any{"address": s.Addr(), "control_key": "lease"}
			if tc.poolID != nil {
				params["pool_id"] = tc.poolID
			}
			gate := pipeline.GateConfig{GateType: "redis-leased-rate", GateParams: params}
			switch tc.wrap {
			case "composite":
				gate = pipeline.GateConfig{GateType: tc.wrap, GateParams: map[string]any{
					"gates": []pipeline.GateConfig{localGateConfig(2, "classifying"), gate},
				}}
			case "wait-on-refuse":
				gate = pipeline.GateConfig{GateType: tc.wrap, GateParams: map[string]any{
					"gate": pipeline.GateConfig{GateType: "tier-priority-admission", GateParams: map[string]any{
						"saturation_gate": gate.GateType, "saturation_gate_params": params,
					}},
				}}
			}
			cfg := sortedSetCfg(s.Addr(), "http://gw", 0, 0)
			q := &cfg.Queues[0]
			q.WorkerPoolID, q.GateConfig = "a", gate
			flow, err := redis.NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "a"}, {ID: "b"}}, flowcontrol.NewGateFactory(""))
			require.NoError(t, err)
			t.Cleanup(flow.Shutdown)
			old := flow.RequestChannels()[0].Gate
			release := acquireSlot(t, old)
			q.Labels = map[string]string{"tier": "batch"}
			require.Same(t, old, reloadGate(t, flow, *q))
			q.WorkerPoolID = "b"
			current := reloadGate(t, flow, *q)
			require.Equal(t, "b", flow.RequestChannels()[0].WorkerPoolID)
			if tc.wantPool == "a" {
				require.Same(t, old, current)
			} else {
				assert.NotSame(t, old, current)
			}

			for _, pool := range []string{"a", "b"} {
				s.HSet("lease", "pool_id", pool)
				budget := current.Budget(t.Context())
				var rel []pipeline.GateReleaseFunc
				v, err := current.Apply(t.Context(), &api.InternalRequest{}, &rel)
				require.NoError(t, err)
				t.Logf("lease %s: budget=%g action=%v", pool, budget, v.Action)
				if pool != tc.wantPool {
					assert.Zero(t, budget)
					want := pipeline.ActionRefuse
					if tc.wrap == "wait-on-refuse" {
						want = pipeline.ActionWait
					}
					assert.Equal(t, want, v.Action)
					assert.Empty(t, rel)
				} else {
					assert.Equal(t, tc.wantBudget, budget)
					assert.Equal(t, pipeline.ActionContinue, v.Action)
					if tc.wrap == "composite" {
						assert.Zero(t, current.Budget(t.Context()))
						var extra []pipeline.GateReleaseFunc
						blocked, err := current.Apply(t.Context(), &api.InternalRequest{}, &extra)
						require.NoError(t, err)
						assert.Equal(t, pipeline.ActionRefuse, blocked.Action)
						assert.Empty(t, extra)
					}
				}
				pipeline.ReleaseGateReleases(rel)
			}
			release()
			s.HSet("lease", "pool_id", tc.wantPool)
			require.Equal(t, 1.0, current.Budget(t.Context()))
		})
	}
}

func TestSortedSetReload_LiveReservations(t *testing.T) {
	wrap := func(g pipeline.GateConfig) pipeline.GateConfig {
		return pipeline.GateConfig{GateType: "composite", GateParams: map[string]any{"gates": []pipeline.GateConfig{g}}}
	}
	for _, tc := range []struct {
		name          string
		before, after pipeline.GateConfig
		limit         int
		blocking      bool
	}{
		{"increase", localGateConfig(2, "classifying"), localGateConfig(3, "classifying"), 3, false},
		{"decrease", localGateConfig(3, "blocking"), localGateConfig(1, "blocking"), 1, true},
		{"to_blocking", localGateConfig(2, "classifying"), localGateConfig(2, "blocking"), 2, true},
		{"to_classifying", localGateConfig(2, "blocking"), localGateConfig(2, "classifying"), 2, false},
		{"to_composite", localGateConfig(2, "blocking"), wrap(localGateConfig(1, "classifying")), 1, false},
		{"from_composite", wrap(localGateConfig(2, "classifying")), localGateConfig(3, "blocking"), 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flow, q, _ := reloadFlow(t, tc.before)
			old := flow.RequestChannels()[0].Gate
			a, b := acquireSlot(t, old), acquireSlot(t, old)
			q.GateConfig = tc.after
			_, err := flow.ReconfigureQueues([]redis.SortedSetQueueConfig{q}, func([]pipeline.RequestChannel) error {
				return errors.New("reject reload")
			})
			require.Error(t, err)
			require.Same(t, old, flow.RequestChannels()[0].Gate)
			current := reloadGate(t, flow, q)
			if tc.limit == 3 {
				require.Equal(t, 1.0/3, current.Budget(t.Context()))
				defer acquireSlot(t, current)()
			}
			full := func() {
				t.Helper()
				require.Zero(t, current.Budget(t.Context()))
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
				defer cancel()
				var releases []pipeline.GateReleaseFunc
				v, err := current.Apply(ctx, &api.InternalRequest{}, &releases)
				if tc.blocking {
					require.ErrorIs(t, err, context.DeadlineExceeded)
				} else {
					require.NoError(t, err)
					require.Equal(t, pipeline.ActionRefuse, v.Action)
				}
				require.Empty(t, releases)
			}
			full()
			var wg sync.WaitGroup
			wg.Go(b)
			wg.Go(b)
			wg.Wait()
			if tc.limit == 1 {
				full()
			} else {
				defer acquireSlot(t, current)()
				full()
			}
			a()
			defer acquireSlot(t, current)()
			full()
		})
	}
}

func TestSortedSetReload_BlockingAcrossReplacements(t *testing.T) {
	flow, q, _ := reloadFlow(t, localGateConfig(2, "classifying"))
	synctest.Test(t, func(t *testing.T) {
		first := acquireSlot(t, flow.RequestChannels()[0].Gate)
		q.GateConfig = pipeline.GateConfig{}
		second := acquireSlot(t, reloadGate(t, flow, q))
		q.GateConfig = localGateConfig(1, "blocking")
		current := reloadGate(t, flow, q)
		var rel []pipeline.GateReleaseFunc
		var verdict pipeline.Verdict
		var err error
		done := make(chan struct{})
		go func() {
			defer close(done)
			verdict, err = current.Apply(t.Context(), &api.InternalRequest{}, &rel)
		}()
		synctest.Wait()
		second()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("admitted while the first request still held the only slot")
		default:
		}
		first()
		<-done
		require.NoError(t, err)
		require.Equal(t, pipeline.ActionContinue, verdict.Action)
		pipeline.ReleaseGateReleases(rel)
		require.Equal(t, 1.0, current.Budget(t.Context()))
	})
}

func reloadFlow(t *testing.T, gate pipeline.GateConfig) (*redis.RedisSortedSetFlow, redis.SortedSetQueueConfig, *goredis.Client) {
	t.Helper()
	s := miniredis.RunT(t)
	cfg := sortedSetCfg(s.Addr(), "http://gw", 0, 0)
	cfg.Queues[0].GateConfig = gate
	pools := []pipeline.WorkerPoolConfig{{ID: "default", Workers: 4}, {ID: "other", Workers: 4}}
	flow, err := redis.NewRedisSortedSetFlow(cfg, pools, flowcontrol.NewGateFactory(""))
	require.NoError(t, err)
	t.Cleanup(flow.Shutdown)
	rdb := goredis.NewClient(&goredis.Options{Addr: s.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return flow, cfg.Queues[0], rdb
}

func TestSortedSetReload_DeliveryTokensReleaseSeparateSlots(t *testing.T) {
	flow, q, rdb := reloadFlow(t, localGateConfig(2, "classifying"))
	flow.Start(t.Context())
	defer flow.StopConsuming()
	ch := flow.RequestChannels()[0].Channel
	dispatch := func() *api.InternalRequest {
		t.Helper()
		// Enqueue sequentially so Redis cannot coalesce identical members.
		enqueueShutdownLossRequests(t, rdb, q.QueueName, []string{"same-id"})
		select {
		case msg := <-ch:
			require.NotZero(t, msg.DeliveryToken)
			return msg
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for dispatch")
			return nil
		}
	}
	first, second := dispatch(), dispatch()
	require.NotEqual(t, first.DeliveryToken, second.DeliveryToken)

	q.GateConfig = localGateConfig(4, "classifying")
	gate := reloadGate(t, flow, q)
	require.Equal(t, 0.5, gate.Budget(t.Context()))
	done := api.NewHTTPResult(first.PublicRequest, first.InternalRouting, 200, []byte(`{}`))
	flow.ResultChannel() <- done
	flow.ResultChannel() <- done
	require.Eventually(t, func() bool { return gate.Budget(t.Context()) == 0.75 }, 3*time.Second, 10*time.Millisecond)

	flow.RetryChannel() <- pipeline.RetryMessage{
		EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: second},
		BackoffDurationSeconds:   60,
	}
	require.Eventually(t, func() bool { return gate.Budget(t.Context()) == 1 }, 3*time.Second, 10*time.Millisecond)
}

func TestSortedSetReload_LabelOnlyEditKeepsLocalConcurrencyLimit(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reload bool
	}{
		{"control_no_reload", false},
		{"label_only_reload", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flow, q, rdb := reloadFlow(t, localGateConfig(2, "classifying"))
			flow.Start(t.Context())
			defer flow.StopConsuming()
			ch := flow.RequestChannels()[0]
			receive := func() *api.InternalRequest {
				t.Helper()
				select {
				case msg := <-ch.Channel:
					return msg
				case <-time.After(3 * time.Second):
					t.Fatal("timed out waiting for dispatch")
					return nil
				}
			}
			enqueueShutdownLossRequests(t, rdb, q.QueueName, []string{"a", "b"})
			first, second := receive(), receive()
			if tc.reload {
				q.Labels = map[string]string{"tier": "batch"}
				result, err := flow.ReconfigureQueues([]redis.SortedSetQueueConfig{q}, nil)
				require.NoError(t, err)
				require.Len(t, result.Added, 1)
				ch = result.Added[0]
			}

			// Hold both results while the worker polls the new backlog.
			enqueueShutdownLossRequests(t, rdb, q.QueueName, []string{"c", "d"})
			admitted := 2
			timeout := time.After(500 * time.Millisecond)
		poll:
			for admitted < 4 {
				select {
				case <-ch.Channel:
					admitted++
				case <-timeout:
					break poll
				}
			}
			t.Logf("admitted %d requests with limit 2", admitted)
			require.Equal(t, 2, admitted)
			require.Zero(t, ch.Gate.Budget(t.Context()))
			for _, old := range []*api.InternalRequest{first, second} {
				flow.ResultChannel() <- api.ResultMessage{ID: old.PublicRequest.ReqID(), Routing: old.InternalRouting}
				next := receive()
				if tc.reload {
					require.Equal(t, "batch", next.Labels["tier"])
				}
				require.Zero(t, ch.Gate.Budget(t.Context()))
			}
		})
	}
}
