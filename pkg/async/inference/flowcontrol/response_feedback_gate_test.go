/*
Copyright 2026 The llm-d Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package flowcontrol_test

import (
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/internal/feedback"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/async/inference/flowcontrol"
	"github.com/llm-d/llm-d-async/pkg/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func makeBandMsg(cls api.QuotaClassification, tier string) *api.InternalRequest {
	ir := api.NewInternalRequest(api.InternalRouting{
		Labels: map[string]string{"tier": tier},
	}, &api.RequestMessage{ID: "req-1"})
	ir.SetClassification(cls)
	return ir
}

// admitAll drains every currently available slot for msg and returns their release funcs.
func admitAll(t *testing.T, g pipeline.Gate, msg *api.InternalRequest) []pipeline.GateReleaseFunc {
	t.Helper()
	var rels []pipeline.GateReleaseFunc
	for {
		v, err := g.Apply(t.Context(), msg, &rels)
		require.NoError(t, err)
		if v.Action != pipeline.ActionContinue {
			break
		}
	}
	return rels
}

// measureWindow probes the gate's current integer admission ceiling by admitting
// until refusal and immediately releasing the acquired slots.
func measureWindow(t *testing.T, g pipeline.Gate, msg *api.InternalRequest) int {
	t.Helper()
	rels := admitAll(t, g, msg)
	pipeline.ReleaseGateReleases(rels)
	return len(rels)
}

func runPoolFlights(
	t *testing.T,
	g pipeline.Gate,
	obs feedback.Observer,
	msg *api.InternalRequest,
	flights int,
	capSlots int,
	service time.Duration,
) int {
	t.Helper()
	for range flights {
		sentAt := time.Now()
		rels := admitAll(t, g, msg)
		inFlight := len(rels)
		require.GreaterOrEqual(t, inFlight, 1)

		var qDur time.Duration
		if inFlight > capSlots {
			qDur = time.Duration(float64(inFlight-capSlots) * float64(service) / float64(capSlots))
		}
		time.Sleep(qDur + service)
		out := feedback.DispatchOutcome{
			StatusCode:    200,
			QueueDuration: qDur,
			Duration:      qDur + service,
		}
		for range inFlight {
			obs.ObserveOutcome(msg, sentAt, out)
		}
		pipeline.ReleaseGateReleases(rels)
	}
	return measureWindow(t, g, msg)
}

func hasCollectorPoolSeries(t *testing.T, c prometheus.Collector, poolID string) bool {
	t.Helper()
	ch := make(chan prometheus.Metric, 64)
	go func() {
		c.Collect(ch)
		close(ch)
	}()
	found := false
	for m := range ch {
		var pb dto.Metric
		require.NoError(t, m.Write(&pb))
		for _, lp := range pb.GetLabel() {
			if lp.GetName() == metrics.LabelPoolName && lp.GetValue() == poolID {
				found = true
			}
		}
	}
	return found
}

func TestResponseFeedbackGate_SteadyStateEquilibrium(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name      string
		maxWindow int
		capSlots  int
		service   time.Duration
		flights   int
		wantMin   int
		wantMax   int
	}{
		{
			name:      "fast_model_settles_at_c_plus_1",
			maxWindow: 64,
			capSlots:  10,
			service:   2 * time.Second,
			flights:   20,
			wantMin:   10,
			wantMax:   12,
		},
		{
			name:      "slow_reasoning_model_scale_invariant",
			maxWindow: 16,
			capSlots:  4,
			service:   7800 * time.Millisecond,
			flights:   15,
			wantMin:   4,
			wantMax:   6,
		},
		{
			name:      "very_slow_120s_model_does_not_collapse",
			maxWindow: 64,
			capSlots:  10,
			service:   120 * time.Second,
			flights:   20,
			wantMin:   10,
			wantMax:   12,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				g := flowcontrol.NewResponseFeedbackGate(flowcontrol.ResponseFeedbackConfig{
					MinWindow: 1,
					MaxWindow: tc.maxWindow,
				})
				msg := makeBandMsg(api.ClassificationOverflow, "batch")
				got := runPoolFlights(t, g, g, msg, tc.flights, tc.capSlots, tc.service)
				assert.GreaterOrEqual(t, got, tc.wantMin)
				assert.LessOrEqual(t, got, tc.wantMax)
			})
		})
	}
}

func TestResponseFeedbackGate_ImbalancedMultiEPP(t *testing.T) {
	t.Parallel()
	const (
		capSlots = 10
		service  = 2 * time.Second
	)
	for _, tc := range []struct {
		name      string
		worstCase bool
	}{
		{name: "alternating", worstCase: false},
		{name: "worst_case_order", worstCase: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				g := flowcontrol.NewResponseFeedbackGate(flowcontrol.ResponseFeedbackConfig{
					MinWindow: 1,
					MaxWindow: 64,
				})
				msg := makeBandMsg(api.ClassificationOverflow, "batch")

				for range 30 {
					sentAt := time.Now()
					rels := admitAll(t, g, msg)
					inFlight := len(rels)
					var qMean time.Duration
					if inFlight > capSlots {
						qMean = time.Duration(float64(inFlight-capSlots) * float64(service) / float64(capSlots))
					}
					qBusy := 2 * qMean
					if inFlight > 1 {
						busyCount := inFlight - inFlight/2
						qBusy = time.Duration(float64(qMean) * float64(inFlight) / float64(busyCount))
					}

					time.Sleep(qMean + service)
					zeroCount := inFlight / 2
					for i := range inFlight {
						q := time.Duration(0)
						if tc.worstCase {
							if i >= zeroCount {
								q = qBusy
							}
						} else if i%2 == 1 || inFlight == 1 {
							q = qBusy
						}
						g.ObserveOutcome(msg, sentAt, feedback.DispatchOutcome{
							StatusCode:    200,
							QueueDuration: q,
							Duration:      q + service,
						})
					}
					pipeline.ReleaseGateReleases(rels)
				}

				got := measureWindow(t, g, msg)
				assert.GreaterOrEqual(t, got, 10)
				assert.LessOrEqual(t, got, 14, "Jensen concavity bound must prevent runaway under E=2 imbalance")
			})
		})
	}
}

func TestResponseFeedbackGate_MultiReplicaFairness(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const (
			capSlots = 10
			service  = 2 * time.Second
		)
		gA := flowcontrol.NewResponseFeedbackGate(flowcontrol.ResponseFeedbackConfig{MinWindow: 1, MaxWindow: 32})
		gB := flowcontrol.NewResponseFeedbackGate(flowcontrol.ResponseFeedbackConfig{MinWindow: 1, MaxWindow: 32})
		msg := makeBandMsg(api.ClassificationOverflow, "batch")

		// Warm replica A alone so it starts far ahead of replica B.
		_ = runPoolFlights(t, gA, gA, msg, 15, capSlots, service)
		require.Greater(t, measureWindow(t, gA, msg), measureWindow(t, gB, msg)*2)

		for range 30 {
			sentAt := time.Now()
			relA := admitAll(t, gA, msg)
			relB := admitAll(t, gB, msg)
			total := len(relA) + len(relB)
			var qDur time.Duration
			if total > capSlots {
				qDur = time.Duration(float64(total-capSlots) * float64(service) / float64(capSlots))
			}
			time.Sleep(qDur + service)
			out := feedback.DispatchOutcome{
				StatusCode:    200,
				QueueDuration: qDur,
				Duration:      qDur + service,
			}
			for range len(relA) {
				gA.ObserveOutcome(msg, sentAt, out)
			}
			for range len(relB) {
				gB.ObserveOutcome(msg, sentAt, out)
			}
			pipeline.ReleaseGateReleases(relA)
			pipeline.ReleaseGateReleases(relB)
		}

		wA := measureWindow(t, gA, msg)
		wB := measureWindow(t, gB, msg)
		assert.InDelta(t, float64(wA), float64(wB), 2.0, "multi-replica windows should converge")
		assert.GreaterOrEqual(t, wA+wB, capSlots)
		assert.LessOrEqual(t, wA+wB, capSlots+4)
	})
}

func TestResponseFeedbackGate_RetryAfterPauseAndCausalGuard(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := flowcontrol.NewResponseFeedbackGate(flowcontrol.ResponseFeedbackConfig{
			MinWindow:     1,
			MaxWindow:     16,
			MaxRetryAfter: 5 * time.Second,
		})
		msg := makeBandMsg(api.ClassificationOverflow, "batch")

		wBefore := runPoolFlights(t, g, g, msg, 6, 10, time.Second)
		require.GreaterOrEqual(t, wBefore, 8)

		sentPreCut := time.Now()
		var rels []pipeline.GateReleaseFunc
		for range 2 {
			v, err := g.Apply(t.Context(), msg, &rels)
			require.NoError(t, err)
			require.Equal(t, pipeline.ActionContinue, v.Action)
		}

		// First rejected-saturated cuts window in half and pauses [3s, 3.75s].
		time.Sleep(100 * time.Millisecond)
		g.ObserveOutcome(msg, sentPreCut, feedback.DispatchOutcome{
			StatusCode:    429,
			DroppedReason: "rejected-saturated",
			RetryAfter:    3 * time.Second,
		})
		// A second pre-cut 429 and a stale pre-cut 200 OK must NOT double-cut or alter window.
		g.ObserveOutcome(msg, sentPreCut, feedback.DispatchOutcome{
			StatusCode:    429,
			DroppedReason: "rejected-saturated",
			RetryAfter:    2 * time.Second,
		})
		g.ObserveOutcome(msg, sentPreCut, feedback.DispatchOutcome{
			StatusCode: 200,
			Duration:   time.Second,
		})
		pipeline.ReleaseGateReleases(rels)

		// Band stays paused through 2.9s and reopens by 3.8s (max 1.25x jitter).
		time.Sleep(2900 * time.Millisecond)
		v, err := g.Apply(t.Context(), msg, nil)
		require.NoError(t, err)
		assert.Equal(t, pipeline.ActionRefuse, v.Action)

		time.Sleep(900 * time.Millisecond)
		wAfter := measureWindow(t, g, msg)
		wantHalved := int(math.Round(float64(wBefore) * 0.5))
		assert.InDelta(t, wantHalved, wAfter, 1.0, "pre-cut 429 burst must halve window once")

		// Stale pre-cut 429 and 503 stragglers arriving after recovery must not re-pause or cut.
		g.ObserveOutcome(msg, sentPreCut, feedback.DispatchOutcome{
			StatusCode:    429,
			DroppedReason: "rejected-saturated",
			RetryAfter:    4 * time.Second,
		})
		g.ObserveOutcome(msg, sentPreCut, feedback.DispatchOutcome{
			StatusCode:  503,
			ServerError: true,
		})
		assert.Equal(t, wAfter, measureWindow(t, g, msg), "stale pre-cut stragglers after recovery must not re-pause or cut")

		// RetryAfter exceeding MaxRetryAfter (30s > 5s) must clamp to [5s, 6.25s].
		time.Sleep(10 * time.Millisecond)
		g.ObserveOutcome(msg, time.Now(), feedback.DispatchOutcome{
			StatusCode:    429,
			DroppedReason: "rejected-saturated",
			RetryAfter:    30 * time.Second,
		})
		time.Sleep(4900 * time.Millisecond)
		v, err = g.Apply(t.Context(), msg, nil)
		require.NoError(t, err)
		assert.Equal(t, pipeline.ActionRefuse, v.Action)

		time.Sleep(1400 * time.Millisecond) // 6.3s > 1.25 * 5s
		assert.GreaterOrEqual(t, measureWindow(t, g, msg), 1, "RetryAfter > MaxRetryAfter must clamp to MaxRetryAfter")
	})
}

func TestResponseFeedbackGate_SubSecondRetryAfterNotFloored(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := flowcontrol.NewResponseFeedbackGate(flowcontrol.ResponseFeedbackConfig{
			MinWindow:     1,
			MaxWindow:     16,
			MaxRetryAfter: 500 * time.Millisecond,
		})
		msg := makeBandMsg(api.ClassificationOverflow, "batch")
		_ = runPoolFlights(t, g, g, msg, 4, 10, time.Second)

		time.Sleep(10 * time.Millisecond)
		g.ObserveOutcome(msg, time.Now(), feedback.DispatchOutcome{
			StatusCode:    429,
			DroppedReason: "rejected-saturated",
			RetryAfter:    200 * time.Millisecond,
		})
		v, err := g.Apply(t.Context(), msg, nil)
		require.NoError(t, err)
		assert.Equal(t, pipeline.ActionRefuse, v.Action)

		// 200ms * 1.25 max jitter = 250ms; must reopen well before 500ms MaxRetryAfter.
		time.Sleep(260 * time.Millisecond)
		assert.GreaterOrEqual(t, measureWindow(t, g, msg), 1)
	})
}

func TestResponseFeedbackGate_EvictionPullback(t *testing.T) {
	t.Parallel()

	t.Run("micro_gap_evictions_preserve_slack_while_sustained_evictions_drain", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			g := flowcontrol.NewResponseFeedbackGate(flowcontrol.ResponseFeedbackConfig{
				MinWindow: 1,
				MaxWindow: 16,
			})
			msg := makeBandMsg(api.ClassificationOverflow, "batch")

			wWarm := runPoolFlights(t, g, g, msg, 8, 10, 2*time.Second)
			require.GreaterOrEqual(t, wWarm, 10)

			// Brief micro-gap eviction (50ms << 2s service time): D/(D+S) ~ 0.024, must not collapse window.
			time.Sleep(10 * time.Millisecond)
			g.ObserveOutcome(msg, time.Now(), feedback.DispatchOutcome{
				StatusCode:    429,
				DroppedReason: "evicted",
				Duration:      50 * time.Millisecond,
			})
			assert.Equal(t, wWarm, measureWindow(t, g, msg))

			// Sustained evictions under 100% RT preemption (D = 2s == S -> -0.5 each) drain cleanly to MinWindow.
			for range 25 {
				time.Sleep(10 * time.Millisecond)
				g.ObserveOutcome(msg, time.Now(), feedback.DispatchOutcome{
					StatusCode:    429,
					DroppedReason: "evicted-priority",
					Duration:      2 * time.Second,
				})
			}
			assert.Equal(t, 1, measureWindow(t, g, msg))
		})
	})

	t.Run("pre_cut_eviction_ignored_by_causal_guard", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			g := flowcontrol.NewResponseFeedbackGate(flowcontrol.ResponseFeedbackConfig{
				MinWindow:     1,
				MaxWindow:     16,
				MaxRetryAfter: time.Second,
			})
			msg := makeBandMsg(api.ClassificationOverflow, "batch")
			wBefore := runPoolFlights(t, g, g, msg, 6, 10, time.Second)
			require.GreaterOrEqual(t, wBefore, 8)

			sentPreCut := time.Now()
			time.Sleep(10 * time.Millisecond)
			g.ObserveOutcome(msg, sentPreCut, feedback.DispatchOutcome{
				StatusCode:    429,
				DroppedReason: "rejected-ttl-expired",
			})
			wAfterCut := measureWindow(t, g, msg)

			// Stale pre-cut eviction with huge duration must not reduce window further.
			for range 5 {
				g.ObserveOutcome(msg, sentPreCut, feedback.DispatchOutcome{
					StatusCode:    429,
					DroppedReason: "evicted-queue-pressure",
					Duration:      10 * time.Second,
				})
			}
			assert.Equal(t, wAfterCut, measureWindow(t, g, msg))
		})
	})

	t.Run("cold_band_eviction_and_zero_duration_preserve_min_window", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			g := flowcontrol.NewResponseFeedbackGate(flowcontrol.ResponseFeedbackConfig{})
			msg := makeBandMsg(api.ClassificationOverflow, "batch")
			g.ObserveOutcome(msg, time.Now(), feedback.DispatchOutcome{
				StatusCode:    429,
				DroppedReason: "evicted",
				Duration:      0,
			})
			g.ObserveOutcome(msg, time.Now(), feedback.DispatchOutcome{
				StatusCode:    429,
				DroppedReason: "evicted",
				Duration:      time.Second,
			})
			assert.Equal(t, 1, measureWindow(t, g, msg))
		})
	})

	t.Run("warm_band_non_positive_eviction_duration_leaves_window_unchanged", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			g := flowcontrol.NewResponseFeedbackGate(flowcontrol.ResponseFeedbackConfig{
				MinWindow: 1,
				MaxWindow: 16,
			})
			msg := makeBandMsg(api.ClassificationOverflow, "batch")
			wWarm := runPoolFlights(t, g, g, msg, 6, 10, time.Second)
			require.GreaterOrEqual(t, wWarm, 8)

			time.Sleep(10 * time.Millisecond)
			for _, dur := range []time.Duration{0, -time.Second} {
				g.ObserveOutcome(msg, time.Now(), feedback.DispatchOutcome{
					StatusCode:    429,
					DroppedReason: "evicted",
					Duration:      dur,
				})
				assert.Equal(t, wWarm, measureWindow(t, g, msg))
			}
		})
	})
}

func TestResponseFeedbackGate_Non2xxReasonSemantics(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := flowcontrol.NewResponseFeedbackGate(flowcontrol.ResponseFeedbackConfig{
			MinWindow:     1,
			MaxWindow:     16,
			MaxRetryAfter: 5 * time.Second,
		})
		msg := makeBandMsg(api.ClassificationOverflow, "batch")

		wBefore := runPoolFlights(t, g, g, msg, 6, 10, time.Second)
		require.GreaterOrEqual(t, wBefore, 8)

		// Per-tenant quota/size rejections, router context cancels, and generic 400/500 must neither pause nor cut.
		sent := time.Now()
		for _, out := range []feedback.DispatchOutcome{
			{StatusCode: 429, DroppedReason: "rejected-flow-limit"},
			{StatusCode: 429, DroppedReason: "rejected-over-quota"},
			{StatusCode: 429, DroppedReason: "rejected-size-limit"},
			{StatusCode: 503, DroppedReason: "rejected-context-cancelled"},
			{StatusCode: 400},
			{StatusCode: 500},
		} {
			g.ObserveOutcome(msg, sent, out)
		}
		assert.Equal(t, wBefore, measureWindow(t, g, msg))

		// rejected-ttl-expired halves without pausing.
		time.Sleep(10 * time.Millisecond)
		g.ObserveOutcome(msg, time.Now(), feedback.DispatchOutcome{
			StatusCode:    429,
			DroppedReason: "rejected-ttl-expired",
		})
		wAfterTTL := measureWindow(t, g, msg)
		assert.Less(t, wAfterTTL, wBefore)
		assert.Greater(t, wAfterTTL, 1)

		// Concurrent-wave upgrade: bare 503 arrives first (halves + pauses), then
		// rejected-no-endpoints from the same wave still upgrades to MinWindow + slow start.
		time.Sleep(10 * time.Millisecond)
		waveSent := time.Now()
		time.Sleep(10 * time.Millisecond)
		g.ObserveOutcome(msg, waveSent, feedback.DispatchOutcome{
			StatusCode:  503,
			ServerError: true,
		})
		g.ObserveOutcome(msg, waveSent, feedback.DispatchOutcome{
			StatusCode:    503,
			DroppedReason: "rejected-no-endpoints",
			ServerError:   true,
		})
		v, err := g.Apply(t.Context(), msg, nil)
		require.NoError(t, err)
		assert.Equal(t, pipeline.ActionRefuse, v.Action)

		time.Sleep(6300 * time.Millisecond) // > 1.25 * 5s
		assert.Equal(t, 1, measureWindow(t, g, msg))

		// After recovery, slow start is active again and reaches >= 8 in 3 flights.
		wRec := runPoolFlights(t, g, g, msg, 3, 10, time.Second)
		assert.GreaterOrEqual(t, wRec, 8)

		// An ancient stale rejected-no-endpoints sent before recovery must not pause or reset the recovered band.
		g.ObserveOutcome(msg, waveSent, feedback.DispatchOutcome{
			StatusCode:    503,
			DroppedReason: "rejected-no-endpoints",
			ServerError:   true,
		})
		assert.Equal(t, wRec, measureWindow(t, g, msg))
	})
}

func TestResponseFeedbackGate_StaleStragglersAfterTTLExpiredAndIsPaused(t *testing.T) {
	t.Parallel()

	t.Run("pre_cut_stragglers_after_ttl_expired_do_not_pause_or_reset", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			g := flowcontrol.NewResponseFeedbackGate(flowcontrol.ResponseFeedbackConfig{
				MinWindow:     1,
				MaxWindow:     16,
				MaxRetryAfter: 5 * time.Second,
			})
			msg := makeBandMsg(api.ClassificationOverflow, "batch")
			wBefore := runPoolFlights(t, g, g, msg, 6, 10, time.Second)
			require.GreaterOrEqual(t, wBefore, 8)

			sentPreCut := time.Now()
			time.Sleep(10 * time.Millisecond)
			g.ObserveOutcome(msg, time.Now(), feedback.DispatchOutcome{
				StatusCode:    429,
				DroppedReason: "rejected-ttl-expired",
			})
			wAfterTTL := measureWindow(t, g, msg)
			require.Greater(t, wAfterTTL, 1)
			require.False(t, g.IsPaused(msg))

			for _, out := range []feedback.DispatchOutcome{
				{StatusCode: 429, DroppedReason: "rejected-saturated", RetryAfter: 3 * time.Second},
				{StatusCode: 503, ServerError: true},
				{StatusCode: 503, DroppedReason: "rejected-no-endpoints", ServerError: true},
			} {
				g.ObserveOutcome(msg, sentPreCut, out)
				assert.False(t, g.IsPaused(msg))
				assert.Equal(t, wAfterTTL, measureWindow(t, g, msg))
			}

			// A pausing cut followed by recovery and another rejected-ttl-expired also ignores pre-cut stragglers.
			time.Sleep(10 * time.Millisecond)
			g.ObserveOutcome(msg, time.Now(), feedback.DispatchOutcome{
				StatusCode:    429,
				DroppedReason: "rejected-saturated",
				RetryAfter:    500 * time.Millisecond,
			})
			time.Sleep(700 * time.Millisecond)
			wRec := runPoolFlights(t, g, g, msg, 6, 10, time.Second)
			require.GreaterOrEqual(t, wRec, 4)

			sentBeforeSecondTTL := time.Now()
			time.Sleep(10 * time.Millisecond)
			g.ObserveOutcome(msg, time.Now(), feedback.DispatchOutcome{
				StatusCode:    429,
				DroppedReason: "rejected-ttl-expired",
			})
			wAfterSecondTTL := measureWindow(t, g, msg)
			require.Greater(t, wAfterSecondTTL, 1)

			g.ObserveOutcome(msg, sentBeforeSecondTTL, feedback.DispatchOutcome{
				StatusCode:    503,
				DroppedReason: "rejected-no-endpoints",
				ServerError:   true,
			})
			assert.False(t, g.IsPaused(msg))
			assert.Equal(t, wAfterSecondTTL, measureWindow(t, g, msg))
		})
	})

	t.Run("is_paused_reflects_pause_without_allocating_unseen_band", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			poolID := t.Name()
			g := flowcontrol.NewResponseFeedbackGate(flowcontrol.ResponseFeedbackConfig{
				MaxRetryAfter: 2 * time.Second,
			}).WithOwner(pipeline.GateOwner{WorkerPoolID: poolID})
			t.Cleanup(g.RetireGateMetrics)

			msg := makeBandMsg(api.ClassificationOverflow, "batch")
			assert.False(t, g.IsPaused(msg))
			assert.False(t, hasCollectorPoolSeries(t, metrics.FeedbackWindow, poolID))
			assert.False(t, hasCollectorPoolSeries(t, metrics.FeedbackPaused, poolID))

			g.ObserveOutcome(msg, time.Now(), feedback.DispatchOutcome{
				StatusCode:    429,
				DroppedReason: "rejected-saturated",
				RetryAfter:    500 * time.Millisecond,
			})
			assert.True(t, g.IsPaused(msg))

			time.Sleep(700 * time.Millisecond)
			assert.False(t, g.IsPaused(msg))
		})
	})
}

func TestResponseFeedbackGate_ServerErrorBackoff(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name          string
		maxRetryAfter time.Duration
		outcome       feedback.DispatchOutcome
		waitToReopen  time.Duration
	}{
		{
			name:          "503_shutting_down_halves_and_pauses",
			maxRetryAfter: 5 * time.Second,
			outcome:       feedback.DispatchOutcome{StatusCode: 503, DroppedReason: "rejected-shutting-down"},
			waitToReopen:  6300 * time.Millisecond,
		},
		{
			name:          "502_bad_gateway_halves_and_pauses",
			maxRetryAfter: 2 * time.Second,
			outcome:       feedback.DispatchOutcome{StatusCode: 502, ServerError: true},
			waitToReopen:  2600 * time.Millisecond,
		},
		{
			name:          "504_gateway_timeout_halves_and_pauses",
			maxRetryAfter: 2 * time.Second,
			outcome:       feedback.DispatchOutcome{StatusCode: 504, ServerError: true},
			waitToReopen:  2600 * time.Millisecond,
		},
		{
			name:          "503_honors_shorter_retry_after",
			maxRetryAfter: 5 * time.Second,
			outcome:       feedback.DispatchOutcome{StatusCode: 503, RetryAfter: 2 * time.Second},
			waitToReopen:  2600 * time.Millisecond,
		},
		{
			name:          "transport_error_status_zero_backs_off",
			maxRetryAfter: 2 * time.Second,
			outcome:       feedback.DispatchOutcome{StatusCode: 0, ServerError: true},
			waitToReopen:  2600 * time.Millisecond,
		},
		{
			name:          "http_200_mid_body_reset_clamps_subsecond_max_retry",
			maxRetryAfter: 500 * time.Millisecond,
			outcome:       feedback.DispatchOutcome{StatusCode: 200, ServerError: true, Duration: time.Second},
			waitToReopen:  700 * time.Millisecond,
		},
		{
			name:          "unknown_429_reason_fails_safe_into_backoff",
			maxRetryAfter: 2 * time.Second,
			outcome:       feedback.DispatchOutcome{StatusCode: 429, DroppedReason: "rejected-unknown-future"},
			waitToReopen:  1300 * time.Millisecond,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				g := flowcontrol.NewResponseFeedbackGate(flowcontrol.ResponseFeedbackConfig{
					MinWindow:     1,
					MaxWindow:     16,
					MaxRetryAfter: tc.maxRetryAfter,
				})
				msg := makeBandMsg(api.ClassificationOverflow, "batch")

				wBefore := runPoolFlights(t, g, g, msg, 6, 10, time.Second)
				require.GreaterOrEqual(t, wBefore, 8)

				time.Sleep(10 * time.Millisecond)
				g.ObserveOutcome(msg, time.Now(), tc.outcome)

				v, err := g.Apply(t.Context(), msg, nil)
				require.NoError(t, err)
				assert.Equal(t, pipeline.ActionRefuse, v.Action)

				time.Sleep(tc.waitToReopen)
				wAfter := measureWindow(t, g, msg)
				assert.Less(t, wAfter, wBefore)
				assert.Greater(t, wAfter, 1, "non-outage server errors must halve, not reset to minWindow")
			})
		})
	}
}

func TestResponseFeedbackGate_ApplicationLimitedTrickle(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := flowcontrol.NewResponseFeedbackGate(flowcontrol.ResponseFeedbackConfig{MinWindow: 1, MaxWindow: 16})
		msg := makeBandMsg(api.ClassificationOverflow, "batch")

		_ = runPoolFlights(t, g, g, msg, 2, 10, time.Second)
		wStart := measureWindow(t, g, msg)
		require.GreaterOrEqual(t, wStart, 3)

		for range 20 {
			sentAt := time.Now()
			var rels []pipeline.GateReleaseFunc
			v, err := g.Apply(t.Context(), msg, &rels)
			require.NoError(t, err)
			require.Equal(t, pipeline.ActionContinue, v.Action)
			time.Sleep(time.Second)
			g.ObserveOutcome(msg, sentAt, feedback.DispatchOutcome{
				StatusCode: 200,
				Duration:   time.Second,
			})
			pipeline.ReleaseGateReleases(rels)
		}
		assert.Equal(t, wStart, measureWindow(t, g, msg), "unconstrained trickle must not inflate window")
	})
}

func TestResponseFeedbackGate_FlowControlDisabledFallback(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := flowcontrol.NewResponseFeedbackGate(flowcontrol.ResponseFeedbackConfig{
			MinWindow:     1,
			MaxWindow:     16,
			MaxRetryAfter: time.Second,
		})
		msg := makeBandMsg(api.ClassificationOverflow, "batch")

		wRamped := runPoolFlights(t, g, g, msg, 4, 100, time.Second)
		require.GreaterOrEqual(t, wRamped, 8)

		time.Sleep(10 * time.Millisecond)
		g.ObserveOutcome(msg, time.Now(), feedback.DispatchOutcome{StatusCode: 429})
		time.Sleep(1300 * time.Millisecond)
		wCut := measureWindow(t, g, msg)
		assert.Less(t, wCut, wRamped)

		// Post-cut growth is +1/RTT (TCP Reno AIMD), not exponential.
		wNext := runPoolFlights(t, g, g, msg, 1, 100, time.Second)
		assert.Equal(t, wCut+1, wNext)
	})
}

func TestResponseFeedbackGate_BandIndependenceAndDefaultKeys(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// Also exercises applyDefaults when MaxWindow < MinWindow.
		g := flowcontrol.NewResponseFeedbackGate(flowcontrol.ResponseFeedbackConfig{
			MinWindow: 2,
			MaxWindow: 1,
		})
		reserved := makeBandMsg(api.ClassificationReserved, "interactive")
		overflow := makeBandMsg(api.ClassificationOverflow, "batch")

		assert.Equal(t, 1.0, g.Budget(t.Context()))

		_ = runPoolFlights(t, g, g, reserved, 2, 10, time.Second)
		resBefore := measureWindow(t, g, reserved)

		// Pause and cut overflow:batch; reserved:interactive must remain unaffected.
		g.ObserveOutcome(overflow, time.Now(), feedback.DispatchOutcome{
			StatusCode:    429,
			DroppedReason: "rejected-saturated",
			RetryAfter:    3 * time.Second,
		})
		vOver, err := g.Apply(t.Context(), overflow, nil)
		require.NoError(t, err)
		assert.Equal(t, pipeline.ActionRefuse, vOver.Action)
		assert.Equal(t, resBefore, measureWindow(t, g, reserved))

		// nil and unclassified requests fall back safely to default band keys.
		unclassified := api.NewInternalRequest(api.InternalRouting{}, &api.RequestMessage{ID: "raw"})
		assert.Equal(t, 2, measureWindow(t, g, nil))
		assert.Equal(t, 2, measureWindow(t, g, unclassified))
	})
}

func TestResponseFeedbackGate_MetricsLifecycle(t *testing.T) {
	t.Parallel()
	poolID := t.Name()
	g := flowcontrol.NewResponseFeedbackGate(flowcontrol.ResponseFeedbackConfig{
		MinWindow: 1,
		MaxWindow: 8,
	}).WithOwner(pipeline.GateOwner{WorkerPoolID: poolID})
	t.Cleanup(func() { metrics.RetireGateMetrics(g) })

	msg := makeBandMsg(api.ClassificationOverflow, "batch")
	var rels []pipeline.GateReleaseFunc
	v, err := g.Apply(t.Context(), msg, &rels)
	require.NoError(t, err)
	require.Equal(t, pipeline.ActionContinue, v.Action)

	g.ObserveOutcome(msg, time.Now(), feedback.DispatchOutcome{
		StatusCode: 200,
		Duration:   time.Second,
	})
	pipeline.ReleaseGateReleases(rels)

	assert.True(t, hasCollectorPoolSeries(t, metrics.FeedbackWindow, poolID))
	assert.True(t, hasCollectorPoolSeries(t, metrics.FeedbackPaused, poolID))
	assert.Equal(t, 2.0, testutil.ToFloat64(metrics.FeedbackWindow.WithLabelValues(poolID, "overflow:batch")))
	assert.Equal(t, 0.0, testutil.ToFloat64(metrics.FeedbackPaused.WithLabelValues(poolID, "overflow:batch")))

	metrics.RetireGateMetrics(g)
	assert.False(t, hasCollectorPoolSeries(t, metrics.FeedbackWindow, poolID), "retired window series must be deleted")
	assert.False(t, hasCollectorPoolSeries(t, metrics.FeedbackPaused, poolID), "retired paused series must be deleted")
}

func TestGateFactory_ResponseFeedback(t *testing.T) {
	t.Parallel()
	factory := flowcontrol.NewGateFactory("")

	t.Run("defaults_max_window_from_pool_workers", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			gate, err := factory.CreateGate(pipeline.GateConfig{
				GateType:    "response-feedback",
				PoolWorkers: 24,
				Owner:       pipeline.GateOwner{WorkerPoolID: t.Name()},
			})
			require.NoError(t, err)
			t.Cleanup(func() { metrics.RetireGateMetrics(gate) })

			rf := gate.(*flowcontrol.ResponseFeedbackGate)
			msg := makeBandMsg(api.ClassificationOverflow, "batch")
			assert.Equal(t, 24, runPoolFlights(t, rf, rf, msg, 10, 40, time.Second))
		})
	})

	t.Run("explicit_params", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			gate, err := factory.CreateGate(pipeline.GateConfig{
				GateType: "response-feedback",
				GateParams: map[string]any{
					"min_window":      2,
					"max_window":      5,
					"max_retry_after": "500ms",
					"tier_label":      "priority",
				},
			})
			require.NoError(t, err)

			rf := gate.(*flowcontrol.ResponseFeedbackGate)
			msgA := api.NewInternalRequest(api.InternalRouting{Labels: map[string]string{"priority": "gold"}}, &api.RequestMessage{ID: "a"})
			msgA.SetClassification(api.ClassificationOverflow)
			msgB := api.NewInternalRequest(api.InternalRouting{Labels: map[string]string{"priority": "silver"}}, &api.RequestMessage{ID: "b"})
			msgB.SetClassification(api.ClassificationOverflow)

			assert.Equal(t, 2, measureWindow(t, rf, msgA), "min_window=2")
			assert.Equal(t, 5, runPoolFlights(t, rf, rf, msgA, 5, 20, time.Second), "max_window=5")
			assert.Equal(t, 2, measureWindow(t, rf, msgB), "custom tier_label isolates bands")

			time.Sleep(10 * time.Millisecond)
			rf.ObserveOutcome(msgA, time.Now(), feedback.DispatchOutcome{
				StatusCode:    429,
				DroppedReason: "rejected-saturated",
			})
			v, err := rf.Apply(t.Context(), msgA, nil)
			require.NoError(t, err)
			assert.Equal(t, pipeline.ActionRefuse, v.Action)
			time.Sleep(700 * time.Millisecond) // > 1.25 * 500ms
			assert.GreaterOrEqual(t, measureWindow(t, rf, msgA), 2)
		})
	})

	t.Run("combinators_forward_feedback_and_pool_workers", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			gate, err := factory.CreateGate(pipeline.GateConfig{
				GateType:    "wait-on-refuse",
				PoolWorkers: 20,
				Owner:       pipeline.GateOwner{WorkerPoolID: t.Name()},
				GateParams: map[string]any{
					"gate": `{"gate_type":"composite","gate_params":{"gates":[{"gate_type":"constant"},{"gate_type":"response-feedback"}]}}`,
				},
			})
			require.NoError(t, err)
			t.Cleanup(func() { metrics.RetireGateMetrics(gate) })

			obs, ok := gate.(feedback.Observer)
			require.True(t, ok, "WaitOnRefuseGate/CompositeGate must implement feedback.Observer")

			msg := makeBandMsg(api.ClassificationOverflow, "batch")
			w := runPoolFlights(t, gate, obs, msg, 10, 40, time.Second)
			assert.Equal(t, 20, w, "wrapped response-feedback must inherit PoolWorkers (20)")
			assert.Equal(t, 20.0, testutil.ToFloat64(metrics.FeedbackWindow.WithLabelValues(t.Name(), "overflow:batch")))
		})
	})

	for _, tc := range []struct {
		name   string
		params map[string]any
	}{
		{
			name:   "direct",
			params: map[string]any{"saturation_gate": "response-feedback"},
		},
		{
			name: "nested_in_composite",
			params: map[string]any{
				"saturation_gate":        "composite",
				"saturation_gate_params": `{"gates":[{"gate_type":"constant"},{"gate_type":"response-feedback"}]}`,
			},
		},
		{
			name: "nested_in_wait_on_refuse",
			params: map[string]any{
				"saturation_gate":        "wait-on-refuse",
				"saturation_gate_params": `{"gate":"{\"gate_type\":\"response-feedback\"}"}`,
			},
		},
	} {
		t.Run("tier_priority_admission_rejects_response_feedback_"+tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := factory.CreateGate(pipeline.GateConfig{
				GateType:    "tier-priority-admission",
				PoolWorkers: 18,
				Owner:       pipeline.GateOwner{WorkerPoolID: t.Name()},
				GateParams:  tc.params,
			})
			require.Error(t, err)
			assert.Contains(t, err.Error(), "response-feedback")
		})
	}

	t.Run("rejects_queue_scoped_owner", func(t *testing.T) {
		t.Parallel()
		_, err := factory.CreateGate(pipeline.GateConfig{
			GateType: "response-feedback",
			Owner:    pipeline.GateOwner{WorkerPoolID: "pool-a", QueueID: "q1", QueueName: "team-batch"},
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "team-batch")

		_, err = factory.CreateGate(pipeline.GateConfig{
			GateType: "response-feedback",
			Owner:    pipeline.GateOwner{WorkerPoolID: "pool-a", QueueID: "q-only"},
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "q-only")
	})

	for _, tc := range []struct {
		name   string
		params map[string]any
	}{
		{name: "min_window_zero", params: map[string]any{"min_window": 0}},
		{name: "max_below_min", params: map[string]any{"min_window": 4, "max_window": 2}},
		{name: "bad_max_retry_after", params: map[string]any{"max_retry_after": "nope"}},
		{name: "zero_max_retry_after", params: map[string]any{"max_retry_after": "0s"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := factory.CreateGate(pipeline.GateConfig{
				GateType:   "response-feedback",
				GateParams: tc.params,
			})
			require.Error(t, err)
		})
	}
}

func TestQuotaGate_ClassificationScopeAndBandKey(t *testing.T) {
	t.Parallel()
	rf := flowcontrol.NewResponseFeedbackGate(flowcontrol.ResponseFeedbackConfig{})
	reqWithTeam := func(team string, set bool) *api.InternalRequest {
		var md map[string]string
		if set {
			md = map[string]string{"team": team}
		}
		return api.NewInternalRequest(api.InternalRouting{Labels: map[string]string{"tier": "batch"}}, &api.RequestMessage{ID: "r", Metadata: md})
	}
	a := reqWithTeam("a", true)
	b := reqWithTeam("b", true)
	empty := reqWithTeam("", true)
	absent := reqWithTeam("", false)
	assert.Equal(t, "default:batch", rf.BandKey(a))
	a.SetClassification(api.ClassificationReserved)
	assert.Equal(t, "reserved:batch", rf.BandKey(a))

	classifying := flowcontrol.NewQuotaGate(nil, "team", flowcontrol.QuotaModeConcurrency, 1, time.Minute, "").WithGatingMode(flowcontrol.GatingModeClassifying)
	assert.NotEqual(t, classifying.ClassificationScope(a), classifying.ClassificationScope(b))
	assert.NotEqual(t, classifying.ClassificationScope(empty), classifying.ClassificationScope(absent))
	assert.Equal(t, classifying.ClassificationScope(reqWithTeam("a", true)), classifying.ClassificationScope(a))

	blocking := flowcontrol.NewQuotaGate(nil, "team", flowcontrol.QuotaModeConcurrency, 1, time.Minute, "").WithGatingMode(flowcontrol.GatingModeBlocking)
	assert.Equal(t, blocking.ClassificationScope(a), blocking.ClassificationScope(b))
	assert.NotEqual(t, blocking.ClassificationScope(a), blocking.ClassificationScope(absent))
}
