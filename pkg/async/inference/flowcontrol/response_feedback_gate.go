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

package flowcontrol

import (
	"context"
	"math"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/internal/feedback"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/metrics"
)

const (
	defaultMinWindow     = 1
	defaultMaxWindow     = 16
	defaultMaxRetryAfter = 5 * time.Second
	defaultTierLabel     = "tier"

	reasonRejectedSaturated        = "rejected-saturated"
	reasonRejectedTTLExpired       = "rejected-ttl-expired"
	reasonRejectedNoEndpoints      = "rejected-no-endpoints"
	reasonRejectedShuttingDown     = "rejected-shutting-down"
	reasonRejectedFlowLimit        = "rejected-flow-limit"
	reasonRejectedOverQuota        = "rejected-over-quota"
	reasonRejectedSizeLimit        = "rejected-size-limit"
	reasonRejectedContextCancelled = "rejected-context-cancelled"
	reasonEvictedPrefix            = "evicted"
)

// ResponseFeedbackConfig configures a per-band worker-pool concurrency gate
// driven by live router HTTP responses without Prometheus polling or latency
// targets.
type ResponseFeedbackConfig struct {
	// MinWindow is the floor for each band's concurrency window (default 1).
	MinWindow int
	// MaxWindow is the ceiling for each band's concurrency window (defaults to
	// the owning pool's worker count, or 16 when unset).
	MaxWindow int
	// MaxRetryAfter caps the base pause duration on 429/502/503/504 responses
	// before applying +0-25% jitter (default 5s).
	MaxRetryAfter time.Duration
	// TierLabel is the request label key combined with quota classification to
	// form the band key "classification:tier" (default "tier").
	TierLabel string
}

func (c *ResponseFeedbackConfig) applyDefaults() {
	if c.MinWindow <= 0 {
		c.MinWindow = defaultMinWindow
	}
	if c.MaxWindow < c.MinWindow {
		c.MaxWindow = max(c.MinWindow, defaultMaxWindow)
	}
	if c.MaxRetryAfter <= 0 {
		c.MaxRetryAfter = defaultMaxRetryAfter
	}
	if c.TierLabel == "" {
		c.TierLabel = defaultTierLabel
	}
}

type feedbackBand struct {
	window      float64
	inFlight    int
	pausedUntil time.Time
	lastCutAt   time.Time
	ewmaService time.Duration
	probing     bool
}

func (b *feedbackBand) serviceSeconds() float64 {
	if s := b.ewmaService.Seconds(); s > 0 {
		return s
	}
	return 1.0
}

// staleAfterRecovery reports whether a pre-cut response arrived with no active
// pause running (either after recovery or after a non-pausing cut).
func (b *feedbackBand) staleAfterRecovery(afterCut bool, now time.Time) bool {
	return !afterCut && !now.Before(b.pausedUntil)
}

// ResponseFeedbackGate limits in-flight requests per (classification, tier)
// band using live router HTTP response headers rather than Prometheus metrics.
// Each band maintains its own concurrency window W so saturation in one band
// does not starve sibling bands.
//
// Closed-loop control structure (see docs/response-feedback.md for derivation):
//
//	+--------------------------------------------------------------------+
//	|   Plant: router queue + model pool (capacity C, service time S)    |
//	+------------+---------------------------------------+---------------+
//	             | HTTP response (sensor):               ^ dispatch
//	             |   2xx: queue wait q, attempt D        | (actuator)
//	             |   429 evicted*: attempt D             |
//	             |   429/502/503/504 + Retry-After       |
//	             v                                       |
//	+------------+---------------------------------------+---------------+
//	| Controller: per-band window W    Actuator: Apply admits            |
//	|   2xx:     W += 1/W - q/(q+S)    while !paused &&                  |
//	|   evicted: W -= D/(D+S)          inFlight < round(W)               |
//	+--------------------------------------------------------------------+
type ResponseFeedbackGate struct {
	cfg   ResponseFeedbackConfig
	owner pipeline.GateOwner

	mu      sync.Mutex
	retired bool
	bands   map[string]*feedbackBand
}

var (
	_ pipeline.Gate     = (*ResponseFeedbackGate)(nil)
	_ feedback.Observer = (*ResponseFeedbackGate)(nil)
)

// NewResponseFeedbackGate creates a ResponseFeedbackGate with defaults applied.
func NewResponseFeedbackGate(cfg ResponseFeedbackConfig) *ResponseFeedbackGate {
	cfg.applyDefaults()
	return &ResponseFeedbackGate{
		cfg:   cfg,
		bands: make(map[string]*feedbackBand),
	}
}

// WithOwner stamps the pool owner used for per-band Prometheus gauges.
func (g *ResponseFeedbackGate) WithOwner(owner pipeline.GateOwner) *ResponseFeedbackGate {
	g.mu.Lock()
	g.owner = owner
	g.mu.Unlock()
	return g
}

// RetireGateMetrics removes this gate's per-band gauge series.
func (g *ResponseFeedbackGate) RetireGateMetrics() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.retired {
		return
	}
	g.retired = true
	for key := range g.bands {
		metrics.DeleteFeedbackBandState(g.owner.WorkerPoolID, key)
	}
}

// Budget returns 1.0 because admission is enforced per band in Apply rather
// than through a single pool-wide budget fraction.
func (g *ResponseFeedbackGate) Budget(_ context.Context) float64 {
	return 1.0
}

// Apply admits a request if its band is unpaused and below its current window.
func (g *ResponseFeedbackGate) Apply(ctx context.Context, msg *api.InternalRequest, releases *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	verdict, _, err := g.ApplyWithPauseDeadline(ctx, msg, releases)
	return verdict, err
}

// ApplyWithPauseDeadline reports the band pause deadline when admission is refused
// due to a pause. The deadline and verdict are read under the same lock.
func (g *ResponseFeedbackGate) ApplyWithPauseDeadline(_ context.Context, msg *api.InternalRequest, releases *[]pipeline.GateReleaseFunc) (pipeline.Verdict, time.Time, error) {
	key := g.BandKey(msg)
	now := time.Now()

	g.mu.Lock()
	b := g.bandLocked(key)

	paused := now.Before(b.pausedUntil)
	if paused || b.inFlight >= g.windowLimit(b.window) {
		var deadline time.Time
		if paused {
			deadline = b.pausedUntil
		}
		g.recordBandMetricsLocked(key, b, now)
		g.mu.Unlock()
		return pipeline.Refuse().WithReason(metrics.ReasonGateClosed), deadline, nil
	}

	if releases != nil {
		b.inFlight++
	}
	g.recordBandMetricsLocked(key, b, now)
	g.mu.Unlock()

	if releases != nil {
		var once sync.Once
		release := func() {
			once.Do(func() {
				g.mu.Lock()
				if b.inFlight > 0 {
					b.inFlight--
				}
				g.mu.Unlock()
			})
		}
		*releases = append(*releases, release)
	}
	return pipeline.Continue(), time.Time{}, nil
}

// IsPaused reports whether msg's band is currently inside a backoff pause. It
// does not allocate band state or emit metrics for an unseen band.
func (g *ResponseFeedbackGate) IsPaused(msg *api.InternalRequest) bool {
	key := g.BandKey(msg)
	now := time.Now()
	g.mu.Lock()
	b, ok := g.bands[key]
	paused := ok && now.Before(b.pausedUntil)
	g.mu.Unlock()
	return paused
}

// ObserveOutcome updates the band's window and pause timer from live router
// feedback. Callers invoke it before running the request's release functions so
// inFlight still includes the completing request.
func (g *ResponseFeedbackGate) ObserveOutcome(msg *api.InternalRequest, sentAt time.Time, out feedback.DispatchOutcome) {
	key := g.BandKey(msg)
	now := time.Now()

	g.mu.Lock()
	defer g.mu.Unlock()
	b := g.bandLocked(key)
	defer g.recordBandMetricsLocked(key, b, now)

	reason := strings.ToLower(strings.TrimSpace(out.DroppedReason))
	// Causal wave guard: only requests sent after the last cut may trigger
	// another cut, preventing a burst of in-flight failures from halving W
	// multiple times for one congestion event.
	afterCut := b.lastCutAt.IsZero() || sentAt.After(b.lastCutAt)

	switch {
	case reason == reasonRejectedNoEndpoints:
		// Allow an in-progress pause to upgrade to a full minWindow reset,
		// while ignoring stale pre-cut responses when no pause is active.
		if b.staleAfterRecovery(afterCut, now) {
			return
		}
		extendPause(b, now, jitterPause(g.pauseDuration(out.RetryAfter, g.cfg.MaxRetryAfter)))
		b.window = float64(g.cfg.MinWindow)
		b.probing = true
		b.lastCutAt = now
		return

	case reason == reasonRejectedTTLExpired:
		if afterCut {
			g.halveBandLocked(b, now)
		}
		return

	case strings.HasPrefix(reason, reasonEvictedPrefix):
		if afterCut {
			g.observeEvictedLocked(b, out.Duration)
		}
		return

	case reason == reasonRejectedFlowLimit,
		reason == reasonRejectedOverQuota,
		reason == reasonRejectedSizeLimit,
		reason == reasonRejectedContextCancelled:
		return

	case reason == reasonRejectedSaturated || out.StatusCode == 429:
		if b.staleAfterRecovery(afterCut, now) {
			return
		}
		extendPause(b, now, jitterPause(g.pauseDuration(out.RetryAfter, time.Second)))
		if afterCut {
			g.halveBandLocked(b, now)
		}
		return

	case out.StatusCode == 502 || out.StatusCode == 503 || out.StatusCode == 504 ||
		reason == reasonRejectedShuttingDown ||
		(out.ServerError && (out.StatusCode == 0 || (out.StatusCode >= 200 && out.StatusCode < 300))):
		if b.staleAfterRecovery(afterCut, now) {
			return
		}
		extendPause(b, now, jitterPause(g.pauseDuration(out.RetryAfter, g.cfg.MaxRetryAfter)))
		if afterCut {
			g.halveBandLocked(b, now)
		}
		return
	}

	if out.ServerError || out.StatusCode < 200 || out.StatusCode >= 300 {
		return
	}

	g.updateWindowLocked(b, afterCut, max(time.Duration(0), out.QueueDuration), out.Duration)
}

func (g *ResponseFeedbackGate) halveBandLocked(b *feedbackBand, now time.Time) {
	b.window = math.Max(float64(g.cfg.MinWindow), b.window*0.5)
	b.probing = false
	b.lastCutAt = now
}

// observeEvictedLocked pulls W back by the non-productive fraction -D/(D + S)
// on in-flight eviction: the same dimensionless ratio used on 2xx queueing
// delay without the +1/W completion credit. Brief micro-gap evictions (D << S)
// preserve slack; sustained evictions under full load (D ~ S) drain W in
// O(log C) round trips.
func (g *ResponseFeedbackGate) observeEvictedLocked(b *feedbackBand, attemptDur time.Duration) {
	b.probing = false
	if attemptDur <= 0 {
		return
	}
	dSec := attemptDur.Seconds()
	b.window = math.Max(float64(g.cfg.MinWindow), b.window-dSec/(dSec+b.serviceSeconds()))
}

// updateWindowLocked adjusts the band concurrency window toward one queued
// request in the router (Little's Law equilibrium at W * q/(q + S) = 1),
// ramping +1 per completion during startup while estimated queueing < 0.5.
func (g *ResponseFeedbackGate) updateWindowLocked(b *feedbackBand, afterCut bool, qDur, attemptDur time.Duration) {
	if attemptDur > 0 {
		s := max(time.Millisecond, attemptDur-qDur)
		if b.ewmaService == 0 {
			b.ewmaService = s
		} else {
			// Step size 1/max(1, W) gives an ~1-RTT EWMA time constant across
			// all window sizes.
			b.ewmaService += time.Duration(float64(s-b.ewmaService) / math.Max(1.0, b.window))
		}
	}
	if !afterCut {
		return
	}
	limit := g.windowLimit(b.window)
	// Application-limited trickle guard: only grow W when active concurrency
	// uses more than half the window, while still allowing decreases (delta < 0).
	limited := b.inFlight*2 > limit
	qFrac := qDur.Seconds() / (qDur.Seconds() + b.serviceSeconds())
	if b.probing && b.window*qFrac < 0.5 {
		if limited {
			b.window = math.Min(float64(g.cfg.MaxWindow), b.window+1.0)
		}
		return
	}
	b.probing = false
	if delta := 1.0/b.window - qFrac; delta < 0 || limited {
		b.window = math.Min(float64(g.cfg.MaxWindow), math.Max(float64(g.cfg.MinWindow), b.window+delta))
	}
}

func (g *ResponseFeedbackGate) pauseDuration(retryAfter, fallback time.Duration) time.Duration {
	if retryAfter <= 0 {
		retryAfter = fallback
	}
	return min(retryAfter, g.cfg.MaxRetryAfter)
}

func (g *ResponseFeedbackGate) recordBandMetricsLocked(key string, b *feedbackBand, now time.Time) {
	if g.retired || g.owner.WorkerPoolID == "" {
		return
	}
	metrics.SetFeedbackBandState(g.owner.WorkerPoolID, key, b.window, now.Before(b.pausedUntil))
}

func (g *ResponseFeedbackGate) windowLimit(w float64) int {
	return max(g.cfg.MinWindow, min(g.cfg.MaxWindow, int(math.Round(w))))
}

func (g *ResponseFeedbackGate) bandLocked(key string) *feedbackBand {
	b, ok := g.bands[key]
	if !ok {
		b = &feedbackBand{
			window:  float64(g.cfg.MinWindow),
			probing: true,
		}
		g.bands[key] = b
	}
	return b
}

// BandKey returns the "classification:tier" key used to isolate msg's window.
func (g *ResponseFeedbackGate) BandKey(msg *api.InternalRequest) string {
	if msg == nil {
		return "default:default"
	}
	cls := string(msg.GetClassification())
	if cls == "" {
		cls = "default"
	}
	tier := "default"
	if msg.Labels != nil && msg.Labels[g.cfg.TierLabel] != "" {
		tier = msg.Labels[g.cfg.TierLabel]
	}
	return cls + ":" + tier
}

func jitterPause(d time.Duration) time.Duration {
	return time.Duration(float64(d) * (1.0 + 0.25*rand.Float64())) // #nosec G404 -- non-security retry jitter
}

func extendPause(b *feedbackBand, now time.Time, d time.Duration) {
	if until := now.Add(d); until.After(b.pausedUntil) {
		b.pausedUntil = until
	}
}
