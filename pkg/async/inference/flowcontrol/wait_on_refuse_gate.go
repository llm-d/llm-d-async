package flowcontrol

import (
	"context"
	"fmt"
	"time"

	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/internal/feedback"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/metrics"
)

var (
	_ pipeline.Gate     = (*WaitOnRefuseGate)(nil)
	_ feedback.Observer = (*WaitOnRefuseGate)(nil)
)

// WaitOnRefuseGate wraps a single inner gate and converts any ActionRefuse
// verdict from the inner gate into ActionWait.
type WaitOnRefuseGate struct {
	inner pipeline.Gate
}

// NewWaitOnRefuseGate creates a WaitOnRefuseGate with the given inner gate.
func NewWaitOnRefuseGate(inner pipeline.Gate) *WaitOnRefuseGate {
	return &WaitOnRefuseGate{inner: inner}
}

func (w *WaitOnRefuseGate) RetireGateMetrics() {
	metrics.RetireGateMetrics(w.inner)
}

// ObserveOutcome forwards dispatch feedback to the wrapped gate if it observes outcomes.
func (w *WaitOnRefuseGate) ObserveOutcome(msg *api.InternalRequest, sentAt time.Time, outcome feedback.DispatchOutcome) {
	if obs, ok := w.inner.(feedback.Observer); ok {
		obs.ObserveOutcome(msg, sentAt, outcome)
	}
}

// Budget implements pipeline.Gate.
// Returns the same budget as the inner gate.
func (w *WaitOnRefuseGate) Budget(ctx context.Context) float64 {
	return w.inner.Budget(ctx)
}

// Apply implements pipeline.Gate.
// Calls Apply on the inner gate and overrides ActionRefuse to ActionWait.
func (w *WaitOnRefuseGate) Apply(ctx context.Context, msg *api.InternalRequest, releases *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	return w.ApplyWithRollback(ctx, msg, releases, nil)
}

// ApplyWithRollback implements pipeline.RollbackGate with the rollbacks of the inner gate.
func (w *WaitOnRefuseGate) ApplyWithRollback(ctx context.Context, msg *api.InternalRequest, releases, rollbacks *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	verdict, err := pipeline.ApplyWithRollback(ctx, msg, w.inner, releases, rollbacks)
	if err != nil {
		return verdict, fmt.Errorf("inner gate apply failed: %w", err)
	}
	if verdict.Action == pipeline.ActionRefuse {
		verdict.Action = pipeline.ActionWait
	}
	return verdict, nil
}
