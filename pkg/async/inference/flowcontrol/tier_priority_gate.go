package flowcontrol

import (
	"context"
	"fmt"

	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/metrics"
)

var _ pipeline.Gate = (*TierPriorityAdmissionGate)(nil)

type TierPriorityAdmissionGate struct {
	saturationGate pipeline.Gate
	tierLabel      string
}

func NewTierPriorityAdmissionGate(saturationGate pipeline.Gate, tierLabel string) *TierPriorityAdmissionGate {
	if tierLabel == "" {
		tierLabel = "tier"
	}
	return &TierPriorityAdmissionGate{
		saturationGate: saturationGate,
		tierLabel:      tierLabel,
	}
}

func (g *TierPriorityAdmissionGate) RetireGateMetrics() {
	metrics.RetireGateMetrics(g.saturationGate)
}

// BeginReleaseShutdown forwards shutdown cancellation to the saturation gate if supported.
func (g *TierPriorityAdmissionGate) BeginReleaseShutdown(ctx context.Context) {
	type releaseShutdowner interface {
		BeginReleaseShutdown(context.Context)
	}
	if s, ok := g.saturationGate.(releaseShutdowner); ok {
		s.BeginReleaseShutdown(ctx)
	}
}

func (g *TierPriorityAdmissionGate) Budget(ctx context.Context) float64 {
	return g.saturationGate.Budget(ctx)
}

func (g *TierPriorityAdmissionGate) Apply(ctx context.Context, msg *api.InternalRequest, releases *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	satRes, err := g.saturationGate.Apply(ctx, msg, releases)
	if err != nil {
		return pipeline.Verdict{}, fmt.Errorf("saturation gate failed: %w", err)
	}

	switch satRes.Action {
	case pipeline.ActionContinue:
		return pipeline.Continue(), nil
	case pipeline.ActionDrop:
		// The inner gate already decided this request's outcome.
		return satRes, nil
	}

	// Refuse and Wait both mean the pool has no room for this request. Keep
	// the inner gate's reason so the decision is counted under its cause.
	classification := msg.GetClassification()
	if classification == api.ClassificationReserved {
		return pipeline.Wait().WithReason(satRes.Reason), nil
	}

	tier := ""
	if msg.Labels != nil {
		tier = msg.Labels[g.tierLabel]
	}

	if tier == string(api.TierInteractive) && classification == api.ClassificationOverflow {
		result := &api.ResultMessage{
			ID:      msg.PublicRequest.ReqID(),
			Payload: `{"error": "Too Many Requests", "code": 429}`,
			Routing: msg.InternalRouting,
		}
		return pipeline.Drop(result), nil
	}

	return pipeline.Refuse().WithReason(satRes.Reason), nil
}
