package flowcontrol

import (
	"context"
	"fmt"
	"time"

	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/metrics"
)

var (
	_ pipeline.Gate             = (*TierPriorityAdmissionGate)(nil)
	_ pipeline.FeedbackObserver = (*TierPriorityAdmissionGate)(nil)
)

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

// ObserveOutcome forwards dispatch feedback to the inner saturation gate if it observes outcomes.
func (g *TierPriorityAdmissionGate) ObserveOutcome(msg *api.InternalRequest, sentAt time.Time, outcome pipeline.DispatchOutcome) {
	if obs, ok := g.saturationGate.(pipeline.FeedbackObserver); ok {
		obs.ObserveOutcome(msg, sentAt, outcome)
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

	isSaturated := satRes.Action == pipeline.ActionRefuse

	if !isSaturated {
		return pipeline.Continue(), nil
	}

	classification := msg.GetClassification()
	if classification == api.ClassificationReserved {
		return pipeline.Wait(), nil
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

	return pipeline.Refuse(), nil
}
