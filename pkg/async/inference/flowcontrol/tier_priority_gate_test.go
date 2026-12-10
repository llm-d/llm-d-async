package flowcontrol

import (
	"context"
	"testing"

	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/metrics"
	"github.com/stretchr/testify/assert"
)

func TestTierPriorityAdmissionGate_Budget(t *testing.T) {
	satGate := DispatchGateFunc(func(ctx context.Context) float64 { return 1.0 })
	gate := NewTierPriorityAdmissionGate(satGate, "tier")
	assert.Equal(t, 1.0, gate.Budget(context.Background()))
}

func TestTierPriorityAdmissionGate_Apply(t *testing.T) {
	satGate := DispatchGateFunc(func(ctx context.Context) float64 { return 0.0 })   // Always returns Refuse (Saturated)
	unsatGate := DispatchGateFunc(func(ctx context.Context) float64 { return 1.0 }) // Always returns Continue (Unsaturated)

	t.Run("Not saturated - Continue", func(t *testing.T) {
		gate := NewTierPriorityAdmissionGate(unsatGate, "tier")
		msg := api.NewInternalRequest(api.InternalRouting{
			Labels: map[string]string{
				"tier": "interactive",
			},
		}, &api.RequestMessage{ID: "req"})
		msg.SetClassification(api.ClassificationReserved)

		var releases []pipeline.GateReleaseFunc
		res, err := gate.Apply(context.Background(), msg, &releases)
		assert.NoError(t, err)
		assert.Equal(t, pipeline.ActionContinue, res.Action)
	})

	t.Run("Saturated - Reserved - Wait", func(t *testing.T) {
		gate := NewTierPriorityAdmissionGate(satGate, "tier")
		msg := api.NewInternalRequest(api.InternalRouting{
			Labels: map[string]string{
				"tier": "interactive",
			},
		}, &api.RequestMessage{ID: "req"})
		msg.SetClassification(api.ClassificationReserved)

		var releases []pipeline.GateReleaseFunc
		res, err := gate.Apply(context.Background(), msg, &releases)
		assert.NoError(t, err)
		assert.Equal(t, pipeline.ActionWait, res.Action)
	})

	t.Run("Saturated - Overflow Interactive - Drop 429", func(t *testing.T) {
		gate := NewTierPriorityAdmissionGate(satGate, "tier")
		msg := api.NewInternalRequest(api.InternalRouting{
			Labels: map[string]string{
				"tier": "interactive",
			},
		}, &api.RequestMessage{ID: "req"})
		msg.SetClassification(api.ClassificationOverflow)

		var releases []pipeline.GateReleaseFunc
		res, err := gate.Apply(context.Background(), msg, &releases)
		assert.NoError(t, err)
		assert.Equal(t, pipeline.ActionDrop, res.Action)
		assert.NotNil(t, res.Result)
		assert.Contains(t, res.Result.Payload, `"code": 429`)
	})

	t.Run("Saturated - Overflow Async - Refuse", func(t *testing.T) {
		gate := NewTierPriorityAdmissionGate(satGate, "tier")
		msg := api.NewInternalRequest(api.InternalRouting{
			Labels: map[string]string{
				"tier": "async",
			},
		}, &api.RequestMessage{ID: "req"})
		msg.SetClassification(api.ClassificationOverflow)

		var releases []pipeline.GateReleaseFunc
		res, err := gate.Apply(context.Background(), msg, &releases)
		assert.NoError(t, err)
		assert.Equal(t, pipeline.ActionRefuse, res.Action)
	})

	t.Run("Saturated - Overflow Batch - Refuse", func(t *testing.T) {
		gate := NewTierPriorityAdmissionGate(satGate, "tier")
		msg := api.NewInternalRequest(api.InternalRouting{
			Labels: map[string]string{
				"tier": "batch",
			},
		}, &api.RequestMessage{ID: "req"})
		msg.SetClassification(api.ClassificationOverflow)

		var releases []pipeline.GateReleaseFunc
		res, err := gate.Apply(context.Background(), msg, &releases)
		assert.NoError(t, err)
		assert.Equal(t, pipeline.ActionRefuse, res.Action)
	})
}

func TestTierPriorityAdmissionGate_InnerVerdicts(t *testing.T) {
	closed := DispatchGateFunc(func(ctx context.Context) float64 { return 0.0 })
	innerDrop := &api.ResultMessage{ID: "req", Payload: `{"error": "inner drop"}`}

	tests := []struct {
		name           string
		inner          pipeline.Gate
		tier           string
		classification api.QuotaClassification
		wantAction     pipeline.VerdictAction
		wantReason     string
		wantResult     *api.ResultMessage
	}{
		{
			name:           "inner wait - overflow async - refuse",
			inner:          NewWaitOnRefuseGate(closed),
			tier:           "async",
			classification: api.ClassificationOverflow,
			wantAction:     pipeline.ActionRefuse,
		},
		{
			name:           "inner wait - reserved - wait",
			inner:          NewWaitOnRefuseGate(closed),
			tier:           "async",
			classification: api.ClassificationReserved,
			wantAction:     pipeline.ActionWait,
		},
		{
			name:           "inner wait - overflow interactive - drop 429",
			inner:          NewWaitOnRefuseGate(closed),
			tier:           "interactive",
			classification: api.ClassificationOverflow,
			wantAction:     pipeline.ActionDrop,
		},
		{
			name:           "inner drop - passed through",
			inner:          &mockGate{verdict: pipeline.Drop(innerDrop)},
			tier:           "async",
			classification: api.ClassificationReserved,
			wantAction:     pipeline.ActionDrop,
			wantResult:     innerDrop,
		},
		{
			name:           "inner refuse reason - overflow async - reason kept",
			inner:          &mockGate{verdict: pipeline.Refuse().WithReason(metrics.ReasonQuotaExhausted)},
			tier:           "async",
			classification: api.ClassificationOverflow,
			wantAction:     pipeline.ActionRefuse,
			wantReason:     metrics.ReasonQuotaExhausted,
		},
		{
			name:           "inner refuse reason - reserved - reason kept",
			inner:          &mockGate{verdict: pipeline.Refuse().WithReason(metrics.ReasonQuotaExhausted)},
			tier:           "async",
			classification: api.ClassificationReserved,
			wantAction:     pipeline.ActionWait,
			wantReason:     metrics.ReasonQuotaExhausted,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gate := NewTierPriorityAdmissionGate(tt.inner, "tier")
			msg := api.NewInternalRequest(api.InternalRouting{
				Labels: map[string]string{"tier": tt.tier},
			}, &api.RequestMessage{ID: "req"})
			msg.SetClassification(tt.classification)

			var releases []pipeline.GateReleaseFunc
			res, err := gate.Apply(context.Background(), msg, &releases)
			assert.NoError(t, err)
			assert.Equal(t, tt.wantAction, res.Action)
			assert.Equal(t, tt.wantReason, res.Reason)
			if tt.wantResult != nil {
				assert.Same(t, tt.wantResult, res.Result)
			}
		})
	}
}
