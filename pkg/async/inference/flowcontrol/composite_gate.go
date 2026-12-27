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
	"time"

	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/internal/feedback"
	pipeline "github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/metrics"
)

var (
	_ pipeline.Gate     = (*CompositeGate)(nil)
	_ feedback.Observer = (*CompositeGate)(nil)
)

// CompositeGate combines multiple pipeline.Gates.
// It returns the minimum budget across all inner Gates.
// It applies all inner gates (all or nothing) to incoming requests.
type CompositeGate struct {
	gates []pipeline.Gate
}

// NewCompositeGate creates a CompositeGate with the given inner gates.
func NewCompositeGate(gates ...pipeline.Gate) *CompositeGate {
	return &CompositeGate{gates: gates}
}

func (c *CompositeGate) RetireGateMetrics() {
	for _, gate := range c.gates {
		metrics.RetireGateMetrics(gate)
	}
}

// BeginReleaseShutdown forwards shutdown cancellation to inner gates that support it.
func (c *CompositeGate) BeginReleaseShutdown(ctx context.Context) {
	type releaseShutdowner interface {
		BeginReleaseShutdown(context.Context)
	}
	for _, gate := range c.gates {
		if s, ok := gate.(releaseShutdowner); ok {
			s.BeginReleaseShutdown(ctx)
		}
	}
}

// ObserveOutcome forwards dispatch feedback to every inner gate that observes outcomes.
func (c *CompositeGate) ObserveOutcome(msg *api.InternalRequest, sentAt time.Time, outcome feedback.DispatchOutcome) {
	for _, gate := range c.gates {
		if obs, ok := gate.(feedback.Observer); ok {
			obs.ObserveOutcome(msg, sentAt, outcome)
		}
	}
}

// Budget implements pipeline.Gate.
// Returns the minimum budget across all inner gates.
// If there are no inner gates, it returns 1.0.
func (c *CompositeGate) Budget(ctx context.Context) float64 {
	if len(c.gates) == 0 {
		return 1.0
	}

	minBudget := 1.0
	for _, gate := range c.gates {
		budget := gate.Budget(ctx)
		if budget < minBudget {
			minBudget = budget
		}
	}
	return minBudget
}

func (c *CompositeGate) Apply(ctx context.Context, msg *api.InternalRequest, releases *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	return pipeline.ApplyChain(ctx, msg, c.gates, releases)
}
