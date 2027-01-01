package redis

import (
	"context"
	"fmt"
	"sync"

	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/metrics"
)

// queueLeases spans gate replacements for one queue ID. Count a dispatch
// once even if the old and new gates have different numbers of local limits.
type queueLeases struct {
	mu       sync.Mutex
	previous int
	changed  chan struct{}
}

func (l *queueLeases) snapshot() (int, <-chan struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.previous, l.changed
}

// queueGate tracks successful admissions under one gate configuration.
type queueGate struct {
	pipeline.Gate
	leases        *queueLeases
	instances     []*metrics.GateInstanceMetrics
	usesOwnerPool bool
	// Protected by leases.mu.
	inFlight int
	retired  bool
}

var _ pipeline.Gate = (*queueGate)(nil)

func newQueueGate(gate pipeline.Gate, old *queueGate) *queueGate {
	g := &queueGate{Gate: gate, leases: &queueLeases{}}
	if old != nil {
		g.leases = old.leases
	}
	g.bind(gate, old != nil)
	return g
}

func (g *queueGate) bind(gate pipeline.Gate, replacement bool) {
	if dependent, ok := gate.(interface{ UsesOwnerPool() bool }); ok && dependent.UsesOwnerPool() {
		g.usesOwnerPool = true
	}
	if local, ok := gate.(interface {
		SetPreviousInFlight(func() (int, <-chan struct{}))
	}); ok && replacement {
		local.SetPreviousInFlight(g.leases.snapshot)
	}
	if metric, ok := gate.(interface {
		GateInstance() *metrics.GateInstanceMetrics
	}); ok {
		g.instances = append(g.instances, metric.GateInstance())
	}
	if group, ok := gate.(interface{ VisitChildren(func(pipeline.Gate)) }); ok {
		group.VisitChildren(func(child pipeline.Gate) { g.bind(child, replacement) })
	}
}

func (g *queueGate) Apply(ctx context.Context, msg *api.InternalRequest, releases *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	var inner []pipeline.GateReleaseFunc
	v, err := g.Gate.Apply(ctx, msg, &inner)
	if err != nil {
		pipeline.ReleaseGateReleases(inner)
		return v, fmt.Errorf("applying queue gate: %w", err)
	}
	if v.Action != pipeline.ActionContinue || releases == nil {
		pipeline.ReleaseGateReleases(inner)
		return v, nil
	}
	// Never hold the lease lock across a blocking Apply. If a swap won the
	// race, roll back the old decision instead of admitting under a stale cap.
	g.leases.mu.Lock()
	if g.retired {
		g.leases.mu.Unlock()
		pipeline.ReleaseGateReleases(inner)
		return pipeline.Refuse(), nil
	}
	g.inFlight++
	g.leases.mu.Unlock()
	*releases = append(*releases, sync.OnceFunc(func() {
		pipeline.ReleaseGateReleases(inner)
		g.release()
	}))
	return v, nil
}

func (g *queueGate) release() {
	l := g.leases
	l.mu.Lock()
	g.inFlight--
	if g.retired {
		l.previous--
		close(l.changed)
		l.changed = nil
		if l.previous > 0 {
			l.changed = make(chan struct{})
		}
	}
	last := g.retired && g.inFlight == 0
	l.mu.Unlock()
	if last {
		metrics.RetireGateMetrics(g.Gate)
	}
}

// retire runs only after the commit callback succeeds. Existing releases
// now return capacity to all subsequent configurations of this queue.
func (g *queueGate) retire(draining *metrics.DrainingGates) {
	l := g.leases
	l.mu.Lock()
	g.retired = true
	if g.inFlight == 0 {
		l.mu.Unlock()
		metrics.RetireGateMetrics(g.Gate)
		return
	}
	l.previous += g.inFlight
	if l.changed == nil {
		l.changed = make(chan struct{})
	}
	for _, instance := range g.instances {
		instance.Drain(draining)
	}
	l.mu.Unlock()
}
