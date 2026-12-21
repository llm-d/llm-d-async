package metrics

import (
	"sync"

	"github.com/llm-d/llm-d-async/pipeline"
)

type gateMetricsRetirer interface {
	RetireGateMetrics()
}

// RetireGateMetrics releases instance series when a gate that owns them is removed.
func RetireGateMetrics(gate pipeline.Gate) {
	if r, ok := gate.(gateMetricsRetirer); ok {
		r.RetireGateMetrics()
	}
}

// DrainingGates tracks instance series still held by an old queue's leases.
// A replacement with identical labels takes ownership before its first poll.
type DrainingGates struct {
	instances sync.Map
}

// GateInstanceMetrics identifies one metric gate in its owner's configuration.
type GateInstanceMetrics struct {
	Owner         pipeline.GateOwner
	InferencePool string
	Type          string
	Index         string

	mu       sync.Mutex
	retired  bool
	draining *DrainingGates
}

func (g *GateInstanceMetrics) labels() [6]string {
	return [6]string{g.Owner.QueueID, g.Owner.QueueName, g.Owner.WorkerPoolID, g.InferencePool, g.Type, g.Index}
}

// Drain freezes the last reading until the last release or a label takeover.
func (g *GateInstanceMetrics) Drain(d *DrainingGates) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.draining = d
	d.instances.Store(g.labels(), g)
}

// Activate also moves the labels of a reused gate if its queue or pool changed.
func (g *GateInstanceMetrics) Activate(d *DrainingGates, owner pipeline.GateOwner) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.Owner != owner {
		g.deleteLocked()
		g.Owner = owner
	}
	// Keep the last sample visible until the new gate reports a reading.
	// Synchronize with the final release, which may be retiring it now.
	if old, ok := d.instances.LoadAndDelete(g.labels()); ok && old != g {
		prior := old.(*GateInstanceMetrics)
		prior.mu.Lock()
		prior.retired = true
		prior.mu.Unlock()
	}
}

// Record preserves the last usable value and threshold while a source is unavailable.
func (g *GateInstanceMetrics) Record(value, threshold float64, available bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.draining != nil {
		return
	}
	owner := g.Owner
	if available {
		SetGateMetricValue(value, threshold, owner.QueueID, owner.QueueName, owner.WorkerPoolID, g.InferencePool)
	}
	SetGateMetricSourceAvailable(available, owner.QueueID, owner.QueueName, owner.WorkerPoolID, g.InferencePool)
	if g.retired || g.Type == "" {
		return
	}
	labels := g.labels()
	sourceAvailable := 0.0
	if available {
		gateInstanceValue.WithLabelValues(labels[:]...).Set(value)
		gateInstanceThreshold.WithLabelValues(labels[:]...).Set(threshold)
		sourceAvailable = 1
	}
	gateInstanceSourceAvailable.WithLabelValues(labels[:]...).Set(sourceAvailable)
}

// Retire removes this gate's instance series unless a replacement owns them.
// A late query must not recreate those series or update the replacement's readings.
// Sibling gates share the four-label v1 gauges, so retiring one leaves them intact.
func (g *GateInstanceMetrics) Retire() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.retired {
		return
	}
	g.retired = true
	g.deleteLocked()
	if g.draining != nil {
		g.draining.instances.Delete(g.labels())
	}
}

func (g *GateInstanceMetrics) deleteLocked() {
	labels := g.labels()
	gateInstanceValue.DeleteLabelValues(labels[:]...)
	gateInstanceThreshold.DeleteLabelValues(labels[:]...)
	gateInstanceSourceAvailable.DeleteLabelValues(labels[:]...)
}
