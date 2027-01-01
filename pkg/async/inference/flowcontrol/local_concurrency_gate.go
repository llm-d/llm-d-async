package flowcontrol

import (
	"context"
	"fmt"
	"sync"

	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
)

var _ pipeline.Gate = (*LocalConcurrencyGate)(nil)

type GatingMode string

const (
	GatingModeBlocking    GatingMode = "blocking"
	GatingModeClassifying GatingMode = "classifying"
)

// LocalConcurrencyGate limits the number of concurrent in-flight requests
// processed from a single queue locally.
type LocalConcurrencyGate struct {
	mu         sync.Mutex
	limit      int
	inFlight   int
	gatingMode GatingMode
	changed    chan struct{}
	previous   func() (int, <-chan struct{})
}

// NewLocalConcurrencyGate creates a new LocalConcurrencyGate with the specified limit.
func NewLocalConcurrencyGate(limit int) *LocalConcurrencyGate {
	return &LocalConcurrencyGate{
		limit:      limit,
		gatingMode: GatingModeClassifying,
	}
}

// WithGatingMode configures the gating mode (blocking or classifying).
func (g *LocalConcurrencyGate) WithGatingMode(mode GatingMode) *LocalConcurrencyGate {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.gatingMode = mode
	return g
}

// SetPreviousInFlight connects a newly built gate to requests admitted under
// earlier configurations. The snapshot and its change signal are atomic.
func (g *LocalConcurrencyGate) SetPreviousInFlight(previous func() (int, <-chan struct{})) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.previous = previous
}

func (g *LocalConcurrencyGate) availableLocked() (int, <-chan struct{}) {
	var prior int
	var changed <-chan struct{}
	if g.previous != nil {
		prior, changed = g.previous()
	}
	return g.limit - g.inFlight - prior, changed
}

// Budget returns the fraction of available capacity in [0.0, 1.0].
func (g *LocalConcurrencyGate) Budget(ctx context.Context) float64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	free, _ := g.availableLocked()
	if free <= 0 {
		return 0
	}
	return float64(free) / float64(g.limit)
}

// Apply uses the same capacity check in both modes, including when a lower
// limit leaves more outstanding requests than slots.
func (g *LocalConcurrencyGate) Apply(ctx context.Context, msg *api.InternalRequest, releases *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	for {
		g.mu.Lock()
		free, previousChanged := g.availableLocked()
		if free > 0 {
			g.inFlight++
			g.mu.Unlock()
			if releases != nil {
				*releases = append(*releases, sync.OnceFunc(g.release))
			}
			return pipeline.Continue(), nil
		}
		if g.limit <= 0 || g.gatingMode != GatingModeBlocking {
			g.mu.Unlock()
			return pipeline.Refuse(), nil
		}
		if g.changed == nil {
			g.changed = make(chan struct{})
		}
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-changed:
		case <-previousChanged:
		case <-ctx.Done():
			return pipeline.Verdict{}, fmt.Errorf("context canceled: %w", ctx.Err())
		}
	}
}

func (g *LocalConcurrencyGate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.inFlight--
	if g.changed != nil {
		close(g.changed)
		g.changed = nil
	}
}
