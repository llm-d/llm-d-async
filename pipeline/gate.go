package pipeline

import (
	"context"

	"github.com/llm-d/llm-d-async/api"
)

// VerdictAction represents the action to take after evaluating admission gates.
type VerdictAction int

const (
	// ActionContinue allows the request to be dispatched.
	ActionContinue VerdictAction = iota
	// ActionDrop permanently discards the request and optionally returns a result.
	ActionDrop
	// ActionRefuse temporarily rejects the request and requests redelivery/re-enqueue.
	ActionRefuse
	// ActionWait temporarily parks the worker goroutine until capacity opens.
	ActionWait
)

// Verdict carries the outcome of a gating decision.
type Verdict struct {
	Action VerdictAction
	Result *api.ResultMessage
	// Reason names why a Refuse or Wait verdict was issued and becomes the
	// reason label of async_gate_decisions_total. Gates that leave it empty
	// are recorded as gate_closed; a quota gate that refuses an over-quota
	// request sets quota_exhausted. Wrapping gates pass it through.
	Reason string
}

// WithReason returns a copy of the verdict carrying the given reason.
func (v Verdict) WithReason(reason string) Verdict {
	v.Reason = reason
	return v
}

// Continue returns a verdict to proceed.
func Continue() Verdict {
	return Verdict{Action: ActionContinue}
}

// Drop returns a verdict to terminate the request permanently.
func Drop(result *api.ResultMessage) Verdict {
	return Verdict{Action: ActionDrop, Result: result}
}

// Refuse returns a verdict to temporarily reject and redeliver/re-enqueue the request.
func Refuse() Verdict {
	return Verdict{Action: ActionRefuse}
}

// Wait returns a verdict to temporarily park the worker.
func Wait() Verdict {
	return Verdict{Action: ActionWait}
}

// GateReleaseFunc defines the signature for gating resource release/cleanup closures.
type GateReleaseFunc func()

// ReleaseGateReleases executes all release functions in the slice in reverse order.
func ReleaseGateReleases(releases []GateReleaseFunc) {
	for i := len(releases) - 1; i >= 0; i-- {
		if releases[i] != nil {
			releases[i]()
		}
	}
}

// Gate defines a unified interface for system capacity and request admission control.
type Gate interface {
	// Budget returns the system dispatch capacity budget in the range [0.0, 1.0].
	// budget represents the fraction of system capacity available for new requests.
	// A value of 0.0 indicates no available capacity (system at max allowed).
	// A value of 1.0 indicates full capacity available (system is idle).
	// The system always returns a valid value, even in case of internal error.
	Budget(ctx context.Context) float64
	// Apply applies the gating logic to a request. On queues that store payloads
	// under their own keys, msg does not carry its payload yet.
	Apply(ctx context.Context, msg *api.InternalRequest, releases *[]GateReleaseFunc) (Verdict, error)
}

// RollbackGate is an optional interface for a Gate whose admission outlives the
// request, such as a charge against a rate window. Releases also run when a
// request completes, so they cannot undo such an admission.
type RollbackGate interface {
	Gate
	// ApplyWithRollback is Apply, and also appends to rollbacks what undoes the
	// admission of a request that a later gate does not let through. It appends
	// nothing when it returns an error or a non-continue verdict.
	ApplyWithRollback(ctx context.Context, msg *api.InternalRequest, releases, rollbacks *[]GateReleaseFunc) (Verdict, error)
}

// ApplyWithRollback applies gate, collecting rollbacks if it is a RollbackGate.
func ApplyWithRollback(ctx context.Context, msg *api.InternalRequest, gate Gate, releases, rollbacks *[]GateReleaseFunc) (Verdict, error) {
	if g, ok := gate.(RollbackGate); ok {
		return g.ApplyWithRollback(ctx, msg, releases, rollbacks)
	}
	return gate.Apply(ctx, msg, releases)
}

// ApplyChain runs a series of gates sequentially. If any gate fails or indicates a non-continue
// verdict, the chain terminates immediately and rolls back any state acquired by previous gates in the chain.
func ApplyChain(ctx context.Context, msg *api.InternalRequest, gates []Gate, releases *[]GateReleaseFunc) (Verdict, error) {
	return ApplyChainWithRollback(ctx, msg, gates, releases, nil)
}

// ApplyChainWithRollback is ApplyChain for a chain nested in another one. When every gate
// continues, it appends their rollbacks to rollbacks, unless rollbacks is nil.
func ApplyChainWithRollback(ctx context.Context, msg *api.InternalRequest, gates []Gate, releases, rollbacks *[]GateReleaseFunc) (Verdict, error) {
	var snapshot int
	if releases != nil {
		snapshot = len(*releases)
	}
	var chainRollbacks []GateReleaseFunc
	for _, gate := range gates {
		verdict, err := ApplyWithRollback(ctx, msg, gate, releases, &chainRollbacks)
		if err != nil || verdict.Action != ActionContinue {
			ReleaseGateReleases(chainRollbacks)
			if releases != nil {
				// Rollback releases acquired in this chain
				for i := len(*releases) - 1; i >= snapshot; i-- {
					if (*releases)[i] != nil {
						(*releases)[i]()
					}
				}
				*releases = (*releases)[:snapshot]
			}
			return verdict, err
		}
	}
	if rollbacks != nil {
		*rollbacks = append(*rollbacks, chainRollbacks...)
	}
	return Continue(), nil
}

// GateOwner identifies the queue or worker pool a gate was created for. It is
// stamped by the message queue implementation at construction time and is never
// read from user config, so a gate's own metrics can carry the same
// queue_id/queue_name/pool_name labels as the owner's other series. A pool-level
// gate leaves the queue fields empty.
type GateOwner struct {
	QueueID      string
	QueueName    string
	WorkerPoolID string
}

// GateConfig holds the configuration for a single gate instance.
type GateConfig struct {
	GateType   string         `json:"gate_type,omitempty"`
	GateParams map[string]any `json:"gate_params,omitempty"`

	// Owner is set by the caller of CreateGate, not deserialized from config.
	Owner GateOwner `json:"-"`

	// PoolWorkers is the owning worker pool's configured concurrency, populated
	// for pool-level gates so gates can default their window ceiling to pool size.
	PoolWorkers int `json:"-"`
}

// GateFactory defines the interface for creating Gate instances.
type GateFactory interface {
	CreateGate(cfg GateConfig) (Gate, error)
}

var _ Gate = DispatchGateFunc(nil)

// DispatchGateFunc is a function type that implements Gate.
type DispatchGateFunc func(context.Context) float64

func (f DispatchGateFunc) Budget(ctx context.Context) float64 {
	return f(ctx)
}

func (f DispatchGateFunc) Apply(ctx context.Context, msg *api.InternalRequest, releases *[]GateReleaseFunc) (Verdict, error) {
	if f(ctx) <= 0.0 {
		return Refuse(), nil
	}
	return Continue(), nil
}

// ConstOpenGate returns a gate that is always open and has full capacity.
func ConstOpenGate() Gate {
	return DispatchGateFunc(func(ctx context.Context) float64 { return 1.0 })
}
