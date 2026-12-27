package flowcontrol

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/metrics"
)

var _ pipeline.Gate = (*QuotaGate)(nil)

type QuotaMode string

const (
	QuotaModeRateLimit   QuotaMode = "rate-limit"
	QuotaModeConcurrency QuotaMode = "concurrency"
)

// QuotaStore counts quota usage shared by every dispatcher that uses the same store.
type QuotaStore interface {
	// AcquireSlot takes one of limit concurrent slots for key. ok is false when
	// every slot is held; release returns the slot.
	AcquireSlot(ctx context.Context, key string, limit int) (release func(), ok bool, err error)
	// Admit counts one request for key unless limit requests were admitted in
	// the trailing window.
	Admit(ctx context.Context, key string, limit int, window time.Duration) (bool, error)
}

// QuotaGate limits requests per value of a request metadata attribute, or per
// static configured attributeValue when set.
type QuotaGate struct {
	store           QuotaStore
	attribute       string
	attributeValue  string
	mode            QuotaMode
	gatingMode      GatingMode
	limit           int
	window          time.Duration
	prefix          string
	precheck        atomic.Pointer[QuotaPrecheckCache]
	retired         atomic.Bool
	retireMu        sync.Mutex
	attached        int
	retiredCalls    int
	nextListenerID  uint64
	retireListeners map[uint64]func()
}

func NewQuotaGate(store QuotaStore, attribute string, mode QuotaMode, limit int, window time.Duration, prefix string) *QuotaGate {
	return &QuotaGate{
		store:      store,
		attribute:  attribute,
		mode:       mode,
		gatingMode: GatingModeBlocking,
		limit:      limit,
		window:     window,
		prefix:     prefix,
	}
}

func (g *QuotaGate) WithGatingMode(mode GatingMode) *QuotaGate {
	g.gatingMode = mode
	return g
}

// WithAttributeValue pins the quota identity to a static configured value,
// ignoring request metadata for both accounting and anti-spoofing.
func (g *QuotaGate) WithAttributeValue(val string) *QuotaGate {
	g.attributeValue = val
	return g
}

// BindPrecheck atomically attaches a QuotaPrecheckCache used by Budget() for
// lock-free bulk quota hints and invalidated when concurrency slots release.
func (g *QuotaGate) BindPrecheck(cache *QuotaPrecheckCache) {
	g.precheck.Store(cache)
}

// AttachOwner registers a live queue incarnation referencing g and an optional
// retirement listener fired when retiredCalls reaches attached. The returned
// unregister function detaches only the listener; it never decrements attached
// because ReconfigureQueues calls RetireGateMetrics once per removed incarnation.
func (g *QuotaGate) AttachOwner(onRetire func()) func() {
	g.retireMu.Lock()
	g.attached++
	g.retired.Store(g.retiredCalls > 0 && g.retiredCalls >= g.attached)
	var id uint64
	if onRetire != nil {
		if g.retireListeners == nil {
			g.retireListeners = make(map[uint64]func())
		}
		g.nextListenerID++
		id = g.nextListenerID
		g.retireListeners[id] = onRetire
	}
	g.retireMu.Unlock()
	if onRetire == nil {
		return func() {}
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			g.retireMu.Lock()
			delete(g.retireListeners, id)
			g.retireMu.Unlock()
		})
	}
}

// RetireGateMetrics records retirement of one owning incarnation. For gates
// reused across label-only reloads (e.g. PR #662 pointer reuse), g remains
// active until retiredCalls reaches attached; listeners run outside retireMu.
func (g *QuotaGate) RetireGateMetrics() {
	g.retireMu.Lock()
	g.retiredCalls++
	nowRetired := g.retiredCalls >= g.attached
	g.retired.Store(nowRetired)
	var listeners []func()
	if nowRetired && len(g.retireListeners) > 0 {
		listeners = make([]func(), 0, len(g.retireListeners))
		for _, fn := range g.retireListeners {
			listeners = append(listeners, fn)
		}
		clear(g.retireListeners)
	}
	g.retireMu.Unlock()
	for _, fn := range listeners {
		fn()
	}
}

// IsRetired reports whether RetireGateMetrics has been called on g.
func (g *QuotaGate) IsRetired() bool { return g.retired.Load() }

// BeginReleaseShutdown forwards shutdown cancellation to stores that support
// cancellation-aware slot releases.
func (g *QuotaGate) BeginReleaseShutdown(ctx context.Context) {
	type releaseShutdowner interface {
		BeginReleaseShutdown(context.Context)
	}
	if s, ok := g.store.(releaseShutdowner); ok {
		s.BeginReleaseShutdown(ctx)
	}
}

// StaticQuota returns the gate's static quota descriptor when attribute_value
// is configured.
func (g *QuotaGate) StaticQuota() (QuotaDescriptor, bool) {
	if g.attributeValue == "" {
		return QuotaDescriptor{}, false
	}
	return QuotaDescriptor{
		Key:            g.quotaKey(g.attributeValue),
		Attribute:      g.attribute,
		AttributeValue: g.attributeValue,
		Mode:           g.mode,
		GatingMode:     g.gatingMode,
		Limit:          g.limit,
		Window:         g.window,
	}, true
}

// BatchChecker returns the underlying BatchQuotaChecker when supported and non-nil.
func (g *QuotaGate) BatchChecker() (BatchQuotaChecker, bool) {
	checker, ok := g.store.(BatchQuotaChecker)
	if !ok || isNilValue(checker) {
		return nil, false
	}
	if bgk, ok := checker.(batchGroupKeyer); ok && isNilValue(bgk.BatchGroupKey()) {
		return nil, false
	}
	return checker, true
}

// BackendKey returns the canonical backend identity used to namespace
// pre-check snapshots and invalidations for g.
func (g *QuotaGate) BackendKey() (any, bool) {
	return gateBackendKey(g)
}

func (g *QuotaGate) quotaKey(val string) string {
	return fmt.Sprintf("%s%s:%s", g.prefix, g.attribute, val)
}

// Budget implements pipeline.Gate. Static blocking quota gates consult their
// bound QuotaPrecheckCache to skip polling exhausted queues without Redis Lua
// calls; classifying, dynamic, retired, unsupported, and uncached gates return 1.0.
func (g *QuotaGate) Budget(ctx context.Context) float64 {
	if g.gatingMode == GatingModeBlocking && g.attributeValue != "" && !g.retired.Load() {
		if cache := g.precheck.Load(); cache != nil {
			if bk, ok := g.BackendKey(); ok {
				if desc, ok := g.StaticQuota(); ok && !cache.HasCapacity(bk, desc) {
					return 0.0
				}
			}
		}
	}
	return 1.0
}

// ClassificationScope identifies requests that share a quota classification
// outcome within one poll pass, letting pre-claim callers skip redundant
// checks for the same scope after a pool gate refuses.
func (g *QuotaGate) ClassificationScope(msg *api.InternalRequest) string {
	if g.attributeValue != "" {
		if g.gatingMode == GatingModeBlocking {
			return "1"
		}
		return "1:" + g.attributeValue
	}
	if msg == nil || msg.PublicRequest == nil {
		return ""
	}
	val, ok := msg.PublicRequest.ReqMetadata()[g.attribute]
	if !ok {
		return "0"
	}
	if g.gatingMode == GatingModeBlocking {
		return "1"
	}
	return "1:" + val
}

// Apply implements pipeline.Gate. When attribute_value is unset, a request
// without the attribute is not limited.
func (g *QuotaGate) Apply(ctx context.Context, msg *api.InternalRequest, releases *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	val := g.attributeValue
	if val == "" {
		var ok bool
		val, ok = msg.PublicRequest.ReqMetadata()[g.attribute]
		if !ok {
			return pipeline.Continue(), nil
		}
	}
	key := g.quotaKey(val)

	var admitted bool
	var release func()
	var err error
	switch g.mode {
	case QuotaModeConcurrency:
		release, admitted, err = g.store.AcquireSlot(ctx, key, g.limit)
	case QuotaModeRateLimit:
		admitted, err = g.store.Admit(ctx, key, g.limit, g.window)
	default:
		return pipeline.Verdict{}, fmt.Errorf("quota gate: unknown mode %q", g.mode)
	}
	if err != nil {
		return pipeline.Verdict{}, fmt.Errorf("quota gate %s: %w", key, err)
	}

	if !admitted {
		msg.SetClassification(api.ClassificationOverflow)
		if g.gatingMode == GatingModeBlocking {
			return pipeline.Refuse().WithReason(metrics.ReasonQuotaExhausted), nil
		}
		return pipeline.Continue(), nil
	}
	msg.SetClassification(api.ClassificationReserved)
	if release != nil && releases != nil {
		if g.attributeValue != "" {
			rawRelease := release
			bk, hasBackend := g.BackendKey()
			release = sync.OnceFunc(func() {
				rawRelease()
				if hasBackend {
					if cache := g.precheck.Load(); cache != nil {
						cache.Invalidate(bk, key)
					}
				}
			})
		}
		*releases = append(*releases, release)
	}
	return pipeline.Continue(), nil
}
