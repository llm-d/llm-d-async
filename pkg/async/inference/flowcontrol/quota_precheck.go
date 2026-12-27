package flowcontrol

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/llm-d/llm-d-async/pipeline"
	redisgate "github.com/llm-d/llm-d-async/pkg/redis"
)

// BatchQuotaChecker is optionally implemented by QuotaStore backends that can
// read usage for static quota keys in one batched round trip (1:1 positional).
type BatchQuotaChecker interface {
	CheckUsageBatch(ctx context.Context, slotKeys, rateKeys []string, rateWindows []time.Duration) (slotCounts, rateCounts []int64, err error)
}

type batchGroupKeyer interface {
	BatchGroupKey() any
}

var _ BatchQuotaChecker = (*redisgate.QuotaStore)(nil)

// QuotaDescriptor describes a static, queue-scoped quota gate configuration.
type QuotaDescriptor struct {
	Key            string
	Attribute      string
	AttributeValue string
	Mode           QuotaMode
	GatingMode     GatingMode
	Limit          int
	Window         time.Duration
}

// FindStaticQuotas returns every static *QuotaGate reachable through g,
// including inside CompositeGate, WaitOnRefuseGate, and TierPriorityAdmissionGate.
func FindStaticQuotas(g pipeline.Gate) []*QuotaGate {
	var out []*QuotaGate
	collectQuotaGates(g, true, &out)
	return out
}

// FindQuotaGates returns every *QuotaGate (static and dynamic) reachable through g,
// including inside CompositeGate, WaitOnRefuseGate, and TierPriorityAdmissionGate.
func FindQuotaGates(g pipeline.Gate) []*QuotaGate {
	var out []*QuotaGate
	collectQuotaGates(g, false, &out)
	return out
}

func collectQuotaGates(g pipeline.Gate, staticOnly bool, out *[]*QuotaGate) {
	switch v := g.(type) {
	case *QuotaGate:
		if v != nil && (!staticOnly || v.attributeValue != "") {
			*out = append(*out, v)
		}
	case *CompositeGate:
		if v != nil {
			for _, inner := range v.gates {
				collectQuotaGates(inner, staticOnly, out)
			}
		}
	case *WaitOnRefuseGate:
		if v != nil {
			collectQuotaGates(v.inner, staticOnly, out)
		}
	case *TierPriorityAdmissionGate:
		if v != nil {
			collectQuotaGates(v.saturationGate, staticOnly, out)
		}
	}
}

type backendPtrKey struct {
	typ reflect.Type
	ptr uintptr
}

type invalidationKey struct {
	backend any
	key     string
}

type quotaUsageKey struct {
	backend any
	mode    QuotaMode
	key     string
	window  time.Duration // 0 for concurrency mode
}

type backendUsageKey struct {
	mode   QuotaMode
	key    string
	window time.Duration // 0 for concurrency mode
}

type backendSnapshot struct {
	epoch uint64
	usage map[backendUsageKey]int64
}

type backendState struct {
	snap               atomic.Pointer[backendSnapshot]
	pubMu              sync.Mutex // guards inFlight, activeGen, expiredGen, inFlightStartEpoch, and snap.Store
	inFlight           bool
	activeGen          uint64
	expiredGen         uint64
	inFlightStartEpoch uint64
}

func isNilValue(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice, reflect.Chan, reflect.Func:
		return rv.IsNil()
	default:
		return false
	}
}

// normalizeComparableKey converts v into a map-safe identity key using runtime
// rv.Comparable() so structs holding uncomparable interface payloads never panic.
func normalizeComparableKey(v any) (any, bool) {
	if isNilValue(v) {
		return nil, false
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer:
		return backendPtrKey{typ: rv.Type(), ptr: rv.Pointer()}, true
	case reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.UnsafePointer:
		return nil, false
	default:
		if rv.Comparable() {
			return v, true
		}
		return nil, false
	}
}

func gateBackendKey(g *QuotaGate) (any, bool) {
	if g == nil {
		return nil, false
	}
	checker, ok := g.BatchChecker()
	if !ok {
		return nil, false
	}
	if bgk, ok := checker.(batchGroupKeyer); ok {
		raw := bgk.BatchGroupKey()
		if isNilValue(raw) {
			return nil, false
		}
		if norm, ok := normalizeComparableKey(raw); ok {
			return norm, true
		}
	} else if norm, ok := normalizeComparableKey(checker); ok {
		return norm, true
	}
	// Legal uncomparable value checker: isolate safely under this gate's pointer.
	return backendPtrKey{typ: reflect.TypeOf(g), ptr: reflect.ValueOf(g).Pointer()}, true
}

// QuotaPrecheckCache publishes immutable, per-backend usage snapshots for
// lock-free Budget() hints with per-(backend, key) anti-ABA release invalidation
// and single-flight protection per backend.
type QuotaPrecheckCache struct {
	epoch       atomic.Uint64
	backends    sync.Map // canonical backend any -> *backendState
	invalidated sync.Map // invalidationKey -> *atomic.Uint64
}

// NewQuotaPrecheckCache returns an empty cache that fails open until populated.
func NewQuotaPrecheckCache() *QuotaPrecheckCache { return &QuotaPrecheckCache{} }

// Invalidate records a local concurrency release for (backend, key) so an
// in-flight snapshot started before this call cannot mark that key exhausted.
func (c *QuotaPrecheckCache) Invalidate(backend any, key string) {
	if isNilValue(backend) {
		return
	}
	ik := invalidationKey{backend: backend, key: key}
	newEpoch := c.epoch.Add(1)
	actual, _ := c.invalidated.LoadOrStore(ik, &atomic.Uint64{})
	counter := actual.(*atomic.Uint64)
	for cur := counter.Load(); cur < newEpoch && !counter.CompareAndSwap(cur, newEpoch); cur = counter.Load() {
	}
}

// HasCapacity reports whether (backend, desc) appears under limit, failing open
// when uncached, absent, unsupported, or invalidated by a local release.
func (c *QuotaPrecheckCache) HasCapacity(backend any, desc QuotaDescriptor) bool {
	if isNilValue(backend) {
		return true
	}
	raw, ok := c.backends.Load(backend)
	if !ok {
		return true
	}
	snap := raw.(*backendState).snap.Load()
	if snap == nil {
		return true
	}
	if desc.Mode == QuotaModeConcurrency {
		ik := invalidationKey{backend: backend, key: desc.Key}
		if v, ok := c.invalidated.Load(ik); ok && snap.epoch < v.(*atomic.Uint64).Load() {
			return true
		}
	}
	used, ok := snap.usage[backendUsageKeyFor(desc)]
	return !ok || used < int64(desc.Limit)
}

func backendUsageKeyFor(desc QuotaDescriptor) backendUsageKey {
	if desc.Mode == QuotaModeConcurrency {
		return backendUsageKey{mode: desc.Mode, key: desc.Key}
	}
	return backendUsageKey{mode: desc.Mode, key: desc.Key, window: desc.Window}
}

func usageKeyFor(backend any, desc QuotaDescriptor) quotaUsageKey {
	if desc.Mode == QuotaModeConcurrency {
		return quotaUsageKey{backend: backend, mode: desc.Mode, key: desc.Key}
	}
	return quotaUsageKey{backend: backend, mode: desc.Mode, key: desc.Key, window: desc.Window}
}

func (c *QuotaPrecheckCache) getOrCreateBackend(backend any) *backendState {
	if raw, ok := c.backends.Load(backend); ok {
		return raw.(*backendState)
	}
	actual, _ := c.backends.LoadOrStore(backend, &backendState{})
	return actual.(*backendState)
}

func (c *QuotaPrecheckCache) pruneRemovedBackends(active map[any]struct{}) {
	c.backends.Range(func(k, v any) bool {
		if _, ok := active[k]; ok {
			return true
		}
		st := v.(*backendState)
		st.pubMu.Lock()
		st.snap.Store(nil)
		if st.inFlight {
			// Permanently fence removed busy generations so a later re-add
			// cannot receive stale usage after invalidations were pruned.
			st.expiredGen = st.activeGen
		}
		busy := st.inFlight
		st.pubMu.Unlock()
		if !busy {
			c.backends.Delete(k)
		}
		return true
	})
}

func (c *QuotaPrecheckCache) computePruneCeiling(startEpoch uint64) uint64 {
	ceiling := startEpoch
	c.backends.Range(func(_, v any) bool {
		st := v.(*backendState)
		st.pubMu.Lock()
		if snap := st.snap.Load(); snap != nil && snap.epoch < ceiling {
			ceiling = snap.epoch
		}
		if st.inFlight && st.expiredGen < st.activeGen {
			if st.inFlightStartEpoch == 0 {
				ceiling = 0
			} else if st.inFlightStartEpoch-1 < ceiling {
				ceiling = st.inFlightStartEpoch - 1
			}
		}
		st.pubMu.Unlock()
		return ceiling > 0
	})
	return ceiling
}

type checkerBatchGroup struct {
	backend     any
	checker     BatchQuotaChecker
	slotKeys    []string
	slotSeen    map[string]struct{}
	rateKeys    []string
	rateWindows []time.Duration
	rateSeen    map[quotaUsageKey]struct{}
}

type pendingBackend struct {
	st   *backendState
	gen  uint64
	done chan error
}

// Refresh queries every distinct BatchQuotaChecker backend outside locks in
// parallel (single-flight per backend). Each backend publishes its snapshot
// immediately upon completion without waiting for slower sibling backends.
func (c *QuotaPrecheckCache) Refresh(ctx context.Context, gates []*QuotaGate) error {
	groupByBackend := make(map[any]*checkerBatchGroup)
	var groups []*checkerBatchGroup
	activeSlots := make(map[invalidationKey]struct{})
	activeBackends := make(map[any]struct{})

	for _, g := range gates {
		if g == nil || g.IsRetired() {
			continue
		}
		desc, ok := g.StaticQuota()
		if !ok {
			continue
		}
		checker, ok := g.BatchChecker()
		if !ok {
			continue
		}
		backend, ok := gateBackendKey(g)
		if !ok {
			continue
		}
		activeBackends[backend] = struct{}{}
		grp := groupByBackend[backend]
		if grp == nil {
			grp = &checkerBatchGroup{
				backend:  backend,
				checker:  checker,
				slotSeen: make(map[string]struct{}),
				rateSeen: make(map[quotaUsageKey]struct{}),
			}
			groupByBackend[backend] = grp
			groups = append(groups, grp)
		}
		if desc.Mode == QuotaModeConcurrency {
			activeSlots[invalidationKey{backend: backend, key: desc.Key}] = struct{}{}
			if _, seen := grp.slotSeen[desc.Key]; !seen {
				grp.slotSeen[desc.Key] = struct{}{}
				grp.slotKeys = append(grp.slotKeys, desc.Key)
			}
		} else {
			uk := usageKeyFor(backend, desc)
			if _, seen := grp.rateSeen[uk]; !seen {
				grp.rateSeen[uk] = struct{}{}
				grp.rateKeys = append(grp.rateKeys, desc.Key)
				grp.rateWindows = append(grp.rateWindows, desc.Window)
			}
		}
	}

	startEpoch := c.epoch.Load()
	c.pruneRemovedBackends(activeBackends)
	if len(groups) == 0 {
		c.pruneInvalidated(nil, c.computePruneCeiling(startEpoch))
		return nil
	}

	pending := make([]*pendingBackend, 0, len(groups))
	for _, grp := range groups {
		st := c.getOrCreateBackend(grp.backend)
		st.pubMu.Lock()
		if st.inFlight {
			st.snap.Store(nil)
			st.pubMu.Unlock()
			continue
		}
		st.inFlight = true
		st.activeGen++
		st.inFlightStartEpoch = startEpoch
		gen := st.activeGen
		st.pubMu.Unlock()
		pb := &pendingBackend{st: st, gen: gen, done: make(chan error, 1)}
		pending = append(pending, pb)
		go runBackendGroup(ctx, startEpoch, grp, pb)
	}

	var firstErr error
	for _, pb := range pending {
		select {
		case err := <-pb.done:
			if err != nil && firstErr == nil {
				firstErr = err
			}
			continue
		default:
		}
		select {
		case err := <-pb.done:
			if err != nil && firstErr == nil {
				firstErr = err
			}
		case <-ctx.Done():
			pb.st.pubMu.Lock()
			if pb.st.activeGen == pb.gen {
				pb.st.expiredGen = pb.gen
				pb.st.snap.Store(nil)
			}
			pb.st.pubMu.Unlock()
			if firstErr == nil {
				firstErr = fmt.Errorf("quota precheck batch: %w", ctx.Err())
			}
		}
	}

	c.pruneInvalidated(activeSlots, c.computePruneCeiling(startEpoch))
	return firstErr
}

func runBackendGroup(ctx context.Context, startEpoch uint64, grp *checkerBatchGroup, pb *pendingBackend) {
	finished := false
	finish := func(snap *backendSnapshot, err error) {
		if finished {
			return
		}
		finished = true
		pb.st.pubMu.Lock()
		if pb.st.activeGen == pb.gen {
			if snap != nil && pb.st.expiredGen < pb.gen && ctx.Err() == nil {
				pb.st.snap.Store(snap)
			} else {
				pb.st.snap.Store(nil)
			}
			pb.st.inFlight = false
		}
		pb.st.pubMu.Unlock()
		pb.done <- err
	}
	defer func() {
		if !finished {
			finish(nil, fmt.Errorf("quota precheck batch: aborted"))
		}
	}()

	slots, rates, err := grp.checker.CheckUsageBatch(ctx, grp.slotKeys, grp.rateKeys, grp.rateWindows)
	if err != nil {
		finish(nil, fmt.Errorf("quota precheck batch: %w", err))
		return
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		finish(nil, fmt.Errorf("quota precheck batch: %w", ctxErr))
		return
	}
	if len(slots) != len(grp.slotKeys) || len(rates) != len(grp.rateKeys) {
		finish(nil, fmt.Errorf("quota precheck batch: mismatched counts (slots %d/%d, rates %d/%d)",
			len(slots), len(grp.slotKeys), len(rates), len(grp.rateKeys)))
		return
	}
	usage := make(map[backendUsageKey]int64, len(grp.slotKeys)+len(grp.rateKeys))
	for j, k := range grp.slotKeys {
		usage[backendUsageKey{mode: QuotaModeConcurrency, key: k}] = slots[j]
	}
	for j, k := range grp.rateKeys {
		usage[backendUsageKey{mode: QuotaModeRateLimit, key: k, window: grp.rateWindows[j]}] = rates[j]
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		finish(nil, fmt.Errorf("quota precheck batch: %w", ctxErr))
		return
	}
	finish(&backendSnapshot{epoch: startEpoch, usage: usage}, nil)
}

func (c *QuotaPrecheckCache) pruneInvalidated(activeSlots map[invalidationKey]struct{}, startEpoch uint64) {
	c.invalidated.Range(func(k, v any) bool {
		ik := k.(invalidationKey)
		if _, active := activeSlots[ik]; !active && v.(*atomic.Uint64).Load() <= startEpoch {
			c.invalidated.Delete(k)
		}
		return true
	})
}
