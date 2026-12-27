// Package tenantpriority implements a dynamic per-tenant priority merge policy
// with arbitrary integer priorities, equal-priority round-robin fairness,
// strict reserved-before-overflow dispatch, and bulk read-only quota pre-checks.
package tenantpriority

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/net/http/httpguts"

	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/async/inference/flowcontrol"
	"github.com/llm-d/llm-d-async/pkg/async/mergepolicy/internal/fairness"
	"github.com/llm-d/llm-d-async/pkg/async/mergepolicy/internal/header"
	"github.com/llm-d/llm-d-async/pkg/metrics"
	"github.com/llm-d/llm-d-async/pkg/plugins"
)

const (
	// DefaultPriorityLabel is the label holding the signed base-10 priority int.
	DefaultPriorityLabel = "priority"
	// DefaultQuotaPrecheckInterval is the default bulk pre-check cadence.
	DefaultQuotaPrecheckInterval = 100 * time.Millisecond
	minPrecheckTimeout           = 500 * time.Millisecond
	maxPrecheckTimeout           = 2 * time.Second
	maxIdentityLen               = 256
)

func init() {
	plugins.MustRegister("tenant-priority", func(name string, parameters json.RawMessage, handle plugins.Handle) (plugins.Plugin, error) {
		var p struct {
			PriorityLabel            string            `json:"priority_label"`
			DefaultPriority          *int              `json:"default_priority"`
			PerQueueBuffer           *int              `json:"per_queue_buffer"`
			QuotaPrecheckInterval    string            `json:"quota_precheck_interval"`
			DrainTimeout             string            `json:"drain_timeout"`
			PriorityHeader           string            `json:"priority_header"`
			ObjectiveHeader          string            `json:"objective_header"`
			ClassificationObjectives map[string]string `json:"classification_objectives"`
			fairness.Params
		}
		if len(parameters) > 0 {
			if err := json.Unmarshal(parameters, &p); err != nil {
				return nil, fmt.Errorf("failed to parse tenant-priority parameters: %w", err)
			}
		}
		defaultPri, perQueueBuf, interval := DefaultPriority, DefaultPerQueueBuffer, DefaultQuotaPrecheckInterval
		if p.DefaultPriority != nil {
			defaultPri = *p.DefaultPriority
		}
		if p.PerQueueBuffer != nil {
			if *p.PerQueueBuffer < 1 {
				return nil, fmt.Errorf("invalid tenant-priority parameters: per_queue_buffer must be >= 1, got %d", *p.PerQueueBuffer)
			}
			perQueueBuf = *p.PerQueueBuffer
		}
		if p.QuotaPrecheckInterval != "" {
			var err error
			if interval, err = time.ParseDuration(p.QuotaPrecheckInterval); err != nil {
				return nil, fmt.Errorf("invalid tenant-priority parameters: quota_precheck_interval: %w", err)
			}
		}
		var drainTimeout time.Duration
		if p.DrainTimeout != "" {
			var err error
			if drainTimeout, err = time.ParseDuration(p.DrainTimeout); err != nil {
				return nil, fmt.Errorf("invalid tenant-priority parameters: drain_timeout: %w", err)
			}
		}
		fairnessHeader, err := p.ResolveHeader()
		if err != nil {
			return nil, fmt.Errorf("invalid tenant-priority parameters: %w", err)
		}
		var ctx context.Context
		logger := logr.Discard()
		if handle != nil && handle.Context() != nil {
			ctx = handle.Context()
			logger = logr.FromContextOrDiscard(ctx)
		}
		return NewTenantPriorityPolicy(name, Config{
			PriorityLabel: p.PriorityLabel, DefaultPriority: defaultPri, PerQueueBuffer: perQueueBuf,
			QuotaPrecheckInterval: interval, DrainTimeout: drainTimeout, PriorityHeader: p.PriorityHeader,
			ObjectiveHeader: p.ObjectiveHeader, ClassificationObjectives: p.ClassificationObjectives,
			FairnessHeader: fairnessHeader, FairnessAttribute: p.Attribute, Context: ctx, Logger: logger,
		})
	})
}

// Config configures the tenant-priority merge policy.
type Config struct {
	PriorityLabel string
	// DefaultPriority is used verbatim for Go callers (including 0); the JSON
	// plugin factory defaults an omitted default_priority to DefaultPriority (1000).
	DefaultPriority          int
	PerQueueBuffer           int
	QuotaPrecheckInterval    time.Duration
	DrainTimeout             time.Duration
	PriorityHeader           string
	ObjectiveHeader          string
	ClassificationObjectives map[string]string
	FairnessHeader           string
	FairnessAttribute        string
	Context                  context.Context
	Logger                   logr.Logger
}

var (
	_ pipeline.RequestMergePolicy        = (*TenantPriorityPolicy)(nil)
	_ pipeline.DynamicRequestMergePolicy = (*TenantPriorityPolicy)(nil)
	_ plugins.Plugin                     = (*TenantPriorityPolicy)(nil)
)

type poolMerge struct {
	scheduler     *poolScheduler
	mergedChannel chan pipeline.EmbelishedRequestMessage
	doneCh        chan struct{}
	activeReaders atomic.Int64

	topoMu       sync.Mutex
	entries      map[chan *api.InternalRequest]*queueEntry
	intakeClosed bool
	readersWg    sync.WaitGroup
}

// TenantPriorityPolicy merges dynamic per-tenant channels per worker pool with
// a single policy-scoped QuotaPrecheckCache shared across all pools.
type TenantPriorityPolicy struct {
	name, priorityLabel, priorityHeader, objectiveHeader, fairnessHeader, fairnessAttribute string
	defaultPriority, perQueueBuffer                                                         int
	quotaPrecheckInterval, drainTimeout                                                     time.Duration
	classificationObjectives                                                                map[string]string
	fairness                                                                                fairness.Stamper
	ctx                                                                                     context.Context
	cancel                                                                                  context.CancelFunc
	logger                                                                                  logr.Logger

	precheck         *flowcontrol.QuotaPrecheckCache // nil when quotaPrecheckInterval == 0
	precheckWakeCh   chan struct{}
	precheckLoopOnce sync.Once
	precheckScanMu   sync.Mutex // outermost lock: serializes snapshotPollGates scans
	precheckMu       sync.Mutex // leaf lock: protects precheckDirtyGen/BuiltGen & cachedPollGates
	precheckDirtyGen uint64
	precheckBuiltGen uint64
	cachedPollGates  []*flowcontrol.QuotaGate

	// Lock order: precheckScanMu -> mu -> pm.topoMu -> precheckMu.
	mu        sync.Mutex
	pools     map[string]*poolMerge
	byQueueID map[string]evictedRef
}

func validateHeaderName(field, value string) error {
	if value != "" && !httpguts.ValidHeaderFieldName(value) {
		return fmt.Errorf("invalid tenant-priority config: %s %q is not a legal HTTP header name", field, value)
	}
	return nil
}

func deleteHeader(headers map[string]string, name string) {
	for k := range headers {
		if strings.EqualFold(k, name) {
			delete(headers, k)
		}
	}
}

func notifyUndelivered(ch pipeline.RequestChannel, ir *api.InternalRequest) {
	if ch.OnUndelivered != nil && ir != nil {
		ch.OnUndelivered(ir)
	}
}

// NewTenantPriorityPolicy validates cfg and constructs a TenantPriorityPolicy.
func NewTenantPriorityPolicy(name string, cfg Config) (*TenantPriorityPolicy, error) {
	if cfg.PriorityLabel == "" {
		cfg.PriorityLabel = DefaultPriorityLabel
	}
	if cfg.PerQueueBuffer == 0 {
		cfg.PerQueueBuffer = DefaultPerQueueBuffer
	}
	if cfg.PerQueueBuffer < 0 {
		return nil, fmt.Errorf("invalid tenant-priority config: per_queue_buffer must be >= 1, got %d", cfg.PerQueueBuffer)
	}
	if cfg.QuotaPrecheckInterval < 0 {
		return nil, fmt.Errorf("invalid tenant-priority config: quota_precheck_interval must be >= 0, got %s", cfg.QuotaPrecheckInterval)
	}
	if cfg.DrainTimeout == 0 {
		cfg.DrainTimeout = DefaultDrainTimeout
	}
	if cfg.DrainTimeout < 0 {
		return nil, fmt.Errorf("invalid tenant-priority config: drain_timeout must be >= 0, got %s", cfg.DrainTimeout)
	}
	if cfg.ObjectiveHeader == "" {
		cfg.ObjectiveHeader = api.ObjectiveHeader
	}
	for _, h := range [][2]string{{"priority_header", cfg.PriorityHeader}, {"objective_header", cfg.ObjectiveHeader}, {"fairness_header", cfg.FairnessHeader}} {
		if err := validateHeaderName(h[0], h[1]); err != nil {
			return nil, err
		}
	}
	classObj := maps.Clone(cfg.ClassificationObjectives)
	for k := range classObj {
		if k != string(api.ClassificationReserved) && k != string(api.ClassificationOverflow) {
			return nil, fmt.Errorf("invalid tenant-priority config: unknown classification_objectives key %q", k)
		}
	}
	if cfg.FairnessAttribute == "" {
		cfg.FairnessAttribute = fairness.DefaultAttribute
	}
	if cfg.Context == nil {
		cfg.Context = context.Background()
	}
	if cfg.Logger.GetSink() == nil {
		cfg.Logger = logr.Discard()
	}
	ctx, cancel := context.WithCancel(cfg.Context)
	var precheck *flowcontrol.QuotaPrecheckCache
	var wakeCh chan struct{}
	if cfg.QuotaPrecheckInterval > 0 {
		precheck = flowcontrol.NewQuotaPrecheckCache()
		wakeCh = make(chan struct{}, 1)
	}
	return &TenantPriorityPolicy{
		name: name, priorityLabel: cfg.PriorityLabel, defaultPriority: cfg.DefaultPriority,
		perQueueBuffer: cfg.PerQueueBuffer, quotaPrecheckInterval: cfg.QuotaPrecheckInterval,
		drainTimeout: cfg.DrainTimeout, priorityHeader: cfg.PriorityHeader,
		objectiveHeader: cfg.ObjectiveHeader, classificationObjectives: classObj,
		fairnessHeader: cfg.FairnessHeader, fairnessAttribute: cfg.FairnessAttribute,
		fairness: fairness.New(cfg.FairnessHeader, cfg.FairnessAttribute),
		ctx:      ctx, cancel: cancel, logger: cfg.Logger,
		precheck: precheck, precheckWakeCh: wakeCh, precheckDirtyGen: 1,
		pools: make(map[string]*poolMerge), byQueueID: make(map[string]evictedRef),
	}, nil
}

// TypedName implements plugins.Plugin.
func (p *TenantPriorityPolicy) TypedName() plugins.TypedName {
	return plugins.TypedName{Type: "tenant-priority", Name: p.name}
}

// Close cancels intake and initiates bounded drain of buffered deliveries.
func (p *TenantPriorityPolicy) Close() { p.cancel() }

func (p *TenantPriorityPolicy) markPrecheckDirty() {
	if p.precheck == nil {
		return
	}
	p.precheckMu.Lock()
	p.precheckDirtyGen++
	p.precheckMu.Unlock()
}

func (p *TenantPriorityPolicy) notifyPrecheck() {
	if p.precheck == nil {
		return
	}
	select {
	case p.precheckWakeCh <- struct{}{}:
	default:
	}
}

func (p *TenantPriorityPolicy) resolvePriority(ch pipeline.RequestChannel, strict bool) (int, bool, error) {
	raw, ok := ch.Labels[p.priorityLabel]
	if !ok {
		return p.defaultPriority, false, nil
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil {
		if strict {
			return 0, false, fmt.Errorf("invalid %s label %q: %w", p.priorityLabel, raw, err)
		}
		p.logger.V(1).Info("Invalid priority label; using default", "label", p.priorityLabel, "value", raw, "default", p.defaultPriority)
		return p.defaultPriority, false, nil
	}
	return parsed, true, nil
}

// resolveStaticTenant distinguishes an absent matching static gate (false, fall
// back to request metadata) from a present matching gate with an invalid value
// ("", true, strip caller fairness headers rather than falling back).
func (p *TenantPriorityPolicy) resolveStaticTenant(ch pipeline.RequestChannel) (string, bool) {
	if p.fairnessHeader == "" {
		return "", false
	}
	matched := false
	for _, qg := range flowcontrol.FindStaticQuotas(ch.Gate) {
		desc, ok := qg.StaticQuota()
		if !ok || desc.Attribute != p.fairnessAttribute {
			continue
		}
		matched = true
		if len(desc.AttributeValue) <= maxIdentityLen && httpguts.ValidHeaderFieldValue(desc.AttributeValue) {
			return desc.AttributeValue, true
		}
	}
	return "", matched
}

func (p *TenantPriorityPolicy) MergeRequestChannels(channels []pipeline.RequestChannel, pools map[string]pipeline.WorkerPoolConfig) pipeline.PoolDispatch {
	p.mu.Lock()
	dispatch := pipeline.PoolDispatch{Channels: make(map[string]chan pipeline.EmbelishedRequestMessage, len(pools))}
	for poolID := range pools {
		pm := &poolMerge{
			scheduler:     newPoolScheduler(p.priorityLabel),
			mergedChannel: make(chan pipeline.EmbelishedRequestMessage),
			doneCh:        make(chan struct{}),
			entries:       make(map[chan *api.InternalRequest]*queueEntry),
		}
		p.pools[poolID] = pm
		dispatch.Channels[poolID] = pm.mergedChannel
		go p.runDispatcher(poolID, pm)
	}
	superseded, added, _ := p.addChannelsLocked(channels, false)
	p.mu.Unlock()

	p.evictEntries(superseded)
	if p.precheck != nil {
		_ = p.snapshotPollGates()
		p.precheckLoopOnce.Do(func() { go p.runPrecheckLoop() })
		if added > 0 {
			p.notifyPrecheck()
		}
	}
	return dispatch
}

func (p *TenantPriorityPolicy) AddRequestChannels(channels []pipeline.RequestChannel, _ map[string]pipeline.WorkerPoolConfig) error {
	p.mu.Lock()
	superseded, added, err := p.addChannelsLocked(channels, true)
	p.mu.Unlock()
	if err != nil {
		return err
	}
	p.evictEntries(superseded)
	if p.precheck != nil && (added > 0 || len(superseded) > 0) {
		_ = p.snapshotPollGates()
		p.notifyPrecheck()
	}
	return nil
}

func (p *TenantPriorityPolicy) evictEntries(entries []evictedRef) {
	for _, item := range entries {
		item.entry.markRetiredSignal()
		item.entry.unregisterRetire()
		for _, mm := range item.pm.scheduler.EvictQueue(item.entry) {
			notifyUndelivered(mm.chMeta, mm.ir)
		}
	}
}

type evictedRef struct {
	pm    *poolMerge
	entry *queueEntry
}

func (p *TenantPriorityPolicy) addChannelsLocked(channels []pipeline.RequestChannel, strict bool) ([]evictedRef, int, error) {
	byPool := make(map[*poolMerge][]*queueEntry)
	for _, ch := range channels {
		if ch.Channel == nil {
			if strict {
				return nil, 0, fmt.Errorf("request channel for pool %q is nil", ch.WorkerPoolID)
			}
			continue
		}
		poolID := ch.WorkerPoolID
		if poolID == "" {
			poolID = "default"
		}
		pm, ok := p.pools[poolID]
		if !ok {
			if strict {
				return nil, 0, fmt.Errorf("worker pool %q not found in pools map", poolID)
			}
			p.logger.V(1).Info("Ignoring channel for unknown worker pool", "pool", poolID)
			continue
		}
		pri, hasStatic, err := p.resolvePriority(ch, strict)
		if err != nil {
			return nil, 0, err
		}
		tenant, hasTenant := p.resolveStaticTenant(ch)
		byPool[pm] = append(byPool[pm], &queueEntry{
			ch: ch, priority: pri, hasStaticPri: hasStatic,
			staticTenant: tenant, hasStaticTenant: hasTenant,
			maxBuf: p.perQueueBuffer, notFullCh: make(chan struct{}, 1),
			retiredCh: make(chan struct{}),
		})
	}

	var superseded []evictedRef
	var crossPoolRemoved []evictedRef
	totalAdded := 0
	for pm, entries := range byPool {
		var started []*queueEntry
		pm.topoMu.Lock()
		if pm.intakeClosed || p.ctx.Err() != nil {
			pm.topoMu.Unlock()
			if strict {
				return superseded, totalAdded, fmt.Errorf("merge policy is shutting down")
			}
			continue
		}
		for _, entry := range entries {
			if _, exists := pm.entries[entry.ch.Channel]; exists {
				continue
			}
			if id := entry.ch.QueueID; id != "" {
				if prev, ok := p.byQueueID[id]; ok && prev.entry != nil {
					if prev.pm == pm {
						delete(pm.entries, prev.entry.ch.Channel)
					} else {
						crossPoolRemoved = append(crossPoolRemoved, prev)
					}
					superseded = append(superseded, prev)
				}
				p.byQueueID[id] = evictedRef{pm: pm, entry: entry}
			}
			pm.entries[entry.ch.Channel] = entry
			p.markPrecheckDirty()
			for _, qg := range flowcontrol.FindQuotaGates(entry.ch.Gate) {
				targetPM, targetEntry := pm, entry
				entry.addUnreg(qg.AttachOwner(func() {
					p.retireEntry(targetPM, targetEntry)
				}))
			}
			if p.precheck != nil {
				for _, qg := range flowcontrol.FindStaticQuotas(entry.ch.Gate) {
					desc, ok := qg.StaticQuota()
					if !ok {
						continue
					}
					if desc.GatingMode == flowcontrol.GatingModeBlocking || desc.Mode == flowcontrol.QuotaModeConcurrency {
						if _, hasBackend := qg.BackendKey(); hasBackend {
							qg.BindPrecheck(p.precheck)
						}
					}
				}
			}
			started = append(started, entry)
		}
		if len(started) > 0 {
			pm.readersWg.Add(len(started))
			pm.activeReaders.Add(int64(len(started)))
			totalAdded += len(started)
		}
		pm.topoMu.Unlock()
		for _, entry := range started {
			go p.startReader(pm, entry)
		}
	}
	for _, prev := range crossPoolRemoved {
		prev.pm.topoMu.Lock()
		if cur, ok := prev.pm.entries[prev.entry.ch.Channel]; ok && cur == prev.entry {
			delete(prev.pm.entries, prev.entry.ch.Channel)
			p.markPrecheckDirty()
		}
		prev.pm.topoMu.Unlock()
	}
	return superseded, totalAdded, nil
}

func (p *TenantPriorityPolicy) retireEntry(pm *poolMerge, entry *queueEntry) {
	p.mu.Lock()
	if id := entry.ch.QueueID; id != "" {
		if prev, ok := p.byQueueID[id]; ok && prev.entry == entry {
			delete(p.byQueueID, id)
		}
	}
	pm.topoMu.Lock()
	if cur, ok := pm.entries[entry.ch.Channel]; ok && cur == entry {
		delete(pm.entries, entry.ch.Channel)
	}
	p.markPrecheckDirty()
	pm.topoMu.Unlock()
	p.mu.Unlock()

	entry.markRetiredSignal()
	entry.unregisterRetire()
	for _, mm := range pm.scheduler.EvictQueue(entry) {
		notifyUndelivered(mm.chMeta, mm.ir)
	}
	p.notifyPrecheck()
}

// snapshotPollGates collects active blocking static gates across ALL pools in
// the policy and binds the policy-scoped cache to both blocking gates and any
// classifying concurrency gate sharing (backend, key) with an active blocking
// gate in any pool (zero Redis reads for classifying-only policies).
func (p *TenantPriorityPolicy) snapshotPollGates() []*flowcontrol.QuotaGate {
	if p.precheck == nil {
		return nil
	}
	p.precheckMu.Lock()
	if p.precheckBuiltGen == p.precheckDirtyGen {
		cached := p.cachedPollGates
		p.precheckMu.Unlock()
		return cached
	}
	p.precheckMu.Unlock()

	p.precheckScanMu.Lock()
	defer p.precheckScanMu.Unlock()

	p.precheckMu.Lock()
	targetGen := p.precheckDirtyGen
	if p.precheckBuiltGen == targetGen {
		cached := p.cachedPollGates
		p.precheckMu.Unlock()
		return cached
	}
	p.precheckMu.Unlock()

	p.mu.Lock()
	poolList := make([]*poolMerge, 0, len(p.pools))
	for _, pm := range p.pools {
		poolList = append(poolList, pm)
	}
	p.mu.Unlock()

	var pollGates []*flowcontrol.QuotaGate
	seen := make(map[*flowcontrol.QuotaGate]struct{})
	var classifyingSlots []*flowcontrol.QuotaGate

	for _, pm := range poolList {
		pm.topoMu.Lock()
		for _, e := range pm.entries {
			for _, qg := range flowcontrol.FindStaticQuotas(e.ch.Gate) {
				if qg.IsRetired() {
					continue
				}
				desc, ok := qg.StaticQuota()
				if !ok {
					continue
				}
				if _, hasBackend := qg.BackendKey(); !hasBackend {
					continue
				}
				if desc.GatingMode == flowcontrol.GatingModeBlocking {
					if _, dup := seen[qg]; !dup {
						seen[qg] = struct{}{}
						pollGates = append(pollGates, qg)
					}
				} else if desc.Mode == flowcontrol.QuotaModeConcurrency {
					classifyingSlots = append(classifyingSlots, qg)
				}
			}
		}
		pm.topoMu.Unlock()
	}

	for _, qg := range pollGates {
		qg.BindPrecheck(p.precheck)
	}
	// Keep classifying concurrency gates permanently bound to p.precheck (never
	// calling BindPrecheck(nil)) so in-flight deliveries survive remove-then-add
	// migrations and still invalidate newly added blocking peers.
	for _, qg := range classifyingSlots {
		qg.BindPrecheck(p.precheck)
	}

	p.precheckMu.Lock()
	p.cachedPollGates = pollGates
	p.precheckBuiltGen = targetGen
	p.precheckMu.Unlock()
	return pollGates
}

func (p *TenantPriorityPolicy) startReader(pm *poolMerge, entry *queueEntry) {
	defer pm.readersWg.Done()
	defer pm.activeReaders.Add(-1)
	defer func() {
		p.mu.Lock()
		if id := entry.ch.QueueID; id != "" {
			if prev, ok := p.byQueueID[id]; ok && prev.entry == entry {
				delete(p.byQueueID, id)
			}
		}
		pm.topoMu.Lock()
		if cur, ok := pm.entries[entry.ch.Channel]; ok && cur == entry {
			delete(pm.entries, entry.ch.Channel)
		}
		p.markPrecheckDirty()
		pm.topoMu.Unlock()
		p.mu.Unlock()
		entry.unregisterRetire()
		if isChannelClosed(entry.ch.Retired) {
			entry.markRetiredSignal()
			for _, mm := range pm.scheduler.EvictQueue(entry) {
				notifyUndelivered(mm.chMeta, mm.ir)
			}
		}
		p.notifyPrecheck()
	}()
	for {
		if !pm.scheduler.WaitSpace(p.ctx, entry) {
			return
		}
		select {
		case <-p.ctx.Done():
			return
		case <-entry.retiredCh:
			return
		case <-entry.ch.Retired:
			return
		case val, ok := <-entry.ch.Channel:
			if !ok {
				return
			}
			if val != nil && !pm.scheduler.Enqueue(entry, val) {
				notifyUndelivered(entry.ch, val)
				return
			}
		}
	}
}

func (p *TenantPriorityPolicy) runPrecheckLoop() {
	ticker := time.NewTicker(p.quotaPrecheckInterval)
	defer ticker.Stop()
	timeout := min(max(p.quotaPrecheckInterval, minPrecheckTimeout), maxPrecheckTimeout)
	wasFailing := false
	refresh := func() {
		gates := p.snapshotPollGates()
		rctx, cancel := context.WithTimeout(p.ctx, timeout)
		err := p.precheck.Refresh(rctx, gates)
		cancel()
		if err != nil {
			if !wasFailing && p.ctx.Err() == nil {
				wasFailing = true
				p.logger.V(1).Info("Bulk quota pre-check failed; failing open", "error", err)
			}
			return
		}
		wasFailing = false
	}
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-p.precheckWakeCh:
			refresh()
		case <-ticker.C:
			refresh()
		}
	}
}

// runDispatcher selects the highest-precedence offer and hands it to the pool
// worker. The non-blocking PreemptCh check strictly AFTER IncQueueDepth ensures
// a stall inside IncQueueDepth (e.g. a Prometheus scrape lock) cannot carry an
// already-preempted offer into the blocking select. Note on Go's unbuffered
// channel linearization point: if a worker becomes ready and PreemptCh fires at
// the exact same scheduling instant inside the blocking select, Go chooses one
// ready case pseudo-randomly; delivery wins commit cleanly via CommitOffer,
// while preemption wins requeue without rotating the queue's round-robin slot.
func (p *TenantPriorityPolicy) runDispatcher(poolID string, pm *poolMerge) {
	defer close(pm.doneCh)
	defer close(pm.mergedChannel)
	for {
		mm, ok := pm.scheduler.PopOrWait(p.ctx)
		if !ok {
			break
		}
		if !mm.embellished {
			mm.erm = p.embellish(poolID, mm)
			mm.embellished = true
		}
		metrics.IncQueueDepth(mm.ir.QueueID, mm.ir.RequestQueueName, poolID)
		select {
		case <-pm.scheduler.PreemptCh():
			metrics.DecQueueDepth(mm.ir.QueueID, mm.ir.RequestQueueName, poolID)
			if pm.scheduler.RequeueFront(mm) {
				notifyUndelivered(mm.chMeta, mm.ir)
			}
			continue
		default:
		}
		select {
		case pm.mergedChannel <- mm.erm:
			pm.scheduler.CommitOffer()
		case <-pm.scheduler.PreemptCh():
			metrics.DecQueueDepth(mm.ir.QueueID, mm.ir.RequestQueueName, poolID)
			if pm.scheduler.RequeueFront(mm) {
				notifyUndelivered(mm.chMeta, mm.ir)
			}
		case <-p.ctx.Done():
			metrics.DecQueueDepth(mm.ir.QueueID, mm.ir.RequestQueueName, poolID)
			if pm.scheduler.RequeueFront(mm) {
				notifyUndelivered(mm.chMeta, mm.ir)
			}
			p.drainPool(poolID, pm)
			return
		}
	}
	p.drainPool(poolID, pm)
}

func (p *TenantPriorityPolicy) drainPool(poolID string, pm *poolMerge) {
	pm.topoMu.Lock()
	pm.intakeClosed = true
	pm.topoMu.Unlock()
	pm.readersWg.Wait()

	timer := time.NewTimer(p.drainTimeout)
	if !timer.Stop() {
		<-timer.C
	}
	defer timer.Stop()
	for {
		mm, ok := pm.scheduler.TryPop()
		if !ok {
			return
		}
		if !mm.embellished {
			mm.erm = p.embellish(poolID, mm)
			mm.embellished = true
		}
		metrics.IncQueueDepth(mm.ir.QueueID, mm.ir.RequestQueueName, poolID)
		timer.Reset(p.drainTimeout)
		select {
		case pm.mergedChannel <- mm.erm:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-timer.C:
			metrics.DecQueueDepth(mm.ir.QueueID, mm.ir.RequestQueueName, poolID)
			notifyUndelivered(mm.chMeta, mm.ir)
			for _, rem := range pm.scheduler.ClearAll() {
				notifyUndelivered(rem.chMeta, rem.ir)
			}
			return
		}
	}
}

func (p *TenantPriorityPolicy) embellish(poolID string, mm msgAndMeta) pipeline.EmbelishedRequestMessage {
	ir, chMeta := mm.ir, mm.chMeta
	path := chMeta.RequestPathURL
	if ep := ir.PublicRequest.ReqEndpoint(); ep != "" {
		path = ep
	}
	requestURL, _ := url.JoinPath(chMeta.IGWBaseURL, path) // #nosec G125 -- intentional HTTP route
	headers := map[string]string{"Content-Type": "application/json"}
	if chMeta.InferenceObjective != "" {
		headers[api.ObjectiveHeader] = chMeta.InferenceObjective
	}
	for k, v := range ir.PublicRequest.ReqHeaders() {
		header.Set(headers, k, v)
	}
	if p.fairnessHeader != "" {
		if mm.hasStaticTenant {
			if mm.staticTenant != "" {
				header.Set(headers, p.fairnessHeader, mm.staticTenant)
			} else {
				deleteHeader(headers, p.fairnessHeader)
			}
		} else {
			p.fairness.Stamp(headers, ir.PublicRequest)
		}
	}
	if p.priorityHeader != "" {
		header.Set(headers, p.priorityHeader, strconv.Itoa(mm.priority))
	}
	if len(p.classificationObjectives) > 0 {
		classKey := string(api.ClassificationOverflow)
		if ir.GetClassification() == api.ClassificationReserved {
			classKey = string(api.ClassificationReserved)
		}
		if obj := p.classificationObjectives[classKey]; obj != "" {
			header.Set(headers, p.objectiveHeader, obj)
		}
	}
	return pipeline.EmbelishedRequestMessage{
		InternalRequest: ir, HttpHeaders: headers, RequestURL: requestURL, WorkerPoolID: poolID,
	}
}
