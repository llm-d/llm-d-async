package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"reflect"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/deadlinescaling"
	"github.com/llm-d/llm-d-async/pkg/metrics"

	"github.com/redis/go-redis/extra/redisotel/v9"
	"github.com/redis/go-redis/v9"
	"sigs.k8s.io/controller-runtime/pkg/log"
	logutil "sigs.k8s.io/gateway-api-inference-extension/pkg/common/observability/logging"
)

// SortedSetQueueConfig defines a single queue entry in the sorted-set transport config.
type SortedSetQueueConfig struct {
	ID              string `json:"id,omitempty"`
	QueueName       string `json:"queue_name,omitempty"`
	ResultQueueName string `json:"result_queue_name,omitempty"`
	// ResultTTLSeconds, when > 0, sets an expiry on the result destination
	// each time results are pushed. Used for per-request result keys
	// (frontend enqueue mode) so unfetched results are cleaned up. Queues
	// without it behave as before (no expiry).
	ResultTTLSeconds   int64  `json:"result_ttl_seconds,omitempty"`
	WorkerPoolID       string `json:"worker_pool_id"`
	InferenceObjective string `json:"inference_objective"`
	RequestPathURL     string `json:"request_path_url"`
	IGWBaseURL         string `json:"igw_base_url"`
	pipeline.GateConfig
	// DeadlineScaling, when set, makes the backlog poller publish the replicas
	// this queue needs to meet its deadlines.
	DeadlineScaling *deadlinescaling.Config `json:"deadline_scaling,omitempty"`
	Labels          map[string]string       `json:"labels,omitempty"`
}

type requestChannelData struct {
	channel    pipeline.RequestChannel
	queueName  string
	queueID    string
	gate       pipeline.Gate
	retiredCh  chan struct{}
	retireOnce *sync.Once
}

func (d *requestChannelData) closeRetired() {
	if d.retiredCh != nil && d.retireOnce != nil {
		d.retireOnce.Do(func() { close(d.retiredCh) })
	}
}

// queueRuntime tracks one live queue: its dispatch channel plus the consume
// worker's lifecycle hooks. cancel stops the worker; done closes after the
// worker returned, at which point the dispatch channel is safe to close.
// started marks whether a consume worker has ever been launched, so a queue
// registered before Start still gets a worker when Start runs.
type queueRuntime struct {
	data    requestChannelData
	config  SortedSetQueueConfig
	cancel  context.CancelFunc
	done    chan struct{}
	wakeCh  chan struct{}
	started bool
}

// QueueReconfigureResult describes what one ReconfigureQueues call changed,
// in the terms the merge policy layer understands: channels that appeared
// (to be added to the fan-in) and channels that were closed (removed from
// it; closing the source channel is how a merge policy forgets a queue).
type QueueReconfigureResult struct {
	Added   []pipeline.RequestChannel
	Removed []pipeline.RequestChannel
}

// SortedSetQueueReconfigurer is the optional capability of a Redis
// sorted-set flow that supports replacing its queue set at runtime, e.g.
// after a hot reload of a queues configuration file. beforeCommit receives
// every new or replacement channel after preparation but before live state is
// changed. If it returns an error, the old registry and workers are untouched.
type SortedSetQueueReconfigurer interface {
	ReconfigureQueues(queues []SortedSetQueueConfig, beforeCommit func([]pipeline.RequestChannel) error) (QueueReconfigureResult, error)
}

var errFlowStopped = errors.New("flow is stopped; cannot reconfigure queues")

var (
	_ pipeline.Flow                        = (*RedisSortedSetFlow)(nil)
	_ pipeline.HealthChecker               = (*RedisSortedSetFlow)(nil)
	_ pipeline.CancellationCheckerProvider = (*RedisSortedSetFlow)(nil)
	_ SortedSetQueueReconfigurer           = (*RedisSortedSetFlow)(nil)
)

// deleteIfTokenScript deletes one per-request marker only while it still
// holds the given generation token. The active-token and cancellation
// markers are cleared independently: they live in different cluster slots,
// and neither check depends on the other.
var deleteIfTokenScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
  redis.call("DEL", KEYS[1])
  return 1
end
return 0
`)

const (
	undeliveredWorkers            = 8
	undeliveredOpTimeout          = 2 * time.Second
	undeliveredShutdownTimeout    = 5 * time.Second
	shutdownGraceBudget           = 8 * time.Second
	shutdownOuterGrace            = 9500 * time.Millisecond
	minParkedClaimDropBudget      = 1500 * time.Millisecond
	minUndeliveredCleanupBudget   = 1500 * time.Millisecond
	minPostAckParkedReserve       = 1 * time.Second
	shutdownPostAckCleanupTimeout = 2 * time.Second
	undeliveredClaimMaxAttempts   = 2
	undeliveredClaimRetryBackoff  = 10 * time.Millisecond
)

// releaseUndeliveredClaimScript atomically returns a claimed request to pending
// using the member stored in KEYS[2] (claimed), strictly fenced against the
// delivery's original ownership token ARGV[3].
var releaseUndeliveredClaimScript = redis.NewScript(`
if redis.call('HGET', KEYS[3], ARGV[1]) ~= ARGV[3] then
  return 0
end
local member = redis.call('HGET', KEYS[2], ARGV[1])
if not member then
  redis.call('HDEL', KEYS[3], ARGV[1])
  redis.call('ZREM', KEYS[4], ARGV[1])
  return 0
end
redis.call('ZADD', KEYS[1], tonumber(ARGV[2]), member)
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('HDEL', KEYS[3], ARGV[1])
redis.call('ZREM', KEYS[4], ARGV[1])
return 1
`)

type deliveryClaimRecord struct {
	claimID   string
	queueName string
	queueID   string
	token     string
	score     float64
	handle    *claimHandle
}

type gateShutdownCall struct {
	done chan struct{}
}

type undeliveredItem struct {
	deliveryToken uint64
	queueID       string
}

type opsClientBox struct {
	client redis.UniversalClient
}

type RedisSortedSetFlow struct {
	rdb                   redis.UniversalClient
	rdbTransport          *trackedReleaseTransport
	shutdownOpsClient     atomic.Pointer[opsClientBox]
	shutdownOuterDeadline atomic.Int64 // UnixNano of outer post-drain shutdown deadline (0 outside Shutdown)
	shutdownOpsMu         sync.Mutex
	shutdownOpsClose      func()
	shutdownOpsDone       bool
	// clusterKeys selects the hash-tagged layout for private claim keys so
	// each per-queue script stays within one Redis Cluster slot.
	clusterKeys            bool
	cancellationChecker    api.CancellationChecker
	retryChannel           chan pipeline.RetryMessage
	resultChannel          chan api.ResultMessage
	pollInterval           time.Duration
	batchSize              int
	retryQueueName         string
	activeReleases         sync.Map
	deliveryClaims         sync.Map      // uint64 DeliveryToken -> *deliveryClaimRecord
	inFlightDeliveryClaims sync.Map      // uint64 DeliveryToken -> *deliveryClaimRecord (kept until Redis confirms)
	deliverySeq            atomic.Uint64 // last DeliveryToken that dispatch handed out
	gate                   pipeline.Gate
	gateFactory            pipeline.GateFactory
	poolGates              map[string]pipeline.Gate

	// undeliveredMu is a leaf mutex (never nested with queueMu) guarding the
	// transport-owned decoupled claim/release cleanup queues.
	undeliveredMu             sync.Mutex
	claimQ                    []undeliveredItem
	releaseQ                  []undeliveredItem
	claimWake                 chan struct{}
	releaseWake               chan struct{}
	undeliveredStop           chan struct{}
	undeliveredStarted        bool
	undeliveredClosed         bool
	claimWg                   sync.WaitGroup
	releaseWg                 sync.WaitGroup
	undeliveredShutdownOnce   sync.Once
	shutdownOnce              sync.Once
	undeliveredShutdownBudget time.Duration
	undeliveredCtx            context.Context
	undeliveredCancel         context.CancelFunc
	inFlightReleaseGates      map[uint64][]pipeline.Gate
	shutdownReleaseCtx        context.Context
	shutdownGateCalls         map[any]*gateShutdownCall
	shutdownCompleted         bool
	preShutdownClaimCtx       context.Context
	preShutdownClaimCancel    context.CancelFunc
	preShutdownClaimsCanceled bool
	claimWorkerAbort          atomic.Bool

	// queueMu guards the complete live queue state: queues, queueOrder,
	// configMap, defaultRequestQueueName and stopped. consumeWg.Add for a
	// queue worker must happen while holding it, so Wait in StopConsuming can
	// never undercount a worker started concurrently.
	queueMu       sync.RWMutex
	reconfigureMu sync.Mutex
	queues        map[string]*queueRuntime
	queueOrder    []string
	configMap     map[string]SortedSetQueueConfig
	stopped       bool
	ctxForQueues  context.Context

	defaultRequestQueueName string
	defaultResultQueueName  string
	workerPools             []pipeline.WorkerPoolConfig
	consumeCancel           context.CancelFunc
	consumeWg               sync.WaitGroup
	drainCancel             context.CancelFunc
	drainWg                 sync.WaitGroup
	hbCancel                context.CancelFunc
	hbWg                    sync.WaitGroup
	enableTracing           bool

	// Durable-dequeue state and tuning knobs.
	claimTokens          sync.Map // ownership token per in-flight request
	claimLeaseTTL        time.Duration
	claimReclaimInterval time.Duration
}

type redisCancellationChecker struct {
	rdb redis.UniversalClient
}

func (c *redisCancellationChecker) IsCancelled(ctx context.Context, requestID, requestToken string) (bool, error) {
	if requestID == "" || requestToken == "" {
		return false, nil
	}
	// The marker names the generation that was active when the ID was
	// cancelled; the cancelled-generations set names every generation the
	// cancel covered. One round trip reads both.
	pipe := c.rdb.Pipeline()
	marker := pipe.Get(ctx, api.RequestCancellationKey(requestID))
	covered := pipe.SIsMember(ctx, api.RequestCancelledGenerationsKey(requestID), requestToken)
	_, _ = pipe.Exec(ctx)
	inSet, setErr := covered.Result()
	token, err := marker.Result()
	if inSet || (err == nil && token == requestToken) {
		// Either one is enough, even if the other read failed.
		return true, nil
	}
	if err != nil && err != redis.Nil {
		return false, err
	}
	return false, setErr
}

// NewRedisSortedSetFlow builds a Redis sorted-set flow from a parsed
// SortedSetConfig. The config is expected to have had ApplyDefaults applied
// (LoadSortedSetConfig does this). workerPools resolves the named pool each
// queue routes to; gateFactory, when non-nil, instantiates a per-queue gate for
// any queue that declares a gate_type.
// normalizeSortedSetQueue fills the Optional fields of a queue config with
// the same defaults NewRedisSortedSetFlow has always applied: empty worker
// pool → "default", empty request path → "/v1/completions", and empty ID →
// the queue name. ReconfigureQueues applies these too so hot-loaded configs
// behave exactly like startup configs.
func normalizeSortedSetQueue(cfg *SortedSetQueueConfig) {
	// Normalize before anything reads it: configMap is the source of the
	// pool_name label on this queue's metrics, and an unset WorkerPoolID
	// there would label them "" while the request channel below — and every
	// pool-keyed series — says "default".
	if cfg.WorkerPoolID == "" {
		cfg.WorkerPoolID = "default"
	}
	if cfg.RequestPathURL == "" {
		cfg.RequestPathURL = "/v1/completions"
	}
	if cfg.ID == "" {
		cfg.ID = cfg.QueueName
	}
}

// validateSortedSetQueues enforces the cross-entry constraints of a queue
// set (unique IDs, unique names, every entry dispatchable) before any of
// them is allowed to change live state.
func (r *RedisSortedSetFlow) validateSortedSetQueues(queues []SortedSetQueueConfig) error {
	seenID := make(map[string]bool, len(queues))
	seenQueue := make(map[string]bool, len(queues))
	for _, q := range queues {
		if q.QueueName == "" {
			return fmt.Errorf("queue_name is required for each queue")
		}
		if seenID[q.ID] {
			return fmt.Errorf("duplicate queue id %q in queue configuration", q.ID)
		}
		seenID[q.ID] = true
		if seenQueue[q.QueueName] {
			return fmt.Errorf("duplicate queue name %q in queue configuration", q.QueueName)
		}
		seenQueue[q.QueueName] = true
		if q.IGWBaseURL == "" {
			return fmt.Errorf("queue config for queue %q: igw_base_url must be specified", q.QueueName)
		}
		if q.DeadlineScaling != nil {
			if err := q.DeadlineScaling.Validate(); err != nil {
				return fmt.Errorf("queue config for queue %q: %w", q.QueueName, err)
			}
		}
		found := false
		for _, pool := range r.workerPools {
			if pool.ID == q.WorkerPoolID {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("worker pool %q specified in queue config not found in pool configuration", q.WorkerPoolID)
		}
	}
	return nil
}

// newRequestChannel builds the dispatch channel (and attached gate) for a
// single already-normalized, already-validated queue config.
func (r *RedisSortedSetFlow) newRequestChannel(cfg SortedSetQueueConfig) (requestChannelData, error) {
	workerPoolID := cfg.WorkerPoolID

	var gate pipeline.Gate
	if r.gateFactory != nil && cfg.GateType != "" {
		gateCfg := cfg.GateConfig
		gateCfg.Owner = pipeline.GateOwner{
			QueueID:      cfg.ID,
			QueueName:    cfg.QueueName,
			WorkerPoolID: workerPoolID,
		}
		created, err := r.gateFactory.CreateGate(gateCfg)
		if err != nil {
			return requestChannelData{}, fmt.Errorf("failed to create gate for queue %q (gate_type=%q): %w", cfg.QueueName, cfg.GateType, err)
		}
		gate = created
	} else if r.gate != nil {
		gate = r.gate
	} else {
		gate = pipeline.ConstOpenGate()
	}

	retiredCh := make(chan struct{})
	ch := pipeline.RequestChannel{
		Channel:            make(chan *api.InternalRequest),
		InferenceObjective: cfg.InferenceObjective,
		RequestPathURL:     cfg.RequestPathURL,
		IGWBaseURL:         cfg.IGWBaseURL,
		Gate:               gate,
		WorkerPoolID:       workerPoolID,
		QueueID:            cfg.ID,
		Labels:             maps.Clone(cfg.Labels),
		OnUndelivered:      r.enqueueUndelivered,
		Retired:            retiredCh,
	}
	return requestChannelData{
		channel:    ch,
		queueName:  cfg.QueueName,
		queueID:    cfg.ID,
		gate:       gate,
		retiredCh:  retiredCh,
		retireOnce: &sync.Once{},
	}, nil
}

// RedisClientRegistrar is implemented by gate factories that let redis gates
// reuse the sorted-set transport's authenticated client.
type RedisClientRegistrar interface {
	RegisterRedisClient(client redis.UniversalClient, options *redis.UniversalOptions)
}

func (r *RedisSortedSetFlow) opsClientWithRecovery() (redis.UniversalClient, bool) {
	if box := r.shutdownOpsClient.Load(); box != nil && box.client != nil {
		return box.client, true
	}
	return r.rdb, false
}

func (r *RedisSortedSetFlow) opsClient() redis.UniversalClient {
	cli, _ := r.opsClientWithRecovery()
	return cli
}

func (r *RedisSortedSetFlow) ensureShutdownOpsClient() (redis.UniversalClient, bool) {
	if box := r.shutdownOpsClient.Load(); box != nil && box.client != nil {
		return box.client, true
	}
	r.shutdownOpsMu.Lock()
	defer r.shutdownOpsMu.Unlock()
	if r.shutdownOpsDone {
		return r.rdb, false
	}
	if box := r.shutdownOpsClient.Load(); box != nil && box.client != nil {
		return box.client, true
	}
	opsCli, closeOps := newShutdownOpsClient(r.rdb)
	if closeOps == nil {
		return r.rdb, false
	}
	r.shutdownOpsClose = closeOps
	r.shutdownOpsClient.Store(&opsClientBox{client: opsCli})
	return opsCli, true
}

func (r *RedisSortedSetFlow) closeShutdownOpsClient() {
	r.shutdownOpsMu.Lock()
	r.shutdownOpsDone = true
	closeOps := r.shutdownOpsClose
	r.shutdownOpsClose = nil
	r.shutdownOpsClient.Store(nil)
	r.shutdownOpsMu.Unlock()
	if closeOps != nil {
		closeOps()
	}
}

func (r *RedisSortedSetFlow) preShutdownClaimContext() context.Context {
	r.undeliveredMu.Lock()
	defer r.undeliveredMu.Unlock()
	if r.preShutdownClaimCtx == nil {
		r.preShutdownClaimCtx, r.preShutdownClaimCancel = context.WithCancel(context.Background())
		if r.preShutdownClaimsCanceled {
			r.preShutdownClaimCancel()
		}
	}
	return r.preShutdownClaimCtx
}

func (r *RedisSortedSetFlow) cancelPreShutdownClaims() {
	r.undeliveredMu.Lock()
	r.preShutdownClaimsCanceled = true
	cancel := r.preShutdownClaimCancel
	r.undeliveredMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func NewRedisSortedSetFlow(cfg SortedSetConfig, workerPools []pipeline.WorkerPoolConfig, gateFactory pipeline.GateFactory) (*RedisSortedSetFlow, error) {
	rdb, redisOptions, rdbTransport, err := newUniversalClientWithTransport(cfg.connection())
	if err != nil {
		return nil, fmt.Errorf("invalid Redis connection config: %w", err)
	}
	if registrar, ok := gateFactory.(RedisClientRegistrar); ok {
		registrar.RegisterRedisClient(rdb, redisOptions)
	}
	r := &RedisSortedSetFlow{
		rdb:                    rdb,
		rdbTransport:           rdbTransport,
		clusterKeys:            cfg.Mode == ModeCluster,
		queues:                 make(map[string]*queueRuntime, len(cfg.Queues)),
		queueOrder:             make([]string, 0, len(cfg.Queues)),
		retryChannel:           make(chan pipeline.RetryMessage),
		resultChannel:          make(chan api.ResultMessage, resultChannelBuffer),
		pollInterval:           time.Duration(cfg.PollIntervalMs) * time.Millisecond,
		batchSize:              cfg.BatchSize,
		retryQueueName:         cfg.RetryQueueName,
		defaultResultQueueName: cfg.ResultQueueName,
		workerPools:            workerPools,
		gateFactory:            gateFactory,
		enableTracing:          cfg.EnableTracing,
		claimLeaseTTL:          time.Duration(cfg.ClaimLeaseTTLSeconds) * time.Second,
		claimReclaimInterval:   time.Duration(cfg.ClaimReclaimIntervalMs) * time.Millisecond,
	}
	if r.claimLeaseTTL <= 0 {
		r.claimLeaseTTL = 300 * time.Second
	}
	if r.claimReclaimInterval <= 0 {
		r.claimReclaimInterval = 15 * time.Second
	}

	if r.enableTracing {
		if err := redisotel.InstrumentTracing(r.rdb); err != nil {
			_ = r.rdb.Close()
			return nil, fmt.Errorf("failed to instrument Redis tracing: %w", err)
		}
	}

	queues := make([]SortedSetQueueConfig, len(cfg.Queues))
	for i := range queues {
		queues[i] = cfg.Queues[i]
		normalizeSortedSetQueue(&queues[i])
	}
	if err := r.validateSortedSetQueues(queues); err != nil {
		_ = r.rdb.Close()
		return nil, err
	}

	// Retry messages that lack an explicit RequestQueueName fall back to this
	// name when re-enqueued (flushRetryBatch). Default to the first configured
	// queue so retries land on a real key rather than "" — preserving the
	// previous single-queue fallback behavior.
	if len(queues) > 0 {
		r.defaultRequestQueueName = queues[0].QueueName
	}

	r.configMap = make(map[string]SortedSetQueueConfig, len(queues))
	for _, queueCfg := range queues {
		data, err := r.newRequestChannel(queueCfg)
		if err != nil {
			_ = r.rdb.Close()
			return nil, err
		}
		r.configMap[queueCfg.ID] = queueCfg
		r.queues[queueCfg.ID] = &queueRuntime{data: data, config: queueCfg, done: make(chan struct{}), wakeCh: make(chan struct{}, 1)}
		r.queueOrder = append(r.queueOrder, queueCfg.ID)
	}

	if r.gate == nil {
		r.gate = pipeline.ConstOpenGate()
	}

	return r, nil
}

// startQueueWorkerLocked launches the consume worker for a registered
// queue. Callers hold queueMu, which serializes the consumeWg.Add against
// Wait in StopConsuming; queues added by a hot reload before StopConsumer
// is flagged are therefore always waited on.
func (r *RedisSortedSetFlow) startQueueWorkerLocked(consumeCtx context.Context, entry *queueRuntime) {
	if entry.started {
		return
	}
	entry.started = true
	entry.done = make(chan struct{})
	queueCtx, cancel := context.WithCancel(consumeCtx)
	entry.cancel = cancel
	r.consumeWg.Add(1)
	go func() {
		defer r.consumeWg.Done()
		defer close(entry.done)
		r.requestWorker(queueCtx, entry)
	}()
}

func (r *RedisSortedSetFlow) Start(ctx context.Context) {
	logger := log.FromContext(ctx)
	consumeCtx, consumeCancel := context.WithCancel(log.IntoContext(context.Background(), logger))
	r.consumeCancel = consumeCancel

	drainCtx, drainCancel := context.WithCancel(log.IntoContext(context.Background(), logger))
	r.drainCancel = drainCancel

	hbCtx, hbCancel := context.WithCancel(log.IntoContext(context.Background(), logger))
	r.hbCancel = hbCancel

	r.queueMu.Lock()
	r.ctxForQueues = consumeCtx
	for _, id := range r.queueOrder {
		r.startQueueWorkerLocked(consumeCtx, r.queues[id])
	}
	r.queueMu.Unlock()

	r.consumeWg.Add(1)
	go func() { defer r.consumeWg.Done(); r.retryMover(consumeCtx) }()

	r.drainWg.Add(3)
	go func() { defer r.drainWg.Done(); r.retryWorker(drainCtx) }()  // #nosec G118
	go func() { defer r.drainWg.Done(); r.resultWorker(drainCtx) }() // #nosec G118
	// The reclaimer runs on the drain context: it must stay alive into
	// the shutdown window so claims abandoned by *other* (crashed) instances
	// are still redelivered while this one drains its own work.
	go func() { defer r.drainWg.Done(); r.startReclaimer(drainCtx) }() // #nosec G118
	// The heartbeater proves this instance is alive for the work it holds;
	// without it a slow-but-healthy inference call would be redelivered
	// mid-flight by a peer that saw the lease lapse. It lives on its own
	// context so it keeps renewing through the whole drain window and stops
	// only after the drain workers are done.
	r.hbWg.Add(1)
	go func() { defer r.hbWg.Done(); r.startHeartbeat(hbCtx) }()
}

func (r *RedisSortedSetFlow) StopHeartbeatForTest() {
	if r.hbCancel != nil {
		r.hbCancel()
	}
	r.hbWg.Wait()
}

func (r *RedisSortedSetFlow) StopConsuming() {
	// Flag first: any ReconfigureQueues racing the shutdown sees stopped
	// (under queueMu) before it can start a worker Wait would miss.
	r.queueMu.Lock()
	r.stopped = true
	r.queueMu.Unlock()

	if r.consumeCancel != nil {
		r.consumeCancel()
	}
	r.consumeWg.Wait()
}

// ReconfigureQueues swaps the live queue set against the registry in one
// atomic step:
//
//   - A queue left unchanged across configs keeps its channel, its gate and
//     its consume worker untouched.
//   - A new or modified queue is validated and built before anything live
//     changes; the fresh channel and worker start inside the registry swap,
//     so a new queue is consumable the moment the function returns.
//   - A removed or replaced queue's worker is cancelled; after it exits, the
//     flow itself closes the queue's channel. Closing the source channel is
//     how merge policies unregister a queue, keeping the policy's merged
//     channel (and the inference workers reading it) untouched.
//
// Neither Redis backlog of removed queues nor in-flight messages are lost:
// a worker cancelled mid-send re-enqueues the message into the queue before
// exiting. Empty queue slices are legal — the flow idles and can still
// accept queues later. Any validation error leaves the previous, last-good
// configuration untouched. beforeCommit runs after all preparation and the
// final stopped check, but before any live state changes. Once it succeeds,
// the remaining commit path cannot fail.
func (r *RedisSortedSetFlow) ReconfigureQueues(queues []SortedSetQueueConfig, beforeCommit func([]pipeline.RequestChannel) error) (QueueReconfigureResult, error) {
	r.reconfigureMu.Lock()
	defer r.reconfigureMu.Unlock()

	normalized := make([]SortedSetQueueConfig, len(queues))
	for i := range normalized {
		normalized[i] = queues[i]
		normalizeSortedSetQueue(&normalized[i])
	}
	if err := r.validateSortedSetQueues(normalized); err != nil {
		return QueueReconfigureResult{}, err
	}

	r.queueMu.Lock()
	if r.stopped {
		r.queueMu.Unlock()
		return QueueReconfigureResult{}, errFlowStopped
	}
	r.queueMu.Unlock()

	// Gate creation and channel allocation may fail or be slow. Prepare only
	// new or changed queues before touching live state; unchanged gates may
	// own resources and must not be recreated and discarded on every poll.
	prepared := make(map[string]*queueRuntime, len(normalized))
	r.queueMu.RLock()
	currentConfigs := make(map[string]SortedSetQueueConfig, len(r.queues))
	for id, entry := range r.queues {
		currentConfigs[id] = entry.config
	}
	r.queueMu.RUnlock()
	for _, queueCfg := range normalized {
		oldConfig, exists := currentConfigs[queueCfg.ID]
		if exists && reflect.DeepEqual(oldConfig, queueCfg) {
			continue
		}
		data, err := r.newRequestChannel(queueCfg)
		if err != nil {
			return QueueReconfigureResult{}, err
		}
		prepared[queueCfg.ID] = &queueRuntime{data: data, config: queueCfg, wakeCh: make(chan struct{}, 1)}
	}

	newConfigMap := make(map[string]SortedSetQueueConfig, len(normalized))
	for _, queueCfg := range normalized {
		newConfigMap[queueCfg.ID] = queueCfg
	}

	r.queueMu.Lock()
	if r.stopped {
		r.queueMu.Unlock()
		return QueueReconfigureResult{}, errFlowStopped
	}

	var result QueueReconfigureResult
	var removed []*queueRuntime
	newQueues := make(map[string]*queueRuntime, len(normalized))
	newOrder := make([]string, 0, len(normalized))
	for _, queueCfg := range normalized {
		old, exists := r.queues[queueCfg.ID]
		if exists && reflect.DeepEqual(old.config, queueCfg) {
			// Unchanged: keep channel, gate and worker exactly as they are.
			newQueues[queueCfg.ID] = old
			newOrder = append(newOrder, queueCfg.ID)
			continue
		}
		if exists {
			// Modified: drain the old incarnation and replace it after the
			// commit callback succeeds.
			removed = append(removed, old)
			result.Removed = append(result.Removed, old.data.channel)
		}
		entry := prepared[queueCfg.ID]
		newQueues[queueCfg.ID] = entry
		newOrder = append(newOrder, queueCfg.ID)
		result.Added = append(result.Added, entry.data.channel)
	}
	for _, id := range r.queueOrder {
		if _, kept := newQueues[id]; kept {
			continue
		}
		// Removed outright: drain and unregister.
		old := r.queues[id]
		removed = append(removed, old)
		result.Removed = append(result.Removed, old.data.channel)
	}
	if beforeCommit != nil && len(result.Added) > 0 {
		if err := beforeCommit(result.Added); err != nil {
			r.queueMu.Unlock()
			return QueueReconfigureResult{}, err
		}
	}
	for _, old := range removed {
		if old.cancel != nil {
			old.cancel()
		}
		old.data.closeRetired()
		if r.gateFactory != nil && old.config.GateType != "" {
			metrics.RetireGateMetrics(old.data.gate)
		}
	}
	for _, queueCfg := range normalized {
		old, exists := r.queues[queueCfg.ID]
		if exists && reflect.DeepEqual(old.config, queueCfg) {
			continue
		}
		if r.ctxForQueues != nil {
			r.startQueueWorkerLocked(r.ctxForQueues, newQueues[queueCfg.ID])
		}
	}

	r.queues = newQueues
	r.queueOrder = newOrder
	r.configMap = newConfigMap
	if len(normalized) > 0 {
		r.defaultRequestQueueName = normalized[0].QueueName
	} else {
		r.defaultRequestQueueName = ""
	}
	r.queueMu.Unlock()

	// Closing a channel whose worker might still send panics, so every
	// removed worker must have fully returned first. Their cancel was issued
	// above; a worker blocked pushing to its channel exits via the ctx.Done
	// branch of the send select and re-enqueues the message into Redis. A
	// queue removed before Start never had a worker at all: its channel was
	// also never handed out, so it needs neither wait nor close.
	for _, old := range removed {
		newCfg, replaced := newConfigMap[old.data.queueID]
		removeSnapshots := !replaced || newCfg.QueueName != old.data.queueName || newCfg.WorkerPoolID != old.config.WorkerPoolID
		if !old.started {
			if removeSnapshots {
				metrics.RemoveQueueSnapshots(old.data.queueID, old.data.queueName, old.config.WorkerPoolID)
			}
			continue
		}
		<-old.done
		close(old.data.channel.Channel)
		if removeSnapshots {
			metrics.RemoveQueueSnapshots(old.data.queueID, old.data.queueName, old.config.WorkerPoolID)
		}
	}

	return result, nil
}

func (r *RedisSortedSetFlow) undeliveredCleanupTimeout() time.Duration {
	if r.undeliveredShutdownBudget > 0 {
		return r.undeliveredShutdownBudget
	}
	return undeliveredShutdownTimeout
}

func (r *RedisSortedSetFlow) Shutdown() {
	r.shutdownOnce.Do(func() {
		shutdownStart := time.Now()
		budget := r.undeliveredCleanupTimeout()
		totalBudget := max(shutdownGraceBudget, budget)
		outerGrace := max(shutdownOuterGrace, totalBudget)
		graceDeadline := shutdownStart.Add(totalBudget)
		outerDeadline := shutdownStart.Add(outerGrace)
		releaseSweepCtx, releaseSweepCancel := context.WithTimeout(context.Background(), min(budget, totalBudget))
		defer releaseSweepCancel()
		defer r.finishGateReleaseShutdown()

		r.shutdownOuterDeadline.Store(outerDeadline.UnixNano())
		defer r.shutdownOuterDeadline.Store(0)

		// Reserve an isolated shutdown client so result, retry, claim, and
		// parked-retry cleanup never starve on a constrained transport pool
		// held by a stalled in-flight quota release.
		if _, isolated := r.ensureShutdownOpsClient(); isolated {
			// Unblock any pre-shutdown claim return waiting on the original pool
			// so shutdownUndelivered can retry it promptly via shutdownOpsClient.
			r.cancelPreShutdownClaims()
		}

		// Install and broadcast shutdownReleaseCtx before waiting on drainWg so
		// in-flight and drained result/retry releases observe the shutdown budget.
		r.beginGateReleaseShutdown(releaseSweepCtx)

		if r.drainCancel != nil {
			r.drainCancel()
		}
		r.drainWg.Wait()
		if r.hbCancel != nil {
			r.hbCancel()
		}
		r.hbWg.Wait()

		// Run undelivered recovery and parked-retry claim drops concurrently
		// under the grace deadline, allowing bounded floors on slow drains
		// while clamping both to the single outer shutdown deadline.
		remainingGrace := time.Until(graceDeadline)
		remainingOuter := time.Until(outerDeadline)
		undeliveredFloor := min(budget, minUndeliveredCleanupBudget)

		var dropBudget, undeliveredWindow time.Duration
		if remainingGrace >= minParkedClaimDropBudget {
			dropBudget = min(remainingGrace, parkedClaimDropTimeout)
			undeliveredWindow = remainingGrace
		} else if remainingOuter > 0 {
			dropBudget = min(parkedClaimDropTimeout, min(minParkedClaimDropBudget, remainingOuter))
			undeliveredWindow = min(undeliveredFloor, remainingOuter)
		}

		var dropParentCtx context.Context
		var dropParentCancel context.CancelFunc
		if dropBudget > 0 {
			dropParentCtx, dropParentCancel = context.WithTimeout(context.Background(), dropBudget)
		} else {
			dropParentCtx, dropParentCancel = context.WithCancel(context.Background())
			dropParentCancel()
		}
		defer dropParentCancel()

		var undeliveredCtx context.Context
		var undeliveredCancel context.CancelFunc
		if undeliveredWindow > 0 {
			undeliveredCtx, undeliveredCancel = context.WithTimeout(context.Background(), undeliveredWindow)
		} else {
			undeliveredCtx, undeliveredCancel = context.WithCancel(context.Background())
			undeliveredCancel()
		}
		defer undeliveredCancel()

		var claimWorkersDone <-chan struct{}
		var cleanupWg sync.WaitGroup
		cleanupWg.Add(2)
		go func() {
			defer cleanupWg.Done()
			claimWorkersDone = r.shutdownUndelivered(undeliveredCtx, budget)
		}()
		go func() {
			defer cleanupWg.Done()
			r.dropParkedClaims(dropParentCtx)
		}()
		cleanupWg.Wait()

		r.closeShutdownOpsClient()
		if r.rdbTransport != nil {
			r.rdbTransport.interrupt()
		}
		if r.rdb != nil {
			_ = r.rdb.Close()
		}
		if claimWorkersDone != nil {
			<-claimWorkersDone
		}
		r.claimWg.Wait()
		r.undeliveredMu.Lock()
		r.claimQ = nil
		r.releaseQ = nil
		r.undeliveredMu.Unlock()
	})
}

func (r *RedisSortedSetFlow) RequestChannels() []pipeline.RequestChannel {
	r.queueMu.RLock()
	defer r.queueMu.RUnlock()
	channels := make([]pipeline.RequestChannel, 0, len(r.queueOrder))
	for _, id := range r.queueOrder {
		channels = append(channels, r.queues[id].data.channel)
	}
	return channels
}

// zeroExpiringCounts builds a non-nil ExpiringCounts slice with every bucket
// present and count 0. Used on failed reads so pollBacklog clears the
// deadline-proximity snapshot instead of leaving its last value stale; nil
// (Pub/Sub) still means the broker cannot report deadlines at all.
func zeroExpiringCounts(labels []string) []pipeline.ExpiringCount {
	counts := make([]pipeline.ExpiringCount, 0, len(labels))
	for _, l := range labels {
		counts = append(counts, pipeline.ExpiringCount{Window: l})
	}
	return counts
}

// QueueBacklog reports the number of pending members in each queue's sorted
// set and exact cumulative per-bucket counts of members nearing their
// deadline. Bucket counts come from ZCOUNT, which compares only scores and
// never reads member payloads, so the read cost is independent of request
// size.
// queueSnapshot copies the registered queues in config order; Redis I/O
// afterwards must not hold queueMu.
func (r *RedisSortedSetFlow) queueSnapshot() []requestChannelData {
	r.queueMu.RLock()
	defer r.queueMu.RUnlock()
	out := make([]requestChannelData, 0, len(r.queueOrder))
	for _, id := range r.queueOrder {
		out = append(out, r.queues[id].data)
	}
	return out
}

// DeadlineScaling returns the deadline_scaling settings of a live queue.
func (r *RedisSortedSetFlow) DeadlineScaling(queueID string) (deadlinescaling.Config, bool) {
	r.queueMu.RLock()
	defer r.queueMu.RUnlock()
	entry, ok := r.queues[queueID]
	if !ok || entry.config.DeadlineScaling == nil {
		return deadlinescaling.Config{}, false
	}
	return *entry.config.DeadlineScaling, true
}

func (r *RedisSortedSetFlow) QueueBacklog(ctx context.Context) ([]pipeline.QueueBacklogStat, error) {
	snapshot := r.queueSnapshot()
	stats := make([]pipeline.QueueBacklogStat, 0, len(snapshot))
	var firstErr error
	buckets := metrics.DeadlineProximityBuckets()
	bucketLabels := metrics.DeadlineProximityBucketLabels()
	for _, cd := range snapshot {
		stat := pipeline.QueueBacklogStat{
			QueueID:   cd.queueID,
			QueueName: cd.queueName,
			PoolName:  cd.channel.WorkerPoolID,
		}
		now := time.Now().Unix()
		var cardCmd *redis.IntCmd
		countCmds := make([]*redis.IntCmd, 0, len(buckets))
		// One MULTI/EXEC round trip per queue: the sorted set is mutated by
		// claims between polls, so a single snapshot keeps Depth and the
		// bucket counts mutually consistent.
		_, err := r.rdb.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
			cardCmd = pipe.ZCard(ctx, cd.queueName)
			for _, b := range buckets {
				countCmds = append(countCmds, pipe.ZCount(ctx, cd.queueName, "-inf",
					"("+strconv.FormatInt(now+int64(b.Seconds())+1, 10)))
			}
			return nil
		})
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("pipelined backlog read on queue %q: %w", cd.queueName, err)
			}
			// Report 0 rather than skipping so the gauges do not retain a
			// stale value for this queue after a failed poll. The zeroed
			// expiring counts clear the deadline-proximity snapshot.
			stat.ExpiringCounts = zeroExpiringCounts(bucketLabels)
			stat.ExpiringCountsFailed = true
			stats = append(stats, stat)
			continue
		}
		if err := cardCmd.Err(); err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("ZCard on queue %q: %w", cd.queueName, err)
			}
			// Report 0 rather than skipping so the gauges do not retain a
			// stale value for this queue after a failed poll.
			stat.ExpiringCounts = zeroExpiringCounts(bucketLabels)
			stat.ExpiringCountsFailed = true
			stats = append(stats, stat)
			continue
		}
		stat.Depth = cardCmd.Val()
		stat.SourceAvailable = true
		var secondaryErr error
		for _, cc := range countCmds {
			if cc.Err() != nil {
				secondaryErr = cc.Err()
			}
		}
		if secondaryErr != nil {
			// The depth read succeeded; keep it so async_broker_backlog does
			// not look drained. The deadline view clears instead: the counts
			// are zeroed so the deadline-proximity snapshot is cleared, not
			// stale.
			if firstErr == nil {
				firstErr = fmt.Errorf("deadline reads on queue %q: %w", cd.queueName, secondaryErr)
			}
			stat.ExpiringCounts = zeroExpiringCounts(bucketLabels)
			stat.ExpiringCountsFailed = true
			stats = append(stats, stat)
			continue
		}
		stat.ExpiringCounts = make([]pipeline.ExpiringCount, 0, len(countCmds))
		for i, l := range bucketLabels {
			stat.ExpiringCounts = append(stat.ExpiringCounts, pipeline.ExpiringCount{
				Window: l,
				Count:  countCmds[i].Val(),
			})
		}
		stats = append(stats, stat)
	}
	return stats, firstErr
}

var _ pipeline.BacklogReporter = (*RedisSortedSetFlow)(nil)

func (r *RedisSortedSetFlow) RetryChannel() chan pipeline.RetryMessage {
	return r.retryChannel
}

func (r *RedisSortedSetFlow) ResultChannel() chan api.ResultMessage {
	return r.resultChannel
}

func (r *RedisSortedSetFlow) CancellationChecker() api.CancellationChecker {
	if r.cancellationChecker != nil {
		return r.cancellationChecker
	}
	return &redisCancellationChecker{rdb: r.rdb}
}

func (r *RedisSortedSetFlow) HealthCheck(ctx context.Context) error {
	return r.rdb.Ping(ctx).Err()
}

func (r *RedisSortedSetFlow) Characteristics() pipeline.Characteristics {
	return pipeline.Characteristics{HasExternalBackoff: false, SupportsMessageLatency: false}
}

// Polls sorted set and processes messages by deadline priority (earliest first)
func (r *RedisSortedSetFlow) requestWorker(ctx context.Context, entry *queueRuntime) {
	d := entry.data
	cfg := entry.config
	if cfg.ID == "" && cfg.QueueName == "" {
		cfg, _ = r.queueConfigOf(d.queueID)
	}
	logger := log.FromContext(ctx)
	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	gate := d.gate
	if gate == nil {
		gate = r.gate
	}

	metrics.InitGateDecisions(d.queueID, d.queueName, cfg.WorkerPoolID)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.processMessagesWithConfig(ctx, d.channel.Channel, d.queueName, d.queueID, gate, logger, cfg)
		case <-entry.wakeCh:
			r.processMessagesWithConfig(ctx, d.channel.Channel, d.queueName, d.queueID, gate, logger, cfg)
		}
	}
}

// fallbackRequestQueue returns the queue retry messages without an explicit
// origin queue land on. ReconfigureQueues keeps it pointing at the first
// configured queue, so it follows hot reloads just like startup defaults.
func (r *RedisSortedSetFlow) fallbackRequestQueue() string {
	r.queueMu.RLock()
	defer r.queueMu.RUnlock()
	return r.defaultRequestQueueName
}

// queueConfigOf reads the currently live config of one queue. Queue registry
// and config map are swapped together, so hot-path readers cannot observe a
// mixed generation.
func (r *RedisSortedSetFlow) queueConfigOf(queueID string) (SortedSetQueueConfig, bool) {
	r.queueMu.RLock()
	defer r.queueMu.RUnlock()
	cfg, ok := r.configMap[queueID]
	return cfg, ok
}

func (r *RedisSortedSetFlow) processMessages(ctx context.Context, msgChannel chan *api.InternalRequest, queueName string, queueID string, gate pipeline.Gate, logger logr.Logger) {
	cfg, _ := r.queueConfigOf(queueID)
	r.processMessagesWithConfig(ctx, msgChannel, queueName, queueID, gate, logger, cfg)
}

func (r *RedisSortedSetFlow) processMessagesWithConfig(ctx context.Context, msgChannel chan *api.InternalRequest, queueName string, queueID string, gate pipeline.Gate, logger logr.Logger, cfg SortedSetQueueConfig) {
	currentTime := float64(time.Now().Unix())

	budget := gate.Budget(ctx)
	poolName := cfg.WorkerPoolID
	metrics.SetDispatchBudget(budget, queueID, queueName, poolName)
	batchSize := int(math.Floor(float64(r.batchSize) * budget))
	if batchSize <= 0 {
		// Back-pressure here is applied pre-dequeue: the budget shrank the batch
		// to zero, so no message reaches gate.Apply below — the only other site
		// that records a refusal. Count the throttled poll itself, or gate_closed
		// stays silent exactly while the gate is doing its job (#368). Only count
		// when work is actually waiting; an idle queue was not held back.
		depth, err := r.rdb.ZCard(ctx, queueName).Result()
		if err != nil {
			logger.V(logutil.DEFAULT).Error(err, "Failed to read queue depth for a closed gate", "queue", queueName)
		} else if depth > 0 {
			metrics.RecordGateDecision(metrics.ReasonGateClosed, queueID, queueName, poolName)
		}
		return
	}

	// Peek instead of pop (#404): a crash below loses nothing because the
	// claim lease, not the pop, transfers ownership. Scores are kept so
	// release/redelivery restores the original position.
	zs, err := r.rdb.ZRangeByScoreWithScores(ctx, queueName, &redis.ZRangeBy{
		Min:   "-inf",
		Max:   "+inf",
		Count: int64(batchSize),
	}).Result()
	if err != nil {
		logger.V(logutil.DEFAULT).Error(err, "Failed to peek from sorted set")
		return
	}

	var ready []claimedRequest
	handled := 0
	defer func() { r.releaseClaimed(queueName, ready[handled:], logger) }()

	pg := r.preClaimPoolGate(poolName)
	var refusedPoolKeys map[string]struct{}
	var seenClaimIDs map[string]struct{}

	for _, z := range zs {
		member, _ := z.Member.(string)
		ir, deadline, ok := r.parseMessage(member, logger)
		if !ok || ir == nil || ir.PublicRequest == nil {
			// Unparsable entry: no request identity survives to redeliver,
			// so remove it rather than letting it wedge the peek window.
			if err := r.rdb.ZRem(ctx, queueName, member).Err(); err != nil {
				logger.V(logutil.DEFAULT).Error(err, "Failed to remove unparsable message", "queue", queueName)
			}
			continue
		}
		rview := ir.PublicRequest
		reqID := rview.ReqID()

		// Stamp before any terminal outcome: an unstamped result would
		// orphan its claim at ack time.
		if ir.RequestQueueName == "" {
			ir.RequestQueueName = queueName
		}
		if ir.QueueID == "" {
			ir.QueueID = queueID
		}
		if !ir.ResultRoutingResolved {
			if cfg.ResultQueueName != "" {
				ir.ResultQueueName = cfg.ResultQueueName
			}
			ir.ResultTTLSeconds = cfg.ResultTTLSeconds
			ir.ResultRoutingResolved = true
		}

		if len(cfg.Labels) > 0 {
			if ir.Labels == nil {
				ir.Labels = make(map[string]string, len(cfg.Labels))
			}
			for k, v := range cfg.Labels {
				ir.Labels[k] = v
			}
		}

		claimID := claimKey(reqID, ir.RequestToken)

		// Runs off the cancelled ctx so the hand-back still reaches Redis.
		releaseOnShutdown := func(handle *claimHandle) {
			if err := retryRedisOp(context.Background(), func(ctx context.Context) error {
				return r.releaseClaimHandle(ctx, queueName, handle, member, ir.QueueScore())
			}); err != nil {
				logger.V(logutil.DEFAULT).Error(err, "Failed to release claim on shutdown", "id", reqID)
			}
		}

		if deadline < currentTime {
			if _, dup := seenClaimIDs[claimID]; dup {
				continue
			}
			logger.V(logutil.DEFAULT).Info("Deadline expired", "id", reqID)
			metrics.RecordExceededDeadlineReq(queueID, queueName, poolName)
			handle, claimed, claimErr := r.claimRequestHandle(ctx, queueName, ir, member, deadline)
			if claimErr != nil {
				logger.V(logutil.DEFAULT).Error(claimErr, "Failed to claim expired request", "id", reqID)
				continue
			}
			if !claimed {
				// Lease lapsed elsewhere; the winning consumer owns the
				// terminal record for this request now.
				continue
			}
			if seenClaimIDs == nil {
				seenClaimIDs = make(map[string]struct{})
			}
			seenClaimIDs[claimID] = struct{}{}
			if err := r.cleanupRequestStateByIDAndToken(ctx, reqID, ir.RequestToken); err != nil {
				logger.V(logutil.DEFAULT).Error(err, "Failed to cleanup expired request state", "id", reqID)
			}
			// Surface the expiry instead of dropping silently: without a
			// result, a fetch cannot distinguish a request that timed out in
			// the queue from one that never existed.
			select {
			case r.resultChannel <- api.NewDeadlineExceededResult(rview, ir.InternalRouting):
			case <-ctx.Done():
				releaseOnShutdown(handle)
				return
			}
			continue
		}

		var skipKey string
		var canSkip bool
		if pg != nil {
			skipKey, canSkip = poolRefusalSkipKey(pg, gate, ir)
			if canSkip {
				if _, refused := refusedPoolKeys[skipKey]; refused {
					continue
				}
			}
		}

		cancelled, err := r.CancellationChecker().IsCancelled(ctx, reqID, ir.RequestToken)
		if err != nil {
			// Best-effort at dequeue time only. The worker path performs the
			// authoritative pre-dispatch cancellation check and fails closed.
			logger.V(logutil.DEFAULT).Error(err, "Failed to check request cancellation", "id", reqID)
		} else if cancelled {
			if _, dup := seenClaimIDs[claimID]; dup {
				continue
			}
			handle, claimed, claimErr := r.claimRequestHandle(ctx, queueName, ir, member, deadline)
			if claimErr != nil {
				logger.V(logutil.DEFAULT).Error(claimErr, "Failed to claim cancelled request", "id", reqID)
				continue
			}
			if !claimed {
				continue
			}
			if seenClaimIDs == nil {
				seenClaimIDs = make(map[string]struct{})
			}
			seenClaimIDs[claimID] = struct{}{}
			select {
			case r.resultChannel <- api.NewCancelledResult(rview, ir.InternalRouting):
			case <-ctx.Done():
				releaseOnShutdown(handle)
				return
			}
			continue
		}

		// Defer duplicate claimIDs (e.g. legacy empty-RequestToken entries) to the
		// next poll so one batch never overwrites its own claim ownership.
		if _, dup := seenClaimIDs[claimID]; dup {
			continue
		}

		// Apply queue gate plus any opt-in pre-claim pool gate before claiming.
		var releases []pipeline.GateReleaseFunc
		var verdict pipeline.Verdict
		var poolRefused bool
		verdict, err = gate.Apply(ctx, ir, &releases)
		if err == nil && verdict.Action == pipeline.ActionContinue && pg != nil {
			verdict, err = pg.Apply(ctx, ir, &releases)
			if err != nil || verdict.Action != pipeline.ActionContinue {
				pipeline.ReleaseGateReleases(releases)
				releases = nil
				poolRefused = err == nil && (verdict.Action == pipeline.ActionRefuse || verdict.Action == pipeline.ActionWait)
			}
		}
		if err != nil {
			logger.V(logutil.DEFAULT).Error(err, "Gating failed")
			metrics.RecordGateDecision(metrics.ReasonError, queueID, queueName, poolName)
			// No claim was taken: the entry simply stays pending in the
			// sorted set and is retried on a later poll.
			pipeline.ReleaseGateReleases(releases)
			continue
		}

		if verdict.Action == pipeline.ActionRefuse || verdict.Action == pipeline.ActionWait {
			reason := verdict.Reason
			if reason == "" {
				reason = metrics.ReasonGateClosed
			}
			metrics.RecordGateDecision(reason, queueID, queueName, poolName)
			// Entry remains pending (peek, not pop): no re-enqueue churn.
			pipeline.ReleaseGateReleases(releases)
			if poolRefused && canSkip {
				if refusedPoolKeys == nil {
					refusedPoolKeys = make(map[string]struct{})
				}
				refusedPoolKeys[skipKey] = struct{}{}
			}
			continue
		}

		if verdict.Action == pipeline.ActionDrop {
			metrics.RecordGateDecision(metrics.ReasonDropped, queueID, queueName, poolName)
			var resultMsg api.ResultMessage
			if verdict.Result != nil {
				resultMsg = *verdict.Result
				resultMsg.Routing = ir.InternalRouting
			} else {
				resultMsg = api.NewGateDroppedResult(rview, ir.InternalRouting)
			}
			handle, claimed, claimErr := r.claimRequestHandle(ctx, queueName, ir, member, deadline)
			if claimErr != nil {
				logger.V(logutil.DEFAULT).Error(claimErr, "Failed to claim dropped request", "id", reqID)
				continue
			}
			if !claimed {
				continue
			}
			if seenClaimIDs == nil {
				seenClaimIDs = make(map[string]struct{})
			}
			seenClaimIDs[claimID] = struct{}{}
			select {
			case r.resultChannel <- resultMsg:
			case <-ctx.Done():
				releaseOnShutdown(handle)
				return
			}
			continue
		}

		// Claim before handing downstream: past msgChannel the request
		// lives only in process memory, so this lease is its sole recovery
		// path if the process dies.
		handle, claimed, claimErr := r.claimRequestHandle(ctx, queueName, ir, member, deadline)
		if claimErr != nil {
			logger.V(logutil.DEFAULT).Error(claimErr, "Failed to claim request", "id", reqID)
			pipeline.ReleaseGateReleases(releases)
			continue
		}
		if !claimed {
			pipeline.ReleaseGateReleases(releases)
			continue
		}
		if seenClaimIDs == nil {
			seenClaimIDs = make(map[string]struct{})
		}
		seenClaimIDs[claimID] = struct{}{}
		if ir.PayloadRef != "" {
			ready = append(ready, claimedRequest{ir: ir, member: member, token: handle.token, handle: handle, releases: releases})
			continue
		}
		if !r.dispatchWithClaim(ctx, msgChannel, ir, handle, releases, gate, pg) {
			releaseOnShutdown(handle)
			pipeline.ReleaseGateReleases(releases)
			return
		}
	}

	if len(ready) == 0 {
		return
	}
	payloadErrs, err := r.fetchPayloads(ctx, ready)
	if err != nil {
		logger.V(logutil.DEFAULT).Error(err, "Failed to load request payloads", "queue", queueName)
		return
	}

	for i, c := range ready {
		ir := c.ir
		if payloadErrs[i] != "" {
			select {
			case r.resultChannel <- api.NewErrorResult(ir.PublicRequest, ir.InternalRouting, api.ErrCodePayloadUnavailable, payloadErrs[i]):
			case <-ctx.Done():
				return
			}
			pipeline.ReleaseGateReleases(c.releases)
			handled++
			continue
		}
		if !r.dispatchWithClaim(ctx, msgChannel, ir, c.handle, c.releases, gate, pg) {
			return
		}
		handled++
	}
}

// RegisterPreClaimPoolGate registers a worker-pool gate to run together with
// each queue's gate before claiming a message from Redis, rolling back the
// queue gate on refusal and waking the queue loop on completion or retry.
// Returns false if poolID is empty or gate is nil.
func (r *RedisSortedSetFlow) RegisterPreClaimPoolGate(poolID string, gate pipeline.Gate) bool {
	if poolID == "" || gate == nil {
		return false
	}
	r.queueMu.Lock()
	if r.poolGates == nil {
		r.poolGates = make(map[string]pipeline.Gate)
	}
	r.poolGates[poolID] = gate
	r.queueMu.Unlock()
	return true
}

func (r *RedisSortedSetFlow) wakePoolByQueueID(queueID string) {
	r.queueMu.RLock()
	if len(r.poolGates) == 0 {
		r.queueMu.RUnlock()
		return
	}
	poolName := ""
	if cfg, ok := r.configMap[queueID]; ok {
		poolName = cfg.WorkerPoolID
	}
	if poolName == "" || r.poolGates[poolName] == nil {
		r.queueMu.RUnlock()
		return
	}
	for _, entry := range r.queues {
		if entry.wakeCh != nil && entry.config.WorkerPoolID == poolName {
			select {
			case entry.wakeCh <- struct{}{}:
			default:
			}
		}
	}
	r.queueMu.RUnlock()
}

func (r *RedisSortedSetFlow) preClaimPoolGate(poolName string) pipeline.Gate {
	r.queueMu.RLock()
	pg := r.poolGates[poolName]
	r.queueMu.RUnlock()
	return pg
}

type bandKeyedGate interface {
	BandKey(msg *api.InternalRequest) string
}

type classificationScopedGate interface {
	ClassificationScope(msg *api.InternalRequest) string
}

func poolRefusalSkipKey(pg, gate pipeline.Gate, ir *api.InternalRequest) (string, bool) {
	bkg, ok := pg.(bandKeyedGate)
	if !ok {
		return "", false
	}
	switch g := gate.(type) {
	case pipeline.DispatchGateFunc:
		return bkg.BandKey(ir), true
	case classificationScopedGate:
		return bkg.BandKey(ir) + "\x00" + g.ClassificationScope(ir), true
	default:
		return "", false
	}
}

type activeReleaseEntry struct {
	releases []pipeline.GateReleaseFunc
	gates    []pipeline.Gate
}

func collectShutdownGates(gates ...pipeline.Gate) []pipeline.Gate {
	var out []pipeline.Gate
	for _, g := range gates {
		if g == nil {
			continue
		}
		if _, ok := g.(releaseShutdowner); ok {
			out = append(out, g)
		}
	}
	return out
}

func extractActiveRelease(val any) ([]pipeline.GateReleaseFunc, []pipeline.Gate) {
	switch v := val.(type) {
	case activeReleaseEntry:
		return v.releases, v.gates
	case []pipeline.GateReleaseFunc:
		return v, nil
	default:
		return nil, nil
	}
}

func (r *RedisSortedSetFlow) runReleaseEntry(token uint64, val any) bool {
	rels, gates := extractActiveRelease(val)
	if len(rels) == 0 {
		return false
	}
	if len(gates) > 0 {
		r.undeliveredMu.Lock()
		if r.inFlightReleaseGates == nil {
			r.inFlightReleaseGates = make(map[uint64][]pipeline.Gate)
		}
		r.inFlightReleaseGates[token] = gates
		sctx := r.shutdownReleaseCtx
		r.undeliveredMu.Unlock()
		if sctx != nil {
			r.notifyReleaseShutdownGates(sctx, gates)
		}
		defer func() {
			r.undeliveredMu.Lock()
			delete(r.inFlightReleaseGates, token)
			r.undeliveredMu.Unlock()
		}()
	}
	pipeline.ReleaseGateReleases(rels)
	return true
}

// dispatchWithClaim hands a claimed request downstream using the exact
// immutable ownership handle captured at claim time without reading r.claimTokens.
func (r *RedisSortedSetFlow) dispatchWithClaim(ctx context.Context, msgChannel chan *api.InternalRequest, ir *api.InternalRequest, handle *claimHandle, releases []pipeline.GateReleaseFunc, gates ...pipeline.Gate) bool {
	// Assign a unique DeliveryToken on every dispatch (including ungated
	// deliveries) so both activeReleases and immutable claim ownership records
	// are consumed strictly once per delivery incarnation.
	token := r.deliverySeq.Add(1)
	if len(releases) > 0 {
		r.activeReleases.Store(token, activeReleaseEntry{
			releases: releases,
			gates:    collectShutdownGates(gates...),
		})
	}
	var rec *deliveryClaimRecord
	if handle != nil && handle.token != "" && handle.queue != "" {
		rec = &deliveryClaimRecord{
			claimID:   claimKey(handle.requestID, handle.requestToken),
			queueName: handle.queue,
			queueID:   ir.QueueID,
			token:     handle.token,
			score:     ir.QueueScore(),
			handle:    handle,
		}
		r.deliveryClaims.Store(token, rec)
	}
	ir.DeliveryToken = token

	// Stamp ingestion time as the message enters the in-process buffer so the
	// worker can record queue residence time when it pulls the message.
	ir.IngestionTime = time.Now()

	select {
	case msgChannel <- ir:
		return true
	case <-ctx.Done():
		if len(releases) > 0 {
			r.activeReleases.Delete(token)
		}
		if rec != nil {
			r.deliveryClaims.Delete(token)
		}
		return false
	}
}

type claimedRequest struct {
	ir       *api.InternalRequest
	member   string
	token    string
	handle   *claimHandle
	releases []pipeline.GateReleaseFunc
}

// releaseClaimed hands claimed requests that were never dispatched back to
// the queue.
func (r *RedisSortedSetFlow) releaseClaimed(queueName string, claimed []claimedRequest, logger logr.Logger) {
	for _, c := range claimed {
		reqID := c.ir.PublicRequest.ReqID()
		if err := retryRedisOp(context.Background(), func(ctx context.Context) error {
			if c.handle != nil {
				return r.releaseClaimHandle(ctx, queueName, c.handle, c.member, c.ir.QueueScore())
			}
			return r.releaseClaim(ctx, queueName, reqID, c.ir.RequestToken, c.member, c.ir.QueueScore(), c.token)
		}); err != nil {
			logger.V(logutil.DEFAULT).Error(err, "Failed to release claim", "id", reqID)
		}
		pipeline.ReleaseGateReleases(c.releases)
	}
}

type releaseShutdowner interface {
	BeginReleaseShutdown(context.Context)
}

func isNilGateValue(g any) bool {
	if g == nil {
		return true
	}
	rv := reflect.ValueOf(g)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice, reflect.Chan, reflect.Func:
		return rv.IsNil()
	default:
		return false
	}
}

// isComparableGateValue checks runtime comparability (not just static type)
// so value-struct gates holding uncomparable interface payloads never panic.
func isComparableGateValue(g any) bool {
	if isNilGateValue(g) {
		return false
	}
	return reflect.ValueOf(g).Comparable()
}

func (r *RedisSortedSetFlow) retainedReleaseGateCount() int {
	var gates []pipeline.Gate
	r.queueMu.RLock()
	if r.gate != nil {
		gates = append(gates, r.gate)
	}
	for _, qr := range r.queues {
		if qr != nil && qr.data.gate != nil {
			gates = append(gates, qr.data.gate)
		}
	}
	for _, pg := range r.poolGates {
		if pg != nil {
			gates = append(gates, pg)
		}
	}
	r.queueMu.RUnlock()

	r.undeliveredMu.Lock()
	for _, gs := range r.inFlightReleaseGates {
		gates = append(gates, gs...)
	}
	r.undeliveredMu.Unlock()

	r.activeReleases.Range(func(_, v any) bool {
		if entry, ok := v.(activeReleaseEntry); ok {
			gates = append(gates, entry.gates...)
		}
		return true
	})

	count := 0
	seen := make(map[any]struct{}, len(gates))
	for _, g := range gates {
		if isNilGateValue(g) {
			continue
		}
		if _, ok := g.(releaseShutdowner); !ok {
			continue
		}
		if isComparableGateValue(g) {
			if _, dup := seen[g]; dup {
				continue
			}
			seen[g] = struct{}{}
		}
		count++
	}
	return count
}

// enqueueUndelivered schedules claim return and gate release on independent
// async lanes without touching queueMu or performing Redis I/O on the caller.
func (r *RedisSortedSetFlow) enqueueUndelivered(ir *api.InternalRequest) {
	if ir == nil || ir.DeliveryToken == 0 {
		return
	}
	item := undeliveredItem{deliveryToken: ir.DeliveryToken, queueID: ir.QueueID}
	r.undeliveredMu.Lock()
	if r.undeliveredClosed {
		r.undeliveredMu.Unlock()
		return
	}
	r.claimQ = append(r.claimQ, item)
	r.releaseQ = append(r.releaseQ, item)
	if !r.undeliveredStarted {
		r.undeliveredStarted = true
		r.claimWake = make(chan struct{}, 1)
		r.releaseWake = make(chan struct{}, 1)
		r.undeliveredStop = make(chan struct{})
		r.undeliveredCtx, r.undeliveredCancel = context.WithCancel(context.Background())
		r.claimWg.Add(1)
		r.releaseWg.Add(1)
		go r.undeliveredClaimLoop()
		go r.undeliveredReleaseLoop()
	}
	claimWake := r.claimWake
	releaseWake := r.releaseWake
	r.undeliveredMu.Unlock()
	select {
	case claimWake <- struct{}{}:
	default:
	}
	select {
	case releaseWake <- struct{}{}:
	default:
	}
}

func (r *RedisSortedSetFlow) drainClaimQueue() []undeliveredItem {
	r.undeliveredMu.Lock()
	items := r.claimQ
	r.claimQ = nil
	r.undeliveredMu.Unlock()
	return items
}

func (r *RedisSortedSetFlow) drainReleaseQueue() []undeliveredItem {
	r.undeliveredMu.Lock()
	items := r.releaseQ
	r.releaseQ = nil
	r.undeliveredMu.Unlock()
	return items
}

func (r *RedisSortedSetFlow) undeliveredClaimLoop() {
	defer r.claimWg.Done()
	ctx := r.undeliveredCtx
	wake := r.claimWake
	stop := r.undeliveredStop
	for {
		if r.claimWorkerAbort.Load() {
			return
		}
		if items := r.drainClaimQueue(); len(items) > 0 {
			r.processBackgroundClaimBatch(ctx, items)
			continue
		}
		select {
		case <-stop:
			if r.claimWorkerAbort.Load() {
				return
			}
			if items := r.drainClaimQueue(); len(items) > 0 {
				r.processBackgroundClaimBatch(ctx, items)
			}
			return
		case <-wake:
		}
	}
}

func (r *RedisSortedSetFlow) undeliveredReleaseLoop() {
	defer r.releaseWg.Done()
	wake := r.releaseWake
	stop := r.undeliveredStop
	for {
		if items := r.drainReleaseQueue(); len(items) > 0 {
			r.processUndeliveredReleaseBatch(items)
			continue
		}
		select {
		case <-stop:
			if items := r.drainReleaseQueue(); len(items) > 0 {
				r.processUndeliveredReleaseBatch(items)
			}
			return
		case <-wake:
		}
	}
}

func runBoundedBatch(items []undeliveredItem, fn func(undeliveredItem)) {
	if len(items) == 0 {
		return
	}
	workers := min(len(items), undeliveredWorkers)
	if workers == 1 {
		for _, item := range items {
			fn(item)
		}
		return
	}
	var idx atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				i := int(idx.Add(1) - 1)
				if i >= len(items) {
					return
				}
				fn(items[i])
			}
		}()
	}
	wg.Wait()
}

func (r *RedisSortedSetFlow) processBackgroundClaimBatch(ctx context.Context, items []undeliveredItem) {
	runBoundedBatch(items, func(item undeliveredItem) {
		if r.claimWorkerAbort.Load() {
			return
		}
		r.settleBackgroundUndeliveredClaim(ctx, item)
	})
}

func (r *RedisSortedSetFlow) processUndeliveredClaimBatch(ctx context.Context, items []undeliveredItem) {
	runBoundedBatch(items, func(item undeliveredItem) {
		r.settleUndeliveredClaim(ctx, item)
	})
}

func (r *RedisSortedSetFlow) processUndeliveredReleaseBatch(items []undeliveredItem) {
	runBoundedBatch(items, func(item undeliveredItem) {
		r.settleUndeliveredRelease(item)
	})
}

func (r *RedisSortedSetFlow) settleUndeliveredRelease(item undeliveredItem) {
	if val, ok := r.activeReleases.LoadAndDelete(item.deliveryToken); ok {
		if r.runReleaseEntry(item.deliveryToken, val) {
			r.wakePoolByQueueID(item.queueID)
		}
	}
}

func (r *RedisSortedSetFlow) settleBackgroundUndeliveredClaim(parentCtx context.Context, item undeliveredItem) {
	r.settleUndeliveredClaimWithRecovery(parentCtx, item, false)
}

func (r *RedisSortedSetFlow) settleUndeliveredClaim(parentCtx context.Context, item undeliveredItem) {
	r.settleUndeliveredClaimWithRecovery(parentCtx, item, true)
}

func (r *RedisSortedSetFlow) settleUndeliveredClaimWithRecovery(parentCtx context.Context, item undeliveredItem, allowRecovery bool) {
	val, ok := r.deliveryClaims.Load(item.deliveryToken)
	if !ok {
		return
	}
	rec, _ := val.(*deliveryClaimRecord)
	if rec == nil || rec.queueName == "" || rec.token == "" {
		r.deliveryClaims.CompareAndDelete(item.deliveryToken, val)
		return
	}
	// Claim ownership in inFlightDeliveryClaims via LoadOrStore before deleting
	// from deliveryClaims so duplicate callbacks never delete the winner's entry.
	if _, loaded := r.inFlightDeliveryClaims.LoadOrStore(item.deliveryToken, rec); loaded {
		return
	}
	if !r.deliveryClaims.CompareAndDelete(item.deliveryToken, val) {
		r.inFlightDeliveryClaims.CompareAndDelete(item.deliveryToken, rec)
		return
	}
	// Stop heartbeat renewal for this exact abandoned handle before any Redis I/O;
	// rec.token retains the immutable proof for releaseUndeliveredClaimScript.
	r.claimTokens.CompareAndDelete(rec.claimID, rec.handle)
	r.settleClaimRecordWithRecovery(parentCtx, item.deliveryToken, rec, allowRecovery)
}

func (r *RedisSortedSetFlow) settleClaimRecord(parentCtx context.Context, token uint64, rec *deliveryClaimRecord) {
	r.settleClaimRecordWithRecovery(parentCtx, token, rec, true)
}

func (r *RedisSortedSetFlow) settleClaimRecordWithRecovery(parentCtx context.Context, token uint64, rec *deliveryClaimRecord, allowRecovery bool) {
	if rec == nil || rec.queueName == "" || rec.token == "" {
		r.inFlightDeliveryClaims.CompareAndDelete(token, rec)
		return
	}
	r.claimTokens.CompareAndDelete(rec.claimID, rec.handle)
	client := r.rdb
	usingRecovery := false
	if allowRecovery {
		client, usingRecovery = r.opsClientWithRecovery()
	}
	var preCtx context.Context
	if !usingRecovery {
		preCtx = r.preShutdownClaimContext()
		if preCtx.Err() != nil || parentCtx.Err() != nil {
			// Retain rec so shutdownUndelivered retries via opsClient.
			return
		}
	}
	maxAttempts := 1
	if !usingRecovery {
		maxAttempts = undeliveredClaimMaxAttempts
	}
	keys := newClaimKeys(rec.queueName, r.clusterKeys)
	var lastErr error
	for attempt := range maxAttempts {
		if !usingRecovery && (preCtx.Err() != nil || parentCtx.Err() != nil) {
			return
		}
		ctx, cancel := context.WithTimeout(parentCtx, undeliveredOpTimeout)
		var stopPre func() bool
		if !usingRecovery {
			stopPre = context.AfterFunc(preCtx, cancel)
		}
		err := releaseUndeliveredClaimScript.Run(ctx, client, []string{
			keys.pending, keys.claimed, keys.owners, keys.idx,
		}, rec.claimID, rec.score, rec.token).Err()
		if stopPre != nil {
			stopPre()
		}
		cancel()
		if err == nil {
			r.inFlightDeliveryClaims.CompareAndDelete(token, rec)
			return
		}
		lastErr = err
		if !usingRecovery && (preCtx.Err() != nil || parentCtx.Err() != nil) {
			log.FromContext(parentCtx).V(logutil.DEFAULT).Error(err,
				"Failed to release undelivered claim; deferring to shutdown recovery",
				"claimID", rec.claimID, "queue", rec.queueName)
			// Retain rec without re-storing so shutdown sweep ownership wins cleanly.
			return
		}
		if attempt+1 < maxAttempts {
			timer := time.NewTimer(undeliveredClaimRetryBackoff)
			select {
			case <-timer.C:
			case <-preCtx.Done():
				timer.Stop()
				return
			case <-parentCtx.Done():
				timer.Stop()
				return
			}
		}
	}
	log.FromContext(parentCtx).V(logutil.DEFAULT).Error(lastErr,
		"Failed to release undelivered claim; lease recovery will redeliver",
		"claimID", rec.claimID, "queue", rec.queueName)
	r.inFlightDeliveryClaims.CompareAndDelete(token, rec)
}

type claimedGateNotify struct {
	rs   releaseShutdowner
	call *gateShutdownCall
}

// notifyReleaseShutdownGates invokes BeginReleaseShutdown at most once per
// comparable gate across the initial shutdown scan and late runReleaseEntry
// callers, waiting for in-progress notifications without holding mutexes.
func (r *RedisSortedSetFlow) notifyReleaseShutdownGates(ctx context.Context, gates []pipeline.Gate) {
	if len(gates) == 0 {
		return
	}
	var toRun []claimedGateNotify
	var toWait []*gateShutdownCall

	r.undeliveredMu.Lock()
	if r.shutdownCompleted || r.shutdownReleaseCtx == nil {
		r.undeliveredMu.Unlock()
		return
	}
	if r.shutdownGateCalls == nil {
		r.shutdownGateCalls = make(map[any]*gateShutdownCall, len(gates))
	}
	for _, g := range gates {
		if isNilGateValue(g) {
			continue
		}
		rs, ok := g.(releaseShutdowner)
		if !ok {
			continue
		}
		if isComparableGateValue(g) {
			if existing, dup := r.shutdownGateCalls[g]; dup {
				toWait = append(toWait, existing)
				continue
			}
			call := &gateShutdownCall{done: make(chan struct{})}
			r.shutdownGateCalls[g] = call
			toRun = append(toRun, claimedGateNotify{rs: rs, call: call})
			continue
		}
		toRun = append(toRun, claimedGateNotify{rs: rs})
	}
	r.undeliveredMu.Unlock()

	for _, item := range toRun {
		func() {
			if item.call != nil {
				defer close(item.call.done)
			}
			item.rs.BeginReleaseShutdown(ctx)
		}()
	}
	for _, call := range toWait {
		<-call.done
	}
}

func (r *RedisSortedSetFlow) finishGateReleaseShutdown() {
	r.undeliveredMu.Lock()
	r.shutdownCompleted = true
	r.shutdownGateCalls = nil
	r.undeliveredMu.Unlock()
}

func (r *RedisSortedSetFlow) beginGateReleaseShutdown(ctx context.Context) {
	var gates []pipeline.Gate
	r.queueMu.RLock()
	if r.gate != nil {
		gates = append(gates, r.gate)
	}
	for _, qr := range r.queues {
		if qr != nil && qr.data.gate != nil {
			gates = append(gates, qr.data.gate)
		}
	}
	for _, pg := range r.poolGates {
		if pg != nil {
			gates = append(gates, pg)
		}
	}
	r.queueMu.RUnlock()

	r.undeliveredMu.Lock()
	r.shutdownReleaseCtx = ctx
	for _, gs := range r.inFlightReleaseGates {
		gates = append(gates, gs...)
	}
	r.undeliveredMu.Unlock()

	r.activeReleases.Range(func(_, v any) bool {
		if entry, ok := v.(activeReleaseEntry); ok {
			gates = append(gates, entry.gates...)
		}
		return true
	})

	r.notifyReleaseShutdownGates(ctx, gates)
}

func (r *RedisSortedSetFlow) shutdownUndelivered(parentCtx context.Context, budget time.Duration) <-chan struct{} {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	var claimWorkersDone chan struct{}
	r.undeliveredShutdownOnce.Do(func() {
		if budget <= 0 {
			budget = r.undeliveredCleanupTimeout()
		}

		r.undeliveredMu.Lock()
		r.undeliveredClosed = true
		started := r.undeliveredStarted
		stop := r.undeliveredStop
		cancel := r.undeliveredCancel
		r.undeliveredMu.Unlock()

		if started {
			close(stop)
		}

		hasRecovery := r.shutdownOpsClient.Load() != nil
		if started && hasRecovery {
			claimWorkersDone = make(chan struct{})
			go func() {
				defer close(claimWorkersDone)
				r.claimWg.Wait()
			}()
		}

		// Drain and sweep the claim lane independently so an in-flight slow
		// slot release never delays or expires deliveryClaims recovery.
		var doneWg sync.WaitGroup
		doneWg.Add(2)
		go func() {
			defer doneWg.Done()
			var claimSweepCtx context.Context
			var claimSweepCancel context.CancelFunc
			if hasRecovery {
				if started {
					waitCap := max(min(budget/4, 50*time.Millisecond), time.Millisecond)
					timer := time.NewTimer(waitCap)
					select {
					case <-claimWorkersDone:
					case <-timer.C:
						r.claimWorkerAbort.Store(true)
						cancel()
					}
					timer.Stop()
					cancel()
				}
				claimSweepCtx, claimSweepCancel = context.WithTimeout(parentCtx, budget)
				defer claimSweepCancel()
			} else {
				claimSweepCtx, claimSweepCancel = context.WithTimeout(parentCtx, budget)
				defer claimSweepCancel()
				if started {
					stopCancel := context.AfterFunc(claimSweepCtx, cancel)
					r.claimWg.Wait()
					stopCancel()
					cancel()
				}
			}
			sweepRecs := make(map[uint64]*deliveryClaimRecord)
			var sweepItems []undeliveredItem
			r.deliveryClaims.Range(func(k, v any) bool {
				tok, ok := k.(uint64)
				if !ok {
					return true
				}
				rec, _ := v.(*deliveryClaimRecord)
				if rec == nil || rec.queueName == "" || rec.token == "" {
					r.deliveryClaims.CompareAndDelete(tok, v)
					return true
				}
				actual, loaded := r.inFlightDeliveryClaims.LoadOrStore(tok, rec)
				if !loaded {
					if !r.deliveryClaims.CompareAndDelete(tok, v) {
						r.inFlightDeliveryClaims.CompareAndDelete(tok, rec)
						return true
					}
				} else {
					r.deliveryClaims.CompareAndDelete(tok, v)
					if existing, ok := actual.(*deliveryClaimRecord); ok && existing != nil {
						rec = existing
					}
				}
				sweepRecs[tok] = rec
				sweepItems = append(sweepItems, undeliveredItem{deliveryToken: tok, queueID: rec.queueID})
				return true
			})
			r.inFlightDeliveryClaims.Range(func(k, v any) bool {
				tok, ok := k.(uint64)
				if !ok {
					return true
				}
				if _, dup := sweepRecs[tok]; dup {
					return true
				}
				if rec, ok := v.(*deliveryClaimRecord); ok && rec != nil {
					sweepRecs[tok] = rec
					sweepItems = append(sweepItems, undeliveredItem{deliveryToken: tok, queueID: rec.queueID})
				}
				return true
			})
			if len(sweepItems) > 0 {
				runBoundedBatch(sweepItems, func(item undeliveredItem) {
					r.settleClaimRecord(claimSweepCtx, item.deliveryToken, sweepRecs[item.deliveryToken])
				})
			}
		}()
		go func() {
			defer doneWg.Done()
			if started {
				r.releaseWg.Wait()
			}
			var remReleases []undeliveredItem
			r.activeReleases.Range(func(k, _ any) bool {
				if tok, ok := k.(uint64); ok {
					remReleases = append(remReleases, undeliveredItem{deliveryToken: tok})
				}
				return true
			})
			if len(remReleases) > 0 {
				r.processUndeliveredReleaseBatch(remReleases)
			}
		}()
		doneWg.Wait()
	})
	return claimWorkersDone
}

// fetchPayloads attaches each request's referenced payload with one MGET and
// returns, per request, why its payload is unavailable ("" when ready).
func (r *RedisSortedSetFlow) fetchPayloads(ctx context.Context, claimed []claimedRequest) ([]string, error) {
	refs := make([]string, len(claimed))
	for i, c := range claimed {
		refs[i] = c.ir.PayloadRef
	}
	values, err := r.readPayloads(ctx, refs)
	if err != nil {
		return nil, fmt.Errorf("fetch %d request payloads: %w", len(refs), err)
	}
	errs := make([]string, len(claimed))
	for i, v := range values {
		payload, found := v.(string)
		if !found {
			errs[i] = "request payload is missing"
			continue
		}
		if err := api.AttachPayload(claimed[i].ir, json.RawMessage(payload)); err != nil {
			errs[i] = "request payload could not be attached"
		}
	}
	return errs, nil
}

// readPayloads returns one value per ref, nil where the key is missing. One
// MGET in standalone mode; in cluster mode the per-request keys span slots,
// so a pipeline of GETs reaches each owning node in one round trip instead.
func (r *RedisSortedSetFlow) readPayloads(ctx context.Context, refs []string) ([]any, error) {
	if !r.clusterKeys {
		return r.rdb.MGet(ctx, refs...).Result()
	}
	pipe := r.rdb.Pipeline()
	cmds := make([]*redis.StringCmd, len(refs))
	for i, ref := range refs {
		cmds[i] = pipe.Get(ctx, ref)
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	values := make([]any, len(refs))
	for i, cmd := range cmds {
		if v, err := cmd.Result(); err == nil {
			values[i] = v
		} else if !errors.Is(err, redis.Nil) {
			return nil, err
		}
	}
	return values, nil
}

func encodeRequest(ir *api.InternalRequest) ([]byte, error) {
	if ir.PayloadRef == "" {
		return json.Marshal(ir)
	}
	envelope, _, err := api.SplitPayload(ir)
	return envelope, err
}

func (r *RedisSortedSetFlow) parseMessage(member string, logger logr.Logger) (*api.InternalRequest, float64, bool) {
	var ir api.InternalRequest
	if err := json.Unmarshal([]byte(member), &ir); err != nil {
		logger.V(logutil.DEFAULT).Error(err, "Failed to unmarshal message")
		return nil, 0, false
	}
	if ir.PublicRequest == nil {
		logger.V(logutil.DEFAULT).Error(nil, "Missing specific request in message", "member", member)
		return nil, 0, false
	}
	deadline := ir.PublicRequest.ReqDeadline()
	if deadline <= 0 {
		logger.V(logutil.DEFAULT).Error(nil, "Invalid deadline", "id", ir.PublicRequest.ReqID())
		return &ir, 0, false
	}

	return &ir, float64(deadline), true
}

// Re-queues failed messages with exponential backoff
func (r *RedisSortedSetFlow) retryWorker(ctx context.Context) {
	processMsg := func(processCtx context.Context, msg pipeline.RetryMessage) {
		batch := drainBatch(msg, r.retryChannel, maxBatchSize)
		// #311: a retried request returns to the queue and is re-gated (and thus
		// re-reserved) on its next dispatch, so its current gate reservation must
		// be released here — otherwise inFlight ratchets up on every retry until
		// Budget() reaches 0 and the queue stops dispatching entirely. Release
		// BEFORE re-enqueue: a re-dispatch can only occur after flushRetryBatch's
		// ZAdd, so releasing first prevents the reservation from being overwritten
		// and orphaned.
		wokeQueues := make(map[string]struct{})
		for _, m := range batch {
			if m.InternalRequest == nil || m.PublicRequest == nil || m.DeliveryToken == 0 {
				continue
			}
			r.deliveryClaims.Delete(m.DeliveryToken)
			r.inFlightDeliveryClaims.Delete(m.DeliveryToken)
			if val, ok := r.activeReleases.LoadAndDelete(m.DeliveryToken); ok {
				if r.runReleaseEntry(m.DeliveryToken, val) {
					wokeQueues[m.QueueID] = struct{}{}
				}
			}
		}
		r.flushRetryBatch(processCtx, batch)
		for qid := range wokeQueues {
			r.wakePoolByQueueID(qid)
		}
	}

	for {
		select {
		case <-ctx.Done():
			for {
				select {
				case msg := <-r.retryChannel:
					processMsg(context.Background(), msg)
				default:
					return
				}
			}
		case msg := <-r.retryChannel:
			processMsg(ctx, msg)
		}
	}
}

func (r *RedisSortedSetFlow) flushRetryBatch(ctx context.Context, batch []pipeline.RetryMessage) {
	if len(batch) == 0 {
		return
	}

	logger := log.FromContext(ctx)
	type retryEntry struct {
		claimID string
		h       *claimHandle
		keys    claimKeys
		value   redis.Z
	}

	// Only the claim's owner parks a retry. Without a handle, or when the owner
	// check in Redis fails, another worker or the reclaimer has the request, and
	// a parked retry would dispatch it again.
	var sameSlot, crossSlot []retryEntry
	for _, msg := range batch {
		if msg.InternalRequest == nil {
			logger.V(logutil.DEFAULT).Error(nil, "Retry message missing its request")
			continue
		}
		// Clear undelivered tracking here as well so direct callers (such as
		// tests bypassing retryWorker) never have shutdownUndelivered return a
		// claim that has already been handled for retry (even if unowned or dropped).
		if msg.DeliveryToken != 0 {
			r.deliveryClaims.Delete(msg.DeliveryToken)
			r.inFlightDeliveryClaims.Delete(msg.DeliveryToken)
		}
		if msg.PublicRequest == nil {
			logger.V(logutil.DEFAULT).Error(nil, "Retry message missing its request")
			continue
		}
		requestID := msg.PublicRequest.ReqID()
		claimID := claimKey(requestID, msg.RequestToken)
		v, _ := r.claimTokens.Load(claimID)
		h, _ := v.(*claimHandle)
		if h == nil || h.token == "" {
			logger.V(logutil.DEFAULT).Info("Retry dropped: no claim held for the request", "id", requestID)
			continue
		}
		// Preserve the origin queue in the envelope so the retry mover can
		// re-enter the message into the right queue once it is due.
		if msg.RequestQueueName == "" {
			msg.RequestQueueName = r.fallbackRequestQueue()
		}
		bytes, err := encodeRequest(msg.InternalRequest)
		if err != nil {
			logger.V(logutil.DEFAULT).Error(err, "Failed to marshal retry")
			continue
		}

		// Score is the retry-due time. The retry queue is drained by the
		// retry mover strictly at or after this time, so the backoff is
		// enforced. Retries must NOT be ZADDed into the request queue
		// directly: there the score means deadline and a peek would pick a
		// future-scored retry immediately (and ahead of all fresh traffic,
		// since now+backoff sorts below any realistic deadline).
		retryScore := float64(time.Now().Unix()) + msg.BackoffDurationSeconds
		entry := retryEntry{
			claimID: claimID,
			h:       h,
			keys:    newClaimKeys(h.queue, r.clusterKeys),
			value:   redis.Z{Score: retryScore, Member: string(bytes)},
		}
		// Marked before the retry copy exists, so a later claim of that copy
		// starts unmarked; a retry that is not parked deletes the handle.
		h.retryMember = string(bytes)
		if !r.clusterKeys || sameHashSlot(entry.keys.owners, r.retryQueue()) {
			sameSlot = append(sameSlot, entry)
		} else {
			crossSlot = append(crossSlot, entry)
		}
	}

	numParked := 0
	settle := func(entry retryEntry, res int, err error) {
		switch {
		case err != nil:
			// Without its handle the lease lapses and the reclaimer redelivers
			// the request instead of it being orphaned forever.
			logger.V(logutil.DEFAULT).Error(err, "Failed to park retry, claim released for redelivery", "id", entry.h.requestID)
		case res != 1:
			logger.V(logutil.DEFAULT).Info("Retry dropped: claim is owned by another worker (-1) or gone (0)", "id", entry.h.requestID, "result", res)
		default:
			numParked++
			return
		}
		r.claimTokens.CompareAndDelete(entry.claimID, entry.h)
	}

	if len(sameSlot) > 0 {
		cmds := make([]*redis.Cmd, len(sameSlot))
		_ = retryRedisOp(ctx, func(ctx context.Context) error {
			pipe := r.opsClient().Pipeline()
			for i, entry := range sameSlot {
				// EVAL, not EVALSHA: a pipelined script cannot fall back on NOSCRIPT.
				cmds[i] = parkRetryScript.Eval(ctx, pipe, []string{
					entry.keys.claimed, entry.keys.owners, entry.keys.idx, r.retryQueue(),
				}, entry.claimID, entry.h.token, r.claimExpiry(entry.h.deadline), entry.value.Score, entry.value.Member)
			}
			if _, err := pipe.Exec(ctx); err != nil {
				return fmt.Errorf("park %d retries: %w", len(sameSlot), err)
			}
			return nil
		})
		for i, entry := range sameSlot {
			res, err := cmds[i].Int()
			settle(entry, res, err)
		}
	}

	// No script may touch keys of two slots, so here each claim is renewed right
	// before its retry is parked, and again before every new attempt.
	next := 0
	err := retryRedisOp(ctx, func(ctx context.Context) error {
		for ; next < len(crossSlot); next++ {
			entry := crossSlot[next]
			res, err := r.renewClaim(ctx, entry.h.queue, entry.h.requestID, entry.h.requestToken, entry.h.deadline, entry.h.token)
			if err != nil {
				return err
			}
			if res == 1 {
				if err := r.opsClient().ZAdd(ctx, r.retryQueue(), entry.value).Err(); err != nil {
					return fmt.Errorf("park retry of %q: %w", entry.h.requestID, err)
				}
			}
			settle(entry, res, nil)
		}
		return nil
	})
	for _, entry := range crossSlot[next:] {
		settle(entry, 0, err)
	}
	logger.V(logutil.DEBUG).Info("Pushed retry batch", "batchSize", len(batch), "parked", numParked)
}

// Pushes results to Redis list (FIFO)
// Routes results to the queue specified in request metadata, or default queue if not specified.
// Batches multiple results into a single Redis pipeline call to reduce round-trips.
func (r *RedisSortedSetFlow) resultWorker(ctx context.Context) {
	processMsg := func(flushCtx context.Context, msg api.ResultMessage) {
		batch := drainBatch(msg, r.resultChannel, maxBatchSize)
		wokeQueues := make(map[string]struct{})
		for _, m := range batch {
			if m.Routing.DeliveryToken == 0 {
				continue
			}
			r.deliveryClaims.Delete(m.Routing.DeliveryToken)
			r.inFlightDeliveryClaims.Delete(m.Routing.DeliveryToken)
			if val, ok := r.activeReleases.LoadAndDelete(m.Routing.DeliveryToken); ok {
				if r.runReleaseEntry(m.Routing.DeliveryToken, val) {
					wokeQueues[m.Routing.QueueID] = struct{}{}
				}
			}
		}
		for qid := range wokeQueues {
			r.wakePoolByQueueID(qid)
		}
		r.flushResultBatch(flushCtx, batch)
	}

	for {
		select {
		case <-ctx.Done():
			for {
				select {
				case msg := <-r.resultChannel:
					processMsg(context.Background(), msg)
				default:
					return
				}
			}
		case msg := <-r.resultChannel:
			processMsg(ctx, msg)
		}
	}
}

func (r *RedisSortedSetFlow) flushResultBatch(ctx context.Context, batch []api.ResultMessage) {
	logger := log.FromContext(ctx)
	defaultQueue := r.defaultResultQueueName
	// Phase 1: publish and ack every result first so slow or stalled post-ack
	// generation cleanups cannot delay remaining acknowledgments in the batch.
	acked := make([]api.ResultMessage, 0, len(batch))
	for _, result := range batch {
		if result.Routing.DeliveryToken != 0 {
			r.deliveryClaims.Delete(result.Routing.DeliveryToken)
			r.inFlightDeliveryClaims.Delete(result.Routing.DeliveryToken)
		}
		resultQueue := defaultQueue
		var resultTTL int64
		if result.Routing.ResultRoutingResolved {
			if result.Routing.ResultQueueName != "" {
				resultQueue = result.Routing.ResultQueueName
			}
			resultTTL = result.Routing.ResultTTLSeconds
		} else if cfg, hasCfg := r.queueConfigOf(result.Routing.QueueID); hasCfg {
			if cfg.ResultQueueName != "" {
				resultQueue = cfg.ResultQueueName
			} else if result.Routing.ResultQueueName != "" {
				resultQueue = result.Routing.ResultQueueName
			}
			resultTTL = cfg.ResultTTLSeconds
		} else if result.Routing.ResultQueueName != "" {
			resultQueue = result.Routing.ResultQueueName
		}
		listTTL := time.Duration(0)
		if resultTTL > 0 {
			listTTL = time.Duration(resultTTL) * time.Second
		}
		// The claim bookkeeping lives under the request's ORIGIN queue, which
		// need not be the result destination above.
		claimQueue := result.Routing.RequestQueueName
		if claimQueue == "" {
			if cfg, hasCfg := r.queueConfigOf(result.Routing.QueueID); hasCfg {
				claimQueue = cfg.QueueName
			}
		}
		if claimQueue == "" {
			claimQueue = resultQueue
		}

		// Ack atomically pushes the record and drops this instance's claim
		// only if it still owns the lease; stale owners are fenced.
		var ok bool
		err := retryRedisOp(ctx, func(ctx context.Context) error {
			var aerr error
			ok, aerr = r.ackResult(ctx, claimQueue, resultQueue, result.ID, result.Routing.RequestToken, result.Routing.PayloadRef, r.marshalResult(result), listTTL)
			return aerr
		})
		if err != nil {
			// Redis down after retries — drop handle so lease expires and
			// request is redelivered, instead of heartbeating forever.
			r.claimTokens.Delete(claimKey(result.ID, result.Routing.RequestToken))
			logger.V(logutil.DEFAULT).Error(err, "Failed to flush result, claim released for redelivery", "id", result.ID)
			continue
		}
		if !ok {
			continue
		}
		acked = append(acked, result)
	}

	// Phase 2: clean up per-generation state for acked results. During
	// isolated shutdown, share one absolute deadline across the whole batch
	// (capped to leave reserve for parked-claim cleanup) and run concurrently.
	if len(acked) > 0 {
		if r.shutdownOpsClient.Load() != nil {
			r.cleanupAckedBatchDuringShutdown(logger, acked)
		} else {
			for i, result := range acked {
				if err := r.cleanupResultStateAfterAck(ctx, result); err != nil {
					logger.V(logutil.DEFAULT).Error(err, "Failed to cleanup request state after result flush", "id", result.ID)
				}
				if i+1 < len(acked) && r.shutdownOpsClient.Load() != nil {
					r.cleanupAckedBatchDuringShutdown(logger, acked[i+1:])
					break
				}
			}
		}
	}
	logger.V(logutil.DEBUG).Info("Pushed result batch", "batchSize", len(acked))
}

func (r *RedisSortedSetFlow) postAckCleanupDeadline(now time.Time) time.Time {
	deadline := now.Add(shutdownPostAckCleanupTimeout)
	if outerNano := r.shutdownOuterDeadline.Load(); outerNano > 0 {
		reserveCap := time.Unix(0, outerNano).Add(-minPostAckParkedReserve)
		if reserveCap.Before(deadline) {
			deadline = reserveCap
		}
	}
	return deadline
}

func (r *RedisSortedSetFlow) cleanupAckedBatchDuringShutdown(logger logr.Logger, acked []api.ResultMessage) {
	deadline := r.postAckCleanupDeadline(time.Now())
	if !time.Now().Before(deadline) {
		logger.V(logutil.DEFAULT).Info("Skipping post-ack cleanup during shutdown to preserve parked-claim reserve", "batchSize", len(acked))
		return
	}
	cleanupCtx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()

	runOne := func(result api.ResultMessage) {
		if cleanupCtx.Err() != nil {
			return
		}
		if err := r.cleanupRequestState(cleanupCtx, result); err != nil {
			logger.V(logutil.DEFAULT).Error(err, "Failed to cleanup request state after result flush", "id", result.ID)
		}
	}
	workers := min(len(acked), undeliveredWorkers)
	if workers == 1 {
		for _, result := range acked {
			runOne(result)
		}
		return
	}
	var idx atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				if cleanupCtx.Err() != nil {
					return
				}
				i := int(idx.Add(1) - 1)
				if i >= len(acked) {
					return
				}
				runOne(acked[i])
			}
		}()
	}
	wg.Wait()
}

func (r *RedisSortedSetFlow) cleanupResultStateAfterAck(ctx context.Context, result api.ResultMessage) error {
	runBounded := func() error {
		deadline := r.postAckCleanupDeadline(time.Now())
		if !time.Now().Before(deadline) {
			return context.DeadlineExceeded
		}
		cleanupCtx, cancel := context.WithDeadline(context.Background(), deadline)
		defer cancel()
		return r.cleanupRequestState(cleanupCtx, result)
	}
	if ctx.Err() != nil && r.shutdownOpsClient.Load() != nil {
		return runBounded()
	}
	err := r.cleanupRequestState(ctx, result)
	if err != nil && errors.Is(err, context.Canceled) && ctx.Err() != nil && r.shutdownOpsClient.Load() != nil {
		return runBounded()
	}
	return err
}

func (r *RedisSortedSetFlow) cleanupRequestState(ctx context.Context, result api.ResultMessage) error {
	return r.cleanupRequestStateByIDAndToken(ctx, result.ID, result.Routing.RequestToken)
}

func (r *RedisSortedSetFlow) cleanupRequestStateByIDAndToken(ctx context.Context, requestID, requestToken string) error {
	if requestID == "" || requestToken == "" {
		return nil
	}
	for _, key := range []string{api.RequestActiveTokenKey(requestID), api.RequestCancellationKey(requestID)} {
		if err := deleteIfTokenScript.Run(ctx, r.opsClient(), []string{key}, requestToken).Err(); err != nil {
			return err
		}
	}
	// The generation is finished: drop its token from the ID's generation sets,
	// so a reused ID's history does not grow with every submission.
	pipe := r.opsClient().Pipeline()
	pipe.SRem(ctx, api.RequestGenerationsKey(requestID), requestToken)
	pipe.SRem(ctx, api.RequestCancelledGenerationsKey(requestID), requestToken)
	_, err := pipe.Exec(ctx)
	return err
}

func (r *RedisSortedSetFlow) marshalResult(msg api.ResultMessage) string {
	if bytes, err := marshalInternalResult(msg); err == nil {
		return string(bytes)
	}
	fallback := map[string]string{"id": msg.ID, "payload": `{"error":"marshal failed"}`}
	fallbackBytes, _ := json.Marshal(fallback)
	return string(fallbackBytes)
}

// retryQueue returns the retry queue name, defaulting for flows constructed
// directly (tests) without ApplyDefaults.
func (r *RedisSortedSetFlow) retryQueue() string {
	if r.retryQueueName == "" {
		return "retry-sortedset"
	}
	return r.retryQueueName
}

// retryMover re-enters due retries into their request queues. Retries wait in
// the retry queue scored by retry-due time; once due, they return to their
// origin queue with the message's original deadline as the score, restoring
// earliest-deadline-first ordering among fresh traffic.
func (r *RedisSortedSetFlow) retryMover(ctx context.Context) {
	logger := log.FromContext(ctx)
	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			now := float64(time.Now().Unix())
			members, err := r.rdb.ZRangeArgs(ctx, redis.ZRangeArgs{
				Key: r.retryQueue(), ByScore: true,
				Start: "-inf", Stop: fmt.Sprintf("%f", now),
				Count: int64(r.batchSize), Offset: 0,
			}).Result()
			if err != nil {
				logger.V(logutil.DEFAULT).Error(err, "Failed to read due retries", "queue", r.retryQueue())
				continue
			}
			if len(members) == 0 {
				continue
			}
			for _, member := range members {
				// ZRem guards against double-move: only the remover that wins
				// the removal re-enters the message.
				removed, err := r.rdb.ZRem(ctx, r.retryQueue(), member).Result()
				if err != nil || removed == 0 {
					continue
				}
				var ir api.InternalRequest
				if err := json.Unmarshal([]byte(member), &ir); err != nil || ir.PublicRequest == nil {
					logger.V(logutil.DEFAULT).Error(err, "Failed to parse due retry, dropping", "member", member[:min(len(member), 120)])
					continue
				}
				queueName := ir.RequestQueueName
				if queueName == "" {
					queueName = r.fallbackRequestQueue()
				}
				// The member is now in neither sorted set. retryRedisOp goes on
				// with an uncancelled context once StopConsuming cancels ctx, so
				// the move is finished or rolled back: Shutdown drops the claims
				// of parked retries, which would leave no other copy.
				if err := retryRedisOp(ctx, func(ctx context.Context) error {
					return r.rdb.ZAdd(ctx, queueName, redis.Z{
						Score:  ir.QueueScore(),
						Member: member,
					}).Err()
				}); err != nil {
					logger.V(logutil.DEFAULT).Error(err, "Failed to re-enter due retry", "queue", queueName)
					// Put it back in the retry queue so it is not lost.
					_ = retryRedisOp(ctx, func(ctx context.Context) error {
						return r.rdb.ZAdd(ctx, r.retryQueue(), redis.Z{Score: now, Member: member}).Err()
					})
				}
			}
		}
	}
}
