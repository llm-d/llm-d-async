package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/internal/feedback"
	"github.com/llm-d/llm-d-async/internal/health"
	"github.com/llm-d/llm-d-async/internal/logging"
	uotel "github.com/llm-d/llm-d-async/internal/otel"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/async/inference/flowcontrol"
	"github.com/llm-d/llm-d-async/pkg/async/mergepolicy"
	"github.com/llm-d/llm-d-async/pkg/asyncworker"
	"github.com/llm-d/llm-d-async/pkg/asyncworker/transform"
	"github.com/llm-d/llm-d-async/pkg/deadlinescaling"
	"github.com/llm-d/llm-d-async/pkg/metrics"
	"github.com/llm-d/llm-d-async/pkg/plugins"
	"github.com/llm-d/llm-d-async/pkg/pubsub"
	"github.com/llm-d/llm-d-async/pkg/redis"
	"github.com/llm-d/llm-d-async/pkg/sqlflow"
	"github.com/llm-d/llm-d-async/pkg/version"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/spf13/pflag"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

type Runner struct {
	opts *Options
}

func NewRunner(opts *Options) *Runner {
	return &Runner{opts: opts}
}

func (r *Runner) Run(ctx context.Context) (err error) {
	opts := r.opts

	if opts.Observability.OTelJSONLogs {
		logging.UseOTelJSON(opts.LoggingOptions(), uotel.ServiceName())
	}
	logging.InitLogging(opts.LoggingOptions(), opts.Observability.Verbosity)
	defer logging.Sync() //nolint:errcheck

	setupLog := ctrl.Log.WithName("setup")
	setupLog.Info("Logger initialized")

	baseCtx := logr.NewContext(context.Background(), setupLog)

	var (
		healthServer   *health.Server
		gateFactory    *flowcontrol.GateFactory
		tracerShutdown func(ctx context.Context) error
	)
	defer func() {
		if err != nil {
			setupLog.Error(err, "Runner failed")
		}
		shutdownCtx, cancel := context.WithTimeout(baseCtx, 5*time.Second)
		defer cancel()
		if healthServer != nil {
			if err := healthServer.Shutdown(shutdownCtx); err != nil {
				setupLog.Error(err, "Health server shutdown error")
			}
		}
		if gateFactory != nil {
			if err := gateFactory.Close(); err != nil {
				setupLog.Error(err, "Failed to close gate factory")
			}
		}
		if tracerShutdown != nil {
			if err := tracerShutdown(shutdownCtx); err != nil {
				setupLog.Error(err, "Failed to shutdown tracer")
			}
		}
	}()

	tracerShutdown, err = initTracer(baseCtx)
	if err != nil {
		return err
	}

	setupLog.Info("Async Processor starting", "version", version.Version, "commit", version.Commit, "buildDate", version.BuildDate)

	printAllFlags(setupLog)
	opts.warnDeprecatedFlags(setupLog)
	opts.warnDeprecatedTransport(setupLog)

	poolsMap, totalConcurrency, err := loadWorkerPools(opts.Worker, setupLog)
	if err != nil {
		return err
	}

	gateFactory, err = newGateFactory(opts.Prometheus, setupLog)
	if err != nil {
		return err
	}

	policy, err := loadRequestMergePolicy(opts.mergePolicyConfigFile(), ctx)
	if err != nil {
		return err
	}

	flow, sortedSetConfig, err := loadFlow(baseCtx, opts, gateFactory, poolsMap)
	if err != nil {
		return err
	}
	reconfigurer, dynamicPolicy, watchEnabled, err := validateQueuesConfigWatch(opts, flow, policy)
	if err != nil {
		return err
	}

	metrics.Register(metrics.GetAsyncProcessorCollectors(flow.Characteristics().SupportsMessageLatency)...)

	healthServer, err = initHealthServer(flow, opts.Server, setupLog)
	if err != nil {
		return err
	}

	if err = startMetricsServer(ctx, opts.Server); err != nil {
		return err
	}

	inferenceClient, err := initInferenceClient(opts.TLS, totalConcurrency, opts.Worker)
	if err != nil {
		return err
	}

	transforms, err := loadTransforms(ctx, opts.TransformConfigFile, setupLog)
	if err != nil {
		return err
	}

	drainCtx, drainCancel := context.WithCancel(baseCtx)
	defer drainCancel()
	if provider, ok := flow.(pipeline.CancellationCheckerProvider); ok {
		drainCtx = asyncworker.WithCancellationChecker(drainCtx, provider.CancellationChecker())
	}

	dispatch := policy.MergeRequestChannels(flow.RequestChannels(), poolsMap)

	poolGates := make(map[string]pipeline.Gate)
	defer func() {
		for _, gate := range poolGates {
			metrics.RetireGateMetrics(gate)
		}
	}()
	for poolID, pool := range poolsMap {
		if pool.GateType != "" {
			gate, err := gateFactory.CreateGate(pipeline.GateConfig{
				GateType:   pool.GateType,
				GateParams: pool.GateParams,
				// A pool gate covers every queue merged into the pool, so it has
				// no single queue to name; pool_name alone identifies it.
				Owner:       pipeline.GateOwner{WorkerPoolID: poolID},
				PoolWorkers: pool.Workers,
			})
			if err != nil {
				return fmt.Errorf("failed to create pool gate for pool %q (type %q): %w", poolID, pool.GateType, err)
			}
			poolGates[poolID] = gate
			metrics.InitGateDecisions("", "", poolID)
			setupLog.Info("Created pool gate", "poolID", poolID, "gateType", pool.GateType, "gateParams", pool.GateParams)
		}
	}
	workerPoolGates := make(map[string]pipeline.Gate, len(poolGates))
	preClaimConsumer, _ := flow.(preClaimPoolGateConsumer)
	for poolID, gate := range poolGates {
		if rf, ok := gate.(*flowcontrol.ResponseFeedbackGate); ok && preClaimConsumer != nil && preClaimConsumer.RegisterPreClaimPoolGate(poolID, rf) {
			workerPoolGates[poolID] = observeOnlyGate{obs: rf, isPaused: rf.IsPaused}
			setupLog.Info("Registered pre-claim pool gate with transport", "poolID", poolID)
		} else {
			workerPoolGates[poolID] = gate
		}
	}

	var wg sync.WaitGroup
	for poolID, mergedChan := range dispatch.Channels {
		pool := poolsMap[poolID]
		workersCount := pool.Workers
		poolGate := workerPoolGates[poolID]

		setupLog.Info("Spawning workers for pool", "poolID", poolID, "workers", workersCount, "hasGate", poolGate != nil)
		for w := 1; w <= workersCount; w++ {
			wg.Add(1)
			go func(mergedChan chan pipeline.EmbelishedRequestMessage, poolGate pipeline.Gate) {
				defer wg.Done()
				asyncworker.WorkerWithGateTimeout(ctx, drainCtx, flow.Characteristics(), inferenceClient, mergedChan, flow.RetryChannel(), flow.ResultChannel(), opts.Worker.RequestTimeout, opts.Worker.GateWaitTimeout, transforms, poolGate)
			}(mergedChan, poolGate)
		}
	}

	flow.Start(ctx)
	healthServer.SetReady()

	var queuesReloadDone <-chan struct{}
	if watchEnabled {
		queuesReloadDone = startQueuesConfigReload(ctx, opts.Transport.ConfigFile,
			opts.Transport.ConfigWatchInterval, sortedSetConfig,
			reconfigurer, dynamicPolicy, poolsMap, setupLog)
	}

	poolScaling := poolDeadlineScaling(opts, flow, poolsMap, setupLog)
	if reporter, ok := flow.(pipeline.BacklogReporter); ok && opts.Transport.BacklogPollInterval > 0 {
		go pollBacklog(ctx, reporter, opts.Transport.BacklogPollInterval, poolScaling)
	} else if !ok {
		setupLog.Info("Selected flow does not support broker backlog metrics", "transport", opts.effectiveTransportType())
	}

	<-ctx.Done()
	healthServer.SetNotReady()
	setupLog.Info("Signal received, stopping message consumption")
	flow.StopConsuming()
	if queuesReloadDone != nil {
		<-queuesReloadDone
	}

	setupLog.Info("Draining in-flight requests", "timeout", opts.Worker.DrainTimeout)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		setupLog.Info("All workers drained successfully")
	case <-time.After(opts.Worker.DrainTimeout):
		setupLog.Info("Drain timeout reached, cancelling in-flight requests")
		drainCancel()
		wg.Wait()
	}

	flow.Shutdown()

	return nil
}

func initTracer(baseCtx context.Context) (func(context.Context) error, error) {
	shutdown, err := uotel.InitTracer(baseCtx)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize OpenTelemetry tracer: %w", err)
	}
	return shutdown, nil
}

func loadWorkerPools(workerConfig WorkerConfig, setupLog logr.Logger) (poolsMap map[string]pipeline.WorkerPoolConfig, totalConcurrency int, err error) {
	var pools []pipeline.WorkerPoolConfig
	if workerConfig.PoolConfigFile != "" {
		pools, err = pipeline.LoadWorkerPools(workerConfig.PoolConfigFile)
		if err != nil {
			return nil, -1, err
		}
		setupLog.Info("Loaded named pools config", "count", len(pools))
	} else {
		pools = []pipeline.WorkerPoolConfig{{
			ID:      "default",
			Workers: workerConfig.Concurrency,
		}}
		setupLog.Info("No queue/pool configs set. Created default pool", "workers", workerConfig.Concurrency)
	}

	poolsMap = make(map[string]pipeline.WorkerPoolConfig)
	for _, p := range pools {
		if p.DeadlineScaling != nil {
			if err := deadlinescaling.Config(*p.DeadlineScaling).Validate(); err != nil {
				return nil, -1, fmt.Errorf("pool %q: %w", p.ID, err)
			}
		}
		if p.Workers <= 0 {
			p.Workers = workerConfig.Concurrency
		}
		poolsMap[p.ID] = p
		totalConcurrency += p.Workers
		metrics.SetPoolWorkerLimit(p.ID, float64(p.Workers))
	}
	return poolsMap, totalConcurrency, err

}

func loadRequestMergePolicy(configPath string, ctx context.Context) (pipeline.RequestMergePolicy, error) {
	var spec mergepolicy.MergePolicySpec
	if configPath != "" {
		var err error
		spec, err = mergepolicy.LoadMergePolicyConfig(configPath)
		if err != nil {
			return nil, err
		}
	} else {
		spec = mergepolicy.MergePolicySpec{
			Type: "random-robin",
		}
	}

	factory, ok := plugins.Lookup(spec.Type)
	if !ok {
		return nil, fmt.Errorf("unknown request merge policy type: %s", spec.Type)
	}

	plugin, err := factory("default", spec.Parameters, plugins.NewHandle(ctx))
	if err != nil {
		return nil, fmt.Errorf("failed to create request merge policy %q: %w", spec.Type, err)
	}

	policy, ok := plugin.(pipeline.RequestMergePolicy)
	if !ok {
		return nil, fmt.Errorf("plugin type %q does not implement RequestMergePolicy", spec.Type)
	}

	return policy, nil
}

func loadFlow(ctx context.Context, opts *Options, gateFactory *flowcontrol.GateFactory, poolsMap map[string]pipeline.WorkerPoolConfig) (pipeline.Flow, *redis.SortedSetConfig, error) {
	workerPools := make([]pipeline.WorkerPoolConfig, 0, len(poolsMap))
	for _, p := range poolsMap {
		workerPools = append(workerPools, p)
	}

	transportType, configBytes, err := opts.resolveTransport()
	if err != nil {
		return nil, nil, err
	}
	tlsMinVersion, err := parseTLSMinVersion(opts.TLS.MinVersion)
	if err != nil {
		return nil, nil, err
	}

	switch transportType {
	case "redis-pubsub":
		cfg, err := redis.LoadPubSubConfig(configBytes)
		if err != nil {
			return nil, nil, err
		}
		cfg.TLSMinVersion = tlsMinVersion
		flow, err := redis.NewRedisMQFlow(*cfg, workerPools)
		return flow, nil, err
	case "redis-sortedset":
		cfg, err := redis.LoadSortedSetConfig(configBytes)
		if err != nil {
			return nil, nil, err
		}
		cfg.TLSMinVersion = tlsMinVersion
		flow, err := redis.NewRedisSortedSetFlow(*cfg, workerPools, gateFactory)
		return flow, cfg, err
	case "sql":
		cfg, err := sqlflow.LoadConfig(configBytes)
		if err != nil {
			return nil, nil, err
		}
		cfg.TLSMinVersion = tlsMinVersion
		flow, err := sqlflow.New(ctx, *cfg, workerPools, gateFactory)
		return flow, nil, err
	case "gcp-pubsub":
		cfg, err := pubsub.LoadConfig(configBytes)
		if err != nil {
			return nil, nil, err
		}
		// The legacy plain gcp-pubsub alias never gated (see legacyUngatedPubSub);
		// pass a nil factory so a gate_type in a legacy topics file stays inert.
		if opts.legacyUngatedPubSub() {
			flow, err := pubsub.NewGCPPubSubMQFlow(*cfg, workerPools, nil)
			return flow, nil, err
		}
		flow, err := pubsub.NewGCPPubSubMQFlow(*cfg, workerPools, gateFactory)
		return flow, nil, err
	default:
		return nil, nil, fmt.Errorf("unknown transport: %s", transportType)
	}
}

func initHealthServer(impl pipeline.Flow, serverCfg ServerConfig, setupLog logr.Logger) (*health.Server, error) {
	var checker health.Checker
	if hc, ok := impl.(pipeline.HealthChecker); ok {
		checker = hc.HealthCheck
	}
	healthServer := health.NewServer(serverCfg.HealthPort, checker, setupLog.WithName("health"))
	healthLn, err := healthServer.ListenAndServe()
	if err != nil {
		return nil, fmt.Errorf("failed to bind health server: %w", err)
	}
	go func() {
		if err := healthServer.Serve(healthLn); err != nil {
			setupLog.Error(err, "Health server failed")
		}
	}()
	return healthServer, nil
}

func startMetricsServer(ctx context.Context, serverCfg ServerConfig) error {
	restConfig := ctrl.GetConfigOrDie()

	msrv, err := metricsserver.NewServer(metricsServerOptions(serverCfg), restConfig, http.DefaultClient)
	if err != nil {
		return fmt.Errorf("failed to create metrics server: %w", err)
	}
	go msrv.Start(ctx) //nolint:errcheck
	return nil
}

// metricsServerOptions configures the metrics server: serverCfg's port, and
// /metrics served with OpenMetrics, behind auth when it is on.
func metricsServerOptions(serverCfg ServerConfig) metricsserver.Options {
	opts := metricsserver.Options{
		BindAddress: fmt.Sprintf(":%d", serverCfg.MetricsPort),
		HandlerOpts: []func(*promhttp.HandlerOpts){
			func(o *promhttp.HandlerOpts) { o.EnableOpenMetrics = true },
		},
	}
	if serverCfg.MetricsEndpointAuth {
		opts.FilterProvider = filters.WithAuthenticationAndAuthorization
	}
	return opts
}

func initInferenceClient(tlsCfg TLSConfig, totalConcurrency int, worker WorkerConfig) (*asyncworker.HTTPInferenceClient, error) {
	tlsConfig, err := buildTLSConfig(tlsCfg)
	if err != nil {
		return nil, fmt.Errorf("failed to build TLS configuration: %w", err)
	}

	inferenceTransport := &http.Transport{
		MaxIdleConns:        totalConcurrency,
		MaxIdleConnsPerHost: totalConcurrency,
		IdleConnTimeout:     90 * time.Second,
		TLSClientConfig:     tlsConfig,
		ForceAttemptHTTP2:   true,
	}
	inferenceHTTPClient := &http.Client{Transport: otelhttp.NewTransport(inferenceTransport,
		otelhttp.WithSpanNameFormatter(func(_ string, _ *http.Request) string {
			return "http-request"
		}),
	)}
	return asyncworker.NewHTTPInferenceClient(inferenceHTTPClient,
		asyncworker.WithResultHeaderPrefixes(worker.ResultHeaderPrefixes...),
		asyncworker.WithMaxResponseBytes(worker.MaxResponseBytes),
	), nil
}

func loadTransforms(ctx context.Context, configFile string, setupLog logr.Logger) (*transform.Chain, error) {
	if configFile == "" {
		return nil, nil
	}
	cfg, err := transform.LoadConfig(configFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load transform configuration: %w", err)
	}
	chain, err := transform.BuildChainFromConfig(cfg, plugins.NewHandle(ctx))
	if err != nil {
		return nil, fmt.Errorf("failed to build transform chain: %w", err)
	}
	setupLog.Info("Loaded transform plugins", "request", chain.Len(), "response", chain.ResponseLen())
	return chain, nil
}

// newGateFactory builds the gate factory from the Prometheus options,
// including the CA and bearer token Prometheus gates authenticate with.
func newGateFactory(cfg PrometheusConfig, logger logr.Logger) (*flowcontrol.GateFactory, error) {
	transport, err := flowcontrol.NewPrometheusRoundTripper(cfg.CACertFile, cfg.BearerTokenFile)
	if err != nil {
		return nil, err
	}
	if cfg.CACertFile != "" && cfg.BearerTokenFile == "" && flowcontrol.IsGMPURL(cfg.URL) {
		// The explicit transport takes precedence over GMP's Application
		// Default Credentials, so this combination bypasses ADC but provides
		// no credentials of its own; queries will get HTTP 401 and the gates
		// will fall back instead of failing closed. This configuration can
		// never succeed, so fail closed at startup like the other GMP
		// misconfigurations.
		return nil, fmt.Errorf("prometheus-ca-cert alone does not authenticate to Google Managed " +
			"Prometheus; either omit both prometheus flags to let gates use " +
			"Application Default Credentials, or also set prometheus-bearer-token-file")
	}
	return flowcontrol.NewGateFactoryWithCacheTTL(cfg.URL, cfg.CacheTTL).
		WithPrometheusTransport(transport).
		WithLogger(logger), nil
}

func buildTLSConfig(cfg TLSConfig) (*tls.Config, error) {
	minVersion, err := parseTLSMinVersion(cfg.MinVersion)
	if err != nil {
		return nil, err
	}
	if cfg.CACert == "" && cfg.Cert == "" && cfg.Key == "" && !cfg.InsecureSkipVerify && minVersion == tls.VersionTLS12 {
		return nil, nil
	}

	if (cfg.Cert != "") != (cfg.Key != "") {
		return nil, fmt.Errorf("both --tls-cert and --tls-key must be provided together")
	}

	tlsConfig := &tls.Config{MinVersion: minVersion} //nolint:gosec

	if cfg.InsecureSkipVerify {
		// #nosec G402 -- explicitly requested by the server TLS setting
		tlsConfig.InsecureSkipVerify = true //nolint:gosec
	}

	if cfg.CACert != "" {
		caCert, err := os.ReadFile(cfg.CACert) // #nosec G304 -- path from trusted CLI flag
		if err != nil {
			return nil, fmt.Errorf("failed to read CA certificate file %s: %w", cfg.CACert, err)
		}
		caCertPool, err := x509.SystemCertPool()
		if err != nil {
			caCertPool = x509.NewCertPool()
		}
		if !caCertPool.AppendCertsFromPEM(caCert) {
			return nil, fmt.Errorf("no valid certificates found in %s", cfg.CACert)
		}
		tlsConfig.RootCAs = caCertPool
	}

	if cfg.Cert != "" && cfg.Key != "" {
		cert, err := tls.LoadX509KeyPair(cfg.Cert, cfg.Key)
		if err != nil {
			return nil, fmt.Errorf("failed to load client certificate key pair: %w", err)
		}
		tlsConfig.Certificates = []tls.Certificate{cert}
	}

	return tlsConfig, nil
}

// preClaimPoolGateConsumer is a flow that can evaluate a worker-pool gate
// before claiming messages from the broker, avoiding lease/requeue churn.
type preClaimPoolGateConsumer interface {
	RegisterPreClaimPoolGate(poolID string, gate pipeline.Gate) bool
}

var _ preClaimPoolGateConsumer = (*redis.RedisSortedSetFlow)(nil)

// observeOnlyGate forwards worker-side dispatch outcomes to a pool gate whose
// admission runs pre-claim in the transport, and refuses already-buffered
// messages while their band is actively paused.
type observeOnlyGate struct {
	obs      feedback.Observer
	isPaused func(*api.InternalRequest) bool
}

var (
	_ pipeline.Gate     = observeOnlyGate{}
	_ feedback.Observer = observeOnlyGate{}
)

func (observeOnlyGate) Budget(context.Context) float64 { return 1.0 }

func (g observeOnlyGate) Apply(_ context.Context, msg *api.InternalRequest, _ *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	if g.isPaused != nil && g.isPaused(msg) {
		return pipeline.Refuse().WithReason(metrics.ReasonGateClosed), nil
	}
	return pipeline.Continue(), nil
}

func (g observeOnlyGate) ObserveOutcome(msg *api.InternalRequest, sentAt time.Time, out feedback.DispatchOutcome) {
	g.obs.ObserveOutcome(msg, sentAt, out)
}

// deadlineScalingSource is a flow that reports per-item deadlines, and whose
// queues can carry deadline_scaling settings.
type deadlineScalingSource interface {
	DeadlineScaling(queueID string) (deadlinescaling.Config, bool)
}

var (
	_ deadlineScalingSource = (*redis.RedisSortedSetFlow)(nil)
	_ deadlineScalingSource = (*sqlflow.Flow)(nil)
)

// poolDeadlineScaling returns the deadline_scaling settings of the pools that
// the poller can publish the pool gauge for. That is none when flow doesn't
// report per-item deadlines, where a pool without queues would read 0, or when
// polling is off; it then warns about each pool that has settings.
func poolDeadlineScaling(opts *Options, flow pipeline.Flow, pools map[string]pipeline.WorkerPoolConfig, logger logr.Logger) map[string]deadlinescaling.Config {
	_, supported := flow.(deadlineScalingSource)
	scaling := make(map[string]deadlinescaling.Config)
	for id, p := range pools {
		switch {
		case p.DeadlineScaling == nil:
		case !supported:
			logger.Info("Pool deadline_scaling ignored because the transport can't report per-item deadlines. Use redis-sortedset or sql.",
				"poolID", id, "transport", opts.effectiveTransportType())
		case opts.Transport.BacklogPollInterval <= 0:
			logger.Info("Pool deadline_scaling ignored because backlog polling is off",
				"poolID", id, "flag", "--metrics-backlog-poll-interval")
		default:
			scaling[id] = deadlinescaling.Config(*p.DeadlineScaling)
		}
	}
	return scaling
}

// pollBacklog publishes each queue's broker backlog every interval and, for
// each pool in pools, the replicas the pool needs for all its queues' deadlines.
func pollBacklog(ctx context.Context, reporter pipeline.BacklogReporter, interval time.Duration, pools map[string]deadlinescaling.Config) {
	logger := ctrl.Log.WithName("backlog-poller")
	scaling, _ := reporter.(deadlineScalingSource)
	buckets := metrics.DeadlineProximityBuckets()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	type queueLabels struct {
		id, name, pool string
	}
	previous := make(map[queueLabels]struct{})

	poll := func() {
		stats, err := reporter.QueueBacklog(ctx)
		if err != nil {
			logger.V(logging.DEFAULT).Error(err, "Failed to poll broker backlog")
		}
		current := make(map[queueLabels]struct{}, len(stats))
		// A pool's work is summed across its queues before the division, so
		// queues that share its deployment aren't each counted in full. A pool
		// with a queue that has no deadline counts this poll is left out: a
		// partial sum would undercount.
		poolWork := make(map[string][]float64, len(pools))
		poolPartial := make(map[string]bool)
		for _, s := range stats {
			current[queueLabels{id: s.QueueID, name: s.QueueName, pool: s.PoolName}] = struct{}{}
			metrics.SetBrokerBacklog(s.QueueID, s.QueueName, s.PoolName, float64(s.Depth))
			metrics.SetBrokerBacklogSourceAvailable(s.QueueID, s.QueueName, s.PoolName, s.SourceAvailable)
			pool, pooled := pools[s.PoolName]
			if pooled && (s.ExpiringCounts == nil || s.ExpiringCountsFailed) {
				poolPartial[s.PoolName] = true
			}
			// Nil counts mean the broker cannot report per-item deadlines
			// (e.g. Cloud Pub/Sub); emit nothing for it. When present they are
			// exact cumulative bucket counts, zeroed on a failed read so the
			// deadline-proximity snapshot is cleared, not stale.
			if s.ExpiringCounts != nil {
				counts := make([]int64, 0, len(s.ExpiringCounts))
				for _, ec := range s.ExpiringCounts {
					counts = append(counts, ec.Count)
				}
				metrics.SetDeadlineProximity(s.QueueID, s.QueueName, s.PoolName, counts)
				var queueCfg deadlinescaling.Config
				queueScaled := false
				if scaling != nil {
					queueCfg, queueScaled = scaling.DeadlineScaling(s.QueueID)
					if queueScaled && !s.ExpiringCountsFailed {
						work := make([]float64, len(buckets))
						deadlinescaling.AddWork(work, buckets, counts, queueCfg.ThroughputRPS)
						metrics.SetDeadlineRequiredReplicas(s.QueueID, s.QueueName, queueCfg.RequiredReplicas(buckets, work))
					} else {
						// The queue has none, a reload removed them, or the read
						// failed: no series, so the autoscaler's fallback applies
						// instead of a 0 read from zeroed counts.
						metrics.RemoveDeadlineRequiredReplicas(s.QueueID, s.QueueName)
					}
				}
				if pooled && !s.ExpiringCountsFailed {
					rps := pool.ThroughputRPS
					if queueScaled {
						rps = queueCfg.ThroughputRPS
					}
					if poolWork[s.PoolName] == nil {
						poolWork[s.PoolName] = make([]float64, len(buckets))
					}
					deadlinescaling.AddWork(poolWork[s.PoolName], buckets, counts, rps)
				}
			}
		}
		for name, cfg := range pools {
			work, ok := poolWork[name]
			switch {
			case ok && !poolPartial[name]:
				metrics.SetPoolDeadlineRequiredReplicas(name, cfg.RequiredReplicas(buckets, work))
			case !ok && !poolPartial[name] && err == nil:
				// The read succeeded and the pool has no queues, e.g. after a
				// reload removed the last one: nothing is due.
				metrics.SetPoolDeadlineRequiredReplicas(name, 0)
			default:
				metrics.RemovePoolDeadlineRequiredReplicas(name)
			}
		}
		if err == nil {
			for labels := range previous {
				if _, exists := current[labels]; !exists {
					metrics.RemoveQueueSnapshots(labels.id, labels.name, labels.pool)
				}
			}
			previous = current
		}
	}

	poll()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			poll()
		}
	}
}

var sensitiveFlags = map[string]bool{
	"redis.url": true,
	// transport-config may embed a connection URL with credentials.
	"transport-config": true,
}

func printAllFlags(setupLog logr.Logger) {
	flags := make(map[string]any)
	pflag.VisitAll(func(f *pflag.Flag) {
		if sensitiveFlags[f.Name] {
			flags[f.Name] = "REDACTED"
		} else {
			flags[f.Name] = f.Value
		}
	})
	setupLog.Info("Flags processed", "flags", flags)
}
