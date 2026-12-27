package redis

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	maxReleaseAttempts      = 8
	releaseAbortWaitTimeout = 50 * time.Millisecond
)

type releaseEvalResult struct {
	val int64
	err error
}

// trackedReleaseTransport wraps a dialer so every live *trackedConn can be
// force-deadlined and closed at most once when shutdown terminates a release.
type trackedReleaseTransport struct {
	mu     sync.Mutex
	closed bool
	conns  map[*trackedConn]struct{}
}

type trackedConn struct {
	net.Conn
	transport *trackedReleaseTransport
	once      sync.Once
}

func (c *trackedConn) Close() error {
	var err error
	c.once.Do(func() {
		c.transport.mu.Lock()
		delete(c.transport.conns, c)
		c.transport.mu.Unlock()
		if closeErr := c.Conn.Close(); closeErr != nil {
			err = fmt.Errorf("close tracked release conn: %w", closeErr)
		}
	})
	return err
}

func (t *trackedReleaseTransport) wrapDialer(
	base func(context.Context, string, string) (net.Conn, error),
) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		t.mu.Lock()
		closed := t.closed
		t.mu.Unlock()
		if closed {
			return nil, fmt.Errorf("release transport closed: %w", context.Canceled)
		}
		conn, err := base(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		tc := &trackedConn{Conn: conn, transport: t}
		t.mu.Lock()
		if t.closed {
			t.mu.Unlock()
			_ = tc.Close()
			return nil, fmt.Errorf("release transport closed: %w", context.Canceled)
		}
		if t.conns == nil {
			t.conns = make(map[*trackedConn]struct{})
		}
		t.conns[tc] = struct{}{}
		t.mu.Unlock()
		return tc, nil
	}
}

func (t *trackedReleaseTransport) interrupt() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.closed = true
	conns := make([]*trackedConn, 0, len(t.conns))
	for tc := range t.conns {
		conns = append(conns, tc)
	}
	clear(t.conns)
	t.mu.Unlock()

	now := time.Now()
	for _, tc := range conns {
		_ = tc.SetDeadline(now)
		_ = tc.Close()
	}
}

type shutdownContext struct {
	store *QuotaStore
}

func (c shutdownContext) Deadline() (time.Time, bool) {
	c.store.releaseMu.Lock()
	dl := c.store.releaseDeadline
	c.store.releaseMu.Unlock()
	return dl, !dl.IsZero()
}

func (c shutdownContext) Done() <-chan struct{} {
	c.store.releaseMu.Lock()
	if c.store.releaseDoneCh == nil {
		c.store.releaseDoneCh = make(chan struct{})
	}
	ch := c.store.releaseDoneCh
	c.store.releaseMu.Unlock()
	return ch
}

func (c shutdownContext) Err() error {
	c.store.releaseMu.Lock()
	err := c.store.releaseDoneErr
	c.store.releaseMu.Unlock()
	return err
}

func (c shutdownContext) Value(any) any { return nil }

func (s *QuotaStore) ensureReleaseChannelsLocked() {
	if s.releaseShutdownCh == nil {
		s.releaseShutdownCh = make(chan struct{})
	}
	if s.releaseDoneCh == nil {
		s.releaseDoneCh = make(chan struct{})
	}
}

func (s *QuotaStore) releaseBaseContext() context.Context {
	return shutdownContext{store: s}
}

func (s *QuotaStore) releaseSnapshot() (isShutdown bool, doneCh <-chan struct{}, deadline time.Time, doneErr error) {
	s.releaseMu.Lock()
	s.ensureReleaseChannelsLocked()
	isShutdown = s.releaseShutdown
	doneCh = s.releaseDoneCh
	deadline = s.releaseDeadline
	doneErr = s.releaseDoneErr
	s.releaseMu.Unlock()
	return isShutdown, doneCh, deadline, doneErr
}

func (s *QuotaStore) terminalErr() error {
	s.releaseMu.Lock()
	err := s.releaseDoneErr
	s.releaseMu.Unlock()
	if err == nil {
		return context.Canceled
	}
	return err
}

func (s *QuotaStore) registerTransport(tr *trackedReleaseTransport) bool {
	if tr == nil {
		return true
	}
	s.releaseMu.Lock()
	if s.releaseTerminating || s.releaseDoneErr != nil {
		s.releaseMu.Unlock()
		tr.interrupt()
		return false
	}
	if s.activeTransports == nil {
		s.activeTransports = make(map[*trackedReleaseTransport]struct{})
	}
	s.activeTransports[tr] = struct{}{}
	s.releaseMu.Unlock()
	return true
}

func (s *QuotaStore) unregisterTransport(tr *trackedReleaseTransport) {
	if tr == nil {
		return
	}
	s.releaseMu.Lock()
	delete(s.activeTransports, tr)
	s.releaseMu.Unlock()
}

func (s *QuotaStore) triggerTerminal(err error) {
	if err == nil {
		err = context.Canceled
	}
	s.releaseMu.Lock()
	s.ensureReleaseChannelsLocked()
	if !s.releaseShutdown {
		s.releaseShutdown = true
		close(s.releaseShutdownCh)
	}
	if s.releaseTerminating || s.releaseDoneErr != nil {
		s.releaseMu.Unlock()
		return
	}
	s.releaseTerminating = true
	timer := s.releaseTimer
	s.releaseTimer = nil
	watches := s.releaseWatches
	s.releaseWatches = nil
	s.watchedDone = nil
	transports := make([]*trackedReleaseTransport, 0, len(s.activeTransports))
	for tr := range s.activeTransports {
		transports = append(transports, tr)
	}
	clear(s.activeTransports)
	s.releaseMu.Unlock()

	if timer != nil {
		timer.Stop()
	}
	for _, stop := range watches {
		stop()
	}
	// Interrupt active sockets before closing releaseDoneCh so every waking
	// caller observes already-aborted transport connections.
	for _, tr := range transports {
		tr.interrupt()
	}

	s.releaseMu.Lock()
	s.releaseDoneErr = err
	close(s.releaseDoneCh)
	s.releaseMu.Unlock()
}

// BeginReleaseShutdown bounds both in-flight and future slot releases using a
// single monotonic terminal signal. Repeated calls only tighten the earliest
// deadline and never revive an already-canceled or expired shutdown state.
func (s *QuotaStore) BeginReleaseShutdown(shutdownCtx context.Context) {
	if s == nil || shutdownCtx == nil {
		return
	}
	if err := shutdownCtx.Err(); err != nil {
		s.triggerTerminal(err)
		return
	}

	s.releaseMu.Lock()
	s.ensureReleaseChannelsLocked()
	if !s.releaseShutdown {
		s.releaseShutdown = true
		close(s.releaseShutdownCh)
	}
	if s.releaseTerminating || s.releaseDoneErr != nil {
		s.releaseMu.Unlock()
		return
	}

	if dl, ok := shutdownCtx.Deadline(); ok && (s.releaseDeadline.IsZero() || dl.Before(s.releaseDeadline)) {
		s.releaseDeadline = dl
		if s.releaseTimer != nil {
			s.releaseTimer.Stop()
			s.releaseTimer = nil
		}
		rem := time.Until(dl)
		if rem <= 0 {
			s.releaseMu.Unlock()
			s.triggerTerminal(context.DeadlineExceeded)
			return
		}
		s.releaseTimer = time.AfterFunc(rem, func() {
			s.triggerTerminal(context.DeadlineExceeded)
		})
	}

	if done := shutdownCtx.Done(); done != nil {
		if s.watchedDone == nil {
			s.watchedDone = make(map[<-chan struct{}]struct{})
		}
		if _, exists := s.watchedDone[done]; !exists {
			s.watchedDone[done] = struct{}{}
			stop := context.AfterFunc(shutdownCtx, func() {
				s.triggerTerminal(shutdownCtx.Err())
			})
			s.releaseWatches = append(s.releaseWatches, stop)
		}
	}
	s.releaseMu.Unlock()
}

func isRetryableReleaseErr(err error) bool {
	var netErr net.Error
	return errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout())
}

func clampShutdownTimeout(cur, limit time.Duration) time.Duration {
	if limit > 0 && (cur <= 0 || limit < cur) {
		return limit
	}
	return cur
}

// hasDisabledReadTimeout reports both go-redis disabled read-timeout forms:
// -1 (normalized to 0 on ClusterOptions) and -2 (retained on ClusterOptions
// and turned into -1 on node Options to skip SetReadDeadline entirely).
func hasDisabledReadTimeout(d time.Duration) bool {
	return d <= 0
}

func isDefaultClusterNewClient(fn func(*redis.Options) *redis.Client) bool {
	return fn == nil || reflect.ValueOf(fn).Pointer() == reflect.ValueOf(redis.NewClient).Pointer()
}

func cloneClusterOptions(cc *redis.ClusterClient, remaining time.Duration, tr *trackedReleaseTransport) redis.ClusterOptions {
	opts := *cc.Options()
	opts.Addrs = append([]string(nil), opts.Addrs...)
	if opts.ClientSideCacheConfig != nil {
		cfg := *opts.ClientSideCacheConfig
		opts.ClientSideCacheConfig = &cfg
	}
	if opts.MaintNotificationsConfig != nil {
		cfg := *opts.MaintNotificationsConfig
		opts.MaintNotificationsConfig = &cfg
	}
	// ClusterOptions.init turns disabled (-1) fields into 0; restoring -1
	// keeps disabled behavior instead of resetting them to library defaults.
	if opts.MaxRedirects == 0 {
		opts.MaxRedirects = -1
	}
	if opts.MinRetryBackoff == 0 {
		opts.MinRetryBackoff = -1
	}
	if opts.MaxRetryBackoff == 0 {
		opts.MaxRetryBackoff = -1
	}
	if opts.ReadTimeout <= 0 {
		opts.ReadTimeout = -1
	}
	if opts.WriteTimeout <= 0 {
		opts.WriteTimeout = -1
	}
	opts.ContextTimeoutEnabled = true
	opts.MinIdleConns = 0
	opts.PipelineMinIdleConns = 0
	if remaining > 0 {
		opts.DialTimeout = clampShutdownTimeout(opts.DialTimeout, remaining)
		opts.ReadTimeout = clampShutdownTimeout(opts.ReadTimeout, remaining)
		opts.WriteTimeout = clampShutdownTimeout(opts.WriteTimeout, remaining)
		opts.PoolTimeout = clampShutdownTimeout(opts.PoolTimeout, remaining)
	}
	if isDefaultClusterNewClient(opts.NewClient) {
		// Reset to nil so NewClusterClient does not set cscCustomFactory=true
		// while still installing redis.NewClient as the node factory.
		opts.NewClient = nil
		if tr != nil {
			baseDialer := opts.Dialer
			if baseDialer == nil {
				baseDialer = redis.NewDialer(&redis.Options{DialTimeout: opts.DialTimeout, TLSConfig: opts.TLSConfig})
			}
			opts.Dialer = tr.wrapDialer(baseDialer)
		}
	} else {
		origFactory := opts.NewClient
		opts.NewClient = func(no *redis.Options) *redis.Client {
			copyNo := *no
			copyNo.ContextTimeoutEnabled = true
			if remaining > 0 {
				copyNo.DialTimeout = clampShutdownTimeout(copyNo.DialTimeout, remaining)
				copyNo.ReadTimeout = clampShutdownTimeout(copyNo.ReadTimeout, remaining)
				copyNo.WriteTimeout = clampShutdownTimeout(copyNo.WriteTimeout, remaining)
				copyNo.PoolTimeout = clampShutdownTimeout(copyNo.PoolTimeout, remaining)
			} else {
				if copyNo.ReadTimeout <= 0 {
					copyNo.ReadTimeout = -1
				}
				if copyNo.WriteTimeout <= 0 {
					copyNo.WriteTimeout = -1
				}
			}
			if tr != nil {
				baseDialer := copyNo.Dialer
				if baseDialer == nil {
					baseDialer = redis.NewDialer(&redis.Options{DialTimeout: copyNo.DialTimeout, TLSConfig: copyNo.TLSConfig})
				}
				copyNo.Dialer = tr.wrapDialer(baseDialer)
			}
			return origFactory(&copyNo)
		}
	}
	return opts
}

func newShutdownClusterClientWithTransport(cc *redis.ClusterClient, remaining time.Duration, tr *trackedReleaseTransport) *redis.ClusterClient {
	opts := cloneClusterOptions(cc, remaining, tr)
	return redis.NewClusterClient(&opts)
}

func newShutdownClusterClient(cc *redis.ClusterClient, remaining time.Duration) *redis.ClusterClient {
	return newShutdownClusterClientWithTransport(cc, remaining, nil)
}

func cloneStandaloneOptionsForRecovery(c *redis.Client) redis.Options {
	opts := *c.Options()
	if opts.ClientSideCacheConfig != nil {
		cfg := *opts.ClientSideCacheConfig
		opts.ClientSideCacheConfig = &cfg
	}
	if opts.MaintNotificationsConfig != nil {
		cfg := *opts.MaintNotificationsConfig
		opts.MaintNotificationsConfig = &cfg
	}
	if opts.MaxRetries == 0 {
		opts.MaxRetries = -1
	}
	if opts.MinRetryBackoff == 0 {
		opts.MinRetryBackoff = -1
	}
	if opts.MaxRetryBackoff == 0 {
		opts.MaxRetryBackoff = -1
	}
	if opts.ReadTimeout <= 0 {
		opts.ReadTimeout = -1
	}
	if opts.WriteTimeout <= 0 {
		opts.WriteTimeout = -1
	}
	if opts.DialTimeout == 0 {
		opts.DialTimeout = -1
	}
	opts.ContextTimeoutEnabled = true
	opts.PoolSize = max(opts.PoolSize, undeliveredWorkers+2)
	opts.MaxActiveConns = 0
	if opts.PipelinePoolSize < 0 {
		opts.PipelinePoolSize = 0
	}
	opts.MinIdleConns = 0
	opts.PipelineMinIdleConns = 0
	return opts
}

func newShutdownOpsClient(rdb redis.UniversalClient) (redis.UniversalClient, func()) {
	switch c := rdb.(type) {
	case *redis.Client:
		opts := cloneStandaloneOptionsForRecovery(c)
		cli := redis.NewClient(&opts)
		return cli, func() { _ = cli.Close() }
	case *redis.ClusterClient:
		opts := cloneClusterOptions(c, 0, nil)
		opts.PoolSize = max(opts.PoolSize, undeliveredWorkers+2)
		opts.MaxActiveConns = 0
		if opts.PipelinePoolSize < 0 {
			opts.PipelinePoolSize = 0
		}
		cli := redis.NewClusterClient(&opts)
		return cli, func() { _ = cli.Close() }
	default:
		return rdb, nil
	}
}

func runEvalAsync(ctx context.Context, client redis.UniversalClient, closeClient func(), script string, keys []string, args []any) <-chan releaseEvalResult {
	resCh := make(chan releaseEvalResult, 1)
	go func() {
		val, err := client.Eval(ctx, script, keys, args...).Int64()
		if closeClient != nil {
			closeClient()
		}
		resCh <- releaseEvalResult{val: val, err: err}
	}()
	return resCh
}

func (s *QuotaStore) evalRelease(ctx context.Context, script string, keys []string, args ...any) (int64, error) {
	rdb := s.rdb
	for attempt := range maxReleaseAttempts {
		isShutdown, doneCh, sdDL, doneErr := s.releaseSnapshot()
		if doneErr != nil {
			return 0, fmt.Errorf("eval release: %w", doneErr)
		}
		if err := ctx.Err(); err != nil {
			return 0, fmt.Errorf("eval release: %w", err)
		}

		effDL, hasDL := ctx.Deadline()
		if !sdDL.IsZero() && (!hasDL || sdDL.Before(effDL)) {
			effDL = sdDL
			hasDL = true
		}
		var remaining time.Duration
		if hasDL {
			remaining = time.Until(effDL)
			if remaining <= 0 {
				return 0, fmt.Errorf("eval release: %w", context.DeadlineExceeded)
			}
		}

		var attemptCtx context.Context
		var attemptCancel context.CancelFunc
		if hasDL {
			attemptCtx, attemptCancel = context.WithDeadline(ctx, effDL)
		} else {
			attemptCtx, attemptCancel = context.WithCancel(ctx)
		}

		attemptClient := rdb
		var tr *trackedReleaseTransport
		var closeClient func()
		if isShutdown {
			switch c := rdb.(type) {
			case *redis.Client:
				if hasDL {
					timeout := clampShutdownTimeout(c.Options().ReadTimeout, remaining)
					if !c.Options().ContextTimeoutEnabled || c.Options().ReadTimeout <= 0 || timeout < c.Options().ReadTimeout {
						attemptClient = c.WithTimeout(timeout)
					}
				}
			case *redis.ClusterClient:
				if !c.Options().ContextTimeoutEnabled || hasDisabledReadTimeout(c.Options().ReadTimeout) {
					tr = &trackedReleaseTransport{}
					if !s.registerTransport(tr) {
						attemptCancel()
						return 0, fmt.Errorf("eval release: %w", s.terminalErr())
					}
					sdClient := newShutdownClusterClientWithTransport(c, remaining, tr)
					attemptClient = sdClient
					closeClient = func() { _ = sdClient.Close() }
				}
			}
		} else {
			switch c := rdb.(type) {
			case *redis.Client:
				if (!c.Options().ContextTimeoutEnabled || c.Options().ReadTimeout < 0) && hasDL {
					timeout := clampShutdownTimeout(c.Options().ReadTimeout, remaining)
					attemptClient = c.WithTimeout(timeout)
				}
			case *redis.ClusterClient:
				// Isolate normal-mode cluster clients with disabled socket read
				// timeouts (-1/0 or -2) so shutdown can interrupt blocked reads,
				// keeping finite-timeout clients directly on s.rdb for hooks.
				if hasDisabledReadTimeout(c.Options().ReadTimeout) {
					tr = &trackedReleaseTransport{}
					if !s.registerTransport(tr) {
						attemptCancel()
						return 0, fmt.Errorf("eval release: %w", s.terminalErr())
					}
					sdClient := newShutdownClusterClientWithTransport(c, 0, tr)
					attemptClient = sdClient
					closeClient = func() { _ = sdClient.Close() }
				}
			}
		}

		resCh := runEvalAsync(attemptCtx, attemptClient, closeClient, script, keys, args)
		var res releaseEvalResult
		var abortedErr error
		select {
		case res = <-resCh:
		case <-attemptCtx.Done():
			abortedErr = attemptCtx.Err()
		case <-doneCh:
			abortedErr = s.terminalErr()
		}

		attemptCancel()
		if tr != nil {
			s.unregisterTransport(tr)
			if abortedErr != nil {
				tr.interrupt()
			}
		}
		if abortedErr != nil {
			if tr != nil {
				timer := time.NewTimer(releaseAbortWaitTimeout)
				select {
				case <-resCh:
				case <-timer.C:
				}
				timer.Stop()
			}
			return 0, fmt.Errorf("eval release: %w", abortedErr)
		}

		if res.err == nil {
			return res.val, nil
		}
		if errors.Is(res.err, redis.Nil) {
			return 0, fmt.Errorf("eval release: %w", res.err)
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, fmt.Errorf("eval release: %w", ctxErr)
		}
		if _, _, _, termErr := s.releaseSnapshot(); termErr != nil {
			return 0, fmt.Errorf("eval release: %w", termErr)
		}
		if isRetryableReleaseErr(res.err) && attempt+1 < maxReleaseAttempts {
			continue
		}
		return 0, fmt.Errorf("eval release: %w", res.err)
	}
	return 0, fmt.Errorf("eval release: %w", context.DeadlineExceeded)
}

// BatchGroupKey returns the underlying Redis client so multiple QuotaStore
// instances sharing one client batch into a single pipeline round trip
// regardless of per-queue slotTTL or rate window.
func (s *QuotaStore) BatchGroupKey() any {
	if s == nil {
		return nil
	}
	return s.rdb
}

// CheckUsageBatch reads concurrency slot counts for slotKeys and trailing-window
// request counts for rateKeys in one Redis pipeline (1:1 positional output).
// Missing keys return 0 and negative slot counters clamp to 0.
// Standalone uses MGET; cluster mode uses pipelined GET to avoid CROSSSLOT.
func (s *QuotaStore) CheckUsageBatch(
	ctx context.Context,
	slotKeys, rateKeys []string,
	rateWindows []time.Duration,
) ([]int64, []int64, error) {
	if s == nil || s.rdb == nil {
		return nil, nil, fmt.Errorf("check usage batch: redis client is nil")
	}
	if len(rateKeys) != len(rateWindows) {
		return nil, nil, fmt.Errorf("check usage batch: rateKeys length %d does not match rateWindows length %d", len(rateKeys), len(rateWindows))
	}
	for i, w := range rateWindows {
		if w <= 0 {
			return nil, nil, fmt.Errorf("check usage batch: rate key %q requires positive window, got %s", rateKeys[i], w)
		}
	}
	if len(slotKeys) == 0 && len(rateKeys) == 0 {
		return nil, nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, fmt.Errorf("check usage batch: %w", err)
	}

	client := s.rdb
	if c, ok := s.rdb.(*redis.Client); ok {
		if deadline, hasDeadline := ctx.Deadline(); hasDeadline && !c.Options().ContextTimeoutEnabled {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return nil, nil, fmt.Errorf("check usage batch: %w", context.DeadlineExceeded)
			}
			if rt := c.Options().ReadTimeout; rt > 0 && rt < remaining {
				remaining = rt
			}
			// Shallow pool-sharing clone bounded to ctx deadline; do not Close it.
			client = c.WithTimeout(remaining)
		}
	}

	_, isCluster := client.(*redis.ClusterClient)
	pipe := client.Pipeline()

	var mgetCmd *redis.SliceCmd
	var getCmds []*redis.StringCmd
	if len(slotKeys) > 0 && isCluster {
		getCmds = make([]*redis.StringCmd, len(slotKeys))
		for i, key := range slotKeys {
			getCmds[i] = pipe.Get(ctx, key)
		}
	} else if len(slotKeys) > 0 {
		mgetCmd = pipe.MGet(ctx, slotKeys...)
	}

	rateCmds := make([]*redis.IntCmd, len(rateKeys))
	if len(rateKeys) > 0 {
		now := time.Now().UnixNano()
		for i, key := range rateKeys {
			// Admit drops scores <= now-window via ZREMRANGEBYSCORE.
			minBound := "(" + strconv.FormatInt(now-rateWindows[i].Nanoseconds(), 10)
			rateCmds[i] = pipe.ZCount(ctx, key, minBound, "+inf")
		}
	}

	_, execErr := pipe.Exec(ctx)
	if err := ctx.Err(); err != nil {
		return nil, nil, fmt.Errorf("check usage batch: %w", err)
	}

	var slotCounts []int64
	if len(slotKeys) > 0 {
		slotCounts = make([]int64, len(slotKeys))
		if isCluster {
			for i, cmd := range getCmds {
				raw, err := cmd.Result()
				if errors.Is(err, redis.Nil) {
					continue
				}
				if err != nil {
					return nil, nil, fmt.Errorf("check usage batch slot key %q: %w", slotKeys[i], err)
				}
				if slotCounts[i], err = parseSlotValue(raw); err != nil {
					return nil, nil, fmt.Errorf("check usage batch slot key %q: %w", slotKeys[i], err)
				}
			}
		} else {
			vals, err := mgetCmd.Result()
			if err != nil && !errors.Is(err, redis.Nil) {
				return nil, nil, fmt.Errorf("check usage batch slot mget: %w", err)
			}
			for i := 0; i < len(slotKeys) && i < len(vals); i++ {
				if slotCounts[i], err = parseSlotValue(vals[i]); err != nil {
					return nil, nil, fmt.Errorf("check usage batch slot key %q: %w", slotKeys[i], err)
				}
			}
		}
	}

	var rateCounts []int64
	if len(rateKeys) > 0 {
		rateCounts = make([]int64, len(rateKeys))
		for i, cmd := range rateCmds {
			n, err := cmd.Result()
			if err != nil && !errors.Is(err, redis.Nil) {
				return nil, nil, fmt.Errorf("check usage batch rate key %q: %w", rateKeys[i], err)
			}
			rateCounts[i] = max(n, 0)
		}
	}
	if execErr != nil && !errors.Is(execErr, redis.Nil) {
		return nil, nil, fmt.Errorf("check usage batch pipeline: %w", execErr)
	}
	return slotCounts, rateCounts, nil
}

func parseSlotValue(raw any) (int64, error) {
	var s string
	switch v := raw.(type) {
	case nil:
		return 0, nil
	case int64:
		return max(v, 0), nil
	case string:
		s = v
	case []byte:
		s = string(v)
	default:
		return 0, fmt.Errorf("unexpected counter type %T", raw)
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse counter %q: %w", s, err)
	}
	return max(n, 0), nil
}
