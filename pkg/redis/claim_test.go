package redis

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-logr/logr"
	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// newClaimTestFlow builds a bare flow wired to miniredis with a short lease so
// expiry paths can be exercised without sleeping for seconds.
func newClaimTestFlow(t *testing.T) (*miniredis.Miniredis, *redis.Client, context.Context, *RedisSortedSetFlow) {
	s := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: s.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	flow := &RedisSortedSetFlow{
		rdb:                  rdb,
		gate:                 noopGate(),
		pollInterval:         50 * time.Millisecond,
		batchSize:            10,
		claimLeaseTTL:        200 * time.Millisecond,
		claimReclaimInterval: 50 * time.Millisecond,
		queues: map[string]*queueRuntime{
			"q": {data: requestChannelData{
				queueName: "q",
				queueID:   "q",
			}},
		},
		queueOrder: []string{"q"},
	}
	return s, rdb, context.Background(), flow
}

func (r *RedisSortedSetFlow) ackResult(ctx context.Context, queue, list, id, gen, token, payloadRef, result string, ttl time.Duration) (bool, error) {
	h := r.loadClaimHandle(token, queue, id, gen)
	if h == nil {
		return false, nil
	}
	return r.ackClaimHandle(ctx, h, queue, list, payloadRef, result, ttl)
}

func claimEnvelope(t *testing.T, id string, deadline int64) (*api.InternalRequest, string) {
	t.Helper()
	ir := api.NewInternalRequest(api.InternalRouting{RequestQueueName: "q", EnqueueSeq: 3}, &api.RequestMessage{
		ID:       id,
		Created:  time.Now().Unix(),
		Deadline: deadline,
		Payload:  testPayload(map[string]any{"model": "m", "prompt": "p"}),
	})
	b, err := json.Marshal(ir)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	return ir, string(b)
}

// Sort score and body deadline deliberately diverge; both sit an hour ahead
// so lease capping never pins expiry to the wall clock mid-test.
var (
	testScore    = float64(time.Now().Add(time.Hour).Unix())
	testDeadline = int64(testScore) + 3600
)

func TestClaimRequest_MovesOutOfPendingAndRejectsDoubleClaim(t *testing.T) {
	_, rdb, ctx, flow := newClaimTestFlow(t)

	ir, member := claimEnvelope(t, "c1", testDeadline)
	if err := rdb.ZAdd(ctx, "q", redis.Z{Score: testScore, Member: member}).Err(); err != nil {
		t.Fatal(err)
	}

	token, ok, err := flow.claimRequest(ctx, "q", ir, member, float64(testDeadline))
	if err != nil || !ok {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}
	if token == "" {
		t.Fatal("empty ownership token")
	}
	require.Equal(t, token, ir.RedisClaimToken)
	if n, _ := rdb.ZCard(ctx, "q").Result(); n != 0 {
		t.Fatalf("pending zcard = %d, want 0", n)
	}
	keys := newClaimKeys("q", false)
	if got, _ := rdb.HGet(ctx, keys.claimed, "c1").Result(); got != member {
		t.Fatalf("claimed payload mismatch")
	}
	if got, _ := rdb.HGet(ctx, keys.owners, "c1").Result(); got != token {
		t.Fatalf("owner token mismatch")
	}

	// Double-claim by another consumer must lose the race: the member is no
	// longer pending.
	if _, ok, err := flow.claimRequest(ctx, "q", ir, member, float64(testDeadline)); ok || err != nil {
		t.Fatalf("double claim: ok=%v err=%v, want false/nil", ok, err)
	}
}

func TestClaimRequest_SelfOverwriteOnRetryReturn(t *testing.T) {
	_, rdb, ctx, flow := newClaimTestFlow(t)

	ir, member := claimEnvelope(t, "c1", testDeadline)
	rdb.ZAdd(ctx, "q", redis.Z{Score: testScore, Member: member})
	if _, ok, err := flow.claimRequest(ctx, "q", ir, member, float64(testDeadline)); !ok || err != nil {
		t.Fatalf("first claim: ok=%v err=%v", ok, err)
	}

	// The retry mover re-enters due retries into the pending set while the
	// original claim is still alive; re-claiming must overwrite, not fail.
	rdb.ZAdd(ctx, "q", redis.Z{Score: testScore, Member: member})
	if _, ok, err := flow.claimRequest(ctx, "q", ir, member, float64(testDeadline)); !ok || err != nil {
		t.Fatalf("self re-claim: ok=%v err=%v", ok, err)
	}
	if exists, _ := rdb.HExists(ctx, newClaimKeys("q", false).claimed, "c1").Result(); !exists {
		t.Fatal("payload field missing after self-overwrite")
	}
}

func TestReleaseClaim_RestoresOriginalScoreAndHonorsToken(t *testing.T) {
	_, rdb, ctx, flow := newClaimTestFlow(t)

	ir, member := claimEnvelope(t, "c1", testDeadline)
	rdb.ZAdd(ctx, "q", redis.Z{Score: testScore, Member: member})
	token, ok, err := flow.claimRequest(ctx, "q", ir, member, float64(testDeadline))
	if !ok || err != nil {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}

	// A stale owner must not drop the live claim.
	if err := flow.releaseClaim(ctx, "q", "c1", ir.RequestToken, member, float64(testDeadline), "deadbeef"); err != nil {
		t.Fatalf("stale-token release returned error: %v", err)
	}
	if exists, _ := rdb.HExists(ctx, newClaimKeys("q", false).claimed, "c1").Result(); !exists {
		t.Fatal("stale token removed a foreign claim")
	}

	if err := flow.releaseClaim(ctx, "q", "c1", ir.RequestToken, member, float64(testDeadline), token); err != nil {
		t.Fatalf("release: %v", err)
	}
	if _, err := rdb.ZScore(ctx, "q", member).Result(); err != nil {
		t.Fatalf("member not restored to pending: %v", err)
	}
	if n, _ := rdb.HLen(ctx, newClaimKeys("q", false).claimed).Result(); n != 0 {
		t.Fatalf("claimed hash len = %d, want 0", n)
	}
}

func TestAckResult_PushesOnceThenFencesDuplicates(t *testing.T) {
	_, rdb, ctx, flow := newClaimTestFlow(t)

	ir, member := claimEnvelope(t, "c1", testDeadline)
	rdb.ZAdd(ctx, "q", redis.Z{Score: testScore, Member: member})
	if _, ok, err := flow.claimRequest(ctx, "q", ir, member, float64(testDeadline)); !ok || err != nil {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}

	pushed, err := flow.ackResult(ctx, "q", "results", "c1", ir.RequestToken, ir.RedisClaimToken, "", `{"id":"c1"}`, 0)
	if err != nil || !pushed {
		t.Fatalf("first ack: pushed=%v err=%v", pushed, err)
	}
	pushed, err = flow.ackResult(ctx, "q", "results", "c1", ir.RequestToken, ir.RedisClaimToken, "", `{"id":"c1"}`, 0)
	// Second ack after handle deletion and owner removal must be fenced (returns false, nil).
	if err != nil || pushed {
		t.Fatalf("second ack should be fenced: pushed=%v err=%v, want false/nil", pushed, err)
	}
	if n, _ := rdb.LLen(ctx, "results").Result(); n != 1 {
		t.Fatalf("result list len = %d, want 1", n)
	}
	// Ack must drop the claim so the reclaimer never redelivers it.
	if exists, _ := rdb.HExists(ctx, newClaimKeys("q", false).claimed, "c1").Result(); exists {
		t.Fatal("claim survived its own ack")
	}
}

func TestAckResult_StaleTokenLeavesForeignClaimIntact(t *testing.T) {
	_, rdb, ctx, flow := newClaimTestFlow(t)

	// Simulate a claim owned by ANOTHER instance (no local token registered).
	keys := newClaimKeys("q", false)
	_, member := claimEnvelope(t, "c1", testDeadline)
	rdb.HSet(ctx, keys.claimed, "c1", member)
	rdb.HSet(ctx, keys.owners, "c1", "foreign-token")
	rdb.ZAdd(ctx, keys.idx, redis.Z{Score: float64(time.Now().Add(time.Hour).Unix()), Member: "c1"})

	pushed, err := flow.ackResult(ctx, "q", "results", "c1", "", "", "", `{"id":"c1"}`, 0)
	if err != nil || pushed {
		t.Fatalf("stale ack should be fenced: pushed=%v err=%v", pushed, err)
	}
	if exists, _ := rdb.HExists(ctx, keys.claimed, "c1").Result(); !exists {
		t.Fatal("fenced ack dropped a foreign instance's claim")
	}
	if n, _ := rdb.LLen(ctx, "results").Result(); n != 0 {
		t.Fatalf("fenced ack pushed result, len=%d want 0", n)
	}
}

func TestReclaimExpiredClaims_RedeliversOnlyLapsedLeases(t *testing.T) {
	_, rdb, ctx, flow := newClaimTestFlow(t)

	// Expired claim: redelivered at its queue score. A negative lease
	// TTL puts the expiry in the past deterministically (lease scores have
	// whole-second granularity).
	flow.claimLeaseTTL = -2 * time.Second
	irE, memberE := claimEnvelope(t, "expired", testDeadline)
	rdb.ZAdd(ctx, "q", redis.Z{Score: testScore, Member: memberE})
	if _, ok, err := flow.claimRequest(ctx, "q", irE, memberE, float64(testDeadline)); !ok || err != nil {
		t.Fatalf("claim expired-case: ok=%v err=%v", ok, err)
	}
	// Live claim: untouched.
	flow.claimLeaseTTL = time.Hour
	irL, memberL := claimEnvelope(t, "live", testDeadline)
	flow.claimLeaseTTL = time.Hour
	rdb.ZAdd(ctx, "q", redis.Z{Score: testScore + 1, Member: memberL})
	if _, ok, err := flow.claimRequest(ctx, "q", irL, memberL, float64(testDeadline)); !ok || err != nil {
		t.Fatalf("claim live-case: ok=%v err=%v", ok, err)
	}

	released, err := flow.reclaimExpiredClaims(ctx)
	if err != nil {
		t.Fatalf("reclaim: %v", err)
	}
	if released != 1 {
		t.Fatalf("released = %d, want 1", released)
	}
	score, err := rdb.ZScore(ctx, "q", memberE).Result()
	if err != nil {
		t.Fatalf("expired request not redelivered: %v", err)
	}
	if want := irE.QueueScore(); score != want {
		t.Errorf("redelivered score = %v, want %v", score, want)
	}
	if exists, _ := rdb.HExists(ctx, newClaimKeys("q", false).claimed, "live").Result(); !exists {
		t.Fatal("live claim was reclaimed")
	}
}

// A request parked for retry when its processor shuts down is dispatched once
// by the next processor, not again when the old claim's lease lapses.
func TestShutdown_ParkedRetryIsDispatchedOnce(t *testing.T) {
	s, rdb, ctx, next := newClaimTestFlow(t)
	_, member := claimEnvelope(t, "r1", testDeadline)
	rdb.ZAdd(ctx, "q", redis.Z{Score: testScore, Member: member})

	// A lease already in the past stands in for the old claim lapsing while
	// the next processor's gate still holds the retry back.
	old := &RedisSortedSetFlow{rdb: redis.NewClient(&redis.Options{Addr: s.Addr()}), batchSize: 10, claimLeaseTTL: -time.Minute}
	sent := make(chan *api.InternalRequest, 1)
	old.processMessagesWithConfig(ctx, sent, "q", "q", noopGate(), logr.Discard(), SortedSetQueueConfig{})
	if len(sent) != 1 {
		t.Fatal("the old processor did not dispatch the request")
	}
	// Shutdown cancels the request in flight, and its worker parks it for retry.
	old.flushRetryBatch(ctx, []pipeline.RetryMessage{{EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: <-sent}}})
	old.Shutdown()

	moverCtx, stopMover := context.WithCancel(ctx)
	defer stopMover()
	moverDone := make(chan struct{})
	go func() { defer close(moverDone); next.retryMover(moverCtx) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if n, _ := rdb.ZCard(ctx, "q").Result(); n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the retry did not return to its queue")
		}
		time.Sleep(10 * time.Millisecond)
	}
	stopMover()
	<-moverDone
	if _, err := next.reclaimExpiredClaims(ctx); err != nil {
		t.Fatalf("reclaim: %v", err)
	}

	dispatched := make(chan *api.InternalRequest, 2)
	next.processMessagesWithConfig(ctx, dispatched, "q", "q", noopGate(), logr.Discard(), SortedSetQueueConfig{})
	if n := len(dispatched); n != 1 {
		t.Fatalf("the next processor dispatched the request %d times, want 1", n)
	}
}

// StopConsuming cancels the retry mover. A retry it has already removed from
// the retry queue must still reach its request queue: Shutdown then drops the
// parked claim, so the moved copy is the only one left.
func TestRetryMover_CancelAfterRemoveStillMovesRetry(t *testing.T) {
	_, rdb, ctx, flow := newClaimTestFlow(t)
	_, member := claimEnvelope(t, "r1", testDeadline)
	rdb.ZAdd(ctx, flow.retryQueue(), redis.Z{Score: float64(time.Now().Unix() - 1), Member: member})

	moverCtx, stopMover := context.WithCancel(ctx)
	defer stopMover()
	rdb.AddHook(cancelAfterZRemOf{key: flow.retryQueue(), cancel: stopMover})
	done := make(chan struct{})
	go func() { defer close(done); flow.retryMover(moverCtx) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the retry mover did not take the due retry")
	}

	if err := rdb.ZScore(ctx, "q", member).Err(); err != nil {
		left, _ := rdb.ZCard(ctx, flow.retryQueue()).Result()
		t.Fatalf("the retry is not in its request queue (%v, %d left in the retry queue): cancelling the mover between ZREM and ZADD lost it", err, left)
	}
}

// cancelAfterZRemOf cancels the retry mover's context as soon as its ZREM of key
// returns, the window in which StopConsuming can land.
type cancelAfterZRemOf struct {
	key    string
	cancel context.CancelFunc
}

func (h cancelAfterZRemOf) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h cancelAfterZRemOf) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if args := cmd.Args(); cmd.Name() == "zrem" && len(args) > 1 && args[1] == h.key {
			h.cancel()
		}
		return err
	}
}

func (h cancelAfterZRemOf) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// parkedRetry has a processor of its own claim and dispatch request id from
// queue "q", then park it for retry as its retry worker does when the request
// fails. The lease is already past, so a claim that outlives the processor's
// Shutdown is redelivered by the next reclaimer pass. It returns the processor
// and the parked retry member.
func parkedRetry(t *testing.T, s *miniredis.Miniredis, rdb *redis.Client, id string, cluster bool) (*RedisSortedSetFlow, string) {
	t.Helper()
	ctx := context.Background()
	_, member := claimEnvelope(t, id, testDeadline)
	rdb.ZAdd(ctx, "q", redis.Z{Score: testScore, Member: member})

	old := &RedisSortedSetFlow{rdb: redis.NewClient(&redis.Options{Addr: s.Addr()}), clusterKeys: cluster, batchSize: 10, claimLeaseTTL: -time.Minute}
	sent := make(chan *api.InternalRequest, 1)
	old.processMessagesWithConfig(ctx, sent, "q", "q", noopGate(), logr.Discard(), SortedSetQueueConfig{})
	if len(sent) != 1 {
		t.Fatal("the request was not dispatched")
	}
	old.flushRetryBatch(ctx, []pipeline.RetryMessage{{EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: <-sent}}})
	parked, err := rdb.ZRange(ctx, old.retryQueue(), 0, -1).Result()
	if err != nil || len(parked) != 1 {
		t.Fatalf("parked retries = %q (%v), want one", parked, err)
	}
	return old, parked[0]
}

// Shutdown drops a parked claim only while its retry is in the retry queue or
// back in its request queue. A retry in neither, as after a mover was killed
// between its ZREM and ZADD, keeps the claim for the reclaimer to redeliver.
func TestShutdown_DropsParkedClaimOnlyWhileItsRetryIsQueued(t *testing.T) {
	for _, tc := range []struct {
		name      string
		move      func(ctx context.Context, rdb *redis.Client, retryQueue, member string)
		wantClaim bool
	}{
		{name: "retry still parked", move: func(context.Context, *redis.Client, string, string) {}},
		{name: "retry back in its queue", move: func(ctx context.Context, rdb *redis.Client, retryQueue, member string) {
			rdb.ZRem(ctx, retryQueue, member)
			rdb.ZAdd(ctx, "q", redis.Z{Score: testScore, Member: member})
		}},
		{name: "retry in neither", move: func(ctx context.Context, rdb *redis.Client, retryQueue, member string) {
			rdb.ZRem(ctx, retryQueue, member)
		}, wantClaim: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, rdb, ctx, next := newClaimTestFlow(t)
			old, member := parkedRetry(t, s, rdb, "r1", false)
			tc.move(ctx, rdb, old.retryQueue(), member)
			old.Shutdown()

			claims, err := rdb.HLen(ctx, newClaimKeys("q", false).claimed).Result()
			if err != nil {
				t.Fatal(err)
			}
			if kept := claims == 1; kept != tc.wantClaim {
				t.Fatalf("claim kept = %v, want %v", kept, tc.wantClaim)
			}
			if tc.wantClaim {
				if n, err := next.reclaimExpiredClaims(ctx); err != nil || n != 1 {
					t.Fatalf("the reclaimer redelivered %d requests (%v), want 1", n, err)
				}
			}
		})
	}
}

// A drop that fails is retried. One that keeps failing leaves the claim and the
// retry in place, so the claim lapses and is redelivered.
func TestShutdown_FailingDrop(t *testing.T) {
	for _, tc := range []struct {
		name      string
		failures  int
		wantClaim bool
	}{
		{name: "fails once", failures: 1},
		{name: "keeps failing", failures: maxRetries, wantClaim: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, rdb, ctx, _ := newClaimTestFlow(t)
			old, member := parkedRetry(t, s, rdb, "r1", false)
			old.rdb.AddHook(&failScripts{n: tc.failures})
			old.Shutdown()

			claims, err := rdb.HLen(ctx, newClaimKeys("q", false).claimed).Result()
			if err != nil {
				t.Fatal(err)
			}
			if kept := claims == 1; kept != tc.wantClaim {
				t.Fatalf("claim kept = %v, want %v", kept, tc.wantClaim)
			}
			if err := rdb.ZScore(ctx, old.retryQueue(), member).Err(); err != nil {
				t.Fatalf("the parked retry is gone: %v", err)
			}
		})
	}
}

// failScripts fails the next n calls that run a script, a pipeline counting
// once, the way a Redis error fails the drop.
type failScripts struct{ n int }

func (h *failScripts) fail(cmds []redis.Cmder) error {
	if h.n == 0 {
		return nil
	}
	for _, cmd := range cmds {
		if name := cmd.Name(); name == "eval" || name == "evalsha" {
			h.n--
			err := errors.New("injected script error")
			for _, c := range cmds {
				c.SetErr(err)
			}
			return err
		}
	}
	return nil
}

func (h *failScripts) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *failScripts) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if err := h.fail([]redis.Cmder{cmd}); err != nil {
			return err
		}
		return next(ctx, cmd)
	}
}

func (h *failScripts) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if err := h.fail(cmds); err != nil {
			return err
		}
		return next(ctx, cmds)
	}
}

func TestRenewClaim_ExtendsLiveAndIgnoresMissing(t *testing.T) {
	_, rdb, ctx, flow := newClaimTestFlow(t)

	ir, member := claimEnvelope(t, "c1", testDeadline)
	rdb.ZAdd(ctx, "q", redis.Z{Score: testScore, Member: member})
	if _, ok, err := flow.claimRequest(ctx, "q", ir, member, float64(testDeadline)); !ok || err != nil {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}

	before, _ := rdb.ZScore(ctx, newClaimKeys("q", false).idx, "c1").Result()
	// Grow the lease so the renewal lands in a later whole-second bucket
	// (lease scores are unix seconds; same-second rewrites would compare equal).
	flow.claimLeaseTTL = time.Hour
	var c1Token string
	claimID := claimKey("c1", ir.RequestToken)
	if v, ok := flow.claimTokens.Load(ir.RedisClaimToken); ok {
		if h, ok := v.(*claimHandle); ok {
			c1Token = h.token
		}
	}
	if _, err := flow.renewClaim(ctx, "q", "c1", ir.RequestToken, float64(testDeadline), c1Token); err != nil {
		t.Fatalf("renew: %v", err)
	}
	after, _ := rdb.ZScore(ctx, newClaimKeys("q", false).idx, claimID).Result()
	if after <= before {
		t.Fatalf("lease not extended: before=%f after=%f", before, after)
	}

	// Renewing an unknown request must be a clean no-op (returns 0, no error).
	if res, err := flow.renewClaim(ctx, "q", "ghost", "", float64(testDeadline), "ghost-token"); err != nil {
		t.Fatalf("renew ghost returned error: %v", err)
	} else if res != 0 {
		t.Fatalf("ghost renewal should return 0, got %d", res)
	}
	if _, err := rdb.ZScore(ctx, newClaimKeys("q", false).idx, "ghost").Result(); err != redis.Nil {
		t.Fatalf("ghost renewal created an index entry (err=%v)", err)
	}
}

func TestClaimExpiry_CapsAtDeadlinePlusGrace(t *testing.T) {
	_, _, _, flow := newClaimTestFlow(t)
	flow.claimLeaseTTL = time.Hour

	now := float64(time.Now().Unix())
	farFuture := now + 24*3600
	expiry := flow.claimExpiry(farFuture)
	if expiry > now+time.Hour.Seconds()+1 {
		t.Fatalf("expiry %f exceeds configured lease past now %f", expiry, now)
	}

	nearExpiry := now + 10
	expiry = flow.claimExpiry(nearExpiry)
	want := nearExpiry + reclaimGraceAfterDeadline.Seconds()
	if expiry != want {
		t.Fatalf("expiry = %f, want deadline+grace %f", expiry, want)
	}
}

func TestHeartbeatClaims_ExtendsLiveLeases(t *testing.T) {
	_, rdb, ctx, flow := newClaimTestFlow(t)

	ir, member := claimEnvelope(t, "c1", testDeadline)
	rdb.ZAdd(ctx, "q", redis.Z{Score: testScore, Member: member})
	if _, ok, err := flow.claimRequest(ctx, "q", ir, member, float64(testDeadline)); !ok || err != nil {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}
	before, _ := rdb.ZScore(ctx, newClaimKeys("q", false).idx, "c1").Result()

	// Grow the lease and heartbeat: the expiry must move out accordingly,
	// proving slow-but-healthy work is not treated as dead.
	flow.claimLeaseTTL = time.Hour
	flow.heartbeatClaims(ctx)
	after, err := rdb.ZScore(ctx, newClaimKeys("q", false).idx, "c1").Result()
	if err != nil {
		t.Fatalf("heartbeat lost the claim: %v", err)
	}
	if after-before < time.Hour.Seconds()-10 {
		t.Fatalf("lease not meaningfully extended: before=%f after=%f", before, after)
	}
}

func TestClaimRequest_MultipleGenerationsSameReqID_DoNotOverwrite(t *testing.T) {
	_, rdb, ctx, flow := newClaimTestFlow(t)
	keys := newClaimKeys("q", false)

	// Gen 1
	ir1 := api.NewInternalRequest(api.InternalRouting{RequestQueueName: "q", RequestToken: "token-gen1"}, &api.RequestMessage{
		ID:       "shared-id",
		Created:  time.Now().Unix(),
		Deadline: testDeadline,
	})
	b1, _ := json.Marshal(ir1)
	member1 := string(b1)
	rdb.ZAdd(ctx, "q", redis.Z{Score: testScore, Member: member1})

	// Gen 2
	ir2 := api.NewInternalRequest(api.InternalRouting{RequestQueueName: "q", RequestToken: "token-gen2"}, &api.RequestMessage{
		ID:       "shared-id",
		Created:  time.Now().Unix(),
		Deadline: testDeadline,
	})
	b2, _ := json.Marshal(ir2)
	member2 := string(b2)
	rdb.ZAdd(ctx, "q", redis.Z{Score: testScore, Member: member2})

	// Claim Gen 1
	tok1, ok1, err1 := flow.claimRequest(ctx, "q", ir1, member1, float64(testDeadline))
	if !ok1 || err1 != nil {
		t.Fatalf("claim gen1: ok=%v err=%v", ok1, err1)
	}

	// Claim Gen 2
	tok2, ok2, err2 := flow.claimRequest(ctx, "q", ir2, member2, float64(testDeadline))
	if !ok2 || err2 != nil {
		t.Fatalf("claim gen2: ok=%v err=%v", ok2, err2)
	}

	claimID1 := claimKey("shared-id", "token-gen1")
	claimID2 := claimKey("shared-id", "token-gen2")

	// Both must exist independently in Redis
	owner1, _ := rdb.HGet(ctx, keys.owners, claimID1).Result()
	owner2, _ := rdb.HGet(ctx, keys.owners, claimID2).Result()
	if owner1 != tok1 {
		t.Fatalf("owner1 = %q, want %q", owner1, tok1)
	}
	if owner2 != tok2 {
		t.Fatalf("owner2 = %q, want %q", owner2, tok2)
	}
	if tok1 == tok2 {
		t.Fatalf("tokens must differ: %q == %q", tok1, tok2)
	}

	// Ack Gen 1
	pushed1, err := flow.ackResult(ctx, "q", "result-list", "shared-id", "token-gen1", tok1, "", `{"id":"shared-id"}`, 0)
	if !pushed1 || err != nil {
		t.Fatalf("ack gen1: pushed=%v err=%v", pushed1, err)
	}

	// Gen 1 must be gone from Redis, but Gen 2 must still be intact
	if exists, _ := rdb.HExists(ctx, keys.claimed, claimID1).Result(); exists {
		t.Fatal("gen1 claim still exists in claimed hash")
	}
	if exists, _ := rdb.HExists(ctx, keys.claimed, claimID2).Result(); !exists {
		t.Fatal("gen2 claim was incorrectly dropped when gen1 was acked")
	}

	// Ack Gen 2
	pushed2, err := flow.ackResult(ctx, "q", "result-list", "shared-id", "token-gen2", tok2, "", `{"id":"shared-id"}`, 0)
	if !pushed2 || err != nil {
		t.Fatalf("ack gen2: pushed=%v err=%v", pushed2, err)
	}
	if exists, _ := rdb.HExists(ctx, keys.claimed, claimID2).Result(); exists {
		t.Fatal("gen2 claim still exists in claimed hash after ack")
	}
}

// holdOneScriptHook parks the first script call issued after arm until release
// is closed, so a test can order a renewal behind another Redis write.
type holdOneScriptHook struct {
	armed   chan struct{}
	entered chan struct{}
	release chan struct{}
}

func (h *holdOneScriptHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *holdOneScriptHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *holdOneScriptHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if name := cmd.Name(); name == "evalsha" || name == "eval" {
			select {
			case <-h.armed:
				close(h.entered)
				<-h.release
			default:
			}
		}
		return next(ctx, cmd)
	}
}

// A renewal that reaches Redis after this instance claimed the same request
// again is refused (-1, the owner is the new token). The heartbeat must drop
// only the handle it renewed, not the new claim's handle, or the new claim's
// ack goes out without a token and its result is refused.
func TestHeartbeatClaims_KeepsHandleOfReclaimDuringRenewal(t *testing.T) {
	_, rdb, ctx, flow := newClaimTestFlow(t)
	flow.claimLeaseTTL = time.Hour

	ir, member := claimEnvelope(t, "c1", testDeadline)
	rdb.ZAdd(ctx, "q", redis.Z{Score: testScore, Member: member})
	if _, ok, err := flow.claimRequest(ctx, "q", ir, member, float64(testDeadline)); !ok || err != nil {
		t.Fatalf("first claim: ok=%v err=%v", ok, err)
	}
	firstToken := ir.RedisClaimToken

	hook := &holdOneScriptHook{
		armed:   make(chan struct{}, 1),
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	rdb.AddHook(hook)
	hook.armed <- struct{}{}

	done := make(chan struct{})
	go func() {
		defer close(done)
		flow.heartbeatClaims(ctx)
	}()
	select {
	case <-hook.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("heartbeat renewal never reached Redis")
	}

	// The retry mover put the request back in pending while it is still
	// owned, and this instance claims it again before the renewal lands.
	rdb.ZAdd(ctx, "q", redis.Z{Score: testScore, Member: member})
	newToken, ok, err := flow.claimRequest(ctx, "q", ir, member, float64(testDeadline))
	if !ok || err != nil {
		t.Fatalf("re-claim: ok=%v err=%v", ok, err)
	}
	close(hook.release)
	<-done

	_, oldHeld := flow.claimTokens.Load(firstToken)
	require.False(t, oldHeld, "heartbeat kept the superseded claim")
	v, held := flow.claimTokens.Load(newToken)
	if !held {
		t.Fatal("heartbeat deleted the handle of the new claim")
	}
	if h, _ := v.(*claimHandle); h == nil || h.token != newToken {
		t.Fatalf("held handle is not the new claim: %+v", v)
	}

	pushed, err := flow.ackResult(ctx, "q", "results", "c1", ir.RequestToken, newToken, "", `{"id":"c1"}`, 0)
	if err != nil || !pushed {
		t.Fatalf("ack of the new claim: pushed=%v err=%v, want true/nil", pushed, err)
	}
	if n, _ := rdb.LLen(ctx, "results").Result(); n != 1 {
		t.Fatalf("result list len = %d, want 1", n)
	}
}

// A renewal refused because the claim is gone still drops the handle.
func TestHeartbeatClaims_DropsStaleHandle(t *testing.T) {
	_, rdb, ctx, flow := newClaimTestFlow(t)

	ir, member := claimEnvelope(t, "c1", testDeadline)
	rdb.ZAdd(ctx, "q", redis.Z{Score: testScore, Member: member})
	if _, ok, err := flow.claimRequest(ctx, "q", ir, member, float64(testDeadline)); !ok || err != nil {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}
	keys := newClaimKeys("q", false)
	rdb.HDel(ctx, keys.owners, "c1")
	rdb.HDel(ctx, keys.claimed, "c1")
	rdb.ZRem(ctx, keys.idx, "c1")

	flow.heartbeatClaims(ctx)
	if _, held := flow.claimTokens.Load(ir.RedisClaimToken); held {
		t.Fatal("heartbeat kept the handle of a missing claim")
	}
}

func claimPointer(t *testing.T, flow *RedisSortedSetFlow, id string) (pipeline.RetryMessage, string) {
	t.Helper()
	ir, member := pointerRequest(t, id, testDeadline, `{"prompt":"work"}`)
	ir.RequestQueueName, ir.QueueID, ir.ResultRoutingResolved = "q", "q", true
	flow.rdb.ZAdd(t.Context(), "q", redis.Z{Score: testScore, Member: member})
	_, ok, err := flow.claimRequest(t.Context(), "q", ir, member, float64(testDeadline))
	require.True(t, ok && ir.RedisClaimToken != "" && err == nil, "claim %s: %v", id, err)
	return pipeline.RetryMessage{EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: ir}}, member
}

func claimTwiceSameReplica(t *testing.T, ctx context.Context, flow *RedisSortedSetFlow, id string, between func(pipeline.RetryMessage)) (pipeline.RetryMessage, *api.InternalRequest, string) {
	flow.claimLeaseTTL = -2 * time.Second
	a, member := claimPointer(t, flow, id)
	require.NoError(t, flow.rdb.MSet(ctx, a.PayloadRef, `{"prompt":"work"}`, api.RequestActiveTokenKey(id), a.RequestToken, api.RequestCancellationKey(id), a.RequestToken).Err())
	require.NoError(t, flow.rdb.SAdd(ctx, api.RequestGenerationsKey(id), a.RequestToken).Err())
	require.NoError(t, flow.rdb.SAdd(ctx, api.RequestCancelledGenerationsKey(id), a.RequestToken).Err())
	b := *a.InternalRequest
	between(a)
	n, err := flow.reclaimExpiredClaims(ctx)
	require.True(t, n == 1 && err == nil, "reclaimed %d: %v", n, err)
	flow.claimLeaseTTL = 10 * time.Minute
	_, ok, err := flow.claimRequest(ctx, "q", &b, member, float64(testDeadline))
	require.True(t, ok && err == nil && b.RedisClaimToken != "" && b.RedisClaimToken != a.RedisClaimToken, "second claim: %v", err)
	require.NotNil(t, flow.loadClaimHandle(a.RedisClaimToken, "q", id, a.RequestToken))
	return a, &b, member
}

func TestSameReplicaLeaseFence(t *testing.T) {
	const id = "req"
	for _, tc := range []struct{ name, clusterList, outage string }{
		{"result-standalone", "", ""}, {"result-cluster-same-slot", "{q}:results", ""},
		{"result-cluster-cross-slot", "results", ""}, {"result-paused-cross-slot", "results", ""},
		{"retry-same-slot", "", ""}, {"retry-cross-slot", "results", ""}, {"release-claim", "", ""}, {"parked-shutdown", "", ""},
		{"result-outage", "", "READONLY"}, {"retry-outage", "", "READONLY"}, {"release-outage", "", "READONLY"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, rdb, ctx, flow := newClaimTestFlow(t)
			list := cmp.Or(tc.clusterList, "results")
			flow.clusterKeys, flow.defaultResultQueueName = tc.clusterList != "", list
			check := require.New(t)
			hook := &holdOneScriptHook{armed: make(chan struct{}, 1), entered: make(chan struct{}), release: make(chan struct{})}
			done := make(chan struct{})
			stale := []api.ResultMessage{{ID: id, StatusCode: http.StatusBadRequest}}
			a, b, member := claimTwiceSameReplica(t, ctx, flow, id, func(a pipeline.RetryMessage) {
				stale[0].Routing = a.InternalRouting
				switch tc.name {
				case "parked-shutdown":
					flow.flushRetryBatch(ctx, []pipeline.RetryMessage{a})
				case "result-paused-cross-slot":
					rdb.AddHook(hook)
					hook.armed <- struct{}{}
					go func() { defer close(done); flow.flushResultBatch(ctx, stale) }()
					select {
					case <-hook.entered:
					case <-done:
						t.Fatal("ack returned before reaching Redis")
					}
				}
			})
			keys, claimID := newClaimKeys("q", flow.clusterKeys), claimKey(id, b.RequestToken)
			before := s.Dump() // Includes B's lease score, payload, markers and both generation sets.
			s.SetError(tc.outage)
			switch tc.name {
			case "result-paused-cross-slot":
				close(hook.release)
				<-done
			case "parked-shutdown":
				flow.dropParkedClaims(ctx)
			case "release-claim":
				check.NoError(flow.releaseClaim(ctx, "q", id, a.RequestToken, member, testScore, a.RedisClaimToken))
			case "release-outage":
				flow.releaseClaimed("q", []claimedRequest{{ir: a.InternalRequest, member: member, token: a.RedisClaimToken}}, logr.Discard())
			case "retry-same-slot", "retry-cross-slot", "retry-outage":
				flow.claimLeaseTTL = 2 * time.Hour
				flow.flushRetryBatch(ctx, []pipeline.RetryMessage{a})
			default:
				flow.flushResultBatch(ctx, stale)
			}
			s.SetError("")
			check.Equal(before, s.Dump())
			_, held := flow.claimTokens.Load(a.RedisClaimToken)
			h := flow.loadClaimHandle(b.RedisClaimToken, "q", id, b.RequestToken)
			check.True(!held && h != nil && h.retryMember == "", "only B should remain, unparked")
			check.True(s.HGet(keys.owners, claimID) == b.RedisClaimToken && s.HGet(keys.claimed, claimID) == member)
			check.Positive(rdb.ZScore(ctx, keys.idx, claimID).Val())
			check.False(s.Exists("q") || s.Exists(list))
			check.Equal(tc.name == "parked-shutdown", s.Exists(flow.retryQueue()))
			flow.flushResultBatch(ctx, []api.ResultMessage{{ID: id, Routing: b.InternalRouting, StatusCode: http.StatusOK}})
			var got api.InternalResult
			check.Equal(int64(1), rdb.LLen(ctx, list).Val())
			check.NoError(json.Unmarshal([]byte(rdb.LIndex(ctx, list, 0).Val()), &got))
			check.Equal(http.StatusOK, got.StatusCode)
			_, held = flow.claimTokens.Load(b.RedisClaimToken)
			check.False(held)
			check.Subset([]string{list, flow.retryQueue()}, s.Keys())
		})
	}
}

func TestClaimToken_FailClosedAndErrors(t *testing.T) {
	_, rdb, ctx, flow := newClaimTestFlow(t)
	flow.defaultResultQueueName = "results"
	check := require.New(t)
	a, _ := claimPointer(t, flow, "req-1")
	b, member := claimPointer(t, flow, "req-2")
	tok, gen := a.RedisClaimToken, a.RequestToken
	h := flow.loadClaimHandle(tok, "q", "req-1", gen)
	flow.claimTokens.Store("", &claimHandle{queue: "q", requestID: "req-1", requestToken: gen})
	check.Nil(flow.loadClaimHandle("", "q", "req-1", gen))
	check.NotNil(h)
	h.claimID = "" // Check ID and generation independently of the cached claim ID.
	check.Nil(flow.loadClaimHandle(tok, "q", "req-2", gen))
	flow.claimTokens.Store("mismatch", h)
	for _, bad := range []struct{ queue, gen, token string }{
		{"q", gen, ""}, {"q", gen, "ghost"}, {"q", gen, "mismatch"}, {"q", gen, b.RedisClaimToken}, {"other-q", gen, tok}, {"q", "wrong-gen", tok},
	} {
		pushed, err := flow.ackResult(ctx, bad.queue, "results", "req-1", bad.gen, bad.token, "", "{}", 0)
		check.True(!pushed && err == nil, "bad ack %+v: pushed=%t err=%v", bad, pushed, err)
	}
	a.RedisClaimToken = ""
	flow.flushResultBatch(ctx, []api.ResultMessage{{ID: "req-1", Routing: a.InternalRouting}})
	flow.flushRetryBatch(ctx, []pipeline.RetryMessage{a})
	check.Zero(rdb.Exists(ctx, "results", flow.retryQueue()).Val())
	check.Same(h, flow.loadClaimHandle(tok, "q", "req-1", gen))
	sentinel := &claimHandle{token: tok, requestID: "req-1", requestToken: gen, queue: "q", claimID: "wrong"}
	flow.claimTokens.Store(tok, sentinel)
	check.Nil(flow.loadClaimHandle(tok, "q", "req-1", gen))
	pushed, err := flow.ackClaimHandle(ctx, h, "q", "results", "", "{}", 0)
	v, _ := flow.claimTokens.Load(tok)
	check.True(pushed && err == nil && v == sentinel, "ack must preserve the replacement handle")

	rdb.AddHook(&failScripts{n: 1})
	check.NoError(flow.releaseClaim(ctx, "q", "req-2", b.RequestToken, member, testScore, ""))
	check.Error(flow.releaseClaim(ctx, "q", "req-2", b.RequestToken, member, testScore, b.RedisClaimToken))
	check.NotNil(flow.loadClaimHandle(b.RedisClaimToken, "q", "req-2", b.RequestToken))
	check.NoError(flow.releaseClaim(ctx, "q", "req-2", b.RequestToken, member, testScore, b.RedisClaimToken))
	_, held := flow.claimTokens.Load(b.RedisClaimToken)
	_, ok, err := flow.claimRequest(ctx, "q", b.InternalRequest, member, float64(testDeadline))
	check.True(!held && ok && err == nil, "release and reclaim: %v", err)
	flow.flushRetryBatch(ctx, []pipeline.RetryMessage{b})
	flow.dropParkedClaims(ctx)
	_, held = flow.claimTokens.Load(b.RedisClaimToken)
	check.False(held || rdb.HExists(ctx, newClaimKeys("q", false).claimed, claimKey("req-2", b.RequestToken)).Val())

	rdb, flow = newClusterClaimTestFlow(t)
	c, _ := claimPointer(t, flow, "req-3")
	rdb.AddHook(&failScripts{n: 1})
	for _, want := range []bool{false, true} {
		pushed, err := flow.ackResult(ctx, "q", "results", "req-3", c.RequestToken, c.RedisClaimToken, "", "{}", 0)
		_, held := flow.claimTokens.Load(c.RedisClaimToken)
		check.True(pushed == want && (err == nil) == want && held != want, "pushed=%t err=%v held=%t", pushed, err, held)
	}
}
