package redis

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-logr/logr"
	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pkg/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
)

const futureKind = "batch-v2"

// futureEnvelope is a request of queue "q" as a newer version could write it.
func futureEnvelope(t *testing.T, id, token string) string {
	t.Helper()
	_, member := claimEnvelope(t, id, testDeadline)
	member = strings.Replace(member, `"request_kind":"plain"`, `"request_kind":"`+futureKind+`"`, 1)
	return strings.Replace(member, `"request_queue_name":"q"`, `"request_queue_name":"q","request_token":"`+token+`"`, 1)
}

func pollOnce(ctx context.Context, flow *RedisSortedSetFlow) []*api.InternalRequest {
	sent := make(chan *api.InternalRequest, flow.batchSize)
	flow.processMessages(ctx, sent, "q", "q", noopGate(), logr.Discard())
	close(sent)
	var got []*api.InternalRequest
	for ir := range sent {
		got = append(got, ir)
	}
	return got
}

func wantHeld(t *testing.T, rdb *redis.Client, cluster bool, want ...string) {
	t.Helper()
	held, err := rdb.HVals(t.Context(), unrecognizedKey("q", futureKind, cluster)).Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(held) != len(want) {
		t.Fatalf("held = %q, want %q", held, want)
	}
	for _, member := range want {
		found := false
		for _, h := range held {
			found = found || h == member
		}
		if !found {
			t.Errorf("held = %q, want %q in it", held, member)
		}
	}
}

func TestUnknownKind_IsNamedByTheError(t *testing.T) {
	envelope, kind, unknown := unrecognizedKind(futureEnvelope(t, "f1", "t1"))
	if !unknown || kind != futureKind {
		t.Fatalf("kind = %q, unknown = %v, want %q", kind, unknown, futureKind)
	}
	if envelope.RequestQueueName != "q" || envelope.RequestToken != "t1" {
		t.Errorf("routing = %+v, want queue q and token t1", envelope.InternalRouting)
	}
	for _, member := range []string{`{"data":{}}`, `{"request_kind":"plain"}`, `not json`} {
		if _, _, unknown := unrecognizedKind(member); unknown {
			t.Errorf("%q has no unknown kind", member)
		}
	}
}

// After a rollback the queue holds requests that this version cannot read. The
// poll holds them and dispatches the others.
func TestPoll_HoldsUnknownKind(t *testing.T) {
	for _, cluster := range []bool{false, true} {
		_, rdb, ctx, flow := newClaimTestFlow(t)
		flow.clusterKeys = cluster
		flow.claimLeaseTTL = time.Hour
		future := futureEnvelope(t, "f1", "t1")
		_, known := claimEnvelope(t, "k1", testDeadline)
		rdb.ZAdd(ctx, "q", redis.Z{Score: testScore, Member: future}, redis.Z{Score: testScore + 1, Member: known},
			redis.Z{Score: testScore + 2, Member: "not json"})

		if got := pollOnce(ctx, flow); len(got) != 1 || got[0].PublicRequest.ReqID() != "k1" {
			t.Fatalf("dispatched %d requests, want k1", len(got))
		}
		wantHeld(t, rdb, cluster, future)
		if n, _ := rdb.ZCard(ctx, "q").Result(); n != 0 {
			t.Errorf("%d entries left in the queue, want 0", n)
		}
		if ttl, _ := rdb.TTL(ctx, unrecognizedKey("q", futureKind, cluster)).Result(); ttl != unrecognizedTTL {
			t.Errorf("TTL of the held requests = %v, want %v", ttl, unrecognizedTTL)
		}
	}
}

// A failed hold leaves the request in the queue.
func TestPoll_FailedHoldKeepsTheRequest(t *testing.T) {
	for _, key := range []string{unrecognizedKindsKey("q", false), unrecognizedKey("q", futureKind, false)} {
		s, rdb, ctx, flow := newClaimTestFlow(t)
		future := futureEnvelope(t, "f1", "t1")
		rdb.ZAdd(ctx, "q", redis.Z{Score: testScore, Member: future})
		// The key has another type, so the script fails.
		_ = s.Set(key, "x")

		pollOnce(ctx, flow)
		if err := rdb.ZScore(ctx, "q", future).Err(); err != nil {
			t.Errorf("%s of another type: the request is lost: %v", key, err)
		}
	}
}

// Everything the newer version sent to retry while it drained is read only by
// the retry mover of the older one.
func TestRetryMover_HoldsUnknownKind(t *testing.T) {
	_, rdb, ctx, flow := newClaimTestFlow(t)
	future := futureEnvelope(t, "f1", "t1")
	_, known := claimEnvelope(t, "k1", testDeadline)
	due := float64(time.Now().Unix() - 1)
	rdb.ZAdd(ctx, flow.retryQueue(), redis.Z{Score: due, Member: future}, redis.Z{Score: due, Member: known})

	moverCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); flow.retryMover(moverCtx) }()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		held, _ := rdb.HLen(ctx, unrecognizedKey("q", futureKind, false)).Result()
		moved, _ := rdb.ZCard(ctx, "q").Result()
		if held == 1 && moved == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	stop()
	<-done

	wantHeld(t, rdb, false, future)
	if err := rdb.ZScore(ctx, "q", known).Err(); err != nil {
		t.Errorf("the known retry is not in its queue: %v", err)
	}
	if n, _ := rdb.ZCard(ctx, flow.retryQueue()).Result(); n != 0 {
		t.Errorf("%d entries left in the retry queue, want 0", n)
	}
}

// A failed hold leaves the retry where the next pass finds it.
func TestRetryMover_FailedHoldKeepsTheRetry(t *testing.T) {
	s, rdb, ctx, flow := newClaimTestFlow(t)
	future := futureEnvelope(t, "f1", "t1")
	rdb.ZAdd(ctx, flow.retryQueue(), redis.Z{Score: float64(time.Now().Unix() - 1), Member: future})
	// The hash has another type, so the script fails.
	_ = s.Set(unrecognizedKey("q", futureKind, false), "x")

	moverCtx, stop := context.WithTimeout(ctx, 300*time.Millisecond)
	defer stop()
	flow.retryMover(moverCtx)
	if err := rdb.ZScore(ctx, flow.retryQueue(), future).Err(); err != nil {
		t.Errorf("the retry is lost: %v", err)
	}
}

// The payload of a lapsed claim and the retry of the same request differ. Only
// one of them may come back, or the request is dispatched twice.
func TestLapsedClaim_IsHeldOncePerRequest(t *testing.T) {
	_, rdb, ctx, flow := newClaimTestFlow(t)
	claimed := futureEnvelope(t, "f1", "t1")
	retry := strings.Replace(claimed, `"enqueue_seq":3`, `"enqueue_seq":3,"retry_count":1`, 1)
	if retry == claimed {
		t.Fatal("the retry copy does not differ")
	}
	if err := flow.holdUnrecognized(ctx, "q", futureKind, "t1", retry, false); err != nil {
		t.Fatal(err)
	}
	keys := newClaimKeys("q", false)
	rdb.HSet(ctx, keys.claimed, "claim", claimed)
	rdb.HSet(ctx, keys.owners, "claim", "owner")
	rdb.ZAdd(ctx, keys.idx, redis.Z{Score: float64(time.Now().Add(-time.Minute).Unix()), Member: "claim"})

	if released, err := flow.reclaimExpiredClaims(ctx); err != nil || released != 1 {
		t.Fatalf("reclaim: released = %d, err = %v", released, err)
	}
	if got := pollOnce(ctx, flow); len(got) != 0 {
		t.Fatalf("dispatched %d requests, want 0", len(got))
	}
	wantHeld(t, rdb, false, retry)
}

// A processor that knows the kind restores the held requests, and one that does
// not reports them.
func TestRestoreUnrecognized(t *testing.T) {
	for _, cluster := range []bool{false, true} {
		metrics.UnrecognizedRequests.Reset()
		_, rdb, ctx, flow := newClaimTestFlow(t)
		flow.clusterKeys = cluster
		flow.claimLeaseTTL = time.Hour
		var want float64
		for _, id := range []string{"k1", "k2"} {
			ir, member := claimEnvelope(t, id, testDeadline)
			want = ir.QueueScore()
			if err := flow.holdUnrecognized(ctx, "q", "plain", "", member, false); err != nil {
				t.Fatal(err)
			}
		}
		future := futureEnvelope(t, "f1", "t1")
		if err := flow.holdUnrecognized(ctx, "q", futureKind, "t1", future, false); err != nil {
			t.Fatal(err)
		}

		if err := flow.restoreUnrecognized(ctx); err != nil {
			t.Fatal(err)
		}
		restored, _ := rdb.ZRangeWithScores(ctx, "q", 0, -1).Result()
		if len(restored) != 2 || restored[0].Score != want {
			t.Fatalf("restored = %v, want two requests with score %v", restored, want)
		}
		wantHeld(t, rdb, cluster, future)
		for kind, want := range map[string]float64{"plain": 0, futureKind: 1} {
			if got := testutil.ToFloat64(metrics.UnrecognizedRequests.WithLabelValues("q", "q", "", kind)); got != want {
				t.Errorf("gauge of %s = %v, want %v", kind, got, want)
			}
		}
		if got := pollOnce(ctx, flow); len(got) != 2 {
			t.Errorf("dispatched %d restored requests, want 2", len(got))
		}
	}
}

// Every replica reports the held requests, so its gauge must also fall when they
// are gone without its doing.
func TestRestoreUnrecognized_GaugeFalls(t *testing.T) {
	for name, remove := range map[string]func(context.Context, *RedisSortedSetFlow, *miniredis.Miniredis) error{
		"expired": func(_ context.Context, _ *RedisSortedSetFlow, s *miniredis.Miniredis) error {
			s.FastForward(unrecognizedTTL + time.Second)
			return nil
		},
		"restored by another replica": func(ctx context.Context, flow *RedisSortedSetFlow, _ *miniredis.Miniredis) error {
			return flow.restoreKind(ctx, "q", futureKind)
		},
	} {
		t.Run(name, func(t *testing.T) {
			metrics.UnrecognizedRequests.Reset()
			s, _, ctx, flow := newClaimTestFlow(t)
			if err := flow.holdUnrecognized(ctx, "q", futureKind, "t1", futureEnvelope(t, "f1", "t1"), false); err != nil {
				t.Fatal(err)
			}
			gauge := metrics.UnrecognizedRequests.WithLabelValues("q", "q", "", futureKind)
			for _, want := range []float64{1, 0} {
				if err := flow.restoreUnrecognized(ctx); err != nil {
					t.Fatal(err)
				}
				if got := testutil.ToFloat64(gauge); got != want {
					t.Fatalf("gauge = %v, want %v", got, want)
				}
				if err := remove(ctx, flow, s); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestUnrecognizedKeys_ShareTheQueueSlot(t *testing.T) {
	for _, key := range []string{unrecognizedKindsKey("q", true), unrecognizedKey("q", "a{b}c", true)} {
		if !sameHashSlot(key, "q") {
			t.Errorf("%q is not in the slot of its queue", key)
		}
	}
}

func TestUnknownRequestKindError_Text(t *testing.T) {
	var err error = &api.UnknownRequestKindError{Kind: futureKind}
	var target *api.UnknownRequestKindError
	if !errors.As(err, &target) || err.Error() != `api: unknown request_kind "batch-v2"` {
		t.Errorf("err = %v", err)
	}
}
