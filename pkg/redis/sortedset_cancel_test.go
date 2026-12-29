package redis

import (
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/producer"
)

// TestSortedSetFlow_CancelCoversEveryGeneration is a regression test for #620.
// One CancelRequests call cancels every generation of the request ID submitted
// before it: one the flow has claimed and dispatched, and two still queued. A
// submission after the cancel runs, and a second cancel keeps the first one's
// generations.
func TestSortedSetFlow_CancelCoversEveryGeneration(t *testing.T) {
	_, rdb, ctx, flow := newClaimTestFlow(t)
	flow.claimLeaseTTL = time.Hour
	flow.resultChannel = make(chan api.ResultMessage, 4)
	prod, err := producer.NewRedisSortedSetProducer(
		producer.RedisSortedSetConfig{RequestQueueName: "q", ResultQueueName: "results"},
		producer.WithRedisClient(rdb))
	if err != nil {
		t.Fatal(err)
	}
	submit := func() string {
		t.Helper()
		if err := prod.SubmitRequest(ctx, &api.RequestMessage{
			ID:       "job",
			Created:  time.Now().Unix(),
			Deadline: time.Now().Add(time.Hour).Unix(),
			Payload:  testPayload(map[string]any{"model": "m"}),
		}); err != nil {
			t.Fatal(err)
		}
		token, err := rdb.Get(ctx, api.RequestActiveTokenKey("job")).Result()
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	cancelJob := func() {
		t.Helper()
		if err := prod.CancelRequests(ctx, []string{"job"}); err != nil {
			t.Fatal(err)
		}
	}
	checker := flow.CancellationChecker()
	isCancelled := func(token string) bool {
		t.Helper()
		cancelled, err := checker.IsCancelled(ctx, "job", token)
		if err != nil {
			t.Fatal(err)
		}
		return cancelled
	}
	toWorker := make(chan *api.InternalRequest, 4)
	poll := func() {
		flow.processMessages(ctx, toWorker, "q", "q", noopGate(), logr.Discard())
	}

	claimed := submit()
	poll()
	if len(toWorker) != 1 {
		t.Fatalf("dispatched %d requests, want the first generation", len(toWorker))
	}
	<-toWorker
	queued := []string{submit(), submit()}

	cancelJob()
	for _, token := range append([]string{claimed}, queued...) {
		if !isCancelled(token) {
			t.Errorf("generation %s is not cancelled", token)
		}
	}

	// The dequeue turns the queued generations into cancelled results.
	poll()
	if len(toWorker) != 0 {
		t.Fatalf("dispatched %d generations of a cancelled request", len(toWorker))
	}
	if got := len(flow.resultChannel); got != len(queued) {
		t.Fatalf("cancelled results = %d, want %d", got, len(queued))
	}

	// A submission after the cancel runs.
	resubmitted := submit()
	poll()
	if len(toWorker) != 1 {
		t.Fatalf("dispatched %d requests, want the resubmission", len(toWorker))
	}
	if got := (<-toWorker).RequestToken; got != resubmitted {
		t.Fatalf("dispatched generation %s, want %s", got, resubmitted)
	}

	// A second cancel covers it and keeps what the first one covered.
	cancelJob()
	if !isCancelled(resubmitted) || !isCancelled(claimed) {
		t.Fatal("after a second cancel, the resubmission or the first generation is not cancelled")
	}
}

// TestSortedSetFlow_CleanupDropsFinishedGeneration: a finished generation
// leaves both generation sets, so a reused ID's history does not grow with
// every submission.
func TestSortedSetFlow_CleanupDropsFinishedGeneration(t *testing.T) {
	_, rdb, ctx, flow := newClaimTestFlow(t)
	prod, err := producer.NewRedisSortedSetProducer(
		producer.RedisSortedSetConfig{RequestQueueName: "q", ResultQueueName: "results"},
		producer.WithRedisClient(rdb))
	if err != nil {
		t.Fatal(err)
	}
	var tokens []string
	for range 2 {
		if err := prod.SubmitRequest(ctx, &api.RequestMessage{
			ID:       "job",
			Created:  time.Now().Unix(),
			Deadline: time.Now().Add(time.Hour).Unix(),
			Payload:  testPayload(map[string]any{"model": "m"}),
		}); err != nil {
			t.Fatal(err)
		}
		token, err := rdb.Get(ctx, api.RequestActiveTokenKey("job")).Result()
		if err != nil {
			t.Fatal(err)
		}
		tokens = append(tokens, token)
	}
	if err := prod.CancelRequests(ctx, []string{"job"}); err != nil {
		t.Fatal(err)
	}

	if err := flow.cleanupRequestStateByIDAndToken(ctx, "job", tokens[0]); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{api.RequestGenerationsKey("job"), api.RequestCancelledGenerationsKey("job")} {
		members, err := rdb.SMembers(ctx, key).Result()
		if err != nil {
			t.Fatal(err)
		}
		if len(members) != 1 || members[0] != tokens[1] {
			t.Errorf("%s = %v, want only the unfinished generation %s", key, members, tokens[1])
		}
	}
}

// A failed read of the marker does not hide a cancel that the set confirms.
func TestCancellationChecker_SetIsEnoughWhenTheMarkerFails(t *testing.T) {
	_, rdb, ctx, _ := newClaimTestFlow(t)
	rdb.SAdd(ctx, api.RequestCancelledGenerationsKey("job"), "gen-1")
	rdb.LPush(ctx, api.RequestCancellationKey("job"), "GET fails on a list")
	checker := &redisCancellationChecker{rdb: rdb}

	if cancelled, err := checker.IsCancelled(ctx, "job", "gen-1"); !cancelled || err != nil {
		t.Errorf("covered generation: cancelled=%t err=%v, want true/nil", cancelled, err)
	}
	if cancelled, err := checker.IsCancelled(ctx, "job", "gen-2"); cancelled || err == nil {
		t.Errorf("other generation: cancelled=%t err=%v, want the read error", cancelled, err)
	}
}
