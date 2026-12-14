package redis

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/go-logr/logr"
	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/redis/go-redis/v9"
)

// tenantGate refuses the requests of one tenant, admits the others and
// counts the requests it is asked about.
type tenantGate struct {
	refuse  string
	applied int
}

func (g *tenantGate) Budget(context.Context) float64 { return 1 }

func (g *tenantGate) Apply(_ context.Context, msg *api.InternalRequest, _ *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	g.applied++
	if msg.PublicRequest.ReqMetadata()["tenant"] == g.refuse {
		return pipeline.Refuse(), nil
	}
	return pipeline.Continue(), nil
}

// queueTenant queues n requests of tenant, <tenant>-0 to <tenant>-<n-1>,
// with scores from first on.
func queueTenant(t *testing.T, rdb *redis.Client, queue, tenant string, first, n int) {
	t.Helper()
	for i := range n {
		msg := api.RequestMessage{
			ID:       fmt.Sprintf("%s-%d", tenant, i),
			Deadline: 9999999999,
			Metadata: map[string]string{"tenant": tenant},
		}
		if err := rdb.ZAdd(context.Background(), queue, redis.Z{Score: float64(first + i), Member: envelopeJSON(msg)}).Err(); err != nil {
			t.Fatal(err)
		}
	}
}

// Five refused requests at the head of the queue must not take five of the
// poll's ten slots (#619), and the poll must not take more than ten.
func TestSortedSetFlow_PollFillsBatchPastRefusedRequests(t *testing.T) {
	s, rdb, ctx, cancel := setupTest(t)
	defer s.Close()
	defer rdb.Close() // nolint:errcheck
	defer cancel()

	const queue = "refused-head-queue"
	queueTenant(t, rdb, queue, "a", 0, 5)
	queueTenant(t, rdb, queue, "b", 5, 20)
	gate := &tenantGate{refuse: "a"}
	flow := &RedisSortedSetFlow{rdb: rdb, batchSize: 10, gate: gate}
	msgChannel := make(chan *api.InternalRequest, 25)

	flow.processMessages(ctx, msgChannel, queue, "refused-head", gate, logr.Discard())

	var got []string
	for len(msgChannel) > 0 {
		got = append(got, (<-msgChannel).PublicRequest.ReqID())
	}
	want := []string{"b-0", "b-1", "b-2", "b-3", "b-4", "b-5", "b-6", "b-7", "b-8", "b-9"}
	if !slices.Equal(got, want) {
		t.Fatalf("one poll with 5 refused requests ahead dispatched %v, want %v", got, want)
	}
	if n := rdb.ZCard(ctx, queue).Val(); n != 15 {
		t.Fatalf("queue depth after the poll = %d, want 15 (5 refused, 10 not read)", n)
	}
}

// When the gate refuses everything, one poll reads maxPeekPages pages and
// stops there.
func TestSortedSetFlow_PollReadsAtMostMaxPeekPages(t *testing.T) {
	s, rdb, ctx, cancel := setupTest(t)
	defer s.Close()
	defer rdb.Close() // nolint:errcheck
	defer cancel()

	const queue = "refused-queue"
	queueTenant(t, rdb, queue, "a", 0, 3*maxPeekPages*10)
	gate := &tenantGate{refuse: "a"}
	flow := &RedisSortedSetFlow{rdb: rdb, batchSize: 10, gate: gate}
	msgChannel := make(chan *api.InternalRequest, 1)

	flow.processMessages(ctx, msgChannel, queue, "refused", gate, logr.Discard())

	if want := maxPeekPages * 10; gate.applied != want {
		t.Fatalf("one poll asked the gate about %d requests, want %d (%d pages of 10)", gate.applied, want, maxPeekPages)
	}
	if len(msgChannel) != 0 {
		t.Fatalf("a refused request was dispatched")
	}
}
