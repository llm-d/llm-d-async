package redis

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/llm-d/llm-d-async/api"
	"github.com/redis/go-redis/v9"
)

// markerCommandCounter counts the commands that touch per-request markers,
// split by whether they were sent alone or in a pipeline.
type markerCommandCounter struct {
	mu        sync.Mutex
	single    int
	pipelines int
	pipelined int
}

func touchesMarker(cmd redis.Cmder) bool {
	for _, arg := range cmd.Args() {
		if s, ok := arg.(string); ok && (strings.HasPrefix(s, "request-active:") || strings.HasPrefix(s, "request-cancel:")) {
			return true
		}
	}
	return false
}

func (c *markerCommandCounter) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (c *markerCommandCounter) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if touchesMarker(cmd) {
			c.mu.Lock()
			c.single++
			c.mu.Unlock()
		}
		return next(ctx, cmd)
	}
}

func (c *markerCommandCounter) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		n := 0
		for _, cmd := range cmds {
			if touchesMarker(cmd) {
				n++
			}
		}
		if n > 0 {
			c.mu.Lock()
			c.pipelines++
			c.pipelined += n
			c.mu.Unlock()
		}
		return next(ctx, cmds)
	}
}

var _ redis.Hook = (*markerCommandCounter)(nil)

func TestFlushResultBatch_ClearsMarkersOfAckedRequestsInOneRoundTrip(t *testing.T) {
	s, rdb, ctx, cancel := setupTest(t)
	defer s.Close()
	defer rdb.Close() // nolint:errcheck
	defer cancel()

	queue := "cleanup-batch-queue"
	flow := &RedisSortedSetFlow{
		defaultResultQueueName: queue,
		rdb:                    rdb,
		gate:                   noopGate(),
	}

	setMarkers := func(id, token string) {
		rdb.Set(ctx, api.RequestActiveTokenKey(id), token, time.Hour)
		rdb.Set(ctx, api.RequestCancellationKey(id), token, time.Hour)
	}
	// done-1 and done-2 are acked and own their markers. reused is acked, but
	// its markers belong to a newer generation. stale is fenced: this
	// instance holds no claim on it, so its result is not pushed.
	for _, id := range []string{"done-1", "done-2", "reused", "stale"} {
		if id != "stale" {
			registerTestClaim(ctx, flow, queue, id, "gen-1")
		}
		if id == "reused" {
			setMarkers(id, "gen-2")
		} else {
			setMarkers(id, "gen-1")
		}
	}

	counter := &markerCommandCounter{}
	rdb.AddHook(counter)

	batch := make([]api.ResultMessage, 0, 4)
	for _, id := range []string{"done-1", "stale", "reused", "done-2"} {
		batch = append(batch, api.ResultMessage{
			ID:      id,
			Routing: api.InternalRouting{RequestQueueName: queue, RequestToken: "gen-1"},
		})
	}
	flow.flushResultBatch(ctx, batch)
	counter.mu.Lock()
	single, pipelines, pipelined := counter.single, counter.pipelines, counter.pipelined
	counter.mu.Unlock()

	if n, _ := rdb.LLen(ctx, queue).Result(); n != 3 {
		t.Fatalf("expected 3 pushed results, got %d", n)
	}
	for id, want := range map[string]string{"done-1": "", "done-2": "", "reused": "gen-2", "stale": "gen-1"} {
		for _, key := range []string{api.RequestActiveTokenKey(id), api.RequestCancellationKey(id)} {
			got, err := rdb.Get(ctx, key).Result()
			if err != nil && err != redis.Nil {
				t.Fatalf("get %s: %v", key, err)
			}
			if got != want {
				t.Errorf("%s = %q, want %q", key, got, want)
			}
		}
	}

	if single != 0 || pipelines != 1 || pipelined != 6 {
		t.Fatalf("marker cleanup sent %d commands alone and %d in %d pipelines; want 0 alone and 6 in 1 pipeline",
			single, pipelined, pipelines)
	}
}
