package redis

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/llm-d/llm-d-async/api"
)

// BenchmarkFlushResultBatch acks a full result batch of requests whose
// markers are set. Run it against a real server with BENCH_REDIS_ADDR to see
// the round trips; miniredis answers in microseconds.
func BenchmarkFlushResultBatch(b *testing.B) {
	rdb := benchRedis(b)
	ctx := context.Background()
	queue := "bench-flush-results"
	batch := make([]api.ResultMessage, maxBatchSize)
	for i := range batch {
		batch[i] = api.ResultMessage{
			ID:      fmt.Sprintf("bench-result-%d", i),
			Payload: `{"choices":[{"text":"ok"}]}`,
			Routing: api.InternalRouting{RequestQueueName: queue, RequestToken: "gen-1"},
		}
	}
	b.Cleanup(func() {
		keys := []string{queue}
		for _, r := range batch {
			keys = append(keys, api.RequestActiveTokenKey(r.ID), api.RequestCancellationKey(r.ID))
		}
		_ = rdb.Del(ctx, keys...).Err()
	})

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		flow := &RedisSortedSetFlow{defaultResultQueueName: queue, rdb: rdb, gate: noopGate()}
		pipe := rdb.Pipeline()
		for _, r := range batch {
			pipe.Set(ctx, api.RequestActiveTokenKey(r.ID), "gen-1", time.Hour)
			pipe.Set(ctx, api.RequestCancellationKey(r.ID), "gen-1", time.Hour)
		}
		pipe.Del(ctx, queue)
		if _, err := pipe.Exec(ctx); err != nil {
			b.Fatal(err)
		}
		for _, r := range batch {
			registerTestClaim(ctx, flow, queue, r.ID, "gen-1")
		}
		b.StartTimer()

		flow.flushResultBatch(ctx, batch)
	}
	b.StopTimer()
	if n, err := rdb.LLen(ctx, queue).Result(); err != nil || n != int64(len(batch)) {
		b.Fatalf("pushed %d results (err %v), want %d", n, err, len(batch))
	}
	markers := make([]string, 0, 2*len(batch))
	for _, r := range batch {
		markers = append(markers, api.RequestActiveTokenKey(r.ID), api.RequestCancellationKey(r.ID))
	}
	if n, err := rdb.Exists(ctx, markers...).Result(); err != nil || n != 0 {
		b.Fatalf("%d markers were not cleared (err %v)", n, err)
	}
}
