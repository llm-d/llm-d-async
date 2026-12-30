package redis_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/async/inference/flowcontrol"
	redis "github.com/llm-d/llm-d-async/pkg/redis"
	goredis "github.com/redis/go-redis/v9"
)

// TestSortedSetFlow_RefusedTenantDoesNotHideOthers is the case of #619.
// Tenant A holds its one redis-quota slot (concurrency mode, blocking) and
// its requests sit ahead of tenant B's request in one queue. B has quota and
// must be dispatched with up to 99 of A's requests ahead: a poll reads ten pages
// of batch_size 10.
func TestSortedSetFlow_RefusedTenantDoesNotHideOthers(t *testing.T) {
	for _, ahead := range []int{9, 10, 99} {
		t.Run(fmt.Sprintf("%d_refused_ahead", ahead), func(t *testing.T) {
			s := miniredis.RunT(t)
			rdb := goredis.NewClient(&goredis.Options{Addr: s.Addr()})
			t.Cleanup(func() { _ = rdb.Close() })
			ctx := context.Background()

			// Tenant A already holds its one slot, as an in-flight request would.
			if err := rdb.Set(ctx, "quota:userid:tenant-a", 1, time.Hour).Err(); err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			for i := range ahead + 1 {
				id, tenant := fmt.Sprintf("a-%d", i), "tenant-a"
				if i == ahead {
					id, tenant = "b-0", "tenant-b"
				}
				ir := api.NewInternalRequest(api.InternalRouting{RequestQueueName: "q"}, &api.RequestMessage{
					ID:       id,
					Created:  now.Unix(),
					Deadline: now.Add(time.Hour).Unix(),
					Payload:  json.RawMessage(`{"model":"m"}`),
					Metadata: map[string]string{"userid": tenant},
				})
				member, err := json.Marshal(ir)
				if err != nil {
					t.Fatal(err)
				}
				if err := rdb.ZAdd(ctx, "q", goredis.Z{Score: float64(now.Unix() + int64(i)), Member: string(member)}).Err(); err != nil {
					t.Fatal(err)
				}
			}

			cfg := redis.SortedSetConfig{
				URL:            "redis://" + s.Addr(),
				PollIntervalMs: 20,
				BatchSize:      10,
				Queues: []redis.SortedSetQueueConfig{{
					QueueName:    "q",
					WorkerPoolID: "default",
					IGWBaseURL:   "http://gateway",
					GateConfig: pipeline.GateConfig{GateType: "redis-quota", GateParams: map[string]any{
						"address": s.Addr(), "attribute": "userid", "mode": "concurrency", "limit": "1"}},
				}},
			}
			cfg.ApplyDefaults()
			gates := flowcontrol.NewGateFactory("")
			flow, err := redis.NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, gates)
			if err != nil {
				t.Fatalf("create sorted-set flow: %v", err)
			}
			flow.Start(ctx)
			t.Cleanup(func() {
				flow.StopConsuming()
				flow.Shutdown()
				if err := gates.Close(); err != nil {
					t.Errorf("close gate factory: %v", err)
				}
			})

			select {
			case ir := <-flow.RequestChannels()[0].Channel:
				if id := ir.PublicRequest.ReqID(); id != "b-0" {
					t.Fatalf("dispatched %s, want b-0", id)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("b-0 not dispatched in 2s with %d refused requests of tenant-a ahead", ahead)
			}
		})
	}
}
