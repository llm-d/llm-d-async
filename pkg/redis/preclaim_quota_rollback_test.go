package redis_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"

	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/async/inference/flowcontrol"
	redisflow "github.com/llm-d/llm-d-async/pkg/redis"
)

type refusingPoolGate struct{ applied chan struct{} }

func (refusingPoolGate) Budget(context.Context) float64 { return 1 }

func (g refusingPoolGate) Apply(context.Context, *api.InternalRequest, *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	select {
	case g.applied <- struct{}{}:
	default:
	}
	return pipeline.Refuse(), nil
}

func TestSortedSetFlow_PreClaimPoolGateRefusalReturnsQuota(t *testing.T) {
	for _, mode := range []string{"rate-limit", "concurrency"} {
		t.Run(mode, func(t *testing.T) {
			mr := miniredis.RunT(t)
			rdb := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
			t.Cleanup(func() { _ = rdb.Close() })

			cfg := redisflow.SortedSetConfig{
				URL:            "redis://" + mr.Addr(),
				PollIntervalMs: 20,
				BatchSize:      1,
				Queues: []redisflow.SortedSetQueueConfig{{
					ID: "q", QueueName: "q", WorkerPoolID: "p", IGWBaseURL: "http://gateway",
					GateConfig: pipeline.GateConfig{GateType: "redis-quota", GateParams: map[string]any{
						"address": mr.Addr(), "attribute": "user", "limit": 3, "mode": mode, "window": "1h",
					}},
				}},
			}
			cfg.ApplyDefaults()
			flow, err := redisflow.NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "p", Workers: 1}}, flowcontrol.NewGateFactory(""))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				flow.StopConsuming()
				flow.Shutdown()
			})
			poolGate := refusingPoolGate{applied: make(chan struct{})}
			flow.RegisterPreClaimPoolGate("p", poolGate)

			msg := api.RequestMessage{
				ID: "m", Created: time.Now().Unix(), Deadline: time.Now().Add(time.Minute).Unix(),
				Payload:  json.RawMessage(`{"model":"test"}`),
				Metadata: map[string]string{"user": "a"},
			}
			member, err := json.Marshal(api.NewInternalRequest(api.InternalRouting{}, &msg))
			if err != nil {
				t.Fatal(err)
			}
			if err := rdb.ZAdd(t.Context(), "q", goredis.Z{Score: float64(msg.Deadline), Member: string(member)}).Err(); err != nil {
				t.Fatal(err)
			}
			flow.Start(t.Context())

			// The quota admits 3, so a 5th pool check needs the refused checks to have returned theirs.
			for i := range 5 {
				select {
				case <-poolGate.applied:
				case <-time.After(5 * time.Second):
					t.Fatalf("the queue quota stopped the request after %d pool refusals", i)
				}
			}
		})
	}
}
