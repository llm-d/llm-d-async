package redis_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/async/inference/flowcontrol"
	redis "github.com/llm-d/llm-d-async/pkg/redis"
	goredis "github.com/redis/go-redis/v9"
)

// TestSortedSetFlow_GenerationsOfOneIDHoldTheirOwnReservations is a regression
// test for #621. Four submissions of one request ID are four generations, each
// with its own RequestToken, and a concurrency gate with limit 2 must count
// them as four requests: two are dispatched, then a result frees the slot of
// its own generation, then so does a retry.
func TestSortedSetFlow_GenerationsOfOneIDHoldTheirOwnReservations(t *testing.T) {
	cases := []struct {
		name string
		gate pipeline.GateConfig
	}{
		{"local-max-concurrency", pipeline.GateConfig{GateType: "local-max-concurrency", GateParams: map[string]any{"limit": "2"}}},
		{"redis-quota concurrency", pipeline.GateConfig{GateType: "redis-quota", GateParams: map[string]any{
			"attribute": "userid", "mode": "concurrency", "limit": "2", "prefix": "quota:"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := miniredis.RunT(t)
			if tc.gate.GateType == "redis-quota" {
				tc.gate.GateParams["address"] = s.Addr()
			}
			rdb := goredis.NewClient(&goredis.Options{Addr: s.Addr()})
			t.Cleanup(func() { _ = rdb.Close() })

			cfg := redis.SortedSetConfig{
				URL:            "redis://" + s.Addr(),
				PollIntervalMs: 20,
				BatchSize:      10,
				Queues: []redis.SortedSetQueueConfig{{
					QueueName:    "q",
					WorkerPoolID: "default",
					IGWBaseURL:   "http://gateway",
					GateConfig:   tc.gate,
				}},
			}
			cfg.ApplyDefaults()
			gateFactory := flowcontrol.NewGateFactory("")
			flow, err := redis.NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, gateFactory)
			if err != nil {
				t.Fatalf("create sorted-set flow: %v", err)
			}

			now := time.Now()
			for i, token := range []string{"gen-1", "gen-2", "gen-3", "gen-4"} {
				ir := api.NewInternalRequest(api.InternalRouting{RequestQueueName: "q", RequestToken: token}, &api.RequestMessage{
					ID:       "job",
					Created:  now.Unix(),
					Deadline: now.Add(time.Hour).Unix(),
					Payload:  json.RawMessage(`{"model":"m"}`),
					Metadata: map[string]string{"userid": "tenant-a"},
				})
				member, err := json.Marshal(ir)
				if err != nil {
					t.Fatal(err)
				}
				if err := rdb.ZAdd(context.Background(), "q", goredis.Z{Score: float64(now.Unix() + int64(i)), Member: string(member)}).Err(); err != nil {
					t.Fatal(err)
				}
			}

			flow.Start(context.Background())
			t.Cleanup(func() {
				flow.StopConsuming()
				flow.Shutdown()
				if err := gateFactory.Close(); err != nil {
					t.Errorf("close gate factory: %v", err)
				}
			})
			dispatched := flow.RequestChannels()[0].Channel

			inFlight := receiveDispatches(t, dispatched, 2)

			done := inFlight[0]
			flow.ResultChannel() <- api.NewHTTPResult(done.PublicRequest, done.InternalRouting, 200, []byte(`{}`))
			inFlight = append(inFlight[1:], receiveDispatches(t, dispatched, 1)...)

			// The backoff keeps the retry parked for the rest of the test.
			flow.RetryChannel() <- pipeline.RetryMessage{
				EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: inFlight[0]},
				BackoffDurationSeconds:   60,
			}
			receiveDispatches(t, dispatched, 1)
		})
	}
}

// receiveDispatches waits for want dispatched requests, then fails when one
// more follows within half a second. Nothing completes meanwhile, so every
// request dispatched so far is still in flight.
func receiveDispatches(t *testing.T, ch <-chan *api.InternalRequest, want int) []*api.InternalRequest {
	t.Helper()
	var got []*api.InternalRequest
	timeout := time.After(5 * time.Second)
	for len(got) < want {
		select {
		case ir := <-ch:
			got = append(got, ir)
		case <-timeout:
			t.Fatalf("dispatched %d requests, want %d", len(got), want)
		}
	}
	select {
	case ir := <-ch:
		t.Fatalf("%s dispatched while 2 generations of %s were in flight (limit 2)", ir.RequestToken, ir.PublicRequest.ReqID())
	case <-time.After(500 * time.Millisecond):
	}
	return got
}
