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

// TestSortedSetFlow_GenerationsOfOneIDHoldTheirOwnReservations is a regression
// test for #621. Five submissions of one request ID are five generations, each
// with its own RequestToken, and a concurrency gate with limit 2 must count
// them as five requests: two are dispatched, then a result frees the slot of
// its own dispatch, then so does a retry, and the fifth stays queued. A second
// result for the finished generation and a result made at dequeue time for an
// in-flight one (no DeliveryToken) free nothing.
func TestSortedSetFlow_GenerationsOfOneIDHoldTheirOwnReservations(t *testing.T) {
	for _, tc := range concurrencyGates() {
		t.Run(tc.name, func(t *testing.T) {
			var reqs []*api.InternalRequest
			for _, token := range []string{"gen-1", "gen-2", "gen-3", "gen-4", "gen-5"} {
				reqs = append(reqs, gatedRequest("job", token, `{"model":"m"}`))
			}
			flow, dispatched := startGatedFlow(t, tc.gate, reqs)

			inFlight := receiveDispatches(t, dispatched, 2)

			done := api.NewHTTPResult(inFlight[0].PublicRequest, inFlight[0].InternalRouting, 200, []byte(`{}`))
			flow.ResultChannel() <- done
			inFlight = append(inFlight[1:], receiveDispatches(t, dispatched, 1)...)

			// The backoff keeps the retry parked for the rest of the test.
			flow.RetryChannel() <- pipeline.RetryMessage{
				EmbelishedRequestMessage: pipeline.EmbelishedRequestMessage{InternalRequest: inFlight[0]},
				BackoffDurationSeconds:   60,
			}
			inFlight = append(inFlight[1:], receiveDispatches(t, dispatched, 1)...)

			flow.ResultChannel() <- done
			live := inFlight[0]
			flow.ResultChannel() <- api.NewCancelledResult(live.PublicRequest, api.InternalRouting{RequestQueueName: "q", RequestToken: live.RequestToken})
			receiveDispatches(t, dispatched, 0)
		})
	}
}

// TestSortedSetFlow_RequestsWithoutTokenHoldTheirOwnReservations covers
// producers that set no RequestToken: three submissions of one ID share the
// ID as their claim key, and the gate (limit 2) must still count each
// dispatch as its own request.
func TestSortedSetFlow_RequestsWithoutTokenHoldTheirOwnReservations(t *testing.T) {
	for _, tc := range concurrencyGates() {
		t.Run(tc.name, func(t *testing.T) {
			var reqs []*api.InternalRequest
			for i := range 3 {
				reqs = append(reqs, gatedRequest("legacy", "", fmt.Sprintf(`{"model":"m","n":%d}`, i)))
			}
			flow, dispatched := startGatedFlow(t, tc.gate, reqs)

			inFlight := receiveDispatches(t, dispatched, 2)
			flow.ResultChannel() <- api.NewHTTPResult(inFlight[0].PublicRequest, inFlight[0].InternalRouting, 200, []byte(`{}`))
			receiveDispatches(t, dispatched, 1)
		})
	}
}

type concurrencyGate struct {
	name string
	gate pipeline.GateConfig
}

// concurrencyGates returns the two concurrency gates of #621, each with limit 2.
func concurrencyGates() []concurrencyGate {
	return []concurrencyGate{
		{"local-max-concurrency", pipeline.GateConfig{GateType: "local-max-concurrency", GateParams: map[string]any{"limit": "2"}}},
		{"redis-quota concurrency", pipeline.GateConfig{GateType: "redis-quota", GateParams: map[string]any{
			"attribute": "userid", "mode": "concurrency", "limit": "2", "prefix": "quota:"}}},
	}
}

func gatedRequest(id, token, payload string) *api.InternalRequest {
	now := time.Now()
	return api.NewInternalRequest(api.InternalRouting{RequestQueueName: "q", RequestToken: token}, &api.RequestMessage{
		ID:       id,
		Created:  now.Unix(),
		Deadline: now.Add(time.Hour).Unix(),
		Payload:  json.RawMessage(payload),
		Metadata: map[string]string{"userid": "tenant-a"},
	})
}

// startGatedFlow queues reqs, in order, on a started sorted-set flow whose
// queue has the given gate, and returns the flow and its dispatch channel.
func startGatedFlow(t *testing.T, gate pipeline.GateConfig, reqs []*api.InternalRequest) (*redis.RedisSortedSetFlow, <-chan *api.InternalRequest) {
	t.Helper()
	s := miniredis.RunT(t)
	if gate.GateType == "redis-quota" {
		gate.GateParams["address"] = s.Addr()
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
			GateConfig:   gate,
		}},
	}
	cfg.ApplyDefaults()
	gateFactory := flowcontrol.NewGateFactory("")
	flow, err := redis.NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: 1}}, gateFactory)
	if err != nil {
		t.Fatalf("create sorted-set flow: %v", err)
	}

	now := time.Now()
	for i, ir := range reqs {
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
	return flow, flow.RequestChannels()[0].Channel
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
		t.Fatalf("%s (token %q) dispatched while 2 requests were in flight (limit 2)", ir.PublicRequest.ReqID(), ir.RequestToken)
	case <-time.After(500 * time.Millisecond):
	}
	return got
}
