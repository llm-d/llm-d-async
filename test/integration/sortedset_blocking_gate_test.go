//go:build integration

package integration_test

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
	"github.com/llm-d/llm-d-async/pkg/redis"
	"github.com/llm-d/llm-d-async/producer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A blocking concurrency gate waits for an admitted request to finish. A poll
// that reads more requests than the gate has slots must hand the admitted ones
// to the workers first, or it waits for a slot that only it could free.
func TestSortedSetBlockingGate_BacklogLargerThanLimitIsDispatched(t *testing.T) {
	const limit, requests = 2, 6
	for name, opts := range map[string][]producer.ProducerOption{
		"inline payloads": nil,
		"payload keys":    {producer.WithPayloadKeys()},
	} {
		t.Run(name, func(t *testing.T) {
			s := miniredis.RunT(t)
			cfg := sortedSetCfg(s.Addr(), "http://gateway.invalid", 0, 0)
			cfg.Queues[0].GateType = "local-max-concurrency"
			cfg.Queues[0].GateParams = map[string]any{"limit": limit, "gating_mode": "blocking"}
			flow, err := redis.NewRedisSortedSetFlow(cfg, []pipeline.WorkerPoolConfig{{ID: "default", Workers: limit}},
				flowcontrol.NewGateFactory(""))
			require.NoError(t, err)

			submitter, err := producer.NewRedisSortedSetProducer(producer.RedisSortedSetConfig{
				RedisURL:         "redis://" + s.Addr(),
				RequestQueueName: cfg.Queues[0].QueueName,
				ResultQueueName:  cfg.ResultQueueName,
			}, opts...)
			require.NoError(t, err)
			t.Cleanup(func() { _ = submitter.Close() })
			for i := range requests {
				require.NoError(t, submitter.SubmitRequest(context.Background(), &api.RequestMessage{
					ID:       fmt.Sprintf("r%d", i),
					Created:  time.Now().Unix(),
					Deadline: time.Now().Add(time.Hour).Unix(),
					Payload:  json.RawMessage(`{"model":"test","prompt":"hello"}`),
				}))
			}

			flow.Start(context.Background())
			t.Cleanup(func() {
				flow.StopConsuming()
				flow.Shutdown()
			})

			for i := range requests {
				select {
				case ir := <-flow.RequestChannels()[0].Channel:
					flow.ResultChannel() <- api.NewHTTPResult(ir.PublicRequest, ir.InternalRouting, 200, []byte(`{}`))
				case <-time.After(5 * time.Second):
					assert.Failf(t, "the queue stopped dispatching", "%d of %d requests reached the workers", i, requests)
					return
				}
			}
		})
	}
}
