package sqlflow

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/producer-sql/sqlqueue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFlow_ConcurrentOnUndeliveredAndShutdownJoin(t *testing.T) {
	retiredCh := make(chan struct{})
	rt := &queueRuntime{retiredCh: retiredCh}
	f := &Flow{queues: []*queueRuntime{rt}}

	const total = 64
	var released atomic.Int64
	irs := make([]*api.InternalRequest, total)
	for i := range total {
		stamp := sqlqueue.Stamp{
			Key:     sqlqueue.Key{ID: fmt.Sprintf("req-%d", i), Token: fmt.Sprintf("tok-%d", i)},
			Attempt: int64(i%3 + 1),
		}
		irs[i] = api.NewInternalRequest(api.InternalRouting{
			RequestToken:    stamp.Token,
			DispatchAttempt: stamp.Attempt,
		}, &api.RequestMessage{ID: stamp.ID, Created: 1, Deadline: 9999999999})
		f.trackGateReleases(stamp, []pipeline.GateReleaseFunc{func() { released.Add(1) }})
		f.dispatched.Store(stamp, rt)
	}

	var wg sync.WaitGroup
	for i := range total / 2 {
		for range 3 {
			wg.Add(1)
			go func(ir *api.InternalRequest) {
				defer wg.Done()
				f.enqueueUndelivered(ir)
			}(irs[i])
		}
	}
	wg.Wait()

	rt.closeRetired()
	select {
	case <-retiredCh:
	default:
		t.Fatal("retiredCh must be closed by closeRetired")
	}
	f.shutdownUndelivered()

	assert.EqualValues(t, total, released.Load(), "every gate reservation must release strictly once across async drain and shutdown sweep")
	remaining := 0
	f.dispatched.Range(func(_, _ any) bool {
		remaining++
		return true
	})
	assert.Zero(t, remaining, "shutdown sweep must clear all dispatched records")
	remRel := 0
	f.activeReleases.Range(func(_, _ any) bool {
		remRel++
		return true
	})
	assert.Zero(t, remRel, "shutdown sweep must clear all activeReleases records")
}

func TestDoubleShutdown_SQLSequentialAndConcurrent(t *testing.T) {
	rt := &queueRuntime{retiredCh: make(chan struct{})}
	f := &Flow{queues: []*queueRuntime{rt}}
	stamp := sqlqueue.Stamp{Key: sqlqueue.Key{ID: "dbl", Token: "tok"}, Attempt: 1}
	ir := api.NewInternalRequest(api.InternalRouting{RequestToken: stamp.Token, DispatchAttempt: stamp.Attempt},
		&api.RequestMessage{ID: stamp.ID, Created: 1, Deadline: 9999999999})
	var released atomic.Int64
	f.trackGateReleases(stamp, []pipeline.GateReleaseFunc{func() { released.Add(1) }})
	f.dispatched.Store(stamp, rt)
	f.enqueueUndelivered(ir)

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			require.NotPanics(t, f.shutdownUndelivered)
		}()
	}
	wg.Wait()
	require.NotPanics(t, f.shutdownUndelivered)
	assert.EqualValues(t, 1, released.Load())
}
