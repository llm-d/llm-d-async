package redis

import (
	"sync"
	"time"

	"github.com/llm-d/llm-d-async/api"
)

// requestTimeSamples is how many finished requests requestTimes looks back on.
const requestTimeSamples = 128

// requestTimes records how the last requestTimeSamples dispatched requests of
// a queue ended, to estimate how long before its deadline a request must be
// dispatched to meet it. The zero value is ready to use.
type requestTimes struct {
	mu      sync.Mutex
	samples [requestTimeSamples]requestTime
	n       int // samples recorded so far
}

type requestTime struct {
	// d is the time from claim to result of a request that completed, and the
	// time left at claim of a request that missed its deadline.
	d      time.Duration
	missed bool
}

func (t *requestTimes) record(d time.Duration, missed bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.samples[t.n%requestTimeSamples] = requestTime{d: d, missed: missed}
	t.n++
}

// needed returns the longest recent completion plus a quarter, or zero before
// the first sample. While misses outnumber completions, the completions no
// longer show how long a request takes, so it returns at least twice the most
// time a missed request had left. A request that misses its deadline although
// it was dispatched with that much time raises the value again.
func (t *requestTimes) needed() time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	var longest, mostLeft time.Duration
	misses := 0
	samples := t.samples[:min(t.n, requestTimeSamples)]
	for _, s := range samples {
		if s.missed {
			misses++
			mostLeft = max(mostLeft, s.d)
		} else {
			longest = max(longest, s.d)
		}
	}
	need := longest + longest/4
	if misses > len(samples)-misses {
		need = max(need, 2*mostLeft)
	}
	return need
}

// requestTimesOf returns the request times of a live queue, or nil when the
// queue does not set defer_late_requests.
func (r *RedisSortedSetFlow) requestTimesOf(queueID string) *requestTimes {
	r.queueMu.RLock()
	defer r.queueMu.RUnlock()
	entry, ok := r.queues[queueID]
	if !ok || !entry.config.DeferLateRequests {
		return nil
	}
	return &entry.times
}

// recordRequestTime adds a finished request to the request times of the queue
// that claimed it. It reads the claim handle, so it runs before the ack.
func (r *RedisSortedSetFlow) recordRequestTime(result api.ResultMessage) {
	v, _ := r.claimTokens.Load(claimKey(result.ID, result.Routing.RequestToken))
	h, ok := v.(*claimHandle)
	if !ok || h.times == nil {
		return
	}
	now, deadline := time.Now(), time.Unix(int64(h.deadline), 0)
	switch {
	case result.StatusCode >= 200 && result.StatusCode < 300:
		h.times.record(now.Sub(h.claimedAt), false)
	case result.ErrorCode == api.ErrCodeDeadlineExceeded && h.claimedAt.Before(deadline) && !now.Before(deadline):
		// DEADLINE_EXCEEDED also ends a request that expired in the queue and
		// was never dispatched, and one whose attempt ran into request-timeout
		// before the deadline. Neither shows how long a request takes.
		h.times.record(deadline.Sub(h.claimedAt), true)
	}
}
