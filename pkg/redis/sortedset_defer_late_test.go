package redis

import (
	"context"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-logr/logr"
	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	redislib "github.com/redis/go-redis/v9"
)

func deferLateQueue(id string) SortedSetQueueConfig {
	q := testQueue(id)
	q.DeferLateRequests = true
	return q
}

// pushWithDeadlines queues one request per entry in one command, so a poll
// sees all of them or none. IDs map to deadlines in Unix seconds.
func pushWithDeadlines(t *testing.T, flow *RedisSortedSetFlow, queue string, deadlines map[string]int64) {
	t.Helper()
	members := make([]redislib.Z, 0, len(deadlines))
	for id, deadline := range deadlines {
		member := envelopeJSON(api.RequestMessage{ID: id, Created: 1, Deadline: deadline})
		members = append(members, redislib.Z{Score: float64(deadline), Member: member})
	}
	if err := flow.rdb.ZAdd(context.Background(), queue, members...).Err(); err != nil {
		t.Fatalf("zadd: %v", err)
	}
}

func receive(t *testing.T, ch chan *api.InternalRequest) *api.InternalRequest {
	t.Helper()
	select {
	case ir := <-ch:
		return ir
	case <-time.After(5 * time.Second):
		t.Fatal("no request was dispatched in 5s")
		return nil
	}
}

// finish sends a result and waits until the flow has recorded it.
func finish(t *testing.T, flow *RedisSortedSetFlow, result api.ResultMessage) {
	t.Helper()
	flow.ResultChannel() <- result
	if err := flow.rdb.BLPop(context.Background(), 5*time.Second, flow.defaultResultQueueName).Err(); err != nil {
		t.Fatalf("result of %s: %v", result.ID, err)
	}
}

func TestSortedSetFlow_PeekOrder(t *testing.T) {
	now := time.Unix(1_800_000_000, 400_000_000) // at(n) has n-0.4s left
	at := func(second int64) int64 { return now.Unix() + second }
	byDeadline := math.Inf(1)
	tests := []struct {
		name           string
		need           time.Duration
		batchSize      int
		deadlines      map[string]int64
		want           []string
		wantInTimeFrom float64
	}{
		{
			name:           "by_deadline_when_the_needed_time_is_unknown",
			batchSize:      3,
			deadlines:      map[string]int64{"expired": at(-1), "late": at(3), "ok1": at(6), "ok2": at(7)},
			want:           []string{"expired", "late", "ok1"},
			wantInTimeFrom: byDeadline,
		},
		{
			name:           "late_requests_keep_their_place_while_the_next_has_twice_the_needed_time",
			need:           5 * time.Second,
			batchSize:      2,
			deadlines:      map[string]int64{"late": at(3), "ok1": at(11), "ok2": at(12)},
			want:           []string{"late", "ok1"},
			wantInTimeFrom: byDeadline,
		},
		{
			name:           "late_requests_go_last_when_the_next_has_less",
			need:           5 * time.Second,
			batchSize:      2,
			deadlines:      map[string]int64{"late": at(3), "ok1": at(10), "ok2": at(100), "ok3": at(101)},
			want:           []string{"ok1", "ok2", "late"},
			wantInTimeFrom: float64(at(6)),
		},
		{
			name:           "late_requests_alone_go_by_deadline",
			need:           5 * time.Second,
			batchSize:      3,
			deadlines:      map[string]int64{"late1": at(0), "late2": at(3)},
			want:           []string{"late1", "late2"},
			wantInTimeFrom: byDeadline,
		},
		{
			name:           "expired_entries_come_first",
			need:           5 * time.Second,
			batchSize:      3,
			deadlines:      map[string]int64{"expired": at(-1), "late": at(0), "ok1": at(6), "ok2": at(7), "ok3": at(8), "ok4": at(9)},
			want:           []string{"expired", "ok1", "ok2", "ok3", "late"},
			wantInTimeFrom: float64(at(6)),
		},
		{
			name:           "a_request_with_exactly_the_needed_time_is_in_time",
			need:           4600 * time.Millisecond,
			batchSize:      2,
			deadlines:      map[string]int64{"late": at(4), "exact": at(5)},
			want:           []string{"exact", "late"},
			wantInTimeFrom: float64(at(5)),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			flow := reconfigureTestFlow(t, miniredis.RunT(t))
			pushWithDeadlines(t, flow, "q", tt.deadlines)

			zs, inTimeFrom, err := flow.peek(context.Background(), "q", tt.batchSize, now, tt.need)
			if err != nil {
				t.Fatal(err)
			}
			got := make([]string, len(zs))
			for i, z := range zs {
				ir, _, _ := flow.parseMessage(z.Member.(string), logr.Discard())
				got[i] = ir.PublicRequest.ReqID()
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("peek returned %v, want %v", got, tt.want)
			}
			if inTimeFrom != tt.wantInTimeFrom {
				t.Errorf("inTimeFrom = %v, want %v", inTimeFrom, tt.wantInTimeFrom)
			}
		})
	}
}

// refuseNamedGate refuses the requests it names.
type refuseNamedGate map[string]bool

func (refuseNamedGate) Budget(context.Context) float64 { return 1 }

func (g refuseNamedGate) Apply(_ context.Context, msg *api.InternalRequest, _ *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	if g[msg.PublicRequest.ReqID()] {
		return pipeline.Refuse(), nil
	}
	return pipeline.Continue(), nil
}

// The queue needs 5s, so x, y and z are late with 3s to 4s left. A poll
// dispatches at most five requests.
func TestSortedSetFlow_DeferLateRequestsInOnePoll(t *testing.T) {
	late := []string{"x", "y", "z"}
	tests := []struct {
		name       string
		inTime     []string
		inTimeLeft int64
		refuse     refuseNamedGate
		want       []string
	}{
		{"others_fill_the_batch", []string{"a", "b", "c", "d", "e"}, 8, nil, []string{"a", "b", "c", "d", "e"}},
		{"late_ones_take_what_is_left", []string{"a", "b", "c"}, 8, nil, []string{"a", "b", "c", "x", "y"}},
		{"late_ones_take_the_places_of_refused_ones", []string{"a", "b", "c", "d", "e"}, 8, refuseNamedGate{"a": true, "c": true}, []string{"b", "d", "e", "x", "y"}},
		{"late_ones_go_first_when_the_others_can_wait", []string{"a", "b", "c", "d", "e"}, 100, nil, []string{"x", "y", "z", "a", "b"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			flow := reconfigureTestFlow(t, miniredis.RunT(t), deferLateQueue("q"))
			flow.queues["q"].times.record(4*time.Second, false)
			now, deadlines := time.Now().Unix(), map[string]int64{}
			for _, id := range tt.inTime {
				deadlines[id] = now + tt.inTimeLeft
			}
			for _, id := range late {
				deadlines[id] = now + 4
			}
			pushWithDeadlines(t, flow, "q-queue", deadlines)

			requests := make(chan *api.InternalRequest, len(deadlines))
			flow.processMessages(context.Background(), requests, "q-queue", "q", tt.refuse, logr.Discard())
			close(requests)
			var got []string
			for ir := range requests {
				got = append(got, ir.PublicRequest.ReqID())
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("dispatched %v, want %v", got, tt.want)
			}
		})
	}
}

// Five requests with 3s to 4s left go ahead of a late one in a queue that
// needs 2s. The worker is busy for 2.1s after taking the first, so the second
// is already waiting on the channel. By then the other three are late too, and
// the poll ends without dispatching them or the one behind them.
func TestSortedSetFlow_DeferLateRequestsAtDispatch(t *testing.T) {
	flow := reconfigureTestFlow(t, miniredis.RunT(t), deferLateQueue("q"))
	flow.queues["q"].times.record(time.Second, true)
	deadline := time.Now().Unix() + 4
	pushWithDeadlines(t, flow, "q-queue", map[string]int64{"a": deadline, "b": deadline, "c": deadline, "d": deadline, "e": deadline, "late": deadline - 2})

	requests := make(chan *api.InternalRequest)
	var got []string
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ir := range requests {
			got = append(got, ir.PublicRequest.ReqID())
			if len(got) == 1 {
				time.Sleep(2100 * time.Millisecond)
			}
		}
	}()
	flow.processMessages(context.Background(), requests, "q-queue", "q", noopGate(), logr.Discard())
	close(requests)
	<-done

	if want := []string{"a", "b"}; !slices.Equal(got, want) {
		t.Errorf("dispatched %v, want %v", got, want)
	}
	if pending := flow.rdb.ZCard(context.Background(), "q-queue").Val(); pending != 4 {
		t.Errorf("%d requests are pending, want 4", pending)
	}
}

// A request dispatched with just under 2s left misses its deadline, so the
// queue needs just under 4s. A request with 5s left then goes ahead of one
// with 2s left, and without the option it does not.
func TestSortedSetFlow_DeferLateRequestsAfterMiss(t *testing.T) {
	tests := []struct {
		name  string
		queue SortedSetQueueConfig
		want  []string
	}{
		{"option_off", testQueue("q"), []string{"short", "long"}},
		{"option_on", deferLateQueue("q"), []string{"long", "short"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			flow := reconfigureTestFlow(t, miniredis.RunT(t), tt.queue)
			flow.Start(context.Background())
			defer flow.Shutdown()
			defer flow.StopConsuming()
			requests := flow.RequestChannels()[0].Channel

			start := time.Now().Truncate(time.Second).Add(time.Second)
			time.Sleep(time.Until(start))
			pushWithDeadlines(t, flow, "q-queue", map[string]int64{"first": start.Unix() + 2})
			first := receive(t, requests)
			time.Sleep(time.Until(start.Add(2 * time.Second)))
			finish(t, flow, api.NewDeadlineExceededResult(first.PublicRequest, first.InternalRouting))

			pushWithDeadlines(t, flow, "q-queue", map[string]int64{"short": start.Unix() + 4, "long": start.Unix() + 7})
			got := []string{receive(t, requests).PublicRequest.ReqID(), receive(t, requests).PublicRequest.ReqID()}
			if !slices.Equal(got, tt.want) {
				t.Errorf("dispatched %v, want %v", got, tt.want)
			}
		})
	}
}

// A request that was in flight when its queue was replaced counts for the
// queue that dispatched it, not for the new one with the same ID.
func TestSortedSetFlow_RequestTimesStayWithTheReplacedQueue(t *testing.T) {
	flow := reconfigureTestFlow(t, miniredis.RunT(t), deferLateQueue("q"))
	flow.Start(context.Background())
	defer flow.Shutdown()
	defer flow.StopConsuming()
	old := flow.queues["q"]
	pushWithDeadlines(t, flow, "q-queue", map[string]int64{"r": time.Now().Unix() + 100})
	r := receive(t, old.data.channel.Channel)

	replacement := deferLateQueue("q")
	replacement.IGWBaseURL = "http://other-gw"
	if _, err := flow.ReconfigureQueues([]SortedSetQueueConfig{replacement}, nil); err != nil {
		t.Fatalf("reconfigure failed: %v", err)
	}
	finish(t, flow, api.NewHTTPResult(r.PublicRequest, r.InternalRouting, 200, nil))

	if got := old.times.needed(); got == 0 {
		t.Error("the queue that dispatched the request did not record it")
	}
	if got := flow.queues["q"].times.needed(); got != 0 {
		t.Errorf("the new queue needs %v, want 0", got)
	}
}

// The queue starts with a 4s completion and a miss that had 10s left, so it
// needs 5s. One more completion of 8s makes that 10s, and one more miss makes
// misses the majority and that 20s.
func TestSortedSetFlow_RecordRequestTime(t *testing.T) {
	now := time.Now()
	past := &api.RequestMessage{ID: "r", Deadline: now.Unix() - 1}
	ahead := &api.RequestMessage{ID: "r", Deadline: now.Unix() + 60}
	tests := []struct {
		name      string
		claimedAt time.Time
		request   *api.RequestMessage
		result    api.ResultMessage
		want      time.Duration
	}{
		{"completed", now.Add(-8 * time.Second), ahead, api.NewHTTPResult(ahead, api.InternalRouting{}, 200, nil), 10 * time.Second},
		{"missed_its_deadline", now.Add(-8 * time.Second), past, api.NewDeadlineExceededResult(past, api.InternalRouting{}), 20 * time.Second},
		{"attempt_timed_out_before_the_deadline", now.Add(-8 * time.Second), ahead, api.NewDeadlineExceededResult(ahead, api.InternalRouting{}), 5 * time.Second},
		{"expired_in_the_queue", now, past, api.NewDeadlineExceededResult(past, api.InternalRouting{}), 5 * time.Second},
		{"rejected_with_400", now.Add(-8 * time.Second), ahead, api.NewHTTPResult(ahead, api.InternalRouting{}, 400, nil), 5 * time.Second},
		{"cancelled_after_the_deadline", now.Add(-8 * time.Second), past, api.NewCancelledResult(past, api.InternalRouting{}), 5 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			flow := reconfigureTestFlow(t, miniredis.RunT(t))
			times := &requestTimes{}
			times.record(4*time.Second, false)
			times.record(10*time.Second, true)
			flow.claimTokens.Store(claimKey("r", ""), &claimHandle{deadline: float64(tt.request.Deadline), claimedAt: tt.claimedAt, times: times})

			flow.recordRequestTime(tt.result)

			if got := times.needed().Round(time.Second); got != tt.want {
				t.Errorf("needed() = %v, want %v", got, tt.want)
			}
		})
	}
}
