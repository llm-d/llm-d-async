package redis

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/metrics"
	"github.com/redis/go-redis/v9"
)

// The kinds of queued entries: what peekGate answers for a request whose ID
// starts with one, and an entry that is no request at all.
const (
	overQuota = "quota"
	gateError = "error"
	admitted  = "ok"
	badEntry  = "unparsable"
)

// peekGate answers by the ID's first word and records the requests it is asked
// about.
type peekGate struct{ asked []string }

func (*peekGate) Budget(context.Context) float64 { return 1 }

func (g *peekGate) Apply(_ context.Context, msg *api.InternalRequest, _ *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	id := msg.PublicRequest.ReqID()
	g.asked = append(g.asked, id)
	switch {
	case strings.HasPrefix(id, overQuota):
		return pipeline.Refuse().WithReason(metrics.ReasonQuotaExhausted), nil
	case strings.HasPrefix(id, gateError):
		return pipeline.Verdict{}, errors.New("gate backend is down")
	}
	return pipeline.Continue(), nil
}

// closingGate admits requests until its slots are used, as a gate that limits
// the whole queue or pool does.
type closingGate struct{ slots int }

func (*closingGate) Budget(context.Context) float64 { return 1 }

func (g *closingGate) Apply(context.Context, *api.InternalRequest, *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	if g.slots == 0 {
		return pipeline.Refuse(), nil
	}
	g.slots--
	return pipeline.Continue(), nil
}

// failCommands fails every command that carries the argument part arg.
type failCommands struct {
	commandLog
	arg string
}

func (h *failCommands) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return h.commandLog.ProcessHook(func(ctx context.Context, cmd redis.Cmder) error {
		if h.arg != "" && slices.ContainsFunc(cmd.Args(), func(arg any) bool {
			s, ok := arg.(string)
			return ok && strings.Contains(s, h.arg)
		}) {
			err := errors.New("connection lost")
			cmd.SetErr(err)
			return err
		}
		return next(ctx, cmd)
	})
}

// repeatKind returns n times kind.
func repeatKind(kind string, n int) []string { return slices.Repeat([]string{kind}, n) }

// pollOnce queues one entry per kind, with the ID <kind>-<position>, runs one
// poll and returns the IDs it dispatched and the pages it read.
func pollOnce(t *testing.T, batchSize int, gate, poolGate pipeline.Gate, failArg string, kinds ...string) (dispatched []string, pages int) {
	t.Helper()
	s, rdb, ctx, cancel := setupTest(t)
	defer s.Close()
	defer rdb.Close() // nolint:errcheck
	defer cancel()

	const queue = "peek-queue"
	for i, kind := range kinds {
		id := fmt.Sprintf("%s-%d", kind, i)
		member := id
		if kind != badEntry {
			member = envelopeJSON(api.RequestMessage{
				ID: id, Deadline: time.Now().Add(time.Hour).Unix(),
				Metadata: map[string]string{"team": kind}, Payload: testPayload(map[string]any{"model": "test"}),
			})
		}
		if err := rdb.ZAdd(ctx, queue, redis.Z{Score: float64(i), Member: member}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	hook := &failCommands{arg: failArg}
	rdb.AddHook(hook)
	flow := &RedisSortedSetFlow{
		rdb: rdb, batchSize: batchSize, claimLeaseTTL: time.Minute, cancellationChecker: &countingCancellationChecker{},
	}
	if poolGate != nil {
		flow.RegisterPreClaimPoolGate("pool", poolGate)
	}
	msgs := make(chan *api.InternalRequest, len(kinds))

	flow.processMessagesWithConfig(ctx, msgs, queue, "q", gate, logr.Discard(), SortedSetQueueConfig{WorkerPoolID: "pool"})

	close(msgs)
	for msg := range msgs {
		dispatched = append(dispatched, msg.PublicRequest.ReqID())
	}
	return dispatched, hook.count("zrange")
}

// Requests over their quota must not take the poll's slots (#619). The poll
// reads on, in deadline order, until ten entries have left the queue: here nine
// requests and the entry it cannot parse.
func TestSortedSetFlow_PollFillsBatchPastRequestsOverQuota(t *testing.T) {
	kinds := slices.Concat([]string{badEntry}, repeatKind(overQuota, 5), repeatKind(admitted, 3),
		repeatKind(overQuota, 12), repeatKind(admitted, 20))
	gate := &peekGate{}

	got, pages := pollOnce(t, 10, gate, nil, "", kinds...)

	want := []string{"ok-6", "ok-7", "ok-8", "ok-21", "ok-22", "ok-23", "ok-24", "ok-25", "ok-26"}
	if !slices.Equal(got, want) || pages != 3 {
		t.Fatalf("one poll dispatched %v from %d pages, want %v from 3", got, pages, want)
	}
	if len(gate.asked) != 26 || len(slices.Compact(slices.Sorted(slices.Values(gate.asked)))) != 26 {
		t.Fatalf("the gate was asked about %v, want each of the first 26 requests once", gate.asked)
	}
}

func TestSortedSetFlow_PollReadsAtMostMaxPeekPages(t *testing.T) {
	for _, tt := range []struct {
		name  string
		ahead int
		want  []string
	}{
		{name: "last_entry_of_the_last_page", ahead: 10*maxPeekPages - 1, want: []string{"ok-99"}},
		{name: "first_entry_behind_it", ahead: 10 * maxPeekPages},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, pages := pollOnce(t, 10, &peekGate{}, nil, "", append(repeatKind(overQuota, tt.ahead), admitted)...)

			if !slices.Equal(got, tt.want) || pages != maxPeekPages {
				t.Fatalf("one poll dispatched %v from %d pages, want %v from %d", got, pages, tt.want, maxPeekPages)
			}
		})
	}
}

// Only a used-up quota says that the entries behind can still be admitted. All
// other entries that stay in the queue end the poll with their page.
func TestSortedSetFlow_PollEndsWithThePage(t *testing.T) {
	behind := repeatKind(admitted, 8)
	onlyReserved := func() pipeline.Gate {
		return &stubBandPoolGate{allow: func(band string) bool { return band == "reserved:default" }}
	}
	for _, tt := range []struct {
		name     string
		gate     pipeline.Gate
		poolGate pipeline.Gate
		failArg  string
		kinds    []string
		want     []string
	}{
		{name: "closed_gate", gate: &closingGate{}, kinds: behind},
		{name: "gate_out_of_slots", gate: &closingGate{slots: 1}, kinds: behind, want: []string{"ok-0"}},
		{
			name: "refused_pool_band", gate: pipeline.ConstOpenGate(), poolGate: onlyReserved(),
			kinds: behind,
		},
		{
			name: "refused_pool_band_of_one_team", gate: &stubScopedClassifyingGate{limit: 1}, poolGate: onlyReserved(),
			kinds: append(repeatKind("team-a", 4), "team-b"), want: []string{"team-a-0"},
		},
		{
			name: "over_quota_and_gate_error", gate: &peekGate{},
			kinds: append([]string{overQuota, gateError}, behind...), want: []string{"ok-2", "ok-3"},
		},
		{
			name: "over_quota_and_failed_claim", gate: &peekGate{}, failArg: "ok-1",
			kinds: append([]string{overQuota}, behind...), want: []string{"ok-2", "ok-3"},
		},
		{
			name: "over_quota_and_failed_removal", gate: &peekGate{}, failArg: badEntry,
			kinds: append([]string{badEntry, overQuota}, behind...), want: []string{"ok-2", "ok-3"},
		},
		{
			name: "over_quota_in_a_short_page", gate: &peekGate{},
			kinds: []string{overQuota, admitted, admitted}, want: []string{"ok-1", "ok-2"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, pages := pollOnce(t, 4, tt.gate, tt.poolGate, tt.failArg, tt.kinds...)

			if !slices.Equal(got, tt.want) || pages != 1 {
				t.Fatalf("one poll dispatched %v from %d pages, want %v from 1", got, pages, tt.want)
			}
		})
	}
}

// Payloads stored under their own keys are read once per poll, for the requests
// of all pages, and not for a refused one.
func TestSortedSetFlow_PollFetchesThePayloadsOfAllPagesTogether(t *testing.T) {
	_, rdb, ctx, cancel := setupTest(t)
	defer cancel()
	defer rdb.Close() // nolint:errcheck
	const queue = "pointer-queue"
	want := map[string]string{"ok-1": `{"prompt":"1"}`, "ok-4": `{"prompt":"4"}`}
	for i, kind := range []string{overQuota, admitted, overQuota, overQuota, admitted} {
		id := fmt.Sprintf("%s-%d", kind, i)
		ir := queuePointerRequest(t, ctx, rdb, queue, id, fmt.Sprintf(`{"prompt":"%d"}`, i))
		member, err := encodeRequest(ir)
		if err != nil {
			t.Fatal(err)
		}
		if err := rdb.ZAdd(ctx, queue, redis.Z{Score: float64(i), Member: string(member)}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	log := &commandLog{}
	rdb.AddHook(log)
	flow := &RedisSortedSetFlow{rdb: rdb, batchSize: 2, claimLeaseTTL: time.Minute, resultChannel: make(chan api.ResultMessage, 2)}
	msgs := make(chan *api.InternalRequest, 5)

	flow.processMessagesWithConfig(ctx, msgs, queue, "q", &peekGate{}, logr.Discard(), SortedSetQueueConfig{})

	close(msgs)
	got := map[string]string{}
	for msg := range msgs {
		got[msg.PublicRequest.ReqID()] = string(msg.PublicRequest.ReqPayload())
	}
	if len(got) != 2 || got["ok-1"] != want["ok-1"] || got["ok-4"] != want["ok-4"] {
		t.Fatalf("dispatched payloads %v, want %v", got, want)
	}
	if n := log.count("mget"); n != 1 {
		t.Fatalf("MGET issued %d times, want 1 for all pages", n)
	}
}
