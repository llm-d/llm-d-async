/*
Copyright 2026 The llm-d Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package continuation

import (
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
)

// sseStream renders frames as an SSE body. Each frame becomes one `data:` line
// followed by a blank line; a frame of "[DONE]" sends the terminal marker.
func sseStream(frames ...string) io.Reader {
	var b strings.Builder
	for _, f := range frames {
		b.WriteString("data: ")
		b.WriteString(f)
		b.WriteString("\n\n")
	}
	return strings.NewReader(b.String())
}

// consume feeds frames to a fresh accumulator for endpoint and returns it with
// the error ConsumeStream reported.
func consume(endpoint Endpoint, prior *State, opts Options, frames ...string) (*Accumulator, error) {
	a := NewAccumulator(endpoint, prior, opts)
	return a, a.ConsumeStream(sseStream(frames...), nil)
}

func TestNewAccumulatorStartsAFreshAttemptFromAPriorState(t *testing.T) {
	prior := &State{
		Endpoint:     EndpointChatCompletions,
		Attempt:      2,
		Completed:    true,
		Capped:       true,
		FinishReason: "length",
		Status:       "incomplete",
		Text:         "so far",
		Reasoning:    "thought",
		ToolCalls:    []ChatToolCall{{ID: "call_1"}},
		Usage:        UsageState{OriginalPromptTokens: 10, GeneratedTokens: 400},
	}
	a := NewAccumulator(EndpointChatCompletions, prior, Options{})
	got := a.FinalState()

	// The markers of the attempt that ended must not describe the new one.
	if got.Completed || got.Capped {
		t.Errorf("Completed = %v, Capped = %v, want both false", got.Completed, got.Capped)
	}
	for name, value := range map[string]string{
		"FinishReason": got.FinishReason, "Status": got.Status, "IncompleteReason": got.IncompleteReason,
	} {
		if value != "" {
			t.Errorf("%s = %q, want empty on a new attempt", name, value)
		}
	}
	if len(got.ToolCalls) != 0 {
		t.Errorf("ToolCalls = %v, want none: a new attempt restarts them", got.ToolCalls)
	}
	if got.Attempt != 3 {
		t.Errorf("Attempt = %d, want 3", got.Attempt)
	}

	// The output produced so far, and what it cost, must carry over.
	if got.Text != "so far" || got.Reasoning != "thought" {
		t.Errorf("Text = %q, Reasoning = %q, want the prior output carried over", got.Text, got.Reasoning)
	}
	if got.Usage.GeneratedTokens != 400 || got.Usage.OriginalPromptTokens != 10 {
		t.Errorf("Usage = %+v, want the prior counts carried over", got.Usage)
	}

	// The prior state belongs to the caller and must not be written through.
	if prior.Attempt != 2 || !prior.Completed || prior.FinishReason != "length" {
		t.Error("NewAccumulator mutated the prior state it was given")
	}
}

func TestNewAccumulatorAdoptsTheEndpointWhenThePriorStateHasNone(t *testing.T) {
	a := NewAccumulator(EndpointResponses, &State{Text: "partial"}, Options{})
	if got := a.FinalState().Endpoint; got != EndpointResponses {
		t.Errorf("Endpoint = %q, want %q", got, EndpointResponses)
	}
}

func TestFeedEventRejectsAnUnknownEndpoint(t *testing.T) {
	a := NewAccumulator(Endpoint("/v1/embeddings"), nil, Options{})
	err := a.FeedEvent(SSEEvent{Data: []byte("{}")})
	if !errors.Is(err, ErrUnsupportedEndpoint) {
		t.Fatalf("FeedEvent() error = %v, want ErrUnsupportedEndpoint", err)
	}
}

func TestConsumeStreamCollectsACompletedCompletionsStream(t *testing.T) {
	a, err := consume(EndpointCompletions, nil, Options{},
		`{"id":"cmpl-1","model":"m","created":17,"system_fingerprint":"fp","service_tier":"default","choices":[{"index":0,"text":"Hello"}]}`,
		`{"choices":[{"index":0,"text":" world"}]}`,
		`{"choices":[{"index":0,"text":"","finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":2}}`,
		"[DONE]",
	)
	if err != nil {
		t.Fatalf("ConsumeStream() error = %v", err)
	}
	got := a.FinalState()
	if !got.Completed {
		t.Error("Completed = false, want true")
	}
	if got.Text != "Hello world" {
		t.Errorf("Text = %q, want %q", got.Text, "Hello world")
	}
	if got.FinishReason != "stop" {
		t.Errorf("FinishReason = %q, want stop", got.FinishReason)
	}
	if got.ResponseID != "cmpl-1" || got.Model != "m" || got.Created != 17 {
		t.Errorf("envelope = %q/%q/%d, want cmpl-1/m/17", got.ResponseID, got.Model, got.Created)
	}
	if got.SystemFingerprint != "fp" || got.ServiceTier != "default" {
		t.Errorf("fingerprint = %q, tier = %q, want fp/default", got.SystemFingerprint, got.ServiceTier)
	}
	if got.Usage.OriginalPromptTokens != 5 || got.Usage.GeneratedTokens != 2 {
		t.Errorf("Usage = %+v, want 5 prompt and 2 completion tokens", got.Usage)
	}
}

func TestConsumeStreamCollectsACompletedChatStream(t *testing.T) {
	a, err := consume(EndpointChatCompletions, nil, Options{},
		`{"id":"chatcmpl-1","model":"m","choices":[{"index":0,"delta":{"role":"assistant","reasoning_content":"thinking"}}]}`,
		`{"choices":[{"index":0,"delta":{"content":"the answer"}}]}`,
		`{"choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":8,"completion_tokens":4,"completion_tokens_details":{"reasoning_tokens":3}}}`,
		"[DONE]",
	)
	if err != nil {
		t.Fatalf("ConsumeStream() error = %v", err)
	}
	got := a.FinalState()
	if got.Text != "the answer" {
		t.Errorf("Text = %q, want %q", got.Text, "the answer")
	}
	if got.Reasoning != "thinking" {
		t.Errorf("Reasoning = %q, want %q", got.Reasoning, "thinking")
	}
	if got.Usage.ReasoningTokens != 3 {
		t.Errorf("ReasoningTokens = %d, want 3", got.Usage.ReasoningTokens)
	}
}

func TestConsumeStreamCollectsToolCallsInIndexOrder(t *testing.T) {
	// Arguments arrive as fragments across chunks, and the indices are not
	// necessarily seen in order.
	a, err := consume(EndpointChatCompletions, nil, Options{},
		`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"id":"call_b","type":"function","function":{"name":"second"}}]}}]}`,
		`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_a","type":"function","function":{"name":"first","arguments":"{\"x\":"}}]}}]}`,
		`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1}"}}]}}]}`,
		`{"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`,
		"[DONE]",
	)
	if err != nil {
		t.Fatalf("ConsumeStream() error = %v", err)
	}
	got := a.FinalState()
	if len(got.ToolCalls) != 2 {
		t.Fatalf("len(ToolCalls) = %d, want 2", len(got.ToolCalls))
	}
	if got.ToolCalls[0].ID != "call_a" || got.ToolCalls[1].ID != "call_b" {
		t.Errorf("tool call order = %q, %q, want call_a then call_b", got.ToolCalls[0].ID, got.ToolCalls[1].ID)
	}
	if got.ToolCalls[0].Function.Arguments != `{"x":1}` {
		t.Errorf("arguments = %q, want the fragments joined", got.ToolCalls[0].Function.Arguments)
	}
}

func TestConsumeStreamCollectsACompletedResponsesStream(t *testing.T) {
	a, err := consume(EndpointResponses, nil, Options{},
		`{"type":"response.created","response":{"id":"resp_1","model":"m","created_at":17}}`,
		`{"type":"response.output_item.added","output_index":0,"item":{"id":"msg_1","type":"message","role":"assistant"}}`,
		`{"type":"response.output_text.delta","output_index":0,"item_id":"msg_1","delta":"hello"}`,
		`{"type":"response.output_item.done","output_index":0,"item":{"id":"msg_1","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"hello"}]}}`,
		`{"type":"response.completed","response":{"id":"resp_1","status":"completed","usage":{"input_tokens":6,"output_tokens":1}}}`,
	)
	if err != nil {
		t.Fatalf("ConsumeStream() error = %v", err)
	}
	got := a.FinalState()
	if !got.Completed {
		t.Error("Completed = false, want true")
	}
	if got.Status != "completed" {
		t.Errorf("Status = %q, want completed", got.Status)
	}
	if got.ResponseID != "resp_1" {
		t.Errorf("ResponseID = %q, want resp_1", got.ResponseID)
	}
	if len(got.CompletedItems) != 1 {
		t.Fatalf("len(CompletedItems) = %d, want 1", len(got.CompletedItems))
	}
	if got.CompletedItems[0].ID != "msg_1" {
		t.Errorf("item id = %q, want msg_1", got.CompletedItems[0].ID)
	}
	if got.Usage.OriginalPromptTokens != 6 || got.Usage.GeneratedTokens != 1 {
		t.Errorf("Usage = %+v, want 6 input and 1 output token", got.Usage)
	}
}

func TestConsumeStreamReportsAnIncompleteStream(t *testing.T) {
	tests := []struct {
		name     string
		endpoint Endpoint
		frames   []string
	}{
		{
			name: "completions_cut_before_done", endpoint: EndpointCompletions,
			frames: []string{`{"choices":[{"index":0,"text":"partial"}]}`},
		},
		{
			name: "chat_cut_before_done", endpoint: EndpointChatCompletions,
			frames: []string{`{"choices":[{"index":0,"delta":{"content":"partial"}}]}`},
		},
		{
			name: "responses_cut_before_terminal_event", endpoint: EndpointResponses,
			frames: []string{`{"type":"response.created","response":{"id":"resp_1"}}`},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a, err := consume(tc.endpoint, nil, Options{}, tc.frames...)
			if !errors.Is(err, ErrIncompleteStream) {
				t.Fatalf("ConsumeStream() error = %v, want ErrIncompleteStream", err)
			}
			if a.FinalState().Completed {
				t.Error("Completed = true after an incomplete stream")
			}
		})
	}
}

func TestConsumeStreamSurfacesAnErrorCarriedInAChunk(t *testing.T) {
	tests := []struct {
		name     string
		endpoint Endpoint
		frame    string
	}{
		{
			name: "completions", endpoint: EndpointCompletions,
			frame: `{"error":{"message":"engine died","type":"server_error"}}`,
		},
		{
			name: "chat_completions", endpoint: EndpointChatCompletions,
			frame: `{"error":{"message":"engine died","type":"server_error"}}`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := consume(tc.endpoint, nil, Options{}, tc.frame)
			if !errors.Is(err, ErrStreamError) {
				t.Fatalf("ConsumeStream() error = %v, want ErrStreamError", err)
			}
			if !strings.Contains(err.Error(), "engine died") {
				t.Errorf("error = %q, want it to carry the server's message", err)
			}
		})
	}
}

func TestConsumeStreamSurfacesAnSSEErrorEvent(t *testing.T) {
	// A server that reports the failure as an SSE event rather than inside a
	// chunk: `event: error` names the frame, and its data carries the message.
	body := "event: error\ndata: {\"error\":{\"message\":\"engine died\"}}\n\n"
	a := NewAccumulator(EndpointChatCompletions, nil, Options{})
	err := a.ConsumeStream(strings.NewReader(body), nil)
	if !errors.Is(err, ErrStreamError) {
		t.Fatalf("ConsumeStream() error = %v, want ErrStreamError", err)
	}
	if !strings.Contains(err.Error(), "engine died") {
		t.Errorf("error = %q, want it to carry the server's message", err)
	}
}

func TestConsumeStreamReportsAMalformedChunk(t *testing.T) {
	// A frame that is neither an error event nor valid JSON is a protocol
	// failure, reported as itself rather than as a stream error.
	_, err := consume(EndpointChatCompletions, nil, Options{}, `not json at all`)
	if err == nil {
		t.Fatal("ConsumeStream() error = nil, want a parse failure")
	}
	if errors.Is(err, ErrStreamError) {
		t.Errorf("error = %v, want a parse failure rather than ErrStreamError", err)
	}
	if !strings.Contains(err.Error(), "parse") {
		t.Errorf("error = %q, want it to name the parse failure", err)
	}
}

func TestConsumeStreamStopsAtTheTerminalMarker(t *testing.T) {
	// Anything after [DONE] belongs to no attempt and must not be collected.
	a, err := consume(EndpointCompletions, nil, Options{},
		`{"choices":[{"index":0,"text":"kept"}]}`,
		"[DONE]",
		`{"choices":[{"index":0,"text":" dropped"}]}`,
	)
	if err != nil {
		t.Fatalf("ConsumeStream() error = %v", err)
	}
	if got := a.FinalState().Text; got != "kept" {
		t.Errorf("Text = %q, want %q", got, "kept")
	}
}

func TestConsumeStreamReportsEventsToTheCaller(t *testing.T) {
	var seen int
	a := NewAccumulator(EndpointCompletions, nil, Options{})
	err := a.ConsumeStream(sseStream(
		`{"choices":[{"index":0,"text":"a"}]}`,
		`{"choices":[{"index":0,"text":"b"}]}`,
		"[DONE]",
	), func(SSEEvent) error {
		seen++
		return nil
	})
	if err != nil {
		t.Fatalf("ConsumeStream() error = %v", err)
	}
	if seen != 3 {
		t.Errorf("onEvent calls = %d, want 3", seen)
	}
}

func TestConsumeStreamReturnsACallbackError(t *testing.T) {
	// The caller persists checkpoints from onEvent, so its failure has to stop
	// the stream rather than be swallowed.
	wantErr := errors.New("checkpoint store unavailable")
	a := NewAccumulator(EndpointCompletions, nil, Options{})
	err := a.ConsumeStream(sseStream(`{"choices":[{"index":0,"text":"a"}]}`, "[DONE]"),
		func(SSEEvent) error { return wantErr })
	if !errors.Is(err, wantErr) {
		t.Fatalf("ConsumeStream() error = %v, want the callback's error", err)
	}
}

func TestAttemptDeltaTokensPrefersReportedUsage(t *testing.T) {
	tests := []struct {
		name   string
		frames []string
		want   int
	}{
		{
			name: "counts_chunks_before_usage_arrives",
			frames: []string{
				`{"choices":[{"index":0,"text":"a"}]}`,
				`{"choices":[{"index":0,"text":"b"}]}`,
			},
			want: 2,
		},
		{
			name: "uses_reported_completion_tokens",
			frames: []string{
				`{"choices":[{"index":0,"text":"a"}]}`,
				`{"choices":[{"index":0,"text":"b"}],"usage":{"prompt_tokens":3,"completion_tokens":7}}`,
			},
			want: 7,
		},
		{
			name: "adds_chunks_that_follow_a_usage_frame",
			frames: []string{
				`{"choices":[{"index":0,"text":"a"}],"usage":{"prompt_tokens":3,"completion_tokens":7}}`,
				`{"choices":[{"index":0,"text":"b"}]}`,
			},
			want: 8,
		},
		{
			name: "counts_token_ids_when_the_server_returns_them",
			frames: []string{
				`{"choices":[{"index":0,"text":"abc","token_ids":[1,2,3]}]}`,
			},
			want: 3,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a, _ := consume(EndpointCompletions, nil, Options{}, tc.frames...)
			if got := a.AttemptDeltaTokens(); got != tc.want {
				t.Errorf("AttemptDeltaTokens() = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestAttemptDeltaTokensIgnoresAZeroCompletionCount(t *testing.T) {
	// A server that reports prompt tokens early with completion_tokens 0 must
	// not freeze the count, or the budget is never reduced.
	a, _ := consume(EndpointCompletions, nil, Options{},
		`{"choices":[{"index":0,"text":"a"}],"usage":{"prompt_tokens":50,"completion_tokens":0}}`,
		`{"choices":[{"index":0,"text":"b"}]}`,
		`{"choices":[{"index":0,"text":"c"}]}`,
	)
	if got := a.AttemptDeltaTokens(); got == 0 {
		t.Error("AttemptDeltaTokens() = 0 after a zero completion count froze the counter")
	}
}

func TestCheckpointSnapshotStripsAPartialToolCall(t *testing.T) {
	// A half-streamed tool call cannot be continued, so the checkpoint restarts
	// from the last complete output.
	a, err := consume(EndpointChatCompletions, nil, Options{},
		`{"choices":[{"index":0,"delta":{"content":"before"}}]}`,
		`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"f","arguments":"{\"partial\":"}}]}}]}`,
	)
	if !errors.Is(err, ErrIncompleteStream) {
		t.Fatalf("ConsumeStream() error = %v, want ErrIncompleteStream", err)
	}
	snap := a.CheckpointSnapshot()
	if len(snap.ToolCalls) != 0 {
		t.Errorf("ToolCalls = %v, want none in a checkpoint", snap.ToolCalls)
	}
	if !snap.DroppedPartialToolCall {
		t.Error("DroppedPartialToolCall = false, want true so the caller knows output was discarded")
	}
	if snap.Text != "before" {
		t.Errorf("Text = %q, want the content before the tool call", snap.Text)
	}
}

func TestCheckpointSnapshotCapsAnAttemptAtMaxCheckpointTokens(t *testing.T) {
	frames := make([]string, 0, 12)
	for range 12 {
		frames = append(frames, `{"choices":[{"index":0,"text":"x"}]}`)
	}
	a, err := consume(EndpointCompletions, nil, Options{MaxCheckpointTokens: 4}, frames...)
	if !errors.Is(err, ErrIncompleteStream) {
		t.Fatalf("ConsumeStream() error = %v, want ErrIncompleteStream", err)
	}
	snap := a.CheckpointSnapshot()
	if !snap.Capped {
		t.Error("Capped = false, want true once the cap is reached")
	}
	if len(snap.Text) > 4 {
		t.Errorf("Text = %q, want at most 4 characters under a 4-token cap", snap.Text)
	}
}

func TestCheckpointSnapshotAdvancesOnTheNextAttempt(t *testing.T) {
	// The cap is per attempt: a resumed request must be able to make progress
	// rather than return the same checkpoint forever.
	firstFrames := make([]string, 0, 6)
	for range 6 {
		firstFrames = append(firstFrames, `{"choices":[{"index":0,"text":"a"}]}`)
	}
	first, _ := consume(EndpointCompletions, nil, Options{MaxCheckpointTokens: 4}, firstFrames...)
	firstSnap := first.CheckpointSnapshot()
	if !firstSnap.Capped {
		t.Fatal("Capped = false, want the first attempt capped before resuming from it")
	}

	second, _ := consume(EndpointCompletions, firstSnap, Options{MaxCheckpointTokens: 4},
		`{"choices":[{"index":0,"text":"b"}]}`,
		`{"choices":[{"index":0,"text":"b"}]}`)
	secondSnap := second.CheckpointSnapshot()

	if len(secondSnap.Text) <= len(firstSnap.Text) {
		t.Errorf("second checkpoint text %q is no longer than the first %q",
			secondSnap.Text, firstSnap.Text)
	}
}

func TestCheckpointSnapshotNeverReportsTheAttemptCompleted(t *testing.T) {
	// A checkpoint exists because an attempt did not finish; reporting it as
	// completed would make the caller return truncated output as final.
	a, _ := consume(EndpointCompletions, nil, Options{},
		`{"choices":[{"index":0,"text":"partial"}]}`)
	if a.CheckpointSnapshot().Completed {
		t.Error("CheckpointSnapshot().Completed = true, want false")
	}
}

func TestFinalStateCarriesGeneratedTokenIDsAcrossAttempts(t *testing.T) {
	first, _ := consume(EndpointCompletions, nil, Options{TokenExact: true},
		`{"choices":[{"index":0,"text":"ab","token_ids":[1,2],"prompt_token_ids":[9]}]}`)
	snap := first.CheckpointSnapshot()
	if len(snap.PromptTokenIDs) != 1 || snap.PromptTokenIDs[0] != 9 {
		t.Errorf("PromptTokenIDs = %v, want [9]", snap.PromptTokenIDs)
	}

	second, _ := consume(EndpointCompletions, snap, Options{TokenExact: true},
		`{"choices":[{"index":0,"text":"cd","token_ids":[3,4]}]}`)
	got := second.CheckpointSnapshot().GeneratedTokenIDs
	if len(got) != 4 {
		t.Fatalf("GeneratedTokenIDs = %v, want four ids across both attempts", got)
	}
}

func TestCheckpointSnapshotEndsTokenIDsWhereTheTextEnds(t *testing.T) {
	// A character split over several tokens is held back by the model server
	// until its last token, so its first IDs arrive with no text. The IDs are
	// from the Qwen3 tokenizer.
	const (
		hello = `{"choices":[{"index":0,"text":"Hello","token_ids":[9707]}],"usage":{"prompt_tokens":2,"completion_tokens":1}}`
		world = `{"choices":[{"index":0,"text":" world","token_ids":[1879]}],"usage":{"prompt_tokens":2,"completion_tokens":2}}`
		noon  = `{"choices":[{"index":0,"text":"엔","token_ids":[136233]}],"usage":{"prompt_tokens":2,"completion_tokens":1}}`
		cake1 = `{"choices":[{"index":0,"text":"","token_ids":[5140]}],"usage":{"prompt_tokens":2,"completion_tokens":2}}`
		cake2 = `{"choices":[{"index":0,"text":"","token_ids":[244]}],"usage":{"prompt_tokens":2,"completion_tokens":3}}`
		cake3 = `{"choices":[{"index":0,"text":" 떡","token_ids":[94]}],"usage":{"prompt_tokens":2,"completion_tokens":4}}`
		start = `{"choices":[{"index":0,"text":"","token_ids":[61804]}],"usage":{"prompt_tokens":2,"completion_tokens":1}}`
		wave1 = `{"choices":[{"index":0,"text":"","token_ids":[61804]}],"usage":{"prompt_tokens":2,"completion_tokens":2}}`
		wave2 = `{"choices":[{"index":0,"text":" 👋","token_ids":[233]}],"usage":{"prompt_tokens":2,"completion_tokens":3}}`
	)
	tests := []struct {
		name     string
		opts     Options
		frames   []string
		wantText string
		wantIDs  []int
	}{
		{"ascii", Options{}, []string{hello, world}, "Hello world", []int{9707, 1879}},
		{"korean_cut_after_the_first_of_three_tokens", Options{}, []string{noon, cake1}, "엔", []int{136233}},
		{"korean_cut_after_the_second_of_three_tokens", Options{}, []string{noon, cake1, cake2}, "엔", []int{136233}},
		{"korean_cut_after_the_last_token", Options{}, []string{noon, cake1, cake2, cake3}, "엔 떡", []int{136233, 5140, 244, 94}},
		{"emoji_cut_inside", Options{}, []string{hello, wave1}, "Hello", []int{9707}},
		{"emoji_cut_after_the_last_token", Options{}, []string{hello, wave1, wave2}, "Hello 👋", []int{9707, 61804, 233}},
		{"capped_inside_a_character", Options{MaxCheckpointTokens: 2}, []string{hello, wave1, wave2}, "Hello", []int{9707}},
		{"nothing_but_the_start_of_a_character", Options{}, []string{start}, "", nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tc.opts.TokenExact = true
			a, _ := consume(EndpointCompletions, nil, tc.opts, tc.frames...)
			snap := a.CheckpointSnapshot()
			if snap.Text != tc.wantText {
				t.Errorf("Text = %q, want %q", snap.Text, tc.wantText)
			}
			if !slices.Equal(snap.GeneratedTokenIDs, tc.wantIDs) {
				t.Errorf("GeneratedTokenIDs = %v, want %v", snap.GeneratedTokenIDs, tc.wantIDs)
			}
			// The next attempt generates the dropped tokens again, so they must
			// not count against its budget.
			if got := snap.Usage.GeneratedTokens; got != len(tc.wantIDs) {
				t.Errorf("GeneratedTokens = %d, want %d", got, len(tc.wantIDs))
			}
		})
	}
}

func TestChatCheckpointSnapshotEndsTokenIDsWhereTheOutputEnds(t *testing.T) {
	tests := []struct {
		name    string
		frames  []string
		wantIDs []int
	}{
		{
			name: "content_cut_inside_a_character",
			frames: []string{
				`{"choices":[{"index":0,"delta":{"content":"안"},"token_ids":[1]}]}`,
				`{"choices":[{"index":0,"delta":{"content":""},"token_ids":[2]}]}`,
			},
			wantIDs: []int{1},
		},
		{
			name: "reasoning_cut_inside_a_character",
			frames: []string{
				`{"choices":[{"index":0,"delta":{"reasoning":"음"},"token_ids":[1]}]}`,
				`{"choices":[{"index":0,"delta":{},"token_ids":[2]}]}`,
			},
			wantIDs: []int{1},
		},
		{
			// The snapshot drops the call, so its IDs have to go with it.
			name: "partial_tool_call",
			frames: []string{
				`{"choices":[{"index":0,"delta":{"content":"before"},"token_ids":[1]}]}`,
				`{"choices":[{"index":0,"delta":{},"token_ids":[2]}]}`,
				`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"f","arguments":"{\"partial\":"}}]},"token_ids":[3,4]}]}`,
			},
			wantIDs: []int{1},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a, _ := consume(EndpointChatCompletions, nil, Options{TokenExact: true}, tc.frames...)
			snap := a.CheckpointSnapshot()
			if !slices.Equal(snap.GeneratedTokenIDs, tc.wantIDs) {
				t.Errorf("GeneratedTokenIDs = %v, want %v", snap.GeneratedTokenIDs, tc.wantIDs)
			}
			if got := snap.Usage.GeneratedTokens; got != len(tc.wantIDs) {
				t.Errorf("GeneratedTokens = %d, want %d", got, len(tc.wantIDs))
			}
		})
	}
}

func TestATokenIDPromptResumesFromTheLastWholeCharacter(t *testing.T) {
	opts := Options{TokenExact: true}
	original := []byte(`{"prompt":[10,20],"max_tokens":3}`)

	// Every attempt but the last is cut inside the emoji.
	first, _ := consume(EndpointCompletions, nil, opts,
		`{"choices":[{"index":0,"text":"Hello","token_ids":[9707],"prompt_token_ids":[10,20]}]}`,
		`{"choices":[{"index":0,"text":"","token_ids":[61804]}]}`)
	second, _ := consume(EndpointCompletions, first.CheckpointSnapshot(), opts,
		`{"choices":[{"index":0,"text":"","token_ids":[61804]}]}`)

	body, exhausted, err := BuildContinuationRequest(original, second.CheckpointSnapshot(), opts)
	if err != nil || exhausted {
		t.Fatalf("BuildContinuationRequest() = exhausted %v, %v", exhausted, err)
	}
	doc := decodeDoc(t, body)
	var prompt []int
	decodeField(t, doc, "prompt", &prompt)
	if want := []int{10, 20, 9707}; !slices.Equal(prompt, want) {
		t.Errorf("prompt = %v, want %v", prompt, want)
	}
	if got := string(doc["max_tokens"]); got != "2" {
		t.Errorf("max_tokens = %s, want 2, enough for both tokens of the emoji", got)
	}

	third, err := consume(EndpointCompletions, second.CheckpointSnapshot(), opts,
		`{"choices":[{"index":0,"text":"","token_ids":[61804]}]}`,
		`{"choices":[{"index":0,"text":" 👋","token_ids":[233],"finish_reason":"length"}]}`,
		`[DONE]`)
	if err != nil {
		t.Fatalf("ConsumeStream() error = %v", err)
	}
	got := third.FinalState()
	if got.Text != "Hello 👋" {
		t.Errorf("Text = %q, want %q", got.Text, "Hello 👋")
	}
	if want := []int{9707, 61804, 233}; !slices.Equal(got.GeneratedTokenIDs, want) {
		t.Errorf("GeneratedTokenIDs = %v, want %v", got.GeneratedTokenIDs, want)
	}
	if got.Usage.GeneratedTokens != 3 {
		t.Errorf("GeneratedTokens = %d, want 3", got.Usage.GeneratedTokens)
	}
}

func TestACompletedAttemptKeepsEveryTokenID(t *testing.T) {
	// An end-of-sequence token has no text either, but nothing resumes from a
	// finished generation.
	a, err := consume(EndpointCompletions, nil, Options{TokenExact: true},
		`{"choices":[{"index":0,"text":"Hello","token_ids":[9707]}]}`,
		`{"choices":[{"index":0,"text":"","token_ids":[151645],"finish_reason":"stop"}]}`,
		`[DONE]`)
	if err != nil {
		t.Fatalf("ConsumeStream() error = %v", err)
	}
	if got, want := a.FinalState().GeneratedTokenIDs, []int{9707, 151645}; !slices.Equal(got, want) {
		t.Errorf("GeneratedTokenIDs = %v, want %v", got, want)
	}
}

func TestChatContinuationSplitsReasoningAtTheClosingTag(t *testing.T) {
	// A resumed request re-enters the thinking block, so the model server emits
	// the rest of the reasoning as content until it writes </think>.
	prior := &State{
		Endpoint:    EndpointChatCompletions,
		Reasoning:   "half a thought",
		InReasoning: true,
	}
	a, err := consume(EndpointChatCompletions, prior, Options{},
		`{"choices":[{"index":0,"delta":{"content":" and the rest"}}]}`,
		`{"choices":[{"index":0,"delta":{"content":"</think>\nthe answer"}}]}`,
		`{"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`,
		"[DONE]",
	)
	if err != nil {
		t.Fatalf("ConsumeStream() error = %v", err)
	}
	got := a.FinalState()
	if got.Reasoning != "half a thought and the rest" {
		t.Errorf("Reasoning = %q, want the prior and resumed thinking joined", got.Reasoning)
	}
	if got.Text != "the answer" {
		t.Errorf("Text = %q, want only the content after the closing tag", got.Text)
	}
	if got.InReasoning {
		t.Error("InReasoning = true after the closing tag was seen")
	}
}

func TestChatContinuationHonorsACustomThinkEndTag(t *testing.T) {
	prior := &State{Endpoint: EndpointChatCompletions, Reasoning: "thinking", InReasoning: true}
	a, err := consume(EndpointChatCompletions, prior, Options{ThinkEndTag: "<|end_think|>"},
		`{"choices":[{"index":0,"delta":{"content":" more<|end_think|>answer"}}]}`,
		`{"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`,
		"[DONE]",
	)
	if err != nil {
		t.Fatalf("ConsumeStream() error = %v", err)
	}
	got := a.FinalState()
	if got.Reasoning != "thinking more" {
		t.Errorf("Reasoning = %q, want the custom tag to end the thinking block", got.Reasoning)
	}
	if got.Text != "answer" {
		t.Errorf("Text = %q, want answer", got.Text)
	}
}

func TestInterruptedChatContinuationKeepsUnclosedReasoningOutOfContent(t *testing.T) {
	// Cut off before </think>: the tokens are still reasoning, and a partial
	// closing tag at the boundary is not content either.
	prior := &State{Endpoint: EndpointChatCompletions, Reasoning: "a thought", InReasoning: true}
	a, err := consume(EndpointChatCompletions, prior, Options{},
		`{"choices":[{"index":0,"delta":{"content":" continued</th"}}]}`,
	)
	if !errors.Is(err, ErrIncompleteStream) {
		t.Fatalf("ConsumeStream() error = %v, want ErrIncompleteStream", err)
	}
	snap := a.CheckpointSnapshot()
	if snap.Reasoning != "a thought continued" {
		t.Errorf("Reasoning = %q, want the unclosed tokens folded back without the partial tag", snap.Reasoning)
	}
	if snap.Text != "" {
		t.Errorf("Text = %q, want empty: none of this is assistant content yet", snap.Text)
	}
	if !snap.InReasoning {
		t.Error("InReasoning = false, want true so the next attempt stays inside the thinking block")
	}
}

func TestChatStreamRecordsExplicitReasoningDeltas(t *testing.T) {
	// A server that reports reasoning in its own field never needs the tag
	// split, including on a resumed attempt.
	prior := &State{Endpoint: EndpointChatCompletions, Reasoning: "before", InReasoning: true}
	a, err := consume(EndpointChatCompletions, prior, Options{},
		`{"choices":[{"index":0,"delta":{"reasoning":" during"}}]}`,
		`{"choices":[{"index":0,"delta":{"content":"after"}}]}`,
		`{"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`,
		"[DONE]",
	)
	if err != nil {
		t.Fatalf("ConsumeStream() error = %v", err)
	}
	got := a.FinalState()
	if got.Reasoning != "before during" {
		t.Errorf("Reasoning = %q, want the explicit deltas appended", got.Reasoning)
	}
	if got.Text != "after" {
		t.Errorf("Text = %q, want after", got.Text)
	}
}

func TestChatStreamCollectsARefusal(t *testing.T) {
	a, err := consume(EndpointChatCompletions, nil, Options{},
		`{"choices":[{"index":0,"delta":{"refusal":"I cannot "}}]}`,
		`{"choices":[{"index":0,"delta":{"refusal":"help with that"}}]}`,
		`{"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`,
		"[DONE]",
	)
	if err != nil {
		t.Fatalf("ConsumeStream() error = %v", err)
	}
	if got := a.FinalState().Refusal; got != "I cannot help with that" {
		t.Errorf("Refusal = %q, want the fragments joined", got)
	}
}

func TestResponsesStreamCollectsReasoningAndMessageItems(t *testing.T) {
	a, err := consume(EndpointResponses, nil, Options{},
		`{"type":"response.created","response":{"id":"resp_1","model":"m"}}`,
		`{"type":"response.output_item.added","output_index":0,"item":{"id":"rs_1","type":"reasoning"}}`,
		`{"type":"response.reasoning_text.delta","output_index":0,"item_id":"rs_1","delta":"thinking"}`,
		`{"type":"response.output_item.done","output_index":0,"item":{"id":"rs_1","type":"reasoning","status":"completed","content":[{"type":"reasoning_text","text":"thinking"}]}}`,
		`{"type":"response.output_item.added","output_index":1,"item":{"id":"msg_1","type":"message","role":"assistant"}}`,
		`{"type":"response.output_text.delta","output_index":1,"item_id":"msg_1","delta":"answer"}`,
		`{"type":"response.output_item.done","output_index":1,"item":{"id":"msg_1","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"answer"}]}}`,
		`{"type":"response.completed","response":{"id":"resp_1","status":"completed"}}`,
	)
	if err != nil {
		t.Fatalf("ConsumeStream() error = %v", err)
	}
	got := a.FinalState()
	if len(got.CompletedItems) != 2 {
		t.Fatalf("len(CompletedItems) = %d, want 2", len(got.CompletedItems))
	}
	if got.CompletedItems[0].Type != "reasoning" || got.CompletedItems[1].Type != "message" {
		t.Errorf("item types = %q, %q, want reasoning then message",
			got.CompletedItems[0].Type, got.CompletedItems[1].Type)
	}
}

func TestResponsesStreamPromotesAnInterruptedItemToThePartialItem(t *testing.T) {
	a, err := consume(EndpointResponses, nil, Options{},
		`{"type":"response.created","response":{"id":"resp_1"}}`,
		`{"type":"response.output_item.added","output_index":0,"item":{"id":"msg_1","type":"message","role":"assistant"}}`,
		`{"type":"response.output_text.delta","output_index":0,"item_id":"msg_1","delta":"half an "}`,
		`{"type":"response.output_text.delta","output_index":0,"item_id":"msg_1","delta":"answer"}`,
	)
	if !errors.Is(err, ErrIncompleteStream) {
		t.Fatalf("ConsumeStream() error = %v, want ErrIncompleteStream", err)
	}
	snap := a.CheckpointSnapshot()
	if snap.PartialItem == nil {
		t.Fatal("PartialItem = nil, want the item that was being written")
	}
	if snap.PartialItem.ID != "msg_1" {
		t.Errorf("PartialItem.ID = %q, want msg_1", snap.PartialItem.ID)
	}
	if len(snap.PartialItem.Content) == 0 || snap.PartialItem.Content[0].Text != "half an answer" {
		t.Errorf("PartialItem.Content = %+v, want the deltas joined", snap.PartialItem.Content)
	}
}

func TestResponsesStreamReportsAnIncompleteResponse(t *testing.T) {
	a, err := consume(EndpointResponses, nil, Options{},
		`{"type":"response.created","response":{"id":"resp_1"}}`,
		`{"type":"response.incomplete","response":{"id":"resp_1","incomplete_details":{"reason":"max_output_tokens"}}}`,
	)
	if err != nil {
		t.Fatalf("ConsumeStream() error = %v", err)
	}
	got := a.FinalState()
	if got.Status != "incomplete" {
		t.Errorf("Status = %q, want incomplete", got.Status)
	}
	if !got.Completed {
		t.Error("Completed = false, want true: the server reported a terminal frame")
	}
	if got.IncompleteReason != "max_output_tokens" {
		t.Errorf("IncompleteReason = %q, want max_output_tokens", got.IncompleteReason)
	}
}

func TestAnAbortedGenerationIsNotComplete(t *testing.T) {
	// A model server that ends a generation itself reports finish_reason
	// "abort". The output is truncated, so the attempt has to be resumable
	// rather than returned to the client as a finished answer.
	tests := []struct {
		name     string
		endpoint Endpoint
		frames   []string
	}{
		{
			name: "completions", endpoint: EndpointCompletions,
			frames: []string{
				`{"choices":[{"index":0,"text":"half an answer"}]}`,
				`{"choices":[{"index":0,"text":"","finish_reason":"abort"}]}`,
			},
		},
		{
			name: "completions_followed_by_the_terminal_marker", endpoint: EndpointCompletions,
			frames: []string{
				`{"choices":[{"index":0,"text":"half an answer"}]}`,
				`{"choices":[{"index":0,"text":"","finish_reason":"abort"}]}`,
				"[DONE]",
			},
		},
		{
			name: "chat_completions", endpoint: EndpointChatCompletions,
			frames: []string{
				`{"choices":[{"index":0,"delta":{"content":"half an answer"}}]}`,
				`{"choices":[{"index":0,"delta":{},"finish_reason":"abort"}]}`,
			},
		},
		{
			name: "chat_completions_followed_by_the_terminal_marker", endpoint: EndpointChatCompletions,
			frames: []string{
				`{"choices":[{"index":0,"delta":{"content":"half an answer"}}]}`,
				`{"choices":[{"index":0,"delta":{},"finish_reason":"abort"}]}`,
				"[DONE]",
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a, err := consume(tc.endpoint, nil, Options{}, tc.frames...)
			if !errors.Is(err, ErrIncompleteStream) {
				t.Fatalf("ConsumeStream() error = %v, want ErrIncompleteStream", err)
			}
			if a.FinalState().Completed {
				t.Error("Completed = true, want false: an aborted generation is truncated")
			}
			// The reason is still recorded, so a caller can tell an abort from
			// a stream that simply stopped arriving.
			if got := a.FinalState().FinishReason; got != "abort" {
				t.Errorf("FinishReason = %q, want abort", got)
			}
			if got := a.CheckpointSnapshot().Text; got != "half an answer" {
				t.Errorf("checkpoint Text = %q, want the output produced before the abort", got)
			}
		})
	}
}

func TestOnlyATerminalFinishReasonCompletesTheAttempt(t *testing.T) {
	// "abort" is not the only non-terminal reason a server can report, so the
	// check is an allowlist of the reasons that mean the model stopped on its
	// own. Anything else leaves truncated output to resume from.
	frames := func(reason string) []string {
		return []string{
			`{"choices":[{"index":0,"delta":{"content":"half an answer"}}]}`,
			`{"choices":[{"index":0,"delta":{},"finish_reason":"` + reason + `"}]}`,
			"[DONE]",
		}
	}

	for _, reason := range []string{"stop", "length", "tool_calls", "content_filter"} {
		t.Run(reason+"_completes", func(t *testing.T) {
			a, err := consume(EndpointChatCompletions, nil, Options{}, frames(reason)...)
			if err != nil {
				t.Fatalf("ConsumeStream() error = %v", err)
			}
			if !a.FinalState().Completed {
				t.Errorf("Completed = false, want true for finish reason %q", reason)
			}
		})
	}

	for _, reason := range []string{"error", "cancelled", "preempted"} {
		t.Run(reason+"_stays_resumable", func(t *testing.T) {
			a, err := consume(EndpointChatCompletions, nil, Options{}, frames(reason)...)
			if !errors.Is(err, ErrIncompleteStream) {
				t.Fatalf("ConsumeStream() error = %v, want ErrIncompleteStream", err)
			}
			if a.FinalState().Completed {
				t.Errorf("Completed = true, want false for finish reason %q", reason)
			}
			if got := a.CheckpointSnapshot().Text; got != "half an answer" {
				t.Errorf("checkpoint Text = %q, want the output produced before the stop", got)
			}
		})
	}
}

func TestAFinishReasonOtherThanAbortCompletesTheAttempt(t *testing.T) {
	tests := []struct {
		name   string
		reason string
	}{
		{name: "stop", reason: "stop"},
		{name: "length", reason: "length"},
		{name: "tool_calls", reason: "tool_calls"},
		{name: "content_filter", reason: "content_filter"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a, err := consume(EndpointChatCompletions, nil, Options{},
				`{"choices":[{"index":0,"delta":{"content":"answer"}}]}`,
				`{"choices":[{"index":0,"delta":{},"finish_reason":"`+tc.reason+`"}]}`,
			)
			if err != nil {
				t.Fatalf("ConsumeStream() error = %v", err)
			}
			if !a.FinalState().Completed {
				t.Errorf("Completed = false for finish reason %q, want true", tc.reason)
			}
		})
	}
}

// errAfterReader serves body and then fails with err, standing in for a
// connection reset that arrives after the final chunk.
type errAfterReader struct {
	body []byte
	err  error
	pos  int
}

func (r *errAfterReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.body) {
		return 0, r.err
	}
	n := copy(p, r.body[r.pos:])
	r.pos += n
	return n, nil
}

func TestATransportErrorAfterTheFinishReasonDoesNotResume(t *testing.T) {
	// ECONNRESET or an HTTP/2 reset can arrive after the chunk carrying
	// finish_reason. The generation is finished, so there is nothing to resume
	// and the caller must not ask the model to keep going.
	tests := []struct {
		name     string
		endpoint Endpoint
		frames   []string
	}{
		{
			name: "completions", endpoint: EndpointCompletions,
			frames: []string{
				`{"choices":[{"index":0,"text":"the answer"}]}`,
				`{"choices":[{"index":0,"text":"","finish_reason":"stop"}]}`,
			},
		},
		{
			name: "chat_completions", endpoint: EndpointChatCompletions,
			frames: []string{
				`{"choices":[{"index":0,"delta":{"content":"the answer"}}]}`,
				`{"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`,
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var body strings.Builder
			for _, f := range tc.frames {
				body.WriteString("data: " + f + "\n\n")
			}
			a := NewAccumulator(tc.endpoint, nil, Options{})
			err := a.ConsumeStream(&errAfterReader{
				body: []byte(body.String()),
				err:  errors.New("read tcp: connection reset by peer"),
			}, nil)
			if err != nil {
				t.Fatalf("ConsumeStream() error = %v, want nil: the generation finished", err)
			}
			got := a.FinalState()
			if !got.Completed {
				t.Error("Completed = false, want true")
			}
			if got.Text != "the answer" {
				t.Errorf("Text = %q, want the finished answer", got.Text)
			}
		})
	}
}

func TestATransportErrorBeforeTheFinishReasonIsReported(t *testing.T) {
	// Nothing marked the generation finished, so the failure is real and the
	// caller has to resume from the checkpoint.
	wantErr := errors.New("read tcp: connection reset by peer")
	a := NewAccumulator(EndpointChatCompletions, nil, Options{})
	err := a.ConsumeStream(&errAfterReader{
		body: []byte("data: " + `{"choices":[{"index":0,"delta":{"content":"half an "}}]}` + "\n\n"),
		err:  wantErr,
	}, nil)
	if !errors.Is(err, wantErr) {
		t.Fatalf("ConsumeStream() error = %v, want the transport error", err)
	}
	if a.FinalState().Completed {
		t.Error("Completed = true, want false")
	}
	if got := a.CheckpointSnapshot().Text; got != "half an " {
		t.Errorf("checkpoint Text = %q, want the partial output", got)
	}
}
