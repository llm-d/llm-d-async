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
	"encoding/json"
	"errors"
	"testing"
)

// assemble builds the final response body for state and fails the test if
// assembly returns an error.
func assemble(t *testing.T, state *State) map[string]json.RawMessage {
	t.Helper()
	body, err := AssembleResponse(state)
	if err != nil {
		t.Fatalf("AssembleResponse() error = %v", err)
	}
	return decodeDoc(t, body)
}

// field decodes one top-level field of an assembled response into want's type.
func field[T any](t *testing.T, doc map[string]json.RawMessage, key string) T {
	t.Helper()
	raw, ok := doc[key]
	if !ok {
		t.Fatalf("assembled response has no %q field", key)
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("unmarshal %q: %v", key, err)
	}
	return out
}

// firstChoice decodes choices[0] of a completions or chat response.
func firstChoice(t *testing.T, doc map[string]json.RawMessage) map[string]json.RawMessage {
	t.Helper()
	var choices []map[string]json.RawMessage
	if err := json.Unmarshal(doc["choices"], &choices); err != nil {
		t.Fatalf("unmarshal choices: %v", err)
	}
	if len(choices) != 1 {
		t.Fatalf("len(choices) = %d, want 1", len(choices))
	}
	return choices[0]
}

func TestAssembleResponseRejectsUnusableState(t *testing.T) {
	tests := []struct {
		name  string
		state *State
	}{
		{name: "nil_state", state: nil},
		{name: "empty_endpoint", state: &State{}},
		{name: "unknown_endpoint", state: &State{Endpoint: Endpoint("/v1/embeddings")}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			body, err := AssembleResponse(tc.state)
			if !errors.Is(err, ErrUnsupportedEndpoint) {
				t.Fatalf("AssembleResponse() error = %v, want ErrUnsupportedEndpoint", err)
			}
			if body != nil {
				t.Errorf("AssembleResponse() body = %q, want nil", body)
			}
		})
	}
}

func TestAssembleResponseKeepsFirstAttemptIdentity(t *testing.T) {
	tests := []struct {
		name     string
		endpoint Endpoint
		object   string
		idField  string
	}{
		{name: "completions", endpoint: EndpointCompletions, object: "text_completion", idField: "id"},
		{name: "chat_completions", endpoint: EndpointChatCompletions, object: "chat.completion", idField: "id"},
		{name: "responses", endpoint: EndpointResponses, object: "response", idField: "id"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			doc := assemble(t, &State{
				Endpoint:   tc.endpoint,
				ResponseID: "attempt-1-id",
				Model:      "test-model",
				Created:    1700000000,
				Attempt:    3,
				Text:       "hello",
				CompletedItems: []ResponseItem{
					{Type: "message", Content: []ResponseContentPart{{Type: "output_text", Text: "hello"}}},
				},
			})
			if got := field[string](t, doc, tc.idField); got != "attempt-1-id" {
				t.Errorf("id = %q, want the first attempt's id", got)
			}
			if got := field[string](t, doc, "object"); got != tc.object {
				t.Errorf("object = %q, want %q", got, tc.object)
			}
			if got := field[string](t, doc, "model"); got != "test-model" {
				t.Errorf("model = %q, want test-model", got)
			}
		})
	}
}

func TestAssembleResponseSubstitutesAnIdWhenTheFirstAttemptSentNone(t *testing.T) {
	tests := []struct {
		name     string
		endpoint Endpoint
		wantID   string
	}{
		{name: "completions", endpoint: EndpointCompletions, wantID: "cmpl-continued"},
		{name: "chat_completions", endpoint: EndpointChatCompletions, wantID: "chatcmpl-continued"},
		{name: "responses", endpoint: EndpointResponses, wantID: "resp_continued"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			doc := assemble(t, &State{Endpoint: tc.endpoint, Text: "partial"})
			if got := field[string](t, doc, "id"); got != tc.wantID {
				t.Errorf("id = %q, want %q", got, tc.wantID)
			}
		})
	}
}

func TestAssembleResponseReportsDeliveredTokensAcrossAttempts(t *testing.T) {
	// A continued request re-prefills the extended prompt on every attempt, but
	// the client asked once, so only the first attempt's prompt tokens are
	// billed and completion tokens are summed.
	usage := UsageState{
		OriginalPromptTokens:   40,
		GeneratedTokens:        950,
		RecomputedPromptTokens: 1390,
	}

	t.Run("chat_completions", func(t *testing.T) {
		doc := assemble(t, &State{Endpoint: EndpointChatCompletions, Text: "out", Usage: usage})
		got := field[map[string]int](t, doc, "usage")
		for key, want := range map[string]int{"prompt_tokens": 40, "completion_tokens": 950, "total_tokens": 990} {
			if got[key] != want {
				t.Errorf("usage[%q] = %d, want %d", key, got[key], want)
			}
		}
		if _, ok := got["recomputed_prompt_tokens"]; ok {
			t.Error("usage reports recomputed prompt tokens, which the client did not request")
		}
	})

	t.Run("responses", func(t *testing.T) {
		doc := assemble(t, &State{Endpoint: EndpointResponses, Usage: usage})
		got := field[map[string]json.RawMessage](t, doc, "usage")
		for key, want := range map[string]string{"input_tokens": "40", "output_tokens": "950", "total_tokens": "990"} {
			if string(got[key]) != want {
				t.Errorf("usage[%q] = %s, want %s", key, got[key], want)
			}
		}
	})
}

func TestAssembleResponseReportsReasoningTokensOnlyWhenPresent(t *testing.T) {
	tests := []struct {
		name            string
		reasoningTokens int
		wantDetails     bool
	}{
		{name: "reasoning_tokens_reported", reasoningTokens: 120, wantDetails: true},
		{name: "no_reasoning_tokens_omits_details", reasoningTokens: 0, wantDetails: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			doc := assemble(t, &State{
				Endpoint: EndpointChatCompletions,
				Text:     "out",
				Usage:    UsageState{OriginalPromptTokens: 10, GeneratedTokens: 20, ReasoningTokens: tc.reasoningTokens},
			})
			usage := field[map[string]json.RawMessage](t, doc, "usage")
			details, ok := usage["completion_tokens_details"]
			if ok != tc.wantDetails {
				t.Fatalf("completion_tokens_details present = %v, want %v", ok, tc.wantDetails)
			}
			if !tc.wantDetails {
				return
			}
			var got map[string]int
			if err := json.Unmarshal(details, &got); err != nil {
				t.Fatalf("unmarshal completion_tokens_details: %v", err)
			}
			if got["reasoning_tokens"] != tc.reasoningTokens {
				t.Errorf("reasoning_tokens = %d, want %d", got["reasoning_tokens"], tc.reasoningTokens)
			}
		})
	}
}

func TestAssembleResponseDefaultsTheFinishReason(t *testing.T) {
	tests := []struct {
		name       string
		endpoint   Endpoint
		state      State
		wantFinish string
	}{
		{
			name: "completions_defaults_to_stop", endpoint: EndpointCompletions,
			state: State{Text: "out"}, wantFinish: "stop",
		},
		{
			name: "completions_keeps_a_recorded_reason", endpoint: EndpointCompletions,
			state: State{Text: "out", FinishReason: "length"}, wantFinish: "length",
		},
		{
			name: "chat_defaults_to_stop", endpoint: EndpointChatCompletions,
			state: State{Text: "out"}, wantFinish: "stop",
		},
		{
			name: "chat_with_tool_calls_defaults_to_tool_calls", endpoint: EndpointChatCompletions,
			state: State{ToolCalls: []ChatToolCall{{ID: "call_1", Function: ChatToolCallFunction{
				Name: "get_weather", Arguments: `{"city":"Vancouver"}`}}}},
			wantFinish: "tool_calls",
		},
		{
			name: "chat_keeps_a_recorded_reason_over_tool_calls", endpoint: EndpointChatCompletions,
			state:      State{FinishReason: "length", ToolCalls: []ChatToolCall{{ID: "call_1"}}},
			wantFinish: "length",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			state := tc.state
			state.Endpoint = tc.endpoint
			choice := firstChoice(t, assemble(t, &state))
			var got string
			if err := json.Unmarshal(choice["finish_reason"], &got); err != nil {
				t.Fatalf("unmarshal finish_reason: %v", err)
			}
			if got != tc.wantFinish {
				t.Errorf("finish_reason = %q, want %q", got, tc.wantFinish)
			}
		})
	}
}

func TestAssembleChatResponseBuildsTheAssistantMessage(t *testing.T) {
	tests := []struct {
		name        string
		state       State
		wantContent string // JSON text of message.content
		wantRefusal string // JSON text of message.refusal
		wantReason  bool   // reasoning and reasoning_content present
	}{
		{
			name:        "text_only",
			state:       State{Text: "the answer"},
			wantContent: `"the answer"`, wantRefusal: "null",
		},
		{
			name:        "reasoning_is_reported_under_both_names",
			state:       State{Text: "the answer", Reasoning: "let me think"},
			wantContent: `"the answer"`, wantRefusal: "null", wantReason: true,
		},
		{
			name:        "a_refusal_without_text_nulls_the_content",
			state:       State{Refusal: "I cannot help with that"},
			wantContent: "null", wantRefusal: `"I cannot help with that"`,
		},
		{
			name: "tool_calls_without_text_null_the_content",
			state: State{ToolCalls: []ChatToolCall{{ID: "call_1", Function: ChatToolCallFunction{
				Name: "f", Arguments: "{}"}}}},
			wantContent: "null", wantRefusal: "null",
		},
		{
			name: "text_alongside_tool_calls_is_kept",
			state: State{Text: "calling a tool", ToolCalls: []ChatToolCall{{ID: "call_1", Function: ChatToolCallFunction{
				Name: "f", Arguments: "{}"}}}},
			wantContent: `"calling a tool"`, wantRefusal: "null",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			state := tc.state
			state.Endpoint = EndpointChatCompletions
			choice := firstChoice(t, assemble(t, &state))
			var msg map[string]json.RawMessage
			if err := json.Unmarshal(choice["message"], &msg); err != nil {
				t.Fatalf("unmarshal message: %v", err)
			}
			if got := string(msg["role"]); got != `"assistant"` {
				t.Errorf("role = %s, want \"assistant\"", got)
			}
			if got := string(msg["content"]); got != tc.wantContent {
				t.Errorf("content = %s, want %s", got, tc.wantContent)
			}
			if got := string(msg["refusal"]); got != tc.wantRefusal {
				t.Errorf("refusal = %s, want %s", got, tc.wantRefusal)
			}
			_, hasReasoning := msg["reasoning"]
			_, hasReasoningContent := msg["reasoning_content"]
			if hasReasoning != tc.wantReason || hasReasoningContent != tc.wantReason {
				t.Errorf("reasoning = %v, reasoning_content = %v, want both %v",
					hasReasoning, hasReasoningContent, tc.wantReason)
			}
		})
	}
}

func TestAssembleChatResponseOmitsTheStreamingOnlyToolCallIndex(t *testing.T) {
	// A non-streaming tool call carries id, type and function; "index" belongs
	// to the streaming delta only, and a client that sees it may reject the
	// response as malformed.
	choice := firstChoice(t, assemble(t, &State{
		Endpoint: EndpointChatCompletions,
		ToolCalls: []ChatToolCall{
			{ID: "call_1", Function: ChatToolCallFunction{Name: "get_weather", Arguments: `{"city":"Vancouver"}`}},
			{ID: "call_2", Type: "function", Function: ChatToolCallFunction{Name: "get_time", Arguments: `{}`}},
		},
	}))
	var msg map[string]json.RawMessage
	if err := json.Unmarshal(choice["message"], &msg); err != nil {
		t.Fatalf("unmarshal message: %v", err)
	}
	var calls []map[string]json.RawMessage
	if err := json.Unmarshal(msg["tool_calls"], &calls); err != nil {
		t.Fatalf("unmarshal tool_calls: %v", err)
	}
	if len(calls) != 2 {
		t.Fatalf("len(tool_calls) = %d, want 2", len(calls))
	}
	for i, call := range calls {
		if _, ok := call["index"]; ok {
			t.Errorf("tool_calls[%d] carries the streaming-only index field", i)
		}
		// An absent type defaults to function, the only type the API defines.
		if got := string(call["type"]); got != `"function"` {
			t.Errorf("tool_calls[%d].type = %s, want \"function\"", i, got)
		}
	}
	var fn map[string]string
	if err := json.Unmarshal(calls[0]["function"], &fn); err != nil {
		t.Fatalf("unmarshal function: %v", err)
	}
	if fn["name"] != "get_weather" || fn["arguments"] != `{"city":"Vancouver"}` {
		t.Errorf("function = %v, want the accumulated name and arguments", fn)
	}
}

func TestAssembleResponseCarriesOptionalServerFieldsOnlyWhenSet(t *testing.T) {
	tests := []struct {
		name     string
		endpoint Endpoint
		keys     []string
	}{
		{name: "completions", endpoint: EndpointCompletions, keys: []string{"system_fingerprint", "service_tier"}},
		{name: "chat_completions", endpoint: EndpointChatCompletions, keys: []string{"system_fingerprint", "service_tier"}},
		{name: "responses", endpoint: EndpointResponses, keys: []string{"service_tier"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			absent := assemble(t, &State{Endpoint: tc.endpoint, Text: "out"})
			for _, key := range tc.keys {
				if _, ok := absent[key]; ok {
					t.Errorf("%q is present when the server never sent it", key)
				}
			}
			present := assemble(t, &State{
				Endpoint: tc.endpoint, Text: "out",
				SystemFingerprint: "fp_123", ServiceTier: "default",
			})
			for _, key := range tc.keys {
				if _, ok := present[key]; !ok {
					t.Errorf("%q is dropped although the server sent it", key)
				}
			}
		})
	}
}

func TestAssembleResponsesResponseConcatenatesOutputItems(t *testing.T) {
	doc := assemble(t, &State{
		Endpoint:   EndpointResponses,
		ResponseID: "resp_1",
		CompletedItems: []ResponseItem{
			{Type: "reasoning", ID: "rs_1", Content: []ResponseContentPart{{Type: "reasoning_text", Text: "thinking"}}},
			{Type: "message", ID: "msg_1", Content: []ResponseContentPart{{Type: "output_text", Text: "first"}}},
		},
		PartialItem: &ResponseItem{
			Type: "message", ID: "msg_2", Content: []ResponseContentPart{{Type: "output_text", Text: "second"}},
		},
	})
	var items []map[string]json.RawMessage
	if err := json.Unmarshal(doc["output"], &items); err != nil {
		t.Fatalf("unmarshal output: %v", err)
	}
	if len(items) != 3 {
		t.Fatalf("len(output) = %d, want 3 (two completed items and the partial one)", len(items))
	}
	wantTypes := []string{`"reasoning"`, `"message"`, `"message"`}
	for i, want := range wantTypes {
		if got := string(items[i]["type"]); got != want {
			t.Errorf("output[%d].type = %s, want %s", i, got, want)
		}
		// A completed response marks every item completed, the partial one included.
		if got := string(items[i]["status"]); got != `"completed"` {
			t.Errorf("output[%d].status = %s, want \"completed\"", i, got)
		}
	}
}

func TestAssembleResponsesResponseDropsAnEmptyPartialItem(t *testing.T) {
	// An interruption before any delta leaves a partial item with no progress,
	// which is not output the client can use.
	doc := assemble(t, &State{
		Endpoint:       EndpointResponses,
		CompletedItems: []ResponseItem{{Type: "message", Content: []ResponseContentPart{{Type: "output_text", Text: "only"}}}},
		PartialItem:    &ResponseItem{Type: "message"},
	})
	var items []json.RawMessage
	if err := json.Unmarshal(doc["output"], &items); err != nil {
		t.Fatalf("unmarshal output: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("len(output) = %d, want 1", len(items))
	}
}

func TestAssembleResponsesResponseReportsIncompleteDetailsOnlyWhenIncomplete(t *testing.T) {
	tests := []struct {
		name        string
		status      string
		reason      string
		wantDetails string
		wantStatus  string
	}{
		{name: "completed_has_no_details", status: "", reason: "", wantDetails: "null", wantStatus: "completed"},
		{
			name: "incomplete_reports_the_reason", status: "incomplete", reason: "max_output_tokens",
			wantDetails: `{"reason":"max_output_tokens"}`, wantStatus: "incomplete",
		},
		{
			name: "incomplete_without_a_reason_reports_none", status: "incomplete", reason: "",
			wantDetails: "null", wantStatus: "incomplete",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			doc := assemble(t, &State{
				Endpoint: EndpointResponses, Status: tc.status, IncompleteReason: tc.reason,
				CompletedItems: []ResponseItem{{Type: "message", Content: []ResponseContentPart{{Type: "output_text", Text: "x"}}}},
			})
			if got := field[string](t, doc, "status"); got != tc.wantStatus {
				t.Errorf("status = %q, want %q", got, tc.wantStatus)
			}
			if got := string(doc["incomplete_details"]); got != tc.wantDetails {
				t.Errorf("incomplete_details = %s, want %s", got, tc.wantDetails)
			}
			if got := string(doc["error"]); got != "null" {
				t.Errorf("error = %s, want null", got)
			}
		})
	}
}

func TestAssembleResponsesResponseMarksThePartialItemIncomplete(t *testing.T) {
	// The completed items finished; only the item that was being written when
	// the budget ran out is incomplete.
	doc := assemble(t, &State{
		Endpoint: EndpointResponses, Status: "incomplete", IncompleteReason: "max_output_tokens",
		CompletedItems: []ResponseItem{{Type: "message", ID: "msg_1",
			Content: []ResponseContentPart{{Type: "output_text", Text: "done"}}}},
		PartialItem: &ResponseItem{Type: "message", ID: "msg_2",
			Content: []ResponseContentPart{{Type: "output_text", Text: "cut off"}}},
	})
	var items []map[string]json.RawMessage
	if err := json.Unmarshal(doc["output"], &items); err != nil {
		t.Fatalf("unmarshal output: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("len(output) = %d, want 2", len(items))
	}
	if got := string(items[0]["status"]); got != `"completed"` {
		t.Errorf("output[0].status = %s, want \"completed\"", got)
	}
	if got := string(items[1]["status"]); got != `"incomplete"` {
		t.Errorf("output[1].status = %s, want \"incomplete\"", got)
	}
}

func TestAssembleResponsesResponseFillsItemDefaults(t *testing.T) {
	doc := assemble(t, &State{
		Endpoint: EndpointResponses,
		CompletedItems: []ResponseItem{
			// No id and no role: both are substituted.
			{Type: "message", Content: []ResponseContentPart{{Type: "output_text", Text: "text"}}},
			// A refusal part carries no text or annotations.
			{Type: "message", ID: "msg_r", Content: []ResponseContentPart{{Type: "refusal", Refusal: "no"}}},
			// A reasoning item with neither summary nor content.
			{Type: "reasoning"},
		},
	})
	var items []map[string]json.RawMessage
	if err := json.Unmarshal(doc["output"], &items); err != nil {
		t.Fatalf("unmarshal output: %v", err)
	}
	if len(items) != 3 {
		t.Fatalf("len(output) = %d, want 3", len(items))
	}

	if got := string(items[0]["id"]); got != `"msg_continued"` {
		t.Errorf("output[0].id = %s, want \"msg_continued\"", got)
	}
	if got := string(items[0]["role"]); got != `"assistant"` {
		t.Errorf("output[0].role = %s, want \"assistant\"", got)
	}
	var parts []map[string]json.RawMessage
	if err := json.Unmarshal(items[0]["content"], &parts); err != nil {
		t.Fatalf("unmarshal content: %v", err)
	}
	if got := string(parts[0]["annotations"]); got != "[]" {
		t.Errorf("output[0].content[0].annotations = %s, want []", got)
	}

	var refusalParts []map[string]json.RawMessage
	if err := json.Unmarshal(items[1]["content"], &refusalParts); err != nil {
		t.Fatalf("unmarshal refusal content: %v", err)
	}
	if got := string(refusalParts[0]["type"]); got != `"refusal"` {
		t.Errorf("refusal part type = %s, want \"refusal\"", got)
	}
	if got := string(refusalParts[0]["refusal"]); got != `"no"` {
		t.Errorf("refusal part refusal = %s, want \"no\"", got)
	}
	if _, ok := refusalParts[0]["annotations"]; ok {
		t.Error("a refusal part carries annotations, which the API does not define for it")
	}

	if got := string(items[2]["id"]); got != `"rs_cont"` {
		t.Errorf("output[2].id = %s, want \"rs_cont\"", got)
	}
	for _, key := range []string{"summary", "content"} {
		if got := string(items[2][key]); got != "[]" {
			t.Errorf("output[2].%s = %s, want []", key, got)
		}
	}
}

func TestAssembleResponsesResponsePassesAnUnrecognizedItemThrough(t *testing.T) {
	// A function call or any other item type the package does not model is
	// replayed from the bytes the server sent, so no field is lost.
	raw := `{"id":"fc_1","type":"function_call","call_id":"call_1","name":"f","arguments":"{}"}`
	doc := assemble(t, &State{
		Endpoint:       EndpointResponses,
		CompletedItems: []ResponseItem{{Type: "function_call", Raw: json.RawMessage(raw)}},
	})
	var items []json.RawMessage
	if err := json.Unmarshal(doc["output"], &items); err != nil {
		t.Fatalf("unmarshal output: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("len(output) = %d, want 1", len(items))
	}
	var got, want map[string]any
	if err := json.Unmarshal(items[0], &got); err != nil {
		t.Fatalf("unmarshal item: %v", err)
	}
	if err := json.Unmarshal([]byte(raw), &want); err != nil {
		t.Fatalf("unmarshal want: %v", err)
	}
	for key, wantVal := range want {
		if got[key] != wantVal {
			t.Errorf("item[%q] = %v, want %v", key, got[key], wantVal)
		}
	}
}

func TestMarkBudgetExhaustedIsSafeOnNilState(t *testing.T) {
	MarkBudgetExhausted(nil)
}

func TestMarkBudgetExhaustedFinishesTheRequest(t *testing.T) {
	tests := []struct {
		name       string
		endpoint   Endpoint
		wantFinish string
		wantStatus string
		wantReason string
	}{
		{name: "completions", endpoint: EndpointCompletions, wantFinish: "length"},
		{name: "chat_completions", endpoint: EndpointChatCompletions, wantFinish: "length"},
		{
			name: "responses", endpoint: EndpointResponses,
			wantStatus: "incomplete", wantReason: "max_output_tokens",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			state := &State{Endpoint: tc.endpoint, Text: "partial"}
			MarkBudgetExhausted(state)
			if !state.Completed {
				t.Error("Completed = false, want true: no further attempt is possible")
			}
			if state.FinishReason != tc.wantFinish {
				t.Errorf("FinishReason = %q, want %q", state.FinishReason, tc.wantFinish)
			}
			if state.Status != tc.wantStatus {
				t.Errorf("Status = %q, want %q", state.Status, tc.wantStatus)
			}
			if state.IncompleteReason != tc.wantReason {
				t.Errorf("IncompleteReason = %q, want %q", state.IncompleteReason, tc.wantReason)
			}
		})
	}
}

func TestMarkBudgetExhaustedPromotesThePartialResponsesItem(t *testing.T) {
	state := &State{
		Endpoint:       EndpointResponses,
		CompletedItems: []ResponseItem{{Type: "message", ID: "msg_1", Content: []ResponseContentPart{{Type: "output_text", Text: "done"}}}},
		PartialItem:    &ResponseItem{Type: "message", ID: "msg_2", Content: []ResponseContentPart{{Type: "output_text", Text: "cut off"}}},
	}
	MarkBudgetExhausted(state)

	if state.PartialItem != nil {
		t.Error("PartialItem is still set after being promoted to a completed item")
	}
	if len(state.CompletedItems) != 2 {
		t.Fatalf("len(CompletedItems) = %d, want 2", len(state.CompletedItems))
	}
	if state.CompletedItems[1].Status != "incomplete" {
		t.Errorf("promoted item status = %q, want incomplete", state.CompletedItems[1].Status)
	}
	if state.CompletedItems[1].ID != "msg_2" {
		t.Errorf("promoted item id = %q, want msg_2", state.CompletedItems[1].ID)
	}

	// The promoted item reaches the client as an incomplete output item.
	doc := assemble(t, state)
	var items []map[string]json.RawMessage
	if err := json.Unmarshal(doc["output"], &items); err != nil {
		t.Fatalf("unmarshal output: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("len(output) = %d, want 2", len(items))
	}
	if got := string(items[1]["status"]); got != `"incomplete"` {
		t.Errorf("output[1].status = %s, want \"incomplete\"", got)
	}
}

func TestMarkBudgetExhaustedDropsAnEmptyPartialResponsesItem(t *testing.T) {
	state := &State{Endpoint: EndpointResponses, PartialItem: &ResponseItem{Type: "message"}}
	MarkBudgetExhausted(state)
	if len(state.CompletedItems) != 0 {
		t.Errorf("len(CompletedItems) = %d, want 0: an item with no progress is not output", len(state.CompletedItems))
	}
	if state.PartialItem == nil {
		t.Error("PartialItem was cleared although it was not promoted")
	}
}
