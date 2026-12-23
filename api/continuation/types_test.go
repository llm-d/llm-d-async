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

func TestDetectEndpoint(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  Endpoint
		ok    bool
	}{
		{"a bare completions path", "/v1/completions", EndpointCompletions, true},
		{"a bare chat completions path", "/v1/chat/completions", EndpointChatCompletions, true},
		{"a bare responses path", "/v1/responses", EndpointResponses, true},
		{"an absolute URL", "https://vllm.svc:8000/v1/chat/completions", EndpointChatCompletions, true},
		{"a query string is ignored", "/v1/completions?stream=true", EndpointCompletions, true},
		{"a fragment is ignored", "/v1/responses#frag", EndpointResponses, true},
		{"a trailing slash is ignored", "/v1/chat/completions/", EndpointChatCompletions, true},
		{"a query string after a trailing slash", "/v1/completions/?a=b", EndpointCompletions, true},
		{"an unsupported path", "/v1/embeddings", "", false},
		{"an empty path", "", "", false},
		{"a path that only resembles an endpoint", "/v1/completions/extra", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := DetectEndpoint(tc.input)
			if ok != tc.ok {
				t.Fatalf("DetectEndpoint(%q) ok = %v, want %v", tc.input, ok, tc.ok)
			}
			if got != tc.want {
				t.Errorf("DetectEndpoint(%q) = %q, want %q", tc.input, got, tc.want)
			}
		})
	}
}

// DetectEndpoint suffix-matches, so a prefixed path routes to the endpoint it
// ends with. This pins that behaviour for proxied paths rather than endorsing
// it.
func TestDetectEndpointMatchesAPrefixedPath(t *testing.T) {
	got, ok := DetectEndpoint("/proxy/upstream/v1/chat/completions")
	if !ok || got != EndpointChatCompletions {
		t.Errorf("DetectEndpoint(prefixed) = %q, %v; want %q, true", got, ok, EndpointChatCompletions)
	}
}

func TestOptionsThinkEndTag(t *testing.T) {
	t.Run("an unset tag falls back to the default", func(t *testing.T) {
		if got := (Options{}).thinkEndTag(); got != DefaultThinkEndTag {
			t.Errorf("thinkEndTag() = %q, want %q", got, DefaultThinkEndTag)
		}
	})
	t.Run("a set tag overrides the default", func(t *testing.T) {
		if got := (Options{ThinkEndTag: "</reasoning>"}).thinkEndTag(); got != "</reasoning>" {
			t.Errorf("thinkEndTag() = %q, want %q", got, "</reasoning>")
		}
	})
}

func TestErrorIsComparableAsASentinel(t *testing.T) {
	wrapped := errors.New("outer: " + ErrIncompleteStream.Error())
	if errors.Is(wrapped, ErrIncompleteStream) {
		t.Error("a plain error carrying the same text must not match the sentinel")
	}
	if !errors.Is(ErrIncompleteStream, ErrIncompleteStream) {
		t.Error("the sentinel must match itself")
	}
	if ErrIncompleteStream.Error() == "" {
		t.Error("the sentinel must carry a message")
	}
}

func TestNewStateCarriesOnlyTheEndpoint(t *testing.T) {
	s := NewState(EndpointResponses)
	if s.Endpoint != EndpointResponses {
		t.Errorf("Endpoint = %q, want %q", s.Endpoint, EndpointResponses)
	}
	if s.HasProgress() {
		t.Error("a new state must report no progress")
	}
	if s.Attempt != 0 || s.Completed || s.Text != "" {
		t.Errorf("a new state must be otherwise zero, got %+v", s)
	}
}

func TestResponseItemHasProgress(t *testing.T) {
	cases := []struct {
		name string
		item *ResponseItem
		want bool
	}{
		{"a nil item", nil, false},
		{"an empty item", &ResponseItem{}, false},
		{"an item with a type only", &ResponseItem{Type: "message"}, false},
		{"raw bytes", &ResponseItem{Raw: json.RawMessage(`{}`)}, true},
		{"tool call arguments", &ResponseItem{Arguments: `{"a":1}`}, true},
		{"a function name", &ResponseItem{Name: "get_weather"}, true},
		{"content text", &ResponseItem{Content: []ResponseContentPart{{Text: "hi"}}}, true},
		{"a content refusal", &ResponseItem{Content: []ResponseContentPart{{Refusal: "no"}}}, true},
		{"summary text", &ResponseItem{Summary: []ResponseContentPart{{Text: "because"}}}, true},
		{"an empty content part", &ResponseItem{Content: []ResponseContentPart{{Type: "output_text"}}}, false},
		{"an empty summary part", &ResponseItem{Summary: []ResponseContentPart{{Type: "summary_text"}}}, false},
		// The summary loop tests Text only, unlike the content loop, which also
		// tests Refusal. A /v1/responses reasoning summary carries no refusal.
		{"a summary refusal is not progress", &ResponseItem{Summary: []ResponseContentPart{{Refusal: "no"}}}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.item.HasProgress(); got != tc.want {
				t.Errorf("HasProgress() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestStateHasProgress(t *testing.T) {
	cases := []struct {
		name  string
		state *State
		want  bool
	}{
		{"a nil state", nil, false},
		{"an empty state", &State{}, false},
		{"metadata only", &State{Endpoint: EndpointCompletions, Model: "m", Attempt: 2}, false},
		{"text", &State{Text: "The capital"}, true},
		{"a refusal", &State{Refusal: "no"}, true},
		{"reasoning", &State{Reasoning: "thinking"}, true},
		{"a completed item", &State{CompletedItems: []ResponseItem{{Type: "message"}}}, true},
		{"generated token ids", &State{GeneratedTokenIDs: []int{1, 2}}, true},
		{"a partial item with content", &State{PartialItem: &ResponseItem{Content: []ResponseContentPart{{Text: "hi"}}}}, true},
		{"a partial item without content", &State{PartialItem: &ResponseItem{Type: "message"}}, false},
		// buildInterruptedState clears ToolCalls and sets DroppedPartialToolCall,
		// so an interrupted state never carries one; a tool call survives only in
		// FinalState, where HasProgress is not the gate.
		{"tool calls alone are not progress", &State{ToolCalls: []ChatToolCall{{ID: "call_1"}}}, false},
		// The prompt token IDs come from the original request, not from anything
		// the model generated, so they are not resumable progress on their own.
		{"prompt token ids alone are not progress", &State{PromptTokenIDs: []int{1, 2}}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.state.HasProgress(); got != tc.want {
				t.Errorf("HasProgress() = %v, want %v", got, tc.want)
			}
		})
	}
}

// A checkpoint is marshalled while the accumulator keeps consuming the stream,
// so a clone that shares a backing array with the live state would be rewritten
// under the writer. Each test mutates the clone and asserts the original is
// untouched.
func TestResponseItemCloneIsDeep(t *testing.T) {
	t.Run("a nil item clones to nil", func(t *testing.T) {
		if (*ResponseItem)(nil).Clone() != nil {
			t.Error("Clone() of a nil item must be nil")
		}
	})

	t.Run("content, summary, annotations and raw do not alias", func(t *testing.T) {
		original := &ResponseItem{
			ID:   "item_1",
			Type: "message",
			Content: []ResponseContentPart{
				{Type: "output_text", Text: "hello", Annotations: json.RawMessage(`[{"i":0}]`)},
			},
			Summary: []ResponseContentPart{
				{Type: "summary_text", Text: "because", Annotations: json.RawMessage(`[{"j":1}]`)},
			},
			Raw: json.RawMessage(`{"k":2}`),
		}

		clone := original.Clone()

		clone.Content[0].Text = "mutated"
		clone.Content[0].Annotations[2] = 'X'
		clone.Summary[0].Text = "mutated"
		clone.Summary[0].Annotations[2] = 'X'
		clone.Raw[2] = 'X'

		if original.Content[0].Text != "hello" {
			t.Errorf("Content[0].Text = %q, want %q", original.Content[0].Text, "hello")
		}
		if string(original.Content[0].Annotations) != `[{"i":0}]` {
			t.Errorf("Content[0].Annotations = %s, want %s", original.Content[0].Annotations, `[{"i":0}]`)
		}
		if original.Summary[0].Text != "because" {
			t.Errorf("Summary[0].Text = %q, want %q", original.Summary[0].Text, "because")
		}
		if string(original.Summary[0].Annotations) != `[{"j":1}]` {
			t.Errorf("Summary[0].Annotations = %s, want %s", original.Summary[0].Annotations, `[{"j":1}]`)
		}
		if string(original.Raw) != `{"k":2}` {
			t.Errorf("Raw = %s, want %s", original.Raw, `{"k":2}`)
		}
	})

	t.Run("appending to a cloned slice does not reach the original", func(t *testing.T) {
		original := &ResponseItem{Content: make([]ResponseContentPart, 1, 4)}
		original.Content[0] = ResponseContentPart{Text: "first"}

		clone := original.Clone()
		clone.Content = append(clone.Content, ResponseContentPart{Text: "second"})

		if len(original.Content) != 1 {
			t.Fatalf("len(original.Content) = %d, want 1", len(original.Content))
		}
		if cap(original.Content) > 1 && original.Content[:2][1].Text == "second" {
			t.Error("the clone appended into the original's spare capacity")
		}
	})
}

func TestStateCloneIsDeep(t *testing.T) {
	t.Run("a nil state clones to nil", func(t *testing.T) {
		var s *State
		if s.Clone() != nil {
			t.Error("Clone() on a nil *State did not return nil")
		}
	})

	t.Run("every slice and the partial item are copied", func(t *testing.T) {
		original := &State{
			Endpoint:   EndpointChatCompletions,
			ResponseID: "resp-1",
			Text:       "hello",
			ToolCalls: []ChatToolCall{
				{Index: 0, ID: "call-1", Type: "function", Function: ChatToolCallFunction{Name: "get_weather", Arguments: `{"city":"Vancouver"}`}},
			},
			CompletedItems: []ResponseItem{
				{
					ID:   "item-1",
					Type: "message",
					Summary: []ResponseContentPart{
						{Type: "summary_text", Text: "first summary"},
					},
					Content: []ResponseContentPart{
						{Type: "output_text", Text: "part one", Annotations: json.RawMessage(`[{"a":1}]`)},
					},
					Raw: json.RawMessage(`{"id":"item-1"}`),
				},
			},
			PartialItem: &ResponseItem{
				ID:        "item-2",
				Type:      "function_call",
				Arguments: `{"x":`,
				Raw:       json.RawMessage(`{"id":"item-2"}`),
			},
			PromptTokenIDs:    []int{1, 2, 3},
			GeneratedTokenIDs: []int{4, 5, 6},
		}

		clone := original.Clone()

		// Mutate every indirection the clone owns. None of it may reach the original.
		clone.ToolCalls[0].Function.Arguments = "mutated"
		clone.CompletedItems[0].Summary[0].Text = "mutated"
		clone.CompletedItems[0].Content[0].Text = "mutated"
		clone.CompletedItems[0].Content[0].Annotations[2] = 'Z'
		clone.CompletedItems[0].Raw[2] = 'Z'
		clone.PartialItem.Arguments = "mutated"
		clone.PartialItem.Raw[2] = 'Z'
		clone.PromptTokenIDs[0] = 99
		clone.GeneratedTokenIDs[0] = 99

		if got := original.ToolCalls[0].Function.Arguments; got != `{"city":"Vancouver"}` {
			t.Errorf("original ToolCalls arguments = %q, want the untouched value", got)
		}
		if got := original.CompletedItems[0].Summary[0].Text; got != "first summary" {
			t.Errorf("original CompletedItems summary = %q, want the untouched value", got)
		}
		if got := original.CompletedItems[0].Content[0].Text; got != "part one" {
			t.Errorf("original CompletedItems content text = %q, want the untouched value", got)
		}
		if got := string(original.CompletedItems[0].Content[0].Annotations); got != `[{"a":1}]` {
			t.Errorf("original CompletedItems annotations = %q, want the untouched value", got)
		}
		if got := string(original.CompletedItems[0].Raw); got != `{"id":"item-1"}` {
			t.Errorf("original CompletedItems raw = %q, want the untouched value", got)
		}
		if got := original.PartialItem.Arguments; got != `{"x":` {
			t.Errorf("original PartialItem arguments = %q, want the untouched value", got)
		}
		if got := string(original.PartialItem.Raw); got != `{"id":"item-2"}` {
			t.Errorf("original PartialItem raw = %q, want the untouched value", got)
		}
		if got := original.PromptTokenIDs[0]; got != 1 {
			t.Errorf("original PromptTokenIDs[0] = %d, want 1", got)
		}
		if got := original.GeneratedTokenIDs[0]; got != 4 {
			t.Errorf("original GeneratedTokenIDs[0] = %d, want 4", got)
		}
		if clone.PartialItem == original.PartialItem {
			t.Error("the clone shares the original's PartialItem pointer")
		}
	})

	t.Run("appending to a cloned slice does not write into the original", func(t *testing.T) {
		// A shallow copy of a slice with spare capacity lets an append on the
		// clone overwrite an element the original can still reach.
		ids := make([]int, 1, 4)
		ids[0] = 7
		original := &State{Endpoint: EndpointCompletions, GeneratedTokenIDs: ids}

		clone := original.Clone()
		clone.GeneratedTokenIDs = append(clone.GeneratedTokenIDs, 8)

		if len(original.GeneratedTokenIDs) != 1 {
			t.Fatalf("len(original.GeneratedTokenIDs) = %d, want 1", len(original.GeneratedTokenIDs))
		}
		if cap(original.GeneratedTokenIDs) > 1 && original.GeneratedTokenIDs[:2][1] == 8 {
			t.Error("the clone appended into the original's spare capacity")
		}
	})

	t.Run("a cloned state survives a JSON round trip", func(t *testing.T) {
		original := &State{
			Endpoint:          EndpointResponses,
			Attempt:           2,
			InReasoning:       true,
			Reasoning:         "thinking",
			CompletedItems:    []ResponseItem{{ID: "item-1", Type: "message"}},
			Usage:             UsageState{OriginalPromptTokens: 10, GeneratedTokens: 20, RecomputedPromptTokens: 5},
			GeneratedTokenIDs: []int{1, 2},
		}

		want, err := json.Marshal(original)
		if err != nil {
			t.Fatalf("json.Marshal(original) = %v", err)
		}
		got, err := json.Marshal(original.Clone())
		if err != nil {
			t.Fatalf("json.Marshal(clone) = %v", err)
		}
		if string(got) != string(want) {
			t.Errorf("clone marshalled to %s, want %s", got, want)
		}

		// A checkpoint is stored as JSON and read back, so decoding has to
		// return the same state the clone encoded.
		var decoded State
		if err := json.Unmarshal(got, &decoded); err != nil {
			t.Fatalf("json.Unmarshal(clone) = %v", err)
		}
		redone, err := json.Marshal(&decoded)
		if err != nil {
			t.Fatalf("json.Marshal(decoded) = %v", err)
		}
		if string(redone) != string(want) {
			t.Errorf("decoded state marshalled to %s, want %s", redone, want)
		}
	})

	t.Run("cloning an empty preallocated slice shares no capacity", func(t *testing.T) {
		original := &State{
			Endpoint:          EndpointChatCompletions,
			ToolCalls:         make([]ChatToolCall, 0, 4),
			GeneratedTokenIDs: make([]int, 0, 4),
			CompletedItems:    make([]ResponseItem, 0, 4),
		}

		clone := original.Clone()
		clone.GeneratedTokenIDs = append(clone.GeneratedTokenIDs, 7)
		clone.ToolCalls = append(clone.ToolCalls, ChatToolCall{ID: "call-1"})
		clone.CompletedItems = append(clone.CompletedItems, ResponseItem{ID: "item-1"})

		if got := original.GeneratedTokenIDs[:1]; got[0] == 7 {
			t.Error("the clone appended into the original's GeneratedTokenIDs capacity")
		}
		if got := original.ToolCalls[:1]; got[0].ID == "call-1" {
			t.Error("the clone appended into the original's ToolCalls capacity")
		}
		if got := original.CompletedItems[:1]; got[0].ID == "item-1" {
			t.Error("the clone appended into the original's CompletedItems capacity")
		}
	})
}
