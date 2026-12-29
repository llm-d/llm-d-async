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
	"slices"
	"testing"
)

// decodeDoc unmarshals a built request body into its top-level fields. Tests
// compare decoded values rather than raw JSON text, because map marshalling
// does not guarantee key order.
func decodeDoc(t *testing.T, body []byte) map[string]json.RawMessage {
	t.Helper()
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatalf("unmarshal built body: %v\nbody: %s", err, body)
	}
	return doc
}

// decodeField unmarshals one field of a built request body into out.
func decodeField(t *testing.T, doc map[string]json.RawMessage, key string, out any) {
	t.Helper()
	raw, ok := doc[key]
	if !ok {
		t.Fatalf("built body has no %q field", key)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		t.Fatalf("unmarshal %q (%s): %v", key, raw, err)
	}
}

func TestCheckEligibility(t *testing.T) {
	tests := []struct {
		name     string
		endpoint Endpoint
		body     string
		opts     Options
		wantErr  error
	}{
		{
			name:     "a plain completions request is eligible",
			endpoint: EndpointCompletions,
			body:     `{"model":"m","prompt":"hi"}`,
		},
		{
			name:     "a plain chat request is eligible",
			endpoint: EndpointChatCompletions,
			body:     `{"model":"m","messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name:     "a plain responses request is eligible",
			endpoint: EndpointResponses,
			body:     `{"model":"m","input":"hi"}`,
		},
		{
			name:     "an unknown endpoint is rejected",
			endpoint: Endpoint("/v1/embeddings"),
			body:     `{"model":"m"}`,
			wantErr:  ErrUnsupportedEndpoint,
		},
		{
			name:     "a body that is not a JSON object is rejected",
			endpoint: EndpointCompletions,
			body:     `["not","an","object"]`,
			wantErr:  ErrInvalidRequestJSON,
		},
		// Only one generation can be continued: with several in flight there is
		// no way to say which one the accumulated text belongs to.
		{
			name:     "n greater than one is rejected",
			endpoint: EndpointCompletions,
			body:     `{"prompt":"hi","n":2}`,
			wantErr:  ErrMultipleChoices,
		},
		{
			name:     "n of one is allowed",
			endpoint: EndpointCompletions,
			body:     `{"prompt":"hi","n":1}`,
		},
		{
			name:     "a null n is ignored",
			endpoint: EndpointCompletions,
			body:     `{"prompt":"hi","n":null}`,
		},
		{
			name:     "a non-integer n is rejected as malformed",
			endpoint: EndpointCompletions,
			body:     `{"prompt":"hi","n":"two"}`,
			wantErr:  ErrInvalidRequestJSON,
		},
		{
			name:     "best_of greater than one is rejected",
			endpoint: EndpointCompletions,
			body:     `{"prompt":"hi","best_of":4}`,
			wantErr:  ErrMultipleChoices,
		},
		{
			name:     "a non-integer best_of is rejected as malformed",
			endpoint: EndpointCompletions,
			body:     `{"prompt":"hi","best_of":{}}`,
			wantErr:  ErrInvalidRequestJSON,
		},
		// echo and logprobs describe the prompt as the server saw it. A
		// continuation sends a different, longer prompt, so neither can be
		// reproduced faithfully.
		{
			name:     "echo is rejected on completions",
			endpoint: EndpointCompletions,
			body:     `{"prompt":"hi","echo":true}`,
			wantErr:  ErrUnsupportedEndpoint,
		},
		{
			name:     "echo set to false is allowed",
			endpoint: EndpointCompletions,
			body:     `{"prompt":"hi","echo":false}`,
		},
		{
			name:     "a non-boolean echo is rejected as malformed",
			endpoint: EndpointCompletions,
			body:     `{"prompt":"hi","echo":"yes"}`,
			wantErr:  ErrInvalidRequestJSON,
		},
		{
			name:     "completions logprobs is an integer and is rejected when set",
			endpoint: EndpointCompletions,
			body:     `{"prompt":"hi","logprobs":5}`,
			wantErr:  ErrUnsupportedEndpoint,
		},
		{
			name:     "a non-integer completions logprobs is rejected as malformed",
			endpoint: EndpointCompletions,
			body:     `{"prompt":"hi","logprobs":"five"}`,
			wantErr:  ErrInvalidRequestJSON,
		},
		{
			name:     "completions logprobs of zero still requests the chosen token and is rejected",
			endpoint: EndpointCompletions,
			body:     `{"prompt":"hi","logprobs":0}`,
			wantErr:  ErrUnsupportedEndpoint,
		},
		{
			name:     "a null completions logprobs disables them and is allowed",
			endpoint: EndpointCompletions,
			body:     `{"prompt":"hi","logprobs":null}`,
		},
		{
			name:     "chat logprobs is a boolean and is rejected when true",
			endpoint: EndpointChatCompletions,
			body:     `{"messages":[],"logprobs":true}`,
			wantErr:  ErrUnsupportedEndpoint,
		},
		{
			name:     "chat logprobs set to false is allowed",
			endpoint: EndpointChatCompletions,
			body:     `{"messages":[],"logprobs":false}`,
		},
		{
			name:     "an integer chat logprobs is rejected as malformed",
			endpoint: EndpointChatCompletions,
			body:     `{"messages":[],"logprobs":5}`,
			wantErr:  ErrInvalidRequestJSON,
		},
		{
			name:     "a missing prompt is rejected",
			endpoint: EndpointCompletions,
			body:     `{"model":"m"}`,
			wantErr:  ErrInvalidRequestJSON,
		},
		{
			name:     "a null prompt is rejected",
			endpoint: EndpointCompletions,
			body:     `{"prompt":null}`,
			wantErr:  ErrInvalidRequestJSON,
		},
		{
			name:     "a numeric prompt is rejected",
			endpoint: EndpointCompletions,
			body:     `{"prompt":42}`,
			wantErr:  ErrInvalidRequestJSON,
		},
		// A token-ID prompt can only be continued when the caller opted into
		// carrying token IDs, otherwise there is nothing to append to it.
		{
			name:     "a token-id prompt needs TokenExact",
			endpoint: EndpointCompletions,
			body:     `{"prompt":[1,2,3]}`,
			wantErr:  ErrMissingTokenIDs,
		},
		{
			name:     "a token-id prompt is eligible with TokenExact",
			endpoint: EndpointCompletions,
			body:     `{"prompt":[1,2,3]}`,
			opts:     Options{TokenExact: true},
		},
		{
			name:     "an empty token-id prompt is rejected",
			endpoint: EndpointCompletions,
			body:     `{"prompt":[]}`,
			opts:     Options{TokenExact: true},
			wantErr:  ErrInvalidRequestJSON,
		},
		{
			name:     "a batch prompt of strings is rejected",
			endpoint: EndpointCompletions,
			body:     `{"prompt":["one","two"]}`,
			opts:     Options{TokenExact: true},
			wantErr:  ErrMultipleChoices,
		},
		{
			name:     "missing messages is rejected",
			endpoint: EndpointChatCompletions,
			body:     `{"model":"m"}`,
			wantErr:  ErrInvalidRequestJSON,
		},
		{
			name:     "a non-array messages is rejected",
			endpoint: EndpointChatCompletions,
			body:     `{"messages":"hi"}`,
			wantErr:  ErrInvalidRequestJSON,
		},
		{
			name:     "missing input is rejected",
			endpoint: EndpointResponses,
			body:     `{"model":"m"}`,
			wantErr:  ErrInvalidRequestJSON,
		},
		{
			name:     "an array input is eligible",
			endpoint: EndpointResponses,
			body:     `{"input":[{"role":"user","content":"hi"}]}`,
		},
		{
			name:     "a numeric input is rejected",
			endpoint: EndpointResponses,
			body:     `{"input":7}`,
			wantErr:  ErrInvalidRequestJSON,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckEligibility(tc.endpoint, []byte(tc.body), tc.opts)
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("CheckEligibility() = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("CheckEligibility() = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestPrepareStreamRequest(t *testing.T) {
	t.Run("streaming and usage reporting are forced on", func(t *testing.T) {
		body, err := PrepareStreamRequest(EndpointChatCompletions,
			[]byte(`{"model":"m","messages":[{"role":"user","content":"hi"}],"temperature":0.7}`), Options{})
		if err != nil {
			t.Fatalf("PrepareStreamRequest() = %v", err)
		}
		doc := decodeDoc(t, body)

		if got := string(doc["stream"]); got != "true" {
			t.Errorf("stream = %s, want true", got)
		}

		var streamOpts map[string]bool
		decodeField(t, doc, "stream_options", &streamOpts)
		// continuous_usage_stats is what makes checkpointing possible: without
		// it vLLM reports token counts only in the final chunk, so a stream
		// that dies early reports none at all.
		if !streamOpts["include_usage"] || !streamOpts["continuous_usage_stats"] {
			t.Errorf("stream_options = %v, want both usage flags true", streamOpts)
		}

		// Everything the caller sent must survive untouched.
		if got := string(doc["temperature"]); got != "0.7" {
			t.Errorf("temperature = %s, want 0.7", got)
		}
		if got := string(doc["model"]); got != `"m"` {
			t.Errorf("model = %s, want \"m\"", got)
		}
	})

	t.Run("existing stream_options keys are preserved", func(t *testing.T) {
		body, err := PrepareStreamRequest(EndpointCompletions,
			[]byte(`{"prompt":"hi","stream_options":{"some_other_flag":true,"include_usage":false}}`), Options{})
		if err != nil {
			t.Fatalf("PrepareStreamRequest() = %v", err)
		}
		var streamOpts map[string]bool
		decodeField(t, decodeDoc(t, body), "stream_options", &streamOpts)
		if !streamOpts["some_other_flag"] {
			t.Error("an unrelated stream_options key was dropped")
		}
		if !streamOpts["include_usage"] {
			t.Error("include_usage = false, want it overridden to true")
		}
	})

	t.Run("a null stream_options is replaced rather than parsed", func(t *testing.T) {
		body, err := PrepareStreamRequest(EndpointCompletions,
			[]byte(`{"prompt":"hi","stream_options":null}`), Options{})
		if err != nil {
			t.Fatalf("PrepareStreamRequest() = %v", err)
		}
		var streamOpts map[string]bool
		decodeField(t, decodeDoc(t, body), "stream_options", &streamOpts)
		if !streamOpts["include_usage"] {
			t.Error("include_usage was not set over a null stream_options")
		}
	})

	t.Run("a malformed stream_options is rejected", func(t *testing.T) {
		_, err := PrepareStreamRequest(EndpointCompletions,
			[]byte(`{"prompt":"hi","stream_options":"nope"}`), Options{})
		if !errors.Is(err, ErrInvalidRequestJSON) {
			t.Fatalf("PrepareStreamRequest() = %v, want ErrInvalidRequestJSON", err)
		}
	})

	t.Run("TokenExact asks the server to return token IDs", func(t *testing.T) {
		body, err := PrepareStreamRequest(EndpointCompletions,
			[]byte(`{"prompt":"hi"}`), Options{TokenExact: true})
		if err != nil {
			t.Fatalf("PrepareStreamRequest() = %v", err)
		}
		if got := string(decodeDoc(t, body)["return_token_ids"]); got != "true" {
			t.Errorf("return_token_ids = %s, want true", got)
		}
	})

	t.Run("responses takes stream but not the completions-only options", func(t *testing.T) {
		body, err := PrepareStreamRequest(EndpointResponses,
			[]byte(`{"input":"hi"}`), Options{TokenExact: true})
		if err != nil {
			t.Fatalf("PrepareStreamRequest() = %v", err)
		}
		doc := decodeDoc(t, body)
		if got := string(doc["stream"]); got != "true" {
			t.Errorf("stream = %s, want true", got)
		}
		if _, ok := doc["stream_options"]; ok {
			t.Error("stream_options was set on /v1/responses, which does not accept it")
		}
		if _, ok := doc["return_token_ids"]; ok {
			t.Error("return_token_ids was set on /v1/responses, which does not accept it")
		}
	})

	t.Run("an ineligible request is rejected before rewriting", func(t *testing.T) {
		_, err := PrepareStreamRequest(EndpointCompletions, []byte(`{"prompt":"hi","n":3}`), Options{})
		if !errors.Is(err, ErrMultipleChoices) {
			t.Fatalf("PrepareStreamRequest() = %v, want ErrMultipleChoices", err)
		}
	})

	t.Run("a body that is not a JSON object is rejected", func(t *testing.T) {
		_, err := PrepareStreamRequest(EndpointCompletions, []byte(`[1,2,3]`), Options{})
		if !errors.Is(err, ErrInvalidRequestJSON) {
			t.Fatalf("PrepareStreamRequest() = %v, want ErrInvalidRequestJSON", err)
		}
	})

	t.Run("an unknown endpoint is rejected", func(t *testing.T) {
		_, err := PrepareStreamRequest(Endpoint("/v1/embeddings"), []byte(`{}`), Options{})
		if !errors.Is(err, ErrUnsupportedEndpoint) {
			t.Fatalf("PrepareStreamRequest() = %v, want ErrUnsupportedEndpoint", err)
		}
	})
}

func TestBuildContinuationRequestRejectsBadInput(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		state   *State
		wantErr error
	}{
		{
			name:    "a nil state",
			body:    `{"prompt":"hi"}`,
			state:   nil,
			wantErr: ErrUnsupportedEndpoint,
		},
		{
			name:    "an unknown endpoint on the state",
			body:    `{"prompt":"hi"}`,
			state:   &State{Endpoint: Endpoint("/v1/embeddings")},
			wantErr: ErrUnsupportedEndpoint,
		},
		{
			name:    "a body that is not a JSON object",
			body:    `"just a string"`,
			state:   &State{Endpoint: EndpointCompletions},
			wantErr: ErrInvalidRequestJSON,
		},
		{
			name:    "a request that was never eligible",
			body:    `{"prompt":"hi","n":2}`,
			state:   &State{Endpoint: EndpointCompletions, Text: " there"},
			wantErr: ErrMultipleChoices,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := BuildContinuationRequest([]byte(tc.body), tc.state, Options{})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("BuildContinuationRequest() = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestBuildContinuationRequestRejectsMalformedStreamOptions(t *testing.T) {
	// applyStreamFields runs on both paths through BuildContinuationRequest,
	// so a malformed stream_options must be caught whether or not there is
	// progress to continue from.
	body := []byte(`{"prompt":"hi","stream_options":"nope"}`)

	t.Run("with no progress", func(t *testing.T) {
		_, _, err := BuildContinuationRequest(body, NewState(EndpointCompletions), Options{})
		if !errors.Is(err, ErrInvalidRequestJSON) {
			t.Fatalf("BuildContinuationRequest() = %v, want ErrInvalidRequestJSON", err)
		}
	})

	t.Run("with progress", func(t *testing.T) {
		state := &State{Endpoint: EndpointCompletions, Text: " more"}
		_, _, err := BuildContinuationRequest(body, state, Options{})
		if !errors.Is(err, ErrInvalidRequestJSON) {
			t.Fatalf("BuildContinuationRequest() = %v, want ErrInvalidRequestJSON", err)
		}
	})
}

func TestBuildContinuationRequestWithoutProgress(t *testing.T) {
	// No progress means there is nothing to continue from, so this degrades to
	// an ordinary retry: stream the original request again, unmodified.
	original := `{"model":"m","prompt":"hi","max_tokens":100}`
	body, exhausted, err := BuildContinuationRequest([]byte(original),
		NewState(EndpointCompletions), Options{})
	if err != nil {
		t.Fatalf("BuildContinuationRequest() = %v", err)
	}
	if exhausted {
		t.Error("budgetExhausted = true, want false")
	}
	doc := decodeDoc(t, body)
	if got := string(doc["prompt"]); got != `"hi"` {
		t.Errorf("prompt = %s, want the original prompt", got)
	}
	if got := string(doc["max_tokens"]); got != "100" {
		t.Errorf("max_tokens = %s, want the original budget", got)
	}
	if got := string(doc["stream"]); got != "true" {
		t.Errorf("stream = %s, want true", got)
	}
}

func TestBuildContinuationRequestTokenBudget(t *testing.T) {
	tests := []struct {
		name          string
		endpoint      Endpoint
		body          string
		generated     int
		wantField     string
		wantRemaining string
		wantExhausted bool
		wantErr       error
	}{
		{
			name:          "completions max_tokens is reduced by what was generated",
			endpoint:      EndpointCompletions,
			body:          `{"prompt":"hi","max_tokens":4000}`,
			generated:     3700,
			wantField:     "max_tokens",
			wantRemaining: "300",
		},
		{
			name:          "the budget is exhausted when generation reached the limit",
			endpoint:      EndpointCompletions,
			body:          `{"prompt":"hi","max_tokens":4000}`,
			generated:     4000,
			wantExhausted: true,
		},
		{
			name:          "the budget is exhausted when generation passed the limit",
			endpoint:      EndpointCompletions,
			body:          `{"prompt":"hi","max_tokens":100}`,
			generated:     250,
			wantExhausted: true,
		},
		{
			name:          "chat prefers max_completion_tokens",
			endpoint:      EndpointChatCompletions,
			body:          `{"messages":[],"max_completion_tokens":500}`,
			generated:     200,
			wantField:     "max_completion_tokens",
			wantRemaining: "300",
		},
		{
			name:          "chat reports exhaustion from max_completion_tokens",
			endpoint:      EndpointChatCompletions,
			body:          `{"messages":[],"max_completion_tokens":500,"max_tokens":9000}`,
			generated:     500,
			wantExhausted: true,
		},
		{
			name:          "chat also reduces a legacy max_tokens",
			endpoint:      EndpointChatCompletions,
			body:          `{"messages":[],"max_tokens":500}`,
			generated:     200,
			wantField:     "max_tokens",
			wantRemaining: "300",
		},
		{
			name:          "responses reduces max_output_tokens",
			endpoint:      EndpointResponses,
			body:          `{"input":"hi","max_output_tokens":80}`,
			generated:     30,
			wantField:     "max_output_tokens",
			wantRemaining: "50",
		},
		{
			name:      "an absent budget is left absent",
			endpoint:  EndpointCompletions,
			body:      `{"prompt":"hi"}`,
			generated: 500,
		},
		{
			name:          "a null budget is left null",
			endpoint:      EndpointCompletions,
			body:          `{"prompt":"hi","max_tokens":null}`,
			generated:     500,
			wantField:     "max_tokens",
			wantRemaining: "null",
		},
		{
			name:          "a zero budget means unlimited and is left alone",
			endpoint:      EndpointCompletions,
			body:          `{"prompt":"hi","max_tokens":0}`,
			generated:     500,
			wantField:     "max_tokens",
			wantRemaining: "0",
		},
		{
			name:      "a malformed budget is rejected",
			endpoint:  EndpointCompletions,
			body:      `{"prompt":"hi","max_tokens":"lots"}`,
			generated: 10,
			wantErr:   ErrInvalidRequestJSON,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			state := &State{
				Endpoint: tc.endpoint,
				Text:     "some generated text",
				Usage:    UsageState{GeneratedTokens: tc.generated},
			}
			body, exhausted, err := BuildContinuationRequest([]byte(tc.body), state, Options{})

			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("BuildContinuationRequest() = %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("BuildContinuationRequest() = %v", err)
			}
			if exhausted != tc.wantExhausted {
				t.Fatalf("budgetExhausted = %v, want %v", exhausted, tc.wantExhausted)
			}
			if tc.wantExhausted {
				// An exhausted budget returns no body: the caller finalizes the
				// response it already has instead of sending a 0-budget request.
				if body != nil {
					t.Errorf("body = %s, want nil when the budget is exhausted", body)
				}
				return
			}
			doc := decodeDoc(t, body)
			if tc.wantField == "" {
				if _, ok := doc["max_tokens"]; ok {
					t.Error("max_tokens was invented on a request that had no budget")
				}
				return
			}
			if got := string(doc[tc.wantField]); got != tc.wantRemaining {
				t.Errorf("%s = %s, want %s", tc.wantField, got, tc.wantRemaining)
			}
		})
	}
}

// A chat request may carry both caps. The table above asserts one field per
// case, so the pair is checked on its own.
func TestBuildContinuationRequestReducesBothChatBudgets(t *testing.T) {
	state := &State{
		Endpoint: EndpointChatCompletions,
		Text:     "some generated text",
		Usage:    UsageState{GeneratedTokens: 200},
	}
	body, exhausted, err := BuildContinuationRequest(
		[]byte(`{"messages":[],"max_completion_tokens":500,"max_tokens":300}`), state, Options{})
	if err != nil {
		t.Fatalf("BuildContinuationRequest() = %v", err)
	}
	if exhausted {
		t.Fatal("budgetExhausted = true, want false while both caps have room")
	}
	doc := decodeDoc(t, body)
	if got := string(doc["max_completion_tokens"]); got != "300" {
		t.Errorf("max_completion_tokens = %s, want 300", got)
	}
	if got := string(doc["max_tokens"]); got != "100" {
		t.Errorf("max_tokens = %s, want 100", got)
	}
}

func TestBuildContinuationRequestForCompletions(t *testing.T) {
	t.Run("the generated text is appended to the string prompt", func(t *testing.T) {
		state := &State{Endpoint: EndpointCompletions, Text: " and then some"}
		body, _, err := BuildContinuationRequest([]byte(`{"prompt":"once upon"}`), state, Options{})
		if err != nil {
			t.Fatalf("BuildContinuationRequest() = %v", err)
		}
		var prompt string
		decodeField(t, decodeDoc(t, body), "prompt", &prompt)
		if prompt != "once upon and then some" {
			t.Errorf("prompt = %q, want the original plus the generated text", prompt)
		}
	})

	t.Run("generated token IDs are appended to a token-id prompt", func(t *testing.T) {
		state := &State{
			Endpoint:          EndpointCompletions,
			Text:              "ignored for token prompts",
			GeneratedTokenIDs: []int{40, 50},
		}
		body, _, err := BuildContinuationRequest([]byte(`{"prompt":[10,20,30]}`), state,
			Options{TokenExact: true})
		if err != nil {
			t.Fatalf("BuildContinuationRequest() = %v", err)
		}
		var prompt []int
		decodeField(t, decodeDoc(t, body), "prompt", &prompt)
		want := []int{10, 20, 30, 40, 50}
		if len(prompt) != len(want) {
			t.Fatalf("prompt = %v, want %v", prompt, want)
		}
		for i := range want {
			if prompt[i] != want[i] {
				t.Fatalf("prompt = %v, want %v", prompt, want)
			}
		}
	})

	t.Run("a token-id prompt with no generated token IDs is rejected", func(t *testing.T) {
		// The accumulated text cannot be appended to a token-ID prompt, so
		// without token IDs there is no way to express the progress.
		state := &State{Endpoint: EndpointCompletions, Text: "progress but no ids"}
		_, _, err := BuildContinuationRequest([]byte(`{"prompt":[1,2]}`), state,
			Options{TokenExact: true})
		if !errors.Is(err, ErrMissingTokenIDs) {
			t.Fatalf("BuildContinuationRequest() = %v, want ErrMissingTokenIDs", err)
		}
	})

	t.Run("TokenExact attaches the full token sequence for KV reuse", func(t *testing.T) {
		state := &State{
			Endpoint:          EndpointCompletions,
			Text:              " more",
			PromptTokenIDs:    []int{1, 2},
			GeneratedTokenIDs: []int{3, 4},
		}
		body, _, err := BuildContinuationRequest([]byte(`{"prompt":"hi"}`), state,
			Options{TokenExact: true})
		if err != nil {
			t.Fatalf("BuildContinuationRequest() = %v", err)
		}
		var kv struct {
			PromptTokenIDs []int `json:"prompt_token_ids"`
		}
		decodeField(t, decodeDoc(t, body), "kv_transfer_params", &kv)
		want := []int{1, 2, 3, 4}
		if len(kv.PromptTokenIDs) != len(want) {
			t.Fatalf("kv_transfer_params.prompt_token_ids = %v, want %v", kv.PromptTokenIDs, want)
		}
		for i := range want {
			if kv.PromptTokenIDs[i] != want[i] {
				t.Fatalf("kv_transfer_params.prompt_token_ids = %v, want %v", kv.PromptTokenIDs, want)
			}
		}
	})

	t.Run("existing kv_transfer_params keys are preserved", func(t *testing.T) {
		state := &State{
			Endpoint:          EndpointCompletions,
			Text:              " more",
			PromptTokenIDs:    []int{1},
			GeneratedTokenIDs: []int{2},
		}
		body, _, err := BuildContinuationRequest(
			[]byte(`{"prompt":"hi","kv_transfer_params":{"do_remote_decode":true}}`), state,
			Options{TokenExact: true})
		if err != nil {
			t.Fatalf("BuildContinuationRequest() = %v", err)
		}
		var kv map[string]json.RawMessage
		decodeField(t, decodeDoc(t, body), "kv_transfer_params", &kv)
		if got := string(kv["do_remote_decode"]); got != "true" {
			t.Errorf("do_remote_decode = %s, want it preserved", got)
		}
		if _, ok := kv["prompt_token_ids"]; !ok {
			t.Error("prompt_token_ids was not added alongside the existing keys")
		}
	})

	t.Run("a malformed kv_transfer_params is rejected", func(t *testing.T) {
		state := &State{
			Endpoint:          EndpointCompletions,
			Text:              " more",
			PromptTokenIDs:    []int{1},
			GeneratedTokenIDs: []int{2},
		}
		_, _, err := BuildContinuationRequest(
			[]byte(`{"prompt":"hi","kv_transfer_params":"nope"}`), state,
			Options{TokenExact: true})
		if !errors.Is(err, ErrInvalidRequestJSON) {
			t.Fatalf("BuildContinuationRequest() = %v, want ErrInvalidRequestJSON", err)
		}
	})

	t.Run("without TokenExact no KV params are attached", func(t *testing.T) {
		state := &State{
			Endpoint:          EndpointCompletions,
			Text:              " more",
			PromptTokenIDs:    []int{1},
			GeneratedTokenIDs: []int{2},
		}
		body, _, err := BuildContinuationRequest([]byte(`{"prompt":"hi"}`), state, Options{})
		if err != nil {
			t.Fatalf("BuildContinuationRequest() = %v", err)
		}
		if _, ok := decodeDoc(t, body)["kv_transfer_params"]; ok {
			t.Error("kv_transfer_params was attached without TokenExact")
		}
	})
}

func TestBuildContinuationRequestForChat(t *testing.T) {
	type chatMessage struct {
		Role      string `json:"role"`
		Content   string `json:"content"`
		Reasoning string `json:"reasoning"`
	}

	t.Run("the generated text becomes a trailing assistant message", func(t *testing.T) {
		state := &State{Endpoint: EndpointChatCompletions, Text: "partial answer"}
		body, _, err := BuildContinuationRequest(
			[]byte(`{"messages":[{"role":"user","content":"hi"}]}`), state, Options{})
		if err != nil {
			t.Fatalf("BuildContinuationRequest() = %v", err)
		}
		doc := decodeDoc(t, body)

		var msgs []chatMessage
		decodeField(t, doc, "messages", &msgs)
		if len(msgs) != 2 {
			t.Fatalf("len(messages) = %d, want 2", len(msgs))
		}
		if msgs[0].Role != "user" || msgs[0].Content != "hi" {
			t.Errorf("messages[0] = %+v, want the original user turn", msgs[0])
		}
		if msgs[1].Role != "assistant" || msgs[1].Content != "partial answer" {
			t.Errorf("messages[1] = %+v, want the accumulated assistant turn", msgs[1])
		}

		// These two tell vLLM to extend the final assistant turn rather than
		// open a new one, which is what makes the result read as one answer.
		if got := string(doc["continue_final_message"]); got != "true" {
			t.Errorf("continue_final_message = %s, want true", got)
		}
		if got := string(doc["add_generation_prompt"]); got != "false" {
			t.Errorf("add_generation_prompt = %s, want false", got)
		}
	})

	t.Run("reasoning is carried on the assistant message when present", func(t *testing.T) {
		state := &State{
			Endpoint:    EndpointChatCompletions,
			Reasoning:   "half a thought",
			InReasoning: true,
		}
		body, _, err := BuildContinuationRequest(
			[]byte(`{"messages":[{"role":"user","content":"hi"}]}`), state, Options{})
		if err != nil {
			t.Fatalf("BuildContinuationRequest() = %v", err)
		}
		var msgs []json.RawMessage
		decodeField(t, decodeDoc(t, body), "messages", &msgs)
		var last map[string]json.RawMessage
		if err := json.Unmarshal(msgs[len(msgs)-1], &last); err != nil {
			t.Fatalf("unmarshal trailing message: %v", err)
		}
		if got := string(last["reasoning"]); got != `"half a thought"` {
			t.Errorf("assistant reasoning = %s, want the accumulated reasoning", got)
		}
		// Content stays present but empty: vLLM needs the field to exist in
		// order to attach the reasoning to the message. Decoding into a raw
		// map keeps an omitted key distinguishable from an empty string.
		raw, ok := last["content"]
		if !ok {
			t.Fatal("the content field was omitted")
		}
		if string(raw) != `""` {
			t.Errorf("assistant content = %s, want an empty string", raw)
		}
	})

	t.Run("reasoning is omitted when there is none", func(t *testing.T) {
		state := &State{Endpoint: EndpointChatCompletions, Text: "answer"}
		body, _, err := BuildContinuationRequest(
			[]byte(`{"messages":[{"role":"user","content":"hi"}]}`), state, Options{})
		if err != nil {
			t.Fatalf("BuildContinuationRequest() = %v", err)
		}
		var msgs []json.RawMessage
		decodeField(t, decodeDoc(t, body), "messages", &msgs)
		var last map[string]json.RawMessage
		if err := json.Unmarshal(msgs[len(msgs)-1], &last); err != nil {
			t.Fatalf("unmarshal trailing message: %v", err)
		}
		if _, ok := last["reasoning"]; ok {
			t.Error("an empty reasoning field was sent")
		}
	})

	t.Run("a refusal prefix is carried onto the assistant message", func(t *testing.T) {
		state := &State{Endpoint: EndpointChatCompletions, Refusal: "I cannot help with"}
		body, _, err := BuildContinuationRequest(
			[]byte(`{"messages":[{"role":"user","content":"hi"}]}`), state, Options{})
		if err != nil {
			t.Fatalf("BuildContinuationRequest() = %v", err)
		}
		var msgs []json.RawMessage
		decodeField(t, decodeDoc(t, body), "messages", &msgs)
		var last map[string]json.RawMessage
		if err := json.Unmarshal(msgs[len(msgs)-1], &last); err != nil {
			t.Fatalf("unmarshal trailing message: %v", err)
		}
		if got := string(last["refusal"]); got != `"I cannot help with"` {
			t.Errorf("assistant refusal = %s, want the accumulated refusal", got)
		}
	})

	t.Run("a refusal field is omitted when there is none", func(t *testing.T) {
		state := &State{Endpoint: EndpointChatCompletions, Text: "answer"}
		body, _, err := BuildContinuationRequest(
			[]byte(`{"messages":[{"role":"user","content":"hi"}]}`), state, Options{})
		if err != nil {
			t.Fatalf("BuildContinuationRequest() = %v", err)
		}
		var msgs []json.RawMessage
		decodeField(t, decodeDoc(t, body), "messages", &msgs)
		var last map[string]json.RawMessage
		if err := json.Unmarshal(msgs[len(msgs)-1], &last); err != nil {
			t.Fatalf("unmarshal trailing message: %v", err)
		}
		if _, ok := last["refusal"]; ok {
			t.Error("an empty refusal field was sent")
		}
	})

	t.Run("a malformed kv_transfer_params is rejected", func(t *testing.T) {
		state := &State{
			Endpoint:          EndpointChatCompletions,
			Text:              "answer",
			PromptTokenIDs:    []int{1},
			GeneratedTokenIDs: []int{2},
		}
		_, _, err := BuildContinuationRequest(
			[]byte(`{"messages":[],"kv_transfer_params":"nope"}`), state,
			Options{TokenExact: true})
		if !errors.Is(err, ErrInvalidRequestJSON) {
			t.Fatalf("BuildContinuationRequest() = %v, want ErrInvalidRequestJSON", err)
		}
	})

	t.Run("TokenExact attaches the full token sequence on chat", func(t *testing.T) {
		state := &State{
			Endpoint:          EndpointChatCompletions,
			Text:              "answer",
			PromptTokenIDs:    []int{7, 8},
			GeneratedTokenIDs: []int{9},
		}
		body, _, err := BuildContinuationRequest(
			[]byte(`{"messages":[{"role":"user","content":"hi"}]}`), state,
			Options{TokenExact: true})
		if err != nil {
			t.Fatalf("BuildContinuationRequest() = %v", err)
		}
		var kv struct {
			PromptTokenIDs []int `json:"prompt_token_ids"`
		}
		decodeField(t, decodeDoc(t, body), "kv_transfer_params", &kv)
		want := []int{7, 8, 9}
		if !slices.Equal(kv.PromptTokenIDs, want) {
			t.Errorf("kv_transfer_params.prompt_token_ids = %v, want %v", kv.PromptTokenIDs, want)
		}
	})

	t.Run("a malformed messages array is rejected", func(t *testing.T) {
		state := &State{Endpoint: EndpointChatCompletions, Text: "answer"}
		_, _, err := BuildContinuationRequest([]byte(`{"messages":{"not":"an array"}}`), state, Options{})
		if !errors.Is(err, ErrInvalidRequestJSON) {
			t.Fatalf("BuildContinuationRequest() = %v, want ErrInvalidRequestJSON", err)
		}
	})
}

func TestBuildContinuationRequestForResponses(t *testing.T) {
	type inputItem struct {
		ID     string `json:"id"`
		Type   string `json:"type"`
		Role   string `json:"role"`
		Status string `json:"status"`
		// Content is raw because a normalized user item carries a plain
		// string here while generated items carry an array of parts.
		Content json.RawMessage `json:"content"`
		Summary json.RawMessage `json:"summary"`
	}

	t.Run("a string input is normalized into a user item", func(t *testing.T) {
		state := &State{
			Endpoint:       EndpointResponses,
			CompletedItems: []ResponseItem{{ID: "msg_1", Type: "message", Role: "assistant"}},
		}
		body, _, err := BuildContinuationRequest([]byte(`{"input":"hi"}`), state, Options{})
		if err != nil {
			t.Fatalf("BuildContinuationRequest() = %v", err)
		}
		var items []inputItem
		decodeField(t, decodeDoc(t, body), "input", &items)
		if len(items) < 1 || items[0].Role != "user" {
			t.Fatalf("input[0] = %+v, want the string promoted to a user item", items)
		}
		if got := string(items[0].Content); got != `"hi"` {
			t.Errorf("input[0].content = %s, want the original text", got)
		}
	})

	t.Run("completed items are appended with completed status", func(t *testing.T) {
		state := &State{
			Endpoint: EndpointResponses,
			CompletedItems: []ResponseItem{
				{ID: "rs_1", Type: "reasoning", Summary: []ResponseContentPart{{Type: "summary_text", Text: "thought"}}},
				{ID: "msg_1", Type: "message", Role: "assistant", Content: []ResponseContentPart{{Type: "output_text", Text: "said"}}},
			},
			PartialItem: &ResponseItem{
				ID:        "fc_1",
				Type:      "function_call",
				Arguments: `{"x":`,
				Raw:       json.RawMessage(`{"id":"fc_1","type":"function_call"}`),
			},
		}
		body, _, err := BuildContinuationRequest(
			[]byte(`{"input":[{"role":"user","content":"hi"}]}`), state, Options{})
		if err != nil {
			t.Fatalf("BuildContinuationRequest() = %v", err)
		}
		var items []inputItem
		decodeField(t, decodeDoc(t, body), "input", &items)
		if len(items) != 4 {
			t.Fatalf("len(input) = %d, want 4 (original + 2 completed + 1 partial)", len(items))
		}
		if items[1].Type != "reasoning" || items[1].Status != "completed" {
			t.Errorf("input[1] = %+v, want a completed reasoning item", items[1])
		}
		if items[2].Type != "message" || items[2].Status != "completed" {
			t.Errorf("input[2] = %+v, want a completed message item", items[2])
		}
		// An unrecognized item type falls through to its captured raw JSON.
		if items[3].ID != "fc_1" {
			t.Errorf("input[3] = %+v, want the partial item's raw JSON", items[3])
		}
	})

	t.Run("an empty assistant item is appended when nothing is partial", func(t *testing.T) {
		// vLLM's should_continue_final_message looks only at the LAST input
		// item. With no partial item the last one would be "completed", and
		// vLLM would open a new turn instead of continuing the assistant's.
		state := &State{
			Endpoint: EndpointResponses,
			CompletedItems: []ResponseItem{
				{ID: "rs_1", Type: "reasoning"},
			},
		}
		body, _, err := BuildContinuationRequest([]byte(`{"input":"hi"}`), state, Options{})
		if err != nil {
			t.Fatalf("BuildContinuationRequest() = %v", err)
		}
		var items []inputItem
		decodeField(t, decodeDoc(t, body), "input", &items)
		last := items[len(items)-1]
		if last.Status != "incomplete" {
			t.Errorf("the last input item status = %q, want incomplete", last.Status)
		}
		if last.Role != "assistant" || last.Type != "message" {
			t.Errorf("the last input item = %+v, want an empty assistant message", last)
		}
	})

	t.Run("a partial item with no progress does not count as partial", func(t *testing.T) {
		state := &State{
			Endpoint:       EndpointResponses,
			CompletedItems: []ResponseItem{{ID: "msg_1", Type: "message"}},
			PartialItem:    &ResponseItem{Type: "message"},
		}
		body, _, err := BuildContinuationRequest([]byte(`{"input":"hi"}`), state, Options{})
		if err != nil {
			t.Fatalf("BuildContinuationRequest() = %v", err)
		}
		var items []inputItem
		decodeField(t, decodeDoc(t, body), "input", &items)
		if got := items[len(items)-1].ID; got != "msg_cont" {
			t.Errorf("the last input item id = %q, want the synthesized msg_cont", got)
		}
	})

	t.Run("a reasoning item always carries summary and content arrays", func(t *testing.T) {
		state := &State{
			Endpoint:       EndpointResponses,
			CompletedItems: []ResponseItem{{Type: "reasoning"}},
		}
		body, _, err := BuildContinuationRequest([]byte(`{"input":"hi"}`), state, Options{})
		if err != nil {
			t.Fatalf("BuildContinuationRequest() = %v", err)
		}
		var items []json.RawMessage
		decodeField(t, decodeDoc(t, body), "input", &items)
		var reasoning map[string]json.RawMessage
		if err := json.Unmarshal(items[1], &reasoning); err != nil {
			t.Fatalf("unmarshal reasoning item: %v", err)
		}
		// Null rather than [] would make vLLM's schema validation reject it.
		if got := string(reasoning["summary"]); got != "[]" {
			t.Errorf("summary = %s, want an empty array", got)
		}
		if got := string(reasoning["content"]); got != "[]" {
			t.Errorf("content = %s, want an empty array", got)
		}
		if got := string(reasoning["id"]); got != `"rs_cont"` {
			t.Errorf("id = %s, want the rs_cont default", got)
		}
	})

	t.Run("a message item without an id or role gets defaults", func(t *testing.T) {
		state := &State{
			Endpoint:       EndpointResponses,
			CompletedItems: []ResponseItem{{Type: "message"}},
		}
		body, _, err := BuildContinuationRequest([]byte(`{"input":"hi"}`), state, Options{})
		if err != nil {
			t.Fatalf("BuildContinuationRequest() = %v", err)
		}
		var items []inputItem
		decodeField(t, decodeDoc(t, body), "input", &items)
		if items[1].ID != "msg_cont" || items[1].Role != "assistant" {
			t.Errorf("input[1] = %+v, want the msg_cont and assistant defaults", items[1])
		}
		// An empty content list is filled in, because vLLM rejects an item
		// whose content is absent.
		var parts []ResponseContentPart
		if err := json.Unmarshal(items[1].Content, &parts); err != nil {
			t.Fatalf("unmarshal content: %v", err)
		}
		if len(parts) != 1 || parts[0].Type != "output_text" {
			t.Errorf("content = %v, want one empty output_text part", parts)
		}
	})

	t.Run("an unrecognized item without raw JSON is marshalled from its fields", func(t *testing.T) {
		state := &State{
			Endpoint: EndpointResponses,
			CompletedItems: []ResponseItem{
				{ID: "fc_9", Type: "function_call", Name: "get_weather", Arguments: `{"city":"YVR"}`},
			},
		}
		body, _, err := BuildContinuationRequest([]byte(`{"input":"hi"}`), state, Options{})
		if err != nil {
			t.Fatalf("BuildContinuationRequest() = %v", err)
		}
		var items []json.RawMessage
		decodeField(t, decodeDoc(t, body), "input", &items)
		var item map[string]json.RawMessage
		if err := json.Unmarshal(items[1], &item); err != nil {
			t.Fatalf("unmarshal function_call item: %v", err)
		}
		if got := string(item["name"]); got != `"get_weather"` {
			t.Errorf("name = %s, want it carried through", got)
		}
		if got := string(item["arguments"]); got != `"{\"city\":\"YVR\"}"` {
			t.Errorf("arguments = %s, want them carried through", got)
		}
	})

	t.Run("a body that does not parse as JSON is rejected", func(t *testing.T) {
		state := &State{
			Endpoint:       EndpointResponses,
			CompletedItems: []ResponseItem{{Type: "message"}},
		}
		_, _, err := BuildContinuationRequest([]byte(`{"input":[{"role":}]}`), state, Options{})
		if !errors.Is(err, ErrInvalidRequestJSON) {
			t.Fatalf("BuildContinuationRequest() = %v, want ErrInvalidRequestJSON", err)
		}
	})

	t.Run("an input that is neither a string nor an array is rejected", func(t *testing.T) {
		state := &State{
			Endpoint:       EndpointResponses,
			CompletedItems: []ResponseItem{{Type: "message"}},
		}
		_, _, err := BuildContinuationRequest(
			[]byte(`{"input":{"role":"user"}}`), state, Options{})
		if !errors.Is(err, ErrInvalidRequestJSON) {
			t.Fatalf("BuildContinuationRequest() = %v, want ErrInvalidRequestJSON", err)
		}
	})
}
