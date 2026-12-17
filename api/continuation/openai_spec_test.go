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
	"strings"
	"testing"
)

func assertHasKeys(t *testing.T, obj map[string]any, keys ...string) {
	t.Helper()
	for _, k := range keys {
		if _, ok := obj[k]; !ok {
			t.Errorf("missing required OpenAI schema key %q in %v", k, obj)
		}
	}
}

func assertNoKeys(t *testing.T, obj map[string]any, keys ...string) {
	t.Helper()
	for _, k := range keys {
		if _, ok := obj[k]; ok {
			t.Errorf("unexpected non-conforming key %q in %v", k, obj)
		}
	}
}

func TestOpenAISpec_CompletionsSchemaAndEligibility(t *testing.T) {
	// Eligibility: reject echo:true and logprobs>0; allow echo:false, logprobs:0, logprobs:null.
	for _, tc := range []struct {
		name    string
		body    string
		wantErr bool
	}{
		{"echo_true_rejected", `{"model":"m","prompt":"hi","echo":true}`, true},
		{"echo_false_allowed", `{"model":"m","prompt":"hi","echo":false}`, false},
		{"logprobs_positive_rejected", `{"model":"m","prompt":"hi","logprobs":5}`, true},
		{"logprobs_zero_allowed", `{"model":"m","prompt":"hi","logprobs":0}`, false},
		{"logprobs_null_allowed", `{"model":"m","prompt":"hi","logprobs":null}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckEligibility(EndpointCompletions, []byte(tc.body), Options{})
			if tc.wantErr && err == nil {
				t.Fatalf("expected eligibility error for %s", tc.body)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected eligibility error for %s: %v", tc.body, err)
			}
		})
	}

	// Verify CreateCompletionResponse schema.
	acc := NewAccumulator(EndpointCompletions, nil, Options{})
	sse := `data: {"id":"cmpl-spec-1","object":"text_completion","created":1740000000,"model":"gpt-3.5-turbo-instruct","choices":[{"index":0,"text":"Hello world","logprobs":null,"finish_reason":"stop"}]}` + "\n\n" +
		`data: {"id":"cmpl-spec-1","object":"text_completion","created":1740000000,"model":"gpt-3.5-turbo-instruct","choices":[],"usage":{"prompt_tokens":4,"completion_tokens":2,"total_tokens":6}}` + "\n\n" +
		"data: [DONE]\n\n"
	if err := acc.ConsumeStream(strings.NewReader(sse), nil); err != nil {
		t.Fatalf("ConsumeStream: %v", err)
	}
	raw, err := AssembleResponse(acc.FinalState())
	if err != nil {
		t.Fatalf("AssembleResponse: %v", err)
	}

	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal assembled completions response: %v", err)
	}
	assertHasKeys(t, doc, "id", "object", "created", "model", "choices", "usage")
	if doc["object"] != "text_completion" {
		t.Fatalf("expected object=text_completion, got %v", doc["object"])
	}
	choices := doc["choices"].([]any)
	c0 := choices[0].(map[string]any)
	assertHasKeys(t, c0, "index", "text", "logprobs", "finish_reason")
	if c0["logprobs"] != nil {
		t.Fatalf("expected logprobs=null, got %v", c0["logprobs"])
	}
	usage := doc["usage"].(map[string]any)
	assertHasKeys(t, usage, "prompt_tokens", "completion_tokens", "total_tokens")
}

func TestOpenAISpec_ChatCompletionsToolCallsRefusalAndEligibility(t *testing.T) {
	// Eligibility: reject logprobs:true; allow logprobs:false and logprobs:null.
	if err := CheckEligibility(EndpointChatCompletions, []byte(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}],"logprobs":true}`), Options{}); !errors.Is(err, ErrUnsupportedEndpoint) {
		t.Fatalf("expected ErrUnsupportedEndpoint for chat logprobs:true, got %v", err)
	}
	if err := CheckEligibility(EndpointChatCompletions, []byte(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}],"logprobs":false}`), Options{}); err != nil {
		t.Fatalf("expected chat logprobs:false to be eligible, got %v", err)
	}
	if err := CheckEligibility(EndpointChatCompletions, []byte(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}],"logprobs":null}`), Options{}); err != nil {
		t.Fatalf("expected chat logprobs:null to be eligible, got %v", err)
	}

	// 1. Non-streaming tool_calls must conform strictly to ChatCompletionMessageToolCall:
	//    no streaming-only "index" field, required id/type/function.{name,arguments}.
	tcAcc := NewAccumulator(EndpointChatCompletions, nil, Options{})
	tcSSE := `data: {"id":"chatcmpl-tc","object":"chat.completion.chunk","created":1740000000,"model":"gpt-4o","choices":[{"index":0,"delta":{"role":"assistant","content":null,"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"ping","arguments":""}}]},"finish_reason":null}]}` + "\n\n" +
		`data: {"id":"chatcmpl-tc","object":"chat.completion.chunk","created":1740000000,"model":"gpt-4o","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}` + "\n\n" +
		`data: {"id":"chatcmpl-tc","object":"chat.completion.chunk","created":1740000000,"model":"gpt-4o","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}` + "\n\n" +
		"data: [DONE]\n\n"
	if err := tcAcc.ConsumeStream(strings.NewReader(tcSSE), nil); err != nil {
		t.Fatalf("tool_calls ConsumeStream: %v", err)
	}
	tcRaw, err := AssembleResponse(tcAcc.FinalState())
	if err != nil {
		t.Fatalf("tool_calls AssembleResponse: %v", err)
	}
	var tcDoc map[string]any
	if err := json.Unmarshal(tcRaw, &tcDoc); err != nil {
		t.Fatalf("unmarshal tool_calls response: %v", err)
	}
	assertHasKeys(t, tcDoc, "id", "object", "created", "model", "choices", "usage")
	if tcDoc["object"] != "chat.completion" {
		t.Fatalf("expected object=chat.completion, got %v", tcDoc["object"])
	}
	tcChoice := tcDoc["choices"].([]any)[0].(map[string]any)
	assertHasKeys(t, tcChoice, "index", "message", "logprobs", "finish_reason")
	tcMsg := tcChoice["message"].(map[string]any)
	assertHasKeys(t, tcMsg, "role", "content", "refusal", "tool_calls")
	if tcMsg["content"] != nil || tcMsg["refusal"] != nil {
		t.Fatalf("expected content=null and refusal=null for tool_calls message, got %v", tcMsg)
	}
	tcList := tcMsg["tool_calls"].([]any)
	tc0 := tcList[0].(map[string]any)
	assertHasKeys(t, tc0, "id", "type", "function")
	assertNoKeys(t, tc0, "index")
	fn0 := tc0["function"].(map[string]any)
	assertHasKeys(t, fn0, "name", "arguments")
	if fn0["name"] != "ping" || fn0["arguments"] != "" {
		t.Fatalf("unexpected function payload: %v", fn0)
	}

	// 2. Chat delta.refusal streams into message.refusal with message.content = null.
	refAcc := NewAccumulator(EndpointChatCompletions, nil, Options{})
	refSSE := `data: {"id":"chatcmpl-ref","object":"chat.completion.chunk","created":1740000000,"model":"gpt-4o","choices":[{"index":0,"delta":{"role":"assistant","refusal":"I cannot "},"finish_reason":null}]}` + "\n\n" +
		`data: {"id":"chatcmpl-ref","object":"chat.completion.chunk","created":1740000000,"model":"gpt-4o","choices":[{"index":0,"delta":{"refusal":"assist with that."},"finish_reason":"stop"}]}` + "\n\n" +
		"data: [DONE]\n\n"
	if err := refAcc.ConsumeStream(strings.NewReader(refSSE), nil); err != nil {
		t.Fatalf("refusal ConsumeStream: %v", err)
	}
	refRaw, err := AssembleResponse(refAcc.FinalState())
	if err != nil {
		t.Fatalf("refusal AssembleResponse: %v", err)
	}
	var refDoc map[string]any
	if err := json.Unmarshal(refRaw, &refDoc); err != nil {
		t.Fatalf("unmarshal refusal response: %v", err)
	}
	refMsg := refDoc["choices"].([]any)[0].(map[string]any)["message"].(map[string]any)
	if refMsg["content"] != nil {
		t.Fatalf("expected content=null on refusal message, got %v", refMsg["content"])
	}
	if refMsg["refusal"] != "I cannot assist with that." {
		t.Fatalf("unexpected refusal text: %v", refMsg["refusal"])
	}
}

func TestOpenAISpec_ResponsesRefusalUsageAndEnvelopeSchema(t *testing.T) {
	// Stream response.refusal.delta and verify ResponseOutputRefusal + Response envelope schema.
	sse := "event: response.created\n" +
		`data: {"type":"response.created","sequence_number":0,"response":{"id":"resp_ref_1","object":"response","created_at":1740000000,"status":"in_progress","model":"gpt-4o"}}` + "\n\n" +
		"event: response.output_item.added\n" +
		`data: {"type":"response.output_item.added","sequence_number":1,"output_index":0,"item":{"id":"msg_ref_1","type":"message","role":"assistant","status":"in_progress","content":[]}}` + "\n\n" +
		"event: response.refusal.delta\n" +
		`data: {"type":"response.refusal.delta","sequence_number":2,"output_index":0,"content_index":0,"item_id":"msg_ref_1","delta":"I cannot "}` + "\n\n" +
		"event: response.refusal.delta\n" +
		`data: {"type":"response.refusal.delta","sequence_number":3,"output_index":0,"content_index":0,"item_id":"msg_ref_1","delta":"comply."}` + "\n\n" +
		"event: response.output_item.done\n" +
		`data: {"type":"response.output_item.done","sequence_number":4,"output_index":0,"item":{"id":"msg_ref_1","type":"message","role":"assistant","status":"completed"}}` + "\n\n" +
		"event: response.completed\n" +
		`data: {"type":"response.completed","sequence_number":5,"response":{"id":"resp_ref_1","status":"completed","usage":{"input_tokens":12,"output_tokens":4,"total_tokens":16}}}` + "\n\n"

	acc := NewAccumulator(EndpointResponses, nil, Options{})
	if err := acc.ConsumeStream(strings.NewReader(sse), nil); err != nil {
		t.Fatalf("responses refusal ConsumeStream: %v", err)
	}
	raw, err := AssembleResponse(acc.FinalState())
	if err != nil {
		t.Fatalf("responses refusal AssembleResponse: %v", err)
	}

	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal responses response: %v", err)
	}
	assertHasKeys(t, doc, "id", "object", "created_at", "status", "error", "incomplete_details", "model", "output", "usage")
	if doc["object"] != "response" || doc["status"] != "completed" || doc["error"] != nil || doc["incomplete_details"] != nil {
		t.Fatalf("unexpected response envelope: %v", doc)
	}
	usage := doc["usage"].(map[string]any)
	assertHasKeys(t, usage, "input_tokens", "output_tokens", "total_tokens", "input_tokens_details", "output_tokens_details")
	inDetails := usage["input_tokens_details"].(map[string]any)
	outDetails := usage["output_tokens_details"].(map[string]any)
	assertHasKeys(t, inDetails, "cached_tokens")
	assertHasKeys(t, outDetails, "reasoning_tokens")

	output := doc["output"].([]any)
	if len(output) != 1 {
		t.Fatalf("expected 1 output item, got %d", len(output))
	}
	msgItem := output[0].(map[string]any)
	assertHasKeys(t, msgItem, "id", "type", "role", "status", "content")
	parts := msgItem["content"].([]any)
	if len(parts) != 1 {
		t.Fatalf("expected 1 refusal part, got %d", len(parts))
	}
	refPart := parts[0].(map[string]any)
	assertHasKeys(t, refPart, "type", "refusal")
	assertNoKeys(t, refPart, "text", "annotations")
	if refPart["type"] != "refusal" || refPart["refusal"] != "I cannot comply." {
		t.Fatalf("unexpected ResponseOutputRefusal part: %v", refPart)
	}
}
