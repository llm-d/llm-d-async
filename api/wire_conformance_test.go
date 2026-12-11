package api

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func readJSONLLines(t *testing.T, relPath string) []string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("wire", "v1", "testdata", relPath))
	if err != nil {
		t.Fatalf("read fixture %s: %v", relPath, err)
	}
	var lines []string
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if strings.TrimSpace(line) != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

func TestWireV1EnvelopeConformance(t *testing.T) {
	token := strings.Repeat("ab", 16)
	fullReq := &RequestMessage{
		ID:       "req-1",
		Created:  1700000000,
		Deadline: 1700003600,
		Payload:  json.RawMessage(`{"model":"m","prompt":"a long prompt"}`),
		Metadata: map[string]string{"tenant": "t"},
		Headers:  map[string]string{"x-h": "v"},
		Endpoint: "/v1/chat/completions",
		Model:    "m",
	}
	apartReq := &RequestMessage{
		ID:       "req-1",
		Created:  1700000000,
		Deadline: 1700003600,
		Payload:  nil,
		Metadata: map[string]string{"tenant": "t"},
		Headers:  map[string]string{"x-h": "v"},
		Endpoint: "/v1/chat/completions",
		Model:    "m",
	}
	bareReq := &RequestMessage{
		ID:       "no-ep",
		Created:  1,
		Deadline: 2,
		Payload:  nil,
	}

	cases := []*InternalRequest{
		NewInternalRequest(InternalRouting{
			RequestToken:     token,
			RequestQueueName: "requests",
			ResultQueueName:  "results",
			EnqueueSeq:       -1,
		}, fullReq),
		NewInternalRequest(InternalRouting{
			RequestToken:     token,
			RequestQueueName: "requests",
			ResultQueueName:  "results",
			EnqueueSeq:       -1,
			PayloadRef:       "request-payload:req-1:abab",
		}, apartReq),
		NewInternalRequest(InternalRouting{
			RequestToken:     token,
			RequestQueueName: "requests",
			ResultQueueName:  "results",
		}, bareReq),
	}

	wantLines := readJSONLLines(t, "envelopes.jsonl")
	if len(wantLines) != len(cases) {
		t.Fatalf("fixture line count = %d, want %d", len(wantLines), len(cases))
	}

	for i, tc := range cases {
		got, err := json.Marshal(tc)
		if err != nil {
			t.Fatalf("case %d: marshal: %v", i, err)
		}
		if string(got) != wantLines[i] {
			t.Errorf("case %d:\n got: %s\nwant: %s", i, string(got), wantLines[i])
		}
		var roundTrip InternalRequest
		if err := json.Unmarshal([]byte(wantLines[i]), &roundTrip); err != nil {
			t.Fatalf("case %d: unmarshal fixture: %v", i, err)
		}
		reencoded, err := json.Marshal(&roundTrip)
		if err != nil {
			t.Fatalf("case %d: re-marshal: %v", i, err)
		}
		if string(reencoded) != wantLines[i] {
			t.Errorf("case %d round-trip:\n got: %s\nwant: %s", i, string(reencoded), wantLines[i])
		}
	}
}

func TestWireV1ResultConformance(t *testing.T) {
	token := strings.Repeat("ab", 16)
	req := &RequestMessage{ID: "req-1"}
	routing := InternalRouting{RequestToken: token}

	cases := []InternalResult{
		{
			ResultMessage: NewResponseResult(req, routing, InferenceResponse{
				StatusCode:  200,
				Body:        []byte(`{"object":"chat.completion"}`),
				ContentType: "application/json",
				Headers:     map[string]string{"x-request-id": "abc"},
			}),
			RequestToken: token,
		},
		{
			ResultMessage: NewResponseResult(req, routing, InferenceResponse{
				StatusCode:  200,
				Body:        []byte{0xff, 0x00, 0xfe},
				ContentType: "application/octet-stream",
			}),
			RequestToken: token,
		},
		{
			ResultMessage: NewCancelledResult(req, routing),
			RequestToken:  token,
		},
	}

	wantLines := readJSONLLines(t, "results.jsonl")
	if len(wantLines) != len(cases) {
		t.Fatalf("fixture line count = %d, want %d", len(wantLines), len(cases))
	}

	for i, tc := range cases {
		got, err := json.Marshal(tc)
		if err != nil {
			t.Fatalf("case %d: marshal: %v", i, err)
		}
		if string(got) != wantLines[i] {
			t.Errorf("case %d:\n got: %s\nwant: %s", i, string(got), wantLines[i])
		}
		var roundTrip InternalResult
		if err := json.Unmarshal([]byte(wantLines[i]), &roundTrip); err != nil {
			t.Fatalf("case %d: unmarshal fixture: %v", i, err)
		}
		reencoded, err := json.Marshal(roundTrip)
		if err != nil {
			t.Fatalf("case %d: re-marshal: %v", i, err)
		}
		if string(reencoded) != wantLines[i] {
			t.Errorf("case %d round-trip:\n got: %s\nwant: %s", i, string(reencoded), wantLines[i])
		}
	}
}
