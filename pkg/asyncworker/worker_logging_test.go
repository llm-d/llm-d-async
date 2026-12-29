package asyncworker

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	asyncapi "github.com/llm-d/llm-d-async/api"
	uotel "github.com/llm-d/llm-d-async/internal/otel"
	"github.com/llm-d/llm-d-async/pipeline"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// A request's log lines carry the trace_id and span_id of its process-request
// span, once each, so they join its trace. The worker's own lines carry neither.
func TestWorker_RequestLogLinesCarryProcessRequestSpan(t *testing.T) {
	exporter := setupTestTracer(t)
	var mu sync.Mutex
	var lines []string
	logger := funcr.NewJSON(func(obj string) {
		mu.Lock()
		defer mu.Unlock()
		lines = append(lines, obj)
	}, funcr.Options{Verbosity: 10})

	httpclient := NewTestClient(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
	})
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithTimeout(logr.NewContext(context.Background(), logger), 5*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		Worker(ctx, ctx, pipeline.Characteristics{}, NewHTTPInferenceClient(httpclient), requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)
	}()

	ids := []string{"log-a", "log-b"}
	for _, id := range ids {
		requestChannel <- newEmb(asyncapi.RequestMessage{
			ID: id, Created: time.Now().Unix(), Deadline: time.Now().Add(100 * time.Second).Unix(),
			Payload: testPayload(map[string]any{"model": "test", "prompt": "hi"}),
		}, "http://localhost:30800/v1/completions", nil)
		select {
		case <-resultChannel:
		case <-time.After(2 * time.Second):
			t.Fatalf("timeout waiting for the result of %s", id)
		}
	}
	// Once the worker returns, every process-request span has ended.
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for the worker to stop")
	}

	spans := map[string]tracetest.SpanStub{}
	for _, s := range exporter.GetSpans() {
		for _, a := range s.Attributes {
			if s.Name == "process-request" && string(a.Key) == uotel.AttrRequestID {
				spans[a.Value.AsString()] = s
			}
		}
	}
	mu.Lock()
	logged := append([]string(nil), lines...)
	mu.Unlock()
	var dispatch, shutdown []string
	for _, line := range logged {
		var fields map[string]any
		if err := json.Unmarshal([]byte(line), &fields); err != nil {
			t.Fatalf("decode %s: %v", line, err)
		}
		switch fields["msg"] {
		case "Sending inference request":
			dispatch = append(dispatch, line)
		case "Worker finishing, draining request channel.":
			shutdown = append(shutdown, line)
		}
	}
	if len(dispatch) != len(ids) || len(shutdown) != 1 {
		t.Fatalf("got %d dispatch and %d shutdown lines, want %d and 1:\n%s", len(dispatch), len(shutdown), len(ids), strings.Join(logged, "\n"))
	}

	for i, id := range ids {
		s, ok := spans[id]
		if !ok {
			t.Fatalf("no process-request span for %s", id)
		}
		want := map[string]string{
			"trace_id": s.SpanContext.TraceID().String(),
			"span_id":  s.SpanContext.SpanID().String(),
		}
		for key, value := range want {
			if n := strings.Count(dispatch[i], `"`+key+`":`); n != 1 {
				t.Errorf("%s: %s appears %d times in %s", id, key, n, dispatch[i])
			}
			if !strings.Contains(dispatch[i], `"`+key+`":"`+value+`"`) {
				t.Errorf("%s: dispatch line lacks %s %s: %s", id, key, value, dispatch[i])
			}
		}
	}
	if strings.Contains(shutdown[0], `"trace_id":`) || strings.Contains(shutdown[0], `"span_id":`) {
		t.Errorf("worker shutdown line carries a trace key: %s", shutdown[0])
	}
}
