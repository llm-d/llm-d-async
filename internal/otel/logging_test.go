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

package otel

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// recordingContext returns a context whose logger renders each line as JSON into
// *lines.
func recordingContext(lines *[]string) context.Context {
	logger := funcr.NewJSON(func(obj string) { *lines = append(*lines, obj) }, funcr.Options{})
	return logr.NewContext(context.Background(), logger)
}

// traceFields decodes the only rendered line and fails the test if a trace key
// appears in it more than once.
func traceFields(t *testing.T, lines []string) map[string]any {
	t.Helper()
	if len(lines) != 1 {
		t.Fatalf("got %d log lines, want 1: %q", len(lines), lines)
	}
	line := lines[0]
	for _, key := range []string{logKeyTraceID, logKeySpanID} {
		if n := strings.Count(line, `"`+key+`":`); n > 1 {
			t.Fatalf("%s appears %d times in %s", key, n, line)
		}
	}
	fields := map[string]any{}
	if err := json.Unmarshal([]byte(line), &fields); err != nil {
		t.Fatalf("decode %s: %v", line, err)
	}
	return fields
}

func TestLoggerWithSpanContext_RecordingSpan(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	var lines []string
	ctx, span := tp.Tracer("test").Start(recordingContext(&lines), "entry")
	defer span.End()

	logr.FromContextOrDiscard(LoggerWithSpanContext(ctx, span)).Info("line")

	fields := traceFields(t, lines)
	if got, want := fields[logKeyTraceID], span.SpanContext().TraceID().String(); got != want {
		t.Errorf("%s = %v, want %s", logKeyTraceID, got, want)
	}
	if got, want := fields[logKeySpanID], span.SpanContext().SpanID().String(); got != want {
		t.Errorf("%s = %v, want %s", logKeySpanID, got, want)
	}
}

func TestLoggerWithSpanContext_InvalidSpanAddsNothing(t *testing.T) {
	var lines []string
	ctx, span := noop.NewTracerProvider().Tracer("test").Start(recordingContext(&lines), "entry")
	defer span.End()

	logr.FromContextOrDiscard(LoggerWithSpanContext(ctx, span)).Info("line")

	fields := traceFields(t, lines)
	for _, key := range []string{logKeyTraceID, logKeySpanID} {
		if v, ok := fields[key]; ok {
			t.Errorf("%s = %v without a valid span context", key, v)
		}
	}
}

// A second call under a nested span keeps the entry span's pair and adds none.
func TestLoggerWithSpanContext_NestedSpanAddsNoSecondPair(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	tracer := tp.Tracer("test")
	var lines []string
	ctx, entry := tracer.Start(recordingContext(&lines), "entry")
	defer entry.End()
	ctx = LoggerWithSpanContext(ctx, entry)
	ctx, child := tracer.Start(ctx, "child")
	defer child.End()

	logr.FromContextOrDiscard(LoggerWithSpanContext(ctx, child)).Info("line")

	fields := traceFields(t, lines)
	if got, want := fields[logKeyTraceID], entry.SpanContext().TraceID().String(); got != want {
		t.Errorf("%s = %v, want %s", logKeyTraceID, got, want)
	}
	if got, want := fields[logKeySpanID], entry.SpanContext().SpanID().String(); got != want {
		t.Errorf("%s = %v, want the entry span's %s", logKeySpanID, got, want)
	}
}
