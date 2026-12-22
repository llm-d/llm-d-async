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

package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	uotel "github.com/llm-d/llm-d-async/internal/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	uberzap "go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
)

// otelRecords runs log against the logger that InitLogging installs with
// --otel-json-logs at the default verbosity, named "worker", and decodes the
// lines it writes.
func otelRecords(t *testing.T, log func(logr.Logger)) []map[string]any {
	t.Helper()
	var buf bytes.Buffer
	opts := zap.Options{Development: true, DestWriter: &buf}
	UseOTelJSON(&opts, "ap-test")
	log(newLogger(&opts, DEFAULT).WithName("worker"))
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		record := map[string]any{}
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decode %q: %v", line, err)
		}
		records = append(records, record)
	}
	return records
}

// A request's line carries every field of the record, the trace keys of its
// span included, and none of zap's own keys.
func TestUseOTelJSON_RequestLineIsARecord(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	var sc trace.SpanContext
	records := otelRecords(t, func(logger logr.Logger) {
		ctx, span := tp.Tracer("test").Start(logr.NewContext(context.Background(), logger), "process-request")
		defer span.End()
		sc = span.SpanContext()
		logr.FromContextOrDiscard(uotel.LoggerWithSpanContext(ctx, span)).Info("dispatched", "queue", "q1")
	})
	if len(records) != 1 {
		t.Fatalf("got %d records, want 1: %v", len(records), records)
	}
	record := records[0]
	ts, _ := record[otelTimestampKey].(string)
	if _, err := time.Parse(time.RFC3339Nano, ts); err != nil || !strings.HasSuffix(ts, "Z") {
		t.Errorf("%s = %q, want an RFC 3339 time in UTC", otelTimestampKey, ts)
	}
	for key, want := range map[string]any{
		otelSeverityTextKey:   "INFO",
		otelSeverityNumberKey: float64(9),
		otelBodyKey:           "dispatched",
		otelLoggerKey:         "worker",
		otelServiceNameKey:    "ap-test",
		"trace_id":            sc.TraceID().String(),
		"span_id":             sc.SpanID().String(),
		"queue":               "q1",
	} {
		if record[key] != want {
			t.Errorf("%s = %v, want %v", key, record[key], want)
		}
	}
	for _, key := range []string{"ts", "level", "msg"} {
		if v, ok := record[key]; ok {
			t.Errorf("zap's %s = %v is in the record", key, v)
		}
	}
}

// V(1) and above are DEBUG/5, and -v still decides which lines are written.
func TestUseOTelJSON_SeverityFollowsLevel(t *testing.T) {
	records := otelRecords(t, func(logger logr.Logger) {
		logger.Info("v0")
		logger.V(1).Info("v1")
		logger.V(DEFAULT).Info("v2")
		logger.V(VERBOSE).Info("v3")
		logger.Error(errors.New("boom"), "failed")
	})
	want := []struct {
		body   string
		text   string
		number float64
	}{
		{"v0", "INFO", 9},
		{"v1", "DEBUG", 5},
		{"v2", "DEBUG", 5},
		{"failed", "ERROR", 17},
	}
	if len(records) != len(want) {
		t.Fatalf("got %d records, want %d (V(3) is off at -v=2): %v", len(records), len(want), records)
	}
	for i, w := range want {
		r := records[i]
		if r[otelBodyKey] != w.body || r[otelSeverityTextKey] != w.text || r[otelSeverityNumberKey] != w.number {
			t.Errorf("record %d = %v, want %q at %s/%v", i, r, w.body, w.text, w.number)
		}
	}
}

func TestUseOTelJSON_WritesToStdout(t *testing.T) {
	var opts zap.Options
	UseOTelJSON(&opts, "ap-test")
	if opts.DestWriter != os.Stdout {
		t.Errorf("DestWriter = %v, want os.Stdout", opts.DestWriter)
	}
}

// --zap-encoder and --zap-time-encoding set NewEncoder and TimeEncoder, which
// zap.Options uses only when Encoder is unset, so with UseOTelJSON the line is
// still a record with an RFC 3339 timestamp.
func TestUseOTelJSON_IgnoresZapEncoderFlags(t *testing.T) {
	var buf bytes.Buffer
	opts := zap.Options{Development: true, DestWriter: &buf}
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	opts.BindFlags(fs)
	if err := fs.Parse([]string{"--zap-encoder=console", "--zap-time-encoding=epoch"}); err != nil {
		t.Fatal(err)
	}
	UseOTelJSON(&opts, "ap-test")
	newLogger(&opts, DEFAULT).Info("dispatched")
	record := map[string]any{}
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &record); err != nil {
		t.Fatalf("decode %q: %v", buf.String(), err)
	}
	ts, _ := record[otelTimestampKey].(string)
	if _, err := time.Parse(time.RFC3339Nano, ts); err != nil {
		t.Errorf("%s = %v, want an RFC 3339 time", otelTimestampKey, record[otelTimestampKey])
	}
	if record[otelBodyKey] != "dispatched" {
		t.Errorf("%s = %v, want dispatched", otelBodyKey, record[otelBodyKey])
	}
}

// Write leaves the caller's fields alone even when their slice has spare
// capacity.
func TestOTelCoreWriteKeepsCallerFields(t *testing.T) {
	backing := make([]zapcore.Field, 2)
	backing[0] = uberzap.String("queue", "q1")
	core := &otelCore{Core: zapcore.NewNopCore()}
	if err := core.Write(zapcore.Entry{Level: zapcore.InfoLevel}, backing[:1]); err != nil {
		t.Fatal(err)
	}
	if backing[1].Key != "" {
		t.Errorf("Write set the caller's spare field to %q", backing[1].Key)
	}
}

// Without --otel-json-logs the default options keep zap's console line.
func TestNewLogger_DefaultOutputIsNotARecord(t *testing.T) {
	var buf bytes.Buffer
	newLogger(&zap.Options{Development: true, DestWriter: &buf}, DEFAULT).Info("dispatched")
	if out := buf.String(); !strings.Contains(out, "dispatched") || strings.Contains(out, otelSeverityNumberKey) {
		t.Errorf("default output = %q, want zap's console line", out)
	}
}

func TestOTelSeverity(t *testing.T) {
	for _, tt := range []struct {
		level  zapcore.Level
		text   string
		number int
	}{
		{zapcore.Level(-TRACE), "DEBUG", 5},
		{zapcore.DebugLevel, "DEBUG", 5},
		{zapcore.InfoLevel, "INFO", 9},
		{zapcore.WarnLevel, "WARN", 13},
		{zapcore.ErrorLevel, "ERROR", 17},
		{zapcore.DPanicLevel, "DPANIC", 18},
		{zapcore.PanicLevel, "PANIC", 19},
		{zapcore.FatalLevel, "FATAL", 21},
	} {
		if text, number := otelSeverity(tt.level); text != tt.text || number != tt.number {
			t.Errorf("otelSeverity(%v) = %s/%d, want %s/%d", tt.level, text, number, tt.text, tt.number)
		}
	}
}
