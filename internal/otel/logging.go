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

	"go.opentelemetry.io/otel/trace"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// Log keys of the active trace. llm-d-router logs the same keys, so one query by
// trace_id finds the lines of both components for a request.
const (
	logKeyTraceID = "trace_id"
	logKeySpanID  = "span_id"
)

// correlatedKey marks a context whose logger already carries the trace keys.
type correlatedKey struct{}

// LoggerWithSpanContext returns ctx with its logger extended by the trace and
// span IDs of span, so code that reads the logger from the returned context
// tags its lines with the request's trace. It returns ctx unchanged when the
// span context is invalid (tracing is off), and when the logger already
// carries the keys: logr appends values, so enriching again under a nested
// span would repeat both keys on every line.
func LoggerWithSpanContext(ctx context.Context, span trace.Span) context.Context {
	if ctx.Value(correlatedKey{}) != nil {
		return ctx
	}
	sc := span.SpanContext()
	if !sc.IsValid() {
		return ctx
	}
	logger := log.FromContext(ctx).WithValues(
		logKeyTraceID, sc.TraceID().String(),
		logKeySpanID, sc.SpanID().String(),
	)
	return log.IntoContext(context.WithValue(ctx, correlatedKey{}, struct{}{}), logger)
}
