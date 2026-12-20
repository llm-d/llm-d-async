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
	"os"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.41.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/go-logr/logr"
)

const defaultServiceName = "llm-d-async"

const (
	// AttrRequestID matches llm-d-router's extension; semconv has no request ID key.
	AttrRequestID     = "gen_ai.request.id"
	AttrRequestModel  = string(semconv.GenAIRequestModelKey)
	AttrQueueID       = "llm_d.async.queue.id"
	AttrQueueName     = "llm_d.async.queue.name"
	AttrRetryCount    = "llm_d.async.retry_count"
	AttrErrorCategory = "llm_d.async.error.category"
)

// Legacy attributes are emitted alongside their replacements for one release.
const (
	LegacyAttrRequestID     = "request.id"
	LegacyAttrQueueID       = "queue.id"
	LegacyAttrQueueName     = "queue.name"
	LegacyAttrRetryCount    = "retry.count"
	LegacyAttrErrorCategory = "error.category"
)

// StartSpan creates a new span using the llm-d-async tracer.
func StartSpan(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	return otel.Tracer(defaultServiceName).Start(ctx, name, opts...)
}

// SetAttr sets attributes on the span in the given context.
func SetAttr(ctx context.Context, attrs ...attribute.KeyValue) {
	trace.SpanFromContext(ctx).SetAttributes(attrs...)
}

// DetachedContext returns a new background context that carries a span linked to
// the span in the original context. Use this when the original context is cancelled
// (e.g. pod shutdown) but you still need to perform traced operations (e.g. re-enqueue).
func DetachedContext(ctx context.Context, name string) (context.Context, trace.Span) {
	var links []trace.Link
	if sc := trace.SpanFromContext(ctx).SpanContext(); sc.IsValid() {
		links = append(links, trace.Link{SpanContext: sc})
	}
	bgCtx := logr.NewContext(context.Background(), logr.FromContextOrDiscard(ctx))
	return StartSpan(bgCtx, name, trace.WithLinks(links...))
}

// ServiceName returns the service name of the processor's traces and logs:
// OTEL_SERVICE_NAME, or "llm-d-async" when it is unset.
func ServiceName() string {
	if name := os.Getenv("OTEL_SERVICE_NAME"); name != "" {
		return name
	}
	return defaultServiceName
}

// InitTracer sets up an OpenTelemetry TracerProvider with an OTLP gRPC exporter.
// It reads the endpoint from the OTEL_EXPORTER_OTLP_ENDPOINT environment variable.
// If the endpoint is not set, tracing is disabled and a no-op shutdown function is returned.
// The service name defaults to "llm-d-async" and can be overridden via OTEL_SERVICE_NAME.
func InitTracer(ctx context.Context) (shutdown func(context.Context) error, err error) {
	endpoint := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	if endpoint == "" {
		logr.FromContextOrDiscard(ctx).Info("OTEL_EXPORTER_OTLP_ENDPOINT not set, tracing disabled")
		return func(context.Context) error { return nil }, nil
	}

	serviceName := ServiceName()

	exporter, err := otlptracegrpc.New(ctx)
	if err != nil {
		return nil, err
	}

	res, err := resource.New(ctx,
		resource.WithFromEnv(),
		resource.WithAttributes(semconv.ServiceName(serviceName)),
	)
	if err != nil {
		return nil, err
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	logr.FromContextOrDiscard(ctx).Info("OpenTelemetry tracing initialized", "endpoint", endpoint, "service", serviceName)

	return tp.Shutdown, nil
}
