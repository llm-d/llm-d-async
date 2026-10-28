package api

import (
	"context"
	"io"
	"time"
)

// FlowQueueDurationHeader is the response header llm-d-router's flow control
// stamps on dispatched responses with the admission queue wait in integer
// milliseconds.
const FlowQueueDurationHeader = "x-llm-d-flow-queue-duration-ms"

// InferenceResponse holds the HTTP response from an upstream inference request.
// StatusCode is non-zero whenever an HTTP response was received (including 4xx/5xx).
// A zero StatusCode means no HTTP response was obtained (e.g. transport/network failure).
// Body contains the response body; it may be partial if a read error occurred.
type InferenceResponse struct {
	StatusCode  int
	Body        []byte
	ContentType string
	// Headers are the forwarded response headers, keyed by lowercase name.
	Headers map[string]string
	// FlowQueueDuration is the flow-control queue wait parsed from
	// FlowQueueDurationHeader (0 when absent, zero, or unparseable). Parsed
	// regardless of --result-header-prefixes; the raw header is copied into
	// Headers (and ResultMessage.Headers) only when matched by a configured
	// prefix.
	FlowQueueDuration time.Duration
}

// InferenceClient defines the interface for sending inference requests.
// This interface allows for pluggable implementations beyond the default HTTP client.
type InferenceClient interface {
	// SendRequest sends an inference request to the specified URL with the given headers and payload.
	//
	// On success (nil error), the returned *InferenceResponse is always non-nil.
	// On error, *InferenceResponse may still be non-nil if the upstream sent an HTTP
	// response (e.g. 4xx/5xx); callers should check resp.StatusCode > 0 to determine
	// whether an HTTP response was received.
	//
	// Errors should implement InferenceError to provide an ErrorCategory via Category().
	// ErrorCategory determines retry and shedding behavior through its Fatal() and Sheddable() methods:
	//   - ErrCategoryRateLimit:  retryable, sheddable (e.g. 429)
	//   - ErrCategoryServer:     retryable (e.g. 5xx, or a connection that timed out or was refused, reset, or closed before a response)
	//   - ErrCategoryInvalidReq: not retryable (e.g. 4xx)
	//   - ErrCategoryAuth:       not retryable
	//   - ErrCategoryParse:      not retryable
	//   - ErrCategoryUnknown:    not retryable
	SendRequest(ctx context.Context, url string, headers map[string]string, payload []byte) (*InferenceResponse, error)
}

// StreamConsumer consumes a 2xx streaming HTTP response body and returns the
// assembled response body bytes to store in InferenceResponse.Body.
type StreamConsumer func(statusCode int, respHeaders map[string]string, body io.Reader) ([]byte, error)

// StreamingInferenceClient is an optional extension of InferenceClient for
// streaming SSE inference requests. Workers fall back to SendRequest when an
// InferenceClient implementation does not implement StreamingInferenceClient.
type StreamingInferenceClient interface {
	InferenceClient
	SendStreamRequest(
		ctx context.Context,
		url string,
		headers map[string]string,
		payload []byte,
		consume StreamConsumer,
	) (*InferenceResponse, error)
}
