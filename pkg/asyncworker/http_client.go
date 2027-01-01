package asyncworker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	asyncapi "github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pkg/util"
)

var _ asyncapi.InferenceClient = (*HTTPInferenceClient)(nil)

// HTTPInferenceClient is the default HTTP implementation of InferenceClient.
type HTTPInferenceClient struct {
	client               *http.Client
	resultHeaderPrefixes []string
	maxResponseBytes     int64
}

// HTTPClientOption configures an HTTPInferenceClient.
type HTTPClientOption func(*HTTPInferenceClient)

// WithResultHeaderPrefixes forwards response headers whose name starts with one of prefixes,
// compared case-insensitively.
func WithResultHeaderPrefixes(prefixes ...string) HTTPClientOption {
	return func(c *HTTPInferenceClient) {
		for _, p := range prefixes {
			if p = strings.ToLower(strings.TrimSpace(p)); p != "" {
				c.resultHeaderPrefixes = append(c.resultHeaderPrefixes, p)
			}
		}
	}
}

// WithMaxResponseBytes fails, without retrying, a request whose response body is larger than
// n bytes. n <= 0 is unlimited.
func WithMaxResponseBytes(n int64) HTTPClientOption {
	return func(c *HTTPInferenceClient) { c.maxResponseBytes = n }
}

// NewHTTPInferenceClient creates a new HTTPInferenceClient with the given HTTP client.
func NewHTTPInferenceClient(client *http.Client, opts ...HTTPClientOption) *HTTPInferenceClient {
	c := &HTTPInferenceClient{client: client}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

func (h *HTTPInferenceClient) forwardedHeaders(header http.Header) map[string]string {
	var out map[string]string
	for name, values := range header {
		lower := strings.ToLower(name)
		if !slices.ContainsFunc(h.resultHeaderPrefixes, func(p string) bool { return strings.HasPrefix(lower, p) }) {
			continue
		}
		if out == nil {
			out = make(map[string]string)
		}
		out[lower] = strings.Join(values, ", ")
	}
	return out
}

// SendRequest implements InferenceClient for HTTP-based inference requests.
func (h *HTTPInferenceClient) SendRequest(ctx context.Context, url string, headers map[string]string, payload []byte) (*asyncapi.InferenceResponse, error) {
	request, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewBuffer(payload))
	if err != nil {
		return nil, &asyncapi.ClientError{
			ErrorCategory: asyncapi.ErrCategoryInvalidReq,
			Message:       "failed to create request",
			RawError:      err,
		}
	}

	for k, v := range headers {
		request.Header.Set(k, v)
	}

	result, err := h.client.Do(request)
	if err != nil {
		return nil, &asyncapi.ClientError{
			ErrorCategory: transportErrorCategory(err),
			Message:       "failed to send request",
			RawError:      err,
		}
	}
	defer result.Body.Close() // nolint:errcheck

	// Read the rejection context once: the headers are available on every path
	// below, including the one where the body read fails.
	droppedReason := result.Header.Get(asyncapi.DroppedReasonHeader)
	retryAfter := util.ParseRetryAfter(result.Header.Get("Retry-After"))

	body, err := h.readBody(result)
	if errors.Is(err, errResponseTooLarge) {
		return nil, &asyncapi.ClientError{
			ErrorCategory: asyncapi.ErrCategoryInvalidReq,
			Message:       fmt.Sprintf("status code %d response body exceeds %d bytes", result.StatusCode, h.maxResponseBytes),
			RawError:      err,
		}
	}
	resp := &asyncapi.InferenceResponse{
		StatusCode:        result.StatusCode,
		Body:              body,
		ContentType:       result.Header.Get("Content-Type"),
		Headers:           h.forwardedHeaders(result.Header),
		FlowQueueDuration: parseFlowQueueDuration(result.Header.Get(asyncapi.FlowQueueDurationHeader)),
	}
	if err != nil {
		return resp, &asyncapi.ClientError{
			ErrorCategory: asyncapi.ErrCategoryServer,
			Message:       "failed to read response",
			RawError:      err,
			RetryAfter:    retryAfter,
			StatusCode:    result.StatusCode,
			DroppedReason: droppedReason,
		}
	}

	if result.StatusCode == 429 {
		return resp, &asyncapi.ClientError{
			ErrorCategory: asyncapi.ErrCategoryRateLimit,
			Message:       fmt.Sprintf("rate limited: status code %d", result.StatusCode),
			RetryAfter:    retryAfter,
			StatusCode:    result.StatusCode,
			DroppedReason: droppedReason,
		}
	}

	if result.StatusCode >= 400 && result.StatusCode < 500 {
		return resp, &asyncapi.ClientError{
			ErrorCategory: asyncapi.ErrCategoryInvalidReq,
			Message:       fmt.Sprintf("client error: status code %d", result.StatusCode),
			StatusCode:    result.StatusCode,
			DroppedReason: droppedReason,
		}
	}

	if result.StatusCode >= 500 && result.StatusCode < 600 {
		return resp, &asyncapi.ClientError{
			ErrorCategory: asyncapi.ErrCategoryServer,
			Message:       fmt.Sprintf("server error: status code %d", result.StatusCode),
			RetryAfter:    retryAfter,
			StatusCode:    result.StatusCode,
			DroppedReason: droppedReason,
		}
	}

	return resp, nil
}

// http2GoAwayClosed is the text of the error net/http returns when a server
// closes an HTTP/2 connection after GOAWAY without answering a request on it, as
// a gateway does when its drain period ends. The error type is not exported.
const http2GoAwayClosed = "http2: server sent GOAWAY and closed the connection"

// transportErrorCategory classifies an http.Client.Do failure. Timeouts and
// connections that were refused, reset, or closed before a response are
// ErrCategoryServer. Everything else is ErrCategoryUnknown.
func transportErrorCategory(err error) asyncapi.ErrorCategory {
	var netErr net.Error
	switch {
	case errors.As(err, &netErr) && netErr.Timeout(),
		errors.Is(err, io.EOF),
		errors.Is(err, io.ErrUnexpectedEOF),
		errors.Is(err, syscall.ECONNREFUSED),
		errors.Is(err, syscall.ECONNRESET),
		errors.Is(err, syscall.ECONNABORTED),
		errors.Is(err, syscall.EPIPE),
		errors.Is(err, syscall.EHOSTUNREACH),
		strings.Contains(err.Error(), http2GoAwayClosed):
		return asyncapi.ErrCategoryServer
	default:
		return asyncapi.ErrCategoryUnknown
	}
}

func parseFlowQueueDuration(raw string) time.Duration {
	if raw == "" {
		return 0
	}
	ms, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil || ms <= 0 || ms > int64(math.MaxInt64/time.Millisecond) {
		return 0
	}
	return time.Duration(ms) * time.Millisecond
}

var errResponseTooLarge = errors.New("response body too large")

func (h *HTTPInferenceClient) readBody(resp *http.Response) ([]byte, error) {
	limit := h.maxResponseBytes
	limited := limit > 0 && limit < math.MaxInt64
	if limited && resp.ContentLength > limit {
		return nil, errResponseTooLarge
	}
	r := io.Reader(resp.Body)
	if limited {
		r = io.LimitReader(r, limit+1)
	}
	body, err := io.ReadAll(r)
	if limited && int64(len(body)) > limit {
		return nil, errResponseTooLarge
	}
	if err != nil {
		return body, fmt.Errorf("read response body: %w", err)
	}
	return body, nil
}
