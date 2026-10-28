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
)

var (
	_ asyncapi.InferenceClient          = (*HTTPInferenceClient)(nil)
	_ asyncapi.StreamingInferenceClient = (*HTTPInferenceClient)(nil)
)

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

	return h.readHTTPResponse(result)
}

// SendStreamRequest implements StreamingInferenceClient for SSE-based inference requests.
// Non-2xx responses are classified identically to SendRequest. On 2xx responses,
// consume reads the response stream directly and returns the assembled JSON body.
func (h *HTTPInferenceClient) SendStreamRequest(
	ctx context.Context,
	url string,
	headers map[string]string,
	payload []byte,
	consume asyncapi.StreamConsumer,
) (*asyncapi.InferenceResponse, error) {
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
	if request.Header.Get("Accept") == "" {
		request.Header.Set("Accept", "text/event-stream")
	}

	result, err := h.client.Do(request)
	if err != nil {
		category := transportErrorCategory(err)
		if ctx.Err() != nil {
			category = asyncapi.ErrCategoryUnknown
		}
		return nil, &asyncapi.ClientError{
			ErrorCategory: category,
			Message:       "failed to send streaming request",
			RawError:      err,
		}
	}
	defer result.Body.Close() // nolint:errcheck

	if result.StatusCode < 200 || result.StatusCode >= 300 {
		return h.readHTTPResponse(result)
	}

	droppedReason := result.Header.Get(asyncapi.DroppedReasonHeader)
	retryAfter, _ := parseRetryAfter(result.Header.Get("Retry-After"))
	respHeaders := make(map[string]string, len(result.Header))
	for k, vs := range result.Header {
		if len(vs) > 0 {
			respHeaders[strings.ToLower(k)] = vs[0]
		}
	}

	assembled, err := consume(result.StatusCode, respHeaders, result.Body)
	resp := &asyncapi.InferenceResponse{
		StatusCode:  result.StatusCode,
		Body:        assembled,
		ContentType: "application/json",
		Headers:     h.forwardedHeaders(result.Header),
	}
	if err != nil {
		var infErr asyncapi.InferenceError
		if errors.As(err, &infErr) {
			return resp, err
		}
		category := asyncapi.ErrCategoryServer
		if ctx.Err() != nil {
			category = asyncapi.ErrCategoryUnknown
		}
		return resp, &asyncapi.ClientError{
			ErrorCategory: category,
			Message:       "failed to consume streaming response",
			RawError:      err,
			RetryAfter:    retryAfter,
			StatusCode:    result.StatusCode,
			DroppedReason: droppedReason,
		}
	}

	return resp, nil
}

func (h *HTTPInferenceClient) readHTTPResponse(result *http.Response) (*asyncapi.InferenceResponse, error) {
	// Read the rejection context once: the headers are available on every path
	// below, including the one where the body read fails.
	droppedReason := result.Header.Get(asyncapi.DroppedReasonHeader)
	retryAfter, _ := parseRetryAfter(result.Header.Get("Retry-After"))

	body, err := h.readBody(result)
	if errors.Is(err, errResponseTooLarge) {
		return nil, &asyncapi.ClientError{
			ErrorCategory: asyncapi.ErrCategoryInvalidReq,
			Message:       fmt.Sprintf("status code %d response body exceeds %d bytes", result.StatusCode, h.maxResponseBytes),
			RawError:      err,
		}
	}
	resp := &asyncapi.InferenceResponse{
		StatusCode:  result.StatusCode,
		Body:        body,
		ContentType: result.Header.Get("Content-Type"),
		Headers:     h.forwardedHeaders(result.Header),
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
		errors.Is(err, syscall.EHOSTUNREACH):
		return asyncapi.ErrCategoryServer
	default:
		return asyncapi.ErrCategoryUnknown
	}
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

// parseRetryAfter parses a Retry-After header value, which can be either
// a number of seconds (e.g. "120") or an HTTP-date (e.g. "Thu, 01 Dec 1994 16:00:00 GMT").
// Returns the parsed duration and true if successful, or (0, false) if empty or unparsable.
func parseRetryAfter(value string) (time.Duration, bool) {
	if value == "" {
		return 0, false
	}
	// Try integer seconds first
	if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
		return time.Duration(seconds) * time.Second, true
	}
	// Try HTTP-date formats (IMF-fixdate, RFC 850, asctime)
	if t, err := http.ParseTime(value); err == nil {
		d := time.Until(t)
		if d < 0 {
			d = 0
		}
		return d, true
	}
	return 0, false
}
