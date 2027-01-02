package asyncworker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	asyncapi "github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/asyncworker/transform"
	"github.com/llm-d/llm-d-async/pkg/metrics"
	"github.com/llm-d/llm-d-async/pkg/plugins"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

var _ transform.ResponseTransform = (*testResponseTransform)(nil)

// testResponseTransform is a minimal ResponseTransform for worker tests. It
// records the body and metadata it was called with.
type testResponseTransform struct {
	err            error
	handled        bool
	body           []byte
	contentType    string
	started        chan struct{}
	release        chan struct{}
	waitForCtx     bool
	delay          time.Duration
	mutateMetadata map[string]string

	calls       int
	gotInput    transform.ResponseInput
	gotDeadline bool
}

func (t *testResponseTransform) TypedName() plugins.TypedName {
	return plugins.TypedName{Type: "test-response", Name: "test-response"}
}

func (t *testResponseTransform) TransformResponse(ctx context.Context, in transform.ResponseInput) ([]byte, string, bool, error) {
	t.calls++
	t.gotInput = in
	_, t.gotDeadline = ctx.Deadline()
	for k, v := range t.mutateMetadata {
		if in.Metadata != nil {
			in.Metadata[k] = v
		}
	}
	if t.started != nil {
		close(t.started)
	}
	if t.delay > 0 {
		select {
		case <-time.After(t.delay):
		case <-ctx.Done():
			return nil, "", false, fmt.Errorf("delay: %w", ctx.Err())
		}
	}
	if t.release != nil {
		<-t.release
	}
	if t.waitForCtx {
		<-ctx.Done()
		if t.err != nil {
			return nil, "", false, t.err
		}
		if t.handled {
			return t.body, t.contentType, true, nil
		}
		return nil, "", false, fmt.Errorf("fetch: %w", ctx.Err())
	}
	if t.err != nil {
		return nil, "", false, t.err
	}
	if !t.handled {
		return nil, "", false, nil
	}
	return t.body, t.contentType, true, nil
}

// runResponseTransformWorker dispatches one message to a backend that answers
// with statusCode and backendBody, and returns the published result.
func runResponseTransformWorker(t *testing.T, rt *testResponseTransform, statusCode int, backendBody string) asyncapi.ResultMessage {
	t.Helper()
	httpClient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: statusCode, Body: io.NopCloser(strings.NewReader(backendBody)), Header: http.Header{"Content-Type": []string{"application/json"}}}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpClient)

	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, transform.NewChainWithResponses(nil, []transform.ResponseTransform{rt}))

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       "resp-1",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "m"}),
		Metadata: map[string]string{"provider": "p"},
	}, "http://localhost/v1/completions", map[string]string{})

	select {
	case res := <-resultChannel:
		return res
	case <-retryChannel:
		t.Fatal("response transform path must not retry")
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for result")
	}
	return asyncapi.ResultMessage{}
}

// TestWorker_ResponseTransformRewritesResult verifies that a handled response
// transform replaces the published payload and receives the request metadata.
func TestWorker_ResponseTransformRewritesResult(t *testing.T) {
	rt := &testResponseTransform{handled: true, body: []byte(`{"rewritten":true}`)}
	res := runResponseTransformWorker(t, rt, http.StatusOK, `{"original":true}`)

	if res.Payload != `{"rewritten":true}` {
		t.Errorf("result payload = %q, want rewritten body", res.Payload)
	}
	if res.StatusCode != http.StatusOK {
		t.Errorf("result status = %d, want 200", res.StatusCode)
	}
	if res.ErrorCode != "" {
		t.Errorf("result error code = %q, want empty", res.ErrorCode)
	}
	// An empty content type from the transform keeps the response's.
	if res.ContentType != "application/json" {
		t.Errorf("result content type = %q, want the backend Content-Type", res.ContentType)
	}
	if !rt.gotDeadline {
		t.Error("transform ctx has no deadline, want the dispatch attempt's deadline")
	}
	if string(rt.gotInput.Body) != `{"original":true}` {
		t.Errorf("transform saw body %q, want the backend body", rt.gotInput.Body)
	}
	if rt.gotInput.Metadata["provider"] != "p" {
		t.Errorf("transform saw metadata %v, want provider=p", rt.gotInput.Metadata)
	}
}

func TestWorker_ResponseTransformReceivesInput(t *testing.T) {
	rt := &testResponseTransform{}
	runResponseTransformWorker(t, rt, http.StatusCreated, `{"original":true}`)

	if string(rt.gotInput.Body) != `{"original":true}` {
		t.Errorf("transform saw body %q, want the backend body", rt.gotInput.Body)
	}
	if rt.gotInput.ContentType != "application/json" {
		t.Errorf("transform saw content type %q, want application/json", rt.gotInput.ContentType)
	}
	if rt.gotInput.StatusCode != http.StatusCreated {
		t.Errorf("transform saw status code %d, want %d", rt.gotInput.StatusCode, http.StatusCreated)
	}
	if !strings.Contains(rt.gotInput.RequestURL, "/v1/completions") {
		t.Errorf("transform saw request URL %q, want it to contain the backend path", rt.gotInput.RequestURL)
	}
	if rt.gotInput.Metadata["provider"] != "p" {
		t.Errorf("transform saw metadata %v, want provider=p", rt.gotInput.Metadata)
	}
}

// TestWorker_ResponseTransformSetsContentType verifies that a content type
// returned by a handled response transform replaces the published one.
func TestWorker_ResponseTransformSetsContentType(t *testing.T) {
	rt := &testResponseTransform{handled: true, body: []byte("plain"), contentType: "text/plain"}
	res := runResponseTransformWorker(t, rt, http.StatusOK, `{"original":true}`)

	if res.Payload != "plain" {
		t.Errorf("result payload = %q, want rewritten body", res.Payload)
	}
	if res.ContentType != "text/plain" {
		t.Errorf("result content type = %q, want text/plain", res.ContentType)
	}
}

// TestWorker_ResponseTransformNotHandledKeepsBody verifies that an unhandled
// response is published verbatim.
func TestWorker_ResponseTransformNotHandledKeepsBody(t *testing.T) {
	rt := &testResponseTransform{}
	res := runResponseTransformWorker(t, rt, http.StatusOK, `{"original":true}`)

	if res.Payload != `{"original":true}` {
		t.Errorf("result payload = %q, want original body", res.Payload)
	}
	if rt.calls != 1 {
		t.Errorf("transform called %d times, want 1", rt.calls)
	}
	if res.ContentType != "application/json" {
		t.Errorf("result content type = %q, want the backend Content-Type", res.ContentType)
	}
}

// TestWorker_ResponseTransformSkippedOnNon2xx verifies that a 3xx response,
// which SendRequest treats as success, is not passed to response transforms.
func TestWorker_ResponseTransformSkippedOnNon2xx(t *testing.T) {
	rt := &testResponseTransform{handled: true, body: []byte("rewritten")}
	res := runResponseTransformWorker(t, rt, http.StatusMovedPermanently, "moved")

	if res.Payload != "moved" {
		t.Errorf("result payload = %q, want original body", res.Payload)
	}
	if rt.calls != 0 {
		t.Errorf("transform called %d times, want 0", rt.calls)
	}
}

// TestWorker_ResponseTransformErrorIsFatal verifies that a response transform
// error publishes an error result, records the error on the span, and is not
// retried.
func TestWorker_ResponseTransformErrorIsFatal(t *testing.T) {
	exporter := setupTestTracer(t)
	rt := &testResponseTransform{err: errors.New("cannot rewrite response")}
	res := runResponseTransformWorker(t, rt, http.StatusOK, `{"original":true}`)

	if res.ErrorCode != asyncapi.ErrCodeInferenceError {
		t.Errorf("error code = %q, want %q", res.ErrorCode, asyncapi.ErrCodeInferenceError)
	}
	if !strings.Contains(res.ErrorMessage, "cannot rewrite response") {
		t.Errorf("error message = %q, want it to include the transform error", res.ErrorMessage)
	}

	spans := getSpansEventually(t, exporter, 1)
	s := findSpan(spans, "process-request")
	if s == nil {
		t.Fatal("expected 'process-request' span")
	}
	assertSpanAttributes(t, s,
		attribute.String("llm_d.async.error.category", "PARSE_ERROR"),
		attribute.String("error.category", "PARSE_ERROR"),
	)
	if s.Status.Code != codes.Error {
		t.Error("expected error status on response transform failure span")
	}
}

// TestWorker_ResponseTransformTimesOut covers the request deadline and
// request-timeout while a response transform is running.
func TestWorker_ResponseTransformTimesOut(t *testing.T) {
	tests := []struct {
		name           string
		requestTimeout time.Duration
		deadline       time.Duration
		wantRetry      bool
	}{
		{name: "request deadline reached", requestTimeout: 10 * time.Second, deadline: 2 * time.Second},
		{name: "attempt timeout with time left", requestTimeout: 200 * time.Millisecond, deadline: 100 * time.Second, wantRetry: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exporter := setupTestTracer(t)
			inferenceClient := NewHTTPInferenceClient(NewTestClient(func(req *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("OK")), Header: make(http.Header)}, nil
			}))
			started := make(chan struct{})
			chain := transform.NewChainWithResponses(nil, []transform.ResponseTransform{
				&testResponseTransform{waitForCtx: true, started: started},
			})
			requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
			retryChannel := make(chan pipeline.RetryMessage, 1)
			resultChannel := make(chan asyncapi.ResultMessage, 1)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, tc.requestTimeout, chain)

			requestChannel <- newEmb(asyncapi.RequestMessage{
				ID: "slow-response-transform", Created: time.Now().Unix(), Deadline: time.Now().Add(tc.deadline).Unix(),
				Payload: testPayload(map[string]any{"model": "m"}),
			}, "http://localhost/v1/completions", nil)
			select {
			case <-started:
			case <-time.After(2 * time.Second):
				t.Fatal("response transform never started")
			}

			select {
			case result := <-resultChannel:
				if tc.wantRetry {
					t.Fatalf("got result %q, want a retry while the request still had time", result.ErrorCode)
				}
				if result.ErrorCode != asyncapi.ErrCodeDeadlineExceeded {
					t.Errorf("error code = %q, want %q", result.ErrorCode, asyncapi.ErrCodeDeadlineExceeded)
				}
			case retry := <-retryChannel:
				if !tc.wantRetry {
					t.Fatal("a response transform cut off by the request deadline must not be retried")
				}
				if retry.RetryCount != 1 {
					t.Errorf("retry count = %d, want 1", retry.RetryCount)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for a result or a retry")
			}

			s := findSpan(getSpansEventually(t, exporter, 1), "process-request")
			if s == nil {
				t.Fatal("expected 'process-request' span")
			}
			if s.Status.Code != codes.Error || len(s.Events) == 0 {
				t.Errorf("span status %v with %d events, want an error status and a recorded transform error", s.Status.Code, len(s.Events))
			}
		})
	}
}

// TestWorker_ResponseTransformInterruptedByShutdownReenqueues verifies that
// shutdown re-enqueues a message without counting an attempt.
func TestWorker_ResponseTransformInterruptedByShutdownReenqueues(t *testing.T) {
	inferenceClient := NewHTTPInferenceClient(NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("OK")), Header: make(http.Header)}, nil
	}))
	started := make(chan struct{})
	chain := transform.NewChainWithResponses(nil, []transform.ResponseTransform{
		&testResponseTransform{waitForCtx: true, started: started},
	})
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	consumeCtx, stopConsume := context.WithCancel(context.Background())
	defer stopConsume()
	requestCtx, shutdown := context.WithCancel(context.Background())
	defer shutdown()
	go Worker(consumeCtx, requestCtx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, chain)

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID: "shutdown-response-transform", Created: time.Now().Unix(), Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload: testPayload(map[string]any{"model": "m"}),
	}, "http://localhost/v1/completions", nil)
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("response transform never started")
	}
	shutdown()

	select {
	case retry := <-retryChannel:
		if retry.RetryCount != 0 {
			t.Errorf("retry count = %d, want 0: shutdown must not count an attempt", retry.RetryCount)
		}
	case result := <-resultChannel:
		t.Fatalf("shutdown must re-enqueue, got result %q", result.ErrorCode)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for re-enqueue")
	}
}

func TestWorker_ResponseTransformCancelledByProducer(t *testing.T) {
	tests := []struct {
		name          string
		requestID     string
		requestToken  string
		handled       bool
		wantErrorCode string
		wantPayload   string
	}{
		{
			name:          "transform error publishes CANCELLED",
			requestID:     "response-transform-cancelled-error",
			requestToken:  "token-response-transform-cancelled-error",
			wantErrorCode: asyncapi.ErrCodeCancelled,
		},
		{
			name:         "successful transform wins",
			requestID:    "response-transform-cancelled-success",
			requestToken: "token-response-transform-cancelled-success",
			handled:      true,
			wantPayload:  `{"rewritten":true}`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checker := &stubCancellationChecker{cancelled: map[string]bool{}}
			ctx, cancel := context.WithCancel(WithCancellationChecker(context.Background(), checker))
			defer cancel()

			inferenceClient := NewHTTPInferenceClient(NewTestClient(func(req *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("OK")), Header: make(http.Header)}, nil
			}))
			started := make(chan struct{})
			chain := transform.NewChainWithResponses(nil, []transform.ResponseTransform{
				&testResponseTransform{waitForCtx: true, handled: tc.handled, body: []byte(tc.wantPayload), started: started},
			})
			requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
			retryChannel := make(chan pipeline.RetryMessage, 1)
			resultChannel := make(chan asyncapi.ResultMessage, 1)
			go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, chain)

			requestChannel <- newEmbR(asyncapi.InternalRouting{RequestToken: tc.requestToken}, asyncapi.RequestMessage{
				ID: tc.requestID, Created: time.Now().Unix(), Deadline: time.Now().Add(30 * time.Second).Unix(),
				Payload: testPayload(map[string]any{"model": "m"}),
			}, "http://localhost/v1/completions", nil)
			select {
			case <-started:
			case <-time.After(2 * time.Second):
				t.Fatal("response transform never started")
			}

			checker.setCancelled(tc.requestID, tc.requestToken, true)
			select {
			case result := <-resultChannel:
				if result.ErrorCode != tc.wantErrorCode {
					t.Fatalf("error code = %q, want %q", result.ErrorCode, tc.wantErrorCode)
				}
				if tc.wantPayload != "" && result.Payload != tc.wantPayload {
					t.Errorf("result payload = %q, want %q", result.Payload, tc.wantPayload)
				}
			case retry := <-retryChannel:
				t.Fatalf("cancelled request should not be retried, got %q", retry.PublicRequest.ReqID())
			case <-time.After(2*cancellationCheckPollInterval + time.Second):
				t.Fatal("timed out waiting for cancelled result")
			}

			select {
			case retry := <-retryChannel:
				t.Fatalf("cancelled request should not be retried, got %q", retry.PublicRequest.ReqID())
			case result := <-resultChannel:
				t.Fatalf("expected exactly one result, got extra %+v", result)
			case <-time.After(cancellationCheckPollInterval + 100*time.Millisecond):
			}
		})
	}
}

// TestWorker_ResponseTransformErrorRedactsRawError verifies that a response
// transform's ClientError raw cause is omitted from the result and span.
func TestWorker_ResponseTransformErrorRedactsRawError(t *testing.T) {
	exporter := setupTestTracer(t)
	const secret = "https://store/b/k?X-Amz-Signature=deadbeef"
	rt := &testResponseTransform{err: &asyncapi.ClientError{
		ErrorCategory: asyncapi.ErrCategoryAuth,
		Message:       "read s3://b/k: AccessDenied",
		RawError:      errors.New(secret),
	}}
	res := runResponseTransformWorker(t, rt, http.StatusOK, `{"original":true}`)

	if res.ErrorCode != asyncapi.ErrCodeInferenceError {
		t.Errorf("error code = %q, want %q", res.ErrorCode, asyncapi.ErrCodeInferenceError)
	}
	if !strings.Contains(res.ErrorMessage, string(asyncapi.ErrCategoryAuth)) || !strings.Contains(res.ErrorMessage, "read s3://b/k: AccessDenied") {
		t.Errorf("error message = %q, want the category and ClientError message", res.ErrorMessage)
	}
	if strings.Contains(res.ErrorMessage, secret) {
		t.Errorf("error message = %q, leaks the raw cause", res.ErrorMessage)
	}

	s := findSpan(getSpansEventually(t, exporter, 1), "process-request")
	if s == nil {
		t.Fatal("expected 'process-request' span")
	}
	assertSpanAttributes(t, s,
		attribute.String("llm_d.async.error.category", string(asyncapi.ErrCategoryAuth)),
		attribute.String("error.category", string(asyncapi.ErrCategoryAuth)),
	)
	if strings.Contains(s.Status.Description, secret) {
		t.Errorf("span status = %q, leaks the raw cause", s.Status.Description)
	}
	if len(s.Events) == 0 {
		t.Fatal("expected a recorded error event on the span")
	}
	for _, ev := range s.Events {
		for _, kv := range ev.Attributes {
			if strings.Contains(kv.Value.String(), secret) {
				t.Errorf("span event %q attribute %s = %q, leaks the raw cause", ev.Name, kv.Key, kv.Value.String())
			}
		}
	}
}

// TestWorker_ResponseTransformHasOwnTimeoutBudget verifies that a response
// transform gets its own request-timeout budget (bounded by the request
// deadline), so a slow inference call does not starve it into retrying.
func TestWorker_ResponseTransformHasOwnTimeoutBudget(t *testing.T) {
	const requestTimeout = 200 * time.Millisecond
	inferenceClient := NewHTTPInferenceClient(NewTestClient(func(req *http.Request) (*http.Response, error) {
		time.Sleep(150 * time.Millisecond)
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader(`{"original":true}`)),
			Header:     http.Header{"Content-Type": []string{"application/json"}},
		}, nil
	}))
	rt := &testResponseTransform{
		handled: true,
		body:    []byte(`{"rewritten":true}`),
		delay:   120 * time.Millisecond,
	}
	chain := transform.NewChainWithResponses(nil, []transform.ResponseTransform{rt})
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, requestTimeout, chain)

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       "own-budget",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(30 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "m"}),
	}, "http://localhost/v1/completions", nil)

	select {
	case res := <-resultChannel:
		if res.ErrorCode != "" {
			t.Fatalf("error code = %q, want empty", res.ErrorCode)
		}
		if res.Payload != `{"rewritten":true}` {
			t.Errorf("result payload = %q, want rewritten body", res.Payload)
		}
	case <-retryChannel:
		t.Fatal("response transform should have its own timeout budget and not retry")
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for result")
	}
}

// TestWorker_ResponseTransformNonContextErrorAfterDeadlineIsFatal verifies that
// a deterministic plugin error returning after the timeout expires is published
// as INFERENCE_ERROR rather than retried.
func TestWorker_ResponseTransformNonContextErrorAfterDeadlineIsFatal(t *testing.T) {
	inferenceClient := NewHTTPInferenceClient(NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("OK")), Header: make(http.Header)}, nil
	}))
	rt := &testResponseTransform{
		waitForCtx: true,
		err:        errors.New("invalid JSON envelope"),
	}
	chain := transform.NewChainWithResponses(nil, []transform.ResponseTransform{rt})
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, 100*time.Millisecond, chain)

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       "parse-err-after-timeout",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(30 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "m"}),
	}, "http://localhost/v1/completions", nil)

	select {
	case res := <-resultChannel:
		if res.ErrorCode != asyncapi.ErrCodeInferenceError {
			t.Errorf("error code = %q, want %q", res.ErrorCode, asyncapi.ErrCodeInferenceError)
		}
		if !strings.Contains(res.ErrorMessage, "invalid JSON envelope") {
			t.Errorf("error message = %q, want deterministic plugin error", res.ErrorMessage)
		}
	case <-retryChannel:
		t.Fatal("deterministic plugin error must not be retried even after context deadline")
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for result")
	}
}

// TestWorker_ResponseTransformShutdownBeatsProducerCancellation verifies that
// when producer cancellation and worker shutdown coincide during a response
// transform, shutdown re-enqueues the message instead of dropping it.
func TestWorker_ResponseTransformShutdownBeatsProducerCancellation(t *testing.T) {
	checker := &stubCancellationChecker{cancelled: map[string]bool{}}
	consumeCtx, stopConsume := context.WithCancel(context.Background())
	defer stopConsume()
	requestCtx, shutdown := context.WithCancel(WithCancellationChecker(context.Background(), checker))
	defer shutdown()

	inferenceClient := NewHTTPInferenceClient(NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("OK")), Header: make(http.Header)}, nil
	}))
	started := make(chan struct{})
	release := make(chan struct{})
	chain := transform.NewChainWithResponses(nil, []transform.ResponseTransform{
		&testResponseTransform{
			waitForCtx: true,
			started:    started,
			release:    release,
		},
	})
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	// Unbuffered resultChannel ensures a race with requestCtx.Done() cannot silently succeed.
	resultChannel := make(chan asyncapi.ResultMessage)

	go Worker(consumeCtx, requestCtx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, chain)

	const reqID = "shutdown-vs-cancel"
	const reqToken = "token-shutdown-vs-cancel"
	requestChannel <- newEmbR(asyncapi.InternalRouting{RequestToken: reqToken}, asyncapi.RequestMessage{
		ID:       reqID,
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(30 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "m"}),
	}, "http://localhost/v1/completions", nil)

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("response transform never started")
	}

	// Trigger producer cancellation first, wait for the watcher to observe it,
	// then trigger shutdown before letting the transform return.
	checker.setCancelled(reqID, reqToken, true)
	time.Sleep(cancellationCheckPollInterval + 200*time.Millisecond)
	shutdown()
	close(release)

	select {
	case retry := <-retryChannel:
		if retry.RetryCount != 0 {
			t.Errorf("retry count = %d, want 0", retry.RetryCount)
		}
	case res := <-resultChannel:
		t.Fatalf("shutdown must take precedence over producer cancellation, got result %q", res.ErrorCode)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for shutdown re-enqueue")
	}
}

// TestWorker_ResponseTransformRecordsTokensOnlyOnSuccess verifies that token
// metrics are parsed from the original backend response body and recorded only
// when the response transform succeeds (not when it fails).
func TestWorker_ResponseTransformRecordsTokensOnlyOnSuccess(t *testing.T) {
	const usageBody = `{"choices":[],"usage":{"prompt_tokens":111,"completion_tokens":222}}`

	runWithQueue := func(t *testing.T, queueID string, rt *testResponseTransform) {
		t.Helper()
		inferenceClient := NewHTTPInferenceClient(NewTestClient(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(usageBody)),
				Header:     http.Header{"Content-Type": []string{"application/json"}},
			}, nil
		}))
		requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
		retryChannel := make(chan pipeline.RetryMessage, 1)
		resultChannel := make(chan asyncapi.ResultMessage, 1)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, transform.NewChainWithResponses(nil, []transform.ResponseTransform{rt}))

		emb := newEmb(asyncapi.RequestMessage{
			ID:       "tokens-" + queueID,
			Created:  time.Now().Unix(),
			Deadline: time.Now().Add(30 * time.Second).Unix(),
			Payload:  testPayload(map[string]any{"model": "m"}),
		}, "http://localhost/v1/completions", nil)
		emb.QueueID = queueID
		emb.RequestQueueName = queueID
		emb.WorkerPoolID = "pool-tokens"
		requestChannel <- emb

		select {
		case <-resultChannel:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for result")
		}
	}

	tokenCount := func(queueID, tokenType string) float64 {
		return testutil.ToFloat64(metrics.Tokens.WithLabelValues(queueID, queueID, "pool-tokens", tokenType))
	}

	// Failing transform: tokens must not be recorded.
	const failQ = "resp-tokens-fail"
	failInBefore := tokenCount(failQ, "input")
	failOutBefore := tokenCount(failQ, "output")
	runWithQueue(t, failQ, &testResponseTransform{err: errors.New("boom")})
	if got := tokenCount(failQ, "input") - failInBefore; got != 0 {
		t.Errorf("failed transform recorded %v input tokens, want 0", got)
	}
	if got := tokenCount(failQ, "output") - failOutBefore; got != 0 {
		t.Errorf("failed transform recorded %v output tokens, want 0", got)
	}

	// Succeeding transform that rewrites away the usage object: original tokens must be recorded once.
	const okQ = "resp-tokens-ok"
	okInBefore := tokenCount(okQ, "input")
	okOutBefore := tokenCount(okQ, "output")
	runWithQueue(t, okQ, &testResponseTransform{handled: true, body: []byte(`{"rewritten":true}`)})
	if got := tokenCount(okQ, "input") - okInBefore; got != 111 {
		t.Errorf("succeeded transform recorded %v input tokens, want 111", got)
	}
	if got := tokenCount(okQ, "output") - okOutBefore; got != 222 {
		t.Errorf("succeeded transform recorded %v output tokens, want 222", got)
	}
}

// TestWorker_ResponseTransformMetadataIsCloned verifies that a plugin mutating
// ResponseInput.Metadata does not corrupt the message's metadata on retry.
func TestWorker_ResponseTransformMetadataIsCloned(t *testing.T) {
	inferenceClient := NewHTTPInferenceClient(NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("OK")), Header: make(http.Header)}, nil
	}))
	rt := &testResponseTransform{
		waitForCtx:     true,
		mutateMetadata: map[string]string{"provider": "mutated", "extra": "leak"},
	}
	chain := transform.NewChainWithResponses(nil, []transform.ResponseTransform{rt})
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, 100*time.Millisecond, chain)

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       "cloned-metadata",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(30 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "m"}),
		Metadata: map[string]string{"provider": "p"},
	}, "http://localhost/v1/completions", nil)

	select {
	case retry := <-retryChannel:
		md := retry.PublicRequest.ReqMetadata()
		if md["provider"] != "p" {
			t.Errorf("re-enqueued metadata[provider] = %q, want %q", md["provider"], "p")
		}
		if _, leaked := md["extra"]; leaked {
			t.Errorf("re-enqueued metadata leaked mutated key: %v", md)
		}
	case res := <-resultChannel:
		t.Fatalf("expected retry on timeout, got result %q", res.ErrorCode)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for retry")
	}
}
