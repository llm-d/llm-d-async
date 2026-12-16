package asyncworker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	asyncapi "github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/internal/feedback"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/asyncworker/transform"
	"github.com/llm-d/llm-d-async/pkg/metrics"
	"github.com/llm-d/llm-d-async/pkg/plugins"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

const defaultRequestTimeout = 5 * time.Minute

// newEmb wraps a RequestMessage in a minimal InternalRequest for tests.
func newEmb(rm asyncapi.RequestMessage, requestURL string, h map[string]string) pipeline.EmbelishedRequestMessage {
	if h == nil {
		h = map[string]string{}
	}
	return pipeline.EmbelishedRequestMessage{
		InternalRequest: asyncapi.NewInternalRequest(asyncapi.InternalRouting{}, &rm),
		HttpHeaders:     h,
		RequestURL:      requestURL,
		WorkerPoolID:    "test-pool",
	}
}

// newEmbR uses explicit internal routing (e.g. retry count) for tests.
func newEmbR(routing asyncapi.InternalRouting, rm asyncapi.RequestMessage, requestURL string, h map[string]string) pipeline.EmbelishedRequestMessage {
	if h == nil {
		h = map[string]string{}
	}
	return pipeline.EmbelishedRequestMessage{
		InternalRequest: asyncapi.NewInternalRequest(routing, &rm),
		HttpHeaders:     h,
		RequestURL:      requestURL,
		WorkerPoolID:    "test-pool",
	}
}

func TestRetryMessage_deadlinePassed(t *testing.T) {
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	msg := newEmb(asyncapi.RequestMessage{
		ID:       "123",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(-10 * time.Second).Unix(),
	}, "", map[string]string{})
	retryMessage(context.Background(), msg, retryChannel, resultChannel, 0, asyncapi.InferenceResponse{})
	if len(retryChannel) > 0 {
		t.Errorf("Message that its deadline passed should not be retried. Got a message in the retry channel")
		return
	}
	if len(resultChannel) != 1 {
		t.Errorf("Expected one message in the result channel")
		return

	}
	result := <-resultChannel
	if result.StatusCode != 0 {
		t.Errorf("Expected StatusCode 0 for deadline exceeded, got %d", result.StatusCode)
	}
	if result.ErrorCode != asyncapi.ErrCodeDeadlineExceeded {
		t.Errorf("Expected ErrorCode %q, got %q", asyncapi.ErrCodeDeadlineExceeded, result.ErrorCode)
	}
	if result.ErrorMessage != "deadline exceeded" {
		t.Errorf("Expected ErrorMessage 'deadline exceeded', got %q", result.ErrorMessage)
	}
	var resultMap map[string]any
	json.Unmarshal([]byte(result.Payload), &resultMap) // nolint:errcheck
	if resultMap["error"] != "deadline exceeded" {
		t.Errorf("Expected error to be: 'deadline exceeded', got: %s", resultMap["error"])
	}

}

func TestRetryMessage_retry(t *testing.T) {
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	msg := newEmb(asyncapi.RequestMessage{
		ID:       "123",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(10 * time.Second).Unix(),
	}, "", map[string]string{})
	retryMessage(context.Background(), msg, retryChannel, resultChannel, 0, asyncapi.InferenceResponse{})
	if len(resultChannel) > 0 {
		t.Errorf("Should not have any messages in the result channel")
		return
	}
	if len(retryChannel) != 1 {
		t.Errorf("Expected one message in the retry channel")
		return
	}
	retryMsg := <-retryChannel
	if retryMsg.RetryCount != 1 {
		t.Errorf("Expected retry count to be 1, got %d", retryMsg.RetryCount)
	}

}

// RoundTripFunc is a type that implements http.RoundTripper
type RoundTripFunc func(req *http.Request) (*http.Response, error)

// RoundTrip executes a single HTTP transaction, obtaining the Response for a given Request.
func (f RoundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

// NewTestClient returns an *http.Client with its Transport replaced by a custom RoundTripper.
func NewTestClient(fn RoundTripFunc) *http.Client {
	return &http.Client{
		Transport: RoundTripFunc(fn),
	}
}

func TestSheddedRequest(t *testing.T) {
	msgId := "123"
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusInternalServerError,
			Body:       nil,
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx := context.Background()

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)
	deadline := time.Now().Add(time.Second * 100).Unix()

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       msgId,
		Created:  time.Now().Unix(),
		Deadline: deadline,
		Payload:  testPayload(map[string]any{"model": "food-review", "prompt": "hi", "max_tokens": 10, "temperature": 0}),
	}, "http://localhost:30800/v1/completions", map[string]string{})

	select {
	case r := <-retryChannel:
		if r.PublicRequest == nil || r.PublicRequest.ReqID() != msgId {
			t.Errorf("Expected retry message id to be %s, got %v", msgId, r.PublicRequest)
		}
	case <-resultChannel:
		t.Errorf("Should not get result from a 5xx response")

	}

}
func TestSuccessfulRequest(t *testing.T) {
	msgId := "123"
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       nil,
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx := context.Background()

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	deadline := time.Now().Add(time.Second * 100).Unix()

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       msgId,
		Created:  time.Now().Unix(),
		Deadline: deadline,
		Payload:  testPayload(map[string]any{"model": "food-review", "prompt": "hi", "max_tokens": 10, "temperature": 0}),
	}, "http://localhost:30800/v1/completions", map[string]string{})

	select {
	case <-retryChannel:
		t.Errorf("Should not get a retry from a 200 response")
	case r := <-resultChannel:
		if r.ID != msgId {
			t.Errorf("Expected result message id to be %s, got %s", msgId, r.ID)
		}
		if r.StatusCode != http.StatusOK {
			t.Errorf("Expected StatusCode %d, got %d", http.StatusOK, r.StatusCode)
		}
	}

}

func TestSuccessfulRequest_PreservesActualStatusCode(t *testing.T) {
	msgId := "201-created"
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusCreated,
			Body:       io.NopCloser(bytes.NewBufferString(`{"id":"new-resource"}`)),
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx := context.Background()

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       msgId,
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", map[string]string{})

	select {
	case <-retryChannel:
		t.Errorf("should not retry a 2xx response")
	case r := <-resultChannel:
		if r.ID != msgId {
			t.Errorf("Expected result ID %s, got %s", msgId, r.ID)
		}
		if r.StatusCode != http.StatusCreated {
			t.Errorf("Expected StatusCode %d (201 Created), got %d", http.StatusCreated, r.StatusCode)
		}
		if r.Payload != `{"id":"new-resource"}` {
			t.Errorf("Expected body preserved, got %q", r.Payload)
		}
	}
}

type stubCancellationChecker struct {
	mu        sync.RWMutex
	cancelled map[string]bool
	err       error
	checks    int
}

func (s *stubCancellationChecker) IsCancelled(ctx context.Context, requestID, requestToken string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.checks++
	if s.err != nil {
		return false, s.err
	}
	return s.cancelled[requestID+"|"+requestToken], nil
}

func (s *stubCancellationChecker) setCancelled(requestID, requestToken string, cancelled bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancelled == nil {
		s.cancelled = make(map[string]bool)
	}
	s.cancelled[requestID+"|"+requestToken] = cancelled
}

func (s *stubCancellationChecker) checkCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.checks
}

type blockingTransform struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (t *blockingTransform) TypedName() plugins.TypedName {
	return plugins.TypedName{Name: "blocking", Type: "test"}
}

func (t *blockingTransform) Validate(payload []byte, metadata map[string]string, reqDeadline int64) error {
	return nil
}

func (t *blockingTransform) Transform(payload []byte, metadata map[string]string) ([]byte, string, bool, error) {
	t.once.Do(func() {
		if t.started != nil {
			close(t.started)
		}
	})
	if t.release != nil {
		<-t.release
	}
	return nil, "", false, nil
}

func TestWorker_CancelledRequestSkipsInference(t *testing.T) {
	msgID := "cancelled-before-send"
	var called atomic.Int32
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		called.Add(1)
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       nil,
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	requestToken := "token-cancelled-before-send"
	ctx := WithCancellationChecker(context.Background(), &stubCancellationChecker{
		cancelled: map[string]bool{msgID + "|" + requestToken: true},
	})

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmbR(asyncapi.InternalRouting{RequestToken: requestToken}, asyncapi.RequestMessage{
		ID:       msgID,
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", map[string]string{})

	select {
	case <-retryChannel:
		t.Fatal("cancelled request should not be retried")
	case r := <-resultChannel:
		if r.ID != msgID {
			t.Errorf("Expected result message id %s, got %s", msgID, r.ID)
		}
		if r.ErrorCode != asyncapi.ErrCodeCancelled {
			t.Errorf("Expected ErrorCode %q, got %q", asyncapi.ErrCodeCancelled, r.ErrorCode)
		}
		if r.ErrorMessage != "cancelled" {
			t.Errorf("Expected ErrorMessage 'cancelled', got %q", r.ErrorMessage)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for cancelled result")
	}

	if called.Load() != 0 {
		t.Fatalf("expected inference client to be skipped, got %d calls", called.Load())
	}
}

func TestWorker_CancellationCheckErrorRequeuesRequest(t *testing.T) {
	msgID := "cancel-check-error"
	var called atomic.Int32
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		called.Add(1)
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       nil,
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	requestToken := "token-cancel-check-error"
	ctx := WithCancellationChecker(context.Background(), &stubCancellationChecker{
		err: fmt.Errorf("redis unavailable"),
	})

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmbR(asyncapi.InternalRouting{RequestToken: requestToken}, asyncapi.RequestMessage{
		ID:       msgID,
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", map[string]string{})

	select {
	case retryMsg := <-retryChannel:
		if retryMsg.PublicRequest.ReqID() != msgID {
			t.Fatalf("expected retry for %q, got %q", msgID, retryMsg.PublicRequest.ReqID())
		}
		if retryMsg.BackoffDurationSeconds != cancellationCheckRetryAfterSecond {
			t.Fatalf("expected backoff %f, got %f", cancellationCheckRetryAfterSecond, retryMsg.BackoffDurationSeconds)
		}
	case result := <-resultChannel:
		t.Fatalf("expected requeue on cancellation check failure, got result %+v", result)
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for re-enqueued request")
	}

	if called.Load() != 0 {
		t.Fatalf("expected inference client to be skipped, got %d calls", called.Load())
	}
}

func TestWorker_FastPathChecksCancellationOnce(t *testing.T) {
	msgID := "fast-path-cancel-check"
	var called atomic.Int32
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		called.Add(1)
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(bytes.NewReader([]byte(`{"ok":true}`))),
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	requestToken := "token-fast-path-cancel-check"
	checker := &stubCancellationChecker{cancelled: map[string]bool{}}
	ctx := WithCancellationChecker(context.Background(), checker)

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmbR(asyncapi.InternalRouting{RequestToken: requestToken}, asyncapi.RequestMessage{
		ID:       msgID,
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", map[string]string{})

	select {
	case <-retryChannel:
		t.Fatal("request should not be retried")
	case result := <-resultChannel:
		if result.ID != msgID {
			t.Fatalf("expected result ID %q, got %q", msgID, result.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for successful result")
	}

	if got := checker.checkCount(); got != 1 {
		t.Fatalf("expected exactly 1 cancellation check on fast path, got %d", got)
	}
	if called.Load() != 1 {
		t.Fatalf("expected exactly 1 inference call, got %d", called.Load())
	}
}

func TestWorker_PoolGateActionWaitThrottlesCancellationChecks(t *testing.T) {
	var called atomic.Int32
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		called.Add(1)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)

	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)

	checker := &stubCancellationChecker{cancelled: map[string]bool{}}
	requestCtx, cancelRequest := context.WithCancel(context.Background())
	defer cancelRequest()
	ctx := WithCancellationChecker(requestCtx, checker)
	gate := &notifyingWaitGate{applied: make(chan struct{})}

	go WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, gate)

	requestChannel <- newEmbR(asyncapi.InternalRouting{RequestToken: "token-gate-wait-throttled"}, asyncapi.RequestMessage{
		ID:       "gate-wait-throttled",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(30 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-gate.applied:
	case <-time.After(2 * time.Second):
		t.Fatal("worker never entered ActionWait")
	}

	time.Sleep(220 * time.Millisecond)
	cancelRequest()

	select {
	case <-retryChannel:
	case <-time.After(2 * time.Second):
		t.Fatal("expected request to be re-enqueued after shutdown")
	}

	if got := checker.checkCount(); got > 1 {
		t.Fatalf("expected throttled cancellation checks during ActionWait, got %d", got)
	}
	if got := gate.applyCount.Load(); got > 3 {
		t.Fatalf("expected bounded backoff to limit gate polls, got %d applies in 220ms", got)
	}
	if called.Load() != 0 {
		t.Fatalf("expected inference client to be skipped, got %d calls", called.Load())
	}
}

func TestWorker_PoolGateWaitTimeoutReenqueues(t *testing.T) {
	var called atomic.Int32
	inferenceClient := NewHTTPInferenceClient(NewTestClient(func(req *http.Request) (*http.Response, error) {
		called.Add(1)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
	}))
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	go WorkerWithGateTimeout(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel,
		10*time.Millisecond, 100*time.Millisecond, nil, &waitingPoolGate{})

	msg := newEmb(asyncapi.RequestMessage{
		ID:       "gate-wait-timeout",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(30 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)
	msg.QueueID = "gate-wait-timeout-q"
	msg.RequestQueueName = "gate-wait-timeout-queue"
	metric := metrics.GateWaitRequeues.WithLabelValues(msg.QueueID, msg.RequestQueueName, msg.WorkerPoolID)
	before := testutil.ToFloat64(metric)
	requestChannel <- msg

	select {
	case retry := <-retryChannel:
		if retry.PublicRequest.ReqID() != "gate-wait-timeout" {
			t.Fatalf("re-enqueued wrong request %q", retry.PublicRequest.ReqID())
		}
	case result := <-resultChannel:
		t.Fatalf("gate wait timeout must be recoverable, got terminal result %+v", result)
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for gate-wait requeue")
	}
	if called.Load() != 0 {
		t.Fatalf("expected no inference call while gate stayed closed, got %d", called.Load())
	}
	if got := testutil.ToFloat64(metric); got != before+1 {
		t.Fatalf("gate-wait requeues = %v, want %v", got, before+1)
	}
}

func TestWorker_PoolGatePublicDeadlineDoesNotCountWaitTimeout(t *testing.T) {
	inferenceClient := NewHTTPInferenceClient(NewTestClient(func(req *http.Request) (*http.Response, error) {
		t.Fatal("inference must not be called while the gate stays closed")
		return nil, nil
	}))
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	go WorkerWithGateTimeout(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel,
		10*time.Millisecond, 10*time.Second, nil, &waitingPoolGate{})

	msg := newEmb(asyncapi.RequestMessage{
		ID:       "gate-wait-public-deadline",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Unix() + 1,
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)
	msg.QueueID = "gate-wait-public-deadline-q"
	msg.RequestQueueName = "gate-wait-public-deadline-queue"
	metric := metrics.GateWaitRequeues.WithLabelValues(msg.QueueID, msg.RequestQueueName, msg.WorkerPoolID)
	before := testutil.ToFloat64(metric)
	requestChannel <- msg

	select {
	case retry := <-retryChannel:
		t.Fatalf("public deadline must be terminal, got retry for %q", retry.PublicRequest.ReqID())
	case result := <-resultChannel:
		if result.ErrorCode != asyncapi.ErrCodeDeadlineExceeded {
			t.Fatalf("error code = %q, want %q", result.ErrorCode, asyncapi.ErrCodeDeadlineExceeded)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for public deadline result")
	}
	if got := testutil.ToFloat64(metric); got != before {
		t.Fatalf("gate-wait requeues = %v, want unchanged %v", got, before)
	}
}

func TestWorker_PoolGateWaitDoesNotConsumeInferenceTimeout(t *testing.T) {
	var called atomic.Int32
	inferenceClient := NewHTTPInferenceClient(NewTestClient(func(req *http.Request) (*http.Response, error) {
		called.Add(1)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
	}))
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	gate := &waitThenContinueGate{waits: 2}
	go WorkerWithGateTimeout(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel,
		10*time.Millisecond, time.Second, nil, gate)

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       "gate-wait-independent-timeout",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(30 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-retryChannel:
		t.Fatal("request should dispatch after the gate opens")
	case result := <-resultChannel:
		if result.ErrorCode != "" {
			t.Fatalf("expected successful result after gate opened, got %+v", result)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for inference result")
	}
	if called.Load() != 1 {
		t.Fatalf("expected one inference call, got %d", called.Load())
	}
}

func TestGateWaitBackoffIsBoundedAndJittered(t *testing.T) {
	backoff := gateWaitInitialBackoff
	for i := 0; i < 10; i++ {
		delay := jitteredGateWait(backoff)
		if delay < backoff/2 || delay > backoff {
			t.Fatalf("jittered wait %v outside [%v, %v]", delay, backoff/2, backoff)
		}
		backoff = nextGateWaitBackoff(backoff)
	}
	if backoff != gateWaitMaxBackoff {
		t.Fatalf("backoff = %v, want cap %v", backoff, gateWaitMaxBackoff)
	}
}

func TestTransportError_Retries(t *testing.T) {
	inferenceClient := NewHTTPInferenceClient(&http.Client{})
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       "transport",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "food-review", "prompt": "hi", "max_tokens": 10, "temperature": 0}),
	}, closedServerURL(t), map[string]string{})

	select {
	case r := <-retryChannel:
		if r.PublicRequest.ReqID() != "transport" {
			t.Errorf("retried message id = %q, want transport", r.PublicRequest.ReqID())
		}
		if r.BackoffDurationSeconds <= 0 {
			t.Errorf("retry backoff = %v, want > 0", r.BackoffDurationSeconds)
		}
	case r := <-resultChannel:
		t.Errorf("transport error produced a final result instead of a retry: %+v", r)
	case <-time.After(time.Second):
		t.Errorf("timeout waiting for the retry")
	}
}

func TestPermanentTransportError_NoRetry(t *testing.T) {
	inferenceClient := NewHTTPInferenceClient(&http.Client{})
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       "permanent",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "food-review", "prompt": "hi", "max_tokens": 10, "temperature": 0}),
	}, "ftp://127.0.0.1/v1/completions", map[string]string{})

	select {
	case r := <-retryChannel:
		t.Errorf("permanent transport error was retried: %+v", r)
	case r := <-resultChannel:
		if r.ID != "permanent" {
			t.Errorf("result id = %q, want permanent", r.ID)
		}
		if r.StatusCode != 0 {
			t.Errorf("StatusCode = %d, want 0 when no HTTP response was received", r.StatusCode)
		}
		if r.ErrorCode != asyncapi.ErrCodeInferenceError {
			t.Errorf("ErrorCode = %q, want %q", r.ErrorCode, asyncapi.ErrCodeInferenceError)
		}
		if r.ErrorMessage == "" {
			t.Error("ErrorMessage is empty")
		}
		var resultMap map[string]any
		if err := json.Unmarshal([]byte(r.Payload), &resultMap); err != nil {
			t.Fatalf("unmarshal result payload %q: %v", r.Payload, err)
		}
		if _, hasError := resultMap["error"]; !hasError {
			t.Errorf("result payload has no error field: %s", r.Payload)
		}
	case <-time.After(time.Second):
		t.Errorf("timeout waiting for the result")
	}
}

func TestFatalError_NoRetry(t *testing.T) {
	msgId := "456"
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusBadRequest,
			Body:       io.NopCloser(bytes.NewBufferString(`{"error": "invalid request"}`)),
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx := context.Background()

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       msgId,
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(time.Second * 100).Unix(),
		Payload:  testPayload(map[string]any{"model": "food-review", "prompt": "hi", "max_tokens": 10, "temperature": 0}),
	}, "http://localhost:30800/v1/completions", map[string]string{})

	select {
	case <-retryChannel:
		t.Errorf("Should not retry a fatal error")
	case r := <-resultChannel:
		if r.ID != msgId {
			t.Errorf("Expected result message id to be %s, got %s", msgId, r.ID)
		}
		if r.StatusCode != http.StatusBadRequest {
			t.Errorf("Expected StatusCode %d, got %d", http.StatusBadRequest, r.StatusCode)
		}
	case <-time.After(time.Second):
		t.Errorf("Timeout waiting for result")
	}
}

func TestRateLimitRequest(t *testing.T) {
	msgId := "789"
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Body:       nil,
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx := context.Background()

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)
	deadline := time.Now().Add(time.Second * 100).Unix()

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       msgId,
		Created:  time.Now().Unix(),
		Deadline: deadline,
		Payload:  testPayload(map[string]any{"model": "food-review", "prompt": "hi", "max_tokens": 10, "temperature": 0}),
	}, "http://localhost:30800/v1/completions", map[string]string{})

	select {
	case r := <-retryChannel:
		if r.PublicRequest == nil || r.PublicRequest.ReqID() != msgId {
			t.Errorf("Expected retry message id to be %s, got %v", msgId, r.PublicRequest)
		}
	case <-resultChannel:
		t.Errorf("Should not get result from a 429 response, should retry")
	case <-time.After(time.Second):
		t.Errorf("Timeout waiting for retry")
	}
}

func TestRequestTimeout(t *testing.T) {
	msgId := "timeout-test"
	// Simulate a slow server that blocks longer than the request timeout.
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx := context.Background()

	// Use a very short request timeout to trigger the deadline.
	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, 100*time.Millisecond, nil)
	deadline := time.Now().Add(time.Second * 100).Unix()

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       msgId,
		Created:  time.Now().Unix(),
		Deadline: deadline,
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", map[string]string{})

	select {
	case r := <-resultChannel:
		// The request should fail due to context deadline exceeded (fatal unknown error).
		if r.ID != msgId {
			t.Errorf("Expected result message id to be %s, got %s", msgId, r.ID)
		}
	case <-retryChannel:
		// Context cancellation errors are wrapped as ErrCategoryUnknown (fatal), so no retry.
		t.Errorf("Timed-out request should not be retried")
	case <-time.After(5 * time.Second):
		t.Errorf("Worker did not return within 5s — per-request timeout was not enforced")
	}
}

func TestExpBackoffDuration(t *testing.T) {
	const iterations = 1000

	t.Run("normal backoff grows exponentially", func(t *testing.T) {
		deadline := 300
		for retry := 0; retry < 5; retry++ {
			expectedTemp := math.Min(float64(maxDelaySeconds), float64(baseDelaySeconds)*math.Pow(2, float64(retry)))
			lo := expectedTemp / 2
			hi := expectedTemp

			for i := 0; i < iterations; i++ {
				got := expBackoffDuration(retry, deadline)
				if got < lo || got >= hi {
					t.Errorf("retry=%d: got %f, want [%f, %f)", retry, got, lo, hi)
				}
			}
		}
	})

	t.Run("capped by maxDelaySeconds", func(t *testing.T) {
		deadline := 300
		// retry=10 → baseDelay*2^10 = 2048, far above maxDelaySeconds=60
		for i := 0; i < iterations; i++ {
			got := expBackoffDuration(10, deadline)
			if got < float64(maxDelaySeconds)/2 || got >= float64(maxDelaySeconds) {
				t.Errorf("got %f, want [%f, %f)", got, float64(maxDelaySeconds)/2, float64(maxDelaySeconds))
			}
		}
	})

	t.Run("capped by secondsToDeadline", func(t *testing.T) {
		deadline := 3
		// retry=10 → exponential is huge, but capped to deadline=3
		for i := 0; i < iterations; i++ {
			got := expBackoffDuration(10, deadline)
			if got < float64(deadline)/2 || got >= float64(deadline) {
				t.Errorf("got %f, want [%f, %f)", got, float64(deadline)/2, float64(deadline))
			}
		}
	})

	t.Run("small deadline respected over baseDelay", func(t *testing.T) {
		// secondsToDeadline=1 → cap=1, temp=1, result in [0.5, 1.0)
		for i := 0; i < iterations; i++ {
			got := expBackoffDuration(1, 1)
			if got < 0.5 || got >= 1.0 {
				t.Errorf("got %f, want [0.5, 1.0)", got)
			}
		}
	})

	t.Run("zero deadline returns zero", func(t *testing.T) {
		got := expBackoffDuration(1, 0)
		if got != 0 {
			t.Errorf("got %f, want 0", got)
		}
	})

	t.Run("negative deadline returns zero", func(t *testing.T) {
		got := expBackoffDuration(1, -5)
		if got != 0 {
			t.Errorf("got %f, want 0", got)
		}
	})
}

func TestRetryMessage_deadlineExact(t *testing.T) {
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	now := time.Now().Unix()
	msg := newEmb(asyncapi.RequestMessage{
		ID:       "exact-deadline",
		Created:  now,
		Deadline: now, // same second → no time left to retry
	}, "", nil)
	retryMessage(context.Background(), msg, retryChannel, resultChannel, 0, asyncapi.InferenceResponse{})
	if len(retryChannel) > 0 {
		t.Errorf("secondsToDeadline==0 should not produce a retry")
	}
	if len(resultChannel) != 1 {
		t.Errorf("expected deadline-exceeded result")
		return
	}
	result := <-resultChannel
	var resultMap map[string]any
	json.Unmarshal([]byte(result.Payload), &resultMap) // nolint:errcheck
	if resultMap["error"] != "deadline exceeded" {
		t.Errorf("expected 'deadline exceeded', got: %s", resultMap["error"])
	}
}

func TestRetryMessage_retryAfterHonored(t *testing.T) {
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	msg := newEmb(asyncapi.RequestMessage{
		ID:       "retry-after-test",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(100 * time.Second).Unix(),
	}, "", nil)

	// Server says wait 30s; expBackoff for retry 1 jitters in [2,4), and the
	// hint fits half the 100s deadline, so it wins — jittered up by <25% to
	// spread messages rejected by the same event.
	retryMessage(context.Background(), msg, retryChannel, resultChannel, 30*time.Second, asyncapi.InferenceResponse{})
	if len(retryChannel) != 1 {
		t.Fatalf("expected one message in retry channel, got %d", len(retryChannel))
	}
	retryMsg := <-retryChannel
	if retryMsg.BackoffDurationSeconds < 30 || retryMsg.BackoffDurationSeconds >= 37.5 {
		t.Errorf("expected backoff in [30, 37.5) (jittered Retry-After), got %f", retryMsg.BackoffDurationSeconds)
	}
}

func TestRetryMessage_retryAfterIgnoredWhenSmaller(t *testing.T) {
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	msg := newEmbR(asyncapi.InternalRouting{RetryCount: 5}, asyncapi.RequestMessage{
		ID:       "retry-after-small",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(100 * time.Second).Unix(),
	}, "", nil)

	// Server says wait 1s, but expBackoff at retry 5 is much larger.
	// expBackoff should win.
	retryMessage(context.Background(), msg, retryChannel, resultChannel, 1*time.Second, asyncapi.InferenceResponse{})
	if len(retryChannel) != 1 {
		t.Fatalf("expected one message in retry channel, got %d", len(retryChannel))
	}
	retryMsg := <-retryChannel
	if retryMsg.BackoffDurationSeconds <= 1.0 {
		t.Errorf("expected backoff > 1s (expBackoff should dominate), got %f", retryMsg.BackoffDurationSeconds)
	}
}

func TestRetryMessage_retryAfterOversizedClampedNotTerminal(t *testing.T) {
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	msg := newEmb(asyncapi.RequestMessage{
		ID:       "retry-after-exceeds-deadline",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(5 * time.Second).Unix(),
	}, "", nil)

	// Server says wait 30s, but the deadline is only 5s away. The hint is
	// clamped rather than terminal: the server's estimate alone must not
	// burn a message's remaining retry budget (it may be wrong, and the
	// retry costs nothing durable). Clamped to half the deadline (2.5s),
	// jittered to [2.5, 3.125), floored by the backoff sample [2, 4).
	retryMessage(context.Background(), msg, retryChannel, resultChannel, 30*time.Second, asyncapi.InferenceResponse{})
	if len(resultChannel) > 0 {
		t.Fatalf("message terminated early; want a scheduled retry")
	}
	if len(retryChannel) != 1 {
		t.Fatalf("expected one message in retry channel, got %d", len(retryChannel))
	}
	retryMsg := <-retryChannel
	if retryMsg.BackoffDurationSeconds < 2.5 || retryMsg.BackoffDurationSeconds >= 5 {
		t.Errorf("backoff = %f, want clamped value in [2.5, 5)", retryMsg.BackoffDurationSeconds)
	}
}

func TestRetryMessage_retryAfterClampedToHalfDeadline(t *testing.T) {
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	msg := newEmb(asyncapi.RequestMessage{
		ID:       "retry-after-clamped",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(40 * time.Second).Unix(),
	}, "", nil)

	// Server says wait 300s with 40s to the deadline. The hint is clamped to
	// half the remaining deadline (20s) and jittered to [20, 25) — the
	// message waits as long as its budget allows instead of retrying against
	// a saturated gateway on the backoff floor ([2, 4) at retry 1).
	retryMessage(context.Background(), msg, retryChannel, resultChannel, 300*time.Second, asyncapi.InferenceResponse{})
	if len(retryChannel) != 1 {
		t.Fatalf("expected one message in retry channel, got %d", len(retryChannel))
	}
	retryMsg := <-retryChannel
	if retryMsg.BackoffDurationSeconds < 20 || retryMsg.BackoffDurationSeconds >= 25 {
		t.Errorf("backoff = %f, want clamped value in [20, 25)", retryMsg.BackoffDurationSeconds)
	}
}

func TestRetryMessage_deadlineExhaustedPreservesHTTPResponse(t *testing.T) {
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	msg := newEmb(asyncapi.RequestMessage{
		ID:       "retry-exhausted-http",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(-1 * time.Second).Unix(),
	}, "", nil)

	lastBody := []byte(`{"error":"too many requests"}`)
	retryMessage(context.Background(), msg, retryChannel, resultChannel, 0, asyncapi.InferenceResponse{StatusCode: 429, Body: lastBody})
	if len(retryChannel) > 0 {
		t.Errorf("should not retry past deadline")
	}
	if len(resultChannel) != 1 {
		t.Fatalf("expected one result, got %d", len(resultChannel))
	}
	result := <-resultChannel
	if result.StatusCode != 429 {
		t.Errorf("StatusCode = %d, want 429", result.StatusCode)
	}
	if result.Payload != string(lastBody) {
		t.Errorf("Payload = %q, want %q", result.Payload, string(lastBody))
	}
	if result.ErrorCode != "" {
		t.Errorf("ErrorCode should be empty for HTTP error result, got %q", result.ErrorCode)
	}
}

func TestRateLimitRequest_WithRetryAfterHeader(t *testing.T) {
	msgId := "429-with-header"
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		header := make(http.Header)
		header.Set("Retry-After", "25")
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Body:       nil,
			Header:     header,
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx := context.Background()

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)
	deadline := time.Now().Add(time.Second * 100).Unix()

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       msgId,
		Created:  time.Now().Unix(),
		Deadline: deadline,
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", map[string]string{})

	select {
	case r := <-retryChannel:
		if r.PublicRequest == nil || r.PublicRequest.ReqID() != msgId {
			t.Errorf("expected retry message id %s, got %v", msgId, r.PublicRequest)
		}
		if r.BackoffDurationSeconds < 25 {
			t.Errorf("expected backoff >= 25s (Retry-After header), got %f", r.BackoffDurationSeconds)
		}
	case <-resultChannel:
		t.Errorf("should not get result from a 429 response, should retry")
	case <-time.After(time.Second):
		t.Errorf("timeout waiting for retry")
	}
}

func TestValidateAndMarshal_cancelledCtxDoesNotBlock(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// Unbuffered channel: without the select guard this would block forever.
	resultChannel := make(chan asyncapi.ResultMessage)

	emb := newEmb(asyncapi.RequestMessage{
		ID:       "cancel-test",
		Created:  time.Now().Unix(),
		Deadline: 0, // invalid deadline → error path
	}, "", nil)

	done := make(chan struct{})
	go func() {
		validateAndMarshal(ctx, resultChannel, emb, nil)
		close(done)
	}()

	select {
	case <-done:
		// Function returned without blocking — test passes.
	case <-time.After(2 * time.Second):
		t.Fatal("validateAndMarshal blocked on cancelled ctx with full/unbuffered channel")
	}
}

func TestRetryMessage_cancelledCtxDoesNotBlock(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// Unbuffered channels: sends would block without the select guard.
	retryChannel := make(chan pipeline.RetryMessage)
	resultChannel := make(chan asyncapi.ResultMessage)

	msg := newEmb(asyncapi.RequestMessage{
		ID:       "cancel-retry-test",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(10 * time.Second).Unix(),
	}, "", nil)

	done := make(chan struct{})
	go func() {
		retryMessage(ctx, msg, retryChannel, resultChannel, 0, asyncapi.InferenceResponse{})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("retryMessage blocked on cancelled ctx with unbuffered channels")
	}
}

func TestWorker_cancelledCtxExitsPromptly(t *testing.T) {
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       nil,
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)

	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	// Unbuffered result channel: the worker must not block trying to send.
	retryChannel := make(chan pipeline.RetryMessage)
	resultChannel := make(chan asyncapi.ResultMessage)

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() {
		Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)
		close(done)
	}()

	deadline := time.Now().Add(100 * time.Second).Unix()
	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       "worker-cancel-test",
		Created:  time.Now().Unix(),
		Deadline: deadline,
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", map[string]string{})

	// Give the worker a moment to pick up the message and attempt the send,
	// then cancel so it must exit via the ctx.Done() branch.
	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Worker goroutine did not exit after context cancellation")
	}
}

func TestClientError_NoRetry(t *testing.T) {
	msgId := "101112"
	errorBody := `{"error": "invalid request"}`
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusBadRequest,
			Body:       io.NopCloser(bytes.NewBufferString(errorBody)),
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx := context.Background()

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)
	deadline := time.Now().Add(time.Second * 100).Unix()

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       msgId,
		Created:  time.Now().Unix(),
		Deadline: deadline,
		Payload:  testPayload(map[string]any{"model": "food-review", "prompt": "hi", "max_tokens": 10, "temperature": 0}),
	}, "http://localhost:30800/v1/completions", map[string]string{})

	select {
	case <-retryChannel:
		t.Errorf("Should not retry a 4xx client error")
	case r := <-resultChannel:
		if r.ID != msgId {
			t.Errorf("Expected result message id to be %s, got %s", msgId, r.ID)
		}
		if r.StatusCode != http.StatusBadRequest {
			t.Errorf("Expected StatusCode 400, got %d", r.StatusCode)
		}
		if r.Payload != errorBody {
			t.Errorf("Expected payload to be response body %q, got %q", errorBody, r.Payload)
		}
		if r.ErrorCode != "" {
			t.Errorf("Expected empty ErrorCode for HTTP error, got %q", r.ErrorCode)
		}
	case <-time.After(time.Second):
		t.Errorf("Timeout waiting for result")
	}
}

func TestWorker_RetriesOnShutdown(t *testing.T) {
	msgId := "shutdown-retry"
	reqStarted := make(chan struct{})
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		close(reqStarted)
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)

	ctx, cancel := context.WithCancel(context.Background())

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       msgId,
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(5 * time.Minute).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", map[string]string{})

	<-reqStarted
	cancel()

	select {
	case msg := <-retryChannel:
		if msg.PublicRequest.ReqID() != msgId {
			t.Errorf("Expected retry message id %s, got %s", msgId, msg.PublicRequest.ReqID())
		}
	case r := <-resultChannel:
		t.Errorf("Expected retry, got fatal result: %s", r.Payload)
	case <-time.After(5 * time.Second):
		t.Errorf("Worker did not retry within 5s after shutdown")
	}
}

func TestWorker_DrainsBufferedMessagesOnShutdown(t *testing.T) {
	tests := []struct {
		name        string
		concurrency int
		messages    int
	}{
		{"single worker with buffered messages", 1, 3},
		{"multiple workers fewer than messages", 2, 5},
		{"multiple workers more than messages", 4, 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inFlightCount := min(tt.concurrency, tt.messages)
			reqStarted := make(chan struct{}, inFlightCount)
			httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
				select {
				case reqStarted <- struct{}{}:
				default:
				}
				<-req.Context().Done()
				return nil, req.Context().Err()
			})
			inferenceClient := NewHTTPInferenceClient(httpclient)
			requestChannel := make(chan pipeline.EmbelishedRequestMessage, tt.messages)
			retryChannel := make(chan pipeline.RetryMessage)
			resultChannel := make(chan asyncapi.ResultMessage, tt.messages)

			consumeCtx, consumeCancel := context.WithCancel(context.Background())
			requestCtx, requestCancel := context.WithCancel(context.Background())

			got := make(map[string]bool)
			var retryWg sync.WaitGroup
			retryWg.Add(1)
			go func() {
				defer retryWg.Done()
				for msg := range retryChannel {
					got[msg.PublicRequest.ReqID()] = true
				}
			}()

			var wg sync.WaitGroup
			for w := 0; w < tt.concurrency; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					Worker(consumeCtx, requestCtx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)
				}()
			}

			ids := make([]string, tt.messages)
			for i := range tt.messages {
				ids[i] = fmt.Sprintf("drain-%d", i)
				requestChannel <- newEmb(asyncapi.RequestMessage{
					ID:       ids[i],
					Created:  time.Now().Unix(),
					Deadline: time.Now().Add(5 * time.Minute).Unix(),
					Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
				}, "http://localhost:30800/v1/completions", map[string]string{})
			}

			for range inFlightCount {
				<-reqStarted
			}
			consumeCancel()
			requestCancel()

			done := make(chan struct{})
			go func() { wg.Wait(); close(done) }()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("Workers did not exit within 5s")
			}

			close(retryChannel)
			retryWg.Wait()

			for _, id := range ids {
				if !got[id] {
					t.Errorf("message %s was not re-queued on shutdown", id)
				}
			}
		})
	}
}

func counterValue(cv *prometheus.CounterVec, queueID, queueName string) float64 {
	c, err := cv.GetMetricWithLabelValues(queueID, queueName, "test-pool")
	if err != nil {
		return 0
	}
	return testutil.ToFloat64(c)
}

func histogramSampleCount(hv *prometheus.HistogramVec, queueID, queueName string) uint64 {
	obs, err := hv.GetMetricWithLabelValues(queueID, queueName, "test-pool")
	if err != nil {
		return 0
	}
	m := &dto.Metric{}
	if err := obs.(prometheus.Metric).Write(m); err != nil {
		return 0
	}
	return m.GetHistogram().GetSampleCount()
}

func gaugeValue(gv *prometheus.GaugeVec, queueID, queueName string) float64 {
	g, err := gv.GetMetricWithLabelValues(queueID, queueName, "test-pool")
	if err != nil {
		return 0
	}
	return testutil.ToFloat64(g)
}

// waitForGauge polls a gauge until it reaches want or the timeout elapses,
// avoiding a race against the worker's deferred decrement.
func waitForGauge(t *testing.T, gv *prometheus.GaugeVec, queueID, queueName string, want float64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		got := gaugeValue(gv, queueID, queueName)
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("gauge for (%s,%s) = %f, want %f", queueID, queueName, got, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestMetrics_QueueDepthAndInflightBalance verifies the worker's gauge
// bookkeeping: every message read decrements async_queue_depth (the merge
// policy is responsible for the increment, simulated here), and
// async_inflight_requests is bracketed around handling so it returns to zero on
// every exit path (success, retry, and shutdown drain).
func TestMetrics_QueueDepthAndInflightBalance(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
		netErr     bool
		drain      bool // cancel consumeCtx before the worker reads, exercising the drain path
	}{
		{name: "success decrements depth and clears inflight", statusCode: http.StatusOK},
		{name: "retry decrements depth and clears inflight", statusCode: http.StatusTooManyRequests},
		{name: "fatal error decrements depth and clears inflight", netErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			queueID := "depth-" + tt.name
			queueName := queueID

			httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
				if tt.netErr {
					return nil, fmt.Errorf("connection refused")
				}
				return &http.Response{StatusCode: tt.statusCode, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
			})
			inferenceClient := NewHTTPInferenceClient(httpclient)
			requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
			retryChannel := make(chan pipeline.RetryMessage, 1)
			resultChannel := make(chan asyncapi.ResultMessage, 1)
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)

			go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

			// Simulate the merge policy's increment for one buffered request.
			metrics.IncQueueDepth(queueID, queueName, "test-pool")
			if got := gaugeValue(metrics.QueueDepth, queueID, queueName); got != 1 {
				t.Fatalf("queue depth before processing = %f, want 1", got)
			}

			requestChannel <- newEmbR(asyncapi.InternalRouting{
				QueueID:          queueID,
				RequestQueueName: queueName,
			}, asyncapi.RequestMessage{
				ID:       "depth-msg",
				Created:  time.Now().Unix(),
				Deadline: time.Now().Add(100 * time.Second).Unix(),
				Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
			}, "http://localhost:30800/v1/completions", nil)

			// Wait for the terminal outcome so handling has completed.
			select {
			case <-resultChannel:
			case <-retryChannel:
			case <-time.After(2 * time.Second):
				t.Fatal("timeout waiting for worker to process message")
			}

			// Depth must return to 0 (decremented on read) and inflight to 0
			// (deferred decrement on every exit path).
			waitForGauge(t, metrics.QueueDepth, queueID, queueName, 0)
			waitForGauge(t, metrics.InflightRequests, queueID, queueName, 0)
		})
	}
}

// TestMetrics_QueueDepthDecrementsOnDrain verifies the worker's drain path
// (consumeCtx cancelled) also decrements async_queue_depth for each buffered
// message it re-enqueues, and never marks them inflight.
func TestMetrics_QueueDepthDecrementsOnDrain(t *testing.T) {
	queueID := "depth-drain-qid"
	queueName := "depth-drain-queue"

	// A blocking client: any message that reaches the normal (in-flight) path
	// stays there until requestCtx is cancelled, at which point it re-enqueues.
	// Combined with cancelling consumeCtx, every message ends up on the retry
	// channel regardless of which path the worker's select happens to take.
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)

	const n = 3
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, n)
	retryChannel := make(chan pipeline.RetryMessage, n)
	resultChannel := make(chan asyncapi.ResultMessage, n)

	consumeCtx, consumeCancel := context.WithCancel(context.Background())
	requestCtx, requestCancel := context.WithCancel(context.Background())

	// Buffer n messages and account for them as the merge policy would, then
	// cancel both contexts so the worker drains/re-enqueues every message.
	for i := 0; i < n; i++ {
		metrics.IncQueueDepth(queueID, queueName, "test-pool")
		requestChannel <- newEmbR(asyncapi.InternalRouting{
			QueueID:          queueID,
			RequestQueueName: queueName,
		}, asyncapi.RequestMessage{
			ID:       fmt.Sprintf("drain-depth-%d", i),
			Created:  time.Now().Unix(),
			Deadline: time.Now().Add(5 * time.Minute).Unix(),
			Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
		}, "http://localhost:30800/v1/completions", nil)
	}
	consumeCancel()
	requestCancel()

	done := make(chan struct{})
	go func() {
		Worker(consumeCtx, requestCtx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)
		close(done)
	}()

	for i := 0; i < n; i++ {
		select {
		case <-retryChannel:
		case <-time.After(2 * time.Second):
			t.Fatalf("timeout waiting for re-enqueued message %d", i)
		}
	}

	// Depth must drain to 0 on both the normal and drain read paths, and
	// inflight must settle back to 0 (the decrement is deferred until after the
	// re-enqueue send, so poll rather than read once).
	waitForGauge(t, metrics.QueueDepth, queueID, queueName, 0)
	waitForGauge(t, metrics.InflightRequests, queueID, queueName, 0)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not exit after drain")
	}
}

func TestMetrics_SuccessfulRequest(t *testing.T) {
	queueID := "metrics-success-qid"
	queueName := "metrics-success-queue"

	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(bytes.NewReader(nil)),
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	emb := newEmbR(asyncapi.InternalRouting{
		QueueID:          queueID,
		RequestQueueName: queueName,
	}, asyncapi.RequestMessage{
		ID:       "m-success",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)
	// Stamp ingestion time so the worker records queue residence time, mirroring
	// what the broker producers do when a message enters the in-process buffer.
	emb.IngestionTime = time.Now()
	requestChannel <- emb

	select {
	case <-resultChannel:
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}

	if got := counterValue(metrics.AsyncReqs, queueID, queueName); got < 1 {
		t.Errorf("AsyncReqs(%s,%s) = %f, want >= 1", queueID, queueName, got)
	}
	if got := counterValue(metrics.SuccessfulReqs, queueID, queueName); got < 1 {
		t.Errorf("SuccessfulReqs(%s,%s) = %f, want >= 1", queueID, queueName, got)
	}
	if got := histogramSampleCount(metrics.InferenceLatencyTime, queueID, queueName); got < 1 {
		t.Errorf("InferenceLatencyTime(%s,%s) sample count = %d, want >= 1", queueID, queueName, got)
	}
	if got := histogramSampleCount(metrics.QueueResidenceTime, queueID, queueName); got < 1 {
		t.Errorf("QueueResidenceTime(%s,%s) sample count = %d, want >= 1", queueID, queueName, got)
	}
	if got := counterValue(metrics.FailedReqs, queueID, queueName); got != 0 {
		t.Errorf("FailedReqs(%s,%s) = %f, want 0", queueID, queueName, got)
	}
	if got := counterValue(metrics.SheddedRequests, queueID, queueName); got != 0 {
		t.Errorf("SheddedRequests(%s,%s) = %f, want 0", queueID, queueName, got)
	}
}

func TestMetrics_SuccessfulRequestRecordsTokens(t *testing.T) {
	queueID := "tokens-success-qid"
	queueName := "tokens-success-queue"
	metrics.Tokens.Reset()

	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(bytes.NewBufferString(`{"usage":{"prompt_tokens":25,"completion_tokens":13}}`)),
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmbR(asyncapi.InternalRouting{
		QueueID:          queueID,
		RequestQueueName: queueName,
	}, asyncapi.RequestMessage{
		ID:       "m-tokens",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-resultChannel:
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}

	if got := testutil.ToFloat64(metrics.Tokens.WithLabelValues(queueID, queueName, "test-pool", "input")); got != 25 {
		t.Errorf("input tokens = %v, want 25", got)
	}
	if got := testutil.ToFloat64(metrics.Tokens.WithLabelValues(queueID, queueName, "test-pool", "output")); got != 13 {
		t.Errorf("output tokens = %v, want 13", got)
	}
}

func TestMetrics_PromptOnlyUsageRegistersBothDirections(t *testing.T) {
	queueID := "tokens-prompt-qid"
	queueName := "tokens-prompt-queue"
	metrics.Tokens.Reset()

	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(bytes.NewBufferString(`{"usage":{"prompt_tokens":7}}`)),
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmbR(asyncapi.InternalRouting{
		QueueID:          queueID,
		RequestQueueName: queueName,
	}, asyncapi.RequestMessage{
		ID:       "m-prompt",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-resultChannel:
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}

	if got := testutil.ToFloat64(metrics.Tokens.WithLabelValues(queueID, queueName, "test-pool", "input")); got != 7 {
		t.Errorf("input tokens = %v, want 7", got)
	}
	if got := testutil.ToFloat64(metrics.Tokens.WithLabelValues(queueID, queueName, "test-pool", "output")); got != 0 {
		t.Errorf("output tokens = %v, want 0 (series must be registered)", got)
	}
}

func TestMetrics_NoUsageRecordsNoTokens(t *testing.T) {
	queueID := "tokens-nousage-qid"
	queueName := "tokens-nousage-queue"
	metrics.Tokens.Reset()

	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(bytes.NewBufferString(`{"choices":[{"text":"hi"}]}`)),
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmbR(asyncapi.InternalRouting{
		QueueID:          queueID,
		RequestQueueName: queueName,
	}, asyncapi.RequestMessage{
		ID:       "m-nousage",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-resultChannel:
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}

	if got := testutil.CollectAndCount(metrics.Tokens, "llm_d_async_async_tokens_total"); got != 0 {
		t.Errorf("tokens series count = %d, want 0 (usage absent)", got)
	}
}

func TestMetrics_NonOpenAIEndpointNotTokenized(t *testing.T) {
	queueID := "tokens-otherurl-qid"
	queueName := "tokens-otherurl-queue"
	metrics.Tokens.Reset()

	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(bytes.NewBufferString(`{"usage":{"prompt_tokens":25,"completion_tokens":13}}`)),
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmbR(asyncapi.InternalRouting{
		QueueID:          queueID,
		RequestQueueName: queueName,
	}, asyncapi.RequestMessage{
		ID:       "m-otherurl",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/embeddings", nil)

	select {
	case <-resultChannel:
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}

	if got := testutil.CollectAndCount(metrics.Tokens, "llm_d_async_async_tokens_total"); got != 0 {
		t.Errorf("tokens series count = %d, want 0 (non-OpenAI endpoint)", got)
	}
}

func TestMetrics_RedirectNotTokenized(t *testing.T) {
	queueID := "tokens-3xx-qid"
	queueName := "tokens-3xx-queue"
	metrics.Tokens.Reset()

	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusFound,
			Body:       io.NopCloser(bytes.NewBufferString(`{"usage":{"prompt_tokens":25,"completion_tokens":13}}`)),
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmbR(asyncapi.InternalRouting{
		QueueID:          queueID,
		RequestQueueName: queueName,
	}, asyncapi.RequestMessage{
		ID:       "m-3xx",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-resultChannel:
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}

	if got := testutil.CollectAndCount(metrics.Tokens, "llm_d_async_async_tokens_total"); got != 0 {
		t.Errorf("tokens series count = %d, want 0 (3xx not tokenized)", got)
	}
}

func TestMetrics_RateLimited(t *testing.T) {
	queueID := "metrics-shedded-qid"
	queueName := "metrics-shedded-queue"

	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Body:       io.NopCloser(bytes.NewReader(nil)),
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmbR(asyncapi.InternalRouting{
		QueueID:          queueID,
		RequestQueueName: queueName,
	}, asyncapi.RequestMessage{
		ID:       "m-shedded",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-retryChannel:
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}

	if got := counterValue(metrics.SheddedRequests, queueID, queueName); got < 1 {
		t.Errorf("SheddedRequests(%s,%s) = %f, want >= 1", queueID, queueName, got)
	}
	if got := counterValue(metrics.Retries, queueID, queueName); got < 1 {
		t.Errorf("Retries(%s,%s) = %f, want >= 1", queueID, queueName, got)
	}
}

func TestMetrics_FatalError(t *testing.T) {
	queueID := "metrics-fatal-qid"
	queueName := "metrics-fatal-queue"

	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusBadRequest,
			Body:       io.NopCloser(bytes.NewBufferString(`{"error": "invalid request"}`)),
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmbR(asyncapi.InternalRouting{
		QueueID:          queueID,
		RequestQueueName: queueName,
	}, asyncapi.RequestMessage{
		ID:       "m-fatal",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-resultChannel:
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}

	if got := counterValue(metrics.FailedReqs, queueID, queueName); got < 1 {
		t.Errorf("FailedReqs(%s,%s) = %f, want >= 1", queueID, queueName, got)
	}
	if got := counterValue(metrics.SuccessfulReqs, queueID, queueName); got != 0 {
		t.Errorf("SuccessfulReqs(%s,%s) = %f, want 0", queueID, queueName, got)
	}
}

func TestMetrics_DeadlineExceeded(t *testing.T) {
	queueID := "metrics-deadline-qid"
	queueName := "metrics-deadline-queue"

	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmbR(asyncapi.InternalRouting{
		QueueID:          queueID,
		RequestQueueName: queueName,
	}, asyncapi.RequestMessage{
		ID:       "m-deadline",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(-10 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-resultChannel:
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}

	if got := counterValue(metrics.ExceededDeadlineReqs, queueID, queueName); got < 1 {
		t.Errorf("ExceededDeadlineReqs(%s,%s) = %f, want >= 1", queueID, queueName, got)
	}
}

func TestMetrics_LabelsIsolated(t *testing.T) {
	queueA := "metrics-iso-a"
	queueB := "metrics-iso-b"

	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	go Worker(ctx, ctx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	deadline := time.Now().Add(100 * time.Second).Unix()

	requestChannel <- newEmbR(asyncapi.InternalRouting{
		QueueID: queueA, RequestQueueName: queueA,
	}, asyncapi.RequestMessage{
		ID: "iso-a", Created: time.Now().Unix(), Deadline: deadline,
		Payload: testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-resultChannel:
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for message A")
	}

	requestChannel <- newEmbR(asyncapi.InternalRouting{
		QueueID: queueB, RequestQueueName: queueB,
	}, asyncapi.RequestMessage{
		ID: "iso-b", Created: time.Now().Unix(), Deadline: deadline,
		Payload: testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-resultChannel:
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for message B")
	}

	aCount := counterValue(metrics.SuccessfulReqs, queueA, queueA)
	bCount := counterValue(metrics.SuccessfulReqs, queueB, queueB)
	if aCount < 1 {
		t.Errorf("SuccessfulReqs for queue A = %f, want >= 1", aCount)
	}
	if bCount < 1 {
		t.Errorf("SuccessfulReqs for queue B = %f, want >= 1", bCount)
	}
}

// --- OTel span verification tests ---

func setupTestTracer(t *testing.T) *tracetest.InMemoryExporter {
	t.Helper()
	previousProvider := otel.GetTracerProvider()
	previousPropagator := otel.GetTextMapPropagator()
	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
		otel.SetTracerProvider(previousProvider)
		otel.SetTextMapPropagator(previousPropagator)
	})
	return exporter
}

func findSpan(spans tracetest.SpanStubs, name string) *tracetest.SpanStub {
	for i := range spans {
		if spans[i].Name == name {
			return &spans[i]
		}
	}
	return nil
}

func assertSpanAttributes(t *testing.T, s *tracetest.SpanStub, expected ...attribute.KeyValue) {
	t.Helper()
	for _, want := range expected {
		found := false
		for _, got := range s.Attributes {
			if got.Key == want.Key {
				found = true
				if got.Value.Type() != want.Value.Type() || got.Value.String() != want.Value.String() {
					t.Errorf("span %q attribute %q = %v (%v), want %v (%v)", s.Name, want.Key, got.Value, got.Value.Type(), want.Value, want.Value.Type())
				}
				break
			}
		}
		if !found {
			t.Errorf("span %q missing attribute %q", s.Name, want.Key)
		}
	}
}

func assertNoSpanAttributes(t *testing.T, s *tracetest.SpanStub, keys ...string) {
	t.Helper()
	for _, attr := range s.Attributes {
		for _, key := range keys {
			if string(attr.Key) == key {
				t.Errorf("span %q unexpectedly has attribute %q = %v", s.Name, key, attr.Value)
			}
		}
	}
}

func getSpansEventually(t *testing.T, exporter *tracetest.InMemoryExporter, expectedCount int) tracetest.SpanStubs {
	t.Helper()
	for i := 0; i < 100; i++ {
		spans := exporter.GetSpans()
		if len(spans) >= expectedCount {
			return spans
		}
		time.Sleep(10 * time.Millisecond)
	}
	return exporter.GetSpans()
}

func TestWorker_SpanOnSuccess(t *testing.T) {
	exporter := setupTestTracer(t)
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID: "span-success", Created: time.Now().Unix(), Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
		Metadata: map[string]string{"model": "metadata-model"},
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-resultChannel:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for result")
	}

	spans := getSpansEventually(t, exporter, 1)
	s := findSpan(spans, "process-request")
	if s == nil {
		t.Fatal("expected 'process-request' span")
	}
	assertSpanAttributes(t, s,
		attribute.String("gen_ai.request.id", "span-success"),
		attribute.String("request.id", "span-success"),
		attribute.String("gen_ai.request.model", "test"),
		attribute.Int("llm_d.async.retry_count", 0),
		attribute.Int("retry.count", 0),
	)
	assertNoSpanAttributes(t, s,
		"llm_d.async.queue.id", "queue.id", "llm_d.async.queue.name", "queue.name",
		"llm_d.async.error.category", "error.category",
	)
	if s.Status.Code == codes.Error {
		t.Error("expected non-error status on success span")
	}
}

func TestWorker_SpanOmitsUnavailableModel(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload json.RawMessage
	}{
		{name: "missing", payload: testPayload(map[string]any{"prompt": "hi"})},
		{name: "empty", payload: testPayload(map[string]any{"model": ""})},
		{name: "non-string", payload: testPayload(map[string]any{"model": 42})},
		{name: "null", payload: testPayload(map[string]any{"model": nil})},
		{name: "nil-payload"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exporter := setupTestTracer(t)
			httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
			})
			inferenceClient := NewHTTPInferenceClient(httpclient)
			requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
			retryChannel := make(chan pipeline.RetryMessage, 1)
			resultChannel := make(chan asyncapi.ResultMessage, 1)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

			requestChannel <- newEmb(asyncapi.RequestMessage{
				ID: "span-model", Created: time.Now().Unix(), Deadline: time.Now().Add(100 * time.Second).Unix(),
				Payload: tc.payload,
			}, "http://localhost:30800/v1/completions", nil)

			select {
			case result := <-resultChannel:
				if result.StatusCode != http.StatusOK {
					t.Fatalf("result status = %d, want %d", result.StatusCode, http.StatusOK)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("timeout waiting for result")
			}

			spans := getSpansEventually(t, exporter, 1)
			s := findSpan(spans, "process-request")
			if s == nil {
				t.Fatal("expected 'process-request' span")
			}
			assertNoSpanAttributes(t, s, "gen_ai.request.model")
			if s.Status.Code == codes.Error {
				t.Error("expected non-error status when model is unavailable")
			}
		})
	}
}

func TestWorker_SpanOnFatalError(t *testing.T) {
	exporter := setupTestTracer(t)
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusBadRequest,
			Body:       io.NopCloser(bytes.NewBufferString(`{"error": "invalid request"}`)),
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID: "span-fatal", Created: time.Now().Unix(), Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload: testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-resultChannel:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for result")
	}

	spans := getSpansEventually(t, exporter, 1)
	s := findSpan(spans, "process-request")
	if s == nil {
		t.Fatal("expected 'process-request' span")
	}
	if s.Status.Code != codes.Error {
		t.Error("expected error status on fatal error span")
	}
	assertSpanAttributes(t, s,
		attribute.String("llm_d.async.error.category", "INVALID_REQ"),
		attribute.String("error.category", "INVALID_REQ"),
	)
	if len(s.Events) == 0 {
		t.Error("expected recorded error event on span")
	}
}

func TestWorker_SpanOnRetryableError(t *testing.T) {
	exporter := setupTestTracer(t)
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusTooManyRequests, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID: "span-429", Created: time.Now().Unix(), Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload: testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-retryChannel:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for retry")
	}

	spans := getSpansEventually(t, exporter, 1)
	s := findSpan(spans, "process-request")
	if s == nil {
		t.Fatal("expected 'process-request' span")
	}
	assertSpanAttributes(t, s,
		attribute.String("llm_d.async.error.category", "RATE_LIMIT"),
		attribute.String("error.category", "RATE_LIMIT"),
	)
	if s.Status.Code == codes.Error {
		t.Error("retryable error should not set span error status")
	}
}

func TestWorker_SpanOnServerError(t *testing.T) {
	exporter := setupTestTracer(t)
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusInternalServerError, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID: "span-500", Created: time.Now().Unix(), Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload: testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-retryChannel:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for retry")
	}

	spans := getSpansEventually(t, exporter, 1)
	s := findSpan(spans, "process-request")
	if s == nil {
		t.Fatal("expected 'process-request' span")
	}
	assertSpanAttributes(t, s,
		attribute.String("llm_d.async.error.category", "SERVER_ERROR"),
		attribute.String("error.category", "SERVER_ERROR"),
	)
}

func TestWorker_TraceContextExtraction(t *testing.T) {
	exporter := setupTestTracer(t)
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Create a parent span and inject its context into metadata
	parentCtx, parentSpan := otel.Tracer("test").Start(ctx, "parent-operation")
	parentTraceID := parentSpan.SpanContext().TraceID()
	parentSpanID := parentSpan.SpanContext().SpanID()
	metadata := make(map[string]string)
	otel.GetTextMapPropagator().Inject(parentCtx, propagation.MapCarrier(metadata))
	parentSpan.End()

	go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID: "span-ctx", Created: time.Now().Unix(), Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
		Metadata: metadata,
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-resultChannel:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for result")
	}

	spans := getSpansEventually(t, exporter, 2)
	s := findSpan(spans, "process-request")
	if s == nil {
		t.Fatal("expected 'process-request' span")
	}
	if s.SpanContext.TraceID() != parentTraceID {
		t.Errorf("expected process-request span to share parent trace ID %s, got %s",
			parentTraceID, s.SpanContext.TraceID())
	}
	if s.Parent.SpanID() != parentSpanID {
		t.Errorf("expected process-request parent span ID %s, got %s", parentSpanID, s.Parent.SpanID())
	}
}

func TestWorker_SpanOnShutdownReenqueue(t *testing.T) {
	exporter := setupTestTracer(t)
	reqStarted := make(chan struct{})
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		close(reqStarted)
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID: "span-shutdown", Created: time.Now().Unix(), Deadline: time.Now().Add(5 * time.Minute).Unix(),
		Payload: testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)

	<-reqStarted
	cancel()

	select {
	case <-retryChannel:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for retry")
	}

	spans := getSpansEventually(t, exporter, 2)
	processSpan := findSpan(spans, "process-request")
	if processSpan == nil {
		t.Fatal("expected 'process-request' span")
	}
	reenqueueSpan := findSpan(spans, "re-enqueue")
	if reenqueueSpan == nil {
		t.Fatal("expected 're-enqueue' span")
	}
	if len(reenqueueSpan.Links) == 0 {
		t.Error("expected re-enqueue span to have a link to process-request span")
	} else {
		linked := false
		for _, link := range reenqueueSpan.Links {
			if link.SpanContext.SpanID() == processSpan.SpanContext.SpanID() {
				linked = true
				break
			}
		}
		if !linked {
			t.Error("re-enqueue span link does not reference process-request span")
		}
	}
	assertSpanAttributes(t, reenqueueSpan,
		attribute.String("gen_ai.request.id", "span-shutdown"),
		attribute.String("request.id", "span-shutdown"),
	)
	if reenqueueSpan.Parent.IsValid() || reenqueueSpan.SpanContext.TraceID() == processSpan.SpanContext.TraceID() {
		t.Error("expected re-enqueue span to start a separate trace without a parent")
	}
}

func TestWorker_SpanIncludesQueueName(t *testing.T) {
	exporter := setupTestTracer(t)
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmbR(
		asyncapi.InternalRouting{QueueID: "my-test-qid", RequestQueueName: "my-test-queue", RetryCount: 3},
		asyncapi.RequestMessage{
			ID: "span-queue", Created: time.Now().Unix(), Deadline: time.Now().Add(100 * time.Second).Unix(),
			Payload: testPayload(map[string]any{"model": "test", "prompt": "hi"}),
		}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-resultChannel:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for result")
	}

	spans := getSpansEventually(t, exporter, 1)
	s := findSpan(spans, "process-request")
	if s == nil {
		t.Fatal("expected 'process-request' span")
	}
	assertSpanAttributes(t, s,
		attribute.String("llm_d.async.queue.id", "my-test-qid"),
		attribute.String("queue.id", "my-test-qid"),
		attribute.String("llm_d.async.queue.name", "my-test-queue"),
		attribute.String("queue.name", "my-test-queue"),
		attribute.Int("llm_d.async.retry_count", 3),
		attribute.Int("retry.count", 3),
	)
}

func TestWorker_InFlightCompletesOnConsumeCancel(t *testing.T) {
	msgId := "inflight-complete"
	reqStarted := make(chan struct{})
	reqDone := make(chan struct{})
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		close(reqStarted)
		<-reqDone
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(bytes.NewBufferString(`{"result":"ok"}`)),
			Header:     make(http.Header),
		}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)

	consumeCtx, consumeCancel := context.WithCancel(context.Background())
	requestCtx, requestCancel := context.WithCancel(context.Background())
	defer requestCancel()

	done := make(chan struct{})
	go func() {
		Worker(consumeCtx, requestCtx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)
		close(done)
	}()

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       msgId,
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(5 * time.Minute).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", map[string]string{})

	<-reqStarted
	consumeCancel()
	close(reqDone)

	select {
	case r := <-resultChannel:
		if r.ID != msgId {
			t.Errorf("Expected result message id %s, got %s", msgId, r.ID)
		}
	case msg := <-retryChannel:
		t.Errorf("Expected successful result, got retry for %s", msg.PublicRequest.ReqID())
	case <-time.After(5 * time.Second):
		t.Fatal("Worker did not return result within 5s")
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Worker did not exit after consumeCtx cancel and request completion")
	}
}

func TestWorker_DrainTimeoutCancelsInFlight(t *testing.T) {
	msgId := "drain-timeout"
	reqStarted := make(chan struct{})
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		close(reqStarted)
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage)
	resultChannel := make(chan asyncapi.ResultMessage, 1)

	consumeCtx, consumeCancel := context.WithCancel(context.Background())
	requestCtx, requestCancel := context.WithCancel(context.Background())

	var retryMsg pipeline.RetryMessage
	var gotRetry bool
	retryDone := make(chan struct{})
	go func() {
		defer close(retryDone)
		for msg := range retryChannel {
			retryMsg = msg
			gotRetry = true
		}
	}()

	done := make(chan struct{})
	go func() {
		Worker(consumeCtx, requestCtx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)
		close(done)
	}()

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       msgId,
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(5 * time.Minute).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", map[string]string{})

	<-reqStarted
	consumeCancel()
	requestCancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Worker did not exit within 5s after drain timeout")
	}

	close(retryChannel)
	<-retryDone

	if !gotRetry {
		t.Fatal("Worker did not re-enqueue the in-flight message")
	}
	if retryMsg.PublicRequest.ReqID() != msgId {
		t.Errorf("Expected retry message id %s, got %s", msgId, retryMsg.PublicRequest.ReqID())
	}
	if retryMsg.BackoffDurationSeconds != 0 {
		t.Errorf("Expected zero backoff on shutdown re-enqueue, got %f", retryMsg.BackoffDurationSeconds)
	}
}

func TestWorker_DrainWithCancelledRequestCtx(t *testing.T) {
	const totalMessages = 4
	reqStarted := make(chan struct{}, 1)
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		select {
		case reqStarted <- struct{}{}:
		default:
		}
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, totalMessages)
	retryChannel := make(chan pipeline.RetryMessage)
	resultChannel := make(chan asyncapi.ResultMessage, totalMessages)

	consumeCtx, consumeCancel := context.WithCancel(context.Background())
	requestCtx, requestCancel := context.WithCancel(context.Background())

	got := make(map[string]bool)
	var mu sync.Mutex
	retryDone := make(chan struct{})
	go func() {
		defer close(retryDone)
		for msg := range retryChannel {
			mu.Lock()
			got[msg.PublicRequest.ReqID()] = true
			mu.Unlock()
		}
	}()

	done := make(chan struct{})
	go func() {
		Worker(consumeCtx, requestCtx, pipeline.Characteristics{HasExternalBackoff: false}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)
		close(done)
	}()

	ids := make([]string, totalMessages)
	for i := range totalMessages {
		ids[i] = fmt.Sprintf("drain-ctx-%d", i)
		requestChannel <- newEmb(asyncapi.RequestMessage{
			ID:       ids[i],
			Created:  time.Now().Unix(),
			Deadline: time.Now().Add(5 * time.Minute).Unix(),
			Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
		}, "http://localhost:30800/v1/completions", map[string]string{})
	}

	<-reqStarted
	consumeCancel()
	requestCancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Worker did not exit within 5s")
	}

	close(retryChannel)
	<-retryDone

	mu.Lock()
	defer mu.Unlock()
	for _, id := range ids {
		if !got[id] {
			t.Errorf("message %s was not re-queued on shutdown", id)
		}
	}
}

type blockingPoolGate struct {
	unblock chan struct{}
}

func (g *blockingPoolGate) Budget(ctx context.Context) float64 {
	return 1.0
}

func (g *blockingPoolGate) Apply(ctx context.Context, _ *asyncapi.InternalRequest, _ *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	select {
	case <-ctx.Done():
		return pipeline.Verdict{}, ctx.Err()
	case <-g.unblock:
		return pipeline.Continue(), nil
	}
}

type waitingPoolGate struct{}

func (g *waitingPoolGate) Budget(ctx context.Context) float64 {
	return 1.0
}

func (g *waitingPoolGate) Apply(ctx context.Context, _ *asyncapi.InternalRequest, _ *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	return pipeline.Wait(), nil
}

type notifyingWaitGate struct {
	applied    chan struct{}
	notified   atomic.Bool
	applyCount atomic.Int32
}

func (g *notifyingWaitGate) Budget(ctx context.Context) float64 {
	return 1.0
}

func (g *notifyingWaitGate) Apply(ctx context.Context, _ *asyncapi.InternalRequest, _ *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	g.applyCount.Add(1)
	if g.applied != nil && !g.notified.Swap(true) {
		close(g.applied)
	}
	return pipeline.Wait(), nil
}

type waitThenContinueGate struct {
	waits int32
	calls atomic.Int32
}

func (g *waitThenContinueGate) Budget(context.Context) float64 {
	return 1
}

func (g *waitThenContinueGate) Apply(context.Context, *asyncapi.InternalRequest, *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	if g.calls.Add(1) <= g.waits {
		return pipeline.Wait(), nil
	}
	return pipeline.Continue(), nil
}

type signalContinueGate struct {
	applied chan struct{}
	release chan struct{}
	once    sync.Once
}

func (g *signalContinueGate) Budget(ctx context.Context) float64 {
	return 1.0
}

func (g *signalContinueGate) Apply(ctx context.Context, _ *asyncapi.InternalRequest, _ *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	g.once.Do(func() {
		if g.applied != nil {
			close(g.applied)
		}
	})
	if g.release != nil {
		select {
		case <-g.release:
		case <-ctx.Done():
			return pipeline.Verdict{}, ctx.Err()
		}
	}
	return pipeline.Continue(), nil
}

func TestWorker_PoolGateShutdownReenqueues(t *testing.T) {
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)

	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)

	ctx, cancel := context.WithCancel(context.Background())

	gate := &blockingPoolGate{unblock: make(chan struct{})}

	done := make(chan struct{})
	go func() {
		WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, gate)
		close(done)
	}()

	msg := newEmb(asyncapi.RequestMessage{
		ID:       "gate-shutdown-test",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(30 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)
	msg.QueueID = "gate-shutdown-q"
	msg.RequestQueueName = "gate-shutdown-queue"
	metric := metrics.GateWaitRequeues.WithLabelValues(msg.QueueID, msg.RequestQueueName, msg.WorkerPoolID)
	before := testutil.ToFloat64(metric)
	requestChannel <- msg

	// Let the worker block in poolGate.Apply, then cancel (simulating shutdown).
	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Worker did not exit after shutdown cancel")
	}

	if len(resultChannel) > 0 {
		t.Errorf("expected no result (should re-enqueue on shutdown), got a result")
	}
	if len(retryChannel) != 1 {
		t.Fatalf("expected message to be re-enqueued, retry channel len = %d", len(retryChannel))
	}
	retryMsg := <-retryChannel
	if retryMsg.PublicRequest.ReqID() != "gate-shutdown-test" {
		t.Errorf("re-enqueued wrong message: got ID %q", retryMsg.PublicRequest.ReqID())
	}
	if got := testutil.ToFloat64(metric); got != before {
		t.Errorf("shutdown changed gate-wait requeues to %v, want %v", got, before)
	}
}

func TestWorker_PoolGateActionWaitShutdownReenqueues(t *testing.T) {
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)

	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)

	ctx, cancel := context.WithCancel(context.Background())
	gate := &waitingPoolGate{}

	done := make(chan struct{})
	go func() {
		WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, gate)
		close(done)
	}()

	msg := newEmb(asyncapi.RequestMessage{
		ID:       "gate-wait-shutdown-test",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(30 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)
	msg.QueueID = "gate-wait-shutdown-q"
	msg.RequestQueueName = "gate-wait-shutdown-queue"
	metric := metrics.GateWaitRequeues.WithLabelValues(msg.QueueID, msg.RequestQueueName, msg.WorkerPoolID)
	before := testutil.ToFloat64(metric)
	requestChannel <- msg

	// Let the worker enter the ActionWait polling loop, then cancel (simulating shutdown).
	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Worker did not exit after ActionWait shutdown cancel")
	}

	if len(resultChannel) > 0 {
		t.Errorf("expected no result (should re-enqueue on shutdown), got a result")
	}
	if len(retryChannel) != 1 {
		t.Fatalf("expected message to be re-enqueued, retry channel len = %d", len(retryChannel))
	}
	retryMsg := <-retryChannel
	if retryMsg.PublicRequest.ReqID() != "gate-wait-shutdown-test" {
		t.Errorf("re-enqueued wrong message: got ID %q", retryMsg.PublicRequest.ReqID())
	}
	if got := testutil.ToFloat64(metric); got != before {
		t.Errorf("shutdown changed gate-wait requeues to %v, want %v", got, before)
	}
}

func TestWorker_PoolGateActionWaitHonorsCancellation(t *testing.T) {
	msgID := "gate-wait-cancelled"
	var called atomic.Int32
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		called.Add(1)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)

	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)

	checker := &stubCancellationChecker{cancelled: map[string]bool{}}
	ctx := WithCancellationChecker(context.Background(), checker)
	gate := &notifyingWaitGate{applied: make(chan struct{})}
	requestToken := "token-gate-wait-cancelled"

	go WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, gate)

	requestChannel <- newEmbR(asyncapi.InternalRouting{RequestToken: requestToken}, asyncapi.RequestMessage{
		ID:       msgID,
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(30 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-gate.applied:
	case <-time.After(2 * time.Second):
		t.Fatal("worker never entered ActionWait")
	}

	checker.setCancelled(msgID, requestToken, true)
	time.Sleep(cancellationCheckPollInterval + 100*time.Millisecond)

	select {
	case <-retryChannel:
		t.Fatal("cancelled request should not be retried")
	case result := <-resultChannel:
		if result.ID != msgID {
			t.Fatalf("Expected result ID %q, got %q", msgID, result.ID)
		}
		if result.ErrorCode != asyncapi.ErrCodeCancelled {
			t.Fatalf("Expected ErrorCode %q, got %q", asyncapi.ErrCodeCancelled, result.ErrorCode)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for cancelled result")
	}

	if called.Load() != 0 {
		t.Fatalf("expected no inference call after cancellation during ActionWait, got %d", called.Load())
	}
}

func TestWorker_RechecksCancellationAfterGateContinue(t *testing.T) {
	msgID := "gate-continue-cancelled"
	var called atomic.Int32
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		called.Add(1)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)

	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)

	checker := &stubCancellationChecker{cancelled: map[string]bool{}}
	ctx := WithCancellationChecker(context.Background(), checker)
	gate := &signalContinueGate{
		applied: make(chan struct{}),
		release: make(chan struct{}),
	}
	requestToken := "token-gate-continue-cancelled"

	go WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, gate)

	requestChannel <- newEmbR(asyncapi.InternalRouting{RequestToken: requestToken}, asyncapi.RequestMessage{
		ID:       msgID,
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(30 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-gate.applied:
	case <-time.After(2 * time.Second):
		t.Fatal("worker never reached pool gate")
	}

	checker.setCancelled(msgID, requestToken, true)
	time.Sleep(cancellationCheckPollInterval + 100*time.Millisecond)
	close(gate.release)

	select {
	case <-retryChannel:
		t.Fatal("cancelled request should not be retried")
	case result := <-resultChannel:
		if result.ID != msgID {
			t.Fatalf("expected result ID %q, got %q", msgID, result.ID)
		}
		if result.ErrorCode != asyncapi.ErrCodeCancelled {
			t.Fatalf("expected ErrorCode %q, got %q", asyncapi.ErrCodeCancelled, result.ErrorCode)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for cancelled result after gate continue")
	}

	if called.Load() != 0 {
		t.Fatalf("expected no inference call after cancellation post-gate, got %d", called.Load())
	}
}

func TestWorker_RechecksCancellationImmediatelyBeforeSend(t *testing.T) {
	msgID := "pre-send-cancelled"
	var called atomic.Int32
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		called.Add(1)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)

	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)

	checker := &stubCancellationChecker{cancelled: map[string]bool{}}
	ctx := WithCancellationChecker(context.Background(), checker)
	requestToken := "token-pre-send-cancelled"
	xform := &blockingTransform{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}

	go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, transform.NewChain([]transform.RequestTransform{xform}))

	requestChannel <- newEmbR(asyncapi.InternalRouting{RequestToken: requestToken}, asyncapi.RequestMessage{
		ID:       msgID,
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(30 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-xform.started:
	case <-time.After(2 * time.Second):
		t.Fatal("worker never entered transform phase")
	}

	checker.setCancelled(msgID, requestToken, true)
	time.Sleep(cancellationCheckPollInterval + 100*time.Millisecond)
	close(xform.release)

	select {
	case <-retryChannel:
		t.Fatal("cancelled request should not be retried")
	case result := <-resultChannel:
		if result.ID != msgID {
			t.Fatalf("expected result ID %q, got %q", msgID, result.ID)
		}
		if result.ErrorCode != asyncapi.ErrCodeCancelled {
			t.Fatalf("expected ErrorCode %q, got %q", asyncapi.ErrCodeCancelled, result.ErrorCode)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for cancelled result before send")
	}

	if called.Load() != 0 {
		t.Fatalf("expected no inference call after cancellation during transform, got %d", called.Load())
	}
}

// blockingInferenceHandler returns an HTTP client whose requests signal started
// and then block until either their context is cancelled (recorded on aborted)
// or release is closed, in which case they succeed.
func blockingInferenceHandler(started chan<- string, aborted chan<- string, release <-chan struct{}) *http.Client {
	return NewTestClient(func(req *http.Request) (*http.Response, error) {
		var body map[string]any
		_ = json.NewDecoder(req.Body).Decode(&body)
		prompt, _ := body["prompt"].(string)
		started <- prompt
		select {
		case <-req.Context().Done():
			aborted <- prompt
			return nil, req.Context().Err()
		case <-release:
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader([]byte(`{"ok":true}`))), Header: make(http.Header)}, nil
		}
	})
}

func TestWorker_CancelsInFlightRequest(t *testing.T) {
	started := make(chan string, 2)
	aborted := make(chan string, 2)
	release := make(chan struct{})
	inferenceClient := NewHTTPInferenceClient(blockingInferenceHandler(started, aborted, release))

	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 2)
	retryChannel := make(chan pipeline.RetryMessage, 2)
	resultChannel := make(chan asyncapi.ResultMessage, 2)
	checker := &stubCancellationChecker{cancelled: map[string]bool{}}
	ctx := WithCancellationChecker(context.Background(), checker)

	// Two workers so the cancelled and the surviving request execute concurrently.
	for range 2 {
		go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)
	}
	for _, id := range []string{"inflight-cancelled", "inflight-survivor"} {
		requestChannel <- newEmbR(asyncapi.InternalRouting{RequestToken: "token-" + id}, asyncapi.RequestMessage{
			ID:       id,
			Created:  time.Now().Unix(),
			Deadline: time.Now().Add(30 * time.Second).Unix(),
			Payload:  testPayload(map[string]any{"model": "test", "prompt": id}),
		}, "http://localhost:30800/v1/completions", nil)
	}
	for range 2 {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("inference never started")
		}
	}

	checker.setCancelled("inflight-cancelled", "token-inflight-cancelled", true)

	select {
	case id := <-aborted:
		if id != "inflight-cancelled" {
			t.Fatalf("expected only the cancelled request to be aborted, got %q", id)
		}
	case <-time.After(2*cancellationCheckPollInterval + time.Second):
		t.Fatal("in-flight request context was not cancelled")
	}
	select {
	case result := <-resultChannel:
		if result.ID != "inflight-cancelled" || result.ErrorCode != asyncapi.ErrCodeCancelled {
			t.Fatalf("expected CANCELLED result for inflight-cancelled, got %+v", result)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for cancelled result")
	}

	close(release)
	select {
	case result := <-resultChannel:
		if result.ID != "inflight-survivor" || result.StatusCode != http.StatusOK {
			t.Fatalf("expected successful result for inflight-survivor, got %+v", result)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for surviving request result")
	}

	// The cancelled request must not be retried or produce a second result.
	select {
	case msg := <-retryChannel:
		t.Fatalf("cancelled request should not be retried, got %q", msg.PublicRequest.ReqID())
	case result := <-resultChannel:
		t.Fatalf("expected exactly one result per request, got extra %+v", result)
	case <-time.After(cancellationCheckPollInterval + 100*time.Millisecond):
	}
}

func TestWorker_InFlightCancellationIgnoresOtherGenerations(t *testing.T) {
	for name, checker := range map[string]*stubCancellationChecker{
		// A stale marker for a previous generation reusing the same request ID.
		"stale token": {cancelled: map[string]bool{"reused-id|token-old": true}},
		// A marker lookup failure must not abort the executing request.
		"check error": {},
	} {
		t.Run(name, func(t *testing.T) {
			started := make(chan string, 1)
			aborted := make(chan string, 1)
			release := make(chan struct{})
			inferenceClient := NewHTTPInferenceClient(blockingInferenceHandler(started, aborted, release))

			requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
			retryChannel := make(chan pipeline.RetryMessage, 1)
			resultChannel := make(chan asyncapi.ResultMessage, 1)
			ctx := WithCancellationChecker(context.Background(), checker)

			go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)
			requestChannel <- newEmbR(asyncapi.InternalRouting{RequestToken: "token-new"}, asyncapi.RequestMessage{
				ID:       "reused-id",
				Created:  time.Now().Unix(),
				Deadline: time.Now().Add(30 * time.Second).Unix(),
				Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
			}, "http://localhost:30800/v1/completions", nil)

			select {
			case <-started:
			case <-time.After(2 * time.Second):
				t.Fatal("inference never started")
			}
			if name == "check error" {
				checker.mu.Lock()
				checker.err = fmt.Errorf("redis unavailable")
				checker.mu.Unlock()
			}

			// Let at least one in-flight poll run before completing the request.
			time.Sleep(cancellationCheckPollInterval + 200*time.Millisecond)
			close(release)

			select {
			case <-aborted:
				t.Fatal("request must not be aborted")
			case <-retryChannel:
				t.Fatal("request must not be retried")
			case result := <-resultChannel:
				if result.StatusCode != http.StatusOK {
					t.Fatalf("expected successful result, got %+v", result)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("timeout waiting for result")
			}
			if got := checker.checkCount(); got < 2 {
				t.Fatalf("expected the marker to be polled during inference, got %d checks", got)
			}
		})
	}
}

// blockingCancellationChecker answers immediately until armed, then blocks
// every lookup until unblock is closed, ignoring ctx like the Redis client does
// without ContextTimeoutEnabled.
type blockingCancellationChecker struct {
	armed   atomic.Bool
	entered chan struct{}
	unblock chan struct{}
}

func (b *blockingCancellationChecker) IsCancelled(ctx context.Context, requestID, requestToken string) (bool, error) {
	if !b.armed.Load() {
		return false, nil
	}
	select {
	case b.entered <- struct{}{}:
	default:
	}
	<-b.unblock
	return false, nil
}

// A marker lookup still in flight when the send completes must not delay the
// result: the worker emits it without waiting for a slow Redis to answer.
func TestWorker_SlowInFlightCheckDoesNotDelayResult(t *testing.T) {
	started := make(chan string, 1)
	aborted := make(chan string, 1)
	release := make(chan struct{})
	inferenceClient := NewHTTPInferenceClient(blockingInferenceHandler(started, aborted, release))

	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	checker := &blockingCancellationChecker{entered: make(chan struct{}, 1), unblock: make(chan struct{})}
	t.Cleanup(func() { close(checker.unblock) })
	ctx := WithCancellationChecker(context.Background(), checker)

	go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)
	requestChannel <- newEmbR(asyncapi.InternalRouting{RequestToken: "token-slow"}, asyncapi.RequestMessage{
		ID:       "slow-check",
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(30 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "test", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("inference never started")
	}
	checker.armed.Store(true)
	select {
	case <-checker.entered:
	case <-time.After(2*cancellationCheckPollInterval + time.Second):
		t.Fatal("in-flight marker lookup never started")
	}

	// The send completes while the lookup is still blocked.
	close(release)
	select {
	case result := <-resultChannel:
		if result.StatusCode != http.StatusOK {
			t.Fatalf("expected successful result, got %+v", result)
		}
	case <-aborted:
		t.Fatal("request must not be aborted")
	case <-time.After(500 * time.Millisecond):
		t.Fatal("result was held up by the in-flight marker lookup")
	}
}

type raceMockPoolGate struct {
	releaseCalled *int32
}

func (g *raceMockPoolGate) Budget(ctx context.Context) float64 {
	return 1.0
}

func (g *raceMockPoolGate) Apply(ctx context.Context, ir *asyncapi.InternalRequest, releases *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	if releases != nil {
		*releases = append(*releases, func() {
			atomic.AddInt32(g.releaseCalled, 1)
		})
	}
	return pipeline.Continue(), nil
}

func TestWorker_QueueGateAndPoolGateRace(t *testing.T) {
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var poolReleaseCalled int32
	var queueReleaseCalled int32

	poolGate := &raceMockPoolGate{
		releaseCalled: &poolReleaseCalled,
	}

	go WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, poolGate)

	ir := asyncapi.NewInternalRequest(
		asyncapi.InternalRouting{RequestQueueName: "test-queue"},
		&asyncapi.RequestMessage{
			ID:       "req-race-test",
			Created:  time.Now().Unix(),
			Deadline: time.Now().Add(5 * time.Minute).Unix(),
			Payload:  testPayload(map[string]any{"model": "test"}),
		},
	)
	var queueReleases []pipeline.GateReleaseFunc
	queueReleases = append(queueReleases, func() {
		atomic.AddInt32(&queueReleaseCalled, 1)
	})

	requestChannel <- pipeline.EmbelishedRequestMessage{
		InternalRequest: ir,
		RequestURL:      "http://localhost:30800/v1/completions",
	}

	select {
	case <-resultChannel:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for result")
	}

	// Concurrently invoke Release on the queue flow's reference (queueReleases) while the worker exits processMessage
	// which executes its deferred poolReleases cleanup
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, f := range queueReleases {
			if f != nil {
				f()
			}
		}
	}()
	wg.Wait()

	deadline := time.Now().Add(2 * time.Second)
	for atomic.LoadInt32(&queueReleaseCalled) < 1 || atomic.LoadInt32(&poolReleaseCalled) < 1 {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for releases: queue=%d pool=%d",
				atomic.LoadInt32(&queueReleaseCalled), atomic.LoadInt32(&poolReleaseCalled))
		}
		time.Sleep(5 * time.Millisecond)
	}

	if atomic.LoadInt32(&queueReleaseCalled) != 1 {
		t.Errorf("expected queue release to be called exactly once, got %d", queueReleaseCalled)
	}
	if atomic.LoadInt32(&poolReleaseCalled) != 1 {
		t.Errorf("expected pool release to be called exactly once, got %d", poolReleaseCalled)
	}
}

type mockDecisionPoolGate struct {
	verdict pipeline.Verdict
	err     error
}

func (g *mockDecisionPoolGate) Budget(ctx context.Context) float64 { return 1.0 }

func (g *mockDecisionPoolGate) Apply(ctx context.Context, _ *asyncapi.InternalRequest, _ *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	return g.verdict, g.err
}

func gateDecisionCountForPool(poolID, reason string) float64 {
	c, err := metrics.GateDecisions.GetMetricWithLabelValues("", "", poolID, reason)
	if err != nil {
		return 0
	}
	return testutil.ToFloat64(c)
}

func TestWorker_PoolGateDecisionsMetrics(t *testing.T) {
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)

	t.Run("dropped decision", func(t *testing.T) {
		poolID := "pool-test-dropped"
		metrics.InitGateDecisions("", "", poolID)
		requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
		retryChannel := make(chan pipeline.RetryMessage, 1)
		resultChannel := make(chan asyncapi.ResultMessage, 1)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		gate := &mockDecisionPoolGate{verdict: pipeline.Drop(nil)}
		go WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, gate)

		msg := newEmb(asyncapi.RequestMessage{
			ID:       "req-dropped",
			Created:  time.Now().Unix(),
			Deadline: time.Now().Add(30 * time.Second).Unix(),
			Payload:  testPayload(map[string]any{"model": "test"}),
		}, "http://localhost:30800/v1/completions", nil)
		msg.WorkerPoolID = poolID
		requestChannel <- msg

		select {
		case <-resultChannel:
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting for dropped result")
		}

		if got := gateDecisionCountForPool(poolID, metrics.ReasonDropped); got != 1 {
			t.Errorf("GateDecisions[dropped] = %v, want 1", got)
		}
		for _, reason := range []string{metrics.ReasonGateClosed, metrics.ReasonQuotaExhausted, metrics.ReasonError} {
			if got := gateDecisionCountForPool(poolID, reason); got != 0 {
				t.Errorf("GateDecisions[%s] = %v, want 0", reason, got)
			}
		}
	})

	t.Run("refuse decision - gate_closed", func(t *testing.T) {
		poolID := "pool-test-refused-closed"
		metrics.InitGateDecisions("", "", poolID)
		requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
		retryChannel := make(chan pipeline.RetryMessage, 1)
		resultChannel := make(chan asyncapi.ResultMessage, 1)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		gate := &mockDecisionPoolGate{verdict: pipeline.Refuse()}
		go WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, gate)

		msg := newEmb(asyncapi.RequestMessage{
			ID:       "req-closed",
			Created:  time.Now().Unix(),
			Deadline: time.Now().Add(30 * time.Second).Unix(),
			Payload:  testPayload(map[string]any{"model": "test"}),
		}, "http://localhost:30800/v1/completions", nil)
		msg.WorkerPoolID = poolID
		requestChannel <- msg

		select {
		case <-retryChannel:
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting for retry message")
		}

		if got := gateDecisionCountForPool(poolID, metrics.ReasonGateClosed); got != 1 {
			t.Errorf("GateDecisions[gate_closed] = %v, want 1", got)
		}
		for _, reason := range []string{metrics.ReasonDropped, metrics.ReasonQuotaExhausted, metrics.ReasonError} {
			if got := gateDecisionCountForPool(poolID, reason); got != 0 {
				t.Errorf("GateDecisions[%s] = %v, want 0", reason, got)
			}
		}
	})

	t.Run("refuse decision - quota_exhausted", func(t *testing.T) {
		poolID := "pool-test-refused-quota"
		metrics.InitGateDecisions("", "", poolID)
		requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
		retryChannel := make(chan pipeline.RetryMessage, 1)
		resultChannel := make(chan asyncapi.ResultMessage, 1)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		gate := &mockDecisionPoolGate{verdict: pipeline.Refuse().WithReason(metrics.ReasonQuotaExhausted)}
		go WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, gate)

		ir := asyncapi.NewInternalRequest(
			asyncapi.InternalRouting{RequestQueueName: "test-queue"},
			&asyncapi.RequestMessage{
				ID:       "req-quota",
				Created:  time.Now().Unix(),
				Deadline: time.Now().Add(30 * time.Second).Unix(),
				Payload:  testPayload(map[string]any{"model": "test"}),
			},
		)
		ir.SetClassification(asyncapi.ClassificationOverflow)

		requestChannel <- pipeline.EmbelishedRequestMessage{
			InternalRequest: ir,
			RequestURL:      "http://localhost:30800/v1/completions",
			WorkerPoolID:    poolID,
		}

		select {
		case <-retryChannel:
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting for retry message")
		}

		if got := gateDecisionCountForPool(poolID, metrics.ReasonQuotaExhausted); got != 1 {
			t.Errorf("GateDecisions[quota_exhausted] = %v, want 1", got)
		}
		for _, reason := range []string{metrics.ReasonGateClosed, metrics.ReasonDropped, metrics.ReasonError} {
			if got := gateDecisionCountForPool(poolID, reason); got != 0 {
				t.Errorf("GateDecisions[%s] = %v, want 0", reason, got)
			}
		}
	})
	t.Run("refuse decision - overflow refused without a quota reason is gate_closed", func(t *testing.T) {
		poolID := "pool-test-refused-overflow"
		metrics.InitGateDecisions("", "", poolID)
		requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
		retryChannel := make(chan pipeline.RetryMessage, 1)
		resultChannel := make(chan asyncapi.ResultMessage, 1)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		gate := &mockDecisionPoolGate{verdict: pipeline.Refuse()}
		go WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, gate)

		ir := asyncapi.NewInternalRequest(
			asyncapi.InternalRouting{RequestQueueName: "test-queue"},
			&asyncapi.RequestMessage{
				ID:       "req-overflow",
				Created:  time.Now().Unix(),
				Deadline: time.Now().Add(30 * time.Second).Unix(),
				Payload:  testPayload(map[string]any{"model": "test"}),
			},
		)
		ir.SetClassification(asyncapi.ClassificationOverflow)

		requestChannel <- pipeline.EmbelishedRequestMessage{
			InternalRequest: ir,
			RequestURL:      "http://localhost:30800/v1/completions",
			WorkerPoolID:    poolID,
		}

		select {
		case <-retryChannel:
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting for retry message")
		}

		if got := gateDecisionCountForPool(poolID, metrics.ReasonGateClosed); got != 1 {
			t.Errorf("GateDecisions[gate_closed] = %v, want 1", got)
		}
		for _, reason := range []string{metrics.ReasonQuotaExhausted, metrics.ReasonDropped, metrics.ReasonError} {
			if got := gateDecisionCountForPool(poolID, reason); got != 0 {
				t.Errorf("GateDecisions[%s] = %v, want 0", reason, got)
			}
		}
	})

	t.Run("error decision", func(t *testing.T) {
		poolID := "pool-test-error"
		metrics.InitGateDecisions("", "", poolID)
		requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
		retryChannel := make(chan pipeline.RetryMessage, 1)
		resultChannel := make(chan asyncapi.ResultMessage, 1)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		gate := &mockDecisionPoolGate{err: fmt.Errorf("gate failure")}
		go WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, gate)

		msg := newEmb(asyncapi.RequestMessage{
			ID:       "req-error",
			Created:  time.Now().Unix(),
			Deadline: time.Now().Add(30 * time.Second).Unix(),
			Payload:  testPayload(map[string]any{"model": "test"}),
		}, "http://localhost:30800/v1/completions", nil)
		msg.WorkerPoolID = poolID
		requestChannel <- msg

		select {
		case <-resultChannel:
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting for error result")
		}

		if got := gateDecisionCountForPool(poolID, metrics.ReasonError); got != 1 {
			t.Errorf("GateDecisions[error] = %v, want 1", got)
		}
		for _, reason := range []string{metrics.ReasonGateClosed, metrics.ReasonQuotaExhausted, metrics.ReasonDropped} {
			if got := gateDecisionCountForPool(poolID, reason); got != 0 {
				t.Errorf("GateDecisions[%s] = %v, want 0", reason, got)
			}
		}
	})

	t.Run("wait decision - counts once per message", func(t *testing.T) {
		poolID := "pool-test-wait"
		metrics.InitGateDecisions("", "", poolID)
		requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
		retryChannel := make(chan pipeline.RetryMessage, 1)
		resultChannel := make(chan asyncapi.ResultMessage, 1)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		gate := &mockDecisionPoolGate{verdict: pipeline.Wait()}
		go WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, gate)

		msg := newEmb(asyncapi.RequestMessage{
			ID:       "req-wait",
			Created:  time.Now().Unix(),
			Deadline: time.Now().Add(30 * time.Second).Unix(),
			Payload:  testPayload(map[string]any{"model": "test"}),
		}, "http://localhost:30800/v1/completions", nil)
		msg.WorkerPoolID = poolID
		requestChannel <- msg

		time.Sleep(250 * time.Millisecond)

		if got := gateDecisionCountForPool(poolID, metrics.ReasonGateClosed); got != 1 {
			t.Errorf("GateDecisions[gate_closed] = %v, want 1 after multiple wait intervals", got)
		}
		for _, reason := range []string{metrics.ReasonQuotaExhausted, metrics.ReasonDropped, metrics.ReasonError} {
			if got := gateDecisionCountForPool(poolID, reason); got != 0 {
				t.Errorf("GateDecisions[%s] = %v, want 0", reason, got)
			}
		}
	})
}

// A send aborted by the per-request deadline (message deadline in the past
// relative to the send duration) must surface DEADLINE_EXCEEDED, not
// INFERENCE_ERROR, so callers can distinguish timeout from failure.
func TestDeadlineAbortedSendClassifiedAsDeadlineExceeded(t *testing.T) {
	msgId := "deadline-mid-flight"
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		// Simulate an upstream that holds the request until the context dies.
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)
	ctx := context.Background()

	go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID:       msgId,
		Created:  time.Now().Unix(),
		Deadline: time.Now().Add(1 * time.Second).Unix(),
		Payload:  testPayload(map[string]any{"model": "m", "prompt": "hi"}),
	}, "http://localhost:30800/v1/completions", map[string]string{})

	select {
	case r := <-resultChannel:
		if r.ErrorCode != asyncapi.ErrCodeDeadlineExceeded {
			t.Errorf("expected DEADLINE_EXCEEDED, got error code %q (message %q)", r.ErrorCode, r.ErrorMessage)
		}
	case <-retryChannel:
		t.Error("deadline-aborted send should not be retried")
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for result")
	}
}

func TestValidateAndMarshal_ForwardsPayloadBytes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload json.RawMessage
		want    string
	}{
		{name: "verbatim", payload: json.RawMessage(`{"z":1, "a":[2,  3]}`), want: `{"z":1, "a":[2,  3]}`},
		{name: "missing payload", payload: nil, want: `null`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resultChannel := make(chan asyncapi.ResultMessage, 1)
			msg := newEmb(asyncapi.RequestMessage{
				ID: "fwd", Created: time.Now().Unix(), Deadline: time.Now().Add(time.Minute).Unix(),
				Payload: tc.payload,
			}, "http://localhost/v1/completions", nil)
			got := validateAndMarshal(context.Background(), resultChannel, msg, nil)
			if string(got) != tc.want {
				t.Fatalf("body = %s, want %s", got, tc.want)
			}
			select {
			case r := <-resultChannel:
				t.Fatalf("unexpected result %+v", r)
			default:
			}
		})
	}
}

func TestWorker_SpanPrefersRequestModel(t *testing.T) {
	exporter := setupTestTracer(t)
	httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil)), Header: make(http.Header)}, nil
	})
	inferenceClient := NewHTTPInferenceClient(httpclient)
	requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
	retryChannel := make(chan pipeline.RetryMessage, 1)
	resultChannel := make(chan asyncapi.ResultMessage, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go Worker(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil)

	requestChannel <- newEmb(asyncapi.RequestMessage{
		ID: "span-model-field", Created: time.Now().Unix(), Deadline: time.Now().Add(100 * time.Second).Unix(),
		Payload: testPayload(map[string]any{"model": "from-payload"}),
		Model:   "from-request",
	}, "http://localhost:30800/v1/completions", nil)

	select {
	case <-resultChannel:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for result")
	}

	s := findSpan(getSpansEventually(t, exporter, 1), "process-request")
	if s == nil {
		t.Fatal("expected 'process-request' span")
	}
	assertSpanAttributes(t, s, attribute.String("gen_ai.request.model", "from-request"))
}

func TestPayloadModel(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload string
		want    string
	}{
		{"model present", `{"model":"payload"}`, "payload"},
		{"no model key", `{"prompt":"hello"}`, ""},
		{"unparsable", `{not json`, ""},
		{"empty", ``, ""},
	} {
		if got := payloadModel(json.RawMessage(tc.payload)); got != tc.want {
			t.Errorf("%s: payloadModel = %q, want %q", tc.name, got, tc.want)
		}
	}
}

func testPayload(m map[string]any) json.RawMessage {
	b, err := json.Marshal(m)
	if err != nil {
		panic(err)
	}
	return b
}

type recordingFeedbackGate struct {
	mu       sync.Mutex
	outcomes []feedback.DispatchOutcome
}

var (
	_ pipeline.Gate     = (*recordingFeedbackGate)(nil)
	_ feedback.Observer = (*recordingFeedbackGate)(nil)
)

func (*recordingFeedbackGate) Budget(context.Context) float64 { return 1.0 }
func (*recordingFeedbackGate) Apply(context.Context, *asyncapi.InternalRequest, *[]pipeline.GateReleaseFunc) (pipeline.Verdict, error) {
	return pipeline.Continue(), nil
}
func (r *recordingFeedbackGate) ObserveOutcome(_ *asyncapi.InternalRequest, _ time.Time, out feedback.DispatchOutcome) {
	r.mu.Lock()
	r.outcomes = append(r.outcomes, out)
	r.mu.Unlock()
}

func (r *recordingFeedbackGate) snapshot() []feedback.DispatchOutcome {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]feedback.DispatchOutcome(nil), r.outcomes...)
}

func TestWorker_ObservePoolFeedback(t *testing.T) {
	for _, tc := range []struct {
		name       string
		prefixes   []string
		wantHeader bool
	}{
		{name: "forwards_flow_queue_duration_on_200"},
		{name: "forwards_flow_queue_duration_header_when_prefix_matches", prefixes: []string{"x-llm-d-"}, wantHeader: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gate := &recordingFeedbackGate{}

			httpclient := NewTestClient(func(*http.Request) (*http.Response, error) {
				h := make(http.Header)
				h.Set(asyncapi.FlowQueueDurationHeader, "420")
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewBufferString(`{"ok":true}`)),
					Header:     h,
				}, nil
			})
			var opts []HTTPClientOption
			if len(tc.prefixes) > 0 {
				opts = append(opts, WithResultHeaderPrefixes(tc.prefixes...))
			}
			inferenceClient := NewHTTPInferenceClient(httpclient, opts...)
			requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
			retryChannel := make(chan pipeline.RetryMessage, 1)
			resultChannel := make(chan asyncapi.ResultMessage, 1)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			go WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, gate)

			requestChannel <- newEmb(asyncapi.RequestMessage{
				ID: "fb-ok", Created: time.Now().Unix(), Deadline: time.Now().Add(time.Minute).Unix(),
				Payload: testPayload(map[string]any{"model": "m"}),
			}, "http://localhost:30800/v1/completions", nil)

			select {
			case res := <-resultChannel:
				_, forwarded := res.Headers[asyncapi.FlowQueueDurationHeader]
				if forwarded != tc.wantHeader {
					t.Fatalf("ResultMessage FlowQueueDurationHeader forwarded = %v, want %v (headers: %v)", forwarded, tc.wantHeader, res.Headers)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("timeout waiting for result")
			}

			got := gate.snapshot()
			if len(got) != 1 || got[0].StatusCode != http.StatusOK || got[0].QueueDuration != 420*time.Millisecond || got[0].Duration <= 0 {
				t.Fatalf("observed outcomes = %+v, want single 200 with QueueDuration=420ms and Duration>0", got)
			}
		})
	}

	t.Run("unpacks_429_dropped_reason_and_retry_after", func(t *testing.T) {
		gate := &recordingFeedbackGate{}

		httpclient := NewTestClient(func(*http.Request) (*http.Response, error) {
			h := make(http.Header)
			h.Set(asyncapi.DroppedReasonHeader, "rejected-saturated")
			h.Set("Retry-After", "3")
			return &http.Response{
				StatusCode: http.StatusTooManyRequests,
				Body:       io.NopCloser(bytes.NewBufferString(`{"error":"busy"}`)),
				Header:     h,
			}, nil
		})
		inferenceClient := NewHTTPInferenceClient(httpclient)
		requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
		retryChannel := make(chan pipeline.RetryMessage, 1)
		resultChannel := make(chan asyncapi.ResultMessage, 1)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, gate)

		requestChannel <- newEmb(asyncapi.RequestMessage{
			ID: "fb-429", Created: time.Now().Unix(), Deadline: time.Now().Add(time.Minute).Unix(),
			Payload: testPayload(map[string]any{"model": "m"}),
		}, "http://localhost:30800/v1/completions", nil)

		select {
		case <-retryChannel:
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting for retry")
		}

		got := gate.snapshot()
		if len(got) != 1 || got[0].StatusCode != http.StatusTooManyRequests || got[0].DroppedReason != "rejected-saturated" || got[0].RetryAfter != 3*time.Second || got[0].ServerError {
			t.Fatalf("observed outcomes = %+v, want 429 rejected-saturated RetryAfter=3s ServerError=false", got)
		}
	})

	t.Run("unpacks_503_no_endpoints_and_server_error", func(t *testing.T) {
		gate := &recordingFeedbackGate{}

		httpclient := NewTestClient(func(*http.Request) (*http.Response, error) {
			h := make(http.Header)
			h.Set(asyncapi.DroppedReasonHeader, "rejected-no-endpoints")
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Body:       io.NopCloser(bytes.NewBufferString(`{"error":"no endpoints"}`)),
				Header:     h,
			}, nil
		})
		inferenceClient := NewHTTPInferenceClient(httpclient)
		requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
		retryChannel := make(chan pipeline.RetryMessage, 1)
		resultChannel := make(chan asyncapi.ResultMessage, 1)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, gate)

		requestChannel <- newEmb(asyncapi.RequestMessage{
			ID: "fb-503", Created: time.Now().Unix(), Deadline: time.Now().Add(time.Minute).Unix(),
			Payload: testPayload(map[string]any{"model": "m"}),
		}, "http://localhost:30800/v1/completions", nil)

		select {
		case <-retryChannel:
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting for retry")
		}

		got := gate.snapshot()
		if len(got) != 1 || got[0].StatusCode != http.StatusServiceUnavailable || got[0].DroppedReason != "rejected-no-endpoints" || !got[0].ServerError {
			t.Fatalf("observed outcomes = %+v, want 503 rejected-no-endpoints ServerError=true", got)
		}
	})

	t.Run("preserves_429_response_arriving_right_at_deadline_expiry", func(t *testing.T) {
		gate := &recordingFeedbackGate{}
		var sent atomic.Bool

		httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
			sent.Store(true)
			<-req.Context().Done()
			h := make(http.Header)
			h.Set(asyncapi.DroppedReasonHeader, "rejected-saturated")
			h.Set("Retry-After", "4")
			return &http.Response{
				StatusCode: http.StatusTooManyRequests,
				Body:       io.NopCloser(bytes.NewBufferString(`{"error":"busy"}`)),
				Header:     h,
			}, nil
		})
		inferenceClient := NewHTTPInferenceClient(httpclient)
		requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
		retryChannel := make(chan pipeline.RetryMessage, 1)
		resultChannel := make(chan asyncapi.ResultMessage, 1)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, gate)

		requestChannel <- newEmb(asyncapi.RequestMessage{
			ID: "fb-race-429", Created: time.Now().Unix(), Deadline: time.Now().Add(2 * time.Second).Unix(),
			Payload: testPayload(map[string]any{"model": "m"}),
		}, "http://localhost:30800/v1/completions", nil)

		select {
		case <-resultChannel:
		case <-retryChannel:
		case <-time.After(5 * time.Second):
			t.Fatal("timeout waiting for worker completion")
		}

		if !sent.Load() {
			t.Fatal("expected HTTP client to be called before deadline expired")
		}
		got := gate.snapshot()
		if len(got) != 1 || got[0].StatusCode != http.StatusTooManyRequests || got[0].DroppedReason != "rejected-saturated" || got[0].RetryAfter != 4*time.Second {
			t.Fatalf("observed outcomes = %+v, want completed 429 preserved despite concurrent deadline expiry", got)
		}
	})

	t.Run("skips_feedback_on_caller_deadline_exceeded", func(t *testing.T) {
		gate := &recordingFeedbackGate{}
		var sent atomic.Bool

		httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
			sent.Store(true)
			<-req.Context().Done()
			return nil, req.Context().Err()
		})
		inferenceClient := NewHTTPInferenceClient(httpclient)
		requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
		retryChannel := make(chan pipeline.RetryMessage, 1)
		resultChannel := make(chan asyncapi.ResultMessage, 1)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, gate)

		requestChannel <- newEmb(asyncapi.RequestMessage{
			ID: "fb-deadline", Created: time.Now().Unix(), Deadline: time.Now().Add(2 * time.Second).Unix(),
			Payload: testPayload(map[string]any{"model": "m"}),
		}, "http://localhost:30800/v1/completions", nil)

		select {
		case res := <-resultChannel:
			if res.ErrorCode != asyncapi.ErrCodeDeadlineExceeded {
				t.Fatalf("expected DEADLINE_EXCEEDED, got %q", res.ErrorCode)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timeout waiting for deadline result")
		}

		if !sent.Load() {
			t.Fatal("expected HTTP client to be called before deadline expired")
		}
		if got := gate.snapshot(); len(got) != 0 {
			t.Fatalf("expected caller deadline abort to skip feedback observation, got %+v", got)
		}
	})

	t.Run("skips_feedback_on_inflight_cancellation_watcher", func(t *testing.T) {
		gate := &recordingFeedbackGate{}

		const (
			reqID = "fb-cancel-inflight"
			token = "tok-cancel-inflight"
		)
		checker := &stubCancellationChecker{}
		started := make(chan struct{})
		httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
			close(started)
			<-req.Context().Done()
			return nil, req.Context().Err()
		})
		inferenceClient := NewHTTPInferenceClient(httpclient)
		requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
		retryChannel := make(chan pipeline.RetryMessage, 1)
		resultChannel := make(chan asyncapi.ResultMessage, 1)

		ctx, cancel := context.WithCancel(WithCancellationChecker(t.Context(), checker))
		defer cancel()
		go WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, gate)

		emb := newEmb(asyncapi.RequestMessage{
			ID: reqID, Created: time.Now().Unix(), Deadline: time.Now().Add(time.Minute).Unix(),
			Payload: testPayload(map[string]any{"model": "m"}),
		}, "http://localhost:30800/v1/completions", nil)
		emb.RequestToken = token
		requestChannel <- emb

		<-started
		checker.setCancelled(reqID, token, true)

		select {
		case res := <-resultChannel:
			if res.ErrorCode != asyncapi.ErrCodeCancelled {
				t.Fatalf("expected CANCELLED, got %q", res.ErrorCode)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timeout waiting for cancelled result")
		}

		if got := gate.snapshot(); len(got) != 0 {
			t.Fatalf("expected inflight cancellation to skip feedback observation, got %+v", got)
		}
	})

	t.Run("reports_server_error_on_per_attempt_request_timeout", func(t *testing.T) {
		gate := &recordingFeedbackGate{}

		httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
			<-req.Context().Done()
			return nil, req.Context().Err()
		})
		inferenceClient := NewHTTPInferenceClient(httpclient)
		requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
		retryChannel := make(chan pipeline.RetryMessage, 1)
		resultChannel := make(chan asyncapi.ResultMessage, 1)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		// Short per-attempt requestTimeout (150ms) with a far-future caller deadline (1m).
		go WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, 150*time.Millisecond, nil, gate)

		requestChannel <- newEmb(asyncapi.RequestMessage{
			ID: "fb-attempt-timeout", Created: time.Now().Unix(), Deadline: time.Now().Add(time.Minute).Unix(),
			Payload: testPayload(map[string]any{"model": "m"}),
		}, "http://localhost:30800/v1/completions", nil)

		select {
		case <-retryChannel:
		case <-resultChannel:
		case <-time.After(3 * time.Second):
			t.Fatal("timeout waiting for worker completion after per-attempt timeout")
		}

		got := gate.snapshot()
		if len(got) != 1 || !got[0].ServerError || got[0].DroppedReason != "" || got[0].Duration <= 0 {
			t.Fatalf("observed outcomes = %+v, want single ServerError=true outcome with Duration>0", got)
		}
	})

	t.Run("skips_feedback_on_worker_shutdown", func(t *testing.T) {
		gate := &recordingFeedbackGate{}

		started := make(chan struct{})
		httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
			close(started)
			<-req.Context().Done()
			return nil, req.Context().Err()
		})
		inferenceClient := NewHTTPInferenceClient(httpclient)
		requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
		retryChannel := make(chan pipeline.RetryMessage, 1)
		resultChannel := make(chan asyncapi.ResultMessage, 1)

		ctx, cancel := context.WithCancel(t.Context())
		go WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, gate)

		requestChannel <- newEmb(asyncapi.RequestMessage{
			ID: "fb-shutdown", Created: time.Now().Unix(), Deadline: time.Now().Add(time.Minute).Unix(),
			Payload: testPayload(map[string]any{"model": "m"}),
		}, "http://localhost:30800/v1/completions", nil)

		<-started
		cancel()

		select {
		case <-retryChannel:
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting for shutdown retry requeue")
		}

		if got := gate.snapshot(); len(got) != 0 {
			t.Fatalf("expected shutdown abort to skip feedback observation, got %+v", got)
		}
	})

	t.Run("skips_non_context_mid_body_eof_on_cancel_shutdown_and_deadline", func(t *testing.T) {
		for _, mode := range []string{"cancel", "shutdown", "deadline"} {
			t.Run(mode, func(t *testing.T) {
				gate := &recordingFeedbackGate{}
				checker := &stubCancellationChecker{}
				started := make(chan struct{})
				var sent atomic.Bool

				httpclient := NewTestClient(func(req *http.Request) (*http.Response, error) {
					sent.Store(true)
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     make(http.Header),
						Body:       &blockingErrReadCloser{ctx: req.Context(), started: started, err: io.ErrUnexpectedEOF},
					}, nil
				})
				inferenceClient := NewHTTPInferenceClient(httpclient)
				requestChannel := make(chan pipeline.EmbelishedRequestMessage, 1)
				retryChannel := make(chan pipeline.RetryMessage, 1)
				resultChannel := make(chan asyncapi.ResultMessage, 1)

				baseCtx := t.Context()
				if mode == "cancel" {
					baseCtx = WithCancellationChecker(baseCtx, checker)
				}
				ctx, cancel := context.WithCancel(baseCtx)
				defer cancel()
				workerDone := make(chan struct{})
				go func() {
					defer close(workerDone)
					WorkerWithGate(ctx, ctx, pipeline.Characteristics{}, inferenceClient, requestChannel, retryChannel, resultChannel, defaultRequestTimeout, nil, gate)
				}()

				deadline := time.Now().Add(time.Minute).Unix()
				if mode == "deadline" {
					deadline = time.Now().Add(2 * time.Second).Unix()
				}
				emb := newEmb(asyncapi.RequestMessage{
					ID: "fb-eof-" + mode, Created: time.Now().Unix(), Deadline: deadline,
					Payload: testPayload(map[string]any{"model": "m"}),
				}, "http://localhost:30800/v1/completions", nil)
				emb.RequestToken = "tok-eof-" + mode
				requestChannel <- emb

				<-started
				switch mode {
				case "cancel":
					checker.setCancelled(emb.PublicRequest.ReqID(), emb.RequestToken, true)
				case "shutdown":
					cancel()
				}

				if mode == "shutdown" {
					select {
					case <-workerDone:
					case <-time.After(5 * time.Second):
						t.Fatal("timeout waiting for worker shutdown")
					}
				} else {
					select {
					case <-resultChannel:
					case <-retryChannel:
					case <-time.After(5 * time.Second):
						t.Fatal("timeout waiting for worker completion")
					}
				}

				if !sent.Load() {
					t.Fatal("expected HTTP client to be called")
				}
				if got := gate.snapshot(); len(got) != 0 {
					t.Fatalf("mode=%s: expected non-context mid-body EOF to skip feedback observation, got %+v", mode, got)
				}
			})
		}
	})
}

type blockingErrReadCloser struct {
	ctx     context.Context
	started chan struct{}
	once    sync.Once
	err     error
}

func (b *blockingErrReadCloser) Read([]byte) (int, error) {
	b.once.Do(func() { close(b.started) })
	<-b.ctx.Done()
	return 0, b.err
}

func (*blockingErrReadCloser) Close() error { return nil }
