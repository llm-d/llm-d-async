package asyncworker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	asyncapi "github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/internal/feedback"
	uotel "github.com/llm-d/llm-d-async/internal/otel"
	"github.com/llm-d/llm-d-async/pipeline"
	"github.com/llm-d/llm-d-async/pkg/asyncworker/transform"
	"github.com/llm-d/llm-d-async/pkg/metrics"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"sigs.k8s.io/controller-runtime/pkg/log"
	logutil "sigs.k8s.io/gateway-api-inference-extension/pkg/common/observability/logging"
)

const (
	baseDelaySeconds = 2
	maxDelaySeconds  = 60

	// DefaultGateWaitTimeout bounds how long one worker parks a message at a
	// pool gate before recoverably returning it to the broker. It is deliberately
	// independent of the timeout for a downstream inference attempt.
	DefaultGateWaitTimeout            = 5 * time.Minute
	gateWaitInitialBackoff            = 100 * time.Millisecond
	gateWaitMaxBackoff                = 1 * time.Second
	cancellationCheckPollInterval     = 1 * time.Second
	cancellationCheckRetryAfterSecond = 1.0
)

func Worker(consumeCtx, requestCtx context.Context, characteristics pipeline.Characteristics, client asyncapi.InferenceClient, requestChannel chan pipeline.EmbelishedRequestMessage,
	retryChannel chan pipeline.RetryMessage, resultChannel chan asyncapi.ResultMessage, requestTimeout time.Duration, transforms *transform.Chain) {
	WorkerWithGate(consumeCtx, requestCtx, characteristics, client, requestChannel, retryChannel, resultChannel, requestTimeout, transforms, nil)
}

func WorkerWithGate(consumeCtx, requestCtx context.Context, characteristics pipeline.Characteristics, client asyncapi.InferenceClient, requestChannel chan pipeline.EmbelishedRequestMessage,
	retryChannel chan pipeline.RetryMessage, resultChannel chan asyncapi.ResultMessage, requestTimeout time.Duration, transforms *transform.Chain, poolGate pipeline.Gate) {
	WorkerWithGateTimeout(consumeCtx, requestCtx, characteristics, client, requestChannel, retryChannel, resultChannel, requestTimeout, DefaultGateWaitTimeout, transforms, poolGate)
}

// WorkerWithGateTimeout runs a worker with separate downstream-request and
// pool-gate wait timeouts. Expiring gateWaitTimeout requeues the message; only
// the request's own deadline produces a terminal deadline result.
func WorkerWithGateTimeout(consumeCtx, requestCtx context.Context, characteristics pipeline.Characteristics, client asyncapi.InferenceClient, requestChannel chan pipeline.EmbelishedRequestMessage,
	retryChannel chan pipeline.RetryMessage, resultChannel chan asyncapi.ResultMessage, requestTimeout, gateWaitTimeout time.Duration, transforms *transform.Chain, poolGate pipeline.Gate) {

	logger := log.FromContext(requestCtx)
	for {
		select {
		case <-consumeCtx.Done():
			logger.V(logutil.DEFAULT).Info("Worker finishing, draining request channel.")
			idle := time.NewTimer(100 * time.Millisecond)
			defer idle.Stop()
			for {
				select {
				case msg, ok := <-requestChannel:
					if !ok {
						return
					}
					if msg.InternalRequest == nil || msg.PublicRequest == nil {
						continue
					}
					metrics.DecQueueDepth(msg.QueueID, msg.RequestQueueName, msg.WorkerPoolID)
					retryMsg := pipeline.RetryMessage{
						EmbelishedRequestMessage: msg,
						BackoffDurationSeconds:   0,
					}
					// Safe to block: retryWorker is guaranteed to outlive Workers
					// (impl.Shutdown runs after wg.Wait in cmd/main.go).
					retryChannel <- retryMsg
					if !idle.Stop() {
						<-idle.C
					}
					idle.Reset(100 * time.Millisecond)
				case <-idle.C:
					return
				}
			}
		case msg := <-requestChannel:
			if msg.InternalRequest == nil || msg.PublicRequest == nil {
				continue
			}
			queueID := msg.QueueID
			queueName := msg.RequestQueueName
			metrics.DecQueueDepth(queueID, queueName, msg.WorkerPoolID)
			if !msg.IngestionTime.IsZero() {
				metrics.RecordQueueResidenceTime(float64(time.Since(msg.IngestionTime).Milliseconds()), queueID, queueName, msg.WorkerPoolID)
			}

			processMessage := func() {
				if msg.RetryCount == 0 {
					metrics.RecordAsyncReq(queueID, queueName, msg.WorkerPoolID)
				}

				var nextCancellationCheck time.Time

				if emitCancelledResultIfNeeded(requestCtx, logger, retryChannel, resultChannel, msg, &nextCancellationCheck) {
					return
				}

				payloadBytes := validateAndMarshal(requestCtx, resultChannel, msg, transforms)
				if payloadBytes == nil {
					return
				}

				var poolReleases []pipeline.GateReleaseFunc
				defer func() {
					pipeline.ReleaseGateReleases(poolReleases)
				}()

				if poolGate != nil {
					var gateDeadline time.Time
					if gateWaitTimeout > 0 {
						gateDeadline = time.Now().Add(gateWaitTimeout)
					}
					if dline := msg.PublicRequest.ReqDeadline(); dline > 0 {
						if msgDeadline := time.Unix(dline, 0); gateDeadline.IsZero() || msgDeadline.Before(gateDeadline) {
							gateDeadline = msgDeadline
						}
					}
					var gateCtx context.Context
					var cancelGate context.CancelFunc
					if gateDeadline.IsZero() {
						gateCtx, cancelGate = context.WithCancel(requestCtx)
					} else {
						gateCtx, cancelGate = context.WithDeadline(requestCtx, gateDeadline)
					}
					defer cancelGate()

					// Track gate-wait occupancy for autoscaler visibility.
					gateWaiting := false
					defer func() {
						if gateWaiting {
							metrics.DecGateWaiting(queueID, queueName, msg.WorkerPoolID)
						}
					}()

					finishGateContext := func() {
						// Shutdown/drain cancellation and the operational gate-wait
						// timeout are recoverable. Only the request's public deadline
						// is a terminal condition.
						if requestCtx.Err() == nil && requestDeadlineReached(msg.PublicRequest, time.Now()) {
							metrics.RecordExceededDeadlineReq(queueID, queueName, msg.WorkerPoolID)
							select {
							case resultChannel <- asyncapi.NewDeadlineExceededResult(msg.PublicRequest, msg.InternalRouting):
							case <-requestCtx.Done():
							}
							return
						}
						if requestCtx.Err() == nil && errors.Is(gateCtx.Err(), context.DeadlineExceeded) {
							metrics.RecordGateWaitRequeue(queueID, queueName, msg.WorkerPoolID)
						}
						select {
						case retryChannel <- pipeline.RetryMessage{
							EmbelishedRequestMessage: msg,
							BackoffDurationSeconds:   0,
						}:
						case <-requestCtx.Done():
							// retryWorker outlives workers during normal shutdown, so
							// preserve the message even after requestCtx is cancelled.
							retryChannel <- pipeline.RetryMessage{
								EmbelishedRequestMessage: msg,
								BackoffDurationSeconds:   0,
							}
						}
					}

					var verdict pipeline.Verdict
					var err error
					var waitRecorded bool
					gateWaitBackoff := gateWaitInitialBackoff
					for {
						if emitCancelledResultIfNeeded(requestCtx, logger, retryChannel, resultChannel, msg, &nextCancellationCheck) {
							return
						}

						verdict, err = poolGate.Apply(gateCtx, msg.InternalRequest, &poolReleases)
						if err != nil {
							if errors.Is(err, context.DeadlineExceeded) || gateCtx.Err() != nil {
								finishGateContext()
								return
							}
							metrics.RecordGateDecision(metrics.ReasonError, "", "", msg.WorkerPoolID)
							select {
							case resultChannel <- asyncapi.NewErrorResult(msg.PublicRequest, msg.InternalRouting, asyncapi.ErrCodeGateError, fmt.Sprintf("Pool gating error: %s", err.Error())):
							case <-requestCtx.Done():
							}
							return
						}

						if verdict.Action == pipeline.ActionContinue {
							if gateWaiting {
								metrics.DecGateWaiting(queueID, queueName, msg.WorkerPoolID)
								gateWaiting = false
							}
							break
						}

						if verdict.Action == pipeline.ActionDrop {
							metrics.RecordGateDecision(metrics.ReasonDropped, "", "", msg.WorkerPoolID)
							var resultMsg asyncapi.ResultMessage
							if verdict.Result != nil {
								resultMsg = *verdict.Result
							} else {
								resultMsg = asyncapi.NewGateDroppedResult(msg.PublicRequest, msg.InternalRouting)
							}
							select {
							case resultChannel <- resultMsg:
							case <-requestCtx.Done():
							}
							return
						}

						if verdict.Action == pipeline.ActionRefuse {
							metrics.RecordGateDecision(gateDecisionReason(verdict), "", "", msg.WorkerPoolID)
							select {
							case retryChannel <- pipeline.RetryMessage{
								EmbelishedRequestMessage: msg,
								BackoffDurationSeconds:   0,
							}:
							case <-requestCtx.Done():
							}
							return
						}

						// ActionWait: park/wait and retry in-memory
						if verdict.Action == pipeline.ActionWait {
							if !waitRecorded {
								metrics.RecordGateDecision(gateDecisionReason(verdict), "", "", msg.WorkerPoolID)
								waitRecorded = true
							}
							if !gateWaiting {
								metrics.IncGateWaiting(queueID, queueName, msg.WorkerPoolID)
								gateWaiting = true
							}
							waitTimer := time.NewTimer(jitteredGateWait(gateWaitBackoff))
							select {
							case <-gateCtx.Done():
								if !waitTimer.Stop() {
									select {
									case <-waitTimer.C:
									default:
									}
								}
								finishGateContext()
								return
							case <-waitTimer.C:
								gateWaitBackoff = nextGateWaitBackoff(gateWaitBackoff)
							}
						}
					}
				}

				if emitCancelledResultIfNeeded(requestCtx, logger, retryChannel, resultChannel, msg, &nextCancellationCheck) {
					return
				}

				metrics.IncInflight(queueID, queueName, msg.WorkerPoolID)
				defer metrics.DecInflight(queueID, queueName, msg.WorkerPoolID)

				sendInferenceRequest := func() {
					reqCtx := requestCtx
					if md := msg.PublicRequest.ReqMetadata(); len(md) > 0 {
						reqCtx = otel.GetTextMapPropagator().Extract(reqCtx, propagation.MapCarrier(md))
					}

					spanAttrs := []attribute.KeyValue{
						attribute.String(uotel.AttrRequestID, msg.PublicRequest.ReqID()),
						attribute.String(uotel.LegacyAttrRequestID, msg.PublicRequest.ReqID()),
						attribute.Int(uotel.AttrRetryCount, msg.RetryCount),
						attribute.Int(uotel.LegacyAttrRetryCount, msg.RetryCount),
					}
					model := msg.PublicRequest.ReqModel()
					if model != "" {
						spanAttrs = append(spanAttrs, attribute.String(uotel.AttrRequestModel, model))
					}
					if queueID != "" {
						spanAttrs = append(spanAttrs,
							attribute.String(uotel.AttrQueueID, queueID),
							attribute.String(uotel.LegacyAttrQueueID, queueID),
						)
					}
					if queueName != "" {
						spanAttrs = append(spanAttrs,
							attribute.String(uotel.AttrQueueName, queueName),
							attribute.String(uotel.LegacyAttrQueueName, queueName),
						)
					}
					reqCtx, span := uotel.StartSpan(reqCtx, "process-request",
						trace.WithAttributes(spanAttrs...),
					)
					defer span.End()
					reqCtx = uotel.LoggerWithSpanContext(reqCtx, span)
					logger := log.FromContext(reqCtx)
					if model == "" && span.IsRecording() {
						if fromPayload := payloadModel(msg.PublicRequest.ReqPayload()); fromPayload != "" {
							span.SetAttributes(attribute.String(uotel.AttrRequestModel, fromPayload))
						}
					}

					spanCtx := reqCtx
					reqDeadline := time.Now().Add(requestTimeout)
					if dline := msg.PublicRequest.ReqDeadline(); dline > 0 {
						if msgDeadline := time.Unix(dline, 0); msgDeadline.Before(reqDeadline) {
							reqDeadline = msgDeadline
						}
					}
					reqCtx, cancel := context.WithDeadline(reqCtx, reqDeadline)
					defer cancel()

					// Apply the request body-transform chain. If a transform handles
					// the message we send its body and Content-Type; otherwise the
					// default JSON payload is sent unchanged. Transforms run under
					// reqCtx, so their I/O ends at the attempt deadline. If a cancellation
					// checker is available, the worker also cancels the transform context
					// when the producer cancels the request. A transform error carrying a
					// InferenceError category is retried like a retryable send
					// failure; any other error is fatal.
					sendPayload := payloadBytes
					sendHeaders := msg.HttpHeaders
					transformCtx, stopTransformCancellationWatch := watchInflightCancellation(reqCtx, logger, msg)
					body, contentType, handled, terr := transforms.ApplyContext(transformCtx, payloadBytes, msg.PublicRequest.ReqMetadata(), msg.RequestURL)
					cancelledDuringTransform := stopTransformCancellationWatch()
					if cancelledDuringTransform {
						select {
						case resultChannel <- asyncapi.NewCancelledResult(msg.PublicRequest, msg.InternalRouting):
						case <-requestCtx.Done():
						}
						return
					}
					if terr != nil {
						if requestCtx.Err() != nil {
							// Shutdown interrupted the transform: re-enqueue without
							// counting an attempt, as for an interrupted send.
							retryChannel <- pipeline.RetryMessage{EmbelishedRequestMessage: msg}
							return
						}
						if errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
							// reqCtx ends at the earlier of request-timeout (one
							// attempt) and the request's own deadline. Only the
							// deadline ends the request; when the attempt timeout
							// fired first, retry, as #584 does for a timed-out send.
							// terr is not recorded: once ctx is done, a plugin may
							// return a raw SDK error.
							if requestDeadlineReached(msg.PublicRequest, time.Now()) {
								span.RecordError(errors.New("request transform did not finish before the request deadline"))
								span.SetStatus(codes.Error, "request transform hit the request deadline")
								metrics.RecordExceededDeadlineReq(queueID, queueName, msg.WorkerPoolID)
								select {
								case resultChannel <- asyncapi.NewDeadlineExceededResult(msg.PublicRequest, msg.InternalRouting):
								case <-requestCtx.Done():
								}
								return
							}
							span.RecordError(errors.New("request transform did not finish before request-timeout"))
							span.SetStatus(codes.Error, "request transform hit request-timeout; retrying")
							span.SetAttributes(
								attribute.String(uotel.AttrErrorCategory, string(asyncapi.ErrCategoryServer)),
								attribute.String(uotel.LegacyAttrErrorCategory, string(asyncapi.ErrCategoryServer)),
							)
							logger.V(logutil.DEBUG).Info("Retrying request after the transform hit request-timeout", "id", msg.PublicRequest.ReqID())
							retryMessage(requestCtx, msg, retryChannel, resultChannel, 0, asyncapi.InferenceResponse{})
							return
						}
						summary := transformErrorSummary(terr)
						category := asyncapi.ErrCategoryInvalidReq
						var inferenceErr asyncapi.InferenceError
						if errors.As(terr, &inferenceErr) {
							category = inferenceErr.Category()
						}
						span.RecordError(errors.New(summary))
						span.SetAttributes(
							attribute.String(uotel.AttrErrorCategory, string(category)),
							attribute.String(uotel.LegacyAttrErrorCategory, string(category)),
						)
						if !category.Fatal() {
							span.SetStatus(codes.Error, "request transform failed; retrying")
							// As on the send path: a store answering "slow down"
							// counts as a shed request.
							if category.Sheddable() {
								metrics.RecordSheddedReq(queueID, queueName, msg.WorkerPoolID)
							}
							logger.V(logutil.DEBUG).Info("Retrying request after a transform error", "id", msg.PublicRequest.ReqID(), "error", summary)
							var retryAfter time.Duration
							var clientErr *asyncapi.ClientError
							if errors.As(terr, &clientErr) {
								retryAfter = clientErr.RetryAfter
							}
							retryMessage(requestCtx, msg, retryChannel, resultChannel, retryAfter, asyncapi.InferenceResponse{})
							return
						}
						span.SetStatus(codes.Error, "request transform failed")
						metrics.RecordFailedReq(queueID, queueName, msg.WorkerPoolID)
						select {
						case resultChannel <- asyncapi.NewErrorResult(msg.PublicRequest, msg.InternalRouting, transformResultCode(category), "Failed to transform request body: "+summary):
						case <-requestCtx.Done():
						}
						return
					}
					if handled {
						sendPayload = body
						sendHeaders = headersWithContentType(msg.HttpHeaders, contentType)
					}

					if emitCancelledResultIfNeeded(requestCtx, logger, retryChannel, resultChannel, msg, &nextCancellationCheck) {
						return
					}

					logger.V(logutil.DEBUG).Info("Sending inference request", "url", msg.RequestURL)
					metrics.RecordDispatchedReq(queueID, queueName, msg.WorkerPoolID)
					inferenceStart := time.Now()
					sendCtx, stopCancellationWatch := watchInflightCancellation(reqCtx, logger, msg)
					resp, err := client.SendRequest(sendCtx, msg.RequestURL, sendHeaders, sendPayload)
					cancelledInFlight := stopCancellationWatch()
					observePoolFeedback(poolGate, msg, inferenceStart, resp, err, requestCtx, reqCtx, cancelledInFlight)
					metrics.RecordInferenceLatency(reqCtx, float64(time.Since(inferenceStart).Milliseconds()), queueID, queueName, msg.WorkerPoolID)

					if err == nil {
						// SendRequest treats 3xx as success too, so token
						// recording and response transforms are gated on a
						// strict 2xx: only real completions are rewritten.
						if resp.StatusCode >= 200 && resp.StatusCode < 300 {
							inputTokens, outputTokens, hasUsage := ParseUsage(resp.Body, msg.RequestURL)
							// A response plugin error is fatal: the inference call
							// already succeeded. The response transform gets its own
							// request-timeout budget bounded by the request's own
							// deadline so a slow inference call does not starve it.
							// Only a context error on an expired deadline triggers a
							// retry or DEADLINE_EXCEEDED; a deterministic plugin error
							// is published as INFERENCE_ERROR. As on the send path,
							// shutdown takes precedence over producer cancellation,
							// and a successful transform wins over a producer
							// cancellation noticed meanwhile.
							if transforms.ResponseLen() > 0 {
								respDeadline := time.Now().Add(requestTimeout)
								if dline := msg.PublicRequest.ReqDeadline(); dline > 0 {
									if msgDeadline := time.Unix(dline, 0); msgDeadline.Before(respDeadline) {
										respDeadline = msgDeadline
									}
								}
								responseBaseCtx, cancelResponse := context.WithDeadline(spanCtx, respDeadline)
								responseCtx, stopResponseCancellationWatch := watchInflightCancellation(responseBaseCtx, logger, msg)
								body, contentType, handled, terr := transforms.ApplyResponse(responseCtx, transform.ResponseInput{
									Body:        resp.Body,
									ContentType: resp.ContentType,
									StatusCode:  resp.StatusCode,
									RequestURL:  msg.RequestURL,
									Metadata:    maps.Clone(msg.PublicRequest.ReqMetadata()),
								})
								cancelledDuringResponse := stopResponseCancellationWatch()
								cancelResponse()
								if terr != nil {
									if requestCtx.Err() != nil {
										// Safe to block: retryWorker is guaranteed to outlive Workers
										// (flow.Shutdown runs after wg.Wait in pkg/server/runner.go).
										retryChannel <- pipeline.RetryMessage{EmbelishedRequestMessage: msg}
										return
									}
									if cancelledDuringResponse {
										select {
										case resultChannel <- asyncapi.NewCancelledResult(msg.PublicRequest, msg.InternalRouting):
										case <-requestCtx.Done():
										}
										return
									}
									if errors.Is(responseBaseCtx.Err(), context.DeadlineExceeded) && (errors.Is(terr, context.DeadlineExceeded) || errors.Is(terr, context.Canceled)) {
										// As for request transforms, terr is not recorded: once
										// ctx is done, a plugin may return a raw SDK error.
										if requestDeadlineReached(msg.PublicRequest, time.Now()) {
											span.RecordError(errors.New("response transform did not finish before the request deadline"))
											span.SetStatus(codes.Error, "response transform hit the request deadline")
											metrics.RecordExceededDeadlineReq(queueID, queueName, msg.WorkerPoolID)
											select {
											case resultChannel <- asyncapi.NewDeadlineExceededResult(msg.PublicRequest, msg.InternalRouting):
											case <-requestCtx.Done():
											}
											return
										}
										span.RecordError(errors.New("response transform did not finish before request-timeout"))
										span.SetStatus(codes.Error, "response transform hit request-timeout; retrying")
										span.SetAttributes(
											attribute.String(uotel.AttrErrorCategory, string(asyncapi.ErrCategoryServer)),
											attribute.String(uotel.LegacyAttrErrorCategory, string(asyncapi.ErrCategoryServer)),
										)
										logger.V(logutil.DEBUG).Info("Retrying request after the response transform hit request-timeout", "id", msg.PublicRequest.ReqID())
										retryMessage(requestCtx, msg, retryChannel, resultChannel, 0, asyncapi.InferenceResponse{})
										return
									}
									summary := transformErrorSummary(terr)
									category := asyncapi.ErrCategoryParse
									var inferenceErr asyncapi.InferenceError
									if errors.As(terr, &inferenceErr) {
										category = inferenceErr.Category()
									}
									span.RecordError(errors.New(summary))
									span.SetStatus(codes.Error, "response transform failed")
									span.SetAttributes(
										attribute.String(uotel.AttrErrorCategory, string(category)),
										attribute.String(uotel.LegacyAttrErrorCategory, string(category)),
									)
									metrics.RecordFailedReq(queueID, queueName, msg.WorkerPoolID)
									select {
									case resultChannel <- asyncapi.NewErrorResult(msg.PublicRequest, msg.InternalRouting, asyncapi.ErrCodeInferenceError, fmt.Sprintf("Failed to transform response body: %s", summary)):
									case <-requestCtx.Done():
									}
									return
								}
								if handled {
									resp.Body = body
									if contentType != "" {
										resp.ContentType = contentType
									}
								}
							}
							if hasUsage {
								metrics.RecordTokens(inputTokens, outputTokens, queueID, queueName, msg.WorkerPoolID)
							}
						}
						metrics.RecordSuccessfulReq(queueID, queueName, msg.WorkerPoolID)
						select {
						case resultChannel <- asyncapi.NewResponseResult(msg.PublicRequest, msg.InternalRouting, *resp):
						case <-requestCtx.Done():
						}
						return
					}

					if requestCtx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
						_, bgSpan := uotel.DetachedContext(reqCtx, "re-enqueue")
						bgSpan.SetAttributes(
							attribute.String(uotel.AttrRequestID, msg.PublicRequest.ReqID()),
							attribute.String(uotel.LegacyAttrRequestID, msg.PublicRequest.ReqID()),
						)
						defer bgSpan.End()
						retryChannel <- pipeline.RetryMessage{
							EmbelishedRequestMessage: msg,
							BackoffDurationSeconds:   0,
						}
						return
					}

					// The request was cancelled by its producer while inference was
					// executing. A terminal response that arrived first was already
					// returned above; otherwise surface CANCELLED and do not retry.
					if cancelledInFlight {
						select {
						case resultChannel <- asyncapi.NewCancelledResult(msg.PublicRequest, msg.InternalRouting):
						case <-requestCtx.Done():
						}
						return
					}

					// The send was aborted by the request's own deadline (not a
					// process shutdown): surface DEADLINE_EXCEEDED so callers
					// can distinguish a timed-out request from an inference
					// failure. This happens whenever the deadline expires
					// while the request is queued or executing downstream.
					// reqCtx is also bounded by request-timeout, which only caps
					// one attempt: when that fires first the request still has
					// time left, so it falls through to the retry path below.
					if errors.Is(reqCtx.Err(), context.DeadlineExceeded) && requestDeadlineReached(msg.PublicRequest, time.Now()) {
						metrics.RecordExceededDeadlineReq(queueID, queueName, msg.WorkerPoolID)
						select {
						case resultChannel <- asyncapi.NewDeadlineExceededResult(msg.PublicRequest, msg.InternalRouting):
						case <-requestCtx.Done():
						}
						return
					}

					var inferenceErr asyncapi.InferenceError
					if !errors.As(err, &inferenceErr) || inferenceErr.Category().Fatal() {
						span.RecordError(err)
						span.SetStatus(codes.Error, "inference request failed")
						span.SetAttributes(
							attribute.String(uotel.AttrErrorCategory, inferenceErrorCategory(err)),
							attribute.String(uotel.LegacyAttrErrorCategory, inferenceErrorCategory(err)),
						)
						metrics.RecordFailedReq(queueID, queueName, msg.WorkerPoolID)

						var resultMsg asyncapi.ResultMessage
						if resp != nil && resp.StatusCode > 0 {
							resultMsg = asyncapi.NewResponseResult(msg.PublicRequest, msg.InternalRouting, *resp)
						} else {
							resultMsg = asyncapi.NewErrorResult(msg.PublicRequest, msg.InternalRouting,
								asyncapi.ErrCodeInferenceError,
								fmt.Sprintf("Failed to send request to inference: %s", err.Error()))
						}
						select {
						case resultChannel <- resultMsg:
						case <-requestCtx.Done():
						}
						return
					}

					if inferenceErr.Category().Sheddable() {
						metrics.RecordSheddedReq(queueID, queueName, msg.WorkerPoolID)
					}
					span.SetAttributes(
						attribute.String(uotel.AttrErrorCategory, string(inferenceErr.Category())),
						attribute.String(uotel.LegacyAttrErrorCategory, string(inferenceErr.Category())),
					)
					var retryAfter time.Duration
					var clientErr *asyncapi.ClientError
					if errors.As(err, &clientErr) {
						retryAfter = clientErr.RetryAfter
					}
					var lastResp asyncapi.InferenceResponse
					if resp != nil {
						lastResp = *resp
					}
					retryMessage(requestCtx, msg, retryChannel, resultChannel, retryAfter, lastResp)
				}
				sendInferenceRequest()
			}
			processMessage()
		}
	}
}

func observePoolFeedback(
	poolGate pipeline.Gate,
	msg pipeline.EmbelishedRequestMessage,
	sentAt time.Time,
	resp *asyncapi.InferenceResponse,
	err error,
	requestCtx, reqCtx context.Context,
	cancelledInFlight bool,
) {
	if poolGate == nil || msg.InternalRequest == nil {
		return
	}
	obs, ok := poolGate.(feedback.Observer)
	if !ok {
		return
	}
	out := feedback.DispatchOutcome{
		Duration: time.Since(sentAt),
	}
	var clientErr *asyncapi.ClientError
	hasClientErr := errors.As(err, &clientErr)
	incompleteResponse := (resp == nil || (hasClientErr && clientErr.RawError != nil)) &&
		(!hasClientErr || clientErr.ErrorCategory != asyncapi.ErrCategoryInvalidReq)
	if err != nil && incompleteResponse {
		if requestCtx.Err() != nil || cancelledInFlight {
			return
		}
		if errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
			if requestDeadlineReached(msg.PublicRequest, time.Now()) {
				return
			}
			out.ServerError = true
			obs.ObserveOutcome(msg.InternalRequest, sentAt, out)
			return
		}
	}
	if resp != nil {
		out.StatusCode = resp.StatusCode
		out.QueueDuration = resp.FlowQueueDuration
	}
	if hasClientErr {
		if out.StatusCode == 0 {
			out.StatusCode = clientErr.StatusCode
		}
		out.DroppedReason = clientErr.DroppedReason
		out.RetryAfter = clientErr.RetryAfter
		out.ServerError = clientErr.ErrorCategory == asyncapi.ErrCategoryServer
	} else if err != nil {
		var infErr asyncapi.InferenceError
		if errors.As(err, &infErr) {
			out.ServerError = infErr.Category() == asyncapi.ErrCategoryServer
		}
	}
	obs.ObserveOutcome(msg.InternalRequest, sentAt, out)
}

func requestDeadlineReached(request asyncapi.Request, now time.Time) bool {
	if request == nil || request.ReqDeadline() <= 0 {
		return false
	}
	return !now.Before(time.Unix(request.ReqDeadline(), 0))
}

func nextGateWaitBackoff(current time.Duration) time.Duration {
	if current >= gateWaitMaxBackoff/2 {
		return gateWaitMaxBackoff
	}
	return current * 2
}

func jitteredGateWait(backoff time.Duration) time.Duration {
	half := backoff / 2
	return half + time.Duration(rand.Float64()*float64(backoff-half)) // #nosec G404 -- non-security jitter, crypto/rand unnecessary
}

// parsing and validating payload. On failure puts an error msg on the result-channel and returns nil
func validateAndMarshal(ctx context.Context, resultChannel chan asyncapi.ResultMessage, msg pipeline.EmbelishedRequestMessage, transforms *transform.Chain) []byte {
	if msg.PublicRequest == nil {
		return nil
	}
	queueID := msg.QueueID
	queueName := msg.RequestQueueName
	r := msg.PublicRequest
	deadline := r.ReqDeadline()
	if deadline <= 0 {
		metrics.RecordFailedReq(queueID, queueName, msg.WorkerPoolID)
		select {
		case resultChannel <- asyncapi.NewErrorResult(r, msg.InternalRouting, asyncapi.ErrCodeInvalidRequest, "Failed: deadline is missing or invalid (Unix seconds)."):
		case <-ctx.Done():
		}
		return nil
	}

	if deadline < time.Now().Unix() {
		metrics.RecordExceededDeadlineReq(queueID, queueName, msg.WorkerPoolID)
		select {
		case resultChannel <- asyncapi.NewDeadlineExceededResult(r, msg.InternalRouting):
		case <-ctx.Done():
		}
		return nil
	}

	payloadBytes := []byte(r.ReqPayload())
	if len(payloadBytes) == 0 {
		payloadBytes = []byte("null")
	}

	// Pre-dispatch transform validation (e.g. signed object URL expiry). A
	// validation failure is fatal/non-retryable, so we surface an error result
	// rather than re-enqueue. A nil chain validates successfully.
	if err := transforms.Validate(payloadBytes, r.ReqMetadata(), deadline); err != nil {
		metrics.RecordFailedReq(queueID, queueName, msg.WorkerPoolID)
		select {
		case resultChannel <- asyncapi.NewErrorResult(r, msg.InternalRouting, asyncapi.ErrCodeInvalidRequest, fmt.Sprintf("Failed to validate request for transform: %s", err.Error())):
		case <-ctx.Done():
		}
		return nil
	}

	return payloadBytes
}

// retryMessage re-enqueues the request for another attempt, or emits a final
// result if the deadline cannot accommodate another retry.
//
// lastResp carries the most recent HTTP response (if any) so that when retries
// are exhausted the actual HTTP status/body is surfaced rather than a generic
// "deadline exceeded" non-HTTP error.
func retryMessage(ctx context.Context, msg pipeline.EmbelishedRequestMessage, retryChannel chan pipeline.RetryMessage, resultChannel chan asyncapi.ResultMessage, retryAfter time.Duration, lastResp asyncapi.InferenceResponse) {
	if msg.PublicRequest == nil {
		return
	}
	queueID := msg.QueueID
	queueName := msg.RequestQueueName
	deadline := msg.PublicRequest.ReqDeadline()
	secondsToDeadline := deadline - time.Now().Unix()
	if secondsToDeadline <= 0 {
		metrics.RecordExceededDeadlineReq(queueID, queueName, msg.WorkerPoolID)
		select {
		case resultChannel <- deadlineExhaustedResult(msg, lastResp):
		case <-ctx.Done():
		}
		return
	}

	finalDuration := expBackoffDuration(msg.RetryCount+1, int(secondsToDeadline))
	// Honor server-specified Retry-After when it exceeds the computed backoff,
	// clamped to half the remaining deadline: the server's estimate must not
	// decide a message's fate on its own, so a wrong projection costs at most
	// half the budget and the backoff ladder keeps the rest.
	if retryAfterSec := retryAfter.Seconds(); retryAfterSec > finalDuration {
		clamped := math.Min(retryAfterSec, float64(secondsToDeadline)/2)
		// Max keeps the backoff floor when the deadline is nearly spent;
		// jitter de-synchronizes messages rejected by the same event.
		finalDuration = math.Max(finalDuration, clamped*(1+rand.Float64()/4)) // #nosec G404 -- non-security jitter, crypto/rand unnecessary
	}
	// Both arms keep finalDuration strictly under secondsToDeadline — the
	// backoff arm jitters below min(maxDelaySeconds, secondsToDeadline), and
	// the Retry-After arm is at most 0.625×secondsToDeadline (half the
	// deadline, jittered up by <25%) — so the retry always lands before the
	// deadline. The expiry check at the top of this function is therefore the
	// only path that gives up on a message.

	msg.RetryCount++
	metrics.RecordRetry(queueID, queueName, msg.WorkerPoolID)
	select {
	case retryChannel <- pipeline.RetryMessage{
		EmbelishedRequestMessage: msg,
		BackoffDurationSeconds:   finalDuration,
	}:
	case <-ctx.Done():
	}
}

// deadlineExhaustedResult returns the appropriate result message when retries
// are exhausted. If we have a last HTTP response, surface it (preserving the
// actual status/body). Otherwise emit a non-HTTP deadline-exceeded error.
func deadlineExhaustedResult(msg pipeline.EmbelishedRequestMessage, lastResp asyncapi.InferenceResponse) asyncapi.ResultMessage {
	if lastResp.StatusCode > 0 {
		return asyncapi.NewResponseResult(msg.PublicRequest, msg.InternalRouting, lastResp)
	}
	return asyncapi.NewDeadlineExceededResult(msg.PublicRequest, msg.InternalRouting)
}

// transformResultCode maps a terminal transform failure to a public result code.
func transformResultCode(category asyncapi.ErrorCategory) string {
	switch category {
	case "", asyncapi.ErrCategoryInvalidReq:
		return asyncapi.ErrCodeInvalidRequest
	case asyncapi.ErrCategoryAuth:
		return asyncapi.ErrCodeAuthError
	case asyncapi.ErrCategoryParse:
		return asyncapi.ErrCodeParseError
	default:
		return asyncapi.ErrCodeInferenceError
	}
}

// transformErrorSummary describes a transform error for the error result, the
// span and the log. A ClientError contributes its category and its own message,
// keeping any prefix the chain or plugin wrapped around it, but not the raw
// cause it carries: storage SDK errors can include response bodies and URLs.
// Any other error is reported as it is.
func transformErrorSummary(err error) string {
	var clientErr *asyncapi.ClientError
	if !errors.As(err, &clientErr) {
		return err.Error()
	}
	prefix := ""
	if full, inner := err.Error(), clientErr.Error(); strings.HasSuffix(full, inner) {
		prefix = strings.TrimSuffix(full, inner)
	}
	return fmt.Sprintf("%s%s: %s", prefix, clientErr.ErrorCategory, clientErr.Message)
}

// headersWithContentType returns a copy of headers with Content-Type set to
// contentType, replacing all case-insensitive spellings of the header. The
// original map is not mutated, so the per-message headers stay intact across
// retries.
func headersWithContentType(headers map[string]string, contentType string) map[string]string {
	out := make(map[string]string, len(headers)+1)
	for k, v := range headers {
		if !strings.EqualFold(k, "Content-Type") {
			out[k] = v
		}
	}
	out["Content-Type"] = contentType
	return out
}

func inferenceErrorCategory(err error) string {
	var inferenceErr asyncapi.InferenceError
	if errors.As(err, &inferenceErr) {
		return string(inferenceErr.Category())
	}
	return string(asyncapi.ErrCategoryUnknown)
}

func emitCancelledResultIfNeeded(
	ctx context.Context,
	logger logr.Logger,
	retryChannel chan pipeline.RetryMessage,
	resultChannel chan asyncapi.ResultMessage,
	msg pipeline.EmbelishedRequestMessage,
	nextCheck *time.Time,
) bool {
	if msg.PublicRequest == nil {
		return false
	}
	now := time.Now()
	if nextCheck != nil && !nextCheck.IsZero() && now.Before(*nextCheck) {
		return false
	}
	checker := cancellationCheckerFromContext(ctx)
	if checker == nil {
		return false
	}
	cancelled, err := checker.IsCancelled(ctx, msg.PublicRequest.ReqID(), msg.RequestToken)
	if nextCheck != nil {
		*nextCheck = now.Add(cancellationCheckPollInterval)
	}
	if err != nil {
		retry := pipeline.RetryMessage{
			EmbelishedRequestMessage: msg,
			BackoffDurationSeconds:   cancellationCheckRetryAfterSecond,
		}
		if ctx.Err() != nil {
			// Shutdown cancelled ctx, so the check failed for that reason. Send the
			// retry directly; selecting on ctx.Done() here could drop the request.
			// The retry worker outlives this worker.
			retry.BackoffDurationSeconds = 0
			retryChannel <- retry
			return true
		}
		logger.Error(err, "Failed to check request cancellation", "id", msg.PublicRequest.ReqID())
		select {
		case retryChannel <- retry:
		case <-ctx.Done():
		}
		return true
	}
	if !cancelled {
		return false
	}
	select {
	case resultChannel <- asyncapi.NewCancelledResult(msg.PublicRequest, msg.InternalRouting):
	case <-ctx.Done():
	}
	return true
}

// watchInflightCancellation polls the request's cancellation marker while its
// transform and inference request are executing. It cancels the returned context
// once the marker for this request generation appears. The returned stop
// function ends polling and reports whether the watcher cancelled the operation.
// Without a cancellation checker, ctx is returned unchanged.
func watchInflightCancellation(ctx context.Context, logger logr.Logger, msg pipeline.EmbelishedRequestMessage) (context.Context, func() bool) {
	checker := cancellationCheckerFromContext(ctx)
	if checker == nil || msg.PublicRequest == nil {
		return ctx, func() bool { return false }
	}
	sendCtx, cancel := context.WithCancel(ctx)
	var cancelled atomic.Bool
	go func() {
		ticker := time.NewTicker(cancellationCheckPollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-sendCtx.Done():
				return
			case <-ticker.C:
			}
			isCancelled, err := checker.IsCancelled(sendCtx, msg.PublicRequest.ReqID(), msg.RequestToken)
			if sendCtx.Err() != nil {
				// The send already finished or was aborted while the lookup
				// ran, so its answer no longer matters.
				return
			}
			if err != nil {
				// Fail open: a lookup error must not abort a request that may
				// still complete. The next tick checks again.
				logger.V(logutil.DEBUG).Info("Failed to check in-flight request cancellation", "id", msg.PublicRequest.ReqID(), "err", err)
				continue
			}
			if isCancelled {
				cancelled.Store(true)
				cancel()
				return
			}
		}
	}()
	// Stop does not wait for a lookup still in flight: the Redis client does
	// not abort a command on context cancellation by default, so waiting would
	// let a slow Redis delay the result of a send that already finished. The
	// flag is set before the watcher cancels the send, so it is reliable here.
	return sendCtx, func() bool {
		cancel()
		return cancelled.Load()
	}
}

// https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/
func expBackoffDuration(retryCount int, secondsToDeadline int) float64 {
	if secondsToDeadline <= 0 {
		return 0
	}

	capLevel := math.Min(float64(maxDelaySeconds), float64(secondsToDeadline))

	// exponential growth with cap
	backoff := float64(baseDelaySeconds) * math.Pow(2, float64(retryCount))
	temp := math.Min(capLevel, backoff)

	if temp <= 0 {
		return 0
	}

	// equal jitter: [temp/2, temp)
	half := temp / 2
	return half + rand.Float64()*half // #nosec G404 -- non-security jitter, crypto/rand unnecessary
}

func payloadModel(payload json.RawMessage) string {
	var p struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal(payload, &p); err != nil {
		return ""
	}
	return p.Model
}

// gateDecisionReason maps a Refuse or Wait verdict to the reason label of
// async_gate_decisions_total: the reason the gate set, or gate_closed when the
// gate did not say. The message's classification plays no part: an overflow
// request refused by a saturation gate is a closed gate, not an exhausted quota.
func gateDecisionReason(verdict pipeline.Verdict) string {
	if verdict.Reason != "" {
		return verdict.Reason
	}
	return metrics.ReasonGateClosed
}
