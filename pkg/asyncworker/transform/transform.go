// Package transform defines the body-transform extension points: typed plugin
// capabilities that let providers rewrite the outgoing HTTP body at dispatch
// time (e.g. from OpenAI-style JSON into multipart/form-data) and the response
// body before it is published as a result, based on per-message metadata, while
// leaving the default path untouched when no plugin applies.
//
// It builds on the generic plugin framework in pkg/plugins (EPP-style Plugin,
// Registry, Handle). Concrete transforms (such as a gcs_uri multipart provider)
// are separate plugins that register a factory under their own type.
package transform

import (
	"context"

	"github.com/llm-d/llm-d-async/pkg/plugins"
)

// RequestTransform is a dispatch-time body-transform plugin. The worker invokes
// the configured chain after marshalling the request payload and before sending
// it to the inference backend. A plugin that does not recognize a message
// returns handled=false from Transform, preserving the default JSON path.
//
// Several plugins can serve the same endpoint, and the chain does not decide
// which one owns a request: it runs every plugin's Validate, then Transform
// until one handles the request, and an error from either stops the chain
// (a Validate error fails the request; a Transform error is retried or fails
// it, depending on its category).
// So each plugin claims only the requests it owns: a request it owns carries
// the payload field the plugin reads (for example gcs_uri or file), and, when
// two plugins read the same field, matches the plugin's configuration (for
// example its providers list). For any other request a plugin returns nil
// from Validate and handled=false with no error from Transform, so the next
// plugin in the chain gets it. Errors are only for requests the plugin has
// claimed.
type RequestTransform interface {
	plugins.Plugin

	// Validate runs before dispatch. It returns a non-nil error to reject the
	// message outright (the worker treats this as fatal/non-retryable) — for
	// example, a signed object URL that expires before reqDeadline. Plugins that
	// do not recognize the message must return nil.
	//
	// reqDeadline is the request deadline in Unix seconds.
	Validate(payload []byte, metadata map[string]string, reqDeadline int64) error

	// Transform optionally rewrites the outgoing body. When it recognizes the
	// message it returns the new body, the Content-Type to set on the request,
	// and handled=true. Otherwise it returns handled=false and the default JSON
	// body is used unchanged.
	//
	// An error whose chain contains an api.InferenceError with a retryable
	// category (RATE_LIMIT, SERVER_ERROR) makes the worker retry the message
	// with backoff. AUTH_ERROR and PARSE_ERROR produce result codes of the
	// same name. INVALID_REQ or a missing category yields INVALID_REQUEST.
	// Other categories yield INFERENCE_ERROR.
	Transform(payload []byte, metadata map[string]string) (body []byte, contentType string, handled bool, err error)
}

// ContextTransform is an optional interface a RequestTransform may also
// implement, like the ...Context interfaces in database/sql/driver. When a
// plugin implements it, the chain calls TransformContext instead of Transform,
// so existing plugins keep working unchanged.
type ContextTransform interface {
	// TransformContext behaves like Transform, with two additions. ctx ends
	// at the dispatch attempt's deadline, the earlier of request-timeout and
	// the request's own deadline, and is cancelled on shutdown or when the
	// producer cancels the request; any I/O the
	// transform does (e.g. fetching an object) must honor it. A check against
	// the request's own deadline (e.g. a signed URL's expiry) cannot rely on
	// ctx.Deadline() alone. requestURL is the full URL the request will be
	// sent to, so a transform can recognize messages by endpoint path.
	TransformContext(ctx context.Context, payload []byte, metadata map[string]string, requestURL string) (body []byte, contentType string, handled bool, err error)
}

// ResponseInput is what a ResponseTransform sees of a response. It is a struct
// so fields can be added without changing the interface.
type ResponseInput struct {
	Body        []byte            // response body; read-only
	ContentType string            // response Content-Type
	StatusCode  int               // always 2xx
	RequestURL  string            // full URL the request was sent to
	Metadata    map[string]string // copy of the message's metadata; read-only
}

// ResponseTransform is a post-dispatch body-transform plugin. The worker invokes
// the configured chain on a 2xx response body before the result is published. A
// plugin that does not recognize a response returns handled=false, preserving
// the verbatim body.
type ResponseTransform interface {
	plugins.Plugin

	// TransformResponse optionally rewrites the response body. When it
	// recognizes the response it returns the new body and handled=true; a
	// non-empty contentType replaces the result's content type, and an empty one
	// keeps the response's. Otherwise it returns handled=false and the original
	// body is published unchanged. It is named differently from
	// RequestTransform.Transform so one type can implement both interfaces.
	// ctx gets its own request-timeout budget bounded by the request's own
	// deadline (independent of the time the inference call used), and is
	// cancelled on shutdown or when the producer cancels the request. A plugin
	// error is fatal: the worker publishes an error result and does not retry,
	// since the inference call already succeeded. If ctx ends mid-transform and
	// the plugin returns a context error, shutdown re-enqueues the request,
	// producer cancellation publishes CANCELLED, the request deadline publishes
	// DEADLINE_EXCEEDED, and request-timeout retries the request. A non-context
	// plugin error is still published as INFERENCE_ERROR even if the deadline
	// passed meanwhile. A transform that returns without an error is published
	// even if the producer cancelled the request meanwhile.
	TransformResponse(ctx context.Context, in ResponseInput) (body []byte, contentType string, handled bool, err error)
}
