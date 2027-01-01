package api

import (
	"encoding/json"
	"fmt"
	"time"
)

type QuotaClassification string

const (
	ClassificationNone     QuotaClassification = ""
	ClassificationReserved QuotaClassification = "reserved"
	ClassificationOverflow QuotaClassification = "overflow"
)

const LabelClassification = "classification"

type PriorityTier string

const (
	TierInteractive PriorityTier = "interactive"
	TierAsync       PriorityTier = "async"
	TierBatch       PriorityTier = "batch"
)

// InternalRouting holds the resolved, authoritative routing fields used by
// infrastructure (producers, workers, retry logic). These are not part of the
// caller-facing contract and should not be set by callers directly.
// Producers merge caller-supplied per-message overrides (e.g.
// RedisRequest.RequestQueueName) with producer defaults and write the final
// values here. All internal pipeline code reads routing exclusively from this
// struct rather than reaching back into the typed request.
type InternalRouting struct {
	RetryCount             int    `json:"retry_count,omitempty"`
	QueueID                string `json:"queue_id,omitempty"`
	RequestToken           string `json:"request_token,omitempty"`
	DispatchAttempt        int64  `json:"dispatch_attempt,omitempty"`
	RequestQueueName       string `json:"request_queue_name,omitempty"`
	ResultQueueName        string `json:"result_queue_name,omitempty"`
	ResultTTLSeconds       int64  `json:"result_ttl_seconds,omitempty"`
	ResultRoutingResolved  bool   `json:"result_routing_resolved,omitempty"`
	TransportCorrelationID string `json:"transport_correlation_id,omitempty"`
	// DeliveryToken is a transport-private, per-delivery rendezvous key that
	// is unique within one process. Zero means unset. It is in-process only and
	// is not persisted. The gcp-pubsub transport (pkg/pubsub) sets it on each
	// delivery, and redis-sortedset (pkg/redis) on each dispatch that holds
	// gate reservations; other transports leave it zero.
	DeliveryToken uint64 `json:"-"`
	// EnqueueSeq is the producer's 1-based submission order among requests
	// sharing this queue and deadline.
	EnqueueSeq int64 `json:"enqueue_seq,omitempty"`
	// PayloadRef is empty when the payload travels inline.
	PayloadRef string `json:"payload_ref,omitempty"`
	// Labels is the framework's per-message label set. Seeded by the
	// Flow at pull time from the originating channel's effective
	// policy read and mutate this map in place. Producer-controlled
	// per-message correlation data rides on body.Metadata, not Labels.
	Labels map[string]string `json:"labels,omitempty"`
}

// SetClassification sets the quota classification inside the Labels map.
func (ir *InternalRouting) SetClassification(c QuotaClassification) {
	if ir.Labels == nil {
		ir.Labels = make(map[string]string)
	}
	if c == ClassificationNone {
		delete(ir.Labels, LabelClassification)
	} else {
		ir.Labels[LabelClassification] = string(c)
	}
}

// GetClassification retrieves the quota classification from the Labels map.
func (ir *InternalRouting) GetClassification() QuotaClassification {
	if ir.Labels == nil {
		return ClassificationNone
	}
	return QuotaClassification(ir.Labels[LabelClassification])
}

// InternalRequest is the internal envelope: routing data plus a concrete Request.
// It is used on channels and for persistence; JSON uses a tagged envelope.
type InternalRequest struct {
	InternalRouting `json:"-"`
	PublicRequest   Request
	// IngestionTime records when the message was pulled from the broker into
	// the in-process pipeline. It is in-process only: the custom JSON
	// (un)marshaling does not persist it, so a re-enqueued (retried) message is
	// re-stamped on its next delivery. Zero when not set (e.g. drained messages).
	IngestionTime time.Time `json:"-"`
}

// InternalResult is the persisted result envelope used by infrastructure.
// ResultMessage remains embedded so its existing top-level JSON fields stay
// wire-compatible; RequestToken identifies the request generation for durable
// delivery and duplicate suppression.
type InternalResult struct {
	ResultMessage
	RequestToken string `json:"request_token,omitempty"`
}

// NewInternalRequest returns an InternalRequest with a non-nil PublicRequest.
// routing fields may be zero; PublicRequest must be non-nil.
func NewInternalRequest(routing InternalRouting, typedReq Request) *InternalRequest {
	return &InternalRequest{InternalRouting: routing, PublicRequest: typedReq}
}

const (
	queueScoreFractionBits = 21
	maxQueueScoreSeq       = 1<<queueScoreFractionBits - 1
)

// queueScore packs seq into the fraction below deadline, exact in float64 for
// deadlines below 2^32:
//
//	score = deadline + min(seq, 2^21-1) / 2^21
func queueScore(deadline, seq int64) float64 {
	seq = min(max(seq, 0), maxQueueScoreSeq)
	return float64(deadline) + float64(seq)/(1<<queueScoreFractionBits)
}

// QueueScore orders by deadline, then by EnqueueSeq. Unstamped requests sort
// ahead of stamped ones sharing their deadline, and sequences past 2^21-1 tie.
func (ir *InternalRequest) QueueScore() float64 {
	if ir.PublicRequest == nil {
		return 0
	}
	return queueScore(ir.PublicRequest.ReqDeadline(), ir.EnqueueSeq)
}

// --- JSON wire format (Redis, etc.) ---

const (
	requestKindPlain  = "plain"
	requestKindRedis  = "redis"
	requestKindPubSub = "pubsub"
)

type internalRequestWire struct {
	Internal    InternalRouting `json:"internal"`
	RequestKind string          `json:"request_kind"`
	Data        json.RawMessage `json:"data"`
}

// MarshalJSON encodes InternalRequest as a tagged envelope so the concrete
// Request type round-trips.
func (r *InternalRequest) MarshalJSON() ([]byte, error) {
	if r == nil {
		return []byte("null"), nil
	}
	if r.PublicRequest == nil {
		return nil, fmt.Errorf("api: InternalRequest.PublicRequest is nil")
	}
	var data []byte
	var err error
	var kind string
	switch s := r.PublicRequest.(type) {
	case *RequestMessage:
		kind = requestKindPlain
		data, err = json.Marshal(s)
	case *RedisRequest:
		kind = requestKindRedis
		data, err = json.Marshal(s)
	case *PubSubRequest:
		kind = requestKindPubSub
		data, err = json.Marshal(s)
	default:
		return nil, fmt.Errorf("api: unsupported PublicRequest type %T", r.PublicRequest)
	}
	if err != nil {
		return nil, err
	}
	return json.Marshal(internalRequestWire{
		Internal:    r.InternalRouting,
		RequestKind: kind,
		Data:        data,
	})
}

// UnmarshalJSON decodes the tagged envelope.
func (r *InternalRequest) UnmarshalJSON(b []byte) error {
	if len(b) == 0 || string(b) == "null" {
		return nil
	}
	var w internalRequestWire
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	if w.RequestKind == "" {
		return fmt.Errorf("api: missing required field request_kind")
	}
	r.InternalRouting = w.Internal
	if len(w.Data) == 0 {
		return fmt.Errorf("api: internal request data is empty")
	}
	switch w.RequestKind {
	case requestKindPlain:
		var p RequestMessage
		if err := json.Unmarshal(w.Data, &p); err != nil {
			return err
		}
		r.PublicRequest = &p
		return nil
	case requestKindRedis:
		var x RedisRequest
		if err := json.Unmarshal(w.Data, &x); err != nil {
			return err
		}
		r.PublicRequest = &x
		return nil
	case requestKindPubSub:
		var x PubSubRequest
		if err := json.Unmarshal(w.Data, &x); err != nil {
			return err
		}
		r.PublicRequest = &x
		return nil
	default:
		return &UnknownRequestKindError{Kind: w.RequestKind}
	}
}

// UnknownRequestKindError is returned for an envelope whose request_kind this
// version does not know. The routing fields are decoded anyway, so the caller
// can keep the message for a version that knows the kind.
type UnknownRequestKindError struct {
	Kind string
}

func (e *UnknownRequestKindError) Error() string {
	return fmt.Sprintf("api: unknown request_kind %q", e.Kind)
}
