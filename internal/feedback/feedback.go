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

package feedback

import (
	"time"

	"github.com/llm-d/llm-d-async/api"
)

// DispatchOutcome carries router response-feedback signals observed after an
// HTTP inference attempt.
type DispatchOutcome struct {
	// StatusCode is the HTTP status code from the router (0 on transport error).
	StatusCode int
	// DroppedReason is the router's X-Llm-D-Request-Dropped-Reason header value,
	// if present.
	DroppedReason string
	// QueueDuration is the router admission queue wait parsed from
	// api.FlowQueueDurationHeader.
	QueueDuration time.Duration
	// RetryAfter is the parsed Retry-After duration from a 429 or 503 response.
	RetryAfter time.Duration
	// Duration is the total elapsed wall time of the attempt (queue wait plus
	// service).
	Duration time.Duration
	// ServerError is true for transport failures, mid-body resets, 5xx responses,
	// and per-attempt request timeouts.
	ServerError bool
}

// Observer is an optional interface implemented by gates that adapt admission
// windows from live downstream HTTP responses. Callers pass the attempt start
// time in sentAt so observers can deduplicate outcomes from the same in-flight
// wave.
type Observer interface {
	ObserveOutcome(msg *api.InternalRequest, sentAt time.Time, out DispatchOutcome)
}
