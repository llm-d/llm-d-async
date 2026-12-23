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

package continuation

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
)

// trickleReader splits reads into small chunks to exercise SSEReader across
// arbitrary packet boundaries.
type trickleReader struct {
	data []byte
	pos  int
	step int
}

func (tr *trickleReader) Read(p []byte) (int, error) {
	if tr.pos >= len(tr.data) {
		return 0, io.EOF
	}
	n := tr.step
	if n <= 0 || n > len(p) {
		n = len(p)
	}
	if rem := len(tr.data) - tr.pos; rem < n {
		n = rem
	}
	copy(p, tr.data[tr.pos:tr.pos+n])
	tr.pos += n
	return n, nil
}

// errReader fails on the first read with a non-EOF error.
type errReader struct{ err error }

func (r *errReader) Read([]byte) (int, error) { return 0, r.err }

// eagerEOFReader returns its payload and io.EOF in the same read, the way a
// closed network stream can deliver a final unterminated line.
type eagerEOFReader struct {
	data []byte
	done bool
}

func (r *eagerEOFReader) Read(p []byte) (int, error) {
	if r.done {
		return 0, io.EOF
	}
	r.done = true
	return copy(p, r.data), io.EOF
}

// drain collects every event the reader yields until it stops, returning the
// terminating error.
func drain(t *testing.T, sr *SSEReader) ([]SSEEvent, error) {
	t.Helper()
	var events []SSEEvent
	for {
		ev, err := sr.Next()
		if err != nil {
			return events, err
		}
		events = append(events, ev)
	}
}

func TestSSEReaderFraming(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  []SSEEvent
	}{
		{
			name:  "data field carries the payload",
			input: "data: {\"a\":1}\n\n",
			want:  []SSEEvent{{Data: []byte(`{"a":1}`)}},
		},
		{
			name:  "event field names the frame",
			input: "event: response.output_text.delta\ndata: {\"a\":1}\n\n",
			want:  []SSEEvent{{Event: "response.output_text.delta", Data: []byte(`{"a":1}`)}},
		},
		{
			name:  "consecutive data fields join with a newline",
			input: "data: first\ndata: second\n\n",
			want:  []SSEEvent{{Data: []byte("first\nsecond")}},
		},
		{
			name:  "comment lines are keepalives and dispatch nothing",
			input: ": keepalive\n\ndata: after\n\n",
			want:  []SSEEvent{{Data: []byte("after")}},
		},
		{
			name:  "id and retry fields are ignored",
			input: "id: 7\nretry: 100\ndata: payload\n\n",
			want:  []SSEEvent{{Data: []byte("payload")}},
		},
		{
			name:  "an unknown field is ignored",
			input: "unknown: value\ndata: payload\n\n",
			want:  []SSEEvent{{Data: []byte("payload")}},
		},
		{
			name:  "an unknown field without a colon is ignored",
			input: "bare\ndata: payload\n\n",
			want:  []SSEEvent{{Data: []byte("payload")}},
		},
		{
			name:  "only the first space after the colon is stripped",
			input: "data:  two leading spaces\n\n",
			want:  []SSEEvent{{Data: []byte(" two leading spaces")}},
		},
		{
			name:  "crlf terminates lines",
			input: "event: ping\r\ndata: payload\r\n\r\n",
			want:  []SSEEvent{{Event: "ping", Data: []byte("payload")}},
		},
		{
			name:  "leading blank lines dispatch nothing",
			input: "\n\n\ndata: payload\n\n",
			want:  []SSEEvent{{Data: []byte("payload")}},
		},
		{
			name:  "an event field alone still dispatches",
			input: "event: ping\n\n",
			want:  []SSEEvent{{Event: "ping", Data: []byte{}}},
		},
		{
			name:  "a data field alone with an empty value dispatches",
			input: "data:\n\n",
			want:  []SSEEvent{{Data: []byte{}}},
		},
		{
			name:  "[DONE] terminates the stream",
			input: "data: chunk\n\ndata: [DONE]\n\n",
			want: []SSEEvent{
				{Data: []byte("chunk")},
				{Data: []byte("[DONE]"), Done: true},
			},
		},
		{
			name:  "[DONE] is recognized around surrounding whitespace",
			input: "data:   [DONE]  \n\n",
			want:  []SSEEvent{{Data: []byte("[DONE]"), Done: true}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			events, err := drain(t, NewSSEReader(strings.NewReader(tc.input)))
			if !errors.Is(err, io.EOF) {
				t.Fatalf("terminating error = %v, want io.EOF", err)
			}
			if len(events) != len(tc.want) {
				t.Fatalf("got %d events, want %d: %+v", len(events), len(tc.want), events)
			}
			for i, want := range tc.want {
				got := events[i]
				if got.Event != want.Event {
					t.Errorf("event[%d].Event = %q, want %q", i, got.Event, want.Event)
				}
				if string(got.Data) != string(want.Data) {
					t.Errorf("event[%d].Data = %q, want %q", i, got.Data, want.Data)
				}
				if got.Done != want.Done {
					t.Errorf("event[%d].Done = %v, want %v", i, got.Done, want.Done)
				}
			}
		})
	}
}

func TestSSEReaderDiscardsUnterminatedTrailingEvent(t *testing.T) {
	cases := []struct {
		name  string
		input string
	}{
		{"cut mid payload", "data: complete\n\ndata: {\"text\":\"cut"},
		{"single newline without a blank line", "data: complete\n\ndata: unterminated\n"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			events, err := drain(t, NewSSEReader(strings.NewReader(tc.input)))
			if !errors.Is(err, io.EOF) {
				t.Fatalf("terminating error = %v, want io.EOF", err)
			}
			if len(events) != 1 || string(events[0].Data) != "complete" {
				t.Fatalf("got %+v, want only the terminated event", events)
			}
		})
	}
}

func TestSSEReaderReportsEOFOnceExhausted(t *testing.T) {
	sr := NewSSEReader(strings.NewReader("data: only\n\n"))
	if _, err := sr.Next(); err != nil {
		t.Fatalf("first Next: %v", err)
	}
	for i := range 3 {
		if _, err := sr.Next(); !errors.Is(err, io.EOF) {
			t.Fatalf("Next after exhaustion (call %d) = %v, want io.EOF", i+2, err)
		}
	}
}

func TestSSEReaderSurfacesReadErrors(t *testing.T) {
	boom := errors.New("connection reset")
	_, err := NewSSEReader(&errReader{err: boom}).Next()
	if errors.Is(err, io.EOF) {
		t.Fatalf("a non-EOF read error must not be reported as io.EOF, got %v", err)
	}
	if !errors.Is(err, boom) {
		t.Fatalf("Next error = %v, want it to wrap %v", err, boom)
	}
}

func TestSSEReaderEndsTheStreamAfterAReadError(t *testing.T) {
	sr := NewSSEReader(&errReader{err: errors.New("connection reset")})
	if _, err := sr.Next(); err == nil {
		t.Fatal("Next() error = nil, want the read error")
	}
	if _, err := sr.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("Next() after a read error = %v, want io.EOF", err)
	}
}

func TestSSEReaderEndsTheStreamAfterAnOversizedEvent(t *testing.T) {
	// A multi-line data field rejected part way through leaves the rest of the
	// event unread. A later Next must not parse that tail as a fresh event.
	// Each line is inside the limit; only the accumulated data exceeds it, so
	// the rejection comes from the data field rather than the line length.
	input := "data: aaaa\ndata: bbbb\ndata: cccc\n\ndata: next\n\n"
	sr := NewSSEReader(strings.NewReader(input)).WithMaxEventBytes(12)
	if _, err := sr.Next(); err == nil {
		t.Fatal("Next() error = nil, want the size limit to reject the event")
	}
	if _, err := sr.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("Next() after an oversized event = %v, want io.EOF", err)
	}
}

func TestSSEReaderCapsALineShorterThanTheReadBuffer(t *testing.T) {
	// bufio returns a line under 4 KiB in one fragment, so the limit has to be
	// applied on that path too for a maxBytes below the buffer size to hold.
	input := "event: " + strings.Repeat("e", 100) + "\ndata: payload\n\n"
	sr := NewSSEReader(strings.NewReader(input)).WithMaxEventBytes(16)
	if _, err := sr.Next(); err == nil {
		t.Fatal("Next() error = nil, want the line length limit to reject the event")
	}
}

func TestSSEReaderReassemblesLinesAcrossBufferBoundaries(t *testing.T) {
	// Longer than the reader's initial 4 KiB buffer, so bufio returns it in
	// fragments and readLine has to stitch them back together.
	payload := strings.Repeat("x", 10_000)
	input := "data: " + payload + "\n\n"

	for _, step := range []int{1, 7, 512} {
		t.Run(fmt.Sprintf("%d_byte_reads", step), func(t *testing.T) {
			events, err := drain(t, NewSSEReader(&trickleReader{data: []byte(input), step: step}))
			if !errors.Is(err, io.EOF) {
				t.Fatalf("terminating error = %v, want io.EOF", err)
			}
			if len(events) != 1 {
				t.Fatalf("got %d events, want 1", len(events))
			}
			if string(events[0].Data) != payload {
				t.Fatalf("payload length = %d, want %d", len(events[0].Data), len(payload))
			}
		})
	}
}

func TestSSEReaderMaxEventBytes(t *testing.T) {
	t.Run("a positive limit replaces the default", func(t *testing.T) {
		// Two 15-byte data lines exceed a 20-byte payload budget once joined.
		input := "data: " + strings.Repeat("a", 15) + "\ndata: " + strings.Repeat("b", 15) + "\n\n"
		_, err := NewSSEReader(strings.NewReader(input)).WithMaxEventBytes(20).Next()
		if err == nil {
			t.Fatal("expected an error once the accumulated payload exceeds the limit")
		}
		if !strings.Contains(err.Error(), "20") {
			t.Fatalf("error = %v, want it to name the configured limit", err)
		}
	})

	t.Run("a line longer than the limit is rejected", func(t *testing.T) {
		// Longer than the 4 KiB buffer so readLine accumulates and checks the cap.
		input := "data: " + strings.Repeat("c", 10_000) + "\n\n"
		_, err := NewSSEReader(strings.NewReader(input)).WithMaxEventBytes(4_500).Next()
		if err == nil {
			t.Fatal("expected an error once a single line exceeds the limit")
		}
	})

	t.Run("a payload within the limit is returned", func(t *testing.T) {
		ev, err := NewSSEReader(strings.NewReader("data: small\n\n")).WithMaxEventBytes(64).Next()
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if string(ev.Data) != "small" {
			t.Fatalf("Data = %q, want %q", ev.Data, "small")
		}
	})

	t.Run("a non-positive limit is ignored", func(t *testing.T) {
		for _, limit := range []int{0, -1} {
			sr := NewSSEReader(strings.NewReader("data: payload\n\n")).WithMaxEventBytes(limit)
			if sr.maxBytes != defaultMaxSSEEventBytes {
				t.Fatalf("WithMaxEventBytes(%d) set maxBytes to %d, want the default %d",
					limit, sr.maxBytes, defaultMaxSSEEventBytes)
			}
			if _, err := sr.Next(); err != nil {
				t.Fatalf("WithMaxEventBytes(%d): Next: %v", limit, err)
			}
		}
	})

	t.Run("the reader is returned for chaining", func(t *testing.T) {
		sr := NewSSEReader(strings.NewReader(""))
		if sr.WithMaxEventBytes(1024) != sr {
			t.Fatal("WithMaxEventBytes must return the same reader")
		}
	})
}

func TestSSEReaderCopiesEventData(t *testing.T) {
	sr := NewSSEReader(strings.NewReader("data: first\n\ndata: second\n\n"))
	first, err := sr.Next()
	if err != nil {
		t.Fatalf("first Next: %v", err)
	}
	if _, err := sr.Next(); err != nil {
		t.Fatalf("second Next: %v", err)
	}
	if string(first.Data) != "first" {
		t.Fatalf("the first event's payload was overwritten by a later frame: %q", first.Data)
	}
}

func TestSSEReaderDiscardsALineDeliveredWithEOF(t *testing.T) {
	// The payload and io.EOF arrive in one read, so the line is complete but the
	// event was never terminated by a blank line.
	events, err := drain(t, NewSSEReader(&eagerEOFReader{data: []byte("data: complete\n\ndata: tail")}))
	if !errors.Is(err, io.EOF) {
		t.Fatalf("terminating error = %v, want io.EOF", err)
	}
	if len(events) != 1 || string(events[0].Data) != "complete" {
		t.Fatalf("got %+v, want only the terminated event", events)
	}
}
