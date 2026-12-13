package util

import (
	"bytes"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"testing"
	"time"
)

func TestNormalizeURLPath(t *testing.T) {
	tests := []struct {
		name string
		path string
		want string
	}{
		{"empty string", "", "/"},
		{"no leading slash", "foo", "/foo"},
		{"has leading slash", "/foo", "/foo"},
		{"multiple segments no leading slash", "foo/bar", "/foo/bar"},
		{"multiple segments with leading slash", "/foo/bar", "/foo/bar"},
		{"just a slash", "/", "/"},
		{"double leading slash", "//foo", "//foo"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := NormalizeURLPath(tt.path)
			if got != tt.want {
				t.Errorf("NormalizeURLPath(%q) = %q, want %q", tt.path, got, tt.want)
			}
		})
	}
}

func TestNormalizeBaseURL(t *testing.T) {
	tests := []struct {
		name    string
		baseURL string
		want    string
	}{
		{"empty string", "", ""},
		{"no trailing slash", "http://example.com", "http://example.com"},
		{"single trailing slash", "http://example.com/", "http://example.com"},
		{"multiple trailing slashes", "http://example.com///", "http://example.com"},
		{"path with trailing slash", "http://example.com/v1/", "http://example.com/v1"},
		{"just a scheme and host", "https://host", "https://host"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := NormalizeBaseURL(tt.baseURL)
			if got != tt.want {
				t.Errorf("NormalizeBaseURL(%q) = %q, want %q", tt.baseURL, got, tt.want)
			}
		})
	}
}

func TestQueryValuesFold(t *testing.T) {
	const name = "X-Goog-Date"
	tests := []struct {
		name  string
		query url.Values
		want  []string
	}{
		{name: "mixed case", query: url.Values{"x-Goog-Date": {"value"}}, want: []string{"value"}},
		{name: "missing key", query: url.Values{"unrelated": {"value"}}},
		{name: "duplicate keys with different casing", query: url.Values{name: {""}, "x-goog-date": {"value"}}, want: []string{"", "value"}},
		{name: "repeated values for one matching key", query: url.Values{"x-goog-date": {"first", "second"}}, want: []string{"first", "second"}},
		{name: "multiple matches with no exact key", query: url.Values{"X-GOOG-DATE": {"first"}, "x-goog-date": {"second"}}, want: []string{"first", "second"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := QueryValuesFold(tc.query, name)
			slices.Sort(got)
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("QueryValuesFold() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestParseRetryAfter(t *testing.T) {
	tests := []struct {
		name     string
		value    string
		wantZero bool
	}{
		{name: "integer seconds", value: "120"},
		{name: "zero seconds", value: "0", wantZero: true},
		{name: "HTTP-date future", value: time.Now().Add(10 * time.Second).UTC().Format(http.TimeFormat)},
		{name: "HTTP-date past", value: time.Now().Add(-10 * time.Second).UTC().Format(http.TimeFormat), wantZero: true},
		{name: "negative integer", value: "-5", wantZero: true},
		{name: "invalid value", value: "abc", wantZero: true},
		{name: "empty string", value: "", wantZero: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := ParseRetryAfter(tt.value)
			if tt.wantZero && d != 0 {
				t.Errorf("expected zero duration, got %v", d)
			}
			if !tt.wantZero && d <= 0 {
				t.Errorf("expected positive duration, got %v", d)
			}
		})
	}
}

func TestWriteJSONField(t *testing.T) {
	tests := []struct {
		name    string
		value   json.RawMessage
		want    map[string][]string
		wantErr bool
	}{
		{name: "string", value: json.RawMessage(`"whisper"`), want: map[string][]string{"field": {"whisper"}}},
		{name: "number", value: json.RawMessage(`0.5`), want: map[string][]string{"field": {"0.5"}}},
		{name: "object", value: json.RawMessage(`{"enabled":true}`), want: map[string][]string{"field": {`{"enabled":true}`}}},
		{name: "array", value: json.RawMessage(`["word","segment"]`), want: map[string][]string{"field[]": {"word", "segment"}}},
		{name: "empty array", value: json.RawMessage(`[]`), want: map[string][]string{}},
		{name: "null", value: json.RawMessage(`null`), want: map[string][]string{}},
		{name: "invalid array", value: json.RawMessage(`[`), wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var body bytes.Buffer
			writer := multipart.NewWriter(&body)
			if err := WriteJSONField(writer, "field", tt.value); err != nil {
				if tt.wantErr {
					return
				}
				t.Fatalf("WriteJSONField: %v", err)
			}
			if tt.wantErr {
				t.Fatal("WriteJSONField returned nil error, want error")
			}
			if err := writer.Close(); err != nil {
				t.Fatalf("close multipart writer: %v", err)
			}
			form, err := multipart.NewReader(&body, writer.Boundary()).ReadForm(1 << 20)
			if err != nil {
				t.Fatalf("read multipart form: %v", err)
			}
			defer func() {
				if err := form.RemoveAll(); err != nil {
					t.Errorf("remove multipart temp files: %v", err)
				}
			}()
			if !reflect.DeepEqual(form.Value, tt.want) {
				t.Errorf("multipart fields = %v, want %v", form.Value, tt.want)
			}
		})
	}
}
