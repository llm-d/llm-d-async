package util

import (
	"bytes"
	"encoding/json"
	"fmt"
	"mime/multipart"
	"net/http"
	"strconv"
	"time"
)

// Make sure it starts with '/'
func NormalizeURLPath(path string) string {
	if len(path) == 0 {
		return "/"
	}
	if path[0] != '/' {
		path = "/" + path
	}
	return path
}

func NormalizeBaseURL(baseURL string) string {
	if len(baseURL) == 0 {
		return ""
	}

	//convert to loop
	for baseURL[len(baseURL)-1] == '/' {
		baseURL = baseURL[:len(baseURL)-1]
	}
	return baseURL

}

// ParseRetryAfter parses a Retry-After header value, which can be either a number of seconds or an HTTP-date.
// Empty or invalid values return zero.
func ParseRetryAfter(value string) time.Duration {
	if value == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
		return time.Duration(seconds) * time.Second
	}
	if deadline, err := http.ParseTime(value); err == nil {
		if delay := time.Until(deadline); delay > 0 {
			return delay
		}
	}
	return 0
}

// WriteJSONField writes a JSON value as a multipart form field. Arrays become
// repeated name[] fields, as expected by OpenAI-compatible media endpoints.
func WriteJSONField(writer *multipart.Writer, name string, raw json.RawMessage) error {
	raw = bytes.TrimSpace(raw)
	if bytes.Equal(raw, []byte("null")) {
		return nil
	}
	if len(raw) > 0 && raw[0] == '[' {
		var values []json.RawMessage
		if err := json.Unmarshal(raw, &values); err != nil {
			return fmt.Errorf("parse array: %w", err)
		}
		for _, value := range values {
			if err := writer.WriteField(name+"[]", formValue(value)); err != nil {
				return fmt.Errorf("write multipart field: %w", err)
			}
		}
		return nil
	}
	if err := writer.WriteField(name, formValue(raw)); err != nil {
		return fmt.Errorf("write multipart field: %w", err)
	}
	return nil
}

func formValue(raw json.RawMessage) string {
	var value string
	if err := json.Unmarshal(raw, &value); err == nil {
		return value
	}
	return string(raw)
}
