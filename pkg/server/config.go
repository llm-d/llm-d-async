package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

// loadTransportConfigBytes returns the transport configuration bytes, from the
// inline --transport-config value or the --transport-config-file path.
func loadTransportConfigBytes(t TransportOptions) ([]byte, error) {
	var data []byte
	if t.Config != "" {
		data = []byte(t.Config)
	} else {
		var err error
		data, err = os.ReadFile(t.ConfigFile) // #nosec G304 -- path from trusted CLI flag
		if err != nil {
			return nil, fmt.Errorf("failed to read transport config file %q: %w", t.ConfigFile, err)
		}
	}

	if t.URLFile == "" {
		return data, nil
	}

	var cfg map[string]json.RawMessage
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to parse transport config while injecting URL from %q: %w", t.URLFile, err)
	}
	if cfg == nil {
		return nil, fmt.Errorf("transport config must be a JSON object when injecting URL from %q", t.URLFile)
	}

	if url, exists := cfg["url"]; exists && !isEmptyJSONURL(url) {
		return data, nil
	}

	urlBytes, err := os.ReadFile(t.URLFile) // #nosec G304 -- path from trusted CLI flag
	if err != nil {
		return nil, fmt.Errorf("failed to read transport URL file %q: %w", t.URLFile, err)
	}
	url := strings.TrimSpace(string(urlBytes))
	if url == "" {
		return nil, fmt.Errorf("transport URL file %q is empty", t.URLFile)
	}

	rawURL, err := json.Marshal(url)
	if err != nil {
		return nil, fmt.Errorf("failed to encode URL from %q: %w", t.URLFile, err)
	}
	cfg["url"] = rawURL

	data, err = json.Marshal(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal transport config while injecting URL from %q: %w", t.URLFile, err)
	}
	return data, nil
}

func isEmptyJSONURL(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return true
	}
	var url string
	if err := json.Unmarshal(trimmed, &url); err == nil {
		return strings.TrimSpace(url) == ""
	}
	return false
}
