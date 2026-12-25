package server

import (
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

	urlBytes, err := os.ReadFile(t.URLFile) // #nosec G304 -- path from trusted CLI flag
	if err != nil {
		return nil, fmt.Errorf("failed to read transport URL file %q: %w", t.URLFile, err)
	}

	var cfg map[string]any
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to parse transport config while injecting URL from %q: %w", t.URLFile, err)
	}
	if cfg == nil {
		return nil, fmt.Errorf("transport config must be a JSON object when injecting URL from %q", t.URLFile)
	}
	if _, exists := cfg["url"]; !exists {
		cfg["url"] = strings.TrimSpace(string(urlBytes))
	}
	data, err = json.Marshal(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal transport config while injecting URL from %q: %w", t.URLFile, err)
	}
	return data, nil
}
