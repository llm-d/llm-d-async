package server

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadTransportConfigBytesInjectsURLFromFile(t *testing.T) {
	dir := t.TempDir()
	urlFile := filepath.Join(dir, "redis-url")
	if err := os.WriteFile(urlFile, []byte("redis://from-file:6379\n"), 0o600); err != nil {
		t.Fatalf("write URL file: %v", err)
	}

	opts := TransportOptions{
		Type:    "redis-pubsub",
		Config:  `{"queues":[{"queue_name":"q","igw_base_url":"http://gw"}]}`,
		URLFile: urlFile,
	}

	data, err := loadTransportConfigBytes(opts)
	if err != nil {
		t.Fatalf("loadTransportConfigBytes: %v", err)
	}

	var cfg struct {
		URL string `json:"url"`
	}
	if err := json.Unmarshal(data, &cfg); err != nil {
		t.Fatalf("unmarshal config: %v", err)
	}
	if cfg.URL != "redis://from-file:6379" {
		t.Errorf("URL = %q, want redis://from-file:6379", cfg.URL)
	}
}

func TestLoadTransportConfigBytesDoesNotOverrideExplicitURL(t *testing.T) {
	dir := t.TempDir()
	urlFile := filepath.Join(dir, "redis-url")
	if err := os.WriteFile(urlFile, []byte("redis://from-file:6379\n"), 0o600); err != nil {
		t.Fatalf("write URL file: %v", err)
	}

	opts := TransportOptions{
		Type:    "redis-pubsub",
		Config:  `{"url":"redis://from-config:6379","queues":[{"queue_name":"q","igw_base_url":"http://gw"}]}`,
		URLFile: urlFile,
	}

	data, err := loadTransportConfigBytes(opts)
	if err != nil {
		t.Fatalf("loadTransportConfigBytes: %v", err)
	}

	var cfg struct {
		URL string `json:"url"`
	}
	if err := json.Unmarshal(data, &cfg); err != nil {
		t.Fatalf("unmarshal config: %v", err)
	}
	if cfg.URL != "redis://from-config:6379" {
		t.Errorf("URL = %q, want redis://from-config:6379", cfg.URL)
	}
}

func TestLoadTransportConfigBytesErrorsWhenURLFileMissing(t *testing.T) {
	opts := TransportOptions{
		Type:    "redis-pubsub",
		Config:  `{"queues":[{"queue_name":"q","igw_base_url":"http://gw"}]}`,
		URLFile: filepath.Join(t.TempDir(), "missing"),
	}

	_, err := loadTransportConfigBytes(opts)
	if err == nil {
		t.Fatal("loadTransportConfigBytes returned nil error, want missing-file error")
	}
	if !strings.Contains(err.Error(), "transport URL file") {
		t.Errorf("error = %v, want it to mention transport URL file", err)
	}
}

func TestLoadTransportConfigBytesRejectsNullTransportConfig(t *testing.T) {
	dir := t.TempDir()
	urlFile := filepath.Join(dir, "redis-url")
	if err := os.WriteFile(urlFile, []byte("redis://from-file:6379\n"), 0o600); err != nil {
		t.Fatalf("write URL file: %v", err)
	}

	configFile := filepath.Join(dir, "transport.json")
	if err := os.WriteFile(configFile, []byte("null"), 0o600); err != nil {
		t.Fatalf("write config file: %v", err)
	}

	tests := []struct {
		name string
		opts TransportOptions
	}{
		{
			name: "inline config",
			opts: TransportOptions{Type: "redis-pubsub", Config: "null", URLFile: urlFile},
		},
		{
			name: "config file",
			opts: TransportOptions{Type: "redis-pubsub", ConfigFile: configFile, URLFile: urlFile},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadTransportConfigBytes(tt.opts)
			if err == nil {
				t.Fatal("loadTransportConfigBytes returned nil error, want JSON object error")
			}
			if !strings.Contains(err.Error(), "transport config must be a JSON object") {
				t.Errorf("error = %v, want it to mention transport config must be a JSON object", err)
			}
		})
	}
}

func TestValidateRejectsTransportURLFileForUnsupportedTransport(t *testing.T) {
	o := newTestOptions(t,
		"--transport=gcp-pubsub",
		"--transport-config={\"project_id\":\"p\",\"result_topic_id\":\"r\",\"topics\":[{\"subscriber_id\":\"s\",\"igw_base_url\":\"http://gw\"}]}",
		"--transport-url-file=/tmp/unused",
	)

	err := o.Validate()
	if err == nil {
		t.Fatal("Validate returned nil error, want unsupported transport error")
	}
	if !strings.Contains(err.Error(), "--transport-url-file requires") {
		t.Errorf("error = %v, want it to mention --transport-url-file requires", err)
	}
}
