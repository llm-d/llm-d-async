package server

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/llm-d/llm-d-async/pkg/redis"
	"github.com/llm-d/llm-d-async/pkg/sqlflow"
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

func TestLoadTransportConfigBytesRejectsEmptyURLFile(t *testing.T) {
	tests := []struct {
		name    string
		content string
	}{
		{name: "empty", content: ""},
		{name: "whitespace only", content: " \n\t"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			urlFile := filepath.Join(dir, "redis-url")
			if err := os.WriteFile(urlFile, []byte(tt.content), 0o600); err != nil {
				t.Fatalf("write URL file: %v", err)
			}

			opts := TransportOptions{
				Type:    "redis-pubsub",
				Config:  `{"queues":[{"queue_name":"q","igw_base_url":"http://gw"}]}`,
				URLFile: urlFile,
			}

			_, err := loadTransportConfigBytes(opts)
			if err == nil {
				t.Fatal("loadTransportConfigBytes returned nil error, want empty-file error")
			}
			if !strings.Contains(err.Error(), "is empty") {
				t.Errorf("error = %v, want it to say the URL file is empty", err)
			}
		})
	}
}

func TestLoadTransportConfigBytesInjectsURLWhenConfigURLIsEmpty(t *testing.T) {
	tests := []struct {
		name   string
		config string
	}{
		{name: "empty string", config: `{"url":"","queues":[{"queue_name":"q","igw_base_url":"http://gw"}]}`},
		{name: "null", config: `{"url":null,"queues":[{"queue_name":"q","igw_base_url":"http://gw"}]}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			urlFile := filepath.Join(dir, "redis-url")
			if err := os.WriteFile(urlFile, []byte("redis://from-file:6379\n"), 0o600); err != nil {
				t.Fatalf("write URL file: %v", err)
			}

			data, err := loadTransportConfigBytes(TransportOptions{
				Type:    "redis-pubsub",
				Config:  tt.config,
				URLFile: urlFile,
			})
			if err != nil {
				t.Fatalf("loadTransportConfigBytes: %v", err)
			}

			cfg, err := redis.LoadPubSubConfig(data)
			if err != nil {
				t.Fatalf("load redis config: %v", err)
			}
			if cfg.URL != "redis://from-file:6379" {
				t.Errorf("URL = %q, want redis://from-file:6379", cfg.URL)
			}
		})
	}
}

func TestTransportURLFilePrecedence(t *testing.T) {
	dir := t.TempDir()
	urlFile := filepath.Join(dir, "transport-url")
	if err := os.WriteFile(urlFile, []byte("redis://from-file:6379\n"), 0o600); err != nil {
		t.Fatalf("write URL file: %v", err)
	}

	t.Run("URL file beats REDIS_URL", func(t *testing.T) {
		t.Setenv("REDIS_URL", "redis://from-env:6379")
		data, err := loadTransportConfigBytes(TransportOptions{
			Type:    "redis-pubsub",
			Config:  `{"queues":[{"queue_name":"q","igw_base_url":"http://gw"}]}`,
			URLFile: urlFile,
		})
		if err != nil {
			t.Fatalf("loadTransportConfigBytes: %v", err)
		}
		cfg, err := redis.LoadPubSubConfig(data)
		if err != nil {
			t.Fatalf("load redis config: %v", err)
		}
		if cfg.URL != "redis://from-file:6379" {
			t.Errorf("URL = %q, want redis://from-file:6379", cfg.URL)
		}
	})

	t.Run("explicit config URL beats URL file and REDIS_URL", func(t *testing.T) {
		t.Setenv("REDIS_URL", "redis://from-env:6379")
		data, err := loadTransportConfigBytes(TransportOptions{
			Type:    "redis-pubsub",
			Config:  `{"url":"redis://from-config:6379","queues":[{"queue_name":"q","igw_base_url":"http://gw"}]}`,
			URLFile: urlFile,
		})
		if err != nil {
			t.Fatalf("loadTransportConfigBytes: %v", err)
		}
		cfg, err := redis.LoadPubSubConfig(data)
		if err != nil {
			t.Fatalf("load redis config: %v", err)
		}
		if cfg.URL != "redis://from-config:6379" {
			t.Errorf("URL = %q, want redis://from-config:6379", cfg.URL)
		}
	})
}

func TestTransportURLFilePrecedenceSQL(t *testing.T) {
	dir := t.TempDir()
	urlFile := filepath.Join(dir, "sql-url")
	if err := os.WriteFile(urlFile, []byte("postgres://from-file:5432/db?sslmode=disable\n"), 0o600); err != nil {
		t.Fatalf("write URL file: %v", err)
	}

	t.Run("URL file beats SQL_URL", func(t *testing.T) {
		t.Setenv("SQL_URL", "postgres://from-env:5432/db?sslmode=disable")
		data, err := loadTransportConfigBytes(TransportOptions{
			Type:    "sql",
			Config:  `{"queues":[{"queue_name":"q","igw_base_url":"http://gw"}]}`,
			URLFile: urlFile,
		})
		if err != nil {
			t.Fatalf("loadTransportConfigBytes: %v", err)
		}
		cfg, err := sqlflow.LoadConfig(data)
		if err != nil {
			t.Fatalf("load sql config: %v", err)
		}
		if cfg.URL != "postgres://from-file:5432/db?sslmode=disable" {
			t.Errorf("URL = %q, want postgres://from-file:5432/db?sslmode=disable", cfg.URL)
		}
	})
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
