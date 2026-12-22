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

package logging

import (
	"os"
	"time"

	uberzap "go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
)

// Fields of the OpenTelemetry JSON stdout record that llm-d-router writes
// (docs/otel-json-stdout.md there).
const (
	otelTimestampKey      = "timestamp"
	otelSeverityTextKey   = "severity_text"
	otelSeverityNumberKey = "severity_number"
	otelBodyKey           = "body"
	otelLoggerKey         = "logger"
	otelServiceNameKey    = "service.name"
)

// UseOTelJSON sets opts so that the logger built from them writes each line as
// llm-d-router's OpenTelemetry JSON record, to stdout unless opts.DestWriter is
// set: timestamp in RFC 3339 UTC, severity_text and severity_number, body,
// logger, and service.name set to serviceName. Every other key stays a field
// of the record, trace_id and span_id included. The record's encoder replaces
// the one --zap-encoder selects, so --zap-encoder and --zap-time-encoding have
// no effect.
func UseOTelJSON(opts *zap.Options, serviceName string) {
	if opts.DestWriter == nil {
		opts.DestWriter = os.Stdout
	}
	opts.Encoder = zapcore.NewJSONEncoder(otelEncoderConfig())
	opts.ZapOpts = append(opts.ZapOpts,
		uberzap.WrapCore(func(c zapcore.Core) zapcore.Core { return &otelCore{Core: c} }),
		uberzap.Fields(uberzap.String(otelServiceNameKey, serviceName)),
	)
}

func otelEncoderConfig() zapcore.EncoderConfig {
	cfg := uberzap.NewProductionEncoderConfig()
	cfg.TimeKey = otelTimestampKey
	cfg.LevelKey = otelSeverityTextKey
	cfg.MessageKey = otelBodyKey
	cfg.NameKey = otelLoggerKey
	cfg.EncodeTime = func(t time.Time, enc zapcore.PrimitiveArrayEncoder) {
		enc.AppendString(t.UTC().Format(time.RFC3339Nano))
	}
	cfg.EncodeLevel = func(l zapcore.Level, enc zapcore.PrimitiveArrayEncoder) {
		text, _ := otelSeverity(l)
		enc.AppendString(text)
	}
	return cfg
}

// otelSeverity maps a zap level to the OpenTelemetry severity text and number.
// logr's V(n) is zap level -n, so V(1) and above are DEBUG/5, as in
// llm-d-router.
func otelSeverity(l zapcore.Level) (string, int) {
	switch {
	case l < zapcore.InfoLevel:
		return "DEBUG", 5
	case l < zapcore.WarnLevel:
		return "INFO", 9
	case l < zapcore.ErrorLevel:
		return "WARN", 13
	case l < zapcore.DPanicLevel:
		return "ERROR", 17
	case l < zapcore.PanicLevel:
		return "DPANIC", 18
	case l < zapcore.FatalLevel:
		return "PANIC", 19
	default:
		return "FATAL", 21
	}
}

// otelCore adds severity_number to each record; the level encoder writes only
// severity_text.
type otelCore struct {
	zapcore.Core
}

func (c *otelCore) With(fields []zapcore.Field) zapcore.Core {
	return &otelCore{Core: c.Core.With(fields)}
}

func (c *otelCore) Check(ent zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if c.Enabled(ent.Level) {
		return ce.AddCore(ent, c)
	}
	return ce
}

func (c *otelCore) Write(ent zapcore.Entry, fields []zapcore.Field) error {
	_, number := otelSeverity(ent.Level)
	// The full slice expression makes append copy, so the caller's backing
	// array is never written, as when zapcore.NewTee passes it to every core.
	return c.Core.Write(ent, append(fields[:len(fields):len(fields)], uberzap.Int(otelSeverityNumberKey, number)))
}
