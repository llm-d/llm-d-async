---
pr: NNN
url: https://github.com/llm-d/llm-d-async/pull/NNN
author: sohom-cs
date: 2026-12-19
---
`--otel-json-logs` (off by default) writes logs to stdout as the OpenTelemetry JSON records `llm-d-router` writes, with `trace_id` and `span_id` on a request's lines, so one collector mapping covers both components. Without the flag the output is unchanged.
