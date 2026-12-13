---
pr: NNN
url: https://github.com/llm-d/llm-d-async/pull/NNN
author: sohom-cs
date: 2026-12-10
---
With tracing enabled, the log lines of a request carry `trace_id` and `span_id` of its `process-request` span, the keys `llm-d-router` logs, so a logs query by `trace_id` finds the lines of both components for that request.
