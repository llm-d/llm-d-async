---
pr: NNN
url: https://github.com/llm-d/llm-d-async/pull/NNN
author: sohom-cs
date: 2026-12-27
---
Queue entries of the `redis-sortedset` and `sql` transports accept `request_timeout_seconds`, the time limit of one dispatch attempt for that queue's requests. Without it `--request-timeout` applies as before.
