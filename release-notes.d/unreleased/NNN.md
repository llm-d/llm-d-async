---
pr: NNN
url: https://github.com/llm-d/llm-d-async/pull/NNN
author: sohom-cs
date: 2026-12-09
---
`redis-sortedset`: a poll now reads past the requests its queue gate refuses, up to ten pages of `batch_size` entries, so a tenant at its `redis-quota` limit no longer stops the requests of other tenants queued behind it.
