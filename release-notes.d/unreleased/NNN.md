---
pr: NNN
url: https://github.com/llm-d/llm-d-async/pull/NNN
author: sohom-cs
date: 2026-12-09
---
`redis-sortedset`: a concurrency gate now counts each in-flight submission of a request ID as its own request, so several generations of one ID no longer get past the gate's `limit`; each result or retry releases only its own generation's reservation.
