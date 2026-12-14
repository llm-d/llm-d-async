---
pr: NNN
url: https://github.com/llm-d/llm-d-async/pull/NNN
author: sohom-cs
date: 2026-12-09
---
`redis-sortedset`: a retry is parked only while the worker still owns the request's claim, so a worker whose lease lapsed no longer queues the request for another dispatch after the reclaimer redelivered it.
