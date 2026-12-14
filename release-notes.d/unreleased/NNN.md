---
pr: NNN
url: https://github.com/llm-d/llm-d-async/pull/NNN
author: sohom-cs
date: 2026-12-09
---
Producer: `CancelRequests` now cancels every generation of a request ID submitted before the call, queued or already claimed, instead of only the newest one. A submission that reuses the ID after the call still runs. This needs both the producer and the processor at this version; with either one older, a cancel covers only the newest generation, as before.
