---
pr: NNN
url: https://github.com/llm-d/llm-d-async/pull/NNN
author: sohom-cs
date: 2026-12-25
---
`redis-quota` gate in `concurrency` mode: the counter no longer expires while a request holds a slot for longer than `window`, so requests over `limit` are no longer admitted when every slot stays busy that long.
