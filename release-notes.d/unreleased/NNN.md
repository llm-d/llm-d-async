---
pr: NNN
url: https://github.com/llm-d/llm-d-async/pull/NNN
author: sohom-cs
date: 2026-12-29
---
The `redis-sortedset` processor no longer deletes requests whose `request_kind` it does not know, as after a rollback. It holds them in `<queue>:unrecognized:<request_kind>`, and the next processor that knows the kind puts them back into their queue. The new gauge `llm_d_async_async_unrecognized_requests` counts them. Redis drops held requests after seven days.
