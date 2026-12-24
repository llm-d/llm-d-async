---
pr: NNN
url: https://github.com/llm-d/llm-d-async/pull/NNN
author: sohom-cs
date: 2026-12-23
---
The experimental gauges `llm_d_async_async_deadline_required_replicas` and `llm_d_async_async_pool_deadline_required_replicas` publish the requirement as a fraction instead of rounding it up to at least 1, so a KEDA `activationThreshold` below 1 can leave a deployment at zero until its queued work needs a replica. `docs/deadline-scaling.md` shows the trigger, and a query that keeps a replica while requests are in flight.
