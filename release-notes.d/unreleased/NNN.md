---
pr: NNN
url: https://github.com/llm-d/llm-d-async/pull/NNN
author: sohom-cs
date: 2026-12-08
---
Chart: the processor pod's `terminationGracePeriodSeconds` is now `ap.drainTimeout` plus 10s instead of a fixed 130s, so a drain timeout above two minutes is no longer cut short by SIGKILL. The default `2m` still gives 130s. A drain timeout that is negative or not a Go duration now fails the render.
