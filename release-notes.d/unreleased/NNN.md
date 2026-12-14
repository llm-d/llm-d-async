---
pr: NNN
url: https://github.com/llm-d/llm-d-async/pull/NNN
author: sohom-cs
date: 2026-12-14
---
The chart adds a `checksum/config` annotation to the processor pod whenever it renders the AP ConfigMap, so a `helm upgrade` that changes only `ap.workerPools`, `ap.transformConfig` or `ap.requestMergePolicyConfig` rolls the pod instead of needing `kubectl rollout restart`.
