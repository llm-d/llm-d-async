---
name: New Release
about: Track an llm-d-async release or release candidate
title: "Release vX.Y.Z"
---

Follow [RELEASING.md](https://github.com/llm-d/llm-d-async/blob/main/RELEASING.md) and record the target tag and branch:

- Version: `vX.Y.Z` or `vX.Y.Z-rc.N`
- Branch: `release-X.Y`
- Upstream remote: `origin` (adjust for your clone)

## Prepare

- [ ] Confirm release permissions, signing setup, Go, `jq`, Helm, and `helm-unittest`.
- [ ] Create or update the clean `release-X.Y` branch from the appropriate `main` commit.
- [ ] If the release branch predates this process, backport the chart-version helper, `set-version` update, and tagged-release CI check through a PR.
- [ ] Run `make set-version VERSION=vX.Y.Z` (use the RC tag for an RC); review Go module references and both `Chart.yaml` fields.
- [ ] For a final release, run `make release-notes VERSION=vX.Y.Z` once and review `RELEASE-NOTES.md`. Keep fragments for an RC.
- [ ] Run release-note lint, chart metadata check, Helm lint and unit tests, and relevant Go CI checks.
- [ ] Merge the release preparation PR into the release branch.

## Publish

- [ ] Create and push a signed, annotated `vX.Y.Z` tag (or RC tag) on the merged release commit.
- [ ] Verify the `CI - Tag Go Submodules` run produced `api/`, `pipeline/`, `producer/`, and `producer-sql/` tags.
- [ ] Verify the release workflow published multi-architecture GHCR images and the GHCR OCI chart with the tag.
- [ ] Create and publish the GitHub Release with the relevant notes; mark an RC as a pre-release and verify the workflow triggered by publishing.
- [ ] Announce the release through the project's usual channels.

## Follow up

- [ ] If released from a release branch, sync final `RELEASE-NOTES.md` and applicable changes back to `main` through a PR; keep the `main` chart at `v0`/`main`.
- [ ] Update downstream chart version pins and guides where needed.
