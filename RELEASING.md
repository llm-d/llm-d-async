# Releasing llm-d-async

The checked-in `charts/llm-d-async/Chart.yaml` controls installs from a Git
checkout. On `main`, its `version: v0` and `appVersion: main` match the rolling
chart and image published by the `main` release workflow. The chart defaults
to the `main` image, which must support the flags rendered by the `main` chart.
On a release branch, set both fields to that release's tag before tagging; the
tagged workflow checks the committed metadata before publishing. A Git checkout
should use the image built for its branch or tag. For another development branch,
set `ap.image.tag` explicitly if its chart needs behavior not yet in the `main`
image.

## Prerequisites

- Permission to merge the release preparation PR and push `v*` tags to the
  upstream repository, including any required tag-signing setup.
- Go and `jq` for `make set-version`; Helm and the `helm-unittest` plugin for
  chart validation. CI installs `yq` for chart publishing.
- A clean checkout of the release branch and a chosen tag, either `vX.Y.Z` or
  `vX.Y.Z-rc.N`. Set `REMOTE` to the upstream remote in your clone.

```bash
export REMOTE=origin
export BRANCH_VERSION=X.Y
export VERSION=vX.Y.Z       # or vX.Y.Z-rc.N
git fetch "$REMOTE"
```

Use `release-${BRANCH_VERSION}` for an RC and its final release. For the first
RC, create the branch from current `main` if it does not exist:

```bash
git switch -c "release-${BRANCH_VERSION}" "$REMOTE/main"
```

For an existing remote release branch, check it out with
`git switch --track "$REMOTE/release-${BRANCH_VERSION}"`, or use
`git switch "release-${BRANCH_VERSION}"` if it is already local. Fast-forward
an existing local branch with
`git pull --ff-only "$REMOTE" "release-${BRANCH_VERSION}"` before preparation.
Confirm that the branch is clean; do not reset away local changes.
Existing release branches may predate this procedure. Before preparing a tag,
check that the branch contains the updated `make set-version` target,
`scripts/chart-version.sh`, and the tagged-release CI check. Backport those
changes through a reviewed PR if they are missing; merging them into `main`
does not update an existing release branch.

## Prepare the release branch

1. On `release-${BRANCH_VERSION}`, run `make set-version VERSION="$VERSION"`.
   This updates all cross-module Go `require` references, runs `go mod tidy`,
   and sets both chart fields to the tag, including the leading `v`. Review the
   complete Go module and chart diff. For an RC, use its `-rc.N` tag here.
2. For a **final** release, run `make release-notes VERSION="$VERSION"` once
   to assemble `release-notes.d/unreleased/*.md` into `RELEASE-NOTES.md`. RCs
   keep the fragments for the final release; use a draft of the pending notes
   for the RC's GitHub Release. Do not run the assembler twice for the same
   final tag, because it prepends another release section.
3. Run `make release-notes-lint`, `scripts/chart-version.sh check "$VERSION"`,
   `helm lint charts/llm-d-async`, `helm unittest charts/llm-d-async`, and
   `git diff --check`. Run repository CI checks appropriate to the Go changes.
4. Open and merge a release preparation PR into the release branch. Verify the
   merged commit still has the intended chart metadata and release notes.

To promote an RC to the final release, prepare and merge a new PR on the same
branch with `make set-version VERSION=vX.Y.Z`. Assemble the release notes then.

## Tag and verify artifacts

From the merged release-branch commit, create and push a signed, annotated root
tag. Use the release tag that was passed to `make set-version`:

```bash
git tag -s -a "$VERSION" -m "llm-d-async $VERSION"
git push "$REMOTE" "$VERSION"
```

The tag push starts `CI - Tag Go Submodules` and the release workflow. Confirm
the submodule tags (`api/`, `pipeline/`, `producer/`, and
`producer-sql/`), the multi-architecture `ghcr.io/llm-d/llm-d-async:$VERSION`
image, and `oci://ghcr.io/llm-d/charts/llm-d-async:$VERSION`. The release
workflow checks that the tagged commit's chart metadata equals `VERSION` before
building or publishing. Its `main` build uses `v0`/`main` instead.

Create and publish the GitHub Release for the verified tag. Use the relevant
`RELEASE-NOTES.md` section for a final release, or draft notes for an RC. Mark
RC releases as pre-releases. Publishing a GitHub Release also triggers the
image/chart workflow, so verify that run as well.

## Follow up

If the release was cut from a release branch, bring final `RELEASE-NOTES.md` and
applicable changes back to `main` through a PR. Keep the checked-in `main` chart
at `version: v0` and `appVersion: main`; release-tag chart metadata belongs on
the release branch. Check downstream guides and examples for chart version pins
that should point to the new release. Keep the
[release issue checklist](.github/ISSUE_TEMPLATE/new-release.md) updated with
any repository process changes.
