#!/usr/bin/env bash
# Set or verify the chart metadata committed for a release tag.
set -euo pipefail

mode="${1:-}"
version="${2:-}"
if [[ "${mode}" != "set" && "${mode}" != "check" ]] || [[ ! "${version}" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$ ]]; then
  echo "usage: $0 {set|check} vX.Y.Z[-prerelease]" >&2
  exit 2
fi

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
chart="${repo_root}/charts/llm-d-async/Chart.yaml"

if [[ "${mode}" == "check" ]]; then
  awk -v expected="${version}" '
    /^version:/ {
      value = $0; sub(/^version:[[:space:]]*/, "", value); gsub(/"/, "", value)
      if (value != expected) bad = 1
      versions++
    }
    /^appVersion:/ {
      value = $0; sub(/^appVersion:[[:space:]]*/, "", value); gsub(/"/, "", value)
      if (value != expected) bad = 1
      app_versions++
    }
    END { if (bad || versions != 1 || app_versions != 1) exit 1 }
  ' "${chart}" || {
    echo "Chart.yaml version and appVersion must both match ${version}" >&2
    exit 1
  }
  exit 0
fi

tmp="$(mktemp "${chart}.XXXXXX")"
trap 'rm -f "${tmp}"' EXIT
awk -v version="${version}" '
  /^version:/ { print "version: " version; versions++; next }
  /^appVersion:/ { print "appVersion: \"" version "\""; app_versions++; next }
  { print }
  END { if (versions != 1 || app_versions != 1) exit 1 }
' "${chart}" > "${tmp}" || {
  echo "Chart.yaml must contain one version and one appVersion field" >&2
  exit 1
}
chmod 644 "${tmp}"
mv "${tmp}" "${chart}"
