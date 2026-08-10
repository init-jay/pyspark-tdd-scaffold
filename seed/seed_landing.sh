#!/usr/bin/env bash
# Lands a single file in the deployed bundle's landing volume. Idempotent:
# reruns with the same file overwrite the same destination path rather than
# accumulating duplicate copies, so this is safe to call repeatedly (e.g.
# from a Makefile/CI step) without tracking what's already been landed.
#
# landing_path/profile are resolved from `databricks bundle validate`
# instead of being hardcoded here, so this stays correct if databricks.yml's
# variables or target overrides change — see README "Seeding the landing
# volume with sample data".
set -euo pipefail

usage() {
  cat <<EOF
Usage: $(basename "$0") <file> [-t|--target TARGET]

  <file>              Path to the local file to land, e.g. seed/landing_batch_1.json
  -t, --target TARGET  Bundle target to resolve landing_path/profile from (default: dev)
EOF
}

target=dev
file=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    -t|--target)
      target="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    -*)
      echo "error: unknown option '$1'" >&2
      usage >&2
      exit 1
      ;;
    *)
      file="$1"
      shift
      ;;
  esac
done

if [[ -z "$file" ]]; then
  echo "error: missing <file> argument" >&2
  usage >&2
  exit 1
fi
if [[ ! -f "$file" ]]; then
  echo "error: '$file' not found" >&2
  exit 1
fi
if ! command -v jq >/dev/null 2>&1; then
  echo "error: this script needs jq (used to read databricks bundle validate's JSON output)" >&2
  exit 1
fi

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
bundle_json="$(cd "$repo_root" && databricks bundle validate -t "$target" --output json)"

landing_path="$(jq -r '.variables.landing_path.value // empty' <<<"$bundle_json")"
profile="$(jq -r '.workspace.profile // empty' <<<"$bundle_json")"

if [[ -z "$landing_path" ]]; then
  echo "error: could not resolve variables.landing_path for target '$target' — is the bundle deployed?" >&2
  exit 1
fi
if [[ -z "$profile" ]]; then
  echo "error: could not resolve workspace.profile for target '$target'" >&2
  exit 1
fi

dest="dbfs:${landing_path}/$(basename "$file")"

echo "landing '$file' -> '$dest' (target: $target, profile: $profile)"
databricks fs cp "$file" "$dest" --profile "$profile" --overwrite
