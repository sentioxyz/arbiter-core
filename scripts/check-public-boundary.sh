#!/usr/bin/env bash
set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
cd "$repo_root"

reject_matches() {
  local message=$1 pattern=$2 status
  shift 2
  if git grep -ilE "$pattern" -- "$@"; then
    echo "$message" >&2
    exit 1
  else
    status=$?
    # Only a clean no-match is success. Do not mask Git errors.
    if [ "$status" -ne 1 ]; then exit "$status"; fi
  fi
}

reject_matches "Private control-plane imports are not allowed." \
  '"github\.com/sentioxyz/arbiter(/|")' '*.go'
reject_matches "Cite internal designs by title and date only." \
  'sentio-ws|internal-docs/|arbiter#[0-9]+|github\.com/sentioxyz/arbiter([/#?[:space:]]|$)' \
  ':(icase)*.md' ':(icase)*.mdx' ':(icase)*.rst'
