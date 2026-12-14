#!/usr/bin/env bash
set -euo pipefail

usage() {
  printf 'Usage: %s --staged | --range <base> <head>\n' "$0" >&2
  exit 2
}

if [[ $# -eq 1 && $1 == --staged ]]; then
  mode=staged
elif [[ $# -eq 3 && $1 == --range ]]; then
  mode=range
  base_ref=$2
  head_ref=$3
else
  usage
fi

diff_file=$(mktemp)
trap 'rm -f "$diff_file"' EXIT

if [[ $mode == staged ]]; then
  if git rev-parse --verify HEAD >/dev/null 2>&1; then
    git diff --cached --name-status --no-renames -z HEAD >"$diff_file"
  else
    git diff --cached --name-status --no-renames -z >"$diff_file"
  fi
else
  if ! base_sha=$(git rev-parse --verify --end-of-options "${base_ref}^{commit}" 2>/dev/null); then
    printf 'Error: base revision is not a valid commit: %s\n' "$base_ref" >&2
    exit 2
  fi
  if ! head_sha=$(git rev-parse --verify --end-of-options "${head_ref}^{commit}" 2>/dev/null); then
    printf 'Error: head revision is not a valid commit: %s\n' "$head_ref" >&2
    exit 2
  fi
  if ! merge_base=$(git merge-base "$base_sha" "$head_sha"); then
    printf 'Error: no merge-base exists for the requested revisions.\n' >&2
    exit 2
  fi
  git diff --name-status --no-renames -z "$merge_base" "$head_sha" >"$diff_file"
fi

violations=0
while IFS= read -r -d '' status; do
  if ! IFS= read -r -d '' path; then
    printf 'Error: malformed NUL-delimited output from git diff.\n' >&2
    exit 2
  fi

  if [[ $path =~ (^|/)db/migration/V[^/]*\.sql$ ]]; then
    if [[ $status == A ]]; then
      printf 'Allowed new migration: %q\n' "$path"
    elif [[ ${ALLOW_MIGRATION_EDIT:-false} == true ]]; then
      printf '::warning::Flyway migration change (%s): %q. Create the next versioned migration instead.\n' "$status" "$path"
    else
      printf 'Flyway migration violation (%s): %q. Create the next versioned migration instead.\n' "$status" "$path" >&2
      violations=$((violations + 1))
    fi
  fi
done <"$diff_file"

if [[ $violations -gt 0 ]]; then
  printf 'Flyway migration immutability check failed (%s violation(s)).\n' "$violations" >&2
  exit 1
fi

printf 'Flyway migration immutability check passed.\n'