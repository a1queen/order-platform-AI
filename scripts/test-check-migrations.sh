#!/usr/bin/env bash
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
checker="$script_dir/check-migrations.sh"
tmp_dir=$(mktemp -d)
repo="$tmp_dir/repo"
output_file="$tmp_dir/check-output"
mkdir -p "$tmp_dir/empty-hooks"
trap 'rm -rf "$tmp_dir"' EXIT

baseline_migration='services/order-service/src/main/resources/db/migration/V1__baseline.sql'
nested_space_migration='modules/nested-service/src/main/resources/db/migration/V1__nested file.sql'
added_migration='services/order-service/src/main/resources/db/migration/V99__new_feature.sql'
unrelated_file='README-test.txt'

configure_repo() {
  git -C "$repo" config user.name 'Migration Checker Test'
  git -C "$repo" config user.email 'migration-checker-test@example.invalid'
  git -C "$repo" config core.hooksPath "$tmp_dir/empty-hooks"
  git -C "$repo" config core.autocrlf false
  git -C "$repo" config commit.gpgsign false
}

reset_repo() {
  rm -rf -- "$repo"
  mkdir -p "$repo"
  git -C "$repo" init --quiet
  configure_repo
  mkdir -p "$repo/$(dirname -- "$baseline_migration")" \
    "$repo/$(dirname -- "$nested_space_migration")"
  printf 'CREATE TABLE baseline (id BIGINT PRIMARY KEY);\n' >"$repo/$baseline_migration"
  printf 'CREATE TABLE nested_baseline (id BIGINT PRIMARY KEY);\n' >"$repo/$nested_space_migration"
  printf 'baseline\n' >"$repo/$unrelated_file"
  git -C "$repo" add -- .
  git -C "$repo" commit --quiet -m 'Initial repository state'
  base_commit=$(git -C "$repo" rev-parse HEAD)
}

assert_status() {
  expected=$1
  actual=$2
  description=$3
  if [[ $actual -ne $expected ]]; then
    printf 'FAIL: %s: expected exit %s, got %s\n' "$description" "$expected" "$actual" >&2
    cat "$output_file" >&2
    exit 1
  fi
  printf 'PASS: %s\n' "$description"
}

assert_output_contains() {
  expected=$1
  description=$2
  output=$(<"$output_file")
  if [[ $output != *"$expected"* ]]; then
    printf 'FAIL: %s: expected output to contain %s\n' "$description" "$expected" >&2
    cat "$output_file" >&2
    exit 1
  fi
}

run_staged() {
  expected=$1
  description=$2
  allow_edit=${3:-false}
  if (cd -- "$repo" && ALLOW_MIGRATION_EDIT="$allow_edit" bash "$checker" --staged) >"$output_file" 2>&1; then
    actual=0
  else
    actual=$?
  fi
  assert_status "$expected" "$actual" "$description"
}

run_range() {
  expected=$1
  description=$2
  base=$3
  head=$4
  allow_edit=${5:-false}
  if (cd -- "$repo" && ALLOW_MIGRATION_EDIT="$allow_edit" bash "$checker" --range "$base" "$head") >"$output_file" 2>&1; then
    actual=0
  else
    actual=$?
  fi
  assert_status "$expected" "$actual" "$description"
}

reset_repo
printf 'CREATE TABLE nested_baseline (id BIGINT PRIMARY KEY, changed BOOLEAN);\n' >"$repo/$nested_space_migration"
git -C "$repo" add -- "$nested_space_migration"
run_staged 1 'staged modification of nested V1 migration with a space in its filename fails'
assert_output_contains 'V1__nested' 'nested spaced migration path is reported'
assert_output_contains 'Create the next versioned migration instead.' 'migration violation includes the next-version hint'
git -C "$repo" commit --quiet -m 'Modify nested migration'
head_commit=$(git -C "$repo" rev-parse HEAD)
run_range 1 'range modification of nested V1 migration with a space in its filename fails' "$base_commit" "$head_commit"

reset_repo
rm -- "$repo/$baseline_migration"
git -C "$repo" add -u -- "$baseline_migration"
run_staged 1 'staged deletion of V1 migration fails'
git -C "$repo" commit --quiet -m 'Delete migration'
head_commit=$(git -C "$repo" rev-parse HEAD)
run_range 1 'range deletion of V1 migration fails' "$base_commit" "$head_commit"

reset_repo
git -C "$repo" mv -- "$baseline_migration" 'services/order-service/src/main/resources/db/migration/V1__renamed.sql'
run_staged 1 'staged rename of V1 migration fails when rename detection is disabled'
git -C "$repo" commit --quiet -m 'Rename migration'
head_commit=$(git -C "$repo" rev-parse HEAD)
run_range 1 'range rename of V1 migration fails when rename detection is disabled' "$base_commit" "$head_commit"

reset_repo
mkdir -p "$repo/$(dirname -- "$added_migration")"
printf 'CREATE TABLE new_feature (id BIGINT PRIMARY KEY);\n' >"$repo/$added_migration"
git -C "$repo" add -- "$added_migration"
run_staged 0 'staged addition of V99 migration passes'
git -C "$repo" commit --quiet -m 'Add V99 migration'
head_commit=$(git -C "$repo" rev-parse HEAD)
run_range 0 'range addition of V99 migration passes' "$base_commit" "$head_commit"

reset_repo
printf 'updated documentation\n' >"$repo/$unrelated_file"
git -C "$repo" add -- "$unrelated_file"
run_staged 0 'staged non-migration change passes'
git -C "$repo" commit --quiet -m 'Update unrelated file'
head_commit=$(git -C "$repo" rev-parse HEAD)
run_range 0 'range non-migration change passes' "$base_commit" "$head_commit"

reset_repo
mkdir -p "$repo/$(dirname -- "$added_migration")"
printf 'CREATE TABLE staged_feature (id BIGINT PRIMARY KEY);\n' >"$repo/$added_migration"
git -C "$repo" add -- "$added_migration"
printf 'CREATE TABLE staged_feature (id BIGINT PRIMARY KEY, updated BOOLEAN);\n' >"$repo/$added_migration"
run_staged 0 'staged addition modified again before commit remains an allowed addition'

reset_repo
printf 'CREATE TABLE baseline (id BIGINT PRIMARY KEY, updated BOOLEAN);\n' >"$repo/$baseline_migration"
git -C "$repo" add -- "$baseline_migration"
run_staged 1 'staged modification of an existing V1 migration after its baseline commit fails'
run_staged 0 'allow-migration-edit override downgrades a staged violation to a warning' true
assert_output_contains '::warning::' 'migration override emits a warning'

rm -rf -- "$repo"
mkdir -p "$repo"
git -C "$repo" init --quiet
configure_repo
mkdir -p "$repo/$(dirname -- "$added_migration")"
printf 'CREATE TABLE initial_feature (id BIGINT PRIMARY KEY);\n' >"$repo/$added_migration"
git -C "$repo" add -- "$added_migration"
run_staged 0 'staged addition passes in a repository with no initial commit'

reset_repo
root_commit=$base_commit
git -C "$repo" checkout --quiet -b migration-base
printf 'CREATE TABLE base_only (id BIGINT PRIMARY KEY);\n' >"$repo/services/order-service/src/main/resources/db/migration/V3__base_only.sql"
git -C "$repo" add -- 'services/order-service/src/main/resources/db/migration/V3__base_only.sql'
git -C "$repo" commit --quiet -m 'Add base-only V3 migration'
base_branch_commit=$(git -C "$repo" rev-parse HEAD)
git -C "$repo" checkout --quiet -b migration-head "$root_commit"
printf 'head branch change\n' >"$repo/head-only.txt"
git -C "$repo" add -- head-only.txt
git -C "$repo" commit --quiet -m 'Change head branch only'
head_branch_commit=$(git -C "$repo" rev-parse HEAD)
run_range 0 'diverged range passes when only base gained a V3 migration' "$base_branch_commit" "$head_branch_commit"

printf 'All migration checker tests passed.\n'