#!/usr/bin/env bash
set -euo pipefail

# The runner stages this script as a stand-in for a libtest binary.
if [[ ${1:-} == --list ]]; then
  shift
  if [[ "$*" == "$EXPECTED" ]]; then
    echo 'fixture::mount: test'
  fi
  exit 0
fi

sudo() {
  [[ $1 == --preserve-env ]]
  shift 2
  [[ "$SPACE_CI_REQUIRE_TEST_PRIVILEGE" == 1 && "$*" == "$EXPECTED" ]]
  echo elevated
}
export -f sudo
export SPACE_PRIVILEGED_TEST_FILTERS=$'fixture::mount\nfixture::volume'
export SPACE_CI_REQUIRE_TEST_PRIVILEGE=unprivileged
unset TESTBRIDGE_TEST_ONLY
run=(bash "$1" "$0" --skip=fixture::mount --skip=fixture::volume --skip=other)
export EXPECTED="--skip=other fixture::mount fixture::volume"
[[ "$("${run[@]}")" == elevated ]]
export EXPECTED="--skip=other --skip=fixture::volume fixture::mount fixture::volume"
[[ "$("${run[@]}" --skip=fixture::volume)" == elevated ]]
export EXPECTED="--skip=other fixture::mount"
[[ "$("${run[@]}" fixture::mount)" == elevated ]]
[[ "$(TESTBRIDGE_TEST_ONLY=fixture::mount "${run[@]}")" == elevated ]]
if output=$("${run[@]}" missing 2>&1); then
  echo 'empty selection unexpectedly passed' >&2
  exit 1
fi
[[ $output == *"No privileged tests selected"* ]]

unset SPACE_PRIVILEGED_TEST_FILTERS
export SPACE_CI_REQUIRE_TEST_PRIVILEGE=1
export EXPECTED="--skip=other"
[[ "$(bash "$1" "$0" --skip=other)" == elevated ]]
