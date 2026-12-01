#!/usr/bin/env bash
# Show that the tests catch each planted bug. Each build goes to its own
# target directory, so target/release keeps the correct binaries.
#
#   scripts/test-planted-bugs.sh
#
# Every bug must make at least one test fail; the script fails if not.
set -uo pipefail
cd "$(dirname "$0")/.."
status=0
for bug in bug-no-freeze bug-trust-router; do
  out=$(cargo test --release -q --no-fail-fast --features "$bug" --target-dir "target/$bug" \
        --test migration --test commands 2>&1)
  failed=$(echo "$out" | grep -E '^    [a-z_]+$' | sort -u | tr -s ' \n' ' ')
  if [ -n "$failed" ]; then
    echo "$bug: caught by$failed"
  else
    echo "$bug: NOT CAUGHT, every test passed"
    status=1
  fi
done
exit $status
