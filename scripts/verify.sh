#!/usr/bin/env bash
# Run every check this project has, in order, and print a summary.
#
#   scripts/verify.sh           # about 6 minutes
#   scripts/verify.sh --quick   # skip the long checker runs (about 2 minutes)
#
# Exit status is 0 only if every stage passed. See TESTING.md for what each
# stage proves.
set -uo pipefail
cd "$(dirname "$0")/.."
QUICK=0
[ "${1:-}" = "--quick" ] && QUICK=1

names=()
results=()
notes=()

stage() { # name note command...
  local name="$1" note="$2"
  shift 2
  printf '\n\033[1m==> %s\033[0m (%s)\n' "$name" "$note"
  if "$@"; then
    names+=("$name")
    results+=(PASS)
    notes+=("$note")
  else
    names+=("$name")
    results+=(FAIL)
    notes+=("$note")
  fi
}

# Every planted bug must make the tests fail; the script already inverts that,
# so a zero exit means "each bug was caught".
stage "format" "cargo fmt --check" cargo fmt --check
stage "lint" "clippy with warnings denied" cargo clippy --all-targets -q -- -D warnings
stage "tests" "59 unit and integration tests" cargo test --release -q
stage "planted bugs" "each deliberate bug is caught" scripts/test-planted-bugs.sh
# The feature builds above leave target/release holding a bugged binary.
cargo build --release -q
stage "requirements" "58 live checks, one per requirement" scripts/requirements.sh
stage "checker" "mrc-check, default schedule" scripts/check.sh --duration 25s
if [ "$QUICK" = 0 ]; then
  stage "checker strict" "stale reads also fail the run" scripts/check.sh --strict --duration 30s
  stage "checker churn" "changes over and over, full speed" \
    scripts/check.sh --strict --repeat --rate 0 \
    --schedule "sleep:2,stop,add,sleep:1,cont,sleep:1,stop,remove,sleep:1,cont,sleep:1" \
    --duration 30s
  # The run that matters most. At full speed a migration finishes in about a
  # millisecond, so hardly any write lands in the window and a broken
  # protocol can still pass. Slowing the copy down is what makes the
  # bug-no-freeze build fail, so it is also what gives a real race a chance.
  stage "checker slow copy" "migrations slowed, so races have a window" \
    env NODE_ARGS="--chunk-keys 2 --chunk-pause-ms 30" \
    scripts/check.sh --strict --duration 30s
fi

echo
echo "=============================================================="
echo " Summary"
echo "=============================================================="
bad=0
for i in "${!names[@]}"; do
  if [ "${results[$i]}" = PASS ]; then
    printf '  \033[32mPASS\033[0m  %-16s %s\n' "${names[$i]}" "${notes[$i]}"
  else
    printf '  \033[31mFAIL\033[0m  %-16s %s\n' "${names[$i]}" "${notes[$i]}"
    bad=1
  fi
done
echo
if [ "$bad" = 0 ]; then
  echo "Everything passed."
else
  echo "Something failed; scroll up for the detail." >&2
fi
exit "$bad"
