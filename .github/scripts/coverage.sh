#!/usr/bin/env bash
# Compare the event's base with the exact merge tested by the required jobs.
set -euo pipefail
export LC_ALL=C GOTOOLCHAIN=local GOWORK=off
SECONDS=0
fail() {
  # Only fixed stages and a root test declared on the trusted base.
  printf 'Coverage unavailable at %s after %ss.\n' "$1" "$SECONDS" >&2
  exit 1
}

# Read Go events, never a test's imitation of a failure in its output.
# Subtests can include user data. Only one unambiguous, short root name
# from the base commit may leave the runner.
test_failure() {
  local name
  if jq -ne 'any(inputs; .Action == "build-fail" or .FailedBuild)' "$work/tests.json" >/dev/null 2>&1; then
    fail "$stage build"
  fi
  name=$(jq -nr '
    [limit(2; inputs | select(.Action == "fail" and .Test and (.Test | contains("/") | not)) | .Test)]
    | select(length == 1) | .[0]
    | select(test("^Test[A-Z][A-Za-z0-9]{1,63}\\z") and
        (test("secret|token|pass(word|phrase|wd)|credential|apikey|privatekey|bearer|jwt"; "i") | not))
  ' "$work/tests.json" 2>/dev/null) || fail "$stage go test"
  if [[ -n "$name" ]] && git -C base grep -qE "^func $name\(t \*testing[.]T\)" "$BASE_SHA" -- '*_test.go' 2>/dev/null; then
    if [[ "$name" == TestRuntimePrometheus ]] && jq -ne '
      any(inputs; .Action == "output" and .OutputType == "error" and
        .Package == "github.com/skylab-kulubu/skykit-go/obs" and .Test == "TestRuntimePrometheus" and
        (.Output | test("^[ \\t]*runtime_test[.]go:[0-9]+: process_cpu_seconds_total = 0\\n?\\z")))
    ' "$work/tests.json" >/dev/null 2>&1; then
      fail "$stage failed test $name CPU counter"
    fi
    fail "$stage failed test $name"
  fi
  if jq -ne 'any(inputs; .Action == "fail" and .Test)' "$work/tests.json" >/dev/null 2>&1; then fail "$stage failed test"; fi
  if jq -ne 'any(inputs; .Action == "output" and (.Output | startswith("panic: test timed out after ")))' "$work/tests.json" >/dev/null 2>&1; then fail "$stage timeout"; fi
  fail "$stage go test"
}

for sha in "${BASE_SHA:-}" "${HEAD_SHA:-}" "${MERGE_SHA:-}"; do
  [[ "$sha" =~ ^[0-9a-f]{40}$ && "$sha" != 0000000000000000000000000000000000000000 ]] || fail 'checkout SHA'
done
base=$(git -C base rev-parse HEAD 2>/dev/null) || fail 'base checkout'
[[ "$base" == "$BASE_SHA" ]] || fail 'base checkout'
parents=$(git -C candidate rev-list --parents -1 HEAD 2>/dev/null) || fail 'merge checkout'
[[ "$parents" == "$MERGE_SHA $BASE_SHA $HEAD_SHA" ]] || fail 'merge parents'

# Tests and raw profiles stay local to this job. Only the table goes to stdout.
unset GITHUB_ENV GITHUB_OUTPUT GITHUB_STEP_SUMMARY GITHUB_PATH GITHUB_STATE
[[ -n "${RUNNER_TEMP:-}" ]] || fail 'workspace'
work=$(mktemp -d "$RUNNER_TEMP/skykit-coverage.XXXXXXXX" 2>/dev/null) || fail 'workspace'
trap 'rm -r "$work"' EXIT
for tree in base candidate; do
  n=0
  for module in . obs/zerologobs pgmigrate; do
    stage="$tree ${module/./root}"
    [[ -f "$tree/$module/go.mod" ]] || fail "$stage module"
    n=$((n + 1))
    profile="$work/$tree-$n.out"
    if ! (
      cd "$tree/$module" || exit 1
      go test -mod=readonly -count=1 -timeout 10m -json -covermode=set -coverprofile="$profile" ./...
    ) > "$work/tests.json" 2> "$work/build.log"; then
      test_failure
    fi
    # A package with no tests can still contribute uncovered statements.
    jq -ne 'all(inputs; .Action != "skip" or .Test == null)' "$work/tests.json" >/dev/null 2>&1 || fail "$stage skipped test"

    # Each block records a statement count and a hit bit. A source line
    # can span multiple blocks. Never average file or package percentages.
    awk '
      NR == 1 && $0 == "mode: set" { next }
      NR == 1 || !/^.+[.]go:[0-9]+[.][0-9]+,[0-9]+[.][0-9]+ [0-9]+ [01]$/ { bad = 1; exit }
      { total += $(NF - 1); if ($NF == 1) hit += $(NF - 1) }
      END { if (bad || !total) exit 1; print hit + 0, total }
    ' "$profile" 2>/dev/null >> "$work/$tree" || fail "$stage profile"
  done
done

awk -v base="${BASE_SHA:0:12}" -v head="${HEAD_SHA:0:12}" -v merge="${MERGE_SHA:0:12}" '
  NR == FNR { before += $1; allBefore += $2; next }
  { after += $1; allAfter += $2 }
  END {
    if (FNR != 3 || NR != 6 || !allBefore || !allAfter) exit 1
    b = 100 * before / allBefore
    a = 100 * after / allAfter
    print "### Go test kapsamı\n"
    print "| Sürüm | Çalıştırılan ifadeler | Kapsam |"
    print "| --- | ---: | ---: |"
    printf "| Taban `%s` | %d/%d | %%%.2f |\n", base, before, allBefore, b
    printf "| Birleşme `%s` | %d/%d | %%%.2f |\n", merge, after, allAfter, a
    printf "\nPR ucu `%s`. Tabana göre fark **%+.2f yüzde puan**.\n", head, a - b
    print "\nHer paket kendi testleriyle ölçülür. Yeni kodun testlerini incelemede değerlendirin. Kapsam birleştirmeyi engellemez."
  }
' "$work/base" "$work/candidate" 2>/dev/null || fail 'comparison'
