#!/usr/bin/env bash
# Compare the event's base with the exact merge tested by the required jobs.
set -euo pipefail
export LC_ALL=C GOTOOLCHAIN=local GOWORK=off
SECONDS=0
fail() {
  # Only fixed stage names, never source, profile lines or test output.
  printf 'Coverage unavailable at %s after %ss.\n' "$1" "$SECONDS" >&2
  exit 1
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
      go test -mod=readonly -count=1 -timeout 10m -v -covermode=set -coverprofile="$profile" ./...
    ) > "$work/tests.log" 2>&1; then
      if grep -q 'panic: test timed out' "$work/tests.log"; then fail "$stage timeout"; fi
      if grep -Eq '^[[:space:]]*--- FAIL:' "$work/tests.log"; then fail "$stage failed test"; fi
      if grep -Eq '\[(build|setup) failed\]' "$work/tests.log"; then fail "$stage build"; fi
      fail "$stage go test"
    fi
    awk '/^[[:space:]]*--- SKIP:/ { exit 1 }' "$work/tests.log" || fail "$stage skipped test"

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
