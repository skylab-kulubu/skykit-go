#!/usr/bin/env bash
# Run the report on local Go modules. Only the checkout metadata is synthetic.
set -euo pipefail
report=$(cd "$(dirname "$0")" && pwd)/coverage.sh
[[ -f "$report" ]] || { echo "Missing report script" >&2; exit 1; }
tmp=$(mktemp -d "${TMPDIR:-/tmp}/skykit-coverage-test.XXXXXXXX")
trap 'rm -r "$tmp"' EXIT
cd "$tmp"
export RUNNER_TEMP="$tmp" GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local GOFLAGS="-p=1"
export BASE_SHA=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
export HEAD_SHA=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
export MERGE_SHA=cccccccccccccccccccccccccccccccccccccccc

mkdir bin
cat > bin/git <<'GIT'
#!/usr/bin/env bash
case "$*" in
  '-C base rev-parse HEAD') echo "${CHECKED_OUT:-$BASE_SHA}" ;;
  '-C candidate rev-list --parents -1 HEAD') echo "${PARENTS:-$MERGE_SHA $BASE_SHA $HEAD_SHA}" ;;
  *) exit 2 ;;
esac
GIT
chmod +x bin/git
export PATH="$tmp/bin:$PATH"

# Root: 3/4 statements, including three on a single line. Submodules: 1/1
# and 1/5. The tooling module is deliberately uncompilable and out of scope.
for tree in base candidate; do
  for module in . obs/zerologobs pgmigrate tools; do
    dir="$tree/$module"
    mkdir -p "$dir"
    printf 'module example.invalid/fixture\n\ngo 1.22\n' > "$dir/go.mod"
    case "$module" in
      .) body='n := 1; n++; return n' ;;
      tools) echo 'broken' > "$dir/invalid.go"; continue ;;
      *) body='return 2' ;;
    esac
    printf 'package fixture\nfunc value() int { %s }\n' "$body" > "$dir/value.go"
    cat > "$dir/value_test.go" <<'GO'
package fixture
import "testing"
func TestValue(t *testing.T) { if value() != 2 { t.Fatal("wrong value") } }
GO
  done
  echo 'func extra() int { return 3 }' >> "$tree/value.go"
  echo 'func missing() int { n := 1; n++; n++; return n }' >> "$tree/pgmigrate/value.go"
done

expect_report() {
  local result
  result=$(bash "$report")
  [[ "$result" == *"Taban \`${BASE_SHA:0:12}\` | $1"* && "$result" == *"Birleşme \`${MERGE_SHA:0:12}\` | $2"* ]] || exit 1
  [[ "$result" == *"PR ucu \`${HEAD_SHA:0:12}\`"* && "$result" == *"**$3 yüzde puan**"* ]] || exit 1
  [[ "$result" != *fixture* && "$result" != *value.go* ]] || exit 1
}

expect_incomplete() {
  if bash "$report" > output 2>&1 || [[ -s output ]]; then
    echo "Incomplete data must not produce a report or disclose test output" >&2
    exit 1
  fi
}

# Missing or wrong base, shallow checkout, different PR head.
BASE_SHA='' expect_incomplete
CHECKED_OUT="$HEAD_SHA" expect_incomplete
PARENTS="$MERGE_SHA" expect_incomplete
PARENTS="$MERGE_SHA $BASE_SHA $MERGE_SHA" expect_incomplete

# A change to tests alone can increase or decrease coverage.
cat > candidate/extra_test.go <<'GO'
package fixture
import "testing"
func TestExtra(t *testing.T) { extra() }
GO
expect_report '5/10 | %50.00' '6/10 | %60.00' '+10.00'
mv candidate/extra_test.go base/
expect_report '6/10 | %60.00' '5/10 | %50.00' '-10.00'
cp base/extra_test.go candidate/
expect_report '6/10 | %60.00' '6/10 | %60.00' '+0.00'

for action in Skip Fatal; do
  printf 'package fixture\nimport "testing"\nfunc TestIncomplete(t *testing.T) { t.%s("private output") }\n' "$action" > base/bad_test.go
  expect_incomplete
done
echo 'broken Go' > base/bad_test.go
expect_incomplete
rm base/bad_test.go
mv candidate/pgmigrate/go.mod "$tmp/missing.mod"
expect_incomplete
echo "Coverage report tests passed"
