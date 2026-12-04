package prom

import (
	"strings"
	"testing"
)

func TestFamilyAndSamples(t *testing.T) {
	t.Parallel()
	var b strings.Builder
	Family(&b, "skylab_x_total", "counter", "What it counts.\nSecond line, a \\ too.")
	Sample(&b, "skylab_x_total", 3)
	Sample(&b, "skylab_x_total", 0, "outbox", "users", "reason", "expired")
	want := "# HELP skylab_x_total What it counts.\\nSecond line, a \\\\ too.\n" +
		"# TYPE skylab_x_total counter\n" +
		"skylab_x_total 3\n" +
		`skylab_x_total{outbox="users",reason="expired"} 0` + "\n"
	if got := b.String(); got != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
}

// A label value is escaped as the text format says, not as Go quotes it:
// non-ASCII text stays as it is.
func TestLabelValuesAreEscaped(t *testing.T) {
	t.Parallel()
	var b strings.Builder
	Sample(&b, "m", 1, "kind", "a\"b\\c\nd", "name", "çağrı")
	want := `m{kind="a\"b\\c\nd",name="çağrı"} 1` + "\n"
	if got := b.String(); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}
