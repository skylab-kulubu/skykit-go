// Package prom writes Prometheus' text exposition format (version 0.0.4),
// the format of every SKY LAB service's /v1/metrics, for the packages of
// this module. The services write the format by hand, without a client
// library; this is the same, in one place.
package prom

import (
	"math"
	"strconv"
	"strings"
)

// Family writes a family's HELP and TYPE lines.
func Family(b *strings.Builder, name, typ, help string) {
	b.WriteString("# HELP ")
	b.WriteString(name)
	b.WriteByte(' ')
	b.WriteString(escapeHelp(help))
	b.WriteString("\n# TYPE ")
	b.WriteString(name)
	b.WriteByte(' ')
	b.WriteString(typ)
	b.WriteByte('\n')
}

// Sample writes one sample: name, the label pairs (name, value, name,
// value, ...) and the value.
func Sample(b *strings.Builder, name string, value int64, labels ...string) {
	writeSeries(b, name, labels)
	b.WriteString(strconv.FormatInt(value, 10))
	b.WriteByte('\n')
}

// Float writes one sample with a value that is not a whole number (seconds,
// bytes of a gauge that may be large): the shortest text that reads back as
// the same float64, +Inf, -Inf or NaN.
func Float(b *strings.Builder, name string, value float64, labels ...string) {
	writeSeries(b, name, labels)
	b.WriteString(FormatFloat(value))
	b.WriteByte('\n')
}

// FormatFloat is a float as the text format writes it, a value or a bucket's
// le label: the shortest form that reads back as the same float64, +Inf,
// -Inf or NaN.
func FormatFloat(value float64) string {
	switch {
	case math.IsInf(value, 1):
		return "+Inf"
	case math.IsInf(value, -1):
		return "-Inf"
	case math.IsNaN(value):
		return "NaN"
	}
	return strconv.FormatFloat(value, 'g', -1, 64)
}

// writeSeries writes a sample's name, its labels and the space before the
// value.
func writeSeries(b *strings.Builder, name string, labels []string) {
	b.WriteString(name)
	if len(labels) > 0 {
		b.WriteByte('{')
		for i := 0; i+1 < len(labels); i += 2 {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(labels[i])
			b.WriteString(`="`)
			b.WriteString(escapeLabel(labels[i+1]))
			b.WriteByte('"')
		}
		b.WriteByte('}')
	}
	b.WriteByte(' ')
}

var (
	labelEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
	helpEscaper  = strings.NewReplacer(`\`, `\\`, "\n", `\n`)
)

// escapeLabel escapes a label value: backslash, double quote and line feed.
func escapeLabel(s string) string { return labelEscaper.Replace(s) }

// escapeHelp escapes a HELP text: backslash and line feed.
func escapeHelp(s string) string { return helpEscaper.Replace(s) }
