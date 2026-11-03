package metrics

import (
	"fmt"
	"strconv"
	"strings"
)

// The characters line protocol escapes with a backslash, per element:
// https://docs.influxdata.com/influxdb/v2/reference/syntax/line-protocol/#special-characters
const (
	measurementSpecial = `\, `
	tagSpecial         = `\,= `
)

// checkWritableName panics on a measurement or a tag key line protocol cannot write: an empty one,
// one with a newline, which cannot be escaped, or one beginning with "_", the namespace InfluxDB
// reserves.
func checkWritableName(kind, name string) {
	if name == "" {
		panic("metrics: empty " + kind)
	}
	if strings.Contains(name, "\n") {
		msg := fmt.Sprintf("metrics: %s %q has a newline", kind, name)
		panic(msg)
	}
	if name[0] == '_' {
		msg := fmt.Sprintf("metrics: %s %q begins with _", kind, name)
		panic(msg)
	}
}

// appendEscaped writes a newline, which line protocol cannot escape, as "_".
func appendEscaped(dst []byte, s, special string) []byte {
	for i := range len(s) {
		c := s[i]
		if c == '\n' {
			dst = append(dst, '_')
			continue
		}
		if strings.IndexByte(special, c) >= 0 {
			dst = append(dst, '\\')
		}
		dst = append(dst, c)
	}
	return dst
}

// appendTag omits a tag with an empty value, which line protocol does not allow.
func appendTag(dst []byte, key, value string) []byte {
	if value == "" {
		return dst
	}
	dst = append(dst, ',')
	dst = appendEscaped(dst, key, tagSpecial)
	dst = append(dst, '=')
	dst = appendEscaped(dst, value, tagSpecial)
	return dst
}

// appendFloatField writes the shortest decimal that reads back as value, so an average keeps its
// fraction: the average of 1 and 2 is 1.5, not 1.
func appendFloatField(dst []byte, name string, value float64) []byte {
	dst = append(dst, name...)
	dst = append(dst, '=')
	dst = strconv.AppendFloat(dst, value, 'f', -1, 64)
	dst = append(dst, ',')
	return dst
}

func appendField(dst []byte, name string, value int64) []byte {
	dst = append(dst, name...)
	dst = append(dst, '=')
	dst = strconv.AppendInt(dst, value, 10)
	dst = append(dst, 'i', ',')
	return dst
}
