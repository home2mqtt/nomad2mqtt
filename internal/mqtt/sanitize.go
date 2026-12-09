package mqtt

import (
	"strings"
	"unicode"
)

// SanitizeSegment replaces MQTT topic wildcard/separator characters ('/', '+', '#')
// and whitespace with '_'. Returns "_" if the input is empty.
func SanitizeSegment(s string) string {
	if s == "" {
		return "_"
	}
	return strings.Map(func(r rune) rune {
		switch r {
		case '/', '+', '#':
			return '_'
		default:
			if unicode.IsSpace(r) {
				return '_'
			}
			return r
		}
	}, s)
}

