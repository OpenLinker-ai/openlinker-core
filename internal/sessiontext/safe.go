package sessiontext

import (
	"net/url"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

var sessionCapability = regexp.MustCompile("(?i)([0-9a-f]{64}|olatt_|/attachments/|/api/v1/attachments|/api/v1/files/)")
var sessionEscape = regexp.MustCompile("%[0-9a-fA-F]{2}")

func Safe(s string) bool {
	if !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if unicode.IsControl(r) && r != '\n' && r != '\t' || unicode.In(r, unicode.Bidi_Control) {
			return false
		}
	}
	for i := 0; i <= 4; i++ {
		flat := strings.Map(func(r rune) rune {
			if unicode.IsSpace(r) || unicode.Is(unicode.Cf, r) {
				return -1
			}
			if r == '\\' {
				return '/'
			}
			return r
		}, s)
		if sessionCapability.MatchString(flat) {
			return false
		}
		if !sessionEscape.MatchString(flat) {
			return true
		}
		s = sessionEscape.ReplaceAllStringFunc(flat, func(v string) string {
			b, _ := url.PathUnescape(v)
			return b
		})
	}
	return false
}
