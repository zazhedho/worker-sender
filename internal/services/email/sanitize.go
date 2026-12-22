package email

import (
	"regexp"
	"strings"
	"unicode"
)

func Sanitize(detail, recipient string) string {
	if recipient != "" {
		pattern := regexp.MustCompile("(?i)" + regexp.QuoteMeta(recipient))
		detail = pattern.ReplaceAllString(detail, "[recipient]")
	}
	detail = strings.Map(func(char rune) rune {
		if unicode.IsControl(char) {
			return -1
		}
		return char
	}, detail)
	runes := []rune(detail)
	if len(runes) > 300 {
		return string(runes[:300])
	}
	return detail
}
