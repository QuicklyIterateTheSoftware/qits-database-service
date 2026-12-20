package postgres

import (
	"regexp"
	"strings"
	"unicode/utf8"
)

var (
	// passwordWord marks a text that may carry a credential.
	passwordWord = regexp.MustCompile(`(?i)\bpassword\b`)
	// roleStatement marks a statement that creates or changes a role.
	roleStatement = regexp.MustCompile(`(?i)\b(create|alter)\s+(role|user)\b`)
)

// QueryLabel turns a pg_stat_statements text into a label, or returns false
// when the text must not become one. The text is Postgres's own normalised
// form, with constants as $1, $2 and so on; this service never parses SQL
// itself, and never exports pg_stat_activity's query text.
//
// It fails closed: a text with the word PASSWORD, or with CREATE or ALTER
// of a ROLE or USER anywhere in it, is refused, whatever else it holds.
// Runs of white space become one space, and the label keeps at most limit
// characters, ending in "…" when cut.
func QueryLabel(text string, limit int) (string, bool) {
	if passwordWord.MatchString(text) || roleStatement.MatchString(text) {
		return "", false
	}
	label := strings.Join(strings.Fields(text), " ")
	if label == "" {
		return "", false
	}
	return shorten(label, limit), true
}

func shorten(s string, limit int) string {
	if limit <= 0 || utf8.RuneCountInString(s) <= limit {
		return s
	}
	if limit == 1 {
		return "…"
	}
	runes := []rune(s)
	return strings.TrimRight(string(runes[:limit-1]), " ") + "…"
}
