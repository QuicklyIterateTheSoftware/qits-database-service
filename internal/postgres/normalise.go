package postgres

import (
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

var (
	// passwordWord marks a text that may carry a credential.
	passwordWord = regexp.MustCompile(`(?i)\bpassword\b`)
	// passwordLiteral is the value after PASSWORD: a string or a parameter.
	passwordLiteral = regexp.MustCompile(`(?i)(\bpassword\s+)('(?:[^']|'')*'?|\$\d+)`)
	// roleStatement is a utility statement that creates or changes a role.
	roleStatement = regexp.MustCompile(`(?i)^\s*(create|alter)\s+(role|user)\b`)
)

// RedactPassword replaces the value after PASSWORD (any case, quoted or as
// $n) with '***'.
func RedactPassword(q string) string {
	return passwordLiteral.ReplaceAllString(q, "${1}'***'")
}

// QueryLabel is the label of a query text, or false when the text must not
// become a label at all: CREATE or ALTER of a ROLE or USER, and any text that
// holds the word PASSWORD, since those may carry a credential. A label never
// holds the value after PASSWORD, even if that rule were taken away.
func QueryLabel(q string, limit int) (string, bool) {
	if passwordWord.MatchString(q) {
		return "", false
	}
	label := NormaliseQuery(RedactPassword(q), limit)
	if roleStatement.MatchString(label) {
		return "", false
	}
	return label, true
}

// NormaliseQuery turns a query text into a short label of bounded variety:
// comments go, string and number literals become ?, runs of white space
// become one space, and the result keeps at most limit characters, ending in
// "…" when cut. pg_stat_statements' texts already hold $1 for literals; the
// texts of pg_stat_activity do not.
func NormaliseQuery(q string, limit int) string {
	var b strings.Builder
	space := false
	emit := func(r rune) {
		if space && b.Len() > 0 {
			b.WriteByte(' ')
		}
		space = false
		b.WriteRune(r)
	}
	for i := 0; i < len(q); {
		r, size := utf8.DecodeRuneInString(q[i:])
		switch {
		case strings.HasPrefix(q[i:], "--"):
			end := strings.IndexByte(q[i:], '\n')
			if end < 0 {
				i = len(q)
			} else {
				i += end
			}
			space = true
			continue
		case strings.HasPrefix(q[i:], "/*"):
			end := strings.Index(q[i+2:], "*/")
			if end < 0 {
				i = len(q)
			} else {
				i += end + 4
			}
			space = true
			continue
		case r == '\'':
			i = skipString(q, i)
			emit('?')
			continue
		case unicode.IsSpace(r):
			space = true
		case unicode.IsDigit(r) && !wordBefore(q, i):
			for i < len(q) && (isDigit(q[i]) || q[i] == '.') {
				i++
			}
			emit('?')
			continue
		default:
			emit(r)
		}
		i += size
	}
	return shorten(b.String(), limit)
}

// skipString returns the index after the string literal that starts at i;
// ” inside it is an escaped quote.
func skipString(q string, i int) int {
	for j := i + 1; j < len(q); j++ {
		if q[j] == '\'' {
			if j+1 < len(q) && q[j+1] == '\'' {
				j++
				continue
			}
			return j + 1
		}
	}
	return len(q)
}

// wordBefore tells whether the byte before i continues a name or a
// parameter ($1, t1), so its digits are not a literal.
func wordBefore(q string, i int) bool {
	if i == 0 {
		return false
	}
	c := q[i-1]
	return c == '$' || c == '_' || isDigit(c) || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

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
