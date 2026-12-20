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
// become a label at all:
//
//   - CREATE or ALTER of a ROLE or USER, and any text that holds the word
//     PASSWORD, since those may carry a credential;
//   - a text whose literals cannot be told apart, such as an unclosed quote
//     or dollar tag: its rest could be a literal, so it fails closed.
//
// A label never holds the value after PASSWORD, even if the first rule were
// taken away.
func QueryLabel(q string, limit int) (string, bool) {
	if passwordWord.MatchString(q) {
		return "", false
	}
	label, ok := normalise(RedactPassword(q), limit)
	if !ok || roleStatement.MatchString(label) {
		return "", false
	}
	return label, true
}

// NormaliseQuery is QueryLabel's normalising alone: the label, or "" when
// the text cannot be normalised safely.
func NormaliseQuery(q string, limit int) string {
	label, _ := normalise(q, limit)
	return label
}

// normalise turns a query text into a short label of bounded variety:
// comments go; string literals ('…', E'…', U&'…', $$…$$, $tag$…$tag$) and
// number literals become ?; runs of white space become one space; the result
// keeps at most limit characters, ending in "…" when cut. The input is cut to
// 4 × limit characters first, so a huge text costs little. It returns false
// when a literal is not closed in a text that was not cut: what follows could
// be literal content. pg_stat_statements' texts already hold $1 for literals;
// the texts of pg_stat_activity do not.
//
// Every step moves forward by at least one byte, so it always ends.
func normalise(q string, limit int) (string, bool) {
	cut := false
	if limit > 0 && utf8.RuneCountInString(q) > 4*limit {
		q, cut = string([]rune(q)[:4*limit]), true
	}
	var b strings.Builder
	space := false
	// word tells whether the last thing kept continues a name or a
	// parameter (t1, a$b, $1, é1): then a quote, digit or $ that follows is
	// part of it, not the start of a literal. A literal, a space or an
	// operator ends a word, as in Postgres's lexer.
	word := false
	emit := func(s string, isWord bool) {
		if space && b.Len() > 0 {
			b.WriteByte(' ')
		}
		space = false
		b.WriteString(s)
		word = isWord
	}
	// literal emits ? for a literal that ends at end (-1: not closed).
	literal := func(end int) (int, bool) {
		if end < 0 {
			if !cut {
				return 0, false
			}
			end = len(q)
		}
		emit("?", false)
		return end, true
	}
	for i := 0; i < len(q); {
		r, size := utf8.DecodeRuneInString(q[i:])
		var ok bool
		switch {
		case strings.HasPrefix(q[i:], "--"):
			if end := strings.IndexByte(q[i:], '\n'); end >= 0 {
				i += end + 1
			} else {
				i = len(q)
			}
			space, word = true, false
		case strings.HasPrefix(q[i:], "/*"):
			if end := strings.Index(q[i+2:], "*/"); end >= 0 {
				i += end + 4
			} else {
				i = len(q)
			}
			space, word = true, false
		case (r == 'E' || r == 'e') && i+1 < len(q) && q[i+1] == '\'' && !word:
			if i, ok = literal(skipEscapeString(q, i+1)); !ok {
				return "", false
			}
		case (r == 'U' || r == 'u') && strings.HasPrefix(q[i+1:], "&'") && !word:
			if i, ok = literal(skipString(q, i+2)); !ok {
				return "", false
			}
		case r == '\'':
			if i, ok = literal(skipString(q, i)); !ok {
				return "", false
			}
		case r == '$' && !word:
			tag := dollarTag(q, i)
			if tag == "" {
				emit("$", true)
				i++
				break
			}
			end := strings.Index(q[i+len(tag):], tag)
			if end >= 0 {
				end = i + len(tag) + end + len(tag)
			}
			if i, ok = literal(end); !ok {
				return "", false
			}
		case r < utf8.RuneSelf && isDigit(byte(r)) && !word:
			for i < len(q) && (isDigit(q[i]) || q[i] == '.') {
				i++
			}
			emit("?", false)
		case unicode.IsSpace(r):
			space, word = true, false
			i += size
		default:
			emit(q[i:i+size], isWordRune(r))
			i += size
		}
	}
	return shorten(b.String(), limit), true
}

// skipString returns the index after the standard string literal whose
// opening quote is at i (” inside it is a quote), or -1 when it is not
// closed.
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
	return -1
}

// skipEscapeString is skipString for an E'…' literal, where a backslash
// escapes the next byte.
func skipEscapeString(q string, i int) int {
	for j := i + 1; j < len(q); j++ {
		switch q[j] {
		case '\\':
			j++
		case '\'':
			if j+1 < len(q) && q[j+1] == '\'' {
				j++
				continue
			}
			return j + 1
		}
	}
	return -1
}

// dollarTag is the dollar-quote opener at i ($$ or $tag$), or "" when there
// is none ($1 is a parameter; a lone $ is a character).
func dollarTag(q string, i int) string {
	j := i + 1
	for j < len(q) {
		c := q[j]
		if c == '$' {
			return q[i : j+1]
		}
		ident := c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= utf8.RuneSelf
		if !ident && !(j > i+1 && isDigit(c)) {
			return ""
		}
		j++
	}
	return ""
}

// isWordRune tells whether r can be part of a name or a parameter.
func isWordRune(r rune) bool {
	return r == '$' || r == '_' || r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= utf8.RuneSelf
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
