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
	// bareDollar marks a $ that is not a parameter such as $1: dollar-quote
	// tags ($$, $tag$, $a1$) and a trailing $.
	bareDollar = regexp.MustCompile(`\$(?:[^0-9]|$)`)
	// dataStatements are the first keywords a label may start with.
	dataStatements = map[string]bool{
		"SELECT": true, "INSERT": true, "UPDATE": true, "DELETE": true,
		"WITH": true, "MERGE": true, "TABLE": true, "VALUES": true,
	}
)

// QueryLabel turns a pg_stat_statements text into a label, or returns false
// when the text must not become one. The text is Postgres's own normalised
// form, with constants as $1, $2 and so on; this service never parses SQL
// itself, and never exports pg_stat_activity's query text.
//
// It fails closed. It refuses a text that:
//   - does not start with SELECT, INSERT, UPDATE, DELETE, WITH, MERGE, TABLE
//     or VALUES, after white space, "(" and comments;
//   - holds the word PASSWORD, or CREATE or ALTER of a ROLE or USER;
//   - holds a single quote, a carriage return, a ";", or a $ not followed
//     by a digit.
//
// Postgres leaves a few literals unnormalised, and the last rule keeps them
// out without parsing SQL. Runs of white space become one space, and the
// label keeps at most limit characters, ending in "…" when cut.
func QueryLabel(text string, limit int) (string, bool) {
	if !dataStatements[strings.ToUpper(firstKeyword(text))] ||
		passwordWord.MatchString(text) || roleStatement.MatchString(text) ||
		strings.ContainsAny(text, "'\r;") || bareDollar.MatchString(text) {
		return "", false
	}
	return shorten(strings.Join(strings.Fields(text), " "), limit), true
}

// firstKeyword returns the leading ASCII letters of text after white space,
// "(", "--" comments (which end at the first line feed or carriage return)
// and "/* */" comments (which Postgres lets nest). It returns "" when a
// comment is not closed or no letter follows.
func firstKeyword(text string) string {
	s := text
	for {
		switch {
		case s == "":
			return ""
		case s[0] == ' ' || s[0] == '\t' || s[0] == '\n' || s[0] == '\r' || s[0] == '\f' || s[0] == '(':
			s = s[1:]
		case strings.HasPrefix(s, "--"):
			end := strings.IndexAny(s, "\n\r")
			if end < 0 {
				return ""
			}
			s = s[end+1:]
		case strings.HasPrefix(s, "/*"):
			rest, ok := skipBlockComment(s)
			if !ok {
				return ""
			}
			s = rest
		default:
			n := 0
			for n < len(s) && (s[n] >= 'a' && s[n] <= 'z' || s[n] >= 'A' && s[n] <= 'Z') {
				n++
			}
			return s[:n]
		}
	}
}

// skipBlockComment drops the block comment at the start of s, counting
// nested comments, and reports false when it is not closed.
func skipBlockComment(s string) (string, bool) {
	depth := 0
	for i := 0; i+1 < len(s); i++ {
		switch s[i : i+2] {
		case "/*":
			depth++
			i++
		case "*/":
			depth--
			i++
			if depth == 0 {
				return s[i+1:], true
			}
		}
	}
	return "", false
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
