package postgres

import (
	"math/rand"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestNormaliseQuery(t *testing.T) {
	cases := []struct {
		in    string
		limit int
		want  string
	}{
		{"SELECT  *\n FROM t WHERE id = 42", 0, "SELECT * FROM t WHERE id = ?"},
		{"select * from t1 where a = $1 and b = 3.5", 0, "select * from t1 where a = $1 and b = ?"},
		{"SELECT 'it''s' , 'x'", 0, "SELECT ? , ?"},
		{"-- hello\nSELECT 1 /* inline */ + 2", 0, "SELECT ? + ?"},
		{"SELECT 1 -- trailing", 0, "SELECT ?"},
		{"SELECT /* never closed", 0, "SELECT"},
		{"SELECT 'never closed", 0, ""},
		{"SELECT abcdefghij", 10, "SELECT ab…"},
		{"SELECT abcdefghij", 1, "…"},
		{"äöü äöü", 5, "äöü…"},
		{"   ", 10, ""},
		{"SELECT x_1, y2 FROM t", 0, "SELECT x_1, y2 FROM t"},
	}
	for _, c := range cases {
		if got := NormaliseQuery(c.in, c.limit); got != c.want {
			t.Errorf("NormaliseQuery(%q, %d) = %q, want %q", c.in, c.limit, got, c.want)
		}
	}
}

func TestMergeRunningKeepsLongest(t *testing.T) {
	got := mergeRunning([]RunningQuery{
		{Database: "a", Query: "SELECT 1", DurationSeconds: 1},
		{Database: "a", Query: "SELECT 2", DurationSeconds: 5},
		{Database: "b", Query: "SELECT 3", DurationSeconds: 2},
		{Database: "a", Query: "SELECT 4", DurationSeconds: 3},
	}, 0)
	if len(got) != 2 || got[0].Database != "a" || got[0].Query != "SELECT ?" || got[0].DurationSeconds != 5 || got[1].Database != "b" {
		t.Fatalf("got %+v", got)
	}
}

func TestRedactPassword(t *testing.T) {
	cases := map[string]string{
		"ALTER ROLE x PASSWORD 'se''cret' LOGIN": "ALTER ROLE x PASSWORD '***' LOGIN",
		"create user y with password $1":         "create user y with password '***'",
		"CREATE ROLE z Password\n'open":          "CREATE ROLE z Password\n'***'",
		"SELECT 1":                               "SELECT 1",
	}
	for in, want := range cases {
		if got := RedactPassword(in); got != want {
			t.Errorf("RedactPassword(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestQueryLabelRefusesCredentials(t *testing.T) {
	refused := []string{
		"CREATE ROLE qits_ci LOGIN PASSWORD 'hunter2'",
		"alter role qits_ci password $1",
		"ALTER USER bob VALID UNTIL 'infinity'",
		"  create user alice",
		"/* provisioning */ CREATE ROLE r NOLOGIN",
		"-- note\nALTER ROLE r SET search_path = x",
		"SELECT password FROM accounts",
		"UPDATE t SET x = 1 -- Password rotation",
	}
	for _, q := range refused {
		if label, ok := QueryLabel(q, 100); ok {
			t.Errorf("QueryLabel(%q) = %q, want it left out", q, label)
		}
	}
	for q, want := range map[string]string{
		"SELECT * FROM roles WHERE id = 3":  "SELECT * FROM roles WHERE id = ?",
		"SELECT passwords_count FROM stats": "SELECT passwords_count FROM stats",
		"CREATE TABLE users (id int)":       "CREATE TABLE users (id int)",
	} {
		if got, ok := QueryLabel(q, 100); !ok || got != want {
			t.Errorf("QueryLabel(%q) = %q %v, want %q", q, got, ok, want)
		}
	}
}

func TestMergeRunningAndStatementsDropCredentials(t *testing.T) {
	got := mergeRunning([]RunningQuery{
		{Database: "a", Query: "ALTER ROLE x PASSWORD 'p'", DurationSeconds: 9},
		{Database: "a", Query: "SELECT 1", DurationSeconds: 1},
	}, 0)
	if len(got) != 1 || got[0].Query != "SELECT ?" {
		t.Fatalf("running = %+v", got)
	}
	st := labelStatements([]Statement{
		{Database: "a", Query: "CREATE ROLE x PASSWORD $1"},
		{Database: "a", Query: "SELECT $1"},
	}, 0)
	if len(st) != 1 || st[0].Query != "SELECT $1" {
		t.Fatalf("statements = %+v", st)
	}
}

func TestNormaliseLiteralForms(t *testing.T) {
	cases := []struct {
		in, want string
		ok       bool
	}{
		{"SELECT $$secret$$", "SELECT ?", true},
		{"SELECT $body$ it's $$ nested $body$, 1", "SELECT ?, ?", true},
		{"SELECT $tag$never closed", "", false},
		{"SELECT $$never closed", "", false},
		{`SELECT E'it\'s secret'`, "SELECT ?", true},
		{`SELECT e'a\\' , 'b'`, "SELECT ? , ?", true},
		{`SELECT E'never closed\'`, "", false},
		{"SELECT U&'d\\0061t' UESCAPE '!'", "SELECT ? UESCAPE ?", true},
		{"SELECT u&'never closed", "", false},
		{"SELECT a$$b, x$1, $1, $ 2", "SELECT a$$b, x$1, $1, $ ?", true},
		{"SELECT name, E FROM t WHERE e = 1", "SELECT name, E FROM t WHERE e = ?", true},
		{"SELECT ٣ + 1", "SELECT ٣ + ?", true},
		{"SELECT 1$a$ x $a$", "SELECT ??", true},
		{"SELECT é1, $é$x$é$", "SELECT é1, ?", true},
	}
	for _, c := range cases {
		got, ok := normalise(c.in, 0)
		if got != c.want || ok != c.ok {
			t.Errorf("normalise(%q) = %q %v, want %q %v", c.in, got, ok, c.want, c.ok)
		}
	}
}

func TestNormaliseNonASCIIDigitsEnd(t *testing.T) {
	done := make(chan string, 1)
	go func() {
		label, _ := normalise("SELECT ٣٣٣ FROM t WHERE x = ٣", 0)
		done <- label
	}()
	select {
	case got := <-done:
		if got != "SELECT ٣٣٣ FROM t WHERE x = ٣" {
			t.Fatalf("got %q", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("normalise does not end on a non-ASCII digit")
	}
}

func TestNormaliseCapsTheInput(t *testing.T) {
	long := "SELECT " + strings.Repeat("a, ", 100000)
	start := time.Now()
	got, ok := normalise(long, 10)
	if !ok || got != "SELECT a,…" || time.Since(start) > time.Second {
		t.Fatalf("got %q %v in %v", got, ok, time.Since(start))
	}
	// A literal cut by the cap is a literal, not a failure, and its content
	// stays out.
	got, ok = normalise("SELECT '"+strings.Repeat("s", 1000)+"'", 10)
	if !ok || strings.Contains(got, "s") && strings.Contains(got, "ss") {
		t.Fatalf("got %q %v", got, ok)
	}
	if label, ok := QueryLabel("SELECT $$"+strings.Repeat("x", 10)+" never closed", 100); ok {
		t.Fatalf("an unclosed dollar quote gives %q", label)
	}
}

// quoted matches a quoted literal in a label.
var quoted = regexp.MustCompile(`'|\$[A-Za-z_][A-Za-z0-9_]*\$|\$\$`)

// checkNormalise holds the invariants for one input: it ends, and a label it
// gives holds no quoted literal and normalises to itself.
func checkNormalise(t *testing.T, in string) {
	t.Helper()
	done := make(chan struct{})
	var label string
	var ok bool
	go func() { label, ok = normalise(in, 0); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("normalise(%q) does not end", in)
	}
	if !ok {
		return
	}
	if strings.Contains(label, "'") {
		t.Fatalf("normalise(%q) = %q holds a quote", in, label)
	}
	if again, ok := normalise(label, 0); !ok || again != label {
		t.Fatalf("normalise(%q) = %q is not stable: %q %v", in, label, again, ok)
	}
	if m := quoted.FindString(label); m != "" && !strings.Contains(in, m) {
		t.Fatalf("normalise(%q) = %q makes up a quote %q", in, label, m)
	}
}

var seeds = []string{
	"SELECT 'a''b' FROM t", "SELECT $$x$$", "SELECT $a$ $b$ $a$", "SELECT E'\\''", "SELECT U&'x'",
	"SELECT ٣", "SELECT 1.5e3", "-- c\nSELECT 1", "/* x */ SELECT", "'", "$$", "$a$", "E'", "U&'",
	"SELECT a$$b$$", "SELECT $1, $2", "\xff\xfe'", "SELECT é'x'", "$é$x$é$", "SELECT 'x' -- '",
}

func FuzzNormalise(f *testing.F) {
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, in string) { checkNormalise(t, in) })
}

func TestNormaliseRandomInputs(t *testing.T) {
	alphabet := []string{"'", "''", "$", "$$", "$a$", "E", "e", "U&", "\\", "1", "٣", " ", "\n", "--", "/*", "*/",
		"a", "SELECT", "é", "_", ".", "x"}
	rng := rand.New(rand.NewSource(4268))
	for range 20000 {
		var b strings.Builder
		for range rng.Intn(20) {
			b.WriteString(alphabet[rng.Intn(len(alphabet))])
		}
		checkNormalise(t, b.String())
	}
}
