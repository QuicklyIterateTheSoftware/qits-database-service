package postgres

import "testing"

func TestQueryLabelRefusesCredentials(t *testing.T) {
	refused := []string{
		"CREATE ROLE qits_ci LOGIN PASSWORD $1",
		"alter role qits_ci password $1",
		"ALTER USER bob VALID UNTIL $1",
		"/* provisioning */ CREATE ROLE r NOLOGIN",
		"DO $$ BEGIN CREATE ROLE x; END $$",
		"SELECT password FROM accounts",
		"SELECT pg_sleep($1) AS \"Password\"",
		"SELECT 'kept literal'",
		"SET search_path = 'x'",
		"SELECT $$kept$$",
		"SELECT $tag$kept$tag$",
		"SELECT $_$x$_$",
		"",
		"   ",
	}
	for _, q := range refused {
		if label, ok := QueryLabel(q, 100); ok {
			t.Errorf("QueryLabel(%q) = %q, want it refused", q, label)
		}
	}
}

func TestQueryLabelKeepsPostgresText(t *testing.T) {
	cases := []struct {
		in    string
		limit int
		want  string
	}{
		{"SELECT *\n  FROM t WHERE id = $1", 0, "SELECT * FROM t WHERE id = $1"},
		{"SELECT passwords_count FROM stats", 0, "SELECT passwords_count FROM stats"},
		{"SELECT $1, $2 FROM t WHERE a = $10", 0, "SELECT $1, $2 FROM t WHERE a = $10"},
		{"CREATE TABLE users (id int)", 0, "CREATE TABLE users (id int)"},
		{"SELECT abcdefghij", 10, "SELECT ab…"},
		{"SELECT abcdefghij", 1, "…"},
		{"äöü äöü", 5, "äöü…"},
	}
	for _, c := range cases {
		if got, ok := QueryLabel(c.in, c.limit); !ok || got != c.want {
			t.Errorf("QueryLabel(%q, %d) = %q %v, want %q", c.in, c.limit, got, ok, c.want)
		}
	}
}

func TestMergeRunningKeepsLongestPerQueryID(t *testing.T) {
	got := mergeRunning([]RunningQuery{
		{Database: "a", QueryID: 1, DurationSeconds: 1},
		{Database: "a", QueryID: 1, DurationSeconds: 5},
		{Database: "b", QueryID: 1, DurationSeconds: 2},
		{Database: "a", QueryID: 2, DurationSeconds: 3},
	})
	if len(got) != 3 || got[0].DurationSeconds != 5 || got[1].Database != "b" || got[2].QueryID != 2 {
		t.Fatalf("got %+v", got)
	}
}

func TestLabelStatementsDropsCredentials(t *testing.T) {
	st := labelStatements([]Statement{
		{Database: "a", Query: "CREATE ROLE x PASSWORD $1"},
		{Database: "a", Query: "SELECT  $1"},
	}, 0)
	if len(st) != 1 || st[0].Query != "SELECT $1" {
		t.Fatalf("statements = %+v", st)
	}
}
