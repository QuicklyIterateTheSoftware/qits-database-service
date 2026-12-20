package postgres

import "testing"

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
		{"SELECT 'never closed", 0, "SELECT ?"},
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
