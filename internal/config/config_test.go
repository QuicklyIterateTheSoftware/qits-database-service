package config

import (
	"strings"
	"testing"
	"time"
)

func clear(t *testing.T) {
	for _, n := range []string{
		"QITS_DOMAIN", "QITS_HTTP_ADDR", "QITS_HTTPS_ADDR", "QITS_INGRESS_TLS_ENABLED", "QITS_INGRESS_AUTH_ENABLED",
		"QITS_INGRESS_CORS_ENABLED", "QITS_DATABASE_MONITOR_PREFIX", "QITS_DATABASE_STATEMENTS_DATABASE",
		"QITS_DATABASE_SAMPLE_INTERVAL", "QITS_DATABASE_TABLE_INTERVAL", "QITS_DATABASE_RUNTIME_METRIC_INTERVAL", "QITS_DATABASE_STATEMENT_INTERVAL", "QITS_DATABASE_OWNERS_INTERVAL",
		"QITS_DATABASE_STATEMENT_TIMEOUT", "QITS_DATABASE_CONNECT_TIMEOUT", "QITS_DATABASE_TOP_QUERIES",
		"QITS_DATABASE_TOP_STATEMENTS", "QITS_DATABASE_QUERY_LABEL_LENGTH", "QITS_DATABASE_DEPLOYMENTS_URL",
	} {
		t.Setenv(n, "")
	}
}

func TestDefaults(t *testing.T) {
	clear(t)
	t.Setenv("QITS_DOMAIN", "example.test")
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.Addr != ":8080" || c.TLSAddr != ":443" || !c.IngressTLS || !c.IngressGate || !c.IngressCORS ||
		c.MonitorPrefix != DefaultMonitorPrefix || c.StatementsDatabase != "" ||
		c.SampleInterval != time.Minute || c.TableInterval != 5*time.Minute || c.RuntimeMetricInterval != 5*time.Minute || c.StatementInterval != 10*time.Minute || c.OwnersInterval != 5*time.Minute ||
		c.StatementTimeout != 5*time.Second || c.ConnectTimeout != 5*time.Second ||
		c.TopQueries != 5 || c.TopStatements != 10 || c.QueryLabelLength != 120 ||
		c.DeploymentsURL != "https://deployments.qits.example.test" {
		t.Fatalf("defaults = %+v", c)
	}
}

func TestOverrides(t *testing.T) {
	clear(t)
	t.Setenv("QITS_HTTP_ADDR", "127.0.0.1:0")
	t.Setenv("QITS_INGRESS_TLS_ENABLED", "false")
	t.Setenv("QITS_INGRESS_AUTH_ENABLED", "0")
	t.Setenv("QITS_INGRESS_CORS_ENABLED", "false")
	t.Setenv("QITS_DATABASE_MONITOR_PREFIX", "QITS_RESOURCE_STATS")
	t.Setenv("QITS_DATABASE_STATEMENTS_DATABASE", "postgres")
	t.Setenv("QITS_DATABASE_SAMPLE_INTERVAL", "10s")
	t.Setenv("QITS_DATABASE_RUNTIME_METRIC_INTERVAL", "90s")
	t.Setenv("QITS_DATABASE_TOP_STATEMENTS", "20")
	t.Setenv("QITS_DATABASE_DEPLOYMENTS_URL", "http://127.0.0.1:9999/")
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.Addr != "127.0.0.1:0" || c.IngressTLS || c.IngressGate || c.IngressCORS || c.MonitorPrefix != "QITS_RESOURCE_STATS" ||
		c.StatementsDatabase != "postgres" || c.SampleInterval != 10*time.Second || c.RuntimeMetricInterval != 90*time.Second || c.TopStatements != 20 ||
		c.DeploymentsURL != "http://127.0.0.1:9999" {
		t.Fatalf("overrides = %+v", c)
	}
}

func TestNoDomainNoDeployments(t *testing.T) {
	clear(t)
	c, err := Load()
	if err != nil || c.DeploymentsURL != "" {
		t.Fatalf("%+v %v", c, err)
	}
}

func TestRefusals(t *testing.T) {
	cases := map[string]string{
		"QITS_INGRESS_TLS_ENABLED":         "maybe",
		"QITS_INGRESS_AUTH_ENABLED":        "maybe",
		"QITS_INGRESS_CORS_ENABLED":        "maybe",
		"QITS_DATABASE_SAMPLE_INTERVAL":    "soon",
		"QITS_DATABASE_TABLE_INTERVAL":     "-1m",
		"QITS_DATABASE_TOP_QUERIES":        "0",
		"QITS_DATABASE_QUERY_LABEL_LENGTH": "many",
		"QITS_DATABASE_DEPLOYMENTS_URL":    "ftp://x",
	}
	for name, value := range cases {
		t.Run(name, func(t *testing.T) {
			clear(t)
			t.Setenv(name, value)
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("err = %v", err)
			}
		})
	}
}
