// Package config reads the settings of qits-database-service from the
// environment.
package config

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// DefaultMonitorPrefix is where the deployer puts the monitoring role's
// connection: <prefix>_URL, <prefix>_USERNAME and <prefix>_PASSWORD.
const DefaultMonitorPrefix = "QITS_RESOURCE_MONITOR"

// Config holds every setting of the service.
type Config struct {
	// Domain is QITS_DOMAIN.
	Domain string

	// Addr is the plain HTTP listener (QITS_HTTP_ADDR, default :8080).
	Addr string
	// TLSAddr is the TLS listener (QITS_HTTPS_ADDR, default :443).
	TLSAddr string
	// IngressTLS serves TLS when the deployer hands over a certificate
	// (QITS_INGRESS_TLS_ENABLED, default true).
	IngressTLS bool
	// IngressGate puts the edge's credential gate in front of the API
	// (QITS_INGRESS_AUTH_ENABLED, default true).
	IngressGate bool
	// IngressCORS applies the edge's CORS rules (QITS_INGRESS_CORS_ENABLED,
	// default true).
	IngressCORS bool

	// MonitorPrefix names the environment variables of the monitoring
	// connection (QITS_DATABASE_MONITOR_PREFIX, default
	// QITS_RESOURCE_MONITOR).
	MonitorPrefix string
	// StatementsDatabase is the database that holds the pg_stat_statements
	// extension (QITS_DATABASE_STATEMENTS_DATABASE). Empty: the service
	// finds it while it walks the databases.
	StatementsDatabase string

	// SampleInterval is how often the cluster metrics are read
	// (QITS_DATABASE_SAMPLE_INTERVAL, default 30s).
	SampleInterval time.Duration
	// TableInterval is how often every database is walked for table sizes
	// (QITS_DATABASE_TABLE_INTERVAL, default 5m).
	TableInterval time.Duration
	// OwnersInterval is how often the database-to-application map is read
	// from qits-deployments (QITS_DATABASE_OWNERS_INTERVAL, default 5m).
	OwnersInterval time.Duration
	// StatementTimeout bounds every query the service runs
	// (QITS_DATABASE_STATEMENT_TIMEOUT, default 5s).
	StatementTimeout time.Duration
	// ConnectTimeout bounds every connection attempt
	// (QITS_DATABASE_CONNECT_TIMEOUT, default 5s).
	ConnectTimeout time.Duration

	// TopQueries is how many running queries are reported per database
	// (QITS_DATABASE_TOP_QUERIES, default 5).
	TopQueries int
	// TopStatements is how many statements are reported per database, by
	// total time and again by mean time (QITS_DATABASE_TOP_STATEMENTS,
	// default 10).
	TopStatements int
	// QueryLabelLength is the most characters a query label keeps
	// (QITS_DATABASE_QUERY_LABEL_LENGTH, default 120).
	QueryLabelLength int

	// DeploymentsURL is qits-deployments' origin
	// (QITS_DATABASE_DEPLOYMENTS_URL, else https://deployments.qits.<domain>).
	DeploymentsURL string
}

// Load reads the configuration from the environment.
func Load() (Config, error) {
	c := Config{
		Domain:             get("QITS_DOMAIN", ""),
		Addr:               get("QITS_HTTP_ADDR", ":8080"),
		TLSAddr:            get("QITS_HTTPS_ADDR", ":443"),
		MonitorPrefix:      get("QITS_DATABASE_MONITOR_PREFIX", DefaultMonitorPrefix),
		StatementsDatabase: get("QITS_DATABASE_STATEMENTS_DATABASE", ""),
	}
	var err error
	if c.IngressTLS, err = boolean("QITS_INGRESS_TLS_ENABLED", true); err != nil {
		return c, err
	}
	if c.IngressGate, err = boolean("QITS_INGRESS_AUTH_ENABLED", true); err != nil {
		return c, err
	}
	if c.IngressCORS, err = boolean("QITS_INGRESS_CORS_ENABLED", true); err != nil {
		return c, err
	}
	durations := []struct {
		name string
		dst  *time.Duration
		def  time.Duration
	}{
		{"QITS_DATABASE_SAMPLE_INTERVAL", &c.SampleInterval, 30 * time.Second},
		{"QITS_DATABASE_TABLE_INTERVAL", &c.TableInterval, 5 * time.Minute},
		{"QITS_DATABASE_OWNERS_INTERVAL", &c.OwnersInterval, 5 * time.Minute},
		{"QITS_DATABASE_STATEMENT_TIMEOUT", &c.StatementTimeout, 5 * time.Second},
		{"QITS_DATABASE_CONNECT_TIMEOUT", &c.ConnectTimeout, 5 * time.Second},
	}
	for _, d := range durations {
		if *d.dst, err = duration(d.name, d.def); err != nil {
			return c, err
		}
	}
	ints := []struct {
		name string
		dst  *int
		def  int
	}{
		{"QITS_DATABASE_TOP_QUERIES", &c.TopQueries, 5},
		{"QITS_DATABASE_TOP_STATEMENTS", &c.TopStatements, 10},
		{"QITS_DATABASE_QUERY_LABEL_LENGTH", &c.QueryLabelLength, 120},
	}
	for _, i := range ints {
		if *i.dst, err = positive(i.name, i.def); err != nil {
			return c, err
		}
	}
	if c.DeploymentsURL, err = origin("QITS_DATABASE_DEPLOYMENTS_URL", "deployments", c.Domain); err != nil {
		return c, err
	}
	return c, nil
}

func get(name, def string) string {
	if v := strings.TrimSpace(os.Getenv(name)); v != "" {
		return v
	}
	return def
}

func boolean(name string, def bool) (bool, error) {
	v := get(name, "")
	if v == "" {
		return def, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def, fmt.Errorf("%s: %q is not true or false", name, v)
	}
	return b, nil
}

func duration(name string, def time.Duration) (time.Duration, error) {
	v := get(name, "")
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return def, fmt.Errorf("%s: %q is not a positive duration", name, v)
	}
	return d, nil
}

func positive(name string, def int) (int, error) {
	v := get(name, "")
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return def, fmt.Errorf("%s: %q is not a positive number", name, v)
	}
	return n, nil
}

// origin is the setting when it is set, else https://<app>.qits.<domain>.
// Empty when neither is known: the service then runs without that peer.
func origin(name, app, domain string) (string, error) {
	if v := get(name, ""); v != "" {
		u, err := url.Parse(v)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.RawQuery != "" || u.User != nil {
			return "", fmt.Errorf("%s: %q is not an http(s) origin", name, v)
		}
		return strings.TrimRight(v, "/"), nil
	}
	if domain == "" {
		return "", nil
	}
	return "https://" + app + ".qits." + domain, nil
}
