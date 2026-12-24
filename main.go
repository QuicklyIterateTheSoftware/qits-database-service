// Command qits-database-service reads the platform Postgres's own statistics
// with a pg_monitor role and sends them as metrics to qits-observability
// (qits-4268).
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"qits.wohlben.eu/qits-database-service/internal/api"
	"qits.wohlben.eu/qits-database-service/internal/collector"
	"qits.wohlben.eu/qits-database-service/internal/config"
	"qits.wohlben.eu/qits-database-service/internal/otlpsend"
	"qits.wohlben.eu/qits-database-service/internal/owners"
	"qits.wohlben.eu/qits-database-service/internal/postgres"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/health"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
	"qits.wohlben.eu/qits-integrations-golib/telemetry"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	"qits.wohlben.eu/qits-integrations-golib/tlsserve"
)

// Publisher names this service in its logs.
const Publisher = "qits-database-service"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	err := run(ctx, nil)
	stop()
	if err != nil {
		fmt.Fprintf(os.Stderr, "qits-database-service stopped: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, listening func(plain, secure net.Addr)) (err error) {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	// The service's own bearer: for qits-deployments' read API and the
	// export. Without an idp client (a local run) it calls the read API
	// without one and exports nothing.
	var tokens *auth.ClientCredentials
	switch t, err := auth.FromEnv(); {
	case errors.Is(err, auth.ErrNotConfigured):
	case err != nil:
		return err
	default:
		tokens = t
	}
	var tokenSource telemetry.TokenSource
	if tokens != nil {
		tokenSource = tokens
	}
	monitor, err := postgres.ConfigFromPrefix(cfg.MonitorPrefix)
	if err != nil {
		return fmt.Errorf("the monitoring connection: %w", err)
	}

	// No idp client, no export: a run started by hand must not send unsigned
	// telemetry to the live platform.
	shutdownTelemetry, exporting := func(context.Context) error { return nil }, false
	if tokens != nil {
		shutdown, err := telemetry.Setup(ctx, telemetry.Options{Tokens: tokenSource, MetricInterval: cfg.RuntimeMetricInterval})
		switch {
		case errors.Is(err, telemetry.ErrNoEndpoint):
		case err != nil:
			return err
		default:
			shutdownTelemetry, exporting = shutdown, true
		}
	}
	defer shutdownTelemetry(context.Background())
	log := newLogger(Publisher, exporting, os.Stderr)
	slog.SetDefault(log)
	defer func() {
		if err != nil {
			log.Error("qits-database-service stopped", "error", err)
		}
	}()

	var sink collector.Sink
	if tokens == nil {
		log.Warn("no idp client, so nothing is exported; the database metrics are read but not sent")
	} else {
		switch sender, err := otlpsend.New(ctx, otlpsend.Options{Tokens: tokenSource}); {
		case errors.Is(err, telemetry.ErrNoEndpoint):
			log.Warn("no telemetry endpoint; the database metrics are read but not sent")
		case err != nil:
			return err
		default:
			sink = sender
		}
	}

	var ownerSource owners.Source
	if cfg.DeploymentsURL != "" {
		ownerSource = &owners.HTTPSource{BaseURL: cfg.DeploymentsURL, Client: httpx.NewClient(tokenSource)}
	} else {
		log.Warn("no qits-deployments address; every database is labelled application '-'")
	}
	ownerCache := owners.NewCache(ownerSource, log)

	reader := &postgres.Reader{
		Base:             monitor,
		StatementTimeout: cfg.StatementTimeout,
		ConnectTimeout:   cfg.ConnectTimeout,
		TopQueries:       cfg.TopQueries,
		TopStatements:    cfg.TopStatements,
		LabelLength:      cfg.QueryLabelLength,
	}
	coll := collector.New(collector.Options{
		Reader:             reader,
		Owners:             ownerCache,
		Sink:               sink,
		Log:                log,
		SampleInterval:     cfg.SampleInterval,
		TableInterval:      cfg.TableInterval,
		StatementInterval:  cfg.StatementInterval,
		StatementsDatabase: cfg.StatementsDatabase,
		TopQueries:         cfg.TopQueries,
		TopStatements:      cfg.TopStatements,
	})

	certificate, err := certificateFromEnv(cfg, tokens)
	if err != nil {
		return err
	}

	bg, stopBackground := context.WithCancel(ctx)
	defer stopBackground()
	go ownerCache.Run(bg, cfg.OwnersInterval)
	go coll.Run(bg)

	// Readiness never depends on Postgres: a Postgres that is down is what
	// this service reports, so it must stay up and keep reporting.
	var probes health.Registry
	if certificate != nil {
		go certificate.Run(bg)
		probes.AddReadiness("public-certificate", func(context.Context) error {
			if !certificate.Ready() {
				return errors.New("no public certificate yet")
			}
			return nil
		})
	}
	validator := auth.NewValidator()
	var gate *auth.Normalizer
	if certificate != nil && cfg.IngressGate {
		gate = &auth.Normalizer{Validator: validator, Client: tokens, Log: log}
	}
	var handler http.Handler = api.New(api.Handler{Status: coll.Status, Validator: validator, Probes: &probes})
	handler = httpx.Middleware(api.Wrap(handler, gate, certificate != nil && cfg.IngressCORS, cfg.Domain))

	plain, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return err
	}
	opts := tlsserve.Options{PlainListener: plain, Log: log, Linger: 5 * time.Second, ShutdownDelay: -1}
	var secure net.Addr
	if certificate != nil {
		tl, err := net.Listen("tcp", cfg.TLSAddr)
		if err != nil {
			plain.Close()
			return err
		}
		opts.Source, opts.TLSListener, opts.ShutdownDelay, secure = certificate, tl, 0, tl.Addr()
	}
	log.Info("qits-database-service listening", "addr", plain.Addr().String(), "tls", secure != nil,
		"sampleInterval", cfg.SampleInterval.String(), "tableInterval", cfg.TableInterval.String(),
		"primaryDatabase", reader.Primary())
	if listening != nil {
		listening(plain.Addr(), secure)
	}
	return tlsserve.Serve(ctx, handler, opts)
}

func certificateFromEnv(cfg config.Config, tokens *auth.ClientCredentials) (*tlscert.Holder, error) {
	if !cfg.IngressTLS {
		return nil, nil
	}
	if strings.TrimSpace(os.Getenv(tlscert.EnvCertFile)) == "" && strings.TrimSpace(os.Getenv(tlscert.EnvKeyFile)) == "" {
		return nil, nil
	}
	var source tlscert.TokenSource
	if tokens != nil {
		source = tokens
	}
	return tlscert.New(tlscert.Options{Tokens: source})
}
