// Package contracts_test holds qits-database-service to the platform's
// contract checks:
//
//   - TestOpenAPI: docs/openapi.yml against the routes;
//   - TestGoldenMasters: golden-masters/ replayed against the status API;
//   - TestOwnPacts: the pacts in pacts/ for qits-deployments-service,
//     qits-observability-goservice, qits-idp-service and
//     qits-certificates-service;
//   - TestEveryCallHasAPact: no outbound call without a pact.
//
// The service has no consumers yet, so there is no TestConsumerPacts: it
// would verify nothing.
package contracts_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/pact-foundation/pact-go/v2/consumer"
	"github.com/pact-foundation/pact-go/v2/matchers"

	certificatesgoldenmasters "qits.wohlben.eu/qits-certificates-golden-masters"
	"qits.wohlben.eu/qits-database-service/internal/api"
	"qits.wohlben.eu/qits-database-service/internal/collector"
	"qits.wohlben.eu/qits-database-service/internal/metrics"
	"qits.wohlben.eu/qits-database-service/internal/otlpsend"
	"qits.wohlben.eu/qits-database-service/internal/owners"
	"qits.wohlben.eu/qits-database-service/internal/testkit"
	idpgoldenmasters "qits.wohlben.eu/qits-idp-golden-masters"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/contracts"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	observabilitygoldenmasters "qits.wohlben.eu/qits-observability-golden-masters"
)

const (
	stateReachable   = "the database is reachable"
	stateUnreachable = "the database is unreachable"
)

func handler(c *collector.Collector, idp *testkit.Idp) api.Handler {
	return api.Handler{Status: c.Status, Validator: &auth.Validator{IdpURL: idp.URL}}
}

func TestOpenAPI(t *testing.T) {
	idp := testkit.NewIdp(t)
	h := handler(collector.New(collector.Options{}), idp)
	contracts.CheckOpenAPI(t, contracts.OpenAPIOptions{Register: func(m contracts.Mux) { h.RegisterDocumented(m) }})
}

func TestGoldenMasters(t *testing.T) {
	idp := testkit.NewIdp(t)
	c := collector.New(collector.Options{})
	srv := httptest.NewServer(api.New(handler(c, idp)))
	defer srv.Close()
	contracts.CheckGoldenMasters(t, contracts.GoldenOptions{
		BaseURL:        srv.URL,
		VolatileParams: []string{"authorization"},
		Setup: func(t *testing.T, state string) map[string]any {
			now := time.Now().UTC()
			switch state {
			case stateReachable:
				c.SetStatus(collector.Status{
					Up: true, ServerVersion: "18.4", LastSampleAt: &now, LastTableSampleAt: &now,
					Databases: 12, Tables: 340, StatementsAvailable: true, StatementsDatabase: "postgres", OwnersAvailable: true,
				})
			case stateUnreachable:
				c.SetStatus(collector.Status{
					LastError: "connect to postgres: dial tcp: connect: connection refused",
				})
			default:
				t.Fatalf("unknown state %q", state)
			}
			return map[string]any{"authorization": "Bearer " + idp.Mint(t, []string{auth.RoleAgent}, "contract-qits-agent")}
		},
	})
}

// headerTransport sends the Authorization a recording names; the service's
// own transport sends its bearer only to platform hosts, never to the mock.
type headerTransport struct{ authorization string }

func (h headerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", h.authorization)
	return http.DefaultTransport.RoundTrip(r)
}

// pactBatch is the batch the export pact sends: one table size with all the
// metadata qits-observability reads.
func pactBatch() []metrics.Metric {
	m := metrics.Metric{Name: "qits.db.table.size", Unit: "By", Kind: metrics.Gauge, Integer: true}
	m.Add(8192, time.Time{}, "database", "qits_example", "table", "items", "application", "qits-example")
	m.Declare(1, 15*time.Minute)
	m.Metadata[metrics.ChartKey] = "pie"
	m.Metadata[metrics.ChartLevelsKey] = "database,table"
	return []metrics.Metric{m}
}

var pactNow = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func ownPacts(t *testing.T) []contracts.ConsumerPact {
	t.Helper()
	decl, err := contracts.ReadDeclaration(contracts.RepositoryRoot("."))
	if err != nil {
		t.Fatal(err)
	}

	idpPact := contracts.IdpPact(t, idpgoldenmasters.FS, contracts.IdpCalls{
		Discover:        auth.PactDiscover,
		JWKS:            auth.PactJWKS,
		Mint:            auth.PactMint,
		Grant:           auth.PactGrant,
		IntrospectToken: auth.PactIntrospectToken,
	})
	certificatesPact := contracts.CertificatesPact(t, certificatesgoldenmasters.FS, contracts.CertificatesCalls{Fetch: tlscert.PactFetch})

	body, err := otlpsend.Encode(otlpsend.Build(nil, pactBatch(), pactNow))
	if err != nil {
		t.Fatal(err)
	}
	observability := contracts.MustReadGoldenMasters(t, observabilitygoldenmasters.FS, "qits-observability-goservice")
	exportPact := observability.Pact(t, decl.Repository, nil, contracts.GoldenRow{
		Trigger:        contracts.OnSchedule("every sample and table interval"),
		State:          "an empty telemetry buffer",
		OperationID:    "exportMetrics",
		Client:         "internal/otlpsend.Sender.post",
		RequestHeaders: map[string]string{"Authorization": "{authorization}"},
		Body:           body,
		BodyType:       otlpsend.ContentType,
		Call: func(ctx context.Context, base string, op contracts.Operation) error {
			s := &otlpsend.Sender{
				URL:    base + "/observability/api/otel/v1/metrics",
				Client: &http.Client{Transport: headerTransport{op.Params["authorization"]}},
				Now:    func() time.Time { return pactNow },
			}
			return s.Send(ctx, pactBatch())
		},
	})

	// qits-deployments' golden master of listDatabaseClaims ships with its
	// next release (qdeps-rr-52). Until this repository can require that
	// qits-deployments-golden-masters version, the row below spells the
	// recording by hand: same state, path and answer shape.
	claimsPact := contracts.ConsumerPact{
		Consumer: decl.Repository,
		Provider: "qits-deployments-service",
		Rows: []contracts.Row{{
			Trigger:     contracts.OnSchedule("every owners interval"),
			State:       "an application holding a database",
			Params:      map[string]any{"application": "contract-app-00000001", "environmentName": "contract-00000001", "resource": "db"},
			OperationID: "listDatabaseClaims",
			Client:      "internal/owners.HTTPSource.Owners",
			Exchange: func(i *consumer.V4UnconfiguredInteraction) *consumer.V4InteractionWithResponse {
				return i.WithRequest("GET", owners.Path).
					WillRespondWith(http.StatusOK, func(b *consumer.V4ResponseBuilder) {
						b.Header("Content-Type", matchers.Term("application/json", `application/json.*`))
						b.JSONBody(matchers.Map{
							"claims": matchers.EachLike(matchers.Map{
								"database":        matchers.Like("qits_contract_app_00000001"),
								"applicationName": matchers.Like("contract-app-00000001"),
							}, 1),
						})
					})
			},
			Call: func(ctx context.Context, base string) error {
				m, err := (&owners.HTTPSource{BaseURL: base}).Owners(ctx)
				if err != nil {
					return err
				}
				if len(m) == 0 {
					return errors.New("no claim read")
				}
				return nil
			},
		}},
	}
	return []contracts.ConsumerPact{idpPact, certificatesPact, exportPact, claimsPact}
}

func TestOwnPacts(t *testing.T) {
	for _, p := range ownPacts(t) {
		p.Run(t)
	}
}

func TestEveryCallHasAPact(t *testing.T) {
	contracts.Guard(t, contracts.GuardOptions{Pacts: ownPacts(t)})
}
