// Package api serves qits-database-service's HTTP routes:
//
//   - GET /database/api/status: what the last samples found (qits:admin,
//     qits:agent; qits:system is admitted everywhere);
//   - /database/q/health/* and /database/q/openapi.
package api

import (
	"encoding/json"
	"net/http"

	"qits.wohlben.eu/qits-database-service/docs"
	"qits.wohlben.eu/qits-database-service/internal/collector"
	"qits.wohlben.eu/qits-integrations-golib/apidocs"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/cors"
	"qits.wohlben.eu/qits-integrations-golib/health"
)

// Mux is what routes are registered on; *http.ServeMux is one.
type Mux interface {
	Handle(pattern string, handler http.Handler)
}

// Handler holds what the routes need.
type Handler struct {
	// Status gives the current status.
	Status func() collector.Status
	// Validator checks the bearer of the API.
	Validator *auth.Validator
	// Probes are the health checks.
	Probes *health.Registry
}

// New is the service's whole HTTP handler.
func New(h Handler) http.Handler {
	mux := http.NewServeMux()
	h.RegisterDocumented(mux)
	q := http.NewServeMux()
	probes := h.Probes
	if probes == nil {
		probes = &health.Registry{}
	}
	probes.Register(q)
	q.Handle("GET /q/openapi", apidocs.Handler(docs.OpenAPI))
	q.HandleFunc("GET /q/health/started", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": health.Up, "checks": []any{}})
	})
	mux.Handle("/database/q/", http.StripPrefix("/database", q))
	return mux
}

// RegisterDocumented registers the routes docs/openapi.yml documents.
func (h Handler) RegisterDocumented(mux Mux) {
	mux.Handle("GET /database/api/status", h.Validator.Middleware(auth.RoleAdmin, auth.RoleAgent)(http.HandlerFunc(h.status)))
}

func (h Handler) status(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.Status())
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// HealthPaths are the deployer's probes, open without a credential.
var HealthPaths = []string{
	"/database/q/health",
	"/database/q/health/live",
	"/database/q/health/ready",
	"/database/q/health/started",
}

// Wrap puts the edge's credential gate (when gate is set) and CORS rules
// (when corsOn) in front of h, for a service that serves its own TLS.
func Wrap(h http.Handler, gate *auth.Normalizer, corsOn bool, domain string) http.Handler {
	out := h
	if gate != nil {
		gate.HealthPaths = append([]string{}, HealthPaths...)
		out = gate.Middleware(h)
	}
	if corsOn {
		out = cors.Middleware(domain)(out)
	}
	return out
}
