package api

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-database-service/internal/apigen"
	"qits.wohlben.eu/qits-database-service/internal/collector"
	"qits.wohlben.eu/qits-database-service/internal/testkit"
	"qits.wohlben.eu/qits-integrations-golib/auth"
)

func serve(t *testing.T) (*httptest.Server, *testkit.Idp) {
	idp := testkit.NewIdp(t)
	h := New(Handler{
		Status:    func() collector.Status { return collector.Status{Up: true, Tables: 3} },
		Validator: &auth.Validator{IdpURL: idp.URL},
	})
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv, idp
}

func get(t *testing.T, url, bearer string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(body)
}

func TestStatusNeedsARole(t *testing.T) {
	srv, idp := serve(t)
	if code, _ := get(t, srv.URL+"/database/api/status", ""); code != http.StatusUnauthorized {
		t.Fatalf("no bearer: %d", code)
	}
	if code, _ := get(t, srv.URL+"/database/api/status", idp.Mint(t, []string{"qits:user"}, "u")); code != http.StatusForbidden {
		t.Fatalf("wrong role: %d", code)
	}
	for _, role := range []string{auth.RoleAdmin, auth.RoleAgent, auth.RoleSystem} {
		code, body := get(t, srv.URL+"/database/api/status", idp.Mint(t, []string{role}, "u"))
		var s apigen.DatabaseStatus
		if code != http.StatusOK || json.Unmarshal([]byte(body), &s) != nil || !s.Up || s.Tables != 3 {
			t.Fatalf("%s: %d %s", role, code, body)
		}
	}
}

func TestHealthAndOpenAPIAreOpen(t *testing.T) {
	srv, _ := serve(t)
	for _, path := range []string{"/database/q/health/live", "/database/q/health/ready", "/database/q/health", "/database/q/health/started"} {
		if code, body := get(t, srv.URL+path, ""); code != http.StatusOK || !strings.Contains(body, "UP") {
			t.Errorf("%s: %d %s", path, code, body)
		}
	}
	if code, body := get(t, srv.URL+"/database/q/openapi", ""); code != http.StatusOK || !strings.Contains(body, "getDatabaseStatus") {
		t.Errorf("openapi: %d", code)
	}
}

func TestWrapGatesAllButHealth(t *testing.T) {
	idp := testkit.NewIdp(t)
	validator := &auth.Validator{IdpURL: idp.URL}
	h := Wrap(New(Handler{Status: func() collector.Status { return collector.Status{} }, Validator: validator}),
		&auth.Normalizer{Validator: validator}, true, "example.test")
	srv := httptest.NewServer(h)
	defer srv.Close()
	if code, _ := get(t, srv.URL+"/database/q/health/ready", ""); code != http.StatusOK {
		t.Fatalf("health: %d", code)
	}
	if code, _ := get(t, srv.URL+"/database/q/openapi", ""); code != http.StatusUnauthorized {
		t.Fatalf("openapi without credential: %d", code)
	}
	if code, _ := get(t, srv.URL+"/database/api/status", idp.Mint(t, []string{auth.RoleAgent}, "a")); code != http.StatusOK {
		t.Fatalf("status with bearer: %d", code)
	}
	plain := http.NewServeMux()
	if Wrap(plain, nil, false, "") != http.Handler(plain) {
		t.Fatal("Wrap without gate and CORS changed the handler")
	}
}
