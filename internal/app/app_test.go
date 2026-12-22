package app

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"worker-sender/internal/consumer/module"
)

func TestHealthz(t *testing.T) {
	response := httptest.NewRecorder()
	healthHandler(nil).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("healthz status = %d, want 200", response.Code)
	}
}

func TestReadyzFailsWhenACheckFails(t *testing.T) {
	var readiness module.Readiness
	readiness.Add("database", func(context.Context) error { return errors.New("secret database detail") })
	response := httptest.NewRecorder()
	healthHandler(&readiness).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if response.Code != http.StatusServiceUnavailable || !strings.Contains(response.Body.String(), "database") || strings.Contains(response.Body.String(), "secret database detail") {
		t.Fatalf("readyz = %d %q, want safe 503 with check name", response.Code, response.Body.String())
	}
}
