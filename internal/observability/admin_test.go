package observability_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gbbelskij/diplom/internal/observability"
)

func get(t *testing.T, h http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
	return rec
}

func TestLivenessDoesNotDependOnChecks(t *testing.T) {
	h := observability.AdminHandler(map[string]observability.Check{
		"postgres": func(context.Context) error { return errors.New("down") },
	})
	rec := get(t, h, "/healthz")
	assert.Equal(t, http.StatusOK, rec.Code)
}

func TestReadiness(t *testing.T) {
	ok := func(context.Context) error { return nil }
	failing := func(context.Context) error { return errors.New("connection refused") }

	cases := []struct {
		name       string
		checks     map[string]observability.Check
		wantStatus int
		wantChecks map[string]string
	}{
		{"no checks", nil, http.StatusOK, map[string]string{}},
		{"all ok", map[string]observability.Check{"postgres": ok, "kafka": ok}, http.StatusOK, map[string]string{"postgres": "ok", "kafka": "ok"}},
		{"one failing", map[string]observability.Check{"postgres": ok, "redis": failing}, http.StatusServiceUnavailable, map[string]string{"postgres": "ok", "redis": "connection refused"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := get(t, observability.AdminHandler(tc.checks), "/readyz")
			assert.Equal(t, tc.wantStatus, rec.Code)

			var body struct {
				Status string            `json:"status"`
				Checks map[string]string `json:"checks"`
			}
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
			assert.Equal(t, tc.wantChecks, body.Checks)
		})
	}
}

func TestReadinessHonoursTimeout(t *testing.T) {
	h := observability.AdminHandler(map[string]observability.Check{
		"slow": func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		},
	})
	rec := get(t, h, "/readyz")
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
	assert.Contains(t, rec.Body.String(), "deadline exceeded")
}

func TestMetricsEndpoint(t *testing.T) {
	rec := get(t, observability.AdminHandler(nil), "/metrics")
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "go_goroutines")
}
