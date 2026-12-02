package gateway

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

type openAPIDoc struct {
	Paths map[string]map[string]struct {
		Responses map[string]any `yaml:"responses"`
	} `yaml:"paths"`
}

func TestOpenAPISpecMatchesHandlersAndRepoRoot(t *testing.T) {
	// 1. Verify embedded openapi_v1.yaml matches canonical ../../../openapi/v1.yaml
	canonicalPath := filepath.Join("..", "..", "..", "..", "openapi", "v1.yaml")
	canonicalBytes, err := os.ReadFile(canonicalPath)
	if err != nil {
		t.Fatalf("cannot read canonical openapi/v1.yaml: %v", err)
	}
	if !bytes.Equal(bytes.TrimSpace(canonicalBytes), bytes.TrimSpace(embeddedOpenAPI)) {
		t.Fatal("drift detected between openapi/v1.yaml and internal/gateway/openapi_v1.yaml")
	}

	var spec openAPIDoc
	if err := yaml.Unmarshal(embeddedOpenAPI, &spec); err != nil {
		t.Fatalf("invalid OpenAPI YAML: %v", err)
	}

	srv, handler := setupTestServer(t, 0)
	defer srv.Close()

	// 2. Verify every path+method in OpenAPI is actually routed (not 404/405 for route mismatch)
	for path, methods := range spec.Paths {
		concretePath := strings.ReplaceAll(path, "{id}", "nonexistent-id")
		concretePath = strings.ReplaceAll(concretePath, "{name}", "nonexistent-block")

		for method := range methods {
			upper := strings.ToUpper(method)
			req := httptest.NewRequest(upper, concretePath, nil)
			req.Host = "127.0.0.1:8080"
			if path != "/v1/health/live" {
				req.Header.Set("Authorization", "Bearer tok-a")
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code == http.StatusMethodNotAllowed {
				t.Fatalf("OpenAPI route %s %s returned 405 Method Not Allowed", upper, path)
			}
		}
	}
}
