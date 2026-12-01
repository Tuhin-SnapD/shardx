package httpapi

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Tuhin-SnapD/shardx/internal/index"
	"github.com/Tuhin-SnapD/shardx/internal/storage"
)

func newTestHandler(t *testing.T) http.Handler {
	t.Helper()
	store, err := storage.OpenPebble(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close Pebble: %v", err)
		}
	})
	engine, err := index.New(store)
	if err != nil {
		t.Fatal(err)
	}
	return New(engine, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestDocumentAndSearchEndpoints(t *testing.T) {
	handler := newTestHandler(t)
	for id, body := range map[string]string{
		"alpha": `{"title":"Distributed search","content":"replicated retrieval"}`,
		"beta":  `{"title":"Distributed systems","content":"consensus and storage"}`,
	} {
		request := httptest.NewRequest(http.MethodPut, "/v1/documents/"+id, strings.NewReader(body))
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusNoContent {
			t.Fatalf("PUT %s: status %d, body %s", id, response.Code, response.Body.String())
		}
	}

	searchRequest := httptest.NewRequest(http.MethodGet, "/v1/search?q=distributed&limit=10", nil)
	searchRecorder := httptest.NewRecorder()
	handler.ServeHTTP(searchRecorder, searchRequest)
	if searchRecorder.Code != http.StatusOK {
		t.Fatalf("search status = %d, body %s", searchRecorder.Code, searchRecorder.Body.String())
	}
	var result searchResponse
	if err := json.Unmarshal(searchRecorder.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 2 {
		t.Fatalf("search returned %d hits, want 2", len(result.Hits))
	}

	getRequest := httptest.NewRequest(http.MethodGet, "/v1/documents/alpha", nil)
	getResponse := httptest.NewRecorder()
	handler.ServeHTTP(getResponse, getRequest)
	if getResponse.Code != http.StatusOK || !strings.Contains(getResponse.Body.String(), "replicated retrieval") {
		t.Fatalf("get document status = %d, body %s", getResponse.Code, getResponse.Body.String())
	}

	deleteRequest := httptest.NewRequest(http.MethodDelete, "/v1/documents/alpha", nil)
	deleteResponse := httptest.NewRecorder()
	handler.ServeHTTP(deleteResponse, deleteRequest)
	if deleteResponse.Code != http.StatusNoContent {
		t.Fatalf("delete status = %d, body %s", deleteResponse.Code, deleteResponse.Body.String())
	}
	missingRequest := httptest.NewRequest(http.MethodGet, "/v1/documents/alpha", nil)
	missingResponse := httptest.NewRecorder()
	handler.ServeHTTP(missingResponse, missingRequest)
	if missingResponse.Code != http.StatusNotFound {
		t.Fatalf("missing document status = %d, body %s", missingResponse.Code, missingResponse.Body.String())
	}
}

func TestValidationHealthAndMethodHandling(t *testing.T) {
	handler := newTestHandler(t)
	tests := []struct {
		method string
		path   string
		body   string
		status int
	}{
		{method: http.MethodPut, path: "/v1/documents/a", body: `{"id":"b","title":"mismatch"}`, status: http.StatusBadRequest},
		{method: http.MethodPut, path: "/v1/documents/a", body: `{"title":"unknown","extra":true}`, status: http.StatusBadRequest},
		{method: http.MethodGet, path: "/v1/search?q=test&limit=-1", status: http.StatusBadRequest},
		{method: http.MethodGet, path: "/v1/documents/a", status: http.StatusNotFound},
		{method: http.MethodPost, path: "/v1/search", status: http.StatusMethodNotAllowed},
	}
	for _, test := range tests {
		request := httptest.NewRequest(test.method, test.path, strings.NewReader(test.body))
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != test.status {
			t.Errorf("%s %s status = %d, want %d; body=%s", test.method, test.path, response.Code, test.status, response.Body.String())
		}
	}

	request := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"status":"ok"`) {
		t.Fatalf("health response status = %d, body=%s", response.Code, response.Body.String())
	}
}
