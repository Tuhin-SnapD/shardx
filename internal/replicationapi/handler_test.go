package replicationapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Tuhin-SnapD/shardx/internal/index"
	"github.com/Tuhin-SnapD/shardx/internal/nodecontrol"
	"github.com/Tuhin-SnapD/shardx/internal/storage"
)

func newTestHandler(t *testing.T) (http.Handler, *nodecontrol.Role) {
	t.Helper()
	store, err := storage.OpenPebble(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	engine, err := index.New(store)
	if err != nil {
		t.Fatal(err)
	}
	role, err := nodecontrol.NewRole("replica")
	if err != nil {
		t.Fatal(err)
	}
	return NewWithRoleState(engine, 0, role), role
}

func putRole(t *testing.T, handler http.Handler, body string) int {
	t.Helper()
	req := httptest.NewRequest(http.MethodPut, "/internal/replication/role", strings.NewReader(body))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec.Code
}

func TestSetRoleRejectsMissingTerm(t *testing.T) {
	handler, role := newTestHandler(t)
	if code := putRole(t, handler, `{"role":"primary"}`); code != http.StatusBadRequest {
		t.Fatalf("missing term: got %d, want 400", code)
	}
	if role.Get() != "replica" {
		t.Fatalf("role changed to %q without a term", role.Get())
	}
}

func TestSetRoleRejectsZeroTerm(t *testing.T) {
	handler, role := newTestHandler(t)
	if code := putRole(t, handler, `{"role":"primary","term":0}`); code != http.StatusBadRequest {
		t.Fatalf("zero term: got %d, want 400", code)
	}
	if role.Get() != "replica" {
		t.Fatalf("role changed to %q with term 0", role.Get())
	}
}

func TestSetRoleWithCurrentTerm(t *testing.T) {
	handler, role := newTestHandler(t)
	req := httptest.NewRequest(http.MethodPut, "/internal/replication/fence", strings.NewReader(`{"term":5}`))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("fence: got %d, want 200", rec.Code)
	}
	if code := putRole(t, handler, `{"role":"primary","term":5}`); code != http.StatusOK {
		t.Fatalf("current term: got %d, want 200", code)
	}
	if role.Get() != "primary" {
		t.Fatalf("role = %q, want primary", role.Get())
	}
}

func TestSetRoleRejectsStaleTerm(t *testing.T) {
	handler, role := newTestHandler(t)
	req := httptest.NewRequest(http.MethodPut, "/internal/replication/fence", strings.NewReader(`{"term":5}`))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("fence: got %d, want 200", rec.Code)
	}
	if code := putRole(t, handler, `{"role":"primary","term":3}`); code != http.StatusConflict {
		t.Fatalf("stale term: got %d, want 409", code)
	}
	if role.Get() != "replica" {
		t.Fatalf("role changed to %q on stale term", role.Get())
	}
}
