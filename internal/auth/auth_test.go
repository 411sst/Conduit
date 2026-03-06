package auth

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCreateAndValidate(t *testing.T) {
	m := NewManager()

	tenant, err := m.CreateTenant("acme", "Acme Corp")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	if tenant.APIKey == "" {
		t.Fatal("expected non-empty API key")
	}
	if !strings.HasPrefix(tenant.APIKey, "ck_") {
		t.Fatalf("expected key prefix 'ck_', got %s", tenant.APIKey)
	}

	// Valid key
	got, ok := m.Validate(tenant.APIKey)
	if !ok {
		t.Fatal("expected valid key")
	}
	if got.ID != "acme" {
		t.Fatalf("expected tenant 'acme', got %s", got.ID)
	}

	// Invalid key
	_, ok = m.Validate("bogus")
	if ok {
		t.Fatal("expected invalid key")
	}
}

func TestDuplicateTenant(t *testing.T) {
	m := NewManager()
	m.CreateTenant("acme", "Acme")
	_, err := m.CreateTenant("acme", "Acme Again")
	if err == nil {
		t.Fatal("expected error on duplicate tenant")
	}
}

func TestNamespaceTopic(t *testing.T) {
	ns := NamespaceTopic("acme", "orders.created")
	if ns != "acme:orders.created" {
		t.Fatalf("expected 'acme:orders.created', got %s", ns)
	}

	stripped := StripNamespace("acme", ns)
	if stripped != "orders.created" {
		t.Fatalf("expected 'orders.created', got %s", stripped)
	}
}

func TestMiddleware(t *testing.T) {
	m := NewManager()
	tenant, _ := m.CreateTenant("acme", "Acme")

	handler := m.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t := TenantFromContext(r.Context())
		if t == nil {
			http.Error(w, "no tenant", 500)
			return
		}
		w.Write([]byte(t.ID))
	}))

	// No key → 401
	req := httptest.NewRequest("GET", "/", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rec.Code)
	}

	// Invalid key → 401
	req = httptest.NewRequest("GET", "/", nil)
	req.Header.Set("X-API-Key", "wrong")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rec.Code)
	}

	// Valid X-API-Key → 200
	req = httptest.NewRequest("GET", "/", nil)
	req.Header.Set("X-API-Key", tenant.APIKey)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if rec.Body.String() != "acme" {
		t.Fatalf("expected body 'acme', got %s", rec.Body.String())
	}

	// Valid Bearer token → 200
	req = httptest.NewRequest("GET", "/", nil)
	req.Header.Set("Authorization", "Bearer "+tenant.APIKey)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
}

func TestListTenants(t *testing.T) {
	m := NewManager()
	m.CreateTenant("acme", "Acme")
	m.CreateTenant("globex", "Globex")

	list := m.ListTenants()
	if len(list) != 2 {
		t.Fatalf("expected 2 tenants, got %d", len(list))
	}
}

func TestCreateTenantWithKey(t *testing.T) {
	m := NewManager()
	tenant, err := m.CreateTenantWithKey("acme", "Acme", "my-custom-key-123")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if tenant.APIKey != "my-custom-key-123" {
		t.Fatalf("expected custom key, got %s", tenant.APIKey)
	}

	// Validate with the custom key
	got, ok := m.Validate("my-custom-key-123")
	if !ok || got.ID != "acme" {
		t.Fatal("custom key validation failed")
	}

	// Duplicate should fail
	_, err = m.CreateTenantWithKey("acme", "Acme 2", "other-key")
	if err == nil {
		t.Fatal("expected error for duplicate tenant ID")
	}
}
