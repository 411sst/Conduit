package auth

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"
	"sync"
)

// Tenant holds the metadata for an API key.
type Tenant struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	APIKey string `json:"api_key"`
}

// TenantInfo is the public view of a tenant (no secret key).
type TenantInfo struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type contextKey string

const tenantKey contextKey = "tenant"

// Manager handles API key validation and tenant isolation.
type Manager struct {
	mu      sync.RWMutex
	tenants map[string]*Tenant // apiKey → Tenant
	byID    map[string]*Tenant // tenantID → Tenant
}

// NewManager creates a tenant manager.
func NewManager() *Manager {
	return &Manager{
		tenants: make(map[string]*Tenant),
		byID:    make(map[string]*Tenant),
	}
}

// CreateTenant registers a new tenant and returns the generated API key.
func (m *Manager) CreateTenant(id, name string) (*Tenant, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.byID[id]; exists {
		return nil, fmt.Errorf("tenant %q already exists", id)
	}

	key, err := generateKey()
	if err != nil {
		return nil, fmt.Errorf("generate key: %w", err)
	}

	t := &Tenant{ID: id, Name: name, APIKey: key}
	m.tenants[key] = t
	m.byID[id] = t
	return t, nil
}

// CreateTenantWithKey registers a new tenant with a caller-provided API key.
func (m *Manager) CreateTenantWithKey(id, name, apiKey string) (*Tenant, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.byID[id]; exists {
		return nil, fmt.Errorf("tenant %q already exists", id)
	}

	t := &Tenant{ID: id, Name: name, APIKey: apiKey}
	m.tenants[apiKey] = t
	m.byID[id] = t
	return t, nil
}

// Validate checks an API key and returns the associated tenant.
func (m *Manager) Validate(apiKey string) (*Tenant, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.tenants[apiKey]
	return t, ok
}

// GetTenant returns a tenant by ID.
func (m *Manager) GetTenant(id string) (*Tenant, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.byID[id]
	return t, ok
}

// ListTenants returns public info for all tenants.
func (m *Manager) ListTenants() []TenantInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]TenantInfo, 0, len(m.byID))
	for _, t := range m.byID {
		out = append(out, TenantInfo{ID: t.ID, Name: t.Name})
	}
	return out
}

// Middleware returns an HTTP middleware that validates the X-API-Key header.
// Requests without a valid key receive 401. The tenant is stored in the
// request context for downstream handlers.
func (m *Manager) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("X-API-Key")
		if key == "" {
			// Also check Authorization: Bearer <key>
			if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
				key = strings.TrimPrefix(auth, "Bearer ")
			}
		}

		if key == "" {
			http.Error(w, `{"error":"missing api key"}`, http.StatusUnauthorized)
			return
		}

		tenant, ok := m.Validate(key)
		if !ok {
			http.Error(w, `{"error":"invalid api key"}`, http.StatusUnauthorized)
			return
		}

		ctx := context.WithValue(r.Context(), tenantKey, tenant)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// TenantFromContext extracts the authenticated tenant from the request context.
func TenantFromContext(ctx context.Context) *Tenant {
	t, _ := ctx.Value(tenantKey).(*Tenant)
	return t
}

// NamespaceTopic prefixes a topic name with the tenant ID for isolation.
func NamespaceTopic(tenantID, topic string) string {
	return tenantID + ":" + topic
}

// StripNamespace removes the tenant prefix from a topic name.
func StripNamespace(tenantID, namespacedTopic string) string {
	prefix := tenantID + ":"
	return strings.TrimPrefix(namespacedTopic, prefix)
}

func generateKey() (string, error) {
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return "ck_" + hex.EncodeToString(b), nil
}
