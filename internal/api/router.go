package api

import (
	"io/fs"
	"net/http"
	"os"
	"strings"

	"github.com/411sst/conduit/internal/auth"
	"github.com/411sst/conduit/internal/broker"
	"github.com/411sst/conduit/internal/delivery"
	"github.com/411sst/conduit/internal/hashing"
	"github.com/411sst/conduit/internal/registry"
	"github.com/411sst/conduit/internal/storage"
)

// NewRouter wires up all HTTP and WebSocket routes.
// authMgr, reg, and ring may be nil when running in single-node mode.
// internalSecret is the shared secret for /internal/* endpoints (empty disables them).
func NewRouter(b *broker.Broker, store *storage.Store, engine *delivery.Engine,
	authMgr *auth.Manager, reg *registry.Registry, ring *hashing.Ring,
	internalSecret string) http.Handler {

	mux := http.NewServeMux()
	h := &Handler{
		broker:         b,
		store:          store,
		engine:         engine,
		auth:           authMgr,
		registry:       reg,
		ring:           ring,
		internalSecret: internalSecret,
	}

	// --- Public endpoints (no auth required) ---
	mux.HandleFunc("GET /health", h.Health)
	mux.HandleFunc("GET /ws", h.HandleWebSocket) // auth via query param

	// --- Internal cross-node endpoints (secret-protected) ---
	if internalSecret != "" {
		internal := http.NewServeMux()
		internal.HandleFunc("POST /internal/forward", h.HandleForward)
		mux.Handle("/internal/", internalSecretMiddleware(internalSecret, internal))
	}

	// --- Authenticated API endpoints ---
	authed := http.NewServeMux()

	// Publish & topics
	authed.HandleFunc("POST /api/publish", h.Publish)
	authed.HandleFunc("GET /api/topics", h.ListTopics)
	authed.HandleFunc("POST /api/topics", h.CreateTopic)
	authed.HandleFunc("DELETE /api/topics/{name}", h.DeleteTopic)
	authed.HandleFunc("GET /api/stats", h.GetStats)

	// Message log & DLQ (Phase 2)
	authed.HandleFunc("GET /api/messages", h.ListMessages)
	authed.HandleFunc("GET /api/messages/{id}", h.GetMessage)
	authed.HandleFunc("GET /api/dlq", h.ListDeadLetters)
	authed.HandleFunc("POST /api/dlq/{id}/retry", h.RetryDeadLetter)

	// Node & cluster info (Phase 3)
	authed.HandleFunc("GET /api/nodes", h.ListNodes)

	// Wire auth middleware if configured, otherwise pass through
	if authMgr != nil {
		mux.Handle("/api/", authMgr.Middleware(authed))
	} else {
		mux.Handle("/api/", authed)
	}

	// --- Serve the React SPA for all other routes ---
	// The more-specific patterns above take priority; "/" catches everything else.
	mux.Handle("/", spaHandler("frontend/dist"))

	return corsMiddleware(mux)
}

// spaHandler serves static files from root and falls back to index.html for
// any path that does not match a file on disk (enabling React client-side routing).
func spaHandler(root string) http.Handler {
	fsys := os.DirFS(root)
	fileServer := http.FileServer(http.FS(fsys))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Strip leading slash; fs.FS paths are relative.
		path := strings.TrimPrefix(r.URL.Path, "/")
		if path == "" {
			path = "."
		}
		if _, err := fs.Stat(fsys, path); err != nil {
			// File not found — serve index.html so the React router can handle it.
			http.ServeFileFS(w, r, fsys, "index.html")
			return
		}
		fileServer.ServeHTTP(w, r)
	})
}

// corsMiddleware allows cross-origin requests from the frontend.
// Set CORS_ORIGIN to restrict the allowed origin (defaults to "*").
func corsMiddleware(next http.Handler) http.Handler {
	origin := os.Getenv("CORS_ORIGIN")
	if origin == "" {
		origin = "*"
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-API-Key")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}
