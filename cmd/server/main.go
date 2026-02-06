package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/411sst/conduit/internal/api"
	"github.com/411sst/conduit/internal/auth"
	"github.com/411sst/conduit/internal/broker"
	"github.com/411sst/conduit/internal/delivery"
	"github.com/411sst/conduit/internal/forwarding"
	"github.com/411sst/conduit/internal/hashing"
	"github.com/411sst/conduit/internal/registry"
	"github.com/411sst/conduit/internal/storage"
)

// startRingSync launches a goroutine that reconciles the consistent hash ring
// with the live node set from Redis every 10 seconds.
func startRingSync(reg *registry.Registry, ring *hashing.Ring, stopCh <-chan struct{}) {
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				nodes, err := reg.ListNodes(ctx)
				cancel()
				if err != nil {
					log.Printf("ring sync: %v", err)
					continue
				}
				// Index active nodes.
				active := make(map[string]bool, len(nodes))
				for _, n := range nodes {
					active[n.NodeID] = true
					ring.AddNode(n.NodeID) // no-op if already present
				}
				// Remove stale nodes that disappeared from Redis.
				for _, existing := range ring.GetNodes() {
					if !active[existing] {
						ring.RemoveNode(existing)
						log.Printf("ring sync: removed stale node %s", existing)
					}
				}
			case <-stopCh:
				return
			}
		}
	}()
	log.Println("ring sync goroutine started (interval=10s)")
}

// startTTLCleanup launches a goroutine that deletes messages older than
// retention from Postgres once per hour.
func startTTLCleanup(store *storage.Store, retention time.Duration, stopCh <-chan struct{}) {
	go func() {
		ticker := time.NewTicker(time.Hour)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				cutoff := time.Now().Add(-retention)
				n, err := store.DeleteOldMessages(ctx, cutoff)
				cancel()
				if err != nil {
					log.Printf("ttl cleanup: %v", err)
				} else if n > 0 {
					log.Printf("ttl cleanup: deleted %d messages older than %s", n, retention)
				}
			case <-stopCh:
				return
			}
		}
	}()
	log.Printf("message TTL cleanup started (retention=%s)", retention)
}

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	internalSecret := os.Getenv("INTERNAL_SECRET")

	b := broker.New()
	defer b.Close()

	var (
		store   *storage.Store
		engine  *delivery.Engine
		authMgr *auth.Manager
		reg     *registry.Registry
		ring    *hashing.Ring
	)

	// --- Postgres (Phase 2) ---
	if dsn := os.Getenv("DATABASE_URL"); dsn != "" {
		var err error
		store, err = storage.New(dsn)
		if err != nil {
			log.Fatalf("postgres: %v", err)
		}
		defer store.Close()
		log.Println("postgres connected")

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := store.Migrate(ctx); err != nil {
			log.Fatalf("migrate: %v", err)
		}
		log.Println("postgres schema ready")

		// Restore topics that were persisted before this process started.
		if topics, err := store.LoadTopics(ctx); err != nil {
			log.Printf("load topics: %v", err)
		} else {
			for _, name := range topics {
				if err := b.CreateTopic(name); err != nil {
					log.Printf("restore topic %q: %v", name, err)
				}
			}
			log.Printf("restored %d topics from postgres", len(topics))
		}

		b.SetStore(store)

		engine = delivery.NewEngine(store, b, 5)
		engine.Start()
		defer engine.Stop()
		log.Println("delivery engine started")
	} else {
		log.Println("DATABASE_URL not set — running in-memory only")
	}

	// --- Redis subscriber registry + consistent hash ring (Phase 3) ---
	if redisURL := os.Getenv("REDIS_URL"); redisURL != "" {
		nodeID := os.Getenv("NODE_ID")
		if nodeID == "" {
			nodeID, _ = os.Hostname()
		}
		// NODE_ADDR is the address other nodes use to reach this one
		// (e.g. "server-1:8080"). Defaults to ":PORT" for single-host dev.
		nodeAddr := os.Getenv("NODE_ADDR")
		if nodeAddr == "" {
			nodeAddr = ":" + port
		}

		var err error
		reg, err = registry.New(redisURL, nodeID, nodeAddr)
		if err != nil {
			log.Fatalf("redis: %v", err)
		}
		defer reg.Close()
		reg.SetConnCounter(b)
		reg.Start()
		log.Printf("redis registry connected (node=%s, addr=%s)", nodeID, nodeAddr)

		ring = hashing.New(150)
		ring.AddNode(nodeID)

		// Discover existing nodes from Redis and add them to the ring.
		{
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if nodes, err := reg.ListNodes(ctx); err == nil {
				for _, n := range nodes {
					ring.AddNode(n.NodeID)
				}
			}
			cancel()
		}
		log.Printf("consistent hash ring initialized (%d nodes)", ring.Size())

		// --- Cross-node forwarding ---
		if internalSecret != "" {
			fwd := forwarding.New(internalSecret)
			resolver := registry.NewResolver(reg)
			b.SetForwarder(fwd, resolver)
			log.Println("cross-node forwarding enabled")
		} else {
			log.Println("INTERNAL_SECRET not set — cross-node forwarding disabled")
		}
	} else {
		log.Println("REDIS_URL not set — running single-node mode")
	}

	// --- Multi-tenancy (Phase 3) ---
	if os.Getenv("ENABLE_AUTH") == "true" {
		authMgr = auth.NewManager()

		// Seed a default tenant for development. If DEFAULT_API_KEY is set,
		// use it as the key; otherwise generate one.
		if defaultKey := os.Getenv("DEFAULT_API_KEY"); defaultKey != "" {
			t, err := authMgr.CreateTenantWithKey("default", "Default Tenant", defaultKey)
			if err == nil {
				log.Printf("default tenant created (key=%s...)", t.APIKey[:12])
			}
		} else {
			t, err := authMgr.CreateTenant("default", "Default Tenant")
			if err == nil {
				log.Printf("auth enabled — default tenant key: %s", t.APIKey)
			}
		}
	} else {
		log.Println("ENABLE_AUTH not set — running without multi-tenancy")
	}

	// stopCh signals background goroutines (ring sync, TTL cleanup) to exit.
	stopCh := make(chan struct{})

	// Start dynamic ring membership sync when Redis is available.
	if reg != nil && ring != nil {
		startRingSync(reg, ring, stopCh)
	}

	// Start message TTL cleanup when Postgres is available.
	if store != nil {
		retention := 7 * 24 * time.Hour // default: 7 days
		if r := os.Getenv("MESSAGE_RETENTION"); r != "" {
			if d, err := time.ParseDuration(r); err == nil {
				retention = d
			} else {
				log.Printf("invalid MESSAGE_RETENTION %q, using default 7d: %v", r, err)
			}
		}
		startTTLCleanup(store, retention, stopCh)
	}

	router := api.NewRouter(b, store, engine, authMgr, reg, ring, internalSecret)

	srv := &http.Server{
		Addr:        ":" + port,
		Handler:     router,
		ReadTimeout: 15 * time.Second,
		// WriteTimeout is intentionally omitted — a non-zero value would
		// kill long-lived WebSocket connections after the timeout elapses.
		// Per-request write deadlines are set on the WebSocket connections
		// individually via conn.SetWriteDeadline.
		IdleTimeout: 60 * time.Second,
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	go func() {
		log.Printf("conduit starting on :%s", port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	<-stop
	close(stopCh) // signal background goroutines to exit
	log.Println("shutting down...")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		log.Fatalf("shutdown error: %v", err)
	}
	log.Println("server stopped")
}
