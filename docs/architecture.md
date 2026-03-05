# Conduit Architecture

## System Overview

```mermaid
flowchart TB
    subgraph Clients["Client Layer"]
        PUB["Publishers<br/>(HTTP)"]
        SUB_A["Subscribers<br/>(WebSocket)"]
        SUB_B["Subscribers<br/>(WebSocket)"]
    end

    subgraph NodeA["Node A"]
        API_A["REST API<br/>/api/publish, /api/topics"]
        AUTH_A["Auth Middleware<br/>(API Key → Tenant)"]
        BROKER_A["Broker<br/>Topics + Fan-out"]
        WS_A["WebSocket Handler<br/>Subscriber Mgmt"]
        DELIVERY_A["Delivery Engine<br/>Retry + DLQ"]
        RING_A["Hash Ring<br/>CRC32 / 150 vnodes"]
    end

    subgraph NodeB["Node B"]
        API_B["REST API<br/>/api/publish, /api/topics"]
        AUTH_B["Auth Middleware<br/>(API Key → Tenant)"]
        BROKER_B["Broker<br/>Topics + Fan-out"]
        WS_B["WebSocket Handler<br/>Subscriber Mgmt"]
        DELIVERY_B["Delivery Engine<br/>Retry + DLQ"]
        RING_B["Hash Ring<br/>CRC32 / 150 vnodes"]
    end

    subgraph Postgres["PostgreSQL"]
        WAL["Message WAL<br/>(append-only)"]
        DEL["Delivery Log<br/>(per-subscriber tracking)"]
        DLQ["Dead Letter Queue<br/>(failed deliveries)"]
    end

    subgraph Redis["Redis"]
        REG["Subscriber Registry<br/>(subscriber → node map)"]
        HEART["Node Heartbeats<br/>(15s TTL, 7.5s refresh)"]
    end

    %% Publish path
    PUB -->|"POST /api/publish"| API_A
    API_A -->|"validate API key"| AUTH_A
    AUTH_A -->|"namespace topic"| BROKER_A

    %% WAL write before fan-out
    BROKER_A -->|"1. persist message"| WAL
    BROKER_A -->|"2. create delivery records"| DEL
    BROKER_A -->|"3. fan-out via channels"| WS_A

    %% Subscriber connections
    WS_A -->|"JSON over WebSocket"| SUB_A
    SUB_A -->|"ack message_id"| WS_A

    %% Cross-node forwarding
    BROKER_A -->|"4. POST /internal/forward<br/>(X-Internal-Secret)"| API_B
    API_B -->|"validate secret"| AUTH_B
    AUTH_B -->|"deliver locally"| BROKER_B
    BROKER_B -->|"fan-out via channels"| WS_B
    WS_B -->|"JSON over WebSocket"| SUB_B

    %% Retry engine
    DELIVERY_A -->|"poll pending deliveries"| DEL
    DELIVERY_A -->|"retry via broker"| BROKER_A
    DELIVERY_A -->|"move after 5 failures"| DLQ

    %% Redis coordination
    WS_A -->|"register subscriber"| REG
    WS_B -->|"register subscriber"| REG
    BROKER_A -->|"discover remote nodes"| HEART
    NodeA -.->|"heartbeat every 7.5s"| HEART
    NodeB -.->|"heartbeat every 7.5s"| HEART

    %% Hash ring lookups
    BROKER_A -->|"lookup subscriber→node"| RING_A
```

Conduit is a distributed pub/sub system where publishers send messages over HTTP and subscribers receive them over WebSocket with at-least-once delivery guarantees. Each message is persisted to a Postgres WAL before fan-out, ensuring durability across restarts. When multiple nodes run behind a load balancer, the publishing node forwards messages to remote nodes via authenticated internal HTTP endpoints. Redis tracks which subscribers are connected to which nodes, while a consistent hash ring determines optimal subscriber placement. Undelivered messages are retried with exponential backoff and moved to a dead letter queue after five failures.

## Data Flow

### Publish Path

```mermaid
sequenceDiagram
    participant P as Publisher
    participant API as REST API
    participant Auth as Auth Middleware
    participant B as Broker
    participant PG as PostgreSQL
    participant WS as WebSocket Handler
    participant FWD as Forwarder
    participant Remote as Remote Node

    P->>API: POST /api/publish {topic, payload}
    API->>Auth: Validate API key
    Auth->>B: Publish(topic, payload)
    B->>PG: INSERT message (WAL)
    PG-->>B: message_id
    B->>PG: INSERT delivery records
    PG-->>B: ok
    B->>WS: Fan-out to local subscribers
    WS-->>P: {message_id, subscribers}
    B--)FWD: Forward to remote nodes (async)
    FWD->>Remote: POST /internal/forward
    Remote-->>FWD: {delivered: N}
```

### Subscribe Path

```mermaid
sequenceDiagram
    participant C as Client
    participant WS as WebSocket Handler
    participant B as Broker
    participant Redis as Redis Registry

    C->>WS: ws://host/ws?id=sub-1&key=api-key
    WS->>WS: Validate key, upgrade connection
    WS->>Redis: Register subscriber (30s TTL)
    WS->>WS: Start TTL refresh (every 10s)
    C->>WS: {"type":"subscribe","topic":"orders"}
    WS->>B: Subscribe(subscriber, "tenantID:orders")
    B-->>WS: subscribed
    WS-->>C: {"type":"subscribed","topic":"orders"}
    Note over B,WS: Messages arrive via buffered channel (256 slots)
    B->>WS: message via channel
    WS->>C: {"type":"message", ...}
    C->>WS: {"type":"ack","message_id":"..."}
    WS->>B: Acknowledge delivery
```

### Retry & Dead Letter Path

```mermaid
sequenceDiagram
    participant Engine as Delivery Engine
    participant PG as PostgreSQL
    participant B as Broker
    participant DLQ as Dead Letter Queue

    loop Every 1 second
        Engine->>PG: Poll pending deliveries past retry_at
        PG-->>Engine: pending deliveries
        Engine->>B: SendToSubscriber(id, message)
        alt Subscriber online
            B-->>Engine: delivered
            Engine->>PG: Mark delivered
        else Subscriber offline
            B-->>Engine: not found
            Engine->>PG: Reschedule (same attempt count)
        else Delivery failed (attempt < 5)
            Engine->>PG: Increment attempt, backoff 2^n sec
        else Delivery failed (attempt >= 5)
            Engine->>DLQ: Move to dead letter queue
        end
    end
```

## Component Details

### Consistent Hash Ring

The hash ring distributes subscribers across nodes for balanced load:

```
        Node A          Node B          Node C
    ┌───────────┐   ┌───────────┐   ┌───────────┐
    │ VNode 1   │   │ VNode 1   │   │ VNode 1   │
    │ VNode 2   │   │ VNode 2   │   │ VNode 2   │
    │ ...       │   │ ...       │   │ ...       │
    │ VNode 150 │   │ VNode 150 │   │ VNode 150 │
    └───────────┘   └───────────┘   └───────────┘

    Hash function: CRC32
    Virtual nodes per physical: 150
    Lookup: O(log n) binary search on sorted ring
```

When a node is added or removed, only ~1/N of keys are remapped (where N = number of nodes), compared to full redistribution with naive hashing.

### Backpressure

Each subscriber has a 256-slot buffered channel. The broker monitors fill level:

| Buffer Usage | Status    | Action                          |
|-------------|-----------|----------------------------------|
| 0-75%       | `none`    | Normal operation                 |
| 75-100%     | `warning` | Warning sent to client via WS    |
| 100%        | `full`    | Messages dropped for subscriber  |

### Multi-Tenancy

Tenant isolation is achieved through topic namespacing:

```
Physical topic:  tenant_abc:orders.created
Client sees:     orders.created

API key → tenant ID lookup → automatic namespace prefix
Tenants cannot see or publish to other tenants' topics
```

## Technology Choices

| Component       | Technology     | Rationale                                        |
|----------------|----------------|--------------------------------------------------|
| Server          | Go 1.22        | Native concurrency, low memory, fast compilation |
| HTTP Router     | net/http       | Pattern matching in stdlib (Go 1.22+)            |
| WebSocket       | gorilla/ws     | Battle-tested, clean goroutine model             |
| Message Store   | PostgreSQL 16  | ACID guarantees, JSONB, familiar operations      |
| Coordination    | Redis 7        | Low-latency presence, TTL-based expiry           |
| Frontend        | React + Vite   | Fast dev loop, TypeScript safety                 |
| Charts          | Recharts       | Lightweight, composable React charts             |
| CSS             | Tailwind CSS   | Utility-first, consistent design tokens          |
| CI/CD           | GitHub Actions  | Native GitHub integration                        |
| Deploy          | Fly.io         | Edge deployment, built-in TLS                    |
| Load Testing    | k6             | Scriptable, good WebSocket support               |
