#!/bin/bash
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

echo "Starting test dependencies..."
docker compose -f "$SCRIPT_DIR/docker-compose.yml" up -d --wait

echo "Running integration tests..."
CONDUIT_URL=http://localhost:8080 go test "$SCRIPT_DIR" -v -timeout 60s

echo "Stopping test dependencies..."
docker compose -f "$SCRIPT_DIR/docker-compose.yml" down -v
