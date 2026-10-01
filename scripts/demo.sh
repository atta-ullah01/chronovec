#!/usr/bin/env bash
set -euo pipefail

API_URL="${CHRONOVEC_URL:-http://localhost:8000}"

echo "==> Checking API health..."
curl -sS "$API_URL/health" | python3 -m json.tool

echo "==> Pushing sample stream batch..."
curl -sS -X POST "$API_URL/v1/streams/ticks/ingest" \
  -H "Content-Type: application/json" \
  -d '{
    "records": [
      {"ts": 1764547200000000000, "symbol": "AAPL", "price": 192.45},
      {"ts": 1764547201000000000, "symbol": "MSFT", "price": 428.10},
      {"ts": 1764547202000000000, "symbol": "AAPL", "price": 192.62}
    ]
  }' | python3 -m json.tool

echo "==> Waiting for micro-batch flush..."
sleep 1.5

echo "==> Querying ticks..."
curl -sS -X POST "$API_URL/v1/query" \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "SELECT symbol, COUNT(*) AS n, AVG(price) AS avg_px FROM ticks GROUP BY symbol ORDER BY symbol ASC",
    "format": "json"
  }' | python3 -m json.tool

echo "==> Table stats..."
curl -sS "$API_URL/v1/tables/ticks/stats" | python3 -m json.tool

echo "==> Prometheus metrics..."
curl -sS "$API_URL/metrics" | grep -E "^chronovec_" || true
