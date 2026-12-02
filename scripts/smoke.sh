#!/usr/bin/env bash
set -euo pipefail

api="http://localhost:${CONFIG_API_HTTP_PORT:-8080}"
admin_ports=("${CONFIG_API_ADMIN_PORT:-8081}" "${OUTBOX_RELAY_ADMIN_PORT:-8082}" "${DELIVERY_NODE_ADMIN_PORT:-8083}")
attempts="${SMOKE_ATTEMPTS:-60}"

wait_ready() {
  local url="$1"
  for _ in $(seq "$attempts"); do
    if curl -fsS "$url" >/dev/null 2>&1; then
      echo "ready: $url"
      return 0
    fi
    sleep 2
  done
  echo "not ready: $url" >&2
  curl -sS "$url" >&2 || true
  return 1
}

expect_status() {
  local want="$1" method="$2" path="$3" body="${4:-}"
  local got
  got=$(curl -sS -o /dev/null -w '%{http_code}' -X "$method" -H 'Content-Type: application/json' ${body:+--data "$body"} "$api$path")
  if [[ "$got" != "$want" ]]; then
    echo "FAIL $method $path: expected $want, got $got" >&2
    return 1
  fi
  echo "ok   $method $path -> $got"
}

for port in "${admin_ports[@]}"; do
  wait_ready "http://localhost:$port/readyz"
done

expect_status 400 PUT /v1/namespaces/payments/configs/rate-limits '{"content":"{}"}'
expect_status 400 POST /v1/namespaces/payments.prod/configs/rate-limits:rollback '{"toVersion":"0","expectedVersion":"1"}'
expect_status 501 PUT /v1/namespaces/payments.prod/configs/rate-limits '{"content":"{\"rps\":100}","expectedVersion":"0"}'
expect_status 501 GET /v1/namespaces
curl -fsS "http://localhost:${CONFIG_API_ADMIN_PORT:-8081}/metrics" | grep -q '^go_goroutines' && echo "ok   metrics exposed"
echo "smoke test passed"
