#!/usr/bin/env bash
# Smoke test: two dummy backends + balancer, then plain curl from the outside.
# Expects binaries in ./bin (go build -o bin/ ./cmd/...).
set -euo pipefail

BIN=${BIN:-./bin}
LB=http://127.0.0.1:8080
ADMIN=http://127.0.0.1:9090
LOG=$(mktemp -d)

"$BIN/dummy" -addr 127.0.0.1:9001 -name a >"$LOG/a.log" 2>&1 & PID_A=$!
"$BIN/dummy" -addr 127.0.0.1:9002 -name b >"$LOG/b.log" 2>&1 & PID_B=$!
"$BIN/balancer" -config examples/balancer.json >"$LOG/lb.log" 2>&1 & PID_LB=$!

cleanup() {
  kill "$PID_A" "$PID_B" "$PID_LB" 2>/dev/null || true
  echo "--- balancer log ---"; cat "$LOG/lb.log"
}
trap cleanup EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }

for _ in $(seq 50); do
  curl -fs "$ADMIN/healthz" >/dev/null && curl -fs "$LB/" >/dev/null && break
  sleep 0.1
done

echo "== round robin: responses must alternate between a and b"
seq_out=""
for _ in 1 2 3 4 5 6; do
  name=$(curl -fs "$LB/hello" | cut -d' ' -f1)
  seq_out+="$name"
done
echo "sequence: $seq_out"
[[ "$seq_out" == "ababab" || "$seq_out" == "bababa" ]] || fail "expected alternation, got $seq_out"

echo "== headers and path are forwarded"
curl -fs "$LB/api/items?id=7" | grep -q "GET /api/items?id=7" || fail "path/query not forwarded"
curl -fsI "$LB/" | grep -qi "^x-backend:" || fail "X-Backend header missing"

echo "== /metrics in Prometheus text format"
metrics=$(curl -fs "$ADMIN/metrics")
echo "$metrics" | grep -q '^# TYPE balancer_requests_total counter$' || fail "missing TYPE line"
echo "$metrics" | grep -Eq '^balancer_upstream_requests_total\{backend="a",code="200"\} [0-9]+$' || fail "missing upstream counter"
echo "$metrics" | grep -q '^balancer_backend_up{backend="b"} 1$' || fail "backend b not up"

echo "== backend a goes down: every request must still succeed (retry + breaker)"
kill "$PID_A"; wait "$PID_A" 2>/dev/null || true
for i in $(seq 10); do
  out=$(curl -fs "$LB/after-outage") || fail "request $i failed during outage"
  [[ "$out" == b* ]] || fail "request $i served by '$out'"
done
curl -fs "$ADMIN/status" | tee "$LOG/status.json"
grep -q '"circuit_breaker": "open"' "$LOG/status.json" || fail "breaker for a should be open"

echo "== graceful shutdown on SIGTERM"
kill -TERM "$PID_LB"
wait "$PID_LB" || fail "balancer exited with $?"
grep -q "stopped" "$LOG/lb.log" || fail "no clean stop in log"
echo "smoke test OK"
