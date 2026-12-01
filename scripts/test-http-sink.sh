#!/usr/bin/env bash
# HTTP sink against a real binlog: a receiver that rejects the first two
# requests with 503, pipeline.delivery_retries restarting from the checkpoint,
# and every row arriving afterwards.
set -euo pipefail
cd "$(dirname "$0")/.."

password="${BINFLUX_MYSQL_PASSWORD:-binflux-test-only}"
project="binflux-http-$$"
free_port() { python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])'; }
port=$(free_port); metrics_port=$(free_port); http_port=$(free_port)
export BINFLUX_MYSQL_PASSWORD="$password" BINFLUX_MYSQL_PORT="$port" BINFLUX_HTTP_AUTHORIZATION="Bearer test-token"
compose=(docker compose -p "$project" -f docker-compose.yml)
tmpdir="$(mktemp -d /tmp/binflux-http.XXXXXX)"
config="$tmpdir/binflux.yaml"; checkpoint="$tmpdir/checkpoint.json"; received="$tmpdir/received.jsonl"
binflux_pid=""; receiver_pid=""; success=0
cleanup() {
  [[ -n "$binflux_pid" ]] && { kill -INT "$binflux_pid" 2>/dev/null || true; wait "$binflux_pid" 2>/dev/null || true; }
  [[ -n "$receiver_pid" ]] && { kill "$receiver_pid" 2>/dev/null || true; wait "$receiver_pid" 2>/dev/null || true; }
  "${compose[@]}" down --volumes --remove-orphans >/dev/null 2>&1 || true
  if [[ "$success" == 1 ]]; then rm -rf "$tmpdir"; else echo "HTTP sink test artifacts preserved at $tmpdir" >&2; fi
}
trap cleanup EXIT

sed \
  -e "s/^  port: 3306$/  port: $port/" \
  -e "s#listen_address: 127.0.0.1:9090#listen_address: 127.0.0.1:$metrics_port#" \
  -e "s#tls_ca_cert: ./tests/certs/ca.pem#tls_ca_cert: $PWD/tests/certs/ca.pem#" \
  -e "s#path: ./data/checkpoint.json#path: $checkpoint#" \
  -e "s#^  delivery_retries: 0#  delivery_retries: 10#" \
  -e "s#^  delivery_retry_initial_delay_ms: 1000#  delivery_retry_initial_delay_ms: 300#" \
  -e "s#^  delivery_retry_max_delay_ms: 30000#  delivery_retry_max_delay_ms: 1000#" \
  -e "s#^  url: \"\"#  url: http://127.0.0.1:$http_port/cdc#" \
  -e "s@^  # authorization_env: BINFLUX_HTTP_AUTHORIZATION.*@  authorization_env: BINFLUX_HTTP_AUTHORIZATION@" \
  binflux.example.yaml > "$config"
grep -q "url: http://127.0.0.1:$http_port/cdc" "$config" && grep -q '^  authorization_env: BINFLUX_HTTP_AUTHORIZATION' "$config" \
  || { echo "example config layout changed" >&2; exit 1; }

# Receiver: 503 for the first two requests carrying rows, then 204; appends accepted bodies.
python3 - "$http_port" "$received" "$tmpdir/requests.log" <<'PY' &
import http.server, sys
port, out, log = int(sys.argv[1]), sys.argv[2], sys.argv[3]
state = {"n": 0}
class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        state["n"] += 1
        ok = state["n"] > 2 and self.headers.get("Authorization") == "Bearer test-token" \
            and self.headers.get("Content-Type") == "application/x-ndjson"
        with open(log, "a") as f:
            f.write(f'{state["n"]} {204 if ok else 503} {self.headers.get("Binflux-First-Event-Id")} {self.headers.get("Binflux-Event-Count")}\n')
        if ok:
            with open(out, "ab") as f:
                f.write(body)
        self.send_response(204 if ok else 503); self.send_header("Content-Length", "0"); self.end_headers()
    def log_message(self, *a): pass
http.server.ThreadingHTTPServer(("127.0.0.1", port), H).serve_forever()
PY
receiver_pid=$!

"${compose[@]}" up -d --build --wait
cargo build --quiet --bin binflux
mysql_exec() { "${compose[@]}" exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -h127.0.0.1 -ubinflux shop -N -B' <<<"$1"; }
mysql_exec 'CREATE TABLE h_rows (id INT PRIMARY KEY, note VARCHAR(20));'

RUST_LOG='info,mysql_binlog_connector_rust=error' target/debug/binflux run --config "$config" --sink http 2>"$tmpdir/binflux.log" &
binflux_pid=$!
for _ in $(seq 1 60); do
  [[ -s "$checkpoint" ]] && grep -q 'connected to MySQL binlog stream' "$tmpdir/binflux.log" && break
  kill -0 "$binflux_pid" 2>/dev/null || { cat "$tmpdir/binflux.log" >&2; exit 1; }
  sleep 1
done
before=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["binlog_position"])' "$checkpoint")
for t in 1 2 3; do mysql_exec "START TRANSACTION; INSERT INTO h_rows VALUES ($t, 'a'), ($((t+100)), 'b'); COMMIT;"; done
for _ in $(seq 1 60); do
  [[ -s "$received" ]] && (( $(python3 -c 'import json,sys; print(len({json.loads(l)["after"]["id"] for l in open(sys.argv[1]) if l.strip()}))' "$received") >= 6 )) && break
  sleep 1
done
sleep 2
kill -INT "$binflux_pid"; wait "$binflux_pid"; binflux_pid=""
after=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["binlog_position"])' "$checkpoint")

python3 - "$received" "$tmpdir/requests.log" "$tmpdir/binflux.log" "$before" "$after" <<'PY'
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1]) if l.strip()]
ids = sorted({r["after"]["id"] for r in rows})
assert ids == [1, 2, 3, 101, 102, 103], ids
requests = open(sys.argv[2]).read().split("\n")
assert sum(" 503 " in r for r in requests) == 2, requests
log = open(sys.argv[3]).read()
assert log.count("restarting from the last acknowledged checkpoint") >= 2, "expected two retries"
assert int(sys.argv[5]) > int(sys.argv[4]), "checkpoint did not advance"
print(f"ok: 2 rejected requests retried from the checkpoint, all 6 rows delivered ({len(rows)} incl. replays)")
PY
success=1
echo "HTTP sink coverage passed (NDJSON POST, auth header, non-2xx failure, retry from checkpoint, no loss)"
