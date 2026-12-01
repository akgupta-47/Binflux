#!/usr/bin/env bash
# Table and column filters against a real MySQL binlog (stdout sink).
set -euo pipefail
cd "$(dirname "$0")/.."

password="${BINFLUX_MYSQL_PASSWORD:-binflux-test-only}"
project="binflux-filters-$$"
free_port() { python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])'; }
port=$(free_port); metrics_port=$(free_port)
export BINFLUX_MYSQL_PASSWORD="$password" BINFLUX_MYSQL_PORT="$port"
compose=(docker compose -p "$project" -f docker-compose.yml)
tmpdir="$(mktemp -d /tmp/binflux-filters.XXXXXX)"
config="$tmpdir/binflux.yaml"; checkpoint="$tmpdir/checkpoint.json"; output="$tmpdir/out.jsonl"
binflux_pid=""; success=0
cleanup() {
  if [[ -n "$binflux_pid" ]]; then kill -INT "$binflux_pid" 2>/dev/null || true; wait "$binflux_pid" 2>/dev/null || true; fi
  "${compose[@]}" down --volumes --remove-orphans >/dev/null 2>&1 || true
  if [[ "$success" == 1 ]]; then rm -rf "$tmpdir"; else echo "Filter test artifacts preserved at $tmpdir" >&2; fi
}
trap cleanup EXIT

sed \
  -e "s/^  port: 3306$/  port: $port/" \
  -e "s#listen_address: 127.0.0.1:9090#listen_address: 127.0.0.1:$metrics_port#" \
  -e "s#tls_ca_cert: ./tests/certs/ca.pem#tls_ca_cert: $PWD/tests/certs/ca.pem#" \
  -e "s#path: ./data/checkpoint.json#path: $checkpoint#" \
  binflux.example.yaml > "$config"
python3 - "$config" <<'PY'
import sys
p = sys.argv[1]; s = open(p).read()
anchor = "  include_databases:\n    - shop\n"
assert anchor in s, "example config layout changed"
s = s.replace(anchor, anchor + """  include_tables: ["shop.f_*"]
  exclude_tables: ["shop.*_tmp"]
  exclude_columns: ["shop.f_users.*secret*", "shop.f_users.id"]
""")
open(p, "w").write(s)
PY

"${compose[@]}" up -d --build --wait
cargo build --quiet --bin binflux
mysql_exec() { "${compose[@]}" exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -h127.0.0.1 -ubinflux shop -N -B' <<<"$1"; }

mysql_exec 'CREATE TABLE f_keep (id INT PRIMARY KEY, note VARCHAR(20));
            CREATE TABLE f_tmp (id INT PRIMARY KEY, note VARCHAR(20));
            CREATE TABLE other (id INT PRIMARY KEY, note VARCHAR(20));
            CREATE TABLE f_users (id INT PRIMARY KEY, email VARCHAR(40), api_secret VARCHAR(40), note VARCHAR(20));'

RUST_LOG='info,mysql_binlog_connector_rust=error' target/debug/binflux run --config "$config" --sink stdout >"$output" 2>"$tmpdir/binflux.log" &
binflux_pid=$!
for _ in $(seq 1 60); do
  [[ -s "$checkpoint" ]] && grep -q 'connected to MySQL binlog stream' "$tmpdir/binflux.log" && break
  kill -0 "$binflux_pid" 2>/dev/null || { cat "$tmpdir/binflux.log" >&2; exit 1; }
  sleep 1
done

mysql_exec 'START TRANSACTION; INSERT INTO f_tmp VALUES (1, "excluded"); INSERT INTO other VALUES (1, "not-included"); COMMIT;'
mysql_exec 'START TRANSACTION; INSERT INTO f_keep VALUES (1, "kept"); INSERT INTO f_tmp VALUES (2, "excluded"); COMMIT;'
mysql_exec 'INSERT INTO f_users VALUES (7, "a@example.test", "s3cr3t", "v1");'
mysql_exec 'UPDATE f_users SET api_secret = "rotated", note = "v2" WHERE id = 7;'
for _ in $(seq 1 30); do (( $(wc -l < "$output") >= 3 )) && break; sleep 1; done
sleep 2
kill -INT "$binflux_pid"; wait "$binflux_pid"; binflux_pid=""

python3 - "$output" "$tmpdir/binflux.log" <<'PY'
import json, sys
events = [json.loads(l) for l in open(sys.argv[1]) if l.strip()]
tables = [e["source"]["table"] for e in events]
assert tables == ["f_keep", "f_users", "f_users"], tables
users = [e for e in events if e["source"]["table"] == "f_users"]
for e in users:
    for image in (e["before"], e["after"]):
        if image is not None:
            assert "api_secret" not in image, image
            assert image.get("id") == 7, "primary key must be kept"
    names = [c["name"] for c in e["schema"]]
    assert "api_secret" not in names and "id" in names, names
assert users[0]["after"] == {"id": 7, "email": "a@example.test", "note": "v1"}, users[0]["after"]
assert users[1]["before"]["note"] == "v1" and users[1]["after"]["note"] == "v2"
log = open(sys.argv[2]).read()
assert "matches primary-key columns; they are kept" in log, "primary-key exclusion warning missing"
print("ok: excluded and non-included tables dropped, api_secret removed, primary key kept")
PY
success=1
echo "Filter coverage passed (include_tables, exclude_tables, exclude_columns, primary-key protection)"
