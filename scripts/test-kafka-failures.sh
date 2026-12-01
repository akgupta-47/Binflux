#!/usr/bin/env bash
# Kafka delivery failure coverage against a real broker (Redpanda):
#   1. hash-partitioned delivery across several partitions advances the checkpoint
#   2. a transaction split across topics where one produce fails: no checkpoint,
#      and a restart after the fix delivers every row (at-least-once)
#   3. broker outage mid-stream: fail-stop without checkpointing, then no loss
#   4. same outage with pipeline.delivery_retries: binflux keeps restarting from the
#      checkpoint on its own and delivers everything once the broker is back
set -euo pipefail
cd "$(dirname "$0")/.."

password="${BINFLUX_MYSQL_PASSWORD:-binflux-test-only}"
project="binflux-kafka-$$"
free_port() { python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])'; }
port=$(free_port); kafka_port=$(free_port); metrics_port=$(free_port)
export BINFLUX_MYSQL_PASSWORD="$password" BINFLUX_MYSQL_PORT="$port" BINFLUX_KAFKA_PORT="$kafka_port"
compose=(docker compose -p "$project" -f docker-compose.yml --profile kafka)
tmpdir="$(mktemp -d /tmp/binflux-kafka.XXXXXX)"
config="$tmpdir/binflux.yaml"
checkpoint="$tmpdir/checkpoint.json"
binflux_pid=""
success=0

cleanup() {
  if [[ -n "$binflux_pid" ]]; then kill -INT "$binflux_pid" 2>/dev/null || true; wait "$binflux_pid" 2>/dev/null || true; fi
  "${compose[@]}" down --volumes --remove-orphans >/dev/null 2>&1 || true
  if [[ "$success" == 1 ]]; then rm -rf "$tmpdir"; else echo "Kafka failure test artifacts preserved at $tmpdir" >&2; fi
}
trap cleanup EXIT

write_config() { # TOPIC_TEMPLATE PARTITION_BY [DELIVERY_RETRIES]
  sed \
    -e "s/^  port: 3306$/  port: $port/" \
    -e "s#listen_address: 127.0.0.1:9090#listen_address: 127.0.0.1:$metrics_port#" \
    -e "s#tls_ca_cert: ./tests/certs/ca.pem#tls_ca_cert: $PWD/tests/certs/ca.pem#" \
    -e "s#path: ./data/checkpoint.json#path: $checkpoint#" \
    -e "s#bootstrap_servers: 127.0.0.1:19092#bootstrap_servers: 127.0.0.1:$kafka_port#" \
    -e "s#^  topic: binflux.cdc#  topic: $1#" \
    -e "s#^  partition_by: fixed#  partition_by: $2#" \
    -e "s#^  message_timeout_ms: 30000#  message_timeout_ms: 5000#" \
    -e "s#^  delivery_retries: 0#  delivery_retries: ${3:-0}#" \
    -e "s#^  delivery_retry_initial_delay_ms: 1000#  delivery_retry_initial_delay_ms: 500#" \
    -e "s#^  delivery_retry_max_delay_ms: 30000#  delivery_retry_max_delay_ms: 2000#" \
    binflux.example.yaml > "$config"
  grep -q "^  delivery_retries: ${3:-0}$" "$config" || { echo "config template lacks pipeline.delivery_retries" >&2; exit 1; }
}

"${compose[@]}" up -d --build --wait
cargo build --quiet --bin binflux

mysql_exec() { "${compose[@]}" exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -h127.0.0.1 -ubinflux shop -N -B' <<<"$1"; }
rpk() { "${compose[@]}" exec -T redpanda rpk "$@"; }
checkpoint_position() { python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["binlog_position"])' "$checkpoint"; }
# Distinct event IDs and row ids in a topic (reads everything currently stored).
topic_rows() { # TOPIC -> prints "<distinct event ids> <distinct row ids>"
  local hw
  hw=$(rpk topic describe "$1" -p 2>/dev/null | awk 'NR>1 {s+=$NF} END {print s+0}')
  if [[ "$hw" -eq 0 ]]; then echo "0 0"; return; fi
  rpk topic consume "$1" -o start -n "$hw" -f '%v\n' 2>/dev/null | python3 -c '
import json, sys
ids, rows = set(), set()
for line in sys.stdin:
    if line.strip():
        e = json.loads(line); ids.add(e["event_id"]); rows.add((e["source"]["table"], (e["after"] or e["before"])["id"]))
print(len(ids), len(rows))'
}
wait_for_rows() { # TOPIC EXPECTED_ROWS
  local got
  for _ in $(seq 1 60); do
    got=$(topic_rows "$1" | awk '{print $2}')
    if (( got >= $2 )); then return 0; fi
    sleep 1
  done
  echo "Timed out waiting for $2 rows in $1 (got $got)" >&2; return 1
}
start_binflux() { # LOG
  : >"$1"
  RUST_LOG='info,mysql_binlog_connector_rust=error' target/debug/binflux run --config "$config" --sink kafka >/dev/null 2>"$1" &
  binflux_pid=$!
  for _ in $(seq 1 60); do
    if [[ -s "$checkpoint" ]] && grep -q 'connected to MySQL binlog stream' "$1"; then return 0; fi
    if ! kill -0 "$binflux_pid" 2>/dev/null; then cat "$1" >&2; return 1; fi
    sleep 1
  done
  echo "Binflux did not connect" >&2; cat "$1" >&2; return 1
}
stop_binflux() { kill -INT "$binflux_pid"; wait "$binflux_pid"; binflux_pid=""; }
http_status() { curl -s -o /dev/null -w '%{http_code}' "127.0.0.1:$metrics_port$1"; }
wait_for_status() { # PATH CODE
  for _ in $(seq 1 30); do [[ "$(http_status "$1")" == "$2" ]] && return 0; sleep 1; done
  echo "$1 did not return $2 (last: $(http_status "$1"))" >&2; return 1
}
expect_binflux_failure() { # LOG PATTERN
  for _ in $(seq 1 60); do
    if ! kill -0 "$binflux_pid" 2>/dev/null; then
      if wait "$binflux_pid"; then echo "Binflux exited successfully; expected a delivery failure" >&2; return 1; fi
      binflux_pid=""
      grep -q "$2" "$1" || { echo "Binflux failed without the expected '$2'" >&2; cat "$1" >&2; return 1; }
      return 0
    fi
    sleep 1
  done
  echo "Binflux kept running; expected it to stop on delivery failure" >&2; return 1
}

mysql_exec 'CREATE TABLE kf_a (id INT PRIMARY KEY, note VARCHAR(40)); CREATE TABLE kf_b (id INT PRIMARY KEY, note VARCHAR(40));'
rpk topic create kf.all -p 6 >/dev/null
rpk topic create kf_kf_a -p 3 >/dev/null

# 1. Hash partitioning over 6 partitions: every row arrives and the checkpoint advances.
write_config kf.all primary_key
start_binflux "$tmpdir/1.log"
start_pos=$(checkpoint_position)
for t in $(seq 0 19); do
  values=$(python3 -c "print(','.join(f'({$t*10+i}, \"r\")' for i in range(10)))")
  mysql_exec "START TRANSACTION; INSERT INTO kf_a VALUES $values; COMMIT;"
done
wait_for_rows kf.all 200
[[ "$(http_status /health)" == 200 ]] || { echo "/health is not 200" >&2; exit 1; }
wait_for_status /ready 200
used=$(rpk topic describe kf.all -p | awk 'NR>1 && $NF>0' | wc -l)
(( used >= 2 )) || { echo "expected rows on several partitions, got $used" >&2; exit 1; }
sleep 2
stop_binflux
(( $(checkpoint_position) > start_pos )) || { echo "checkpoint did not advance" >&2; exit 1; }
echo "ok 1: 200 rows over $used partitions, checkpoint advanced, /health and /ready 200"

# 2. One transaction routed to two topics; kf_kf_b does not exist, so that produce fails.
write_config 'kf_%{table}' primary_key
start_binflux "$tmpdir/2.log"
before=$(checkpoint_position)
mysql_exec 'START TRANSACTION; INSERT INTO kf_a VALUES (1000, "split-a"); INSERT INTO kf_b VALUES (1000, "split-b"); COMMIT;'
expect_binflux_failure "$tmpdir/2.log" 'does not exist'
[[ "$(checkpoint_position)" == "$before" ]] || { echo "checkpoint advanced past a failed split transaction" >&2; exit 1; }
rpk topic create kf_kf_b -p 3 >/dev/null
start_binflux "$tmpdir/2b.log"
wait_for_rows kf_kf_b 1
wait_for_rows kf_kf_a 1
sleep 2
stop_binflux
(( $(checkpoint_position) > before )) || { echo "checkpoint did not advance after recovery" >&2; exit 1; }
echo "ok 2: partial cross-topic failure stopped without checkpointing; restart delivered both rows"

# 3. Broker outage mid-stream: fail-stop without checkpointing, no loss after recovery.
write_config kf.all primary_key
start_binflux "$tmpdir/3.log"
before=$(checkpoint_position)
"${compose[@]}" stop redpanda >/dev/null
mysql_exec 'START TRANSACTION; INSERT INTO kf_a VALUES (2000, "outage-1"), (2001, "outage-2"), (2002, "outage-3"); COMMIT;'
expect_binflux_failure "$tmpdir/3.log" 'transaction delivery failed'
[[ "$(checkpoint_position)" == "$before" ]] || { echo "checkpoint advanced while the broker was down" >&2; exit 1; }
"${compose[@]}" start redpanda >/dev/null
"${compose[@]}" up -d --wait redpanda >/dev/null
start_binflux "$tmpdir/3b.log"
wait_for_rows kf.all 203
sleep 2
stop_binflux
(( $(checkpoint_position) > before )) || { echo "checkpoint did not advance after broker recovery" >&2; exit 1; }
echo "ok 3: broker outage stopped without checkpointing; restart delivered all rows"

# 4. Same outage with delivery retries: binflux must keep running and catch up by itself.
write_config kf.all primary_key 50
start_binflux "$tmpdir/4.log"
before=$(checkpoint_position)
"${compose[@]}" stop redpanda >/dev/null
mysql_exec 'START TRANSACTION; INSERT INTO kf_a VALUES (3000, "retry-1"), (3001, "retry-2"); COMMIT;'
for _ in $(seq 1 30); do grep -q 'restarting from the last acknowledged checkpoint' "$tmpdir/4.log" && break; sleep 1; done
grep -q 'restarting from the last acknowledged checkpoint' "$tmpdir/4.log" || { echo "no delivery retry was logged" >&2; exit 1; }
wait_for_status /ready 503
[[ "$(http_status /health)" == 200 ]] || { echo "/health must stay 200 while retrying" >&2; exit 1; }
# Keep the broker down across several restarts (each reconnect attempt fails too).
sleep 15
kill -0 "$binflux_pid" || { echo "binflux exited despite delivery_retries" >&2; cat "$tmpdir/4.log" >&2; exit 1; }
early=$(curl -fsS "127.0.0.1:$metrics_port/metrics" | awk '/^binflux_sink_restarts_total/ {print $2}')
(( early >= 2 )) || { echo "expected repeated restarts while the broker is down, got $early" >&2; exit 1; }
[[ "$(checkpoint_position)" == "$before" ]] || { echo "checkpoint advanced while the broker was down" >&2; exit 1; }
"${compose[@]}" start redpanda >/dev/null
"${compose[@]}" up -d --wait redpanda >/dev/null
wait_for_rows kf.all 205
wait_for_status /ready 200
for _ in $(seq 1 30); do (( $(checkpoint_position) > before )) && break; sleep 1; done
(( $(checkpoint_position) > before )) || { echo "checkpoint did not advance after the retried delivery" >&2; exit 1; }
restarts=$(curl -fsS "127.0.0.1:$metrics_port/metrics" | awk '/^binflux_sink_restarts_total/ {print $2}')
(( restarts >= 2 )) || { echo "binflux_sink_restarts_total not incremented" >&2; exit 1; }
stop_binflux
echo "ok 4: with delivery_retries binflux restarted $restarts time(s) on its own and delivered every row; /ready was 503 during the outage and 200 after"

success=1
echo "Kafka failure coverage passed (multi-partition delivery, partial cross-topic failure, broker outage, delivery retries)"
