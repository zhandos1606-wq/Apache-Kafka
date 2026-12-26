#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

mode=${1:-local}
bash scripts/check-prerequisites.sh "$mode"
export RUN_ID=${RUN_ID:-$(date -u +%s)-$$}
case "$mode" in
  local)
    compose=(docker compose -f docker-compose.yml -f compose.local.yml)
    export CERTS_DIR=./.runtime/local
    export CLIENT_ENV=config/client-local.env REGISTRY_ENV=config/registry-local.env
    export BOOTSTRAP_SERVERS=kafka-1:9092,kafka-2:9092,kafka-3:9092
    mkdir -p "$CERTS_DIR"
    : > "$CERTS_DIR/client.properties"
    "${compose[@]}" up -d kafka-1 kafka-2 kafka-3
    ;;
  cloud)
    compose=(docker compose -f docker-compose.yml)
    export CERTS_DIR=./.runtime
    export CLIENT_ENV=.runtime/client.env REGISTRY_ENV=.runtime/registry.env
    : "${BOOTSTRAP_SERVERS:?Set the three cloud broker addresses}"
    ;;
  *) echo 'Use local or cloud' >&2; exit 2 ;;
esac

out="evidence/$mode"
mkdir -p "$out"
rm -f "$out/result.txt"
printf 'Environment: %s\nRun ID: %s\nCommit: %s\n' "$mode" "$RUN_ID" "$(git rev-parse HEAD 2>/dev/null || echo not-versioned)" > "$out/run.txt"
collect_logs() {
  "${compose[@]}" logs --no-color > "$out/docker.log" 2>&1 || true
  "${compose[@]}" ps -a > "$out/services.txt" 2>&1 || true
}
trap collect_logs EXIT
cli() {
  local tool=$1
  shift
  timeout 90s "${compose[@]}" run --rm --no-deps -T --entrypoint "/opt/kafka/bin/$tool.sh" cli \
    --bootstrap-server "$BOOTSTRAP_SERVERS" "$@"
}
auth=(--command-config /certs/client.properties)

for _ in $(seq 1 45); do
  if cli kafka-broker-api-versions "${auth[@]}" > "$out/brokers.txt" 2>&1 &&
     [ "$(grep -c ' -> (' "$out/brokers.txt")" -eq 3 ]; then break; fi
  sleep 4
done
[ "$(grep -c ' -> (' "$out/brokers.txt")" -eq 3 ] || { cat "$out/brokers.txt"; exit 1; }

if [[ "$mode" == local ]]; then
  cli kafka-topics "${auth[@]}" --create --if-not-exists --topic orders --partitions 3 \
    --replication-factor 3 --config cleanup.policy=delete --config retention.ms=86400000 \
    --config segment.bytes=134217728 --config min.insync.replicas=2
  cli kafka-topics "${auth[@]}" --create --if-not-exists --topic orders-schemas --partitions 1 \
    --replication-factor 3 --config cleanup.policy=compact --config min.insync.replicas=2
  cli kafka-metadata-quorum "${auth[@]}" describe --status | tee "$out/quorum.txt"
fi
"${compose[@]}" up -d schema-registry namenode datanode
"${compose[@]}" build app

# Check Schema Registry over the Docker network. This also works with Docker VMM,
# where localhost:8081 inside WSL is not the Windows-published host port.
"${compose[@]}" run --rm -T app python -c '
import requests, time
url = "http://schema-registry:8081/subjects"
for attempt in range(60):
    try:
        response = requests.get(url, timeout=5)
        response.raise_for_status()
        print("Schema Registry is ready:", response.text)
        break
    except requests.RequestException:
        if attempt == 59:
            raise
        time.sleep(2)
'
for _ in $(seq 1 45); do
  if "${compose[@]}" exec -T namenode hdfs dfsadmin -report > "$out/hdfs-report.txt" 2>&1 &&
     grep -q 'Live datanodes (1)' "$out/hdfs-report.txt"; then break; fi
  sleep 3
done
grep -q 'Live datanodes (1)' "$out/hdfs-report.txt" || { cat "$out/hdfs-report.txt"; exit 1; }
timeout 180s "${compose[@]}" exec -T namenode hdfs dfsadmin -safemode wait

"${compose[@]}" run --rm -T app python app/register.py | tee "$out/register.txt"
registry_api() {
  local path=$1
  "${compose[@]}" run --rm -T app python -c \
    'import requests,sys; r=requests.get("http://schema-registry:8081"+sys.argv[1], timeout=15); r.raise_for_status(); print(r.text)' \
    "$path"
}
registry_api /subjects | tee "$out/subjects.json"
registry_api /subjects/orders-value/versions | tee "$out/versions.json"
cli kafka-topics "${auth[@]}" --describe --topic orders | tee "$out/topic-describe.txt"

# Capture each log end before producing, so the test can be repeated on the same topic.
cli kafka-get-offsets "${auth[@]}" --topic orders --time -1 | sort -t: -k2,2n > "$out/start-offsets.txt"
start=$(awk -F: '$1 == "orders" && $2 == NR-1 && $3 ~ /^[0-9]+$/ {print $3}' "$out/start-offsets.txt" | paste -sd, -)
[[ "$start" =~ ^[0-9]+,[0-9]+,[0-9]+$ ]] || { cat "$out/start-offsets.txt"; exit 1; }
export START_OFFSETS="$start"
"${compose[@]}" run --rm -T app python app/producer.py | tee "$out/producer.txt"
"${compose[@]}" run --rm -T app python app/consumer.py | tee "$out/consumer.txt"

IFS=, read -r -a offsets <<< "$start"
for part in 0 1 2; do
  cli kafka-console-consumer --consumer.config /certs/client.properties \
    --topic orders --partition "$part" --offset "${offsets[$part]}" --max-messages 2 --timeout-ms 60000
done | tee "$out/console-consumer.txt"

"${compose[@]}" run --rm -T app python app/hdfs_sink.py | tee "$out/hdfs-sink.txt"
"${compose[@]}" exec -T namenode hdfs dfs -cat '/events/orders/*/*.json' | tee "$out/hdfs-data.jsonl"
"${compose[@]}" exec -T namenode hdfs dfs -ls -R /events/orders | tee "$out/hdfs-files.txt"
"${compose[@]}" exec -T namenode hdfs fsck /events/orders | tee "$out/hdfs-fsck.txt"
"${compose[@]}" ps > "$out/services.txt"
python3 scripts/check-results.py "$out" "$RUN_ID"

printf "\nVerification passed. Results: %s/result.txt\n" "$out"
