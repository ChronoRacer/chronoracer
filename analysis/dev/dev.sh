#!/usr/bin/env bash
set -euo pipefail
#KAFKA_LAN_ADVERTISED_HOST=ADRES_IP_KOMPUTERA
export ANALYSIS_LOCAL_ARTIFACTS=/mnt/c/Users/aleks/Desktop/local-artifacts
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

LOCAL_ARTIFACTS_DEFAULT="$ROOT/analysis/dev/local-artifacts"
if [[ ! -d "$LOCAL_ARTIFACTS_DEFAULT" && -d /mnt/c/Users/aleks/Desktop/local-artifacts ]]; then
  LOCAL_ARTIFACTS_DEFAULT=/mnt/c/Users/aleks/Desktop/local-artifacts
fi
ANALYSIS_LOCAL_ARTIFACTS="${ANALYSIS_LOCAL_ARTIFACTS:-$LOCAL_ARTIFACTS_DEFAULT}"
export ANALYSIS_LOCAL_ARTIFACTS
if [[ ! -s "$ANALYSIS_LOCAL_ARTIFACTS/analysis/sensor_config.json" ]] ||
   ! compgen -G "$ANALYSIS_LOCAL_ARTIFACTS/analysis/rules/*.json" >/dev/null; then
  echo "Local Analysis artifacts are missing under: $ANALYSIS_LOCAL_ARTIFACTS" >&2
  echo "Expected analysis/sensor_config.json and at least one file in analysis/rules/." >&2
  echo "Set ANALYSIS_LOCAL_ARTIFACTS to the directory containing the downloaded analysis/ tree." >&2
  exit 1
fi

GENERATOR_RATE="${GENERATOR_RATE:-100}"
GENERATOR_DURATION="${GENERATOR_DURATION:-3600}"
# Seconds to wait before starting the Kafka feed.
FEED_DELAY="${FEED_DELAY:-5}"
# 1 = leave containers running on exit (faster next start), 0 = docker compose down.
KEEP_CONTAINERS="${KEEP_CONTAINERS:-1}"

COMPOSE=(docker compose -p chronoracer-local --project-directory "$ROOT/core/dev-only/dev-docker/influx_db" \
  -f core/dev-only/dev-docker/kafka/docker-compose.yaml \
  -f core/dev-only/dev-docker/influx_db/docker-compose.yaml)

KAFKA_COMPOSE=(docker compose -p chronoracer-local --project-directory "$ROOT/core/dev-only/dev-docker/influx_db" \
  -f core/dev-only/dev-docker/kafka/docker-compose.yaml)

PIDS=()
ACTIVE_COMPOSE=()

CACHE_DIR="$ROOT/.cache"
PNPM_CACHE="$CACHE_DIR/pnpm"
TELEMETRY_CACHE="$CACHE_DIR/telemetry-build-hash"
PNPM_LOCK_CACHE="$CACHE_DIR/pnpm-lock-hash"

mkdir -p "$CACHE_DIR" "$PNPM_CACHE"

cleanup() {
  trap - EXIT INT TERM

  for pid in "${PIDS[@]}"; do
    kill "$pid" 2>/dev/null || true
  done

  for pid in "${PIDS[@]}"; do
    wait "$pid" 2>/dev/null || true
  done

  if [[ "$KEEP_CONTAINERS" != 1 ]] && ((${#ACTIVE_COMPOSE[@]})); then
    "${ACTIVE_COMPOSE[@]}" down
  fi
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

wait_for_port() {
  local port="$1" label="$2"

  for _ in $(seq 1 600); do
    if python3 -c 'import socket,sys; s=socket.socket(); s.settimeout(.3); r=s.connect_ex(("127.0.0.1", int(sys.argv[1]))); s.close(); sys.exit(r)' "$port"; then
      echo "$label is ready on port $port"
      return
    fi
    sleep 1
  done

  echo "Timed out waiting for $label on port $port" >&2
  return 1
}

wait_for_http() {
  local url="$1" label="$2"

  for _ in $(seq 1 600); do
    if curl --fail --silent --output /dev/null "$url"; then
      echo "$label is responding at $url"
      return
    fi
    sleep 1
  done

  echo "Timed out waiting for $label at $url" >&2
  return 1
}

# --------------------------------------------------
# Frontend dependency cache
# --------------------------------------------------

install_telemetry_dependencies() {
  cd "$ROOT/telemetry"

  pnpm config set store-dir "$PNPM_CACHE"

  local LOCK_HASH
  LOCK_HASH="$(
    sha256sum pnpm-lock.yaml package.json |
      sha256sum |
      awk '{print $1}'
  )"

  local NEED_INSTALL=false

  if [[ ! -d node_modules ]]; then
    NEED_INSTALL=true
  elif [[ ! -f "$PNPM_LOCK_CACHE" ]]; then
    NEED_INSTALL=true
  elif [[ "$(cat "$PNPM_LOCK_CACHE")" != "$LOCK_HASH" ]]; then
    NEED_INSTALL=true
  fi

  if [[ "$NEED_INSTALL" == true ]]; then
    echo "Installing Telemetry dependencies..."

    CI=true pnpm install --frozen-lockfile

    echo "$LOCK_HASH" > "$PNPM_LOCK_CACHE"
  else
    echo "Telemetry dependencies unchanged - skipping install"
  fi
}

# --------------------------------------------------
# Frontend build cache
# --------------------------------------------------

build_telemetry() {
  cd "$ROOT/telemetry"

  local LIST="$CACHE_DIR/telemetry-files"
  local HASH

  # Per-file hashes of sources only; dependencies and generated files are skipped.
  find . \
    \( -name node_modules -o -name .next -o -name dist -o -name .git \
       -o -name .turbo -o -name coverage -o -name .cache \) -prune -o \
    -type f ! -name '*.tsbuildinfo' ! -name next-env.d.ts \
    ! -name '*.log' ! -name .DS_Store -print0 |
    LC_ALL=C sort -z |
    xargs -0 -r sha256sum > "$LIST.new"

  HASH="$(sha256sum "$LIST.new" | awk '{print $1}')"

  if [[ -f "$TELEMETRY_CACHE" ]] &&
     [[ "$(cat "$TELEMETRY_CACHE")" == "$HASH" ]] &&
     [[ -f .next/BUILD_ID ]]; then
    echo "Telemetry frontend unchanged - skipping build"
    rm -f "$LIST.new"
    return
  fi

  if [[ -f "$LIST" ]]; then
    echo "Changed files since last build:"
    diff "$LIST" "$LIST.new" || true
  fi

  echo "Building Telemetry frontend..."

  pnpm build

  # Save hash only after successful build.
  echo "$HASH" > "$TELEMETRY_CACHE"
  mv "$LIST.new" "$LIST"

  echo "Telemetry build cached"
}

# --------------------------------------------------
# Docker startup
# --------------------------------------------------

echo "Starting local Kafka and InfluxDB containers..."

KAFKA_RUNNING=false
INFLUX_RUNNING=false

if docker inspect kafka >/dev/null 2>&1 &&
   [[ "$(docker inspect --format '{{.State.Running}}' kafka)" == true ]]; then
  KAFKA_RUNNING=true
  echo "Using already-running Kafka container kafka"
fi

if docker inspect influxdb3-core >/dev/null 2>&1 &&
   [[ "$(docker inspect --format '{{.State.Running}}' influxdb3-core)" == true ]]; then
  INFLUX_RUNNING=true
  echo "Using already-running InfluxDB container influxdb3-core"
fi

if [[ "$KAFKA_RUNNING" == false && "$INFLUX_RUNNING" == false ]]; then
  ACTIVE_COMPOSE=("${COMPOSE[@]}")
  "${ACTIVE_COMPOSE[@]}" up -d

elif [[ "$KAFKA_RUNNING" == false ]]; then
  ACTIVE_COMPOSE=("${KAFKA_COMPOSE[@]}")
  "${ACTIVE_COMPOSE[@]}" up -d

elif [[ "$INFLUX_RUNNING" == false ]]; then
  ACTIVE_COMPOSE=("${COMPOSE[@]}")
  "${ACTIVE_COMPOSE[@]}" up -d influxdb3 influxdb3-create-database
fi

# --------------------------------------------------
# Kafka initialization
# --------------------------------------------------

echo "Waiting for Kafka..."

KAFKA_READY=false

for _ in $(seq 1 90); do
  if docker exec kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:29092 --list >/dev/null 2>&1; then
    KAFKA_READY=true
    break
  fi
  sleep 1
done

if [[ "$KAFKA_READY" != true ]]; then
  echo "Kafka did not become ready" >&2
  exit 1
fi

docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic data --partitions 4 --replication-factor 1 >/dev/null
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic control --partitions 1 --replication-factor 1 >/dev/null
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic heartbeat --partitions 1 --replication-factor 1 >/dev/null
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic event --partitions 1 --replication-factor 1 >/dev/null
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic dlq --partitions 3 --replication-factor 1 >/dev/null

# --------------------------------------------------
# InfluxDB initialization
# --------------------------------------------------

if [[ "$INFLUX_RUNNING" == false ]]; then
  echo "Waiting for InfluxDB..."

  status=""

  for _ in $(seq 1 90); do
    status="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}starting{{end}}' influxdb3-core 2>/dev/null || true)"

    if [[ "$status" == healthy ]]; then
      break
    fi

    sleep 1
  done

  if [[ "$status" != healthy ]]; then
    echo "InfluxDB did not become healthy" >&2
    exit 1
  fi

  db_container="$("${COMPOSE[@]}" ps -aq influxdb3-create-database)"

  for _ in $(seq 1 30); do
    db_status="$(docker inspect --format '{{.State.Status}}' "$db_container" 2>/dev/null || true)"
    [[ "$db_status" == exited ]] && break
    sleep 1
  done

  db_exit="$(docker inspect --format '{{.State.ExitCode}}' "$db_container" 2>/dev/null || true)"

  if [[ "$db_exit" != 0 ]]; then
    echo "InfluxDB database initialization failed (exit=${db_exit:-unknown})" >&2
    exit 1
  fi
else
  echo "Reusing existing InfluxDB on port 8181"
fi

# Re-apply the Compose definition even when Kafka is already running. Compose
# recreates the broker only if its config changed, including the optional LAN listener.
"${KAFKA_COMPOSE[@]}" up -d kafka

# --------------------------------------------------
# Core - UNCHANGED
# --------------------------------------------------

echo "Starting Core..."

(cd core && CORE_CONFIG_PATH=default-config.yaml cargo run) &
PIDS+=("$!")

wait_for_port 9470 Core

# --------------------------------------------------
# Analysis
# --------------------------------------------------

echo "Starting Analysis stream, rules, and predictions..."

export CORE_TELEMETRY_URL=http://127.0.0.1:9470
export TELEMETRY_URL=http://127.0.0.1:3000
export ANALYSIS_INGEST_TOKEN=local-dev-analysis-token-000000000000

python3 -m analysis.data_stream.pathway_stream_pub &
PIDS+=("$!")

sleep 2

python3 -m analysis.rules.rules &
PIDS+=("$!")

python3 -m analysis.predictions.predictions &
PIDS+=("$!")

# --------------------------------------------------
# Telemetry frontend
# --------------------------------------------------

echo "Preparing Telemetry frontend..."

(
  cd telemetry

  install_telemetry_dependencies
  build_telemetry

  echo "Starting Telemetry frontend..."

  CORE_TELEMETRY_URL=http://127.0.0.1:9470 \
  TELEMETRY_AUTH_DISABLED=1 \
  PORT=3000 \
  ANALYSIS_INGEST_TOKEN="$ANALYSIS_INGEST_TOKEN" \
  KAFKA_PRIVATE_BOOTSTRAP=127.0.0.1:9092 \
  KAFKA_EVENT_TOPIC=event \
  pnpm start
) &

PIDS+=("$!")

# --------------------------------------------------
# Health checks
# --------------------------------------------------

wait_for_http http://127.0.0.1:3000/healthz Telemetry
wait_for_http http://127.0.0.1:3000/ Telemetry

echo "Open http://localhost:3000/"

# --------------------------------------------------
# Kafka feed
# --------------------------------------------------

echo "Telemetry is ready. Starting Kafka feed..."

echo "Starting the local Kafka feed on the  closed track..."

# python3 -m analysis.dev.closed_track_feed --fast --target local
# python3 -m analysis.dev.closed_track_feed --track monaco --target local --no-anomaly
python3 -m analysis.dev.closed_track_feed --pwrg24 --target local --no-anomaly
