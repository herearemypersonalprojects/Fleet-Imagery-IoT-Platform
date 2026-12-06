#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
INGESTION_PORT="${E2E_INGESTION_PORT:-18081}"
VISION_PORT="${E2E_VISION_PORT:-18082}"
STARTUP_TIMEOUT="${E2E_STARTUP_TIMEOUT:-120}"
RESULT_TIMEOUT="${E2E_RESULT_TIMEOUT:-60}"
KEEP_RUNNING=false
SKIP_BUILD=false

usage() {
  cat <<'EOF'
Usage: ./scripts/test-e2e.sh [--skip-build] [--keep-running] [--help]

Start Kafka, initialize topics, build/start both services, POST an image capture,
and verify its captured and analyzed Kafka events using the simulated engine.

Requires: Java 25+, Maven, Docker with Compose, curl, jq, and Bash.
Options:
  --skip-build    Use existing executable service JARs.
  --keep-running Leave the services and Kafka running after a successful test.

Environment:
  E2E_INGESTION_PORT   Ingestion HTTP port (default: 18081).
  E2E_VISION_PORT      Vision HTTP port (default: 18082).
  E2E_STARTUP_TIMEOUT  Kafka/service startup timeout in seconds (default: 120).
  E2E_RESULT_TIMEOUT   Kafka result timeout in seconds (default: 60).

Logs, request, response, and verified events are saved under target/e2e/.
Normally, only processes started by this run are stopped; Kafka data is retained.
EOF
}

for arg in "$@"; do
  case "$arg" in
    --skip-build) SKIP_BUILD=true ;;
    --keep-running) KEEP_RUNNING=true ;;
    --help|-h) usage; exit 0 ;;
    *) printf 'Unknown option: %s\n' "$arg" >&2; usage >&2; exit 2 ;;
  esac
done

fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
log() { printf '[e2e] %s\n' "$*"; }

for dependency in java docker curl jq; do
  command -v "$dependency" >/dev/null || fail "Required command not found: $dependency"
done
if [[ "$SKIP_BUILD" == false ]]; then
  command -v mvn >/dev/null || fail "Required command not found: mvn"
fi
for value in "$INGESTION_PORT" "$VISION_PORT" "$STARTUP_TIMEOUT" "$RESULT_TIMEOUT"; do
  [[ "$value" =~ ^[1-9][0-9]{0,4}$ ]] || fail "Ports/timeouts must be positive integers without leading zeroes."
done
(( INGESTION_PORT <= 65535 && VISION_PORT <= 65535 )) || fail "Ports must be at most 65535."
[[ "$INGESTION_PORT" != "$VISION_PORT" ]] || fail "Service ports must differ."
for port in "$INGESTION_PORT" "$VISION_PORT"; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
    fail "Port $port is already in use. Set E2E_INGESTION_PORT and E2E_VISION_PORT to free ports."
  fi
done
docker compose version >/dev/null || fail "Docker Compose is required."
docker info >/dev/null 2>&1 || fail "Docker daemon is unavailable. Start Docker and retry."

RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)-$$"
RUN_DIR="$ROOT_DIR/target/e2e/$RUN_ID"
VISION_GROUP="fleet-e2e-vision-$RUN_ID"
OBSERVER_GROUP="fleet-e2e-observer-$RUN_ID"
CONSUMER_PID_FILE="/tmp/fleet-e2e-$RUN_ID.pid"
VEHICLE_ID="E2E-$RUN_ID"
CAMERA_ID="CAM-E2E"
COMPOSE=(docker compose -f "$ROOT_DIR/docker-compose.yml")
SERVICE_PIDS=()
OBSERVER_PID=""
STARTED_KAFKA=false
GROUPS_CREATED=false
mkdir -p "$RUN_DIR"

kafka() { docker exec fleet-kafka "/opt/kafka/bin/$1" --bootstrap-server kafka:29092 "${@:2}"; }

cleanup() {
  local status=$?
  trap - EXIT INT TERM
  set +e
  # Kill the JVM inside the container too; killing only docker exec leaves it alive.
  docker exec fleet-kafka sh -c \
    'if [ -f "$1" ]; then kill "$(cat "$1")" 2>/dev/null; rm -f "$1"; fi' \
    sh "$CONSUMER_PID_FILE" >/dev/null 2>&1
  if [[ -n "$OBSERVER_PID" ]]; then
    kill "$OBSERVER_PID" 2>/dev/null
    wait "$OBSERVER_PID" 2>/dev/null
  fi
  if [[ "$KEEP_RUNNING" == true && "$status" == 0 ]]; then
    log "Services left running. PIDs: $RUN_DIR/services.pids"
    log "Stop them with: kill $(tr '\n' ' ' < "$RUN_DIR/services.pids")"
  else
    if [[ ${#SERVICE_PIDS[@]} -gt 0 ]]; then
      kill "${SERVICE_PIDS[@]}" 2>/dev/null
      local deadline=$((SECONDS + 15))
      for pid in "${SERVICE_PIDS[@]}"; do
        while kill -0 "$pid" 2>/dev/null && (( SECONDS < deadline )); do sleep 1; done
        if kill -0 "$pid" 2>/dev/null; then kill -KILL "$pid" 2>/dev/null; fi
        wait "$pid" 2>/dev/null
      done
    fi
    if [[ "$GROUPS_CREATED" == true ]]; then
      kafka kafka-consumer-groups.sh --delete --group "$VISION_GROUP" --group "$OBSERVER_GROUP" \
        >>"$RUN_DIR/cleanup.log" 2>&1
    fi
    if [[ "$STARTED_KAFKA" == true ]]; then
      "${COMPOSE[@]}" stop kafka >>"$RUN_DIR/cleanup.log" 2>&1
    fi
  fi
  if (( status != 0 )); then
    for file in "$RUN_DIR"/*.log; do
      printf '\n--- %s ---\n' "$(basename "$file")" >&2
      tail -n 25 "$file" >&2
    done
  fi
  log "Artifacts: $RUN_DIR"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

log "Starting Kafka and waiting for broker health..."
if [[ "$(docker inspect --format '{{.State.Running}}' fleet-kafka 2>/dev/null || true)" != true ]]; then
  STARTED_KAFKA=true
fi
"${COMPOSE[@]}" up -d --wait --wait-timeout "$STARTUP_TIMEOUT" kafka >"$RUN_DIR/kafka.log" 2>&1
bash "$ROOT_DIR/scripts/init-kafka-topics.sh" >"$RUN_DIR/topics.log" 2>&1

if [[ "$SKIP_BUILD" == false ]]; then
  log "Building executable service JARs..."
  mvn -B -ntp -f "$ROOT_DIR/pom.xml" -DskipTests package >"$RUN_DIR/build.log" 2>&1
fi

# Seed offsets before publishing so retained messages cannot affect this run and
# consumer assignment timing cannot skip the new capture or its analysis.
GROUPS_CREATED=true
kafka kafka-consumer-groups.sh --group "$VISION_GROUP" --topic fleet.images.captured \
  --reset-offsets --to-latest --execute >"$RUN_DIR/offsets.log" 2>&1
kafka kafka-consumer-groups.sh --group "$OBSERVER_GROUP" \
  --topic fleet.images.captured --topic fleet.images.analyzed \
  --reset-offsets --to-latest --execute >>"$RUN_DIR/offsets.log" 2>&1

start_service() {
  local service=$1 port=$2
  shift 2
  local jars=("$ROOT_DIR/$service/target/$service-"*.jar)
  [[ ${#jars[@]} == 1 && -f "${jars[0]}" ]] || fail "Expected one executable JAR for $service; run mvn clean package."
  log "Starting $service on port $port..."
  nohup java -jar "${jars[0]}" --server.address=127.0.0.1 --server.port="$port" \
    --spring.kafka.bootstrap-servers=localhost:9092 \
    --spring.lifecycle.timeout-per-shutdown-phase=5s "$@" \
    >"$RUN_DIR/$service.log" 2>&1 &
  SERVICE_PIDS+=("$!")
  printf '%s\n' "$!" >>"$RUN_DIR/services.pids"
}

start_service fleet-ingestion-service "$INGESTION_PORT"
start_service vision-processing-service "$VISION_PORT" \
  --fleet.vision.engine=simulated --spring.kafka.consumer.group-id="$VISION_GROUP"

wait_for_health() {
  local name=$1 port=$2 pid=$3 deadline=$((SECONDS + STARTUP_TIMEOUT))
  until curl --fail --silent --max-time 2 "http://127.0.0.1:$port/actuator/health" \
      | jq -e '.status == "UP"' >/dev/null 2>&1; do
    kill -0 "$pid" 2>/dev/null || fail "$name exited during startup."
    (( SECONDS < deadline )) || fail "Timed out waiting for $name health."
    sleep 1
  done
  log "$name is healthy."
}
wait_for_health fleet-ingestion-service "$INGESTION_PORT" "${SERVICE_PIDS[0]}"
wait_for_health vision-processing-service "$VISION_PORT" "${SERVICE_PIDS[1]}"

# Print the Kafka key and value as TSV, and preserve the raw stream for diagnostics.
docker exec fleet-kafka sh -c 'echo $$ > "$1"; shift; exec "$@"' sh "$CONSUMER_PID_FILE" \
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 \
  --include 'fleet\.images\.(captured|analyzed)' --group "$OBSERVER_GROUP" \
  --consumer-property enable.auto.commit=false --timeout-ms "$((RESULT_TIMEOUT * 1000))" \
  --property print.key=true --property print.value=true \
  >"$RUN_DIR/events.tsv" 2>"$RUN_DIR/consumer.log" &
OBSERVER_PID=$!

CAPTURED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
jq -n --arg vehicle "$VEHICLE_ID" --arg camera "$CAMERA_ID" --arg captured "$CAPTURED_AT" \
  '{vehicleId: $vehicle, cameraId: $camera, imageUrl: "https://example.com/image.jpg",
    latitude: 48.8566, longitude: 2.3522, capturedAt: $captured}' >"$RUN_DIR/request.json"
log "Submitting image capture for $VEHICLE_ID..."
HTTP_STATUS=$(curl --silent --show-error --connect-timeout 5 --max-time 35 \
  -o "$RUN_DIR/response.json" -w '%{http_code}' \
  -H 'Content-Type: application/json' --data-binary "@$RUN_DIR/request.json" \
  "http://127.0.0.1:$INGESTION_PORT/api/v1/images")
[[ "$HTTP_STATUS" == 202 ]] || fail "Expected HTTP 202, received $HTTP_STATUS: $(cat "$RUN_DIR/response.json")"
jq -e '.status == "ACCEPTED" and (.eventId | type == "string" and length > 0)
  and (.correlationId | type == "string" and length > 0)' "$RUN_DIR/response.json" >/dev/null \
  || fail "Invalid capture response."
EVENT_ID=$(jq -r '.eventId' "$RUN_DIR/response.json")
CORRELATION_ID=$(jq -r '.correlationId' "$RUN_DIR/response.json")

log "HTTP 202 received; waiting for matching captured and analyzed Kafka events..."
deadline=$((SECONDS + RESULT_TIMEOUT))
while true; do
  # Ignore incomplete lines while the console consumer is still writing.
  while IFS=$'\t' read -r key value; do
    [[ "$key" == "$VEHICLE_ID" ]] || continue
    if jq -e --arg id "$EVENT_ID" '.eventId == $id and has("imageUrl")' <<<"$value" >/dev/null 2>&1; then
      printf '%s\n' "$value" >"$RUN_DIR/captured.json"
    elif jq -e --arg id "$EVENT_ID" '.sourceEventId == $id' <<<"$value" >/dev/null 2>&1; then
      printf '%s\n' "$value" >"$RUN_DIR/analyzed.json"
    fi
  done <"$RUN_DIR/events.tsv"
  if [[ -s "$RUN_DIR/captured.json" && -s "$RUN_DIR/analyzed.json" ]]; then break; fi
  kill -0 "$OBSERVER_PID" 2>/dev/null || fail "Kafka observer exited before receiving both events."
  for pid in "${SERVICE_PIDS[@]}"; do
    kill -0 "$pid" 2>/dev/null || fail "A service exited while awaiting Kafka results."
  done
  (( SECONDS < deadline )) || fail "Timed out waiting for Kafka results for event $EVENT_ID."
  sleep 1
done

jq -e --slurpfile request "$RUN_DIR/request.json" \
  --arg id "$EVENT_ID" --arg correlation "$CORRELATION_ID" \
  '.eventId == $id and .correlationId == $correlation and .schemaVersion == 1
   and .vehicleId == $request[0].vehicleId and .cameraId == $request[0].cameraId
   and .imageUrl == $request[0].imageUrl and .latitude == $request[0].latitude
   and .longitude == $request[0].longitude and .capturedAt == $request[0].capturedAt' \
  "$RUN_DIR/captured.json" >/dev/null || fail "Captured Kafka event differs from the submitted request."

jq -e --slurpfile captured "$RUN_DIR/captured.json" \
  '.sourceEventId == $captured[0].eventId and .correlationId == $captured[0].correlationId
   and (.eventId | type == "string" and length > 0) and .eventId != .sourceEventId
   and .schemaVersion == 1 and .vehicleId == $captured[0].vehicleId
   and .cameraId == $captured[0].cameraId and .capturedAt == $captured[0].capturedAt
   and (.analyzedAt | sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601)
       >= (.capturedAt | fromdateiso8601)
   and .modelVersion == "simulated-model-v1"
   and (.detectedObjects | sort_by(.label)) == ([
     {label: "vehicle", confidence: 0.98, xMin: 0.10, yMin: 0.30, xMax: 0.45, yMax: 0.85},
     {label: "pedestrian", confidence: 0.94, xMin: 0.60, yMin: 0.25, xMax: 0.75, yMax: 0.90},
     {label: "traffic_sign", confidence: 0.91, xMin: 0.80, yMin: 0.10, xMax: 0.90, yMax: 0.30}
   ] | sort_by(.label))' "$RUN_DIR/analyzed.json" >/dev/null \
  || fail "Analyzed Kafka event does not match the simulated result."

log "PASS: REST -> fleet.images.captured -> vision -> fleet.images.analyzed"
jq '{sourceEventId, correlationId, modelVersion, detectedObjects}' "$RUN_DIR/analyzed.json"
