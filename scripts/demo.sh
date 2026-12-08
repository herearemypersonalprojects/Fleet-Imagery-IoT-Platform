#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STATE_DIR="$ROOT_DIR/target/demo"
INGESTION_PORT="${DEMO_INGESTION_PORT:-8081}"
VISION_PORT="${DEMO_VISION_PORT:-8082}"
STARTUP_TIMEOUT="${DEMO_STARTUP_TIMEOUT:-300}"
RESULT_TIMEOUT="${DEMO_RESULT_TIMEOUT:-60}"
ACTION=start
REBUILD=false
VEHICLE_ID=""
KUBE=(kubectl --context=minikube --namespace=fleetvision)
NEW_FORWARDERS=()
OBSERVER_PID=""
OBSERVER_GROUP=""
REMOTE_PID_FILE=""
CAPTURE_DIR=""

usage() {
  cat <<'EOF'
Usage: ./scripts/demo.sh [start] [--rebuild]
       ./scripts/demo.sh send [VEHICLE-ID]
       ./scripts/demo.sh tour
       ./scripts/demo.sh status
       ./scripts/demo.sh stop

One-command interview demo on Minikube. Start Kafka and both applications,
open localhost:8081/8082, verify a sample capture, and leave the demo running.
Ready deployments are reused; a fresh installation builds and deploys everything.

  --rebuild  Run Maven verify, rebuild/load images, and redeploy before the demo.
  send       Submit another capture and display its matching analysis result.
  tour       Explain the architecture and list the classes/methods to open.
  status     Show workload health, local endpoints, and consumer lag.
  stop       Stop this launcher's local port-forwards, preserving cluster/data.

Requires Bash, kubectl, minikube, curl, jq, and a running Docker daemon.
First deployment / --rebuild also requires Java 25+, Maven, and Docker CLI.
Environment: DEMO_INGESTION_PORT=8081, DEMO_VISION_PORT=8082,
             DEMO_STARTUP_TIMEOUT=300, DEMO_RESULT_TIMEOUT=60 (seconds).
Logs and capture results: target/demo/
The vision engine returns synthetic detections; actual AI inference is planned.
EOF
}

if [[ $# -gt 0 ]]; then
  case "$1" in
    start|send|tour|status|stop) ACTION=$1; shift ;;
    --rebuild) ;;
    --help|-h) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
  esac
fi
if [[ "$ACTION" == start && ${1:-} == --rebuild ]]; then REBUILD=true; shift; fi
if [[ "$ACTION" == send && $# -gt 0 ]]; then VEHICLE_ID=$1; shift; fi
[[ $# == 0 ]] || { usage >&2; exit 2; }

if [[ "$ACTION" == tour ]]; then
  cat <<'EOF'
FleetVision interview walkthrough

Product flow: a fleet camera reports a capture; ingestion confirms publication;
Vision processes it asynchronously; downstream consumers receive detections.
The demo proves this event pipeline using synthetic detections, not AI inference.

                         Minikube / fleetvision
  Camera --HTTP POST--> Ingestion (2 pods) --vehicleId key--> Kafka
    :8081 /api/v1/images                     fleet.images.captured (3 partitions)
                                                       |
                                     vision-processing-group (2 pods)
                                                       |
                                 VisionEngine -> SimulatedVisionEngine
                                                       |
                                            fleet.images.analyzed

Code tour (paths relative to the repository root):

1. REST boundary: ImageCaptureController.capture(@Valid request)
   fleet-ingestion-service/src/main/java/fr/fleetvision/ingestion/controller/ImageCaptureController.java
   Follow ImageCaptureService.capture() to ImageEventProducer.publish(). The
   CompletableFuture completes after Kafka confirms publication, then returns 202.

2. Partitioning: ImageEventProducer.publish()
   fleet-ingestion-service/src/main/java/fr/fleetvision/ingestion/kafka/ImageEventProducer.java
   kafkaTemplate.send(topic, event.vehicleId(), event) uses the vehicle as key.

3. Contracts: ImageCapturedEvent, ImageAnalyzedEvent, DetectedObject
   fleet-common/src/main/java/fr/fleetvision/common/event/
   Explain schemaVersion, correlationId, sourceEventId, and normalized boxes.

4. Processing boundary: ImageEventConsumer.consume()
   vision-processing-service/src/main/java/fr/fleetvision/vision/kafka/ImageEventConsumer.java
   Waits for analyze(event).get(20, SECONDS). With ack-mode: record, successful
   processing and result publication precede the input offset commit.

5. Orchestration: ImageAnalysisService.analyze()
   vision-processing-service/src/main/java/fr/fleetvision/vision/service/ImageAnalysisService.java
   Preserves correlationId, links sourceEventId, and waits for result publication.

6. Strategy: VisionEngine.analyze()/modelVersion(), SimulatedVisionEngine
   vision-processing-service/src/main/java/fr/fleetvision/vision/service/
   A future inference adapter can implement this interface.

7. Operations: k8s/ingestion-deployment.yaml, k8s/vision-deployment.yaml,
   k8s/kafka-statefulset.yaml; vision-processing-service/src/main/resources/application.yml
   Show probes, replicas, resource limits, persistent storage, ack-mode, and acks.

Suggested order: product value -> architecture -> send -> IDs/detections -> code
-> status/lag -> optional scaling/self-healing. The README contains linked sources.

Limits to explain: simulated vision, one broker, possible duplicate processing,
fail-stop error handling; Cassandra, real AI, retry/DLT routing, and UI are planned.
EOF
  exit 0
fi

log() { printf '[demo] %s\n' "$*"; }
fail() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
require() { command -v "$1" >/dev/null || fail "Required command not found: $1"; }
kafka() { "${KUBE[@]}" exec kafka-0 -- "/opt/kafka/bin/$1" --bootstrap-server kafka:9092 "${@:2}"; }

# Only signal a PID when its command still identifies our Minikube forwarder.
# This also makes stale PID files harmless after a machine restart.
owned_forwarder() {
  local service=$1 pid command
  [[ -f "$STATE_DIR/$service.pid" ]] || return 1
  read -r pid <"$STATE_DIR/$service.pid"
  [[ "$pid" =~ ^[1-9][0-9]*$ ]] || return 1
  command=$(ps -p "$pid" -o args= 2>/dev/null) || return 1
  [[ "$command" == *"kubectl --context=minikube --namespace=fleetvision port-forward --address=127.0.0.1 service/$service "* ]]
}

stop_forwarder() {
  local service=$1 pid
  if owned_forwarder "$service"; then
    read -r pid <"$STATE_DIR/$service.pid"
    kill "$pid" 2>/dev/null || true
    local deadline=$((SECONDS + 5))
    while owned_forwarder "$service" && (( SECONDS < deadline )); do sleep 1; done
    if owned_forwarder "$service"; then kill -KILL "$pid" 2>/dev/null || true; fi
  fi
  rm -f "$STATE_DIR/$service.pid"
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM
  set +e
  if [[ -n "$REMOTE_PID_FILE" ]]; then
    "${KUBE[@]}" exec kafka-0 -- sh -c \
      'if [ -f "$1" ]; then kill "$(cat "$1")" 2>/dev/null; rm -f "$1"; fi' \
      sh "$REMOTE_PID_FILE" >/dev/null 2>&1
  fi
  if [[ -n "$OBSERVER_PID" ]]; then
    kill "$OBSERVER_PID" 2>/dev/null
    wait "$OBSERVER_PID" 2>/dev/null
  fi
  if [[ -n "$OBSERVER_GROUP" ]]; then
    kafka kafka-consumer-groups.sh --delete --group "$OBSERVER_GROUP" \
      >>"$CAPTURE_DIR/observer-cleanup.log" 2>&1
  fi
  if (( status != 0 )); then
    if [[ ${#NEW_FORWARDERS[@]} -gt 0 ]]; then
      for service in "${NEW_FORWARDERS[@]}"; do stop_forwarder "$service"; done
    fi
    printf 'Diagnostics: %s\n' "$STATE_DIR" >&2
    for file in "$STATE_DIR/startup.log" "$STATE_DIR"/*.forward.log; do
      if [[ -f "$file" ]]; then tail -n 12 "$file" >&2; fi
    done
    if [[ -n "$CAPTURE_DIR" && -f "$CAPTURE_DIR/observer.log" ]]; then
      tail -n 12 "$CAPTURE_DIR/observer.log" >&2
    fi
  fi
  rm -f "$STATE_DIR/.lock/pid"
  rmdir "$STATE_DIR/.lock" 2>/dev/null
  exit "$status"
}

mkdir -p "$STATE_DIR"
if ! mkdir "$STATE_DIR/.lock" 2>/dev/null; then
  lock_pid=$(cat "$STATE_DIR/.lock/pid" 2>/dev/null || true)
  if [[ "$lock_pid" =~ ^[1-9][0-9]*$ ]] && ! kill -0 "$lock_pid" 2>/dev/null; then
    rm -f "$STATE_DIR/.lock/pid"
    rmdir "$STATE_DIR/.lock"
    mkdir "$STATE_DIR/.lock" || fail "Another demo command is running."
  else
    fail "Another demo command is running. Wait for it to finish."
  fi
fi
printf '%s\n' "$$" >"$STATE_DIR/.lock/pid"
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if [[ "$ACTION" == stop ]]; then
  stop_forwarder fleet-ingestion
  stop_forwarder vision-processing
  log "Local demo access stopped. Minikube, applications, and Kafka data are preserved."
  exit 0
fi

for dependency in kubectl minikube curl jq; do require "$dependency"; done
if [[ -f "$STATE_DIR/ports.json" ]]; then
  saved_ingestion=$(jq -er '.ingestion' "$STATE_DIR/ports.json")
  saved_vision=$(jq -er '.vision' "$STATE_DIR/ports.json")
  if [[ "$ACTION" == start ]]; then
    INGESTION_PORT="${DEMO_INGESTION_PORT:-$saved_ingestion}"
    VISION_PORT="${DEMO_VISION_PORT:-$saved_vision}"
    if [[ "$INGESTION_PORT:$VISION_PORT" != "$saved_ingestion:$saved_vision" ]] \
        && { owned_forwarder fleet-ingestion || owned_forwarder vision-processing; }; then
      fail "Run ./scripts/demo.sh stop before changing the demo ports."
    fi
  else
    INGESTION_PORT=$saved_ingestion
    VISION_PORT=$saved_vision
  fi
fi
for value in "$INGESTION_PORT" "$VISION_PORT" "$STARTUP_TIMEOUT" "$RESULT_TIMEOUT"; do
  [[ "$value" =~ ^[1-9][0-9]{0,4}$ ]] || fail "Ports/timeouts must be positive integers without leading zeroes."
done
(( INGESTION_PORT <= 65535 && VISION_PORT <= 65535 )) || fail "Ports must be at most 65535."
[[ "$INGESTION_PORT" != "$VISION_PORT" ]] || fail "The service ports must differ."

health() {
  curl --fail --silent --max-time 3 "http://127.0.0.1:$1/actuator/health" \
    | jq -e '.status == "UP"' >/dev/null 2>&1
}

status() {
  "${KUBE[@]}" get deployments,statefulsets,pods
  health "$INGESTION_PORT" || fail "Ingestion endpoint unavailable; rerun ./scripts/demo.sh."
  health "$VISION_PORT" || fail "Vision endpoint unavailable; rerun ./scripts/demo.sh."
  log "Both HTTP health endpoints are UP."
  kafka kafka-consumer-groups.sh --describe --group vision-processing-group
}
if [[ "$ACTION" == status ]]; then status; exit 0; fi

start_forwarder() {
  local service=$1 local_port=$2 remote_port=$3
  if owned_forwarder "$service"; then
    if health "$local_port"; then log "Reusing $service access on port $local_port."; return; fi
    stop_forwarder "$service"
  fi
  if (exec 3<>"/dev/tcp/127.0.0.1/$local_port") 2>/dev/null; then
    fail "Port $local_port is occupied. Stop its owner or set DEMO_INGESTION_PORT / DEMO_VISION_PORT."
  fi
  nohup "${KUBE[@]}" port-forward --address=127.0.0.1 "service/$service" "$local_port:$remote_port" \
    >"$STATE_DIR/$service.forward.log" 2>&1 </dev/null &
  printf '%s\n' "$!" >"$STATE_DIR/$service.pid"
  NEW_FORWARDERS+=("$service")
  local deadline=$((SECONDS + STARTUP_TIMEOUT))
  until health "$local_port"; do
    owned_forwarder "$service" || fail "$service port-forward exited."
    (( SECONDS < deadline )) || fail "Timed out waiting for $service HTTP health."
    sleep 1
  done
  log "$service ready at http://localhost:$local_port"
}

if [[ "$ACTION" == start ]]; then
  # Fail on port conflicts before spending time building or starting the cluster.
  for mapping in "fleet-ingestion:$INGESTION_PORT" "vision-processing:$VISION_PORT"; do
    service=${mapping%:*}; port=${mapping#*:}
    if ! owned_forwarder "$service" && (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
      fail "Port $port is occupied. Stop its owner or choose different demo ports."
    fi
  done
  : >"$STATE_DIR/startup.log"
  if ! minikube status -p minikube >/dev/null 2>&1; then
    require docker
    docker info >/dev/null 2>&1 || fail "Start Docker Desktop and retry."
    log "Starting Minikube (first startup can take several minutes)..."
    minikube start -p minikube --driver=docker --cpus=4 --memory=6144 --disk-size=30g \
      >>"$STATE_DIR/startup.log" 2>&1
  fi
  if [[ "$REBUILD" == true ]] || ! "${KUBE[@]}" get deployment/fleet-ingestion deployment/vision-processing \
      statefulset/kafka service/fleet-ingestion service/vision-processing service/kafka \
      >/dev/null 2>&1; then
    for dependency in java mvn docker; do require "$dependency"; done
    log "Building and testing applications; details in target/demo/startup.log..."
    mvn -B -ntp -f "$ROOT_DIR/pom.xml" verify >>"$STATE_DIR/startup.log" 2>&1
    for service in fleet-ingestion vision-processing; do
      manifest=vision-deployment
      if [[ "$service" == fleet-ingestion ]]; then manifest=ingestion-deployment; fi
      image=$("${KUBE[@]}" create --dry-run=client -f "$ROOT_DIR/k8s/$manifest.yaml" -o json \
        | jq -er '.spec.template.spec.containers[0].image')
      module="$service-service"
      log "Building and loading $image..."
      docker build -t "$image" "$ROOT_DIR/$module" >>"$STATE_DIR/startup.log" 2>&1
      minikube image load -p minikube "$image" >>"$STATE_DIR/startup.log" 2>&1
    done
    for manifest in namespace configmap kafka-service kafka-statefulset; do
      "${KUBE[@]}" apply -f "$ROOT_DIR/k8s/$manifest.yaml" >>"$STATE_DIR/startup.log" 2>&1
    done
    "${KUBE[@]}" rollout status statefulset/kafka --timeout="${STARTUP_TIMEOUT}s" >>"$STATE_DIR/startup.log" 2>&1
    # Topic creation is idempotent and preserves existing records and offsets.
    for topic in fleet.images.captured fleet.images.analyzed fleet.images.captured.DLT; do
      kafka kafka-topics.sh --create --if-not-exists --topic "$topic" --partitions 3 --replication-factor 1 \
        >>"$STATE_DIR/startup.log" 2>&1
    done
    for manifest in ingestion-deployment ingestion-service vision-deployment vision-service; do
      "${KUBE[@]}" apply -f "$ROOT_DIR/k8s/$manifest.yaml" >>"$STATE_DIR/startup.log" 2>&1
    done
    # Explicit restart is necessary when rebuilding an unchanged image tag.
    "${KUBE[@]}" rollout restart deployment/fleet-ingestion deployment/vision-processing >>"$STATE_DIR/startup.log" 2>&1
  else
    log "Reusing the existing Minikube applications."
  fi
  for workload in statefulset/kafka deployment/fleet-ingestion deployment/vision-processing; do
    replicas=$("${KUBE[@]}" get "$workload" -o jsonpath='{.spec.replicas}')
    if [[ "$replicas" == 0 ]]; then "${KUBE[@]}" scale "$workload" --replicas=1 >>"$STATE_DIR/startup.log" 2>&1; fi
    "${KUBE[@]}" rollout status "$workload" --timeout="${STARTUP_TIMEOUT}s" >>"$STATE_DIR/startup.log" 2>&1
  done
  start_forwarder fleet-ingestion "$INGESTION_PORT" 8081
  start_forwarder vision-processing "$VISION_PORT" 8082
  jq -n --argjson ingestion "$INGESTION_PORT" --argjson vision "$VISION_PORT" \
    '{ingestion: $ingestion, vision: $vision}' >"$STATE_DIR/ports.json"
fi

health "$INGESTION_PORT" || fail "Ingestion is unavailable. Run ./scripts/demo.sh first."
health "$VISION_PORT" || fail "Vision is unavailable. Run ./scripts/demo.sh first."
RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)-$$"
VEHICLE_ID="${VEHICLE_ID:-DEMO-$RUN_ID}"
[[ ${#VEHICLE_ID} -le 100 && "$VEHICLE_ID" != *$'\n'* && "$VEHICLE_ID" != *$'\t'* ]] \
  || fail "Vehicle ID must be at most 100 characters and contain no tabs/newlines."
[[ "$VEHICLE_ID" =~ [^[:space:]] ]] || fail "Vehicle ID must not be blank."
CAPTURE_DIR="$STATE_DIR/captures/$RUN_ID"
mkdir -p "$CAPTURE_DIR"
OBSERVER_GROUP="fleet-demo-observer-$RUN_ID"
REMOTE_PID_FILE="/tmp/fleet-demo-$RUN_ID.pid"
# Establish offsets before the POST; the observer cannot miss a fast result.
kafka kafka-consumer-groups.sh --group "$OBSERVER_GROUP" --topic fleet.images.analyzed \
  --reset-offsets --to-latest --execute >"$CAPTURE_DIR/offsets.log" 2>&1
"${KUBE[@]}" exec kafka-0 -- sh -c 'echo $$ > "$1"; shift; exec "$@"' sh "$REMOTE_PID_FILE" \
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic fleet.images.analyzed --group "$OBSERVER_GROUP" \
  --consumer-property enable.auto.commit=false --timeout-ms "$((RESULT_TIMEOUT * 1000))" \
  >"$CAPTURE_DIR/events.jsonl" 2>"$CAPTURE_DIR/observer.log" &
OBSERVER_PID=$!

jq -n --arg vehicle "$VEHICLE_ID" --arg captured "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  '{vehicleId: $vehicle, cameraId: "CAM-DEMO", imageUrl: "https://example.com/image.jpg",
    latitude: 48.8566, longitude: 2.3522, capturedAt: $captured}' >"$CAPTURE_DIR/request.json"
log "1/3  Camera capture submitted for $VEHICLE_ID."
http_status=$(curl --silent --show-error --connect-timeout 5 --max-time 35 \
  -o "$CAPTURE_DIR/response.json" -w '%{http_code}' -H 'Content-Type: application/json' \
  --data-binary "@$CAPTURE_DIR/request.json" "http://127.0.0.1:$INGESTION_PORT/api/v1/images")
[[ "$http_status" == 202 ]] || fail "Expected HTTP 202; received $http_status: $(cat "$CAPTURE_DIR/response.json")"
jq -e '.status == "ACCEPTED" and (.eventId | type == "string" and length > 0)
  and (.correlationId | type == "string" and length > 0)' "$CAPTURE_DIR/response.json" >/dev/null \
  || fail "Invalid ingestion response."
event_id=$(jq -r '.eventId' "$CAPTURE_DIR/response.json")
log "2/3  HTTP 202: capture published to Kafka. Event ID: $event_id"
deadline=$((SECONDS + RESULT_TIMEOUT))
while [[ ! -s "$CAPTURE_DIR/analyzed.json" ]]; do
  while IFS= read -r event; do
    if jq -e --arg id "$event_id" '.sourceEventId == $id' <<<"$event" >/dev/null 2>&1; then
      printf '%s\n' "$event" >"$CAPTURE_DIR/analyzed.json"
      break
    fi
  done <"$CAPTURE_DIR/events.jsonl"
  [[ ! -s "$CAPTURE_DIR/analyzed.json" ]] || break
  kill -0 "$OBSERVER_PID" 2>/dev/null || fail "Kafka observer exited before the analysis arrived."
  (( SECONDS < deadline )) || fail "No matching result within ${RESULT_TIMEOUT}s. Check vision logs and consumer lag."
  sleep 1
done
jq -e --slurpfile request "$CAPTURE_DIR/request.json" --slurpfile response "$CAPTURE_DIR/response.json" \
  '.sourceEventId == $response[0].eventId and .correlationId == $response[0].correlationId
   and (.eventId | type == "string" and length > 0) and .eventId != .sourceEventId
   and .vehicleId == $request[0].vehicleId and .cameraId == $request[0].cameraId
   and .capturedAt == $request[0].capturedAt and .schemaVersion == 1
   and (.analyzedAt | sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601) >= (.capturedAt | fromdateiso8601)
   and (.modelVersion | startswith("simulated-model-"))
   and ([.detectedObjects[].label] | sort) == ["pedestrian", "traffic_sign", "vehicle"]
   and all(.detectedObjects[]; .confidence >= 0 and .confidence <= 1
     and 0 <= .xMin and .xMin < .xMax and .xMax <= 1
     and 0 <= .yMin and .yMin < .yMax and .yMax <= 1)' \
  "$CAPTURE_DIR/analyzed.json" >/dev/null || fail "The analysis did not match the capture or simulated detection contract."
log "3/3  Analysis verified: IDs and capture metadata match; three simulated detections."
jq -r '"Source event ID: \(.sourceEventId)",
  "Model: \(.modelVersion) | Correlation ID: \(.correlationId)",
  (.detectedObjects[] | "  \(.label): \((.confidence * 100) | round)% confidence (simulated)")' \
  "$CAPTURE_DIR/analyzed.json"
log "Full request, response, and result: $CAPTURE_DIR"

if [[ "$ACTION" == start ]]; then
  cat <<EOF

Demo ready. Applications and local access remain running.
  Ingestion health: http://localhost:$INGESTION_PORT/actuator/health
  Vision health:    http://localhost:$VISION_PORT/actuator/health

  Send another capture: ./scripts/demo.sh send VEHICLE-002
  Architecture/code:   ./scripts/demo.sh tour
  Show health and lag:  ./scripts/demo.sh status
  Watch processing:    kubectl --context=minikube -n fleetvision logs -f -l app=vision-processing --prefix=true --max-log-requests=10
  Stop local access:   ./scripts/demo.sh stop

The detections are simulated. No actual image download or AI inference is run.
EOF
fi
