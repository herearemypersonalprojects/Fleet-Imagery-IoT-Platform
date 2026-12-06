# FleetVision — Fleet Imagery IoT Platform

![Java](https://img.shields.io/badge/Java-25-orange) ![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4-green) ![Kafka](https://img.shields.io/badge/Apache%20Kafka-4.1.1-black) ![Docker](https://img.shields.io/badge/Docker-2496ED) ![Kubernetes](https://img.shields.io/badge/Kubernetes-326CE5) ![Architecture](https://img.shields.io/badge/Architecture-Event--Driven-blue)

## Overview

FleetVision is an independent proof of concept for an event-driven Fleet Imagery IoT platform. It simulates image capture events from connected vehicles, processes them asynchronously and publishes structured object detection results.

The project explores distributed software engineering challenges including event streaming, partition-based parallel processing, container orchestration, resilience, observability and future integration with computer vision models.

The current vision engine returns simulated detections. No actual image download, AI inference or model training is performed yet.

## Project highlights

- Two independently deployable Java 25 / Spring Boot 4 microservices using a layered architecture.
- Asynchronous event streaming with Apache Kafka 4.1.1 in KRaft mode, partitioning by vehicle ID and consumer-group coordination.
- JSON event contracts with correlation IDs, schema versions and record-level offset management.
- REST input validation, asynchronous publication confirmation and standardized HTTP error responses.
- Docker containerization and Kubernetes manifests for Minikube, including Deployments, Services, ConfigMaps, a Kafka StatefulSet and persistent storage.
- Operational exercises for scaling, consumer lag, self-healing, health probes, rolling updates and rollback.
- Unit, MVC and JSON serialization tests, with broker-backed integration tests planned.
- An interchangeable vision engine using the Strategy Pattern, currently simulated and designed for future RF-DETR integration.

## Current development focus

The next implementation stage is Apache Cassandra integration (Step 7). The objective is to persist image analysis results and expose query-oriented REST endpoints while preserving the existing Kafka pipeline. This work is upcoming; Cassandra is not yet integrated or validated.

## Architecture

```mermaid
flowchart TD
    V[Connected vehicles / IoT cameras] -->|HTTP POST via port-forward| S[Ingestion Service :8081]
    subgraph K8S[ Kubernetes - fleetvision namespace ]
        S --> I[Fleet Ingestion Deployment]
        I -->|JSON / vehicleId key| A[(fleet.images.captured)]
        A --> C[Vision Processing Deployment]
        C --> E[VisionEngine]
        E --> M[SimulatedVisionEngine]
        M --> C
        C -->|JSON / vehicleId key| B[(fleet.images.analyzed)]
        P[Kafka StatefulSet / KRaft] --- A
        P --- B
        P --- PVC[(Persistent volume)]
        CM[ConfigMap] -.-> I
        CM -.-> C
        E -.-> F[Future RF-DETR integration]
        C -.-> DB[(Apache Cassandra - Step 7 planned)]
    end
    B --> D[Downstream consumers]
```

### Architectural choices

- **Event-driven microservices:** asynchronous communication through Kafka.
- **Layered architecture:** controllers, services, DTOs and Kafka components with clear responsibilities.
- **Strategy Pattern:** interchangeable vision engines behind the `VisionEngine` interface.
- **Dependency injection:** constructor-based Spring dependency injection.
- **Shared event contracts:** immutable Java records in a dedicated Maven library.
- **Stateless application services:** independent deployment and horizontal scaling.
- **Stateful infrastructure:** Kafka StatefulSet with a persistent volume claim.
- **Externalized configuration:** environment variables and Kubernetes ConfigMaps.

## Technology stack

| Technology | Purpose | Status |
|---|---|---|
| Java 25 | Backend development | Implemented |
| Spring Boot 4 | Microservices and REST | Implemented |
| Maven | Multi-module build | Implemented |
| Apache Kafka 4.1.1 / KRaft | Event streaming | Implemented |
| Spring Kafka / Jackson 3 | JSON serialization and consumption | Implemented |
| Jakarta Bean Validation | REST input validation | Implemented |
| JUnit / Mockito / MockMvc | Unit and MVC tests | Implemented |
| Docker / Docker Compose | Containerization and local Kafka | Implemented |
| Kubernetes / Minikube | Local orchestration | Deployment manifests available |
| Spring Boot Actuator / Micrometer | Health endpoints and metrics | Implemented |
| Prometheus / Grafana | Centralized monitoring | Planned |
| Apache Cassandra / Spring Data Cassandra | Persistent analysis results and query-driven data access | Next implementation stage (Step 7) |
| Python / FastAPI / PyTorch / RF-DETR | Actual computer vision inference | Planned |
| Testcontainers | Broker-backed integration testing | Planned |
| GitLab CI | CI/CD | Planned |
| ReactJS | Visualization dashboard | Planned |

## Project structure

```text
Fleet-Imagery-IoT-Platform/
├── pom.xml
├── README.md
├── docker-compose.yml
├── fleet-common/
│   ├── pom.xml
│   └── src/
│       ├── main/java/fr/fleetvision/common/
│       │   ├── constants/KafkaTopics.java
│       │   └── event/
│       │       ├── ImageCapturedEvent.java
│       │       ├── ImageAnalyzedEvent.java
│       │       └── DetectedObject.java
│       └── test/
├── fleet-ingestion-service/
│   ├── pom.xml
│   ├── Dockerfile
│   ├── .dockerignore
│   └── src/
│       ├── main/java/fr/fleetvision/ingestion/
│       │   ├── FleetIngestionApplication.java
│       │   ├── controller/ImageCaptureController.java
│       │   ├── dto/
│       │   ├── service/ImageCaptureService.java
│       │   ├── kafka/ImageEventProducer.java
│       │   └── exception/
│       ├── main/resources/application.yml
│       └── test/
├── vision-processing-service/
│   ├── pom.xml
│   ├── Dockerfile
│   ├── .dockerignore
│   └── src/
│       ├── main/java/fr/fleetvision/vision/
│       │   ├── VisionProcessingApplication.java
│       │   ├── kafka/
│       │   │   ├── ImageEventConsumer.java
│       │   │   └── AnalysisEventProducer.java
│       │   ├── service/
│       │   │   ├── VisionEngine.java
│       │   │   ├── SimulatedVisionEngine.java
│       │   │   └── ImageAnalysisService.java
│       │   ├── config/KafkaErrorConfig.java
│       │   └── exception/ImageAnalysisException.java
│       ├── main/resources/application.yml
│       └── test/
├── k8s/
│   ├── namespace.yaml
│   ├── configmap.yaml
│   ├── kafka-service.yaml
│   ├── kafka-statefulset.yaml
│   ├── kafka-topics-job.yaml
│   ├── ingestion-deployment.yaml
│   ├── ingestion-service.yaml
│   ├── vision-deployment.yaml
│   ├── vision-service.yaml
│   └── ingestion-hpa.yaml (optional)
└── scripts/
    ├── init-kafka-topics.sh
    ├── send-image-event.sh
    └── deploy-k8s.sh
```

## Microservices

### Fleet Ingestion Service (port 8081)

Receives image capture requests, validates the payload, generates event and correlation identifiers, and publishes JSON events to Kafka using `KafkaTemplate` and `CompletableFuture`.

The REST API returns HTTP 202 only after Kafka publication is confirmed. Centralized error handling uses Spring `ProblemDetail`.

### Vision Processing Service (port 8082)

Consumes image capture events, deserializes JSON using Jackson, invokes the configured vision engine, constructs an analysis event and publishes the result to Kafka. The listener waits for publication confirmation before returning successfully.

The `VisionEngine` interface exposes `analyze(String imageUrl)` and `modelVersion()`. The current `SimulatedVisionEngine` returns three synthetic detections: vehicle, pedestrian and traffic sign. A future RF-DETR implementation can be selected using external configuration.

## Kafka design

| Topic | Partitions | Replication factor | Purpose |
|---|---:|---:|---|
| `fleet.images.captured` | 3 | 1 | Incoming capture events |
| `fleet.images.analyzed` | 3 | 1 | Analysis results |
| `fleet.images.captured.DLT` | 3 | 1 | Reserved for future dead-letter handling |

- Message key: `vehicleId`. With stable partitioning, messages for a vehicle go to the same partition. Ordering is guaranteed within a partition, not across the entire topic or by capture timestamp.
- Consumer group: `vision-processing-group`.
- One consumer per application instance. Three partitions allow at most three active consumers in this group for the input topic.
- Producer: `acks=all`, idempotence enabled, JSON type headers disabled.
- Consumer: `enable-auto-commit=false`, `ack-mode=record`, `auto-offset-reset=earliest`, explicit JSON target type, `ErrorHandlingDeserializer`.
- Processing semantics: offsets are committed after successful processing and confirmation of result publication. Uncommitted records may be redelivered after a restart, potentially producing duplicate results. A provisional fail-stop policy is used for processing failures.
- The DLT is provisioned but automatic routing, bounded retries and business-level deduplication are not implemented yet.

### Event contracts

`ImageCapturedEvent` contains `eventId`, `correlationId`, `schemaVersion`, `vehicleId`, `cameraId`, `imageUrl`, `latitude`, `longitude` and `capturedAt`.

`ImageAnalyzedEvent` contains `eventId`, `correlationId`, `sourceEventId`, `schemaVersion`, `vehicleId`, `cameraId`, `modelVersion`, `detectedObjects`, `capturedAt` and `analyzedAt`.

`DetectedObject` contains a label, confidence score and normalized bounding box coordinates (`xMin`, `yMin`, `xMax`, `yMax`).

The correlation ID is preserved throughout the workflow; the source event ID references the original capture. The schema version field supports explicit contract identification but does not enforce compatibility by itself.

Images are represented by URLs rather than binary Kafka payloads. Object storage integration is a future improvement.

## Getting started

### Prerequisites

- JDK 25 and Maven
- Docker with Docker Compose
- For Kubernetes: Minikube and kubectl
- curl and Bash for demonstration scripts

Check your environment:

```bash
java -version
mvn -version
docker --version
docker compose version
kubectl version --client
minikube version
```

### Option A — Local development with Docker Compose

From the repository root:

```bash
docker compose up -d
docker compose ps
# Once Kafka is healthy:
./scripts/init-kafka-topics.sh
mvn clean install
```

Start the services in separate terminals:

```bash
java -jar fleet-ingestion-service/target/fleet-ingestion-service-1.0.0-SNAPSHOT.jar
```

```bash
java -jar vision-processing-service/target/vision-processing-service-1.0.0-SNAPSHOT.jar
```

Watch analysis results in another terminal:

```bash
docker exec -it fleet-kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 \
  --topic fleet.images.analyzed --from-beginning \
  --property print.key=true \
  --property print.partition=true \
  --property print.offset=true
```

Send a capture event:

```bash
./scripts/send-image-event.sh VEHICLE-001
```

## REST API

### POST /api/v1/images

```bash
curl -i -X POST http://localhost:8081/api/v1/images \
  -H 'Content-Type: application/json' \
  -d "{\"vehicleId\":\"VEHICLE-001\",\"cameraId\":\"CAM-001\",\"imageUrl\":\"https://example.com/image.jpg\",\"latitude\":48.8566,\"longitude\":2.3522,\"capturedAt\":\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\"}"
```

Example response (HTTP 202):

```json
{
  "eventId": "evt-001",
  "correlationId": "corr-001",
  "status": "ACCEPTED"
}
```

Actual identifiers are UUIDs. The response confirms Kafka publication, not completion of image analysis.

| Status | Meaning |
|---|---|
| 202 | Publication confirmed |
| 400 | Invalid request or malformed JSON |
| 503 | Kafka publication could not be confirmed |
| 500 | Unexpected internal processing error |

Example analysis result (illustrative values; timestamp representation depends on serializer configuration):

```json
{
  "eventId": "evt-002",
  "correlationId": "corr-001",
  "sourceEventId": "evt-001",
  "schemaVersion": 1,
  "vehicleId": "VEHICLE-001",
  "cameraId": "CAM-001",
  "modelVersion": "simulated-model-v1",
  "detectedObjects": [
    {"label":"vehicle","confidence":0.98,"xMin":0.10,"yMin":0.30,"xMax":0.45,"yMax":0.85},
    {"label":"pedestrian","confidence":0.94,"xMin":0.60,"yMin":0.25,"xMax":0.75,"yMax":0.90},
    {"label":"traffic_sign","confidence":0.91,"xMin":0.80,"yMin":0.10,"xMax":0.90,"yMax":0.30}
  ],
  "capturedAt": "2026-12-06T12:30:00Z",
  "analyzedAt": "2026-12-06T12:30:01Z"
}
```

## Option B — Kubernetes deployment

Stop locally running Java services before deploying. Stop Docker Compose without deleting its volumes:

```bash
docker compose down
mvn clean verify
minikube start --driver=docker --cpus=4 --memory=6144 --disk-size=30g
kubectl config current-context
```

Build and load images. Use the exact tags declared in your deployment manifests (the initial baseline is `1.0.0`; the rolling-update demonstration introduces Vision `1.1.0`).

```bash
docker build -t fleet-ingestion-service:1.0.0 ./fleet-ingestion-service
docker build -t vision-processing-service:1.0.0 ./vision-processing-service
minikube image load fleet-ingestion-service:1.0.0
minikube image load vision-processing-service:1.0.0
# If vision-deployment.yaml references 1.1.0 instead:
# docker build -t vision-processing-service:1.1.0 ./vision-processing-service
# minikube image load vision-processing-service:1.1.0
./scripts/deploy-k8s.sh
kubectl -n fleetvision get all
kubectl -n fleetvision get pvc
```

The deployment script creates the namespace and ConfigMap, deploys Kafka, initializes topics using a Job, and deploys both Java services in order.

### Kubernetes resources

| Resource | Configuration |
|---|---|
| Namespace | `fleetvision` |
| Kafka StatefulSet | `kafka`, one broker/controller, KRaft |
| Kafka Services | `kafka` (ClusterIP), `kafka-headless` |
| Kafka PVC | `kafka-data-kafka-0`, 5 Gi requested |
| Topic initialization Job | `kafka-topics-init` |
| ConfigMap | `fleet-config` |
| Ingestion Deployment / Service | `fleet-ingestion`, port 8081 |
| Vision Deployment / Service | `vision-processing`, port 8082 |
| Initial application replicas | 2 per deployment |
| Rolling update | maxSurge 1, maxUnavailable 0 |
| Optional HPA | Ingestion, 2–5 replicas, CPU target 70% |

### Resource configuration

| Workload | CPU request / limit | Memory request / limit |
|---|---|---|
| Kafka | 250m / 1500m | 768Mi / 1536Mi |
| Each Java application | 200m / 1000m | 256Mi / 512Mi |

These are initial local development values, not benchmark-derived production sizing.

### End-to-end demonstration

Terminal 1:

```bash
kubectl -n fleetvision port-forward svc/fleet-ingestion 8081:8081
```

Terminal 2:

```bash
kubectl -n fleetvision logs -f -l app=vision-processing --prefix=true --max-log-requests=10
```

Terminal 3:

```bash
kubectl -n fleetvision exec -it kafka-0 -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic fleet.images.analyzed \
  --from-beginning --property print.key=true
```

Terminal 4:

```bash
./scripts/send-image-event.sh VEHICLE-001
```

Verify the HTTP 202 response and match the output event's `sourceEventId` and `correlationId` against the REST response.

### Scaling and consumer groups

```bash
kubectl -n fleetvision scale deployment vision-processing --replicas=3
kubectl -n fleetvision rollout status deployment/vision-processing
kubectl -n fleetvision exec kafka-0 -- \
  /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --describe --group vision-processing-group --members --verbose
```

Scale to four replicas to observe that at most three consumers receive partitions, then restore three replicas.

### Self-healing

```bash
POD=$(kubectl -n fleetvision get pods -l app=vision-processing \
  -o jsonpath='{.items[0].metadata.name}')
kubectl -n fleetvision delete pod "$POD"
kubectl -n fleetvision get pods -l app=vision-processing -w
```

### Consumer lag and recovery

```bash
kubectl -n fleetvision scale deployment vision-processing --replicas=0
kubectl -n fleetvision wait --for=delete pod -l app=vision-processing --timeout=120s
for i in {1..100}; do
  ./scripts/send-image-event.sh "VEHICLE-$((i % 20))" || break
done
kubectl -n fleetvision exec kafka-0 -- \
  /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --describe --group vision-processing-group
kubectl -n fleetvision scale deployment vision-processing --replicas=3
```

Inspect the group again after recovery. The expected lag is zero if all records are successfully processed and committed.

### Kafka persistence verification

Check the PVC and topic end offsets before and after recreating `kafka-0`. Stop Vision consumers first to avoid triggering the provisional fail-stop error policy. Do not delete the PVC.

```bash
kubectl -n fleetvision get pvc
kubectl -n fleetvision exec kafka-0 -- \
  /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 \
  --topic fleet.images.captured
```

After scaling Vision to zero and waiting for its pods to terminate:

```bash
kubectl -n fleetvision delete pod kafka-0
kubectl -n fleetvision rollout status statefulset/kafka --timeout=300s
kubectl -n fleetvision get pvc
kubectl -n fleetvision exec kafka-0 -- \
  /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 \
  --topic fleet.images.captured
kubectl -n fleetvision scale deployment vision-processing --replicas=3
```

This verifies persistence after pod replacement, not high availability or disaster recovery.

### Rolling update and rollback

After changing the simulated engine version and its associated test:

```bash
mvn -pl vision-processing-service -am clean verify
docker build -t vision-processing-service:1.1.0 ./vision-processing-service
minikube image load vision-processing-service:1.1.0
kubectl -n fleetvision set image deployment/vision-processing \
  vision-processing=vision-processing-service:1.1.0
kubectl -n fleetvision rollout status deployment/vision-processing
kubectl -n fleetvision rollout history deployment/vision-processing
```

Send a new event and inspect `modelVersion`. To restore the previous deployment revision:

```bash
kubectl -n fleetvision rollout undo deployment/vision-processing
kubectl -n fleetvision rollout status deployment/vision-processing
```

Keep the final image tag in Git consistent with the deployed version. A rollback does not revert Kafka data or external side effects. Consumer rebalancing can temporarily interrupt processing during a rollout.

## Configuration

| Variable | Local default | Kubernetes |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | `kafka:9092` |
| `VISION_ENGINE` | `simulated` | `simulated` |
| `JAVA_TOOL_OPTIONS` | JVM defaults | ConfigMap memory settings |
| `FLEET_BASE_URL` | `http://localhost:8081` | Local port-forward URL |

For clients inside the Docker Compose network, use `kafka:29092`. The Compose and Kubernetes Kafka clusters are separate.

## Observability

Both Java services expose Spring Boot Actuator endpoints:

| Endpoint | Purpose |
|---|---|
| `/actuator/health` | Application health |
| `/actuator/health/liveness` | Liveness state |
| `/actuator/health/readiness` | Readiness state |
| `/actuator/metrics` | Available metrics |
| `/actuator/prometheus` | Prometheus exposition |

Kubernetes uses startup, readiness and liveness probes. A failed readiness probe removes a pod from regular Service traffic; a failed liveness or startup probe can trigger a container restart. The current probes do not explicitly verify Kafka connectivity or listener activity.

```bash
curl http://localhost:8081/actuator/health
curl http://localhost:8081/actuator/prometheus
# In another terminal, for Vision metrics:
kubectl -n fleetvision port-forward svc/vision-processing 8082:8082
```

```bash
curl http://localhost:8082/actuator/prometheus
minikube addons enable metrics-server
kubectl -n fleetvision top pods
```

Recommended monitoring signals: HTTP latency and error rate, Kafka send/consume rates, consumer lag, commit latency, rebalancing, JVM memory, CPU and listener availability. Centralized Prometheus/Grafana collection is planned.

## Testing

```bash
mvn clean verify
mvn -pl fleet-ingestion-service -am test
mvn -pl vision-processing-service -am test
```

The initial test suite is designed to cover 30 tests: 6 shared contract tests, 11 ingestion tests and 13 vision tests. Run Maven to obtain the actual count and results for the current checkout.

Coverage includes event validation, defensive copying, REST validation and error mapping, producer failures, asynchronous publication confirmation, consumer error propagation, simulated detections and Jackson JSON round-trip serialization. Broker-backed automated integration tests and offset-commit verification are planned.

## Development roadmap

Checked items represent completed implementation stages. Unchecked items are planned or awaiting confirmation of operational verification.

- [x] 1. Git and project initialization
- [x] 2. Kafka infrastructure with Docker Compose and KRaft
- [x] 3. Maven multi-module, shared event contracts and layered architecture
- [x] 4. Fleet Ingestion Service
- [x] 5. Vision Processing Service
- [ ] 6. Docker and Kubernetes — manifests available; operational verification to be confirmed
- [ ] 7. Apache Cassandra — next implementation stage: query-driven modeling, persistence and REST queries
- [ ] 8. Kafka reliability — bounded retries, DLT and business idempotency
- [ ] 9. RF-DETR integration — Python inference service
- [ ] 10. Monitoring and integration testing — Prometheus, Grafana, Testcontainers
- [ ] 11. GitLab CI/CD
- [ ] 12. React dashboard
- [ ] 13. RF-DETR fine-tuning and evaluation

## Next implementation stage — Apache Cassandra (Step 7)

The planned integration will extend the existing Vision Processing Service without introducing hexagonal architecture or replacing Kafka.

### Planned scope

- Run Cassandra locally with Docker Compose and deploy it in Minikube using a StatefulSet, Service and PersistentVolumeClaim.
- Initialize a keyspace and CQL tables using query-driven data modeling, partition keys and clustering columns.
- Integrate Spring Data Cassandra into the Vision Processing Service using a dedicated repository and persistence model.
- Persist image analysis results and retain event correlation and model-version metadata.
- Expose REST endpoints to retrieve analysis results by source event ID and by vehicle within a bounded time range.
- Evaluate deterministic business keys and replay-safe upserts to reduce duplicate stored results. Cassandra writes, Kafka publication and offset commits are not a single atomic transaction.
- Add unit and Cassandra-backed integration tests, and validate persistence after pod replacement.

### Target processing flow (planned)

```mermaid
flowchart LR
    A[(fleet.images.captured)] --> B[Vision Processing Service]
    B --> C[VisionEngine]
    C --> D[Analysis result]
    D --> E[(Cassandra)]
    E --> F[Kafka result publication]
    F --> G[(fleet.images.analyzed)]
    F --> H[Offset commit after confirmation]
    I[REST query API] --> E
```

This is the proposed processing order, not an implemented guarantee. Retry, partial-failure recovery and end-to-end business idempotency will be refined in Step 8. The Cassandra schema, endpoint paths, configuration and deployment commands will be documented after implementation and testing.

## Current limitations

- Single Kafka broker/controller with replication factor 1 and a single-node Minikube cluster; no production high availability.
- PLAINTEXT Kafka communication; authentication, TLS, ACLs, network policies and production secret management are not implemented.
- Persistent storage is configured, but persistence and recovery must be verified in the target environment.
- No real computer vision inference or image storage yet. Cassandra persistence is the next implementation stage and is not yet available.
- HTTP retries and Kafka redelivery can create duplicate business results; producer idempotence alone does not provide end-to-end exactly-once semantics.
- The fail-stop listener policy may stop consumption while application health remains UP.
- URL validation is basic; future image fetching requires SSRF protection, content validation and bounded network timeouts.
- No production load testing or measured throughput claims.

## Cleanup

To stop local Docker Compose while preserving data:

```bash
docker compose down
```

To stop the local Kubernetes cluster without intentionally deleting it:

```bash
minikube stop
```

Deleting the namespace, PVCs or Minikube profile can remove stored data. Only do so when a full reset is intended.

## Disclaimer

FleetVision is an independent educational and professional demonstration project inspired by general fleet imagery and connected vehicle use cases. It is not affiliated with, endorsed by, or representative of any logistics company's internal platform. All example events and detection results are synthetic.

## License

See the repository's `LICENSE` file for the applicable license.
