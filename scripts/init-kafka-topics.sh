
#!/usr/bin/env bash

set -euo pipefail

CONTAINER_NAME="fleet-kafka"
BOOTSTRAP_SERVER="kafka:29092"

TOPICS=(
  "fleet.images.captured"
  "fleet.images.analyzed"
  "fleet.images.captured.DLT"
)

echo "Creating FleetVision Kafka topics..."

for TOPIC in "${TOPICS[@]}"; do

  docker exec "$CONTAINER_NAME" \
    /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "$BOOTSTRAP_SERVER" \
    --create \
    --if-not-exists \
    --topic "$TOPIC" \
    --partitions 3 \
    --replication-factor 1

done

echo "Available Kafka topics:"

docker exec "$CONTAINER_NAME" \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --list

echo "Kafka initialization completed."
