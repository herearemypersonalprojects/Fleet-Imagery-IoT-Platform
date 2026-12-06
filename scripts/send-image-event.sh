
#!/usr/bin/env bash

set -euo pipefail

BASE_URL="${FLEET_BASE_URL:-http://localhost:8081}"
VEHICLE_ID="${1:-VEHICLE-001}"

curl --fail-with-body --silent --show-error \
  -X POST "${BASE_URL}/api/v1/images" \
  -H "Content-Type: application/json" \
  -d "{
    \"vehicleId\": \"${VEHICLE_ID}\",
    \"cameraId\": \"CAM-001\",
    \"imageUrl\": \"https://example.com/image.jpg\",
    \"latitude\": 48.8566,
    \"longitude\": 2.3522,
    \"capturedAt\": \"$(date -u +%Y-%m-%dT%H:%M:%SZ)\"
  }"

echo
