
#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."

NAMESPACE="fleetvision"

if [[ "$(kubectl config current-context)" != "minikube" ]]; then
  echo "ERROR: Expected minikube Kubernetes context."
  exit 1
fi

echo "Creating namespace..."

kubectl apply -f k8s/namespace.yaml

echo "Applying configuration..."

kubectl apply -f k8s/configmap.yaml

echo "Deploying Kafka..."

kubectl apply -f k8s/kafka-service.yaml
kubectl apply -f k8s/kafka-statefulset.yaml

kubectl -n "$NAMESPACE" rollout status \
  statefulset/kafka \
  --timeout=300s

echo "Initializing Kafka topics..."

kubectl -n "$NAMESPACE" delete \
  job kafka-topics-init \
  --ignore-not-found=true

kubectl apply -f k8s/kafka-topics-job.yaml

kubectl -n "$NAMESPACE" wait \
  --for=condition=complete \
  job/kafka-topics-init \
  --timeout=300s

echo "Deploying Fleet Ingestion Service..."

kubectl apply -f k8s/ingestion-deployment.yaml
kubectl apply -f k8s/ingestion-service.yaml

echo "Deploying Vision Processing Service..."

kubectl apply -f k8s/vision-deployment.yaml
kubectl apply -f k8s/vision-service.yaml

kubectl -n "$NAMESPACE" rollout status \
  deployment/fleet-ingestion \
  --timeout=300s

kubectl -n "$NAMESPACE" rollout status \
  deployment/vision-processing \
  --timeout=300s

echo "FleetVision deployment completed."

kubectl -n "$NAMESPACE" get all
kubectl -n "$NAMESPACE" get pvc
