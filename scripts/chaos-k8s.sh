#!/usr/bin/env bash
# Chaos on Kubernetes: the chaos Job runs the workload + Porcupine check
# inside the cluster while this script force-deletes random raftkv pods
# (SIGKILL, no grace period; the StatefulSet recreates them on the same
# volume). Usage: KUBECONFIG=... ./scripts/chaos-k8s.sh [seconds]
set -euo pipefail
DURATION=${1:-60}
NS=raftkv
cd "$(dirname "$0")/.."
kubectl -n $NS delete job raftkv-chaos --ignore-not-found >/dev/null
IMAGE=${IMAGE:-raftkv:latest}
sed "s#image: raftkv:latest#image: $IMAGE#" deploy/k8s/chaos-job.yaml | kubectl apply -f - >/dev/null
kubectl -n $NS wait --for=condition=ready pod -l job-name=raftkv-chaos --timeout=60s >/dev/null || true
end=$((SECONDS + DURATION - 10))
kills=0
while [ $SECONDS -lt $end ]; do
  sleep $((RANDOM % 4 + 2))
  pod=raftkv-$((RANDOM % 5))
  echo "chaos-k8s: force-killing $pod"
  kubectl -n $NS delete pod "$pod" --grace-period=0 --force --wait=false >/dev/null 2>&1 || true
  kills=$((kills + 1))
done
echo "chaos-k8s: $kills pod kills; waiting for the workload to finish"
kubectl -n $NS wait --for=condition=complete job/raftkv-chaos --timeout=180s >/dev/null 2>&1 || true
kubectl -n $NS logs job/raftkv-chaos | sed -n '/=== chaos summary ===/,$p'
kubectl -n $NS get job raftkv-chaos -o jsonpath='{.status.succeeded}' | grep -q 1
