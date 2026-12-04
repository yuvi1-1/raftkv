#!/usr/bin/env bash
# Build a multi-arch image, push it to ECR, and deploy the 5-node StatefulSet
# to the cluster in the current kubectl context (e.g. EKS).
# Needs: valid AWS credentials, docker buildx, and an EBS-backed default
# StorageClass (EKS: the aws-ebs-csi-driver add-on).
#   ./scripts/deploy-eks.sh && IMAGE=$(cat .image) ./scripts/chaos-k8s.sh 60
set -euo pipefail
cd "$(dirname "$0")/.."
REGION=${AWS_REGION:-$(aws configure get region)}
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
REGISTRY=$ACCOUNT.dkr.ecr.$REGION.amazonaws.com
TAG=${TAG:-$(git rev-parse --short HEAD)}
IMAGE=$REGISTRY/raftkv:$TAG
aws ecr describe-repositories --region "$REGION" --repository-names raftkv >/dev/null 2>&1 ||
  aws ecr create-repository --region "$REGION" --repository-name raftkv >/dev/null
aws ecr get-login-password --region "$REGION" | docker login --username AWS --password-stdin "$REGISTRY"
docker buildx build --platform linux/amd64,linux/arm64 -f deploy/Dockerfile -t "$IMAGE" --push .
sed "s#image: raftkv:latest#image: $IMAGE#; s#imagePullPolicy: IfNotPresent#imagePullPolicy: Always#" \
  deploy/k8s/raftkv.yaml | kubectl apply -f -
kubectl -n raftkv rollout status statefulset/raftkv --timeout=300s
echo "$IMAGE" > .image
echo "deployed $IMAGE"
