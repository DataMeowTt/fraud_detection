#!/bin/bash
# Build the project images for the stack-node and batch-node (linux/arm64) and, with --push, push them to ECR.
#   infra/scripts/build-images.sh [--push] [image ...]      images: fraud-flink dlq-tool dashboard-be dashboard-fe batch (default: all)
# --push needs AWS_PROFILE with ECR push rights; tags: latest + the git commit.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
REGION="ap-southeast-1"
PUSH=false
IMAGES=()
for arg in "$@"; do
  case "$arg" in
    --push) PUSH=true ;;
    *) IMAGES+=("$arg") ;;
  esac
done
[ ${#IMAGES[@]} -gt 0 ] || IMAGES=(fraud-flink dlq-tool dashboard-be dashboard-fe batch)

# image -> "build context|Dockerfile"
context() {
  case "$1" in
    fraud-flink) echo "$ROOT/real-time|$ROOT/real-time/infra/flink/Dockerfile" ;;
    dlq-tool)    echo "$ROOT/real-time/services/dlq-tool|$ROOT/real-time/services/dlq-tool/Dockerfile" ;;
    dashboard-be) echo "$ROOT/dashboard/BE|$ROOT/dashboard/BE/Dockerfile" ;;
    dashboard-fe) echo "$ROOT/dashboard/FE|$ROOT/dashboard/FE/Dockerfile" ;;
    batch)        echo "$ROOT/batch|$ROOT/batch/Dockerfile" ;;
    *) echo "unknown image: $1" >&2; exit 1 ;;
  esac
}

TAG="$(git -C "$ROOT" rev-parse --short HEAD)"
if $PUSH; then
  ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"
  REGISTRY="$ACCOUNT.dkr.ecr.$REGION.amazonaws.com"
  aws ecr get-login-password --region "$REGION" | docker login --username AWS --password-stdin "$REGISTRY"
  OUTPUT=(--push)
else
  REGISTRY="local"
  OUTPUT=(--load)
fi

for image in "${IMAGES[@]}"; do
  IFS='|' read -r CTX DOCKERFILE <<< "$(context "$image")"
  NAME="$REGISTRY/fraud-detection/$image"
  # dashboard-be bundles the transaction generator (its Dockerfile copies from the "generator" context)
  EXTRA=()
  [ "$image" = "dashboard-be" ] && EXTRA=(--build-context "generator=$ROOT/transaction-generator")
  echo "── $NAME:{latest,$TAG}"
  docker buildx build --platform linux/arm64 -f "$DOCKERFILE" ${EXTRA[@]+"${EXTRA[@]}"} \
    -t "$NAME:latest" -t "$NAME:$TAG" "${OUTPUT[@]}" "$CTX"
done
