#!/bin/bash
# Build and push Debezium connector monitor Docker image to ECR

set -e

# Get AWS account ID and region from Terraform outputs or environment
AWS_ACCOUNT_ID="${AWS_ACCOUNT_ID:-328065812406}"
AWS_REGION="${AWS_REGION:-ap-south-1}"

# Separate ECR repository for monitor service (cleaner separation from registration task)
ECR_REPO="debezium-connector-monitor"
IMAGE_TAG="${IMAGE_TAG:-latest}"
ECR_URI="${AWS_ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com/${ECR_REPO}"

echo "Setting up Docker buildx for cross-platform builds..."
# Create and use a buildx builder instance for ARM64 (if not exists)
docker buildx create --name arm64-builder --use 2>/dev/null || docker buildx use arm64-builder 2>/dev/null || true
docker buildx inspect --bootstrap 2>/dev/null || true

echo "Logging in to ECR..."
aws ecr get-login-password --region "${AWS_REGION}" | docker login --username AWS --password-stdin "${AWS_ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com"

echo "Creating ECR repository if it doesn't exist..."
aws ecr describe-repositories --repository-names "${ECR_REPO}" --region "${AWS_REGION}" 2>/dev/null || \
  aws ecr create-repository --repository-name "${ECR_REPO}" --region "${AWS_REGION}"

echo "Building and pushing ARM64 image directly to ECR..."
# Use buildx to build for ARM64 and push directly (no --load, pushes directly)
docker buildx build \
  --platform linux/arm64 \
  --tag "${ECR_URI}:${IMAGE_TAG}" \
  --push \
  --provenance=false \
  --sbom=false \
  .

echo "✅ Successfully pushed: ${ECR_URI}:${IMAGE_TAG}"

