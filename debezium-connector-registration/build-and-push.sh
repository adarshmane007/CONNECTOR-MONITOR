#!/bin/bash
# Build and push Debezium connector registration Docker image to ECR

set -e

# Get AWS account ID and region from Terraform outputs or environment
AWS_ACCOUNT_ID="${AWS_ACCOUNT_ID:-328065812406}"
AWS_REGION="${AWS_REGION:-ap-south-1}"
IMAGE_TAG="${IMAGE_TAG:-latest}"

ECR_REPO="debezium-connector-registration"
ECR_URI="${AWS_ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com/${ECR_REPO}"

echo "Building Docker image..."
docker build -t "${ECR_REPO}:${IMAGE_TAG}" .

echo "Tagging image for ECR..."
docker tag "${ECR_REPO}:${IMAGE_TAG}" "${ECR_URI}:${IMAGE_TAG}"

echo "Logging in to ECR..."
aws ecr get-login-password --region "${AWS_REGION}" | docker login --username AWS --password-stdin "${AWS_ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com"

echo "Creating ECR repository if it doesn't exist..."
aws ecr describe-repositories --repository-names "${ECR_REPO}" --region "${AWS_REGION}" 2>/dev/null || \
  aws ecr create-repository --repository-name "${ECR_REPO}" --region "${AWS_REGION}"

echo "Pushing image to ECR..."
docker push "${ECR_URI}:${IMAGE_TAG}"

echo "✅ Successfully pushed: ${ECR_URI}:${IMAGE_TAG}"

