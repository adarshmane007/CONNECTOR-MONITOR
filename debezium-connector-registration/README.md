# Debezium Connector Registration Docker Image

This directory contains a custom Docker image that registers the Debezium PostgreSQL connector in Kafka Connect.

## Why This Approach?

Instead of using inline shell scripts in Terraform (which had escaping issues), we use a custom Docker image with the script baked in. This is more reliable and maintainable.

## Building and Pushing the Image

1. **Navigate to this directory:**
   ```bash
   cd terraform-application/scripts/debezium-connector-registration
   ```

2. **Make the build script executable:**
   ```bash
   chmod +x build-and-push.sh
   ```

3. **Build and push the image:**
   ```bash
   ./build-and-push.sh
   ```

   Or manually:
   ```bash
   # Set variables
   AWS_ACCOUNT_ID=328065812406
   AWS_REGION=ap-south-1
   IMAGE_TAG=latest
   
   # Build
   docker build -t debezium-connector-registration:${IMAGE_TAG} .
   
   # Tag
   docker tag debezium-connector-registration:${IMAGE_TAG} ${AWS_ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com/debezium-connector-registration:${IMAGE_TAG}
   
   # Login to ECR
   aws ecr get-login-password --region ${AWS_REGION} | docker login --username AWS --password-stdin ${AWS_ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com
   
   # Create repository if needed
   aws ecr create-repository --repository-name debezium-connector-registration --region ${AWS_REGION} || true
   
   # Push
   docker push ${AWS_ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com/debezium-connector-registration:${IMAGE_TAG}
   ```

## How It Works

1. The Dockerfile creates an Alpine-based image with `curl` and `bash` installed
2. The `register-connector.sh` script is copied into the image as the entrypoint
3. When the ECS task runs, it executes the script with environment variables passed from Terraform
4. The script:
   - Waits for Kafka Connect to be ready
   - Checks if the connector already exists (idempotent)
   - Registers the Debezium PostgreSQL connector if it doesn't exist
   - Waits for the connector to reach RUNNING state

## Environment Variables

The script expects these environment variables (set by Terraform):
- `KAFKA_CONNECT_URL` - URL of the Kafka Connect service
- `CONNECTOR_NAME` - Name of the connector (default: "postgres-connector")
- `DB_HOSTNAME` - PostgreSQL hostname
- `DB_PORT` - PostgreSQL port
- `DB_USER` - PostgreSQL username
- `DB_PASSWORD` - PostgreSQL password
- `DB_NAME` - PostgreSQL database name

## Updating the Image

After making changes to the script:
1. Rebuild the image: `./build-and-push.sh`
2. Apply Terraform: `terraform apply` (the task will use the new image)

