# Debezium Connector Monitor Service

Production-grade monitoring service for Debezium PostgreSQL connector that:
1. **Monitors connector registration** - Ensures the connector is registered in Kafka Connect
2. **Monitors replication slot health** - Checks PostgreSQL replication slot status and auto-fixes inactive slots
3. **Auto-registers connector** - Registers the connector if it's missing
4. **Auto-restarts connector** - Restarts the connector if it's in FAILED state
5. **Auto-fixes replication slots** - Drops inactive slots and restarts connector to recreate them

## Features

- **Continuous monitoring** - Runs in a loop, checking every 5 minutes (configurable)
- **Error handling** - Robust error handling based on past production issues:
  - Handles Kafka Connect "reading to the end of internal topics" timeout
  - Waits for long-running transactions before dropping slots
  - Retries failed operations with exponential backoff
  - Validates all operations before proceeding
- **Safe slot management** - Only drops inactive slots after a threshold period (default: 5 minutes)
- **Non-intrusive** - Does not interfere with existing Debezium services (Kafka, Kafka Connect, Kafka Consumer, Debezium connector)

## Prerequisites

- Docker installed
- AWS CLI configured with appropriate credentials
- Access to ECR repository

## Building and Pushing the Image

1. Navigate to the script directory:
```bash
cd Tusta-Devops/terraform-application/scripts/debezium-connector-monitor
```

2. Build and push the Docker image:
```bash
# Set environment variables (optional, defaults are provided)
export AWS_ACCOUNT_ID=328065812406
export AWS_REGION=ap-south-1
export IMAGE_TAG=latest

# Make the build script executable
chmod +x build-and-push.sh

# Build and push
./build-and-push.sh
```

Or manually:
```bash
docker build -t debezium-connector-monitor:latest .
docker tag debezium-connector-monitor:latest 328065812406.dkr.ecr.ap-south-1.amazonaws.com/debezium-connector-monitor:latest
aws ecr get-login-password --region ap-south-1 | docker login --username AWS --password-stdin 328065812406.dkr.ecr.ap-south-1.amazonaws.com
docker push 328065812406.dkr.ecr.ap-south-1.amazonaws.com/debezium-connector-monitor:latest
```

## Environment Variables

The service requires the following environment variables (set in Terraform):

- `KAFKA_CONNECT_URL` - Kafka Connect REST API URL (e.g., `http://kafka-connect-service.tusta.local:8083`)
- `CONNECTOR_NAME` - Name of the Debezium connector (default: `postgres-connector`)
- `DB_HOSTNAME` - PostgreSQL RDS endpoint hostname
- `DB_PORT` - PostgreSQL RDS port (default: `5432`)
- `DB_USER` - PostgreSQL username
- `DB_PASSWORD` - PostgreSQL password
- `DB_NAME` - PostgreSQL database name
- `MONITOR_INTERVAL` - Monitoring interval in seconds (default: `300` = 5 minutes)
- `SLOT_INACTIVE_THRESHOLD` - Seconds to wait before dropping inactive slot (default: `300` = 5 minutes)

## Deployment

After building and pushing the image, deploy via Terraform:

```bash
cd Tusta-Devops/terraform-application
terraform plan
terraform apply
```

## Monitoring

The service logs all operations to CloudWatch Logs:
- Log Group: `/ecs/tusta/debezium-connector-monitor`
- Logs include:
  - Connector status checks
  - Replication slot health checks
  - Auto-fix actions (registration, restart, slot drop)
  - Error messages and warnings

## How It Works

1. **Connector Registration Check**:
   - Checks if connector exists via Kafka Connect REST API
   - If missing, registers the connector with the correct configuration

2. **Connector Status Check**:
   - Monitors connector and task state (RUNNING, FAILED, etc.)
   - Restarts connector if it's in FAILED state

3. **Replication Slot Health Check**:
   - Queries PostgreSQL `pg_replication_slots` table
   - Detects inactive slots (no active_pid)
   - Tracks how long a slot has been inactive
   - Drops inactive slot after threshold period
   - Restarts connector to recreate the slot

4. **Safety Checks**:
   - Checks for long-running transactions before dropping slots
   - Waits for Kafka Connect to finish reading internal topics
   - Retries operations on transient errors

## Error Handling

The service handles common errors from past production issues:

- **Kafka Connect timeouts** - Waits and retries when Connect is reading internal topics
- **Replication slot inactive** - Tracks duration and only drops after threshold
- **Long-running transactions** - Waits before dropping slots to avoid breaking active queries
- **Network errors** - Retries with exponential backoff
- **Missing connector** - Auto-registers with correct configuration

## Service Configuration

- **CPU**: 256 (0.25 vCPU)
- **Memory**: 512 MB
- **Desired Count**: 1
- **Auto-scaling**: Disabled
- **Capacity Provider**: Private instances
- **Service Discovery**: Enabled (registers as `debezium-connector-monitor-service.tusta.local`)

## Dependencies

- **Kafka Connect** - Must be running and healthy
- **PostgreSQL RDS** - Must be accessible from ECS tasks
- **ECS Task Execution Role** - Must have permissions to pull ECR images
- **ECS Task Role** - No special permissions required (uses environment variables for DB access)

## Troubleshooting

### Service not starting
- Check CloudWatch Logs for errors
- Verify ECR image exists and is accessible
- Check ECS task execution role has ECR pull permissions

### Connector not registering
- Check Kafka Connect is healthy and ready
- Verify Kafka Connect URL is correct
- Check Kafka Connect logs for errors

### Replication slot issues
- Check PostgreSQL connection (hostname, port, credentials)
- Verify PostgreSQL user has `REPLICATION` privilege
- Check for long-running transactions blocking slot operations

### Monitor not detecting issues
- Check monitor logs for errors
- Verify environment variables are set correctly
- Check monitor interval is appropriate (default: 5 minutes)

