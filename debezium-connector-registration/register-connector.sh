#!/bin/bash
set -e

echo "=== Debezium Connector Registration ==="
echo "Script started at $(date)"
echo "Working directory: $(pwd)"

# Get environment variables
CONNECT_URL="${KAFKA_CONNECT_URL}"
CONNECTOR_NAME="${CONNECTOR_NAME}"
DB_HOSTNAME="${DB_HOSTNAME}"
DB_PORT="${DB_PORT}"
DB_USER="${DB_USER}"
DB_PASSWORD="${DB_PASSWORD}"
DB_NAME="${DB_NAME}"

echo "Environment variables:"
echo "  CONNECT_URL=${CONNECT_URL}"
echo "  CONNECTOR_NAME=${CONNECTOR_NAME}"
echo "  DB_HOSTNAME=${DB_HOSTNAME}"
echo "  DB_PORT=${DB_PORT}"
echo "  DB_NAME=${DB_NAME}"

# Validate required variables
if [ -z "$CONNECT_URL" ] || [ -z "$CONNECTOR_NAME" ] || [ -z "$DB_HOSTNAME" ]; then
  echo "ERROR: Missing required environment variables"
  exit 1
fi

# Wait for Kafka Connect to be ready (basic check)
echo "Waiting for Kafka Connect to be ready..."
i=0
while [ $i -lt 60 ]; do
  if curl -sf "${CONNECT_URL}/" >/dev/null 2>&1; then
    echo "Kafka Connect HTTP endpoint is up"
    break
  fi
  i=$((i + 1))
  echo "Waiting for Connect... ($i/60)"
  sleep 5
done

if [ $i -eq 60 ]; then
  echo "ERROR: Kafka Connect did not become ready after 60 attempts"
  exit 1
fi

# Wait for Kafka Connect to finish reading internal topics (if needed)
echo "Checking if Kafka Connect is ready to accept requests..."
# First, do a quick check (5 seconds) - if Connect is already ready, proceed immediately
QUICK_CHECK=$(curl -s -m 5 "${CONNECT_URL}/connectors" 2>&1)
QUICK_EXIT=$?

# If quick check succeeds and doesn't show "reading internal topics", Connect is ready
if [ $QUICK_EXIT -eq 0 ] && ! echo "$QUICK_CHECK" | grep -q "reading to the end of internal topics"; then
  if echo "$QUICK_CHECK" | grep -qE "^\[|^\{"; then
    echo "✅ Kafka Connect is ready (already initialized)"
  fi
else
  # Connect is still reading topics, wait for it
  echo "Kafka Connect is reading internal topics, waiting for it to finish..."
  echo "This may take 5-10 minutes after Kafka Connect starts..."
  MAX_WAIT=600  # 10 minutes
  ELAPSED=0
  INTERVAL=15

  while [ $ELAPSED -lt $MAX_WAIT ]; do
    # Use longer timeout (30 seconds) to properly detect the error
    TEST_RESPONSE=$(curl -s -m 30 "${CONNECT_URL}/connectors" 2>&1)
    EXIT_CODE=$?
    
    # Check if we got a timeout error (500 with "reading to the end of internal topics")
    if echo "$TEST_RESPONSE" | grep -q "reading to the end of internal topics"; then
      echo "Kafka Connect is still reading internal topics... (${ELAPSED}s/${MAX_WAIT}s)"
      sleep $INTERVAL
      ELAPSED=$((ELAPSED + INTERVAL))
      continue
    fi
    
    # Check if we got a valid response
    if [ $EXIT_CODE -eq 0 ]; then
      if echo "$TEST_RESPONSE" | grep -qE "^\[|^\{"; then
        echo "✅ Kafka Connect is ready to accept requests"
        break
      fi
    fi
    
    echo "Waiting for Connect to be ready... (${ELAPSED}s/${MAX_WAIT}s)"
    sleep $INTERVAL
    ELAPSED=$((ELAPSED + INTERVAL))
  done

  if [ $ELAPSED -ge $MAX_WAIT ]; then
    echo "WARNING: Kafka Connect may still be reading internal topics after ${MAX_WAIT}s, but proceeding anyway..."
    echo "The registration will retry automatically if Connect is not ready..."
  fi
fi

# Check if connector already exists
echo "Checking if connector '${CONNECTOR_NAME}' already exists..."
EXISTING=$(curl -sf "${CONNECT_URL}/connectors/${CONNECTOR_NAME}" 2>/dev/null || echo "")

# Prepare connector config (without the "name" field for PUT requests)
CONNECTOR_CONFIG=$(cat <<EOF
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "database.hostname": "${DB_HOSTNAME}",
  "database.port": "${DB_PORT}",
  "database.user": "${DB_USER}",
  "database.password": "${DB_PASSWORD}",
  "database.dbname": "${DB_NAME}",
  "database.sslmode": "require",
  "topic.prefix": "postgres-connector",
  "plugin.name": "pgoutput",
  "publication.name": "debezium_pub",
  "slot.name": "debezium_slot_2",
  "tasks.max": "1",
  "include.schema.changes": "false",
  "tombstones.on.delete": "true",
  "key.converter.schemas.enable": "false",
  "value.converter.schemas.enable": "false",
  "slot.drop.on.stop": "true",
  "heartbeat.interval.ms": "10000"
}
EOF
)

WAS_UPDATE=false
if [ -n "${EXISTING}" ]; then
  echo "Connector '${CONNECTOR_NAME}' already exists, updating configuration..."
  echo "Current status:"
  curl -s "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" 2>/dev/null || true
  
  # Update existing connector using PUT
  echo "Updating connector configuration..."
  WAS_UPDATE=true
  # Retry logic with increased timeout (120 seconds)
  RETRY_COUNT=0
  MAX_RETRIES=3
  RESPONSE=""
  while [ $RETRY_COUNT -lt $MAX_RETRIES ]; do
    RESPONSE=$(curl -s -m 120 -w "\n%{http_code}" -X PUT "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/config" \
      -H "Content-Type: application/json" \
      -d "${CONNECTOR_CONFIG}" 2>&1)
    
    TEMP_HTTP_CODE=$(echo "${RESPONSE}" | tail -n1)
    TEMP_BODY=$(echo "${RESPONSE}" | head -n -1)
    
    # Check if we got a timeout error
    if echo "$TEMP_BODY" | grep -q "reading to the end of internal topics"; then
      RETRY_COUNT=$((RETRY_COUNT + 1))
      if [ $RETRY_COUNT -lt $MAX_RETRIES ]; then
        echo "Kafka Connect still reading internal topics, retrying in 30 seconds... (attempt $RETRY_COUNT/$MAX_RETRIES)"
        sleep 30
        continue
      fi
    else
      break
    fi
  done
else
  # Register new connector
  echo "Registering new Debezium PostgreSQL connector..."
  CONNECTOR_CONFIG_WITH_NAME=$(cat <<EOF
{
  "name": "${CONNECTOR_NAME}",
  "config": ${CONNECTOR_CONFIG}
}
EOF
  )
  
  echo "Sending registration request..."
  # Retry logic with increased timeout (120 seconds)
  RETRY_COUNT=0
  MAX_RETRIES=3
  RESPONSE=""
  while [ $RETRY_COUNT -lt $MAX_RETRIES ]; do
    RESPONSE=$(curl -s -m 120 -w "\n%{http_code}" -X POST "${CONNECT_URL}/connectors" \
      -H "Content-Type: application/json" \
      -d "${CONNECTOR_CONFIG_WITH_NAME}" 2>&1)
    
    TEMP_HTTP_CODE=$(echo "${RESPONSE}" | tail -n1)
    TEMP_BODY=$(echo "${RESPONSE}" | head -n -1)
    
    # Check if we got a timeout error
    if echo "$TEMP_BODY" | grep -q "reading to the end of internal topics"; then
      RETRY_COUNT=$((RETRY_COUNT + 1))
      if [ $RETRY_COUNT -lt $MAX_RETRIES ]; then
        echo "Kafka Connect still reading internal topics, retrying in 30 seconds... (attempt $RETRY_COUNT/$MAX_RETRIES)"
        sleep 30
        continue
      fi
    else
      break
    fi
  done
fi

HTTP_CODE=$(echo "${RESPONSE}" | tail -n1)
BODY=$(echo "${RESPONSE}" | head -n -1)

echo "HTTP Code: ${HTTP_CODE}"
echo "Response: ${BODY}"

if [ "${HTTP_CODE}" != "200" ] && [ "${HTTP_CODE}" != "201" ] && [ "${HTTP_CODE}" != "204" ]; then
  echo "ERROR: Connector operation failed with HTTP ${HTTP_CODE}"
  exit 1
fi

if [ "${WAS_UPDATE}" = "true" ]; then
  echo "✅ Connector configuration updated successfully"
else
  echo "✅ Connector registered successfully"
fi

# Wait for connector to be RUNNING
echo "Waiting for connector to be RUNNING..."
i=0
while [ $i -lt 40 ]; do
  STATUS=$(curl -sf "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" 2>/dev/null || echo "")
  if [ -n "${STATUS}" ]; then
    CONNECTOR_STATE=$(echo "${STATUS}" | grep -o '"state":"[^"]*"' | head -1 | cut -d'"' -f4 || echo "")
    TASK_STATE=$(echo "${STATUS}" | grep -o '"state":"[^"]*"' | tail -1 | cut -d'"' -f4 || echo "")
    
    if [ "${CONNECTOR_STATE}" = "RUNNING" ] && [ "${TASK_STATE}" = "RUNNING" ]; then
      echo "Connector is RUNNING with tasks RUNNING"
      exit 0
    fi
    echo "Waiting... (connector: ${CONNECTOR_STATE}, task: ${TASK_STATE})"
  fi
  i=$((i + 1))
  sleep 5
done

echo "WARNING: Connector did not reach RUNNING state after wait"
curl -s "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" 2>/dev/null || true
exit 1

