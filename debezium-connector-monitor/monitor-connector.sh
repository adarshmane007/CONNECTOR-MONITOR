#!/bin/bash
set -e

# Error handling: trap to log errors before exit
trap 'echo "ERROR: Script failed at line $LINENO. Command: $BASH_COMMAND"' ERR

echo "=== Debezium Connector Monitor Service ==="
echo "Started at $(date)"

# Get environment variables
CONNECT_URL="${KAFKA_CONNECT_URL:-http://kafka-connect-service.tusta.local:8083}"
CONNECTOR_NAME="${CONNECTOR_NAME:-postgres-connector}"
DB_HOSTNAME="${DB_HOSTNAME}"
DB_PORT="${DB_PORT:-5432}"
DB_USER="${DB_USER}"
DB_PASSWORD="${DB_PASSWORD}"
DB_NAME="${DB_NAME}"
MONITOR_INTERVAL="${MONITOR_INTERVAL:-300}"  # Default: 5 minutes
SLOT_INACTIVE_THRESHOLD="${SLOT_INACTIVE_THRESHOLD:-300}"  # Default: 5 minutes before dropping inactive slot

echo "Configuration:"
echo "  CONNECT_URL=${CONNECT_URL}"
echo "  CONNECTOR_NAME=${CONNECTOR_NAME}"
echo "  DB_HOSTNAME=${DB_HOSTNAME}"
echo "  DB_PORT=${DB_PORT}"
echo "  DB_NAME=${DB_NAME}"
echo "  MONITOR_INTERVAL=${MONITOR_INTERVAL}s"
echo "  SLOT_INACTIVE_THRESHOLD=${SLOT_INACTIVE_THRESHOLD}s"

# Validate required variables
if [ -z "$DB_HOSTNAME" ] || [ -z "$DB_USER" ] || [ -z "$DB_PASSWORD" ] || [ -z "$DB_NAME" ]; then
  echo "ERROR: Missing required environment variables (DB_HOSTNAME, DB_USER, DB_PASSWORD, DB_NAME)"
  exit 1
fi

# Function to check if Kafka Connect is ready
check_kafka_connect_ready() {
  local max_attempts=10
  local attempt=0
  
  while [ $attempt -lt $max_attempts ]; do
    if curl -sf -m 10 "${CONNECT_URL}/" >/dev/null 2>&1; then
      # Check if Connect is reading internal topics
      local response=$(curl -s -m 10 "${CONNECT_URL}/connectors" 2>&1 || echo "")
      if echo "$response" | grep -q "reading to the end of internal topics"; then
        echo "⚠️  Kafka Connect is still reading internal topics, waiting..."
        attempt=$((attempt + 1))
        sleep 10
        continue
      fi
      return 0
    fi
    attempt=$((attempt + 1))
    sleep 5
  done
  
  echo "⚠️  WARNING: Kafka Connect may not be fully ready"
  return 1
}

# Function to check if connector exists
check_connector_exists() {
  local status=$(curl -sf -m 30 "${CONNECT_URL}/connectors/${CONNECTOR_NAME}" 2>/dev/null || echo "")
  if [ -n "$status" ]; then
    return 0
  else
    return 1
  fi
}

# Function to get connector status
get_connector_status() {
  local status=$(curl -sf -m 30 "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" 2>/dev/null || echo "")
  if [ -z "$status" ]; then
    echo "UNKNOWN"
    return
  fi
  
  local connector_state=$(echo "$status" | grep -o '"state":"[^"]*"' | head -1 | cut -d'"' -f4 || echo "UNKNOWN")
  echo "$connector_state"
}

# Function to get task status
get_task_status() {
  local status=$(curl -sf -m 30 "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" 2>/dev/null || echo "")
  if [ -z "$status" ]; then
    echo "UNKNOWN"
    return
  fi
  
  # Extract task state (last occurrence of "state" in tasks array)
  local task_state=$(echo "$status" | grep -o '"state":"[^"]*"' | tail -1 | cut -d'"' -f4 || echo "UNKNOWN")
  echo "$task_state"
}

# Function to register connector
register_connector() {
  echo "📝 Registering connector '${CONNECTOR_NAME}'..."
  
  # Prepare connector config
  local connector_config=$(cat <<EOF
{
  "name": "${CONNECTOR_NAME}",
  "config": {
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
}
EOF
)
  
  local retry_count=0
  local max_retries=3
  
  while [ $retry_count -lt $max_retries ]; do
    local response=$(curl -s -m 120 -w "\n%{http_code}" -X POST "${CONNECT_URL}/connectors" \
      -H "Content-Type: application/json" \
      -d "${connector_config}" 2>&1)
    
    local http_code=$(echo "$response" | tail -n1)
    local body=$(echo "$response" | head -n -1)
    
    if [ "$http_code" = "201" ] || [ "$http_code" = "200" ]; then
      echo "✅ Connector registered successfully"
      return 0
    elif echo "$body" | grep -q "reading to the end of internal topics"; then
      retry_count=$((retry_count + 1))
      if [ $retry_count -lt $max_retries ]; then
        echo "⚠️  Kafka Connect still reading internal topics, retrying in 30s... (attempt $retry_count/$max_retries)"
        sleep 30
        continue
      fi
    else
      echo "❌ Failed to register connector: HTTP $http_code - $body"
      return 1
    fi
  done
  
  echo "❌ Failed to register connector after $max_retries attempts"
  return 1
}

# Function to restart connector
restart_connector() {
  echo "🔄 Restarting connector '${CONNECTOR_NAME}'..."
  local response=$(curl -s -m 30 -w "\n%{http_code}" -X POST "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/restart" 2>&1)
  local http_code=$(echo "$response" | tail -n1)
  
  if [ "$http_code" = "204" ] || [ "$http_code" = "200" ]; then
    echo "✅ Connector restart initiated"
    return 0
  else
    echo "⚠️  Connector restart returned HTTP $http_code"
    return 1
  fi
}

# Function to check replication slot status
check_replication_slot() {
  local slot_name="debezium_slot_2"
  
  # Use PGPASSWORD environment variable for psql authentication
  export PGPASSWORD="${DB_PASSWORD}"
  
  # Query replication slot status
  local query="SELECT slot_name, active, active_pid, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) as lag FROM pg_replication_slots WHERE slot_name = '${slot_name}';"
  
  local result=$(psql -h "${DB_HOSTNAME}" -p "${DB_PORT}" -U "${DB_USER}" -d "${DB_NAME}" -t -A -F'|' -c "${query}" 2>&1)
  local exit_code=$?
  
  unset PGPASSWORD
  
  if [ $exit_code -ne 0 ]; then
    echo "⚠️  WARNING: Failed to query replication slot: $result"
    return 2  # Error querying
  fi
  
  if [ -z "$result" ] || [ "$result" = "" ]; then
    echo "ℹ️  Replication slot '${slot_name}' does not exist"
    return 1  # Slot doesn't exist
  fi
  
  # Parse result: slot_name|active|active_pid|lag
  local active=$(echo "$result" | cut -d'|' -f2 | tr -d ' ')
  local active_pid=$(echo "$result" | cut -d'|' -f3 | tr -d ' ')
  
  if [ "$active" = "f" ] || [ "$active" = "false" ]; then
    echo "⚠️  Replication slot '${slot_name}' is INACTIVE (active_pid: ${active_pid})"
    return 0  # Slot exists but inactive
  else
    echo "✅ Replication slot '${slot_name}' is ACTIVE (active_pid: ${active_pid})"
    return 3  # Slot is active (good)
  fi
}

# Function to drop replication slot
drop_replication_slot() {
  local slot_name="debezium_slot_2"
  echo "🗑️  Dropping replication slot '${slot_name}'..."
  
  export PGPASSWORD="${DB_PASSWORD}"
  
  local result=$(psql -h "${DB_HOSTNAME}" -p "${DB_PORT}" -U "${DB_USER}" -d "${DB_NAME}" -t -c "SELECT pg_drop_replication_slot('${slot_name}');" 2>&1)
  local exit_code=$?
  
  unset PGPASSWORD
  
  if [ $exit_code -eq 0 ]; then
    echo "✅ Replication slot dropped successfully"
    return 0
  else
    echo "❌ Failed to drop replication slot: $result"
    return 1
  fi
}

# Function to check for long-running transactions
check_long_running_transactions() {
  export PGPASSWORD="${DB_PASSWORD}"
  
  local query="SELECT count(*) FROM pg_stat_activity WHERE state != 'idle' AND now() - query_start > interval '5 minutes';"
  local count=$(psql -h "${DB_HOSTNAME}" -p "${DB_PORT}" -U "${DB_USER}" -d "${DB_NAME}" -t -A -c "${query}" 2>&1 | tr -d ' ')
  
  unset PGPASSWORD
  
  if [ -z "$count" ] || [ "$count" = "" ]; then
    return 1  # Error querying
  fi
  
  if [ "$count" -gt 0 ]; then
    echo "⚠️  WARNING: Found $count long-running transactions (>5 minutes)"
    return 0  # Has long-running transactions
  else
    return 1  # No long-running transactions
  fi
}

# Main monitoring loop
echo "Starting monitoring loop (interval: ${MONITOR_INTERVAL}s)..."
echo ""

SLOT_INACTIVE_START_TIME=""

while true; do
  echo "=========================================="
  echo "Monitor check at $(date)"
  echo "=========================================="
  
  # Check 1: Kafka Connect readiness
  if ! check_kafka_connect_ready; then
    echo "⏭️  Skipping checks - Kafka Connect not ready"
    sleep $MONITOR_INTERVAL
    continue
  fi
  
  # Check 2: Connector registration
  if ! check_connector_exists; then
    echo "❌ Connector '${CONNECTOR_NAME}' does not exist"
    if register_connector; then
      echo "✅ Connector registered, waiting for it to start..."
      sleep 30
      continue
    else
      echo "❌ Failed to register connector, will retry in next cycle"
      sleep $MONITOR_INTERVAL
      continue
    fi
  fi
  
  # Check 3: Connector and task status
  connector_state=$(get_connector_status)
  task_state=$(get_task_status)
  
  echo "Connector status: ${connector_state}"
  echo "Task status: ${task_state}"
  
  # Check 4: Replication slot health
  # Call function and capture exit code (disable set -e and ERR trap since function returns intentional codes)
  set +e
  trap '' ERR  # Temporarily disable ERR trap
  check_replication_slot
  slot_exit_code=$?
  trap 'echo "ERROR: Script failed at line $LINENO. Command: $BASH_COMMAND"' ERR  # Re-enable ERR trap
  set -e
  
  # Handle replication slot issues
  if [ $slot_exit_code -eq 0 ]; then
    # Slot exists but is inactive
    if [ -z "$SLOT_INACTIVE_START_TIME" ]; then
      SLOT_INACTIVE_START_TIME=$(date +%s)
      echo "⏱️  Started tracking inactive slot at $(date)"
    else
      current_time=$(date +%s)
      inactive_duration=$((current_time - SLOT_INACTIVE_START_TIME))
      
      echo "⏱️  Slot has been inactive for ${inactive_duration}s (threshold: ${SLOT_INACTIVE_THRESHOLD}s)"
      
      if [ $inactive_duration -ge $SLOT_INACTIVE_THRESHOLD ]; then
        echo "🔧 Slot has been inactive for ${inactive_duration}s, attempting to fix..."
        
        # Check for long-running transactions first
        if check_long_running_transactions; then
          echo "⚠️  Long-running transactions detected, waiting before dropping slot..."
          SLOT_INACTIVE_START_TIME=""  # Reset counter
          sleep $MONITOR_INTERVAL
          continue
        fi
        
        # Drop the slot
        if drop_replication_slot; then
          echo "✅ Slot dropped, restarting connector..."
          restart_connector
          SLOT_INACTIVE_START_TIME=""  # Reset counter
          sleep 30  # Wait a bit before next check
          continue
        else
          echo "❌ Failed to drop slot, will retry in next cycle"
        fi
      fi
    fi
  elif [ $slot_exit_code -eq 1 ]; then
    # Slot doesn't exist - this is OK, connector will create it
    echo "ℹ️  Slot doesn't exist yet (connector will create it)"
    SLOT_INACTIVE_START_TIME=""  # Reset counter
  elif [ $slot_exit_code -eq 3 ]; then
    # Slot is active - everything is good
    echo "✅ Slot is active - connector is healthy"
    SLOT_INACTIVE_START_TIME=""  # Reset counter
  else
    # Error querying slot
    echo "⚠️  Could not query slot status, will retry in next cycle"
  fi
  
  # Check 5: If connector/task is not RUNNING, try restart
  if [ "$connector_state" != "RUNNING" ] || [ "$task_state" != "RUNNING" ]; then
    if [ "$connector_state" = "FAILED" ] || [ "$task_state" = "FAILED" ]; then
      echo "⚠️  Connector or task is FAILED, attempting restart..."
      restart_connector
      sleep 30
      continue
    fi
  fi
  
  echo "✅ All checks passed - connector is healthy"
  echo ""
  
  # Sleep until next check
  sleep $MONITOR_INTERVAL
done

