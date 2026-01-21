FROM alpine:latest

# Install required tools: curl for Kafka Connect API, postgresql-client for replication slot queries, bash for scripting
RUN apk add --no-cache curl bash postgresql-client

# Copy the monitoring script
COPY monitor-connector.sh /usr/local/bin/monitor-connector.sh
RUN chmod +x /usr/local/bin/monitor-connector.sh

# Set the entrypoint
ENTRYPOINT ["/usr/local/bin/monitor-connector.sh"]

