FROM alpine:latest

# Install curl and required tools
RUN apk add --no-cache curl bash

# Copy the registration script
COPY register-connector.sh /usr/local/bin/register-connector.sh
RUN chmod +x /usr/local/bin/register-connector.sh

# Set the entrypoint
ENTRYPOINT ["/usr/local/bin/register-connector.sh"]

