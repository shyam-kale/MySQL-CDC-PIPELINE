#!/usr/bin/env bash
# register-connector.sh
#
# NOT USED in the current architecture.
# Debezium runs in embedded mode inside the Java consumer (Spring Boot).
# This script is kept only as a reference for migrating back to Kafka Connect.
#
# To use Kafka Connect instead:
#   1. Re-add kafka / zookeeper / kafka-connect services to docker-compose.yml
#   2. Update DebeziumEngineService.java to remove the embedded engine
#   3. Run this script against the Kafka Connect REST API (port 8083)

CONNECT_URL="${KAFKA_CONNECT_URL:-http://kafka-connect:8083}"
CONNECTOR_CONFIG="$(dirname "$0")/connector-config.json"

echo "Registering connector at ${CONNECT_URL} …"
curl -s -X POST \
  -H "Content-Type: application/json" \
  --data "@${CONNECTOR_CONFIG}" \
  "${CONNECT_URL}/connectors"
