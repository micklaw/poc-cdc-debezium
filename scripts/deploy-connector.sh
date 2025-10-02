#!/bin/bash

# Script to deploy the Debezium SQL Server CDC connector

set -e

CONNECT_URL="http://localhost:8083"
CONNECTOR_CONFIG_FILE="./connector-config/sqlserver-cdc-connector.json"

echo "Waiting for Kafka Connect to be ready..."
until curl -f -s "$CONNECT_URL/" > /dev/null 2>&1; do
    echo "Kafka Connect is not ready yet. Waiting 10 seconds..."
    sleep 10
done

echo "Kafka Connect is ready. Deploying connector..."

# Check if connector already exists
if curl -f -s "$CONNECT_URL/connectors/sqlserver-cdc-connector" > /dev/null 2>&1; then
    echo "Connector already exists. Updating configuration..."
    curl -X PUT \
         -H "Content-Type: application/json" \
         -d @"$CONNECTOR_CONFIG_FILE" \
         "$CONNECT_URL/connectors/sqlserver-cdc-connector/config"
else
    echo "Creating new connector..."
    curl -X POST \
         -H "Content-Type: application/json" \
         -d @"$CONNECTOR_CONFIG_FILE" \
         "$CONNECT_URL/connectors"
fi

echo "Checking connector status..."
sleep 5
curl -s "$CONNECT_URL/connectors/sqlserver-cdc-connector/status" | jq '.'

echo "Connector deployment completed!"