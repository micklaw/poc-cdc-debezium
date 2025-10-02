#!/bin/bash

# Quick start script for the Debezium CDC PoC
# This script demonstrates the end-to-end data flow

set -e

echo "🚀 Debezium CDC PoC - Quick Demo"
echo "================================="

# Check if services are running
if ! docker ps | grep -q debezium-kafka; then
    echo "❌ Services are not running. Please run './setup.sh' first."
    exit 1
fi

echo "📊 Current Kafka topics:"
docker exec debezium-kafka kafka-topics --bootstrap-server localhost:9092 --list | grep dbserver1 || echo "No CDC topics found yet"

echo ""
echo "🔍 Checking connector status..."
if curl -s http://localhost:8083/connectors/sqlserver-cdc-connector/status >/dev/null 2>&1; then
    curl -s http://localhost:8083/connectors/sqlserver-cdc-connector/status | jq '.connector.state, .tasks[0].state'
else
    echo "Connector not deployed. Deploying now..."
    ./scripts/deploy-connector.sh
fi

echo ""
echo "📈 Generating some test data changes..."

# Generate some updates via the data seeder
docker-compose run --rm -e CUSTOMERS_COUNT=10 -e PRODUCTS_COUNT=5 -e ORDERS_COUNT=20 data-seeder

echo ""
echo "⏳ Waiting for CDC events to propagate..."
sleep 10

echo ""
echo "📋 Available Kafka topics:"
docker exec debezium-kafka kafka-topics --bootstrap-server localhost:9092 --list | grep dbserver1

echo ""
echo "📄 Sample messages from customers topic:"
echo "==========================================="
docker exec debezium-kafka kafka-console-consumer \
    --bootstrap-server localhost:9092 \
    --topic dbserver1.testdb.dbo.customers \
    --from-beginning \
    --max-messages 3 \
    --timeout-ms 5000 || echo "No messages available yet"

echo ""
echo "📁 Checking output directory:"
ls -la ./data/ 2>/dev/null || echo "Output directory not created yet"

echo ""
echo "✅ Demo completed!"
echo ""
echo "🔧 To monitor in real-time:"
echo "  • Kafka UI: http://localhost:8080"
echo "  • Watch logs: docker-compose logs -f parquet-writer"
echo ""
echo "🔄 To generate continuous changes:"
echo "  docker-compose run --rm -e CONTINUOUS_MODE=true data-seeder"