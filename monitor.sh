#!/bin/bash

# Monitoring script for Debezium CDC PoC
# Provides real-time monitoring of the CDC pipeline

set -e

echo "📊 Debezium CDC Pipeline Monitoring"
echo "===================================="

# Function to check service health
check_service() {
    local service=$1
    local port=$2
    local endpoint=$3
    
    if curl -s -f "http://localhost:$port$endpoint" >/dev/null 2>&1; then
        echo "✅ $service (port $port) - HEALTHY"
    else
        echo "❌ $service (port $port) - UNHEALTHY"
    fi
}

# Function to get connector status
get_connector_status() {
    local status=$(curl -s http://localhost:8083/connectors/sqlserver-cdc-connector/status 2>/dev/null)
    if [ $? -eq 0 ]; then
        local connector_state=$(echo "$status" | jq -r '.connector.state' 2>/dev/null)
        local task_state=$(echo "$status" | jq -r '.tasks[0].state' 2>/dev/null)
        echo "🔗 Connector: $connector_state | Task: $task_state"
    else
        echo "❌ Connector: UNREACHABLE"
    fi
}

# Function to count messages in topics
count_topic_messages() {
    local topic=$1
    local count=$(docker exec debezium-kafka kafka-run-class kafka.tools.GetOffsetShell \
        --broker-list localhost:9092 \
        --topic "$topic" 2>/dev/null | awk -F':' '{sum += $3} END {print sum}' 2>/dev/null || echo "0")
    echo "$count"
}

while true; do
    clear
    echo "📊 Debezium CDC Pipeline Monitoring"
    echo "===================================="
    echo "📅 $(date)"
    echo ""
    
    echo "🏥 Service Health:"
    check_service "Kafka" "9092" ""
    check_service "Schema Registry" "8081" "/subjects"
    check_service "Kafka Connect" "8083" "/"
    check_service "Kafka UI" "8080" ""
    echo ""
    
    echo "🔗 Debezium Connector:"
    get_connector_status
    echo ""
    
    echo "📈 Topic Message Counts:"
    for topic in $(docker exec debezium-kafka kafka-topics --bootstrap-server localhost:9092 --list 2>/dev/null | grep dbserver1 | head -4); do
        count=$(count_topic_messages "$topic")
        echo "   $topic: $count messages"
    done
    echo ""
    
    echo "🐳 Container Status:"
    docker-compose ps --format "table {{.Name}}\t{{.State}}\t{{.Ports}}" | grep -E "(Name|debezium-)"
    echo ""
    
    echo "💾 Output Directory:"
    if [ -d "./data" ]; then
        du -sh ./data/* 2>/dev/null || echo "   No data files yet"
    else
        echo "   Output directory not created yet"
    fi
    echo ""
    
    echo "Press Ctrl+C to exit monitoring..."
    sleep 10
done