#!/bin/bash

# Debezium CDC PoC Setup Script
# This script sets up and runs the complete Debezium CDC to Parquet pipeline

set -e

echo "🚀 Starting Debezium CDC PoC Setup"
echo "=================================="

# Check prerequisites
echo "📋 Checking prerequisites..."

if ! command -v docker &> /dev/null; then
    echo "❌ Docker is not installed. Please install Docker first."
    exit 1
fi

if ! command -v docker-compose &> /dev/null; then
    echo "❌ docker-compose is not installed. Please install docker-compose first."
    exit 1
fi

if ! command -v curl &> /dev/null; then
    echo "❌ curl is not installed. Please install curl first."
    exit 1
fi

if ! command -v jq &> /dev/null; then
    echo "⚠️  jq is not installed. Installing jq for JSON processing..."
    # Try to install jq based on OS
    if [[ "$OSTYPE" == "darwin"* ]]; then
        if command -v brew &> /dev/null; then
            brew install jq
        else
            echo "❌ Please install jq manually or install Homebrew first"
            exit 1
        fi
    elif [[ "$OSTYPE" == "linux"* ]]; then
        sudo apt-get update && sudo apt-get install -y jq
    else
        echo "❌ Please install jq manually for your operating system"
        exit 1
    fi
fi

echo "✅ Prerequisites check completed"

# Function to wait for service health
wait_for_service() {
    local service_name=$1
    local health_check=$2
    local max_attempts=60
    local attempt=1

    echo "⏳ Waiting for $service_name to be ready..."
    
    while [ $attempt -le $max_attempts ]; do
        if eval $health_check &> /dev/null; then
            echo "✅ $service_name is ready!"
            return 0
        fi
        
        echo "   Attempt $attempt/$max_attempts - $service_name not ready yet..."
        sleep 10
        ((attempt++))
    done
    
    echo "❌ $service_name failed to start within timeout"
    return 1
}

# Stop any existing containers
echo "🧹 Cleaning up existing containers..."
docker-compose down -v 2>/dev/null || true

# Start infrastructure services
echo "🏗️  Starting infrastructure services..."
docker-compose up -d sqlserver zookeeper kafka schema-registry connect kafka-ui

# Wait for services to be ready
wait_for_service "SQL Server" "docker exec debezium-sqlserver /opt/mssql-tools/bin/sqlcmd -S localhost -U sa -P 'Password123!' -Q 'SELECT 1'"
wait_for_service "Kafka" "docker exec debezium-kafka kafka-topics --bootstrap-server localhost:9092 --list"
wait_for_service "Schema Registry" "curl -f http://localhost:8081/subjects"
wait_for_service "Kafka Connect" "curl -f http://localhost:8083/"

echo "🗄️  Setting up database and seeding data..."
docker-compose run --rm data-seeder

echo "🔗 Deploying Debezium connector..."
./scripts/deploy-connector.sh

echo "📊 Starting Parquet writer..."
docker-compose up -d parquet-writer

echo ""
echo "🎉 Debezium CDC PoC setup completed successfully!"
echo "=============================================="
echo ""
echo "📋 Service Status:"
echo "  • SQL Server:      http://localhost:1433"
echo "  • Kafka UI:        http://localhost:8080"
echo "  • Kafka Connect:   http://localhost:8083"
echo "  • Schema Registry: http://localhost:8081"
echo ""
echo "📁 Data will be written to: ./data/iceberg/"
echo ""
echo "🔍 Useful commands:"
echo "  • Check connector status: curl http://localhost:8083/connectors/sqlserver-cdc-connector/status"
echo "  • View Kafka topics: docker exec debezium-kafka kafka-topics --bootstrap-server localhost:9092 --list"
echo "  • View logs: docker-compose logs -f <service-name>"
echo ""
echo "💡 To generate continuous data changes:"
echo "  docker-compose run --rm -e CONTINUOUS_MODE=true data-seeder"
echo ""
echo "⏹️  To stop all services:"
echo "  docker-compose down"