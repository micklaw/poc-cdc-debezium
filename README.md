# Debezium CDC to Parquet PoC

A complete Proof of Concept demonstrating Change Data Capture (CDC) from MS SQL Server to Parquet files using Debezium, Kafka, and Apache Iceberg.

## Architecture

```text
MS SQL Server → Debezium → Kafka → Parquet Writer → Apache Iceberg Tables
      ↑                                    ↓
  Data Seeder                         Parquet Files
```

## Features

- **Real-time CDC**: Captures all database changes in real-time using Debezium
- **Container-first**: Everything runs in Docker containers
- **Open table format**: Uses Apache Iceberg for schema evolution and time-travel queries  
- **Event-driven**: No batch processing - all data flows through Kafka events
- **Observability**: Structured logging and monitoring through Kafka UI
- **Sample data**: Automated data seeding with realistic business entities

## Quick Start

### Prerequisites

- Docker and docker-compose
- curl and jq (for setup scripts)
- 8GB+ RAM recommended

### 1. Setup and Run

```bash
# Clone and navigate to the project
git clone <repository-url>
cd debezium

# Run the complete setup (takes 5-10 minutes)
./setup.sh
```

### 2. Verify the Pipeline

```bash
# Run the demo to see data flowing through the pipeline
./demo.sh
```

### 3. Monitor the System

- **Kafka UI**: <http://localhost:8080> - Monitor topics, messages, and connectors
- **SQL Server**: Connect to `localhost:1433` with sa/Password123!
- **Output**: Check `./data/iceberg/` for generated Parquet files

## Services

| Service | Port | Description |
|---------|------|-------------|
| SQL Server | 1433 | Source database with CDC enabled |
| Kafka | 9092 | Message broker for CDC events |
| Schema Registry | 8081 | Manages Kafka message schemas |
| Kafka Connect | 8083 | Runs Debezium connectors |
| Kafka UI | 8080 | Web interface for monitoring |

## Data Model

The PoC uses a simple e-commerce data model:

- **customers**: Customer information
- **products**: Product catalog  
- **orders**: Customer orders
- **order_items**: Individual line items

All tables have CDC enabled and changes flow to corresponding Kafka topics.

## Configuration

### Environment Variables

- `CUSTOMERS_COUNT`: Number of customers to generate (default: 1000)
- `PRODUCTS_COUNT`: Number of products to generate (default: 100)  
- `ORDERS_COUNT`: Number of orders to generate (default: 2000)
- `CONTINUOUS_MODE`: Enable continuous data updates (default: false)
- `UPDATE_INTERVAL`: Seconds between updates in continuous mode (default: 30)

### Continuous Data Generation

```bash
# Run data seeder in continuous mode to generate ongoing changes
docker-compose run --rm -e CONTINUOUS_MODE=true data-seeder
```

## Useful Commands

### Monitor CDC Events

```bash
# List all CDC topics
docker exec debezium-kafka kafka-topics --bootstrap-server localhost:9092 --list | grep dbserver1

# Consume messages from a specific topic
docker exec debezium-kafka kafka-console-consumer \
    --bootstrap-server localhost:9092 \
    --topic dbserver1.dbo.customers \
    --from-beginning
```

### Check Connector Status

```bash
# View all connectors
curl http://localhost:8083/connectors

# Check specific connector status
curl http://localhost:8083/connectors/sqlserver-cdc-connector/status | jq
```

### View Service Logs

```bash
# View all logs
docker-compose logs -f

# View specific service logs
docker-compose logs -f parquet-writer
docker-compose logs -f connect
```

## Architecture Details

### Debezium Configuration

- **Connector**: SQL Server CDC connector
- **Snapshot mode**: Initial snapshot + ongoing changes
- **Transform**: ExtractNewRecordState to flatten CDC events
- **Topics**: One topic per table (dbserver1.dbo.{table_name})

### Parquet Writer

- **Consumer**: Kafka consumer processing CDC events
- **Format**: Apache Iceberg table format
- **Batching**: Configurable batch size and timeout
- **Schema**: Auto-inferred from first message, supports evolution

### Data Seeding

- **Initial load**: Configurable number of records per table
- **Continuous mode**: Ongoing updates simulating real-world changes
- **Operations**: INSERT, UPDATE, DELETE across all tables
- **Realistic data**: Uses Faker library for meaningful test data

## Troubleshooting

### Services not starting

```bash
# Check service health
docker-compose ps

# View startup logs
docker-compose logs <service-name>

# Restart specific service
docker-compose restart <service-name>
```

### No CDC events appearing

1. Verify SQL Server Agent is running
2. Check if CDC is enabled on database and tables
3. Verify connector is in RUNNING state
4. Check Kafka Connect logs for errors

### Parquet files not created

1. Verify Kafka consumer is running and consuming messages
2. Check output directory permissions
3. Review parquet-writer logs for errors

## Cleanup

```bash
# Stop all services and remove volumes
docker-compose down -v

# Remove generated data
rm -rf ./data/
```

## Development

The project follows the constitution principles defined in `.specify/memory/constitution.md`:

- Container-first architecture
- CDC-first data pipeline  
- Event-driven processing
- Open table format storage
- Comprehensive observability

## License

MIT License
