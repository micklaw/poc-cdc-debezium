<!-- 
Sync Impact Report:
- Version change: Initial → 1.0.0
- List of modified principles: All placeholder principles replaced with Debezium CDC PoC specific principles
- Added sections: Technology Stack Requirements, Development Workflow
- Removed sections: None
- Templates requiring updates: ✅ constitution.md updated
- Follow-up TODOs: None - all placeholders resolved
-->

# Debezium CDC PoC Constitution

## Core Principles

### I. Container-First Architecture

Every component MUST run in Docker containers with docker-compose orchestration. All services MUST be containerized for reproducible deployments. Configuration MUST be externalized via environment variables. No local installation dependencies beyond Docker and docker-compose.

### II. CDC-First Data Pipeline (NON-NEGOTIABLE)

All data movement MUST use Change Data Capture via Debezium. Direct database polling or batch exports are prohibited. Real-time streaming is mandatory. All database changes MUST be captured as events and published to Kafka topics.

### III. Event-Driven Processing

Data transformation MUST be event-driven through Kafka consumers. No batch processing systems like Spark. Consumers MUST process one record at a time. Parallelism achieved through topic partitioning and consumer groups.

### IV. Open Table Format Storage

Parquet files MUST use open table formats (Apache Iceberg or Delta Lake). Raw parquet without table format is prohibited. Schema evolution MUST be supported. Time-travel queries MUST be possible.

### V. Observability and Monitoring

All components MUST emit structured logs. Kafka lag monitoring is mandatory. Database replication lag MUST be tracked. All errors MUST be logged with correlation IDs for tracing across the pipeline.

## Technology Stack Requirements

**Database**: MS SQL Server with CDC enabled  
**Message Broker**: Apache Kafka with Schema Registry  
**CDC Tool**: Debezium SQL Server Connector  
**Storage Format**: Apache Parquet with Apache Iceberg table format  
**Container Runtime**: Docker and docker-compose  
**Programming Language**: Python 3.11+ for custom applications  

No Spark, no batch processing frameworks, no proprietary formats.

## Development Workflow

**Setup**: All services MUST start with single `docker-compose up` command  
**Testing**: Integration tests MUST verify end-to-end data flow  
**Data Seeding**: Automated SQL scripts for test data generation  
**Schema Management**: Schema Registry for Kafka message schemas  
**Error Handling**: Dead letter topics for failed message processing  

## Governance

This constitution supersedes all technical decisions. Any deviation requires explicit justification and amendment. All components MUST verify compliance with these principles. Complexity MUST be minimized - prefer simple, composable solutions over monolithic frameworks.

**Version**: 1.0.0 | **Ratified**: 2025-10-02 | **Last Amended**: 2025-10-02
