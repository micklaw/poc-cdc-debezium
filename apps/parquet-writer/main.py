import os
import json
import logging
import signal
import sys
import time
from datetime import datetime
from typing import Dict, Any, List
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from kafka import KafkaConsumer
from pythonjsonlogger import jsonlogger

# Configure structured logging
logger = logging.getLogger(__name__)
logHandler = logging.StreamHandler()
formatter = jsonlogger.JsonFormatter()
logHandler.setFormatter(formatter)
logger.addHandler(logHandler)
logger.setLevel(logging.INFO)

@dataclass
class Config:
    """Application configuration"""
    kafka_bootstrap_servers: str = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    consumer_group: str = os.getenv('CONSUMER_GROUP', 'parquet-writer-group')
    output_path: str = os.getenv('OUTPUT_PATH', '/data/parquet')
    
    # Processing configuration
    batch_size: int = int(os.getenv('BATCH_SIZE', '100'))
    batch_timeout: int = int(os.getenv('BATCH_TIMEOUT', '30'))  # seconds
    
    # Topic configuration
    topic_prefix: str = os.getenv('TOPIC_PREFIX', 'dbserver1')
    
    @property
    def topics(self) -> List[str]:
        """Get list of CDC topics to consume"""
        return [
            f"{self.topic_prefix}.testdb.dbo.customers",
            f"{self.topic_prefix}.testdb.dbo.products", 
            f"{self.topic_prefix}.testdb.dbo.orders",
            f"{self.topic_prefix}.testdb.dbo.order_items"
        ]


class ParquetWriter:
    """Handles writing CDC data to Parquet files"""
    
    def __init__(self, config: Config):
        self.config = config
        self.output_path = Path(config.output_path)
        self.output_path.mkdir(parents=True, exist_ok=True)
        
        # Message buffers per table
        self.buffers = {}
        self.last_flush = {}
        
    def _get_table_name(self, topic: str) -> str:
        """Extract table name from Kafka topic"""
        # dbserver1.testdb.dbo.customers -> customers
        parts = topic.split('.')
        return parts[-1] if len(parts) >= 4 else topic
    
    def _process_message(self, message) -> Dict[str, Any]:
        """Process a single CDC message into a flat record"""
        try:
            payload = message.value
            if not payload:
                return None
            
            # The message is already transformed by ExtractNewRecordState
            # so it's a flat record with CDC metadata included
            record = dict(payload)
            
            # Add additional ingestion metadata
            record.update({
                '__ingestion_time': int(time.time() * 1000),
                '__topic': message.topic,
                '__partition': message.partition,
                '__offset': message.offset
            })
            
            return record
            
        except Exception as e:
            logger.error("Failed to process message", extra={
                'topic': message.topic,
                'error': str(e)
            })
            return None
    
    def add_record(self, topic: str, record: Dict[str, Any]):
        """Add a record to the buffer for a table"""
        table_name = self._get_table_name(topic)
        
        if table_name not in self.buffers:
            self.buffers[table_name] = []
            self.last_flush[table_name] = time.time()
        
        self.buffers[table_name].append(record)
        
        # Check if we should flush
        should_flush = (
            len(self.buffers[table_name]) >= self.config.batch_size or
            time.time() - self.last_flush[table_name] >= self.config.batch_timeout
        )
        
        if should_flush:
            self.flush_table(table_name)
    
    def flush_table(self, table_name: str):
        """Flush buffered records to Parquet file"""
        if table_name not in self.buffers or not self.buffers[table_name]:
            return
        
        try:
            records = self.buffers[table_name].copy()
            self.buffers[table_name].clear()
            self.last_flush[table_name] = time.time()
            
            # Convert to DataFrame
            df = pd.DataFrame(records)
            
            # Create table directory
            table_dir = self.output_path / table_name
            table_dir.mkdir(parents=True, exist_ok=True)
            
            # Generate filename with timestamp
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S_%f')
            filename = f"{table_name}_{timestamp}.parquet"
            file_path = table_dir / filename
            
            # Write to Parquet
            df.to_parquet(file_path, index=False, engine='pyarrow')
            
            logger.info("Wrote records to Parquet file", extra={
                'table': table_name,
                'records': len(records),
                'file': str(file_path),
                'size_mb': file_path.stat().st_size / 1024 / 1024
            })
            
        except Exception as e:
            logger.error("Failed to flush records", extra={
                'table': table_name,
                'records': len(self.buffers.get(table_name, [])),
                'error': str(e)
            })
            # Put records back on failure
            if table_name in self.buffers:
                self.buffers[table_name] = records + self.buffers[table_name]
    
    def flush_all(self):
        """Flush all buffered records"""
        for table_name in list(self.buffers.keys()):
            self.flush_table(table_name)


class KafkaParquetConsumer:
    """Kafka consumer that writes CDC events to Parquet files"""
    
    def __init__(self, config: Config):
        self.config = config
        self.consumer = None
        self.writer = ParquetWriter(config)
        self.running = True
        
        # Setup signal handlers
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals"""
        logger.info("Received shutdown signal", extra={'signal': signum})
        self.running = False
    
    def _setup_consumer(self):
        """Setup Kafka consumer"""
        try:
            self.consumer = KafkaConsumer(
                *self.config.topics,
                bootstrap_servers=self.config.kafka_bootstrap_servers,
                group_id=self.config.consumer_group,
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                value_deserializer=lambda x: json.loads(x.decode('utf-8')) if x else None,
                consumer_timeout_ms=10000  # 10 second timeout
            )
            
            logger.info("Kafka consumer initialized", extra={
                'topics': self.config.topics,
                'group_id': self.config.consumer_group,
                'bootstrap_servers': self.config.kafka_bootstrap_servers
            })
            
        except Exception as e:
            logger.error("Failed to setup Kafka consumer", extra={
                'error': str(e),
                'bootstrap_servers': self.config.kafka_bootstrap_servers
            })
            raise
    
    def run(self):
        """Main processing loop"""
        try:
            self._setup_consumer()
            
            logger.info("Starting CDC to Parquet processing", extra={
                'topics': self.config.topics,
                'output_path': self.config.output_path,
                'batch_size': self.config.batch_size
            })
            
            while self.running:
                try:
                    # Poll for messages
                    message_batch = self.consumer.poll(timeout_ms=1000)
                    
                    if not message_batch:
                        # No messages - check for timeout-based flushes
                        current_time = time.time()
                        for table_name, last_flush_time in self.writer.last_flush.items():
                            if (current_time - last_flush_time >= self.config.batch_timeout and 
                                self.writer.buffers.get(table_name)):
                                self.writer.flush_table(table_name)
                        continue
                    
                    # Process messages
                    message_count = 0
                    for topic_partition, messages in message_batch.items():
                        for message in messages:
                            if not self.running:
                                break
                            
                            record = self.writer._process_message(message)
                            if record:
                                self.writer.add_record(message.topic, record)
                                message_count += 1
                    
                    if message_count > 0:
                        logger.debug("Processed message batch", extra={
                            'messages': message_count
                        })
                        
                except Exception as e:
                    logger.error("Error in processing loop", extra={
                        'error': str(e)
                    })
                    time.sleep(5)  # Back off on errors
            
        except KeyboardInterrupt:
            logger.info("Received keyboard interrupt")
        finally:
            self._cleanup()
    
    def _cleanup(self):
        """Cleanup resources"""
        logger.info("Shutting down Kafka to Parquet consumer")
        
        # Flush remaining buffers
        self.writer.flush_all()
        
        # Close consumer
        if self.consumer:
            self.consumer.close()
            logger.info("Kafka consumer closed")
        
        logger.info("Shutdown complete")


def main():
    """Application entry point"""
    try:
        config = Config()
        logger.info("Starting Kafka to Parquet Writer", extra={
            'topics': config.topics,
            'output_path': config.output_path,
            'consumer_group': config.consumer_group
        })
        
        consumer = KafkaParquetConsumer(config)
        consumer.run()
        
    except KeyboardInterrupt:
        logger.info("Application interrupted by user")
        sys.exit(0)
    except Exception as e:
        logger.error("Application failed", extra={'error': str(e)})
        sys.exit(1)


if __name__ == "__main__":
    main()