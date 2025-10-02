import os
import time
import logging
import random
from datetime import datetime, timedelta
from typing import List, Optional
from dataclasses import dataclass

import pyodbc
from faker import Faker
from pythonjsonlogger import jsonlogger

# Configure structured logging
logger = logging.getLogger(__name__)
logHandler = logging.StreamHandler()
formatter = jsonlogger.JsonFormatter()
logHandler.setFormatter(formatter)
logger.addHandler(logHandler)
logger.setLevel(logging.INFO)

fake = Faker()

@dataclass
class Config:
    """Application configuration"""
    db_host: str = os.getenv('DB_HOST', 'localhost')
    db_port: int = int(os.getenv('DB_PORT', '1433'))
    db_user: str = os.getenv('DB_USER', 'sa')
    db_password: str = os.getenv('DB_PASSWORD', 'Password123!')
    db_name: str = os.getenv('DB_NAME', 'testdb')
    
    # Seeding configuration
    customers_count: int = int(os.getenv('CUSTOMERS_COUNT', '1000'))
    products_count: int = int(os.getenv('PRODUCTS_COUNT', '100'))
    orders_count: int = int(os.getenv('ORDERS_COUNT', '2000'))
    continuous_mode: bool = os.getenv('CONTINUOUS_MODE', 'false').lower() == 'true'
    update_interval: int = int(os.getenv('UPDATE_INTERVAL', '30'))  # seconds


class DatabaseSeeder:
    """Handles database connection and data seeding"""
    
    def __init__(self, config: Config):
        self.config = config
        self.connection = None
        self._connect()
    
    def _connect(self):
        """Establish database connection"""
        try:
            # First connect to master database to create testdb if needed
            master_connection_string = (
                f"DRIVER={{ODBC Driver 18 for SQL Server}};"
                f"SERVER={self.config.db_host},{self.config.db_port};"
                f"DATABASE=master;"
                f"UID={self.config.db_user};"
                f"PWD={self.config.db_password};"
                f"TrustServerCertificate=yes;"
                f"Encrypt=no;"
            )
            
            master_conn = pyodbc.connect(master_connection_string, timeout=30)
            master_conn.autocommit = True
            cursor = master_conn.cursor()
            
            # Create database if it doesn't exist
            cursor.execute(f"""
                IF NOT EXISTS (SELECT name FROM sys.databases WHERE name = '{self.config.db_name}')
                BEGIN
                    CREATE DATABASE [{self.config.db_name}]
                END
            """)
            master_conn.close()
            
            # Now connect to the target database
            connection_string = (
                f"DRIVER={{ODBC Driver 18 for SQL Server}};"
                f"SERVER={self.config.db_host},{self.config.db_port};"
                f"DATABASE={self.config.db_name};"
                f"UID={self.config.db_user};"
                f"PWD={self.config.db_password};"
                f"TrustServerCertificate=yes;"
                f"Encrypt=no;"
            )
            
            self.connection = pyodbc.connect(connection_string, timeout=30)
            self.connection.autocommit = True
            
            logger.info("Connected to SQL Server", extra={
                'host': self.config.db_host,
                'database': self.config.db_name
            })
            
        except Exception as e:
            logger.error("Failed to connect to database", extra={
                'error': str(e),
                'host': self.config.db_host,
                'database': self.config.db_name
            })
            raise
    
    def _wait_for_database(self, max_retries: int = 30, delay: int = 10):
        """Wait for database to be ready"""
        for attempt in range(max_retries):
            try:
                cursor = self.connection.cursor()
                cursor.execute("SELECT 1")
                cursor.fetchone()
                logger.info("Database is ready")
                return
            except Exception as e:
                logger.warning(f"Database not ready, attempt {attempt + 1}/{max_retries}", extra={
                    'error': str(e),
                    'retry_in': delay
                })
                time.sleep(delay)
        
        raise Exception("Database failed to become ready within timeout")
    
    def setup_database(self):
        """Create tables and enable CDC"""
        cursor = self.connection.cursor()
        
        try:
            # Use the database (already created in _connect)
            cursor.execute(f"USE [{self.config.db_name}]")
            
            # Enable CDC on database level
            cursor.execute("""
                IF NOT EXISTS (SELECT * FROM sys.change_tracking_databases WHERE database_id = DB_ID())
                BEGIN
                    EXEC sys.sp_cdc_enable_db
                END
            """)
            
            # Create tables
            self._create_tables(cursor)
            
            # Enable CDC on tables
            self._enable_cdc_on_tables(cursor)
            
            logger.info("Database setup completed", extra={
                'database': self.config.db_name
            })
            
        except Exception as e:
            logger.error("Failed to setup database", extra={
                'error': str(e),
                'database': self.config.db_name
            })
            raise
    
    def _create_tables(self, cursor):
        """Create the demo tables"""
        
        # Create customers table
        cursor.execute("""
            IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='customers' AND xtype='U')
            CREATE TABLE customers (
                customer_id INT IDENTITY(1,1) PRIMARY KEY,
                first_name NVARCHAR(50) NOT NULL,
                last_name NVARCHAR(50) NOT NULL,
                email NVARCHAR(100) UNIQUE NOT NULL,
                phone NVARCHAR(20),
                address NVARCHAR(200),
                city NVARCHAR(50),
                state NVARCHAR(50),
                zip_code NVARCHAR(10),
                created_at DATETIME2 DEFAULT GETDATE(),
                updated_at DATETIME2 DEFAULT GETDATE()
            )
        """)
        
        # Create products table
        cursor.execute("""
            IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='products' AND xtype='U')
            CREATE TABLE products (
                product_id INT IDENTITY(1,1) PRIMARY KEY,
                name NVARCHAR(100) NOT NULL,
                description NVARCHAR(500),
                category NVARCHAR(50),
                price DECIMAL(10,2) NOT NULL,
                stock_quantity INT DEFAULT 0,
                created_at DATETIME2 DEFAULT GETDATE(),
                updated_at DATETIME2 DEFAULT GETDATE()
            )
        """)
        
        # Create orders table
        cursor.execute("""
            IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='orders' AND xtype='U')
            CREATE TABLE orders (
                order_id INT IDENTITY(1,1) PRIMARY KEY,
                customer_id INT NOT NULL,
                order_date DATETIME2 DEFAULT GETDATE(),
                status NVARCHAR(20) DEFAULT 'pending',
                total_amount DECIMAL(10,2),
                shipping_address NVARCHAR(200),
                created_at DATETIME2 DEFAULT GETDATE(),
                updated_at DATETIME2 DEFAULT GETDATE(),
                FOREIGN KEY (customer_id) REFERENCES customers(customer_id)
            )
        """)
        
        # Create order_items table
        cursor.execute("""
            IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='order_items' AND xtype='U')
            CREATE TABLE order_items (
                order_item_id INT IDENTITY(1,1) PRIMARY KEY,
                order_id INT NOT NULL,
                product_id INT NOT NULL,
                quantity INT NOT NULL,
                unit_price DECIMAL(10,2) NOT NULL,
                created_at DATETIME2 DEFAULT GETDATE(),
                FOREIGN KEY (order_id) REFERENCES orders(order_id),
                FOREIGN KEY (product_id) REFERENCES products(product_id)
            )
        """)
        
        logger.info("Tables created successfully")
    
    def _enable_cdc_on_tables(self, cursor):
        """Enable CDC on all tables"""
        tables = ['customers', 'products', 'orders', 'order_items']
        
        for table in tables:
            try:
                cursor.execute(f"""
                    IF NOT EXISTS (SELECT * FROM cdc.change_tables WHERE source_object_id = OBJECT_ID('dbo.{table}'))
                    BEGIN
                        EXEC sys.sp_cdc_enable_table 
                            @source_schema = N'dbo',
                            @source_name = N'{table}',
                            @role_name = NULL,
                            @supports_net_changes = 1
                    END
                """)
                logger.info(f"CDC enabled for table {table}")
            except Exception as e:
                logger.warning(f"Failed to enable CDC for table {table}", extra={
                    'table': table,
                    'error': str(e)
                })
    
    def seed_customers(self, count: int) -> List[int]:
        """Seed customers table and return list of customer IDs"""
        cursor = self.connection.cursor()
        customer_ids = []
        
        logger.info(f"Seeding {count} customers")
        
        for i in range(count):
            first_name = fake.first_name()
            last_name = fake.last_name()
            email = f"{first_name.lower()}.{last_name.lower()}@{fake.domain_name()}"
            phone = fake.phone_number()[:20]
            address = fake.street_address()
            city = fake.city()
            state = fake.state()
            zip_code = fake.zipcode()
            
            cursor.execute("""
                INSERT INTO customers (first_name, last_name, email, phone, address, city, state, zip_code)
                OUTPUT INSERTED.customer_id
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, first_name, last_name, email, phone, address, city, state, zip_code)
            
            customer_id = cursor.fetchone()[0]
            customer_ids.append(customer_id)
            
            if (i + 1) % 100 == 0:
                logger.info(f"Seeded {i + 1} customers")
        
        logger.info(f"Completed seeding {count} customers")
        return customer_ids
    
    def seed_products(self, count: int) -> List[int]:
        """Seed products table and return list of product IDs"""
        cursor = self.connection.cursor()
        product_ids = []
        
        categories = ['Electronics', 'Clothing', 'Books', 'Home & Garden', 'Sports', 'Toys', 'Food', 'Health']
        
        logger.info(f"Seeding {count} products")
        
        for i in range(count):
            name = fake.catch_phrase()
            description = fake.text(max_nb_chars=200)
            category = random.choice(categories)
            price = round(random.uniform(9.99, 999.99), 2)
            stock_quantity = random.randint(0, 1000)
            
            cursor.execute("""
                INSERT INTO products (name, description, category, price, stock_quantity)
                OUTPUT INSERTED.product_id
                VALUES (?, ?, ?, ?, ?)
            """, name, description, category, price, stock_quantity)
            
            product_id = cursor.fetchone()[0]
            product_ids.append(product_id)
            
            if (i + 1) % 50 == 0:
                logger.info(f"Seeded {i + 1} products")
        
        logger.info(f"Completed seeding {count} products")
        return product_ids
    
    def seed_orders(self, count: int, customer_ids: List[int], product_ids: List[int]):
        """Seed orders and order_items tables"""
        cursor = self.connection.cursor()
        
        statuses = ['pending', 'processing', 'shipped', 'delivered', 'cancelled']
        
        logger.info(f"Seeding {count} orders")
        
        for i in range(count):
            customer_id = random.choice(customer_ids)
            order_date = fake.date_time_between(start_date='-1y', end_date='now')
            status = random.choice(statuses)
            shipping_address = fake.address()
            
            # Create order
            cursor.execute("""
                INSERT INTO orders (customer_id, order_date, status, shipping_address)
                OUTPUT INSERTED.order_id
                VALUES (?, ?, ?, ?)
            """, customer_id, order_date, status, shipping_address)
            
            order_id = cursor.fetchone()[0]
            
            # Add random order items
            num_items = random.randint(1, 5)
            total_amount = 0
            
            for _ in range(num_items):
                product_id = random.choice(product_ids)
                quantity = random.randint(1, 10)
                
                # Get product price
                cursor.execute("SELECT price FROM products WHERE product_id = ?", product_id)
                unit_price = cursor.fetchone()[0]
                
                cursor.execute("""
                    INSERT INTO order_items (order_id, product_id, quantity, unit_price)
                    VALUES (?, ?, ?, ?)
                """, order_id, product_id, quantity, unit_price)
                
                total_amount += unit_price * quantity
            
            # Update order total
            cursor.execute("""
                UPDATE orders SET total_amount = ? WHERE order_id = ?
            """, total_amount, order_id)
            
            if (i + 1) % 100 == 0:
                logger.info(f"Seeded {i + 1} orders")
        
        logger.info(f"Completed seeding {count} orders")
    
    def generate_continuous_updates(self, customer_ids: List[int], product_ids: List[int]):
        """Generate continuous updates to simulate real-world changes"""
        cursor = self.connection.cursor()
        
        logger.info("Starting continuous updates mode")
        
        while True:
            try:
                # Randomly choose what to update
                update_type = random.choice(['customer', 'product', 'order_status', 'new_order'])
                
                if update_type == 'customer':
                    # Update a random customer
                    customer_id = random.choice(customer_ids)
                    new_phone = fake.phone_number()[:20]
                    new_address = fake.address()
                    
                    cursor.execute("""
                        UPDATE customers 
                        SET phone = ?, address = ?, updated_at = GETDATE()
                        WHERE customer_id = ?
                    """, new_phone, new_address, customer_id)
                    
                    logger.info("Updated customer", extra={
                        'customer_id': customer_id,
                        'update_type': 'customer_info'
                    })
                
                elif update_type == 'product':
                    # Update product stock
                    product_id = random.choice(product_ids)
                    stock_change = random.randint(-50, 100)
                    
                    cursor.execute("""
                        UPDATE products 
                        SET stock_quantity = GREATEST(0, stock_quantity + ?), updated_at = GETDATE()
                        WHERE product_id = ?
                    """, stock_change, product_id)
                    
                    logger.info("Updated product stock", extra={
                        'product_id': product_id,
                        'stock_change': stock_change
                    })
                
                elif update_type == 'order_status':
                    # Update order status
                    cursor.execute("""
                        SELECT TOP 1 order_id FROM orders 
                        WHERE status IN ('pending', 'processing') 
                        ORDER BY NEWID()
                    """)
                    
                    result = cursor.fetchone()
                    if result:
                        order_id = result[0]
                        new_status = random.choice(['processing', 'shipped', 'delivered'])
                        
                        cursor.execute("""
                            UPDATE orders 
                            SET status = ?, updated_at = GETDATE()
                            WHERE order_id = ?
                        """, new_status, order_id)
                        
                        logger.info("Updated order status", extra={
                            'order_id': order_id,
                            'new_status': new_status
                        })
                
                elif update_type == 'new_order':
                    # Create a new order
                    customer_id = random.choice(customer_ids)
                    status = 'pending'
                    shipping_address = fake.address()
                    
                    cursor.execute("""
                        INSERT INTO orders (customer_id, status, shipping_address)
                        OUTPUT INSERTED.order_id
                        VALUES (?, ?, ?)
                    """, customer_id, status, shipping_address)
                    
                    order_id = cursor.fetchone()[0]
                    
                    # Add order items
                    num_items = random.randint(1, 3)
                    total_amount = 0
                    
                    for _ in range(num_items):
                        product_id = random.choice(product_ids)
                        quantity = random.randint(1, 5)
                        
                        cursor.execute("SELECT price FROM products WHERE product_id = ?", product_id)
                        unit_price = cursor.fetchone()[0]
                        
                        cursor.execute("""
                            INSERT INTO order_items (order_id, product_id, quantity, unit_price)
                            VALUES (?, ?, ?, ?)
                        """, order_id, product_id, quantity, unit_price)
                        
                        total_amount += unit_price * quantity
                    
                    cursor.execute("""
                        UPDATE orders SET total_amount = ? WHERE order_id = ?
                    """, total_amount, order_id)
                    
                    logger.info("Created new order", extra={
                        'order_id': order_id,
                        'customer_id': customer_id,
                        'total_amount': float(total_amount)
                    })
                
                # Wait before next update
                time.sleep(self.config.update_interval)
                
            except Exception as e:
                logger.error("Error in continuous updates", extra={
                    'error': str(e),
                    'update_type': update_type
                })
                time.sleep(self.config.update_interval)
    
    def close(self):
        """Close database connection"""
        if self.connection:
            self.connection.close()
            logger.info("Database connection closed")


def main():
    """Application entry point"""
    try:
        config = Config()
        logger.info("Starting data seeder", extra={
            'customers_count': config.customers_count,
            'products_count': config.products_count,
            'orders_count': config.orders_count,
            'continuous_mode': config.continuous_mode
        })
        
        seeder = DatabaseSeeder(config)
        
        # Wait for database to be ready
        seeder._wait_for_database()
        
        # Setup database and tables
        seeder.setup_database()
        
        # Seed initial data
        logger.info("Starting initial data seeding")
        
        customer_ids = seeder.seed_customers(config.customers_count)
        product_ids = seeder.seed_products(config.products_count)
        seeder.seed_orders(config.orders_count, customer_ids, product_ids)
        
        logger.info("Initial data seeding completed")
        
        # Run continuous updates if enabled
        if config.continuous_mode:
            seeder.generate_continuous_updates(customer_ids, product_ids)
        else:
            logger.info("Data seeding completed. Use CONTINUOUS_MODE=true for ongoing updates.")
        
    except KeyboardInterrupt:
        logger.info("Data seeder interrupted by user")
    except Exception as e:
        logger.error("Data seeder failed", extra={'error': str(e)})
        raise
    finally:
        if 'seeder' in locals():
            seeder.close()


if __name__ == "__main__":
    main()