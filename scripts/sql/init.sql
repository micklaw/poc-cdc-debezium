-- Initialize SQL Server for Debezium CDC
-- This script runs automatically when the SQL Server container starts

USE master;
GO

-- Enable SQL Server Agent (required for CDC)
EXEC sp_configure 'show advanced options', 1;
RECONFIGURE;
GO

EXEC sp_configure 'Agent XPs', 1;
RECONFIGURE;
GO

-- Create the test database
IF NOT EXISTS (SELECT name FROM sys.databases WHERE name = 'testdb')
BEGIN
    CREATE DATABASE testdb;
END
GO

USE testdb;
GO

-- Enable CDC on the database
IF NOT EXISTS (SELECT * FROM sys.change_tracking_databases WHERE database_id = DB_ID())
BEGIN
    EXEC sys.sp_cdc_enable_db;
END
GO

-- Create a login for Debezium (optional, using sa for simplicity)
-- IF NOT EXISTS (SELECT * FROM sys.server_principals WHERE name = 'debezium')
-- BEGIN
--     CREATE LOGIN debezium WITH PASSWORD = 'DebeziumPassword123!';
--     CREATE USER debezium FOR LOGIN debezium;
--     ALTER ROLE db_owner ADD MEMBER debezium;
-- END
-- GO

PRINT 'SQL Server initialization completed';