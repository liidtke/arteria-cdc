-- CDC captures full LOB columns (not only the 8k prefix); allow the large binary/text tiers.
EXEC sp_configure 'max text repl size', -1;
RECONFIGURE;
GO
IF DB_ID(N'cdc_test') IS NULL CREATE DATABASE cdc_test;
GO
ALTER DATABASE cdc_test SET ALLOW_SNAPSHOT_ISOLATION ON;
GO
ALTER DATABASE cdc_test SET READ_COMMITTED_SNAPSHOT ON;
GO
USE cdc_test;
GO
IF OBJECT_ID(N'dbo.Orders', N'U') IS NULL
BEGIN
  CREATE TABLE dbo.Orders (
    id INT NOT NULL PRIMARY KEY,
    status NVARCHAR(256) NOT NULL,
    amount DECIMAL(18,4) NOT NULL,
    updated_at DATETIME2 NOT NULL,
    tenant_code NVARCHAR(64) NULL,
    external_uid UNIQUEIDENTIFIER NULL,
    is_active BIT NULL,
    item_count INT NULL,
    total_amount DECIMAL(18,6) NULL,
    created_offset DATETIMEOFFSET(7) NULL,
    checksum_bin VARBINARY(64) NULL,
    customer_name NVARCHAR(256) NULL,
    metadata_json NVARCHAR(MAX) NULL,
    attachment_bin VARBINARY(MAX) NULL
  );
END
GO
IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = N'cdc_test' AND is_cdc_enabled = 1)
BEGIN
  EXEC sys.sp_cdc_enable_db;
END
GO
IF NOT EXISTS (SELECT 1 FROM cdc.change_tables WHERE capture_instance = N'dbo_Orders')
BEGIN
  EXEC sys.sp_cdc_enable_table
    @source_schema = N'dbo',
    @source_name = N'Orders',
    @role_name = NULL,
    @capture_instance = N'dbo_Orders',
    @supports_net_changes = 0;
END
GO
IF EXISTS (SELECT 1 FROM cdc.change_tables WHERE capture_instance = N'dbo_Orders')
BEGIN
  EXEC sys.sp_cdc_change_job @job_type = N'capture', @pollinginterval = 1, @maxtrans = 1000, @maxscans = 10;
END
GO
IF NOT EXISTS (SELECT 1 FROM dbo.Orders)
BEGIN
  INSERT INTO dbo.Orders (id, status, amount, updated_at) VALUES
    (1, N'open', CAST('12.5000' AS DECIMAL(18,4)), '2026-01-01T10:00:00'),
    (2, N'new',  CAST('3.2500'  AS DECIMAL(18,4)), '2026-01-01T10:01:00');
END
GO

DECLARE @waited INT = 0;
WHILE @waited < 30
  AND (sys.fn_cdc_get_max_lsn() IS NULL OR NOT EXISTS (SELECT 1 FROM cdc.dbo_Orders_CT))
BEGIN
  WAITFOR DELAY '00:00:01';
  SET @waited = @waited + 1;
END
IF sys.fn_cdc_get_max_lsn() IS NULL OR NOT EXISTS (SELECT 1 FROM cdc.dbo_Orders_CT)
  THROW 50001, 'CDC capture did not become ready', 1;
GO
