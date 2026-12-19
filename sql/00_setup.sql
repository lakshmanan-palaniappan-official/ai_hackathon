-- Select assigned catalog
USE CATALOG lakshmanan_palaniappan;

-- Create MDM schema
CREATE SCHEMA IF NOT EXISTS mdm
COMMENT 'Utility360 - Master Data Harmonisation';

-- Create raw source volume
CREATE VOLUME IF NOT EXISTS mdm.raw_data
COMMENT 'Raw synthetic ERP and Operations source files';

-- Verify
SHOW SCHEMAS IN lakshmanan_palaniappan;

DESCRIBE VOLUME mdm.raw_data;