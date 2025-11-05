-- Bronze Layer Table Definitions
-- These tables contain raw data from S3 with all columns as STRING type
-- Note: This is the production DDL showing external table definitions
-- The actual implementation uses managed tables due to Community Edition limitations

-- Item table - Bronze layer (External)
CREATE TABLE IF NOT EXISTS bronze_item (
    adjective STRING,
    category STRING,
    created_at STRING,
    id STRING,
    modifier STRING,
    name STRING,
    price STRING
)
USING DELTA
LOCATION '/mnt/data/bronze/item'
COMMENT 'Bronze layer external table for raw item data';

-- Event table - Bronze layer (External)
CREATE TABLE IF NOT EXISTS bronze_event (
    event_id STRING,
    event_time STRING,
    user_id STRING,
    event_payload STRING
)
USING DELTA
LOCATION '/mnt/data/bronze/event'
COMMENT 'Bronze layer external table for raw event data';