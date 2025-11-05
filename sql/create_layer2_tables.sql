-- Silver Layer Table Definitions
-- These tables contain properly typed and transformed data

-- Item table - Silver layer
CREATE TABLE IF NOT EXISTS silver_item (
    item_id DOUBLE,
    item_name STRING,
    item_category STRING,
    item_modifier STRING,
    item_adjective STRING,
    item_price DOUBLE,
    created_at TIMESTAMP
)
USING DELTA
COMMENT 'Silver layer table for transformed item data';

-- Event table - Silver layer
CREATE TABLE IF NOT EXISTS silver_event (
    event_id STRING,
    event_timestamp TIMESTAMP,
    event_year INTEGER,
    user_id DOUBLE,
    item_id DOUBLE,
    platform STRING,
    event_name STRING
)
USING DELTA
PARTITIONED BY (event_year)
COMMENT 'Silver layer table for transformed event data';