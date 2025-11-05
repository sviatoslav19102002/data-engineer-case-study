-- Gold Layer - Top Item Data Mart
-- Business-ready analytics views for item performance analysis

CREATE TABLE IF NOT EXISTS gold_top_item (
    item_id INTEGER,
    item_name STRING,
    event_year INTEGER,
    total_views BIGINT,
    view_rank INTEGER,
    most_used_platform STRING
)
USING DELTA
COMMENT 'Gold layer data mart for top items analysis by views';