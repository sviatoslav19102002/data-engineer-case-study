# Databricks notebook source
# MAGIC %md
# MAGIC # Data Engineering Case Study Solution
# MAGIC 
# MAGIC ## Overview
# MAGIC This notebook implements a multi-layer data processing pipeline for analyzing item views and events data.
# MAGIC 
# MAGIC ### Data Sources
# MAGIC - `item.csv`: Contains item-related data
# MAGIC - `event.csv`: Contains event data
# MAGIC 
# MAGIC ### Architecture
# MAGIC The solution follows a three-layer architecture:
# MAGIC 1. **Bronze Layer**: Raw data ingestion from S3 as external tables
# MAGIC 2. **Silver Layer**: Cleaned and transformed data with proper data types
# MAGIC 3. **Gold Layer**: Business-ready analytics for top items analysis

# COMMAND ----------
from pyspark.sql.functions import (
    col, to_timestamp, from_json, year, 
    desc, count, rank, when, trim, expr,
    regexp_replace, length
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.sql.window import Window

# Note: The assignment suggests loading files to HDFS/DBFS/S3 first and creating external tables.
# However, since we're using Databricks Community Edition which has limited
# storage access (no DBFS write access), we're:
# 1. Reading directly from the source S3 bucket
# 2. Creating managed Delta tables instead of external tables
# This is documented in the README.md file and SQL DDL scripts show the external table approach.

# S3 paths for data sources - reading directly due to Community Edition limitations
ITEM_PATH = "s3a://merkle-de-interview-case-study/de/item.csv"
EVENT_PATH = "s3a://merkle-de-interview-case-study/de/event.csv"

# Define schema for better control
event_schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_time", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("event_payload", StringType(), True)
])

item_schema = StructType([
    StructField("adjective", StringType(), True),
    StructField("category", StringType(), True),
    StructField("created_at", StringType(), True),
    StructField("id", StringType(), True),
    StructField("modifier", StringType(), True),
    StructField("name", StringType(), True),
    StructField("price", StringType(), True)
])

# COMMAND ----------
# MAGIC %md
# MAGIC ## Bronze Layer Implementation
# MAGIC Loading raw data from S3 and creating external tables with string datatypes

# COMMAND ----------
def load_bronze_data():
    """
    Load raw data from downloaded CSV files to Bronze layer:
    1. Clean up existing tables if they exist
    2. Read CSV files with defined schema
    3. Create Delta tables with all columns as STRING
    """    
    # Drop existing tables if they exist
    spark.sql("DROP TABLE IF EXISTS bronze_item")
    spark.sql("DROP TABLE IF EXISTS bronze_event")
    
    # Create bronze tables with schema
    # Load items with proper CSV options
    spark.read \
        .option("quote", '"') \
        .option("escape", '"') \
        .csv(ITEM_PATH, header=True, schema=item_schema) \
        .write.format("delta").mode("overwrite") \
        .saveAsTable("bronze_item")
        
    # Load events with proper CSV options
    spark.read \
        .option("quote", '"') \
        .option("escape", '"') \
        .option("multiline", "true") \
        .csv(EVENT_PATH, header=True, schema=event_schema) \
        .write.format("delta").mode("overwrite") \
        .saveAsTable("bronze_event")
    
    print("Bronze tables created successfully")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Silver Layer Implementation
# MAGIC Transform bronze data with proper data types and naming conventions

# COMMAND ----------
def process_silver_layer():
    """
    Transform bronze data to silver layer:
    1. Clean up existing tables
    2. Apply proper data types
    3. Standardize naming conventions
    4. Parse JSON payload
    5. Implement partitioning
    """
    # Drop existing tables if they exist
    spark.sql("DROP TABLE IF EXISTS silver_item")
    spark.sql("DROP TABLE IF EXISTS silver_event")

    # Transform item table - flatten and cast all fields
    item_silver = spark.table("bronze_item") \
        .select(
            # Primary key and numeric fields - handle decimal format with try_cast
            expr("try_cast(try_cast(id as double) as bigint)").alias("item_id"),
            col("price").cast("decimal(10,2)").alias("item_price"),
            
            # String fields - trim and clean
            trim(col("name")).alias("item_name"),
            trim(col("category")).alias("item_category"),
            trim(col("modifier")).alias("item_modifier"),
            trim(col("adjective")).alias("item_adjective"),
            
            # Timestamp with timezone
            to_timestamp("created_at").alias("created_at")
        )
    
    # Transform event table - flatten JSON and cast all fields
    event_silver = spark.table("bronze_event") \
        .select(
            # Original event fields
            col("event_id"),
            to_timestamp("event_time").alias("event_timestamp"),
            # First cast to double to handle decimal format, then to bigint
            expr("try_cast(try_cast(user_id as double) as bigint)").alias("user_id"),
            
            # Clean and parse JSON payload
            expr("""
                from_json(
                    regexp_replace(
                        regexp_replace(event_payload, '^"|"$', ''),
                        '""', '"'
                    ),
                    'struct<event_name:string,platform:string,parameter_name:string,parameter_value:string>'
                )
            """).alias("parsed")
        ) \
        .select(
            # Keep original fields
            "event_id",
            "event_timestamp",
            "user_id",
            
            # Extract and clean payload fields
            trim(col("parsed.event_name")).alias("event_name"),
            trim(col("parsed.platform")).alias("platform"),
            trim(col("parsed.parameter_name")).alias("parameter_type"),
            trim(col("parsed.parameter_value")).alias("parameter_value"),
            # Add year for partitioning
            year("event_timestamp").alias("event_year")
        )
    
    # Save silver tables
    item_silver.write.format("delta").mode("overwrite") \
        .saveAsTable("silver_item")
    
    event_silver.write.format("delta").mode("overwrite") \
        .partitionBy("event_year") \
        .saveAsTable("silver_event")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Gold Layer Implementation - Top Item Analysis
# MAGIC Create the top_item datamart with view statistics

# COMMAND ----------
def create_top_item_mart():
    """
    Create gold layer top_item datamart showing:
    1. Clean up existing mart table
    2. Total item views per year
    3. Item rank based on views per year
    4. Most used platform per item per year
    """
    # Drop existing table if it exists
    spark.sql("DROP TABLE IF EXISTS gold_top_item")

    # Create window specs
    # Window for ranking items by views
    window_rank = Window.partitionBy("event_year").orderBy(desc("total_views"))
    
    # Window for finding most used platform
    window_platform = Window.partitionBy("item_id", "event_year")
    window_platform_rank = Window.partitionBy("item_id", "event_year").orderBy(desc("platform_count"))
    
    # Build top item analysis
    # First, get view events with item_id
    item_views = spark.table("silver_event") \
        .where((col("event_name") == "view_item") & 
               (col("parameter_type") == "item_id")) \
        .select(
            "event_timestamp",
            "event_year",  # Already calculated in silver
            # Cast to bigint via double to handle decimal format
            expr("try_cast(try_cast(parameter_value as double) as bigint)").alias("item_id"),
            "platform"
        )
    
    platform_counts = item_views \
        .groupBy("item_id", "event_year", "platform") \
        .agg(count("*").alias("platform_count"))
    
    most_used_platforms = platform_counts \
        .withColumn("platform_rank", rank().over(window_platform_rank)) \
        .where(col("platform_rank") == 1) \
        .select("item_id", "event_year", "platform")
    
    top_item_mart = item_views \
        .groupBy("item_id", "event_year") \
        .agg(count("*").alias("total_views")) \
        .join(spark.table("silver_item"), ["item_id"]) \
        .join(most_used_platforms, ["item_id", "event_year"]) \
        .withColumn("view_rank", rank().over(window_rank)) \
        .select(
            "item_id",
            "item_name",
            "event_year",
            "total_views",
            "view_rank",
            col("platform").alias("most_used_platform")
        )
    
    # Save gold table
    top_item_mart.write.format("delta").mode("overwrite") \
        .saveAsTable("gold_top_item")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Pipeline Execution
# MAGIC Run the complete data processing pipeline

# COMMAND ----------
if __name__ == "__main__":
    print("Starting data pipeline...")
    load_bronze_data()
    print("Bronze layer completed")
    process_silver_layer()
    print("Silver layer completed")
    create_top_item_mart()
    print("Gold layer completed")