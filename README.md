# Data Engineering Case Study

## Overview
This project implements a data engineering solution using Databricks for analyzing item views and events data. The solution follows the medallion architecture pattern with Bronze, Silver, and Gold data layers.

## Note on Data Access
The first requirement in the assignment states:
> "Load prerequisite files from S3 to HDFS (or alternative like DBFS or S3)"

However, due to limitations in Databricks Community Edition:
- ✗ No access to DBFS for writing files
- ✗ No access to HDFS
- ✗ Limited storage options

Therefore, the solution:
- ✓ Reads data directly from the source S3 bucket
- ✓ Uses managed Delta tables instead of external tables
- ✓ Implements proper data quality checks and transformations
- ✓ Follows medallion architecture principles

Note: While the implementation uses managed Delta tables due to Community Edition limitations, the SQL DDL scripts in the `sql/` folder demonstrate how the tables would be defined as external tables in a production environment.

This approach maintains the spirit of the assignment while working within the Community Edition constraints.

## Data Sources
The solution processes data from two S3 sources:
- `item.csv`: Contains item master data with string escaping
- `event.csv`: Contains event data including views and JSON payloads

## Architecture
The solution implements a medallion architecture with three layers:

1. **Bronze Layer**: Raw data ingestion from S3
   - Direct read from source S3 bucket with proper CSV parsing
   - Schema validation during ingestion
   - Delta tables for storage
   
2. **Silver Layer**: Cleaned and typed data
   - Proper data type casting (timestamps, integers)
   - JSON payload parsing with validation
   - Clean string values
   - Partitioning by year
   
3. **Gold Layer**: Business-ready analytics
   - Item view statistics
   - Yearly rankings
   - Platform analysis

### Data Mart Details
The gold layer top_item data mart provides:
- Total number of item views per year
- Item ranking based on views per year
- Most used platform for each item per year

## Implementation Details
The solution is contained in a single Databricks notebook that:
1. Defines proper schemas for data validation
2. Handles CSV parsing with proper quotes and escaping
3. Parses JSON payloads with type casting
4. Creates partitioned Delta tables
5. Implements business logic for analytics

### Data Quality Features
- CSV parsing with proper quote and escape handling
- JSON payload validation and parsing
- Proper type casting with NULL handling
- Delta Lake for ACID compliance
- Data validation at each layer

## Project Structure
```
data-engineer-case-study/
├── notebooks/
│   └── case_study_solution.py       # Main processing notebook with all pipeline layers (Bronze/Silver/Gold)
├── sql/
│   ├── create_layer1_tables.sql     # DDL for Bronze layer
│   ├── create_layer2_tables.sql     # DDL for Silver layer
│   └── create_top_item_datamart.sql # DDL for Gold layer (top_item mart)
├── open_questions.md                # Conceptual answers to open questions
├── README.md                        # Project documentation and execution guide
└── .gitignore                       # Ignore rules for Python, notebooks, and environment files
```

## Setup Instructions
1. Create a free Databricks account at databricks.com/try-databricks
2. Import the notebook into your Databricks workspace
3. Run all cells in sequence to:
   - Create Bronze layer tables
   - Transform to Silver layer
   - Generate Gold layer analytics

## Requirements
- Databricks Community Edition or higher
- Access to the source S3 bucket
- Python 3.x with PySpark

## Development
- Use standard Git workflow for changes
- Follow PEP 8 style guide for Python code
- Document all data transformations
- Test transformations before pushing changes