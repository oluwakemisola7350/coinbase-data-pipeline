# Coinbase Data Pipeline

An end-to-end cloud data engineering project that captures cryptocurrency market trade events from Coinbase Advanced Trade, processes them through an Apache Iceberg lakehouse on AWS, and transforms curated data into analytical models using dbt Cloud.

[**Explore the Live dbt Documentation →**](https://oluwakemisola7350.github.io/coinbase-data-pipeline/)

---

## Project Overview

The Coinbase Data Pipeline demonstrates an end-to-end cloud data engineering architecture built around AWS, Apache Iceberg, Databricks, and dbt.

The pipeline captures market trade events for BTC-USD, ETH-USD, and SOL-USD from the Coinbase Advanced Trade WebSocket. AWS Lambda handles ingestion, storing raw JSONL messages in Amazon S3.

AWS Glue processes the raw data into Bronze and Silver Iceberg tables, with the AWS Glue Data Catalog managing table metadata. Databricks Unity Catalog provides access to the lakehouse data for downstream analytics.

The Gold analytical layer is developed using dbt Cloud, producing staging models, dimensional models, trade-level fact data, and hourly market metrics.

AWS Step Functions orchestrates the complete workflow, coordinating ingestion, lakehouse processing, and dbt Cloud execution.

The project focuses on incremental processing, idempotency, data quality, deduplication, orchestration, dimensional modelling, and operational reliability.

---

## Architecture

### End-to-End Data Flow

```text
           Coinbase Advanced Trade
                WebSocket
                    |
                    v
              AWS Step Functions
                    |
                    v
               AWS Lambda
             Market Trade Capture
                    |
                    v
               Amazon S3
              Raw JSONL Data
                    |
                    v
             AWS Step Functions
                    |
                    v
                AWS Glue
             Bronze Pipeline
                    |
                    v
          Apache Iceberg Bronze
                    |
                    v
                AWS Glue
             Silver Pipeline
                    |
                    v
          Apache Iceberg Silver
                    |
                    v
         AWS Glue Data Catalog
                    |
                    v
         Databricks Unity Catalog
                    |
                    v
                dbt Cloud
             Gold Transformations
                    |
                    v
          Analytical Data Models
```

Step Functions also triggers the dbt Cloud job through its API and polls the execution until it reaches a terminal status.

### Operational Architecture

| Component | Responsibility |
|---|---|
| Amazon EventBridge Scheduler | Starts the pipeline on a 12-hour schedule. |
| AWS Step Functions | Coordinates pipeline execution and failure handling. |
| Amazon SNS | Delivers pipeline failure notifications. |
| Amazon CloudWatch | Provides AWS execution and job logs. |
| Amazon Athena | Supports SQL querying and inspection of cataloged data. |

### Technology Stack

| Component | Technology |
|---|---|
| Data Source | Coinbase Advanced Trade WebSocket |
| Ingestion | AWS Lambda, Python |
| Object Storage | Amazon S3 |
| Orchestration | AWS Step Functions |
| Scheduling | Amazon EventBridge Scheduler |
| Data Processing | AWS Glue, Apache Spark, PySpark |
| Table Format | Apache Iceberg |
| Data Catalog | AWS Glue Data Catalog |
| Lakehouse Integration | Databricks Unity Catalog |
| Analytical Transformation | dbt Cloud |
| Query and Inspection | Amazon Athena |
| Monitoring and Notifications | Amazon CloudWatch, Amazon SNS |
| Version Control | Git, GitHub |
| Documentation | dbt Docs, GitHub Pages |

---

## Data Pipeline

### 1. Data Ingestion — AWS Lambda

The ingestion layer connects to the Coinbase Advanced Trade WebSocket and captures market trade events.

The Lambda function:

- Subscribes to BTC-USD, ETH-USD, and SOL-USD market trades.
- Establishes a WebSocket connection to Coinbase Advanced Trade.
- Captures messages during a configured collection window.
- Batches captured messages for storage.
- Writes raw messages to Amazon S3 in JSONL format.

Raw data is stored under the S3 prefix:

```text
raw/market_trades/
```

The ingestion function is invoked by AWS Step Functions as the first stage of the pipeline.

### 2. Bronze Layer — AWS Glue and Apache Iceberg

The Bronze pipeline reads raw JSONL files from Amazon S3 and appends previously unprocessed messages to the Bronze Iceberg table.

Key operations include:

- Identifying source files that have not been ingested.
- Reading eligible raw JSONL files.
- Preserving original message payloads.
- Recording source-file metadata.
- Adding ingestion timestamps.
- Appending records to the Bronze Iceberg table.

The pipeline uses the existing Bronze table to identify previously processed source files, supporting idempotent execution.

### 3. Silver Layer — AWS Glue and Apache Iceberg

The Silver pipeline transforms raw Bronze messages into validated, structured market trade records.

Key processing operations include:

- Parsing nested WebSocket message structures.
- Validating required fields and trade values.
- Rejecting malformed or invalid records.
- Validating trade identifiers and timestamps.
- Deduplicating records using product and trade identifiers.
- Identifying previously unseen business keys.
- Appending new valid records to the Silver Iceberg table.
- Tracking processed source files through a processing ledger.

The processing ledger records execution metrics, including source-file counts, message counts, parsed trades, valid trades, and newly appended trades.

The Silver pipeline commits data to the Silver table before recording successful processing in the ledger. This supports recovery when a ledger update fails after a successful Silver commit.

### 4. Gold Layer — dbt Cloud

The analytical layer is developed using dbt Cloud and follows a dimensional modelling approach.

It transforms Silver market trade data into reusable staging models, dimensions, fact data, and aggregated hourly metrics.

The dbt Cloud job is triggered by AWS Step Functions through the dbt Cloud API.

Step Functions polls the dbt Cloud run status and continues only when the build succeeds. Failed or cancelled executions are handled through the workflow's failure path.

---

## dbt Models

| Model | Description |
|---|---|
| `stg_market_trades` | Prepares Silver market trade records for downstream modelling. |
| `dim_product` | Provides product-level dimensional attributes. |
| `dim_date` | Provides date-related dimensional attributes. |
| `fact_market_trades` | Represents individual market trade records using the product and trade identifiers as the business key. |
| `gold_market_metrics_hourly` | Aggregates market trade metrics at an hourly grain, including volume and volume-weighted average price (VWAP). |

### dbt Dependencies

The project uses:

- `dbt_date` for date-related modelling utilities.
- `dbt_utils` for reusable dbt transformations and testing utilities.

Package definitions are maintained in `packages.yml`, with resolved dependency information recorded in `package-lock.yml`.

---

## Orchestration and Scheduling

AWS Step Functions coordinates the complete pipeline through sequential execution.

### Workflow Sequence

1. Invoke the Coinbase ingestion Lambda function.
2. Run the AWS Glue Bronze pipeline.
3. Run the AWS Glue Silver pipeline.
4. Trigger the dbt Cloud build through its API.
5. Wait for the dbt Cloud execution.
6. Poll the execution status.
7. Mark the workflow as successful or failed.

The workflow uses synchronous Glue job execution and status polling for the dbt Cloud job.

### Scheduled Execution

Amazon EventBridge Scheduler invokes the Step Functions state machine every 12 hours.

The schedule uses the `Africa/Lagos` timezone.

This provides recurring pipeline execution without requiring manual invocation.

---

## Monitoring and Failure Handling

The project includes operational monitoring and failure notifications.

**Amazon CloudWatch**
- Stores AWS Lambda execution logs.
- Provides AWS Glue job execution logs.
- Supports investigation of pipeline failures.

**Amazon SNS**
- Delivers email notifications for AWS Glue job failures, timeouts, and stopped executions.
- Delivers notifications for Step Functions executions that fail, time out, or are aborted.

**AWS Step Functions**
- Coordinates sequential execution.
- Handles task failures through workflow catchers.
- Tracks dbt Cloud execution status.
- Routes unsuccessful executions to the pipeline failure state.

---

## Data Quality and Testing

Data quality is addressed across the processing and transformation layers.

### AWS Glue Processing

- Required-field validation.
- Positive price and trade-size checks.
- Trade identifier validation.
- Trade timestamp validation.
- Business-key deduplication.
- File-level processing checkpoints.
- Processing metrics and execution tracking.

### dbt

- Schema and data integrity tests.
- Uniqueness and nullability checks.
- Referential integrity validation.
- Model and column documentation.
- Source definitions and model lineage.

---

## Engineering Considerations

The implementation demonstrates several practical data engineering principles:

- Separation of raw, refined, and analytical data layers.
- Serverless ingestion using AWS Lambda.
- Incremental file processing.
- Idempotent processing patterns.
- Business-key deduplication.
- Data quality enforcement.
- Processing checkpoints and execution tracking.
- Apache Iceberg table management.
- Orchestration of dependent data workloads.
- API-driven dbt Cloud execution.
- Automated scheduling and failure notifications.
- Dimensional modelling.
- Version-controlled transformation logic.

### Current Design Considerations

- The ingestion function captures bounded WebSocket collection windows rather than maintaining a permanently running connection.
- The Silver pipeline currently uses an append-only approach for new business keys. Handling subsequent corrections to existing trade records is a potential future enhancement.
- AWS Glue is responsible for lakehouse processing, while dbt Cloud handles downstream analytical transformations.
- Amazon Athena is intended for SQL querying and data inspection, not as the transformation engine.

---

## Repository Structure

```text
coinbase-data-pipeline/
│
├── aws/
│   ├── glue/
│   │   ├── bronze/
│   │   │   └── coinbase_bronze_pipeline.py
│   │   │
│   │   ├── silver/
│   │   │   └── coinbase_silver_pipeline.py
│   │   │
│   │   └── notebooks/
│   │       └── coinbase_lakehouse_development.ipynb
│   │
│   ├── lambda/
│   │   └── coinbase_ingestion/
│   │       ├── lambda_function.py
│   │       └── requirements.txt
│   │
│   └── step-functions/
│       └── coinbase_data_pipeline_orchestration.asl.json
│
├── models/
│   ├── staging/
│   │   ├── stg_market_trades.sql
│   │   ├── sources.yml
│   │   └── staging_documentation.yml
│   │
│   ├── dimensions/
│   │   ├── dim_date.sql
│   │   ├── dim_product.sql
│   │   └── dimensions_documentation.yml
│   │
│   └── marts/
│       ├── fact_market_trades.sql
│       ├── fact_market_trades_test.yml
│       ├── gold_market_metrics_hourly.sql
│       └── gold_market_metrics_hourly_tests.yml
│
├── tests/
│
├── docs/
│   ├── index.html
│   ├── assets/
│   └── info_schema/
│
├── .vscode/
│   └── extensions.json
│
├── .gitignore
├── dbt_project.yml
├── packages.yml
├── package-lock.yml
└── README.md
```

---

## Documentation

The generated dbt documentation website provides an interactive view of the transformation project, including:

- Model and column descriptions.
- Source definitions.
- Data quality tests.
- Model dependencies and lineage.

[**Explore the Live dbt Documentation →**](https://oluwakemisola7350.github.io/coinbase-data-pipeline/)

---

## Project Status

The project includes:

- Coinbase Advanced Trade WebSocket ingestion.
- AWS Lambda-based raw data capture.
- Amazon S3 raw data storage.
- Bronze and Silver Apache Iceberg processing.
- AWS Glue and Databricks Unity Catalog integration.
- Incremental processing and file-level tracking.
- dbt staging, dimensional, and analytical models.
- dbt Cloud API-triggered execution.
- AWS Step Functions orchestration.
- EventBridge scheduled execution.
- CloudWatch logging and SNS failure notifications.
- Published dbt documentation through GitHub Pages.

---

**Project:** Coinbase Data Pipeline  
**Focus:** Cloud Data Engineering · AWS · Apache Iceberg · Lakehouse Architecture · Analytics Engineering
