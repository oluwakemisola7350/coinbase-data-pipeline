# Coinbase Data Pipeline

An end-to-end cloud data engineering project that ingests cryptocurrency market trade events from Coinbase Advanced Trade and processes them through an Apache Iceberg lakehouse before transforming curated data into analytical models.

[**Explore the Live dbt Documentation →**](https://oluwakemisola7350.github.io/coinbase-data-pipeline/)

---

## Project Overview

The Coinbase Data Pipeline demonstrates an end-to-end data engineering workflow built around AWS, Apache Iceberg, Databricks, and dbt.

The project captures real-time market trade messages for BTC-USD, ETH-USD, and SOL-USD from the Coinbase Advanced Trade WebSocket. Raw messages are stored in Amazon S3, processed into Bronze and Silver Iceberg tables using AWS Glue, and exposed through Databricks Unity Catalog for downstream transformation.

The final analytical layer is developed with dbt, producing dimensional models, trade-level fact data, and hourly market metrics.

The project focuses on reliable data processing, incremental execution, data quality, deduplication, dimensional modelling, and maintainable documentation.

---

## Architecture

### Data Flow

```text
Coinbase Advanced Trade WebSocket
              |
              v
         Amazon S3
          Raw Data
              |
              v
          AWS Glue
       Apache Spark
              |
              v
      Apache Iceberg
       Bronze Layer
              |
              v
      Apache Iceberg
       Silver Layer
              |
              v
    Databricks Unity Catalog
              |
              v
           dbt Cloud
              |
              v
       Gold Analytical Models
```

### Technology Stack

| Component | Technology |
|---|---|
| Data Source | Coinbase Advanced Trade WebSocket |
| Object Storage | Amazon S3 |
| Data Processing | AWS Glue, Apache Spark |
| Table Format | Apache Iceberg |
| Data Catalog | AWS Glue Data Catalog |
| Lakehouse Integration | Databricks Unity Catalog |
| Transformation | dbt Cloud |
| Version Control | Git, GitHub |
| Documentation | dbt Docs, GitHub Pages |

---

## Data Pipeline

### 1. Data Ingestion

- Connects to the Coinbase Advanced Trade WebSocket.
- Subscribes to market trade events for BTC-USD, ETH-USD, and SOL-USD.
- Captures raw JSON messages.
- Writes ingested messages to Amazon S3 in JSONL format.

The ingestion implementation is maintained in the lakehouse development notebook.

### 2. Bronze Layer

- Retains raw ingested market messages in Apache Iceberg.
- Preserves the original message payload.
- Tracks source-file information and ingestion timestamps.
- Provides the raw foundation for downstream transformations.

### 3. Silver Layer

The AWS Glue Silver pipeline transforms Bronze messages into validated, structured market trade records.

Key processing operations include:

- Parsing nested WebSocket message structures.
- Validating required fields and trade values.
- Rejecting malformed or invalid records.
- Deduplicating records using the product and trade identifiers.
- Identifying previously unseen business keys.
- Tracking successfully processed source files through a processing ledger.

The processing ledger supports incremental execution and prevents successfully processed files from being unnecessarily reprocessed.

### 4. Gold Layer

The analytical layer is built using dbt and follows a dimensional modelling approach.

It provides reusable fact and dimension models alongside aggregated hourly market metrics.

---

## dbt Models

| Model | Description |
|---|---|
| `stg_market_trades` | Prepares Silver market trade records for downstream modelling. |
| `dim_product` | Provides product-level dimensional attributes. |
| `dim_date` | Provides date-related dimensional attributes. |
| `fact_market_trades` | Represents individual market trade records for analytical queries. |
| `gold_market_metrics_hourly` | Aggregates market trade metrics at an hourly grain. |

### dbt Dependencies

The project uses:

- `dbt_date` for date-related modelling utilities.
- `dbt_utils` for reusable dbt transformations and testing utilities.

Package definitions are maintained in `packages.yml`, with resolved dependency information recorded in `package-lock.yml`.

---

## Data Quality and Testing

Data quality is addressed across the processing and transformation layers.

**AWS Glue processing**
- Required-field validation.
- Positive price and trade-size checks.
- Trade identifier validation.
- Trade timestamp validation.
- Business-key deduplication.
- File-level processing checkpoints.

**dbt**
- Schema and data integrity tests.
- Uniqueness and nullability checks.
- Referential integrity validation.
- Model and column documentation.
- Source definitions and model lineage.

---

## Engineering Considerations

The implementation demonstrates several practical data engineering principles:

- Separation of raw, refined, and analytical data layers.
- Incremental file processing.
- Idempotency considerations.
- Business-key deduplication.
- Data quality enforcement.
- Processing checkpoints and execution tracking.
- Apache Iceberg table management.
- Dimensional modelling.
- Version-controlled transformation logic.

---

## Repository Structure

```text
coinbase-data-pipeline/
│
├── aws/
│   └── glue/
│       ├── notebooks/
│       │   └── coinbase_lakehouse_development.ipynb
│       │
│       └── silver/
│           └── coinbase_silver_pipeline.py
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
│   └── .gitkeep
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

[**View the Live dbt Documentation →**](https://oluwakemisola7350.github.io/coinbase-data-pipeline/)

---

## Project Status

The project includes:

- Coinbase WebSocket market trade ingestion.
- Amazon S3 raw data storage.
- Bronze and Silver Apache Iceberg processing.
- AWS Glue and Databricks Unity Catalog integration.
- dbt staging, dimensional, and analytical models.
- Data quality tests and model documentation.
- Published dbt documentation through GitHub Pages.

---

**Project:** Coinbase Data Pipeline  
**Focus:** Cloud Data Engineering · AWS · Apache Iceberg · Lakehouse Architecture · Analytics Engineering

