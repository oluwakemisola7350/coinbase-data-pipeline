# Coinbase Data Pipeline

A cloud-based data engineering platform for real-time cryptocurrency market trade data.

[Explore the Live dbt Documentation →](https://oluwakemisola7350.github.io/coinbase-data-pipeline/)

---

## Project Overview

The **Coinbase Data Pipeline** ingests cryptocurrency market trade messages from Coinbase Advanced Trade, stores raw events in Amazon S3, processes them through AWS Glue and Apache Iceberg, and transforms curated data into analytical models using dbt. 

The platform demonstrates an end-to-end data engineering workflow, with an emphasis on data quality, incremental processing, deduplication, dimensional modelling, and documentation.

---

## Architecture

### Data Flow

```text
Coinbase Advanced Trade WebSocket 
  ──▶ Amazon S3 
    ──▶ AWS Glue 
      ──▶ Apache Iceberg 
        ──▶ Databricks Unity Catalog 
          ──▶ dbt Cloud 
            ──▶ Gold Analytical Models
```

### Technology Stack

| Component | Technology |
| :--- | :--- |
| **Data Source** | Coinbase Advanced Trade WebSocket |
| **Object Storage** | Amazon S3 |
| **Data Processing** | AWS Glue, Apache Spark |
| **Table Format** | Apache Iceberg |
| **Data Catalogue** | AWS Glue Data Catalog |
| **Lakehouse Analytics** | Databricks, Unity Catalog |
| **Transformation** | dbt |
| **Version Control** | Git, GitHub |
| **Documentation** | dbt Docs, GitHub Pages |

---

## Data Pipeline

### 1. Data Ingestion
* Consumes market trade events from Coinbase Advanced Trade WebSocket.
* Captures `BTC-USD`, `ETH-USD`, and `SOL-USD` trading pairs.
* Stores raw JSON messages in Amazon S3.

### 2. Bronze Layer
* Retains raw ingested messages.
* Tracks source files and ingestion timestamps.
* Provides a foundation for downstream processing.

### 3. Silver Layer
* Parses raw market trade events.
* Applies data quality validation.
* Handles duplicate records and business-key deduplication.
* Uses a processed-file ledger to support incremental processing and avoid reprocessing successfully completed files.

### 4. Gold Layer
* Builds analytical models using dbt.
* Implements dimensional modelling.
* Provides fact and dimension tables for downstream analytical workloads.

---

## dbt Models

| Model | Description |
| :--- | :--- |
| `stg_market_trades` | Stages and prepares validated market trade records. |
| `dim_product` | Provides product-level dimensional attributes. |
| `dim_date` | Provides date-related dimensional attributes. |
| `fact_market_trades` | Stores trade-level analytical records. |
| `gold_market_metrics_hourly` | Aggregates market trade metrics at an hourly grain. |

---

## Data Quality and Testing

The dbt project incorporates:
* Source and model documentation.
* Schema and data integrity tests.
* Referential integrity checks.
* Uniqueness and nullability validations.
* Model-level testing and dependency documentation.

---

## Documentation

The standalone dbt documentation website provides access to:
* Model and column descriptions.
* Source definitions.
* Data quality tests.
* Model dependency graphs and lineage.

[View the Live dbt Documentation →](https://oluwakemisola7350.github.io/coinbase-data-pipeline/)

---

## Engineering Considerations

The implementation addresses several practical data engineering concerns:
* Incremental processing and idempotency.
* File-level processing checkpoints.
* Business-key deduplication.
* Data quality validation.
* Separation of raw, refined, and analytical data layers.
* Version-controlled transformation logic.

---

## Repository Structure

The repository contains dbt models, macros, tests, project configuration, package definitions, and the generated static documentation website.

```text
├── models/             # Staging, dimensional, fact, and gold analytical models
├── macros/             # Reusable Jinja logic and custom tests
├── tests/              # Singular data quality tests
├── docs/               # Generated static dbt documentation website (GitHub Pages)
├── dbt_project.yml     # dbt project configuration
└── packages.yml        # dbt package definitions
```

---

## Project Status

The ingestion, Bronze and Silver processing layers, Databricks integration, dbt transformations, and standalone documentation website have been implemented.

---

**Project:** Coinbase Data Pipeline  
**Focus:** Cloud Data Engineering, Lakehouse Architecture, Data Quality, and Analytics Engineering
