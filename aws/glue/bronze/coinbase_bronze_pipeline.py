
"""
Coinbase AWS Glue Bronze Pipeline

Purpose:
    Incrementally ingest raw Coinbase JSONL messages from S3
    into the existing Apache Iceberg Bronze table.

Source:
    s3://coinbase-bucket7350/raw/market_trades/

Target:
    glue_iceberg.coinbase_lakehouse.bronze_market_messages

Processing:
    1. Initialize Spark and the Iceberg Glue catalog.
    2. Validate the existing Bronze Iceberg table.
    3. Discover raw JSONL files in S3.
    4. Identify files not already recorded in Bronze.
    5. Read new files as raw text.
    6. Add source_file and ingested_at metadata.
    7. Append records to the Bronze Iceberg table.

"""

# ===========
# IMPORTS
# ===========

import sys
import logging

from datetime import datetime, timezone

import boto3

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark import SparkConf
from pyspark.context import SparkContext

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.storagelevel import StorageLevel


# ==================
# CONFIGURATION
# ==================

AWS_REGION = "eu-north-1"

S3_BUCKET = "coinbase-bucket7350"

RAW_PREFIX = "raw/market_trades/"

BRONZE_TABLE = (
    "glue_iceberg.coinbase_lakehouse.bronze_market_messages"
)

ICEBERG_WAREHOUSE = (
    "s3://coinbase-bucket7350/coinbase-warehouse/"
)

EXPECTED_BRONZE_COLUMNS = {
    "raw_message",
    "source_file",
    "ingested_at",
}


# =============
#  LOGGING
# =============

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

logger = logging.getLogger("coinbase_bronze_pipeline")


# ====================
#  GLUE ARGUMENTS
# ====================

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME"]
)


# =====================================
# SPARK AND ICEBERG INITIALIZATION
# =====================================

logger.info("Configuring Spark with Apache Iceberg.")

spark_conf = (
    SparkConf()
    .set(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    )
    .set(
        "spark.sql.catalog.glue_iceberg",
        "org.apache.iceberg.spark.SparkCatalog"
    )
    .set(
        "spark.sql.catalog.glue_iceberg.catalog-impl",
        "org.apache.iceberg.aws.glue.GlueCatalog"
    )
    .set(
        "spark.sql.catalog.glue_iceberg.io-impl",
        "org.apache.iceberg.aws.s3.S3FileIO"
    )
    .set(
        "spark.sql.catalog.glue_iceberg.warehouse",
        ICEBERG_WAREHOUSE
    )
    .set(
        "spark.sql.defaultCatalog",
        "glue_iceberg"
    )
)

# Create SparkContext with Iceberg configuration already applied.
sc = SparkContext.getOrCreate(
    conf=spark_conf
)

# Initialize Glue and Spark sessions.
glue_context = GlueContext(sc)

spark = glue_context.spark_session

# Initialize the Glue job.
job = Job(glue_context)

job.init(
    args["JOB_NAME"],
    args
)

# Initialize S3 client.
s3_client = boto3.client(
    "s3",
    region_name=AWS_REGION
)

logger.info("Spark and Iceberg initialization completed.")


# ===================================
#  VALIDATE BRONZE ICEBERG TABLE
# ==================================

def validate_bronze_table():
    """
    Verify that the existing Bronze Iceberg table is accessible
    and contains the required columns.

    The production pipeline must not automatically create
    or replace this table.
    """

    logger.info(
        "Validating Bronze table: %s",
        BRONZE_TABLE
    )

    try:
        bronze_df = spark.table(BRONZE_TABLE)

        actual_columns = set(bronze_df.columns)

        missing_columns = (EXPECTED_BRONZE_COLUMNS - actual_columns)

        if missing_columns:
            raise RuntimeError(
                "Bronze schema validation failed. "
                f"Missing columns: {sorted(missing_columns)}"
            )

    except Exception as exc:
        raise RuntimeError(
            f"Unable to validate Bronze table: {BRONZE_TABLE}. "
            "Check that the Iceberg table exists and that the "
            "Glue execution role has the required permissions."
        ) from exc

    logger.info("Bronze table validation successful.")


# ===================================
# DISCOVER RAW JSONL FILES IN S3
# ===================================

def list_raw_jsonl_files():
    """
    Discover non-empty JSONL files under the raw S3 prefix.

    Uses an S3 paginator so discovery works across multiple
    pages of S3 objects.
    """

    logger.info(
        "Discovering raw files in s3://%s/%s",
        S3_BUCKET,
        RAW_PREFIX
    )

    paginator = s3_client.get_paginator("list_objects_v2")

    discovered_files = []

    pages = paginator.paginate(
        Bucket=S3_BUCKET,
        Prefix=RAW_PREFIX
    )

    for page in pages:

        for obj in page.get("Contents", []):

            key = obj["Key"]

            object_size = obj["Size"]

            # Only process jsonl files.
            if not key.lower().endswith(".jsonl"):
                continue

            # Skip zero byte objects.
            if object_size == 0:

                logger.warning(
                    "Skipping zero-byte file: s3://%s/%s", S3_BUCKET, key)
                continue

            file_uri = (f"s3://{S3_BUCKET}/{key}")
            discovered_files.append(file_uri)

    logger.info("Total eligible JSONL files discovered: %s", len(discovered_files))
    return discovered_files


# ==============================
#  IDENTIFY UNPROCESSED FILES
# ==============================

def identify_unprocessed_files(discovered_files):
    """
    Identify source files that have not already been ingested
    into the Bronze Iceberg table.

    Uses a Spark left-anti join against existing source_file
    values rather than collecting the existing checkpoint
    values into Python.
    """

    if not discovered_files:
        logger.info("No source files available for checkpoint comparison.")
        return []

    logger.info("Checking discovered files against Bronze checkpoints.")

    candidate_schema = StructType([
        StructField(
            "source_file",
            StringType(),
            nullable=False
        )
    ])

    candidates_df = spark.createDataFrame(
        [(path,) for path in discovered_files],
        schema=candidate_schema
    )

    existing_files_df = (
        spark.table(BRONZE_TABLE)
        .select("source_file")
        .where(F.col("source_file").isNotNull()).distinct()
    )

    unprocessed_df = candidates_df.join(
        existing_files_df,
        on="source_file",
        how="left_anti"
    )

    unprocessed_files = [
        row["source_file"]
        for row in unprocessed_df.collect()
    ]

    logger.info("New files identified: %s", len(unprocessed_files))
    return unprocessed_files


# =============================================
#  READ RAW FILES AND BUILD BRONZE DATAFRAME
# =============================================

def build_bronze_dataframe(unprocessed_files):
    """
    Read new JSONL files as plain text.

    Each JSONL line becomes one Bronze record.

    The original Coinbase message is preserved in raw_message.
    Nested JSON parsing is deliberately deferred to Silver.
    """

    logger.info("Reading %s unprocessed files.", len(unprocessed_files))

    raw_df = spark.read.text(unprocessed_files)

    bronze_df = (
        raw_df
        .withColumnRenamed("value", "raw_message")
        .withColumn("source_file", F.input_file_name())
        .withColumn("ingested_at", F.current_timestamp())
        .select(
            "raw_message",
            "source_file",
            "ingested_at"
        )
    )

    logger.info("Bronze DataFrame constructed successfully.")
    return bronze_df


# ===========================================
#  APPEND RECORDS TO BRONZE ICEBERG TABLE
# ===========================================

def append_to_bronze(bronze_df):
    """
    Append newly discovered records to the existing Iceberg table.

    Persisting the DataFrame avoids rereading the source files
    when counting records and subsequently appending them.
    """

    cached_df = bronze_df.persist(
        StorageLevel.MEMORY_AND_DISK
    )

    try:

        record_count = cached_df.count()

        logger.info("Records ready for Bronze ingestion: %s", record_count)

        if record_count == 0:

            logger.warning("No records were produced. " "Skipping the Iceberg append.")
            return 0

        logger.info("Appending %s records to %s.", record_count, BRONZE_TABLE)

        cached_df.writeTo(BRONZE_TABLE).append()

        logger.info("Iceberg append completed successfully.")
        return record_count

    finally:

        cached_df.unpersist()


# ==========================
# MAIN BRONZE PIPELINE
# ==========================

def run_bronze_pipeline():

    start_time = datetime.now(timezone.utc)

    logger.info("=" * 70)

    logger.info("Starting Coinbase Bronze ingestion pipeline.")

    logger.info("Glue job: %s", args["JOB_NAME"])

    logger.info("Start time: %s", start_time.isoformat())

    logger.info("=" * 70)

    # --------------------------------------
    #  Validate the existing Bronze table
    # --------------------------------------

    validate_bronze_table()

    # --------------------------------
    # Discover raw JSONL files in S3
    # --------------------------------

    discovered_files = list_raw_jsonl_files()

    if not discovered_files:

        logger.info("No eligible raw files found. " "Bronze pipeline has nothing to process.")
        return

    # --------------------------------------
    # Identify files not already processed
    # --------------------------------------

    unprocessed_files = identify_unprocessed_files(discovered_files)

    if not unprocessed_files:
        logger.info(
            "All discovered files are already represented "
            "in Bronze. No append is required."
        )
        return

    # ----------------------------------
    # Read new files as raw JSONL text
    # ----------------------------------

    bronze_df = build_bronze_dataframe(unprocessed_files)

    # -------------------------------
    # Append new records to Iceberg
    # -------------------------------

    appended_records = append_to_bronze(bronze_df)

    # -----------------------
    # Log execution summary
    # -----------------------

    end_time = datetime.now(timezone.utc)

    duration_seconds = (end_time - start_time).total_seconds()

    logger.info("=" * 70)

    logger.info("COINBASE BRONZE PIPELINE COMPLETED.")

    logger.info("Discovered files: %s",len(discovered_files))

    logger.info("New files processed: %s", len(unprocessed_files))

    logger.info("Records appended: %s",appended_records)

    logger.info("Execution duration: %.2f seconds",duration_seconds)

    logger.info("End time: %s",end_time.isoformat())

    logger.info("=" * 70)


# ===================
#  EXECUTE GLUE JOB
# ===================

try:

    run_bronze_pipeline()

    # Commit only after successful pipeline execution.
    job.commit()
    logger.info("AWS Glue Bronze job committed successfully.")

except Exception:
    logger.exception("Coinbase Bronze pipeline execution failed.")
    raise
