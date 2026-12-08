"""
coinbase_silver_pipeline.py

AWS Glue PySpark ETL pipeline for the Coinbase Lakehouse Silver layer.

Processing flow:
1. Identify unprocessed Bronze source files.
2. Read and parse Bronze JSON messages.
3. Validate Bronze message structure.
4. Extract market trades.
5. Normalize data types and timestamps.
6. Validate trade quality.
7. Deduplicate on (product_id, trade_id).
8. Identify unseen Silver business keys.
9. Append unseen trades to Silver Iceberg.
10. Record successful processing metrics in the ledger.

Commit order:
Silver FIRST -> Processing Ledger SECOND.

The Silver business-key check prevents duplicate Silver appends on retry.
Ledger recovery after a failed ledger commit requires separate handling.
"""

# ====================================
# 1. Module Documentation and Imports
# ====================================

import sys
import logging

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType,
    StructField,
    ArrayType,
    StringType,
    LongType
)


# ===============================================
# 2. Pipeline Configuration and Table References
# ===============================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    force=True
)

logger = logging.getLogger(__name__)

args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "WAREHOUSE_PATH",
        "BRONZE_TABLE",
        "SILVER_TABLE",
        "LEDGER_TABLE"
    ]
)

JOB_NAME = args["JOB_NAME"]
WAREHOUSE_PATH = args["WAREHOUSE_PATH"]
BRONZE_TABLE = args["BRONZE_TABLE"]
SILVER_TABLE = args["SILVER_TABLE"]
LEDGER_TABLE = args["LEDGER_TABLE"]


def create_spark_session(warehouse_path: str) -> SparkSession:
    """Initializes Spark with the AWS Glue Iceberg catalog."""

    return (
        SparkSession.builder
        .appName("coinbase_silver_pipeline")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        )
        .config(
            "spark.sql.catalog.glue_iceberg",
            "org.apache.iceberg.spark.SparkCatalog"
        )
        .config(
            "spark.sql.catalog.glue_iceberg.warehouse",
            warehouse_path
        )
        .config(
            "spark.sql.catalog.glue_iceberg.catalog-impl",
            "org.apache.iceberg.aws.glue.GlueCatalog"
        )
        .config(
            "spark.sql.catalog.glue_iceberg.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO"
        )
        .getOrCreate()
    )


# ==================================
# 3. Explicit Bronze Message Schema
# ==================================

trade_schema = StructType([
    StructField("product_id", StringType(), True),
    StructField("trade_id", StringType(), True),
    StructField("price", StringType(), True),
    StructField("size", StringType(), True),
    StructField("time", StringType(), True),
    StructField("side", StringType(), True)
])

event_schema = StructType([
    StructField("type", StringType(), True),
    StructField("trades", ArrayType(trade_schema), True),
    StructField(
        "subscriptions",
        StructType([
            StructField(
                "market_trades",
                ArrayType(StringType()),
                True
            )
        ]),
        True
    )
])

coinbase_schema = StructType([
    StructField("channel", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("sequence_num", LongType(), True),
    StructField("events", ArrayType(event_schema), True)
])


# ========================================================
# 4. Bronze Ingestion and Unprocessed-File Identification
# ========================================================

def get_unprocessed_files(
    spark: SparkSession,
    bronze_table: str,
    ledger_table: str
) -> DataFrame:
    """Returns Bronze source files without a successful ledger record."""

    df_bronze_files = (
        spark.table(bronze_table)
        .select("source_file")
        .distinct()
    )

    df_completed_ledger = (
        spark.table(ledger_table)
        .filter(F.col("status") == "SUCCESS")
        .select("source_file")
        .distinct()
    )

    return df_bronze_files.join(
        df_completed_ledger,
        on="source_file",
        how="left_anti"
    )


def read_bronze_batch(
    spark: SparkSession,
    bronze_table: str,
    df_unprocessed_files: DataFrame
) -> DataFrame:
    """Reads and parses only unprocessed Bronze records."""

    return (
        spark.table(bronze_table)
        .join(
            df_unprocessed_files,
            on="source_file",
            how="inner"
        )
        .withColumn(
            "parsed_message",
            F.from_json(
                F.trim(F.col("raw_message")),
                coinbase_schema
            )
        )
    )


# ==========================================
# 5. Bronze Message Metrics and Validation
# ==========================================

def compute_file_message_metrics(
    df_bronze_batch: DataFrame
) -> DataFrame:
    """
    Calculates per-file message metrics.

    A malformed message includes:
    - JSON that cannot be parsed.
    - Missing channel or timestamp.
    - A market_trades message with missing events.
    - A market_trades event with missing type or trades array.
    """

    event_is_malformed = F.exists(
        F.col("parsed_message.events"),
        lambda event: (
            event["type"].isNull()
            | event["trades"].isNull()
        )
    )

    malformed_condition = (
        F.col("parsed_message").isNull()
        | F.col("parsed_message.channel").isNull()
        | F.col("parsed_message.timestamp").isNull()
        | (
            (F.col("parsed_message.channel") == "market_trades")
            & (
                F.col("parsed_message.events").isNull()
                | event_is_malformed
            )
        )
    )

    parsed_trade_count = (
        F.when(
            F.col("parsed_message.channel") == "market_trades",
            F.coalesce(
                F.size(
                    F.flatten(
                        F.col("parsed_message.events.trades")
                    )
                ),
                F.lit(0)
            )
        )
        .otherwise(F.lit(0))
    )

    return (
        df_bronze_batch
        .groupBy("source_file")
        .agg(
            F.count("*")
            .cast("bigint")
            .alias("bronze_message_count"),

            F.sum(
                F.when(malformed_condition, 1).otherwise(0)
            )
            .cast("bigint")
            .alias("malformed_message_count"),

            F.sum(parsed_trade_count)
            .cast("bigint")
            .alias("parsed_trade_count")
        )
    )


def validate_bronze_messages(
    df_file_msg_metrics: DataFrame
) -> None:
    """Rejects malformed Bronze messages before transformation."""

    metrics = (
        df_file_msg_metrics
        .agg(
            F.sum("bronze_message_count").alias("total_messages"),
            F.sum("malformed_message_count").alias("malformed_messages"),
            F.sum("parsed_trade_count").alias("parsed_trades")
        )
        .collect()[0]
    )

    total_messages = metrics["total_messages"] or 0
    malformed_messages = metrics["malformed_messages"] or 0
    parsed_trades = metrics["parsed_trades"] or 0

    logger.info(
        "Bronze validation: messages=%d, malformed=%d, parsed_trades=%d",
        total_messages,
        malformed_messages,
        parsed_trades
    )

    if total_messages == 0:
        raise ValueError(
            "Bronze validation failed: no Bronze messages were read."
        )

    if malformed_messages > 0:
        raise ValueError(
            f"Bronze validation failed: {malformed_messages} malformed "
            "message(s) detected. Files remain eligible for retry."
        )

    logger.info("Bronze message validation PASSED.")


# ============================================
# 6. JSON Parsing and Market Trade Extraction
# ============================================

def extract_market_trades(
    df_bronze_batch: DataFrame
) -> DataFrame:
    """Extracts trades by exploding the nested events and trades arrays."""

    return (
        df_bronze_batch
        .filter(
            F.col("parsed_message").isNotNull()
            & (F.col("parsed_message.channel") == "market_trades")
        )
        .select(
            F.col("parsed_message.channel").alias("channel"),
            F.col("parsed_message.timestamp").alias("message_timestamp"),
            F.col("parsed_message.sequence_num").alias("sequence_num"),
            F.explode(
                F.col("parsed_message.events")
            ).alias("event"),
            "source_file",
            "ingested_at"
        )
        .withColumn(
            "event_type",
            F.col("event.type")
        )
        .select(
            "channel",
            "message_timestamp",
            "sequence_num",
            "event_type",
            F.explode(
                F.col("event.trades")
            ).alias("trade"),
            "source_file",
            "ingested_at"
        )
    )


# =================================================
# 7. Data Type Casting and Timestamp Normalization
# =================================================

def cast_and_normalize_trades(
    df_extracted: DataFrame
) -> DataFrame:
    """Flattens trade fields and converts strings to appropriate data types."""

    return (
        df_extracted
        .select(
            "channel",

            F.to_timestamp(
                F.col("message_timestamp")
            ).alias("source_timestamp"),

            "sequence_num",
            "event_type",

            F.col("trade.product_id").alias("product_id"),
            F.col("trade.trade_id").alias("trade_id"),

            F.col("trade.price")
            .cast("decimal(18,8)")
            .alias("price"),

            F.col("trade.size")
            .cast("decimal(18,8)")
            .alias("size"),

            F.to_timestamp(
                F.col("trade.time")
            ).alias("trade_time"),

            F.upper(
                F.trim(F.col("trade.side"))
            ).alias("side"),

            "source_file",
            "ingested_at"
        )
    )


# ==================================
# 8. Silver Data-Quality Validation
# ==================================

def validate_silver_quality(
    df_silver_typed: DataFrame
) -> None:
    """
    Validates all extracted trade records before deduplication.

    Empty trade batches are allowed because Bronze structural
    validation has already established that the messages are valid.
    """

    metrics = (
        df_silver_typed
        .agg(
            F.count("*").alias("total_rows"),

            F.sum(
                F.when(
                    F.col("product_id").isNull()
                    | F.col("trade_id").isNull()
                    | F.col("price").isNull()
                    | F.col("size").isNull()
                    | F.col("source_timestamp").isNull()
                    | F.col("trade_time").isNull()
                    | F.col("side").isNull()
                    | F.col("event_type").isNull()
                    | F.col("source_file").isNull()
                    | F.col("ingested_at").isNull(),
                    1
                ).otherwise(0)
            ).alias("null_required_fields"),

            F.sum(
                F.when(
                    (F.col("price") <= 0)
                    | (F.col("size") <= 0),
                    1
                ).otherwise(0)
            ).alias("non_positive_amounts"),

            F.sum(
                F.when(
                    (F.trim(F.col("trade_id")) == "")
                    | (~F.col("trade_id").rlike("^[0-9]+$")),
                    1
                ).otherwise(0)
            ).alias("invalid_trade_ids"),

            F.sum(
                F.when(
                    F.col("trade_time") > (
                        F.current_timestamp()
                        + F.expr("INTERVAL 5 MINUTES")
                    ),
                    1
                ).otherwise(0)
            ).alias("future_timestamps")
        )
        .collect()[0]
    )

    total_rows = metrics["total_rows"]

    if total_rows == 0:
        logger.info(
            "No market trades extracted. "
            "Bronze messages were structurally valid."
        )
        return

    null_required_fields = metrics["null_required_fields"] or 0
    non_positive_amounts = metrics["non_positive_amounts"] or 0
    invalid_trade_ids = metrics["invalid_trade_ids"] or 0
    future_timestamps = metrics["future_timestamps"] or 0

    if (
        null_required_fields > 0
        or non_positive_amounts > 0
        or invalid_trade_ids > 0
        or future_timestamps > 0
    ):
        raise ValueError(
            f"Silver Quality Gate FAILED: {metrics}"
        )

    logger.info(
        "Silver Quality Gate PASSED: %d valid trade records.",
        total_rows
    )


# ====================================================
# 9. Deduplication and Deterministic Record Selection
# ====================================================

def deduplicate_trades(
    df_silver_typed: DataFrame
) -> tuple:
    """
    Deduplicates on (product_id, trade_id).

    Selection priority:
    1. Prefer update events over snapshot events.
    2. Prefer the latest source timestamp.
    3. Prefer the latest ingestion timestamp.
    4. Use source_file as a deterministic final tie-breaker.
    """

    window_spec = (
        Window
        .partitionBy("product_id", "trade_id")
        .orderBy(
            F.when(
                F.col("event_type") == "update",
                1
            ).otherwise(2).asc(),

            F.col("source_timestamp").desc_nulls_last(),
            F.col("ingested_at").desc_nulls_last(),
            F.col("source_file").asc()
        )
    )

    before_count = df_silver_typed.count()

    df_silver_dedup = (
        df_silver_typed
        .withColumn(
            "rn",
            F.row_number().over(window_spec)
        )
        .filter(F.col("rn") == 1)
        .drop("rn")
        .cache()
    )

    after_count = df_silver_dedup.count()

    return df_silver_dedup, before_count, after_count


def validate_deduplication(
    df_silver_dedup: DataFrame,
    before_count: int,
    after_count: int
) -> None:
    """Verifies that the deduplicated batch has unique business keys."""

    metrics = (
        df_silver_dedup
        .agg(
            F.count("*").alias("total_rows"),
            F.countDistinct(
                "product_id",
                "trade_id"
            ).alias("unique_keys")
        )
        .collect()[0]
    )

    if (
        after_count > before_count
        or metrics["total_rows"] != metrics["unique_keys"]
        or metrics["total_rows"] != after_count
    ):
        raise ValueError(
            f"Deduplication validation FAILED: {metrics}"
        )

    removed_count = before_count - after_count

    logger.info(
        "Deduplication PASSED: before=%d, after=%d, removed=%d.",
        before_count,
        after_count,
        removed_count
    )


# ==========================================
# 10. Existing Silver Business Key Detection
# ==========================================

def detect_new_silver_trades(
    spark: SparkSession,
    silver_table: str,
    df_silver_dedup: DataFrame
) -> DataFrame:
    """Returns only trades whose business keys do not exist in Silver."""

    df_existing_keys = (
        spark.table(silver_table)
        .select(
            "product_id",
            "trade_id"
        )
        .distinct()
    )

    return df_silver_dedup.join(
        df_existing_keys,
        on=["product_id", "trade_id"],
        how="left_anti"
    )


# =============================
# 11. Incremental Silver Write
# =============================

def write_silver_trades(
    df_silver_new: DataFrame,
    silver_table: str,
    new_silver_count: int
) -> None:
    """Appends unseen trades to the Silver Iceberg table."""

    if new_silver_count > 0:

        df_silver_new.writeTo(
            silver_table
        ).append()

        logger.info(
            "Appended %d new trades to %s.",
            new_silver_count,
            silver_table
        )

    else:

        logger.info(
            "No unseen business keys. Silver append skipped."
        )


# ============================
# 12. Processing Ledger Write
# ============================

def write_processing_ledger(
    df_unprocessed_files: DataFrame,
    df_file_msg_metrics: DataFrame,
    df_valid_per_file: DataFrame,
    df_new_per_file: DataFrame,
    ledger_table: str,
    unprocessed_count: int
) -> None:
    """
    Records successful processing metrics for every unprocessed file.

    Files with zero extracted trades are still checkpointed with
    zero valid_trade_count and zero new_trade_count.
    """

    df_ledger_updates = (
        df_unprocessed_files
        .join(
            df_file_msg_metrics,
            on="source_file",
            how="left"
        )
        .join(
            df_valid_per_file,
            on="source_file",
            how="left"
        )
        .join(
            df_new_per_file,
            on="source_file",
            how="left"
        )
        .select(
            "source_file",

            F.current_timestamp().alias("processed_at"),

            F.coalesce(
                F.col("bronze_message_count"),
                F.lit(0)
            ).cast("bigint").alias("bronze_message_count"),

            F.coalesce(
                F.col("parsed_trade_count"),
                F.lit(0)
            ).cast("bigint").alias("parsed_trade_count"),

            F.coalesce(
                F.col("valid_trade_count"),
                F.lit(0)
            ).cast("bigint").alias("valid_trade_count"),

            F.coalesce(
                F.col("new_trade_count"),
                F.lit(0)
            ).cast("bigint").alias("new_trade_count"),

            F.lit("SUCCESS").alias("status")
        )
    )

    df_ledger_updates.writeTo(
        ledger_table
    ).append()

    logger.info(
        "Updated processing ledger with %d successful file record(s).",
        unprocessed_count
    )


# ==================================================================
# 13. Pipeline Orchestration, Failure Handling and Resource Cleanup
# ==================================================================

def run_silver_pipeline(
    spark: SparkSession
) -> None:
    """Runs the incremental Bronze-to-Silver pipeline."""

    df_unprocessed_files = None
    df_bronze_batch = None
    df_silver_dedup = None
    df_silver_new = None
    df_new_per_file = None

    try:

        # Step 1: Identify unprocessed Bronze files

        df_unprocessed_files = get_unprocessed_files(
            spark,
            BRONZE_TABLE,
            LEDGER_TABLE
        ).cache()

        unprocessed_count = df_unprocessed_files.count()

        logger.info(
            "Unprocessed Bronze files detected: %d",
            unprocessed_count
        )

        if unprocessed_count == 0:

            logger.info(
                "No unprocessed Bronze files found. "
                "Pipeline exiting gracefully (0 writes)."
            )

            return

        # Step 2: Read and parse Bronze records

        df_bronze_batch = read_bronze_batch(
            spark,
            BRONZE_TABLE,
            df_unprocessed_files
        ).cache()

        # Step 3: Calculate file metrics

        df_file_msg_metrics = compute_file_message_metrics(
            df_bronze_batch
        )

        # Step 4: Validate Bronze messages

        validate_bronze_messages(
            df_file_msg_metrics
        )

        # Step 5: Extract market trades

        df_extracted = extract_market_trades(
            df_bronze_batch
        )

        # Step 6: Normalize data types

        df_silver_typed = cast_and_normalize_trades(
            df_extracted
        )

        # Step 7: Validate all extracted trade records
        # This happens BEFORE deduplication.

        validate_silver_quality(
            df_silver_typed
        )

        # Step 8: Deduplicate within the incoming batch

        (
            df_silver_dedup,
            before_count,
            after_count
        ) = deduplicate_trades(
            df_silver_typed
        )

        # Step 9: Verify deduplication

        validate_deduplication(
            df_silver_dedup,
            before_count,
            after_count
        )

        # Step 10: Calculate valid trade counts per file

        df_valid_per_file = (
            df_silver_dedup
            .groupBy("source_file")
            .agg(
                F.count("*")
                .cast("bigint")
                .alias("valid_trade_count")
            )
        )

        # Step 11: Identify trades not already in Silver

        df_silver_new = detect_new_silver_trades(
            spark,
            SILVER_TABLE,
            df_silver_dedup
        ).cache()

        new_silver_count = df_silver_new.count()

        logger.info(
            "Unseen Silver trades to append: %d",
            new_silver_count
        )

        # Step 12: Calculate new trades per file
        # Materialize BEFORE the Silver commit.

        df_new_per_file = (
            df_silver_new
            .groupBy("source_file")
            .agg(
                F.count("*")
                .cast("bigint")
                .alias("new_trade_count")
            )
            .cache()
        )

        df_new_per_file.count()

        # Preserve per-file metrics independently of Silver table lineage.

        new_per_file_schema = df_new_per_file.schema
        new_per_file_rows = df_new_per_file.collect()

        df_new_per_file.unpersist()

        df_new_per_file = spark.createDataFrame(
            new_per_file_rows,
            schema=new_per_file_schema
        )

        logger.info(
            "Per-file new trade metrics preserved independently."
        )

        # Step 13: Commit Silver FIRST

        write_silver_trades(
            df_silver_new,
            SILVER_TABLE,
            new_silver_count
        )

        # Step 14: Commit processing ledger SECOND

        write_processing_ledger(
            df_unprocessed_files,
            df_file_msg_metrics,
            df_valid_per_file,
            df_new_per_file,
            LEDGER_TABLE,
            unprocessed_count
        )

        logger.info(
            "Coinbase Silver pipeline processing completed successfully."
        )

    except Exception as exc:

        logger.error(
            "Coinbase Silver pipeline failed: %s",
            exc,
            exc_info=True
        )

        raise

    finally:

        for df in [
            df_new_per_file,
            df_silver_new,
            df_silver_dedup,
            df_bronze_batch,
            df_unprocessed_files
        ]:

            if df is not None:
                df.unpersist()


# ===================================
# 14. Pipeline Execution Entry Point
# ===================================

def main() -> None:

    spark = create_spark_session(
        WAREHOUSE_PATH
    )

    glue_context = GlueContext(
        spark.sparkContext
    )

    job = Job(
        glue_context
    )

    job.init(
        JOB_NAME,
        args
    )

    try:

        logger.info(
            "Starting AWS Glue job '%s'...",
            JOB_NAME
        )

        run_silver_pipeline(
            spark
        )

        job.commit()

        logger.info(
            "AWS Glue job '%s' completed and committed successfully.",
            JOB_NAME
        )

    except Exception:

        logger.error(
            "AWS Glue job '%s' aborted due to pipeline failure.",
            JOB_NAME
        )

        raise


if __name__ == "__main__":
    main()

