
import json
import logging
import os
import threading
import uuid
from datetime import datetime, timezone

import boto3
import websocket


# ---------
# Logging
# ---------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


# ----------------------------------------
# AWS clients and WebSocket configuration
# ----------------------------------------

s3_client = boto3.client("s3")

WS_URL = "wss://advanced-trade-ws.coinbase.com"

# Reserve time for final uploads and Lambda shutdown.
LAMBDA_SAFETY_MARGIN_SECONDS = 15


# --------------------------
# Environment configuration
# --------------------------

def load_config():
    """
    Load and validate Lambda environment variables.
    """

    s3_bucket = os.environ.get("S3_BUCKET", "").strip()
    s3_prefix = os.environ.get("S3_PREFIX", "").strip()
    product_ids = os.environ.get("PRODUCT_IDS", "")

    if not s3_bucket:
        raise ValueError("S3_BUCKET is missing")

    if not s3_prefix:
        raise ValueError("S3_PREFIX is missing")

    if not product_ids.strip():
        raise ValueError("PRODUCT_IDS is missing")

    try:
        capture_duration = int(
            os.environ.get("CAPTURE_DURATION_SECONDS", "60")
        )
    except ValueError:
        raise ValueError(
            "CAPTURE_DURATION_SECONDS must be a valid integer"
        )

    try:
        batch_size = int(
            os.environ.get("BATCH_SIZE", "50")
        )
    except ValueError:
        raise ValueError(
            "BATCH_SIZE must be a valid integer"
        )

    if capture_duration <= 0:
        raise ValueError(
            "CAPTURE_DURATION_SECONDS must be greater than 0"
        )

    if batch_size <= 0:
        raise ValueError(
            "BATCH_SIZE must be greater than 0"
        )

    product_ids_list = list(
        dict.fromkeys(
            product.strip()
            for product in product_ids.split(",")
            if product.strip()
        )
    )

    if not product_ids_list:
        raise ValueError(
            "PRODUCT_IDS must contain at least one valid product ID"
        )

    return {
        "s3_bucket": s3_bucket,
        "s3_prefix": s3_prefix.rstrip("/") + "/",
        "product_ids": product_ids_list,
        "capture_duration": capture_duration,
        "batch_size": batch_size
    }


# ------------------
# S3 batch uploader
# ------------------

def upload_batch_to_s3(
    messages: list[str],
    s3_bucket: str,
    s3_prefix: str
) -> str | None:
    """
    Upload raw WebSocket JSON messages to S3 as JSON Lines.

    Returns the uploaded S3 object key.
    Returns None when the buffer is empty.
    """

    if not messages:
        logger.info("Batch is empty. Nothing to upload.")
        return None

    timestamp = datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%SZ"
    )

    unique_id = uuid.uuid4().hex

    s3_key = (
        f"{s3_prefix}"
        f"trades_{timestamp}_{unique_id}.jsonl"
    )

    jsonl_body = "\n".join(messages) + "\n"

    try:
        s3_client.put_object(
            Bucket=s3_bucket,
            Key=s3_key,
            Body=jsonl_body.encode("utf-8"),
            ContentType="application/x-ndjson"
        )

    except Exception:
        logger.exception(
            "Failed to upload batch to S3: s3://%s/%s",
            s3_bucket,
            s3_key
        )
        raise

    logger.info(
        "Successfully uploaded %s WebSocket messages to s3://%s/%s",
        len(messages),
        s3_bucket,
        s3_key
    )

    return s3_key


# ---------------
# Lambda handler
# ---------------

def lambda_handler(event, context):

    logger.info("Starting Coinbase WebSocket ingestion.")

    config = load_config()

    s3_bucket = config["s3_bucket"]
    s3_prefix = config["s3_prefix"]
    product_ids = config["product_ids"]
    capture_duration = config["capture_duration"]
    batch_size = config["batch_size"]

    # Check remaining Lambda execution time.
    remaining_seconds = (
        context.get_remaining_time_in_millis() / 1000
    )

    maximum_capture_duration = (
        remaining_seconds - LAMBDA_SAFETY_MARGIN_SECONDS
    )

    if maximum_capture_duration <= 0:
        raise RuntimeError(
            "Insufficient Lambda execution time to start ingestion."
        )

    if capture_duration > maximum_capture_duration:
        raise RuntimeError(
            "Configured capture duration exceeds the safe "
            "remaining Lambda execution time."
        )

    # Ingestion state.
    messages = []
    uploaded_keys = []
    callback_errors = []

    connection_opened = threading.Event()
    capture_finished = threading.Event()

    capture_timer = None
    message_count = 0

    # ----------------
    # Buffer flushing
    # ----------------

    def flush_buffer():
        """
        Upload buffered messages and clear them only
        after a successful S3 upload.
        """

        if not messages:
            return

        uploaded_key = upload_batch_to_s3(
            messages,
            s3_bucket,
            s3_prefix
        )

        if uploaded_key:
            uploaded_keys.append(uploaded_key)
            messages.clear()

    # --------------
    # Capture timer
    # --------------

    def stop_capture(ws):
        """
        Stop WebSocket capture after the configured duration.
        """

        logger.info(
            "Capture duration of %s seconds reached.",
            capture_duration
        )

        capture_finished.set()
        ws.close()

    # --------------------
    # WebSocket callbacks
    # --------------------

    def on_open(ws):
        nonlocal capture_timer

        logger.info("Connected to Coinbase WebSocket.")

        subscribe_message = {
            "type": "subscribe",
            "product_ids": product_ids,
            "channel": "market_trades"
        }

        ws.send(json.dumps(subscribe_message))

        connection_opened.set()

        # Start capture only after connection and subscription send.
        capture_timer = threading.Timer(
            capture_duration,
            stop_capture,
            args=(ws,)
        )

        capture_timer.daemon = True
        capture_timer.start()

        logger.info(
            "Subscribed to products: %s",
            product_ids
        )

        logger.info(
            "Capturing messages for %s seconds.",
            capture_duration
        )

    def on_message(ws, message):
        nonlocal message_count

        # Preserve the original JSON message.
        messages.append(message)
        message_count += 1

        if message_count % 100 == 0:
            logger.info(
                "Received %s WebSocket messages.",
                message_count
            )

        # Flush when the configured batch size is reached.
        if len(messages) >= batch_size:

            try:
                flush_buffer()

            except Exception as exc:
                callback_errors.append(exc)

                logger.exception(
                    "Batch upload failed. Closing WebSocket."
                )

                ws.close()

    def on_error(ws, error):

        callback_errors.append(error)

        logger.error(
            "Coinbase WebSocket error: %s",
            error
        )

    def on_close(ws, close_status_code, close_msg):

        logger.info(
            "WebSocket closed. Status: %s, Message: %s",
            close_status_code,
            close_msg
        )

    # ----------------------
    # WebSocket application
    # ----------------------

    ws_app = websocket.WebSocketApp(
        WS_URL,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close
    )

    # --------------
    # Run ingestion
    # --------------

    try:

        ws_app.run_forever(
            ping_interval=20,
            ping_timeout=10
        )

    finally:

        # Stop the timer if the connection closes early.
        if capture_timer is not None:
            capture_timer.cancel()

        # Attempt to upload any messages still buffered.
        flush_buffer()

    # ---------------------
    # Execution validation
    # ---------------------

    if not connection_opened.is_set():

        raise RuntimeError(
            "Could not establish Coinbase WebSocket connection."
        )

    if not capture_finished.is_set():

        raise RuntimeError(
            "WebSocket connection closed before the configured "
            "capture duration completed."
        )

    if callback_errors:

        raise RuntimeError(
            "WebSocket ingestion encountered an error: "
            f"{callback_errors[0]}"
        )

    # ----------------------
    # Successful completion
    # ----------------------

    logger.info(
        "Coinbase ingestion completed successfully."
    )

    logger.info(
        "Total WebSocket messages received: %s",
        message_count
    )

    logger.info(
        "Total S3 files uploaded: %s",
        len(uploaded_keys)
    )

    return {
        "statusCode": 200,
        "message_count": message_count,
        "uploaded_files": uploaded_keys
    }
