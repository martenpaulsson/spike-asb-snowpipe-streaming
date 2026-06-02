"""
Azure Function: ASB → Snowpipe Streaming bridge.

Pattern: Strict per-message ack after Snowflake commit.

Flow:
  1. Receive message from ASB (auto_complete=False)
  2. Parse & validate
  3. Map to target row format
  4. Insert via Snowpipe Streaming
  5. Wait for commit confirmation
  6. Acknowledge message to ASB
  7. On error: abandon message (ASB redelivers)
"""

import json
import logging
from datetime import datetime, timezone

import azure.functions as func

from snowpipe_client import get_client

app = func.FunctionApp()
logger = logging.getLogger(__name__)


@app.service_bus_queue_trigger(
    arg_name="message",
    queue_name="%ASB_QUEUE_NAME%",
    connection="ASB_CONNECTION_STRING",
    auto_complete=False,
)
def asb_to_snowflake(message: func.ServiceBusMessage) -> None:
    """
    Process a single ASB message and ingest into Snowflake via Snowpipe Streaming.
    Message is only acknowledged after Snowflake confirms the commit.
    """
    msg_id = message.message_id
    logger.info(f"Processing message: {msg_id}")

    try:
        # ── Step 2: Parse & Validate ──────────────────────────────────────
        body = message.get_body().decode("utf-8")
        payload = json.loads(body)

        if not isinstance(payload, dict):
            raise ValueError(f"Expected JSON object, got {type(payload).__name__}")

        # ── Step 3: Map to target row format ──────────────────────────────
        enqueue_time = message.enqueued_time_utc
        if enqueue_time and enqueue_time.tzinfo:
            enqueue_time = enqueue_time.replace(tzinfo=None)

        row = {
            "MSG_ID": msg_id,
            "SEQUENCE_NUMBER": message.sequence_number,
            "ENQUEUE_TIME": enqueue_time.isoformat() if enqueue_time else None,
            "PAYLOAD": json.dumps(payload),  # VARIANT column accepts JSON string
            "CONTENT_TYPE": message.content_type,
            "SUBJECT": message.subject,
            "CORRELATION_ID": message.correlation_id,
            "_INGESTED_AT": datetime.now(timezone.utc).replace(tzinfo=None).isoformat(),
            "_CHANNEL_NAME": "SPIKE_ASB_CHANNEL_01",
            "_OFFSET_TOKEN": None,  # Will be set after insert
        }

        # ── Step 4: Insert via Snowpipe Streaming ─────────────────────────
        client = get_client()
        offset_token = client.insert_row(row)
        row["_OFFSET_TOKEN"] = offset_token

        # ── Step 5: Wait for commit confirmation ──────────────────────────
        committed = client.wait_for_commit(offset_token, timeout_seconds=30.0)
        if not committed:
            raise TimeoutError(
                f"Snowpipe Streaming commit timed out for offset_token={offset_token}"
            )

        # ── Step 6: Acknowledge message to ASB ────────────────────────────
        # In the v2 Python model with auto_complete=False, returning normally
        # from the function completes the message. If we need explicit control,
        # we use the message_actions parameter (shown in comment below).
        #
        # With explicit ServiceBusMessageActions:
        #   message_actions.complete_message(message)
        #
        logger.info(
            f"Message {msg_id} committed to Snowflake (offset={offset_token}) and acknowledged."
        )

    except Exception as exc:
        # ── Step 7: Error handling ────────────────────────────────────────
        logger.error(
            f"Failed to process message {msg_id} "
            f"(delivery_count={message.delivery_count}): {exc}",
            exc_info=True,
        )
        # Raising the exception causes the Functions runtime to abandon the message,
        # which returns it to the queue for redelivery.
        # After max delivery count, ASB moves it to the dead-letter queue.
        raise
