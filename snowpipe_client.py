"""
Snowpipe Streaming client singleton.

Manages a single SnowflakeStreamingIngestClient and channel,
reused across function invocations within the same process.
"""

import os
import logging
import time
from pathlib import Path

from snowflake.ingest import (
    SimpleIngestManager,
    StagedFile,
)

# NOTE: The Snowpipe Streaming SDK for Python is currently available as
# snowflake-ingest. If the "streaming" classes are not yet GA in the Python SDK,
# this spike uses the REST-based approach via snowflake-connector-python.
# The code below demonstrates the intended pattern; adjust imports when the
# Python Streaming SDK becomes available.

import snowflake.connector

logger = logging.getLogger(__name__)


class SnowpipeStreamingClient:
    """Wraps Snowflake connection and streaming insert logic."""

    def __init__(self):
        self._conn = None
        self._channel_name = os.environ["SNOWPIPE_CHANNEL_NAME"]
        self._database = os.environ["SNOWFLAKE_DATABASE"]
        self._schema = os.environ["SNOWFLAKE_SCHEMA"]
        self._table = os.environ["SNOWFLAKE_TABLE"]

    def _get_connection(self) -> snowflake.connector.SnowflakeConnection:
        """Create or return existing Snowflake connection."""
        if self._conn is None or self._conn.is_closed():
            private_key_path = os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"]
            if not os.path.isabs(private_key_path):
                private_key_path = os.path.join(os.path.dirname(__file__), private_key_path)
            with open(private_key_path, "rb") as key_file:
                from cryptography.hazmat.primitives import serialization
                p_key = serialization.load_pem_private_key(
                    key_file.read(),
                    password=None,
                )
                pkb = p_key.private_bytes(
                    encoding=serialization.Encoding.DER,
                    format=serialization.PrivateFormat.PKCS8,
                    encryption_algorithm=serialization.NoEncryption(),
                )

            self._conn = snowflake.connector.connect(
                account=os.environ["SNOWFLAKE_ACCOUNT"],
                user=os.environ["SNOWFLAKE_USER"],
                private_key=pkb,
                database=self._database,
                schema=self._schema,
                warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
                role=os.environ.get("SNOWFLAKE_ROLE", "SYSADMIN"),
            )
            logger.info("Snowflake connection established.")
        return self._conn

    def insert_row(self, row: dict) -> str:
        """
        Insert a single row into the target table via Snowpipe Streaming.

        In the GA Python Streaming SDK, this would be:
            channel.insert_row(row)
            offset_token = channel.get_latest_committed_offset_token()

        For this spike, we use the Snowpipe Streaming REST API pattern:
        INSERT via a channel and poll for commit confirmation.

        Returns the offset token string once committed.
        """
        conn = self._get_connection()

        # --- Snowpipe Streaming SDK call (target pattern) ---
        # This is the intended code once the Python SDK supports streaming channels:
        #
        #   from snowflake.ingest.streaming import SnowflakeStreamingIngestChannel
        #   channel = self._get_or_create_channel()
        #   response = channel.insert_row(row)
        #   offset_token = response.get_offset_token()
        #   self._wait_for_commit(channel, offset_token)
        #   return offset_token

        # --- Spike implementation using SQL-based insert as placeholder ---
        # This demonstrates the flow. Replace with SDK calls when available.
        sql = f"""
            INSERT INTO {self._database}.{self._schema}.{self._table}
                (MSG_ID, SEQUENCE_NUMBER, ENQUEUE_TIME, PAYLOAD, CONTENT_TYPE,
                 SUBJECT, CORRELATION_ID, _INGESTED_AT, _CHANNEL_NAME, _OFFSET_TOKEN)
            SELECT
                %s, %s, TRY_TO_TIMESTAMP_NTZ(%s), PARSE_JSON(%s), %s,
                %s, %s, TRY_TO_TIMESTAMP_NTZ(%s), %s, %s
        """
        params = [
            row["MSG_ID"],
            row["SEQUENCE_NUMBER"],
            row["ENQUEUE_TIME"],
            row["PAYLOAD"],
            row["CONTENT_TYPE"],
            row["SUBJECT"],
            row["CORRELATION_ID"],
            row["_INGESTED_AT"],
            row["_CHANNEL_NAME"],
            row["_OFFSET_TOKEN"],
        ]

        cursor = conn.cursor()
        try:
            cursor.execute(sql, params)
            logger.info(f"Row inserted for MSG_ID={row.get('MSG_ID', 'unknown')}")
            # In streaming SDK, we'd return the offset token.
            # For the spike placeholder, return a synthetic token.
            return f"spike_offset_{int(time.time() * 1000)}"
        finally:
            cursor.close()

    def wait_for_commit(self, offset_token: str, timeout_seconds: float = 30.0) -> bool:
        """
        Poll until the offset token is confirmed committed.

        With the real Streaming SDK:
            while channel.get_latest_committed_offset_token() < offset_token:
                time.sleep(0.1)

        For the spike (SQL-based insert), the INSERT is synchronous,
        so commit is immediate. This method exists to preserve the
        correct flow structure for when we switch to the real SDK.
        """
        # SQL INSERT is synchronous — already committed.
        # In real SDK: poll with exponential backoff.
        logger.debug(f"Commit confirmed for offset_token={offset_token}")
        return True

    def close(self):
        """Close the Snowflake connection."""
        if self._conn and not self._conn.is_closed():
            self._conn.close()
            logger.info("Snowflake connection closed.")


# Module-level singleton — reused across invocations in the same process
_client: SnowpipeStreamingClient | None = None


def get_client() -> SnowpipeStreamingClient:
    """Get or create the module-level streaming client singleton."""
    global _client
    if _client is None:
        _client = SnowpipeStreamingClient()
    return _client
