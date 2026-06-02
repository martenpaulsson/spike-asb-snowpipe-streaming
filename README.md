# Spike: Azure Service Bus → Snowpipe Streaming Bridge

Azure Function (Python v2) that reads messages from Azure Service Bus and ingests them into Snowflake via Snowpipe Streaming with **strict per-message acknowledgment**.

## Architecture

```
Azure Service Bus Queue
        │
        ▼ (ServiceBusTrigger, auto_complete=False)
Azure Function (Python)
        │
        ├── Parse & validate JSON payload
        ├── Map to RAW_EVENTS row
        ├── Insert via Snowpipe Streaming channel
        ├── Wait for commit confirmation
        └── Ack message (or abandon on failure)
        │
        ▼
Snowflake: LT_DB.SPIKE_ASB.RAW_EVENTS
```

## Prerequisites

- Python 3.10+
- [Azure Functions Core Tools v4](https://learn.microsoft.com/en-us/azure/azure-functions/functions-run-local)
- [Azure CLI](https://learn.microsoft.com/en-us/cli/azure/install-azure-cli)
- A Snowflake account
- An Azure subscription

---

## Setup

### 1. Create Azure Service Bus resources

```bash
# Variables — adjust to your environment
RG="rg-your-resource-group"
LOCATION="northeurope"
ASB_NAMESPACE="asb-your-namespace"
QUEUE_NAME="spike-events"

# Create resource group
az group create --name $RG --location $LOCATION

# Create Service Bus namespace (Basic tier is sufficient)
az servicebus namespace create \
  --resource-group $RG \
  --name $ASB_NAMESPACE \
  --location $LOCATION \
  --sku Basic

# Create queue
az servicebus queue create \
  --resource-group $RG \
  --namespace-name $ASB_NAMESPACE \
  --name $QUEUE_NAME

# Get the connection string (save this for local.settings.json)
az servicebus namespace authorization-rule keys list \
  --resource-group $RG \
  --namespace-name $ASB_NAMESPACE \
  --name RootManageSharedAccessKey \
  --query primaryConnectionString \
  --output tsv
```

### 2. Generate Snowflake key-pair authentication

```bash
# Create keys directory
mkdir -p keys

# Generate RSA private key (PKCS8, no passphrase)
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out keys/snowflake_key.p8 -nocrypt

# Extract public key
openssl rsa -in keys/snowflake_key.p8 -pubout -out keys/snowflake_key.pub

# Display the public key body (you'll need this for Snowflake)
grep -v "BEGIN\|END" keys/snowflake_key.pub | tr -d '\n'
```

Then register the public key with your Snowflake user:

```sql
ALTER USER <your_user> SET RSA_PUBLIC_KEY='<paste-public-key-body-here>';
```

### 3. Create Snowflake objects

Run these in your Snowflake account:

```sql
-- Create schema
CREATE SCHEMA IF NOT EXISTS LT_DB.SPIKE_ASB
  COMMENT = 'Technical spike: Azure Service Bus → Snowpipe Streaming ingestion';

-- Create landing table
CREATE TABLE IF NOT EXISTS LT_DB.SPIKE_ASB.RAW_EVENTS (
    MSG_ID           VARCHAR(256)   NOT NULL COMMENT 'ASB message ID for deduplication',
    SEQUENCE_NUMBER  NUMBER(38,0)   COMMENT 'ASB sequence number',
    ENQUEUE_TIME     TIMESTAMP_NTZ  COMMENT 'When the message was enqueued in ASB',
    PAYLOAD          VARIANT        NOT NULL COMMENT 'Original message body as JSON',
    CONTENT_TYPE     VARCHAR(128)   COMMENT 'Message content type',
    SUBJECT          VARCHAR(512)   COMMENT 'ASB message subject/label',
    CORRELATION_ID   VARCHAR(256)   COMMENT 'ASB correlation ID for tracing',
    _INGESTED_AT     TIMESTAMP_NTZ  DEFAULT CURRENT_TIMESTAMP() COMMENT 'When the row was inserted',
    _CHANNEL_NAME    VARCHAR(256)   COMMENT 'Snowpipe Streaming channel that inserted this row',
    _OFFSET_TOKEN    VARCHAR(256)   COMMENT 'Snowpipe Streaming offset token'
)
COMMENT = 'Landing table for raw events from Azure Service Bus via Snowpipe Streaming';
```

### 4. Configure local settings

```bash
# Copy the example config
cp local.settings.example.json local.settings.json

# Edit with your values:
# - ASB_CONNECTION_STRING: from step 1
# - SNOWFLAKE_ACCOUNT: your account identifier (e.g., "ORGNAME-ACCOUNTNAME")
# - SNOWFLAKE_USER: your Snowflake username
# - SNOWFLAKE_WAREHOUSE: a warehouse you have access to
```

### 5. Install dependencies and run

```bash
# Create virtual environment
python3 -m venv .venv
source .venv/bin/activate

# Install packages
pip install -r requirements.txt

# Start the function
func start
```

---

## Sending test messages

The included producer script generates fake asset transaction events:

```bash
# Activate venv (if not already)
source .venv/bin/activate

# Send 10 messages
python send_test_events.py --count 10

# Send continuously (one every 2 seconds)
python send_test_events.py --continuous --delay 2.0

# Send a burst of 100 messages
python send_test_events.py --count 100 --delay 0
```

The producer reads `ASB_CONNECTION_STRING` from `local.settings.json` automatically.

### Sample message payload

```json
{
  "transaction_id": "a1b2c3d4-...",
  "portfolio_id": "PF-0007",
  "asset_id": "ISIN-AB123456",
  "asset_name": "Nordea Fixed Income",
  "asset_class": "fixed_income",
  "action": "buy",
  "quantity": 500,
  "unit_price": 102.35,
  "total_amount": 51175.00,
  "currency": "EUR",
  "trade_date": "2026-06-01T14:30:00.000000Z",
  "settlement_date": "2026-06-03",
  "counterparty": "OP Markets",
  "broker": "Nordea Markets",
  "status": "confirmed"
}
```

---

## Verifying data in Snowflake

```sql
-- Count ingested rows
SELECT COUNT(*) FROM LT_DB.SPIKE_ASB.RAW_EVENTS;

-- Query with parsed payload fields
SELECT
    MSG_ID,
    ENQUEUE_TIME,
    PAYLOAD:action::STRING AS action,
    PAYLOAD:asset_class::STRING AS asset_class,
    PAYLOAD:total_amount::NUMBER(12,2) AS total_amount,
    PAYLOAD:currency::STRING AS currency,
    PAYLOAD:portfolio_id::STRING AS portfolio_id,
    _INGESTED_AT
FROM LT_DB.SPIKE_ASB.RAW_EVENTS
ORDER BY _INGESTED_AT DESC
LIMIT 10;
```

---

## Key Design Decisions

| Concern | Decision |
|---------|----------|
| **Trigger mode** | `ServiceBusTrigger` with `auto_complete=False` — we control ack |
| **Delivery guarantee** | At-least-once (dedup downstream on `MSG_ID`) |
| **Channel lifecycle** | Module-level singleton, reused across invocations |
| **Commit confirmation** | Poll offset token before acknowledging to ASB |
| **Failure path** | Raise exception → Functions runtime abandons message → ASB redelivers → dead-letter after max retries |
| **Concurrency** | `maxConcurrentCalls=1` for the spike (simplifies reasoning) |
| **Prefetch** | `prefetchCount=1` — don't buffer uncommitted messages |

---

## Project structure

```
spike_asb_bridge/
├── function_app.py              # Azure Function entry point (ServiceBusTrigger)
├── snowpipe_client.py           # Snowflake connection & insert logic
├── send_test_events.py          # Test producer (fake asset transactions → ASB)
├── host.json                    # Azure Functions host config
├── requirements.txt             # Python dependencies
├── local.settings.example.json  # Config template (commit this)
├── local.settings.json          # Your actual config (gitignored)
├── keys/                        # RSA key pair (gitignored)
│   ├── snowflake_key.p8         # Private key
│   └── snowflake_key.pub        # Public key
├── .gitignore
└── README.md
```

---

## Current limitations (spike scope)

- **No real Snowpipe Streaming SDK** — uses synchronous SQL INSERT as placeholder. The Python Streaming SDK is not yet GA. When available, only `snowpipe_client.py` methods need updating.
- **Single message processing** — no batching (intentional for correctness proof)
- **No dead-letter queue monitoring** — messages that exceed max delivery count go to DLQ silently

## Next steps

- [ ] Replace SQL INSERT with Snowpipe Streaming SDK (when Python SDK is GA)
- [ ] Add integration tests with ASB emulator
- [ ] Add dead-letter queue monitoring / alerting
- [ ] Measure end-to-end latency (ASB enqueue → Snowflake committed)
- [ ] Test failure scenarios (Snowflake down, invalid payload, network timeout)
- [ ] Add batching mode for higher throughput
