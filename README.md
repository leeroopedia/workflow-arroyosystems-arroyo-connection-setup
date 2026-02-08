# Arroyo Connection Setup

> Python client library and CLI for configuring external data source and sink connections in the Arroyo stream processing engine.

## Overview

### What is this?

Arroyo is a distributed stream processing engine that lets you run SQL queries over real-time data streams. Before you can query data, you need to tell Arroyo where your data lives and what it looks like. This project provides a Python client that walks through that setup process -- connecting Arroyo to systems like Kafka, NATS, Redis, S3, and 18 other data systems.

### Why use this?

Setting up connections in Arroyo involves a specific 6-step sequence: choosing a connector, creating credentials, defining schemas, configuring tables, testing, and then using the table in SQL. This library codifies that workflow into a reusable, scriptable client so you can:

- Automate connection setup in CI/CD pipelines instead of clicking through the Web UI
- Version-control your connection configurations as YAML files
- Programmatically test connections before deploying pipelines
- Batch-create connections across multiple environments

### When to use this?

Use this workflow when you need to connect Arroyo to an external data system before creating a SQL streaming pipeline. Specifically:

- You are setting up a new Arroyo deployment and need to configure data sources
- You want to add a new Kafka topic, NATS subject, or other data endpoint to an existing deployment
- You need to automate connection provisioning across staging/production environments

**Example use cases:**
- Connect Arroyo to a Kafka cluster with JSON-serialized events and Confluent Schema Registry
- Set up an SSE source to ingest real-time events from a webhook endpoint
- Configure a Kafka sink for writing processed results back to a downstream topic
- Create a Redis lookup table for enriching streaming data with reference data

---

## Quick Start

### Prerequisites

- Python 3.10+
- A running Arroyo instance (default: `http://localhost:8000`)
- For Kafka examples: a Kafka broker accessible from the Arroyo deployment

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-arroyosystems-arroyo-connection-setup.git
cd workflow-arroyosystems-arroyo-connection-setup
pip install -r requirements.txt
```

### Basic Usage

```bash
# List all available connectors in your Arroyo deployment
python scripts/list_connectors.py

# Set up a Kafka source connection from a config file
python scripts/setup_connection.py --config config/kafka_source.yaml

# Test a connection configuration without persisting it
python scripts/test_connection.py --config config/kafka_source.yaml
```

---

## Project Structure

```
workflow-arroyosystems-arroyo-connection-setup/
├── README.md
├── requirements.txt
├── .gitignore
├── config/                         # YAML connection configurations
│   ├── kafka_source.yaml           # Kafka source with JSON schema
│   ├── kafka_sink.yaml             # Kafka sink for writing results
│   └── sse_source.yaml             # SSE source (no profile needed)
├── src/                            # Core library
│   ├── __init__.py
│   ├── client.py                   # Arroyo REST API HTTP client
│   ├── connectors/                 # Step 1: Connector discovery
│   │   ├── __init__.py
│   │   └── registry.py             # Connector listing and selection
│   ├── profiles/                   # Step 2: Connection profiles
│   │   ├── __init__.py
│   │   └── manager.py              # Profile CRUD operations
│   ├── schemas/                    # Step 3: Schema definition
│   │   ├── __init__.py
│   │   └── builder.py              # Fluent schema builder
│   ├── tables/                     # Step 4: Connection tables
│   │   ├── __init__.py
│   │   └── manager.py              # Table CRUD operations
│   └── testing/                    # Step 5: Connection testing
│       ├── __init__.py
│       └── tester.py               # SSE-based connection testing
├── scripts/                        # CLI entry points
│   ├── setup_connection.py         # Full 6-step workflow
│   ├── list_connectors.py          # Connector discovery
│   └── test_connection.py          # Connection testing
└── examples/                       # Usage examples
    └── kafka_pipeline.py           # Complete Kafka source-to-sink setup
```

**Why this structure?** The `src/` directory mirrors the 6 workflow steps, with each subdirectory handling one phase of the connection setup process. This makes it clear which module to use for each step and allows independent use of any single phase (e.g., just testing, or just schema building). The `config/` directory holds declarative YAML configurations that can be version-controlled alongside infrastructure code.

---

## Configuration

Connection configurations are YAML files with four sections:

```yaml
connector:
  type: kafka                  # Which connector to use

profile:
  name: my-kafka               # Reusable credentials
  config:
    bootstrap_servers: "localhost:9092"

schema:
  format: json                 # Data serialization format
  definition:
    json_schema: '{"type": "object", ...}'

table:
  name: my_events              # SQL table name
  config:
    topic: "my-topic"          # Connector-specific endpoint config
    type:
      source:
        offset: latest
```

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `connector.type` | Connector identifier (kafka, nats, sse, etc.) | Required |
| `profile.name` | Human-readable profile name | Required if connector needs profile |
| `profile.config` | Server credentials and addresses | Varies by connector |
| `schema.format` | Data format: json, avro, protobuf, raw_string, raw_bytes | `json` |
| `schema.definition` | Schema definition matching the format | Optional |
| `table.name` | Name used to reference this table in SQL | Required |
| `table.config` | Endpoint config (topic, URL, path, etc.) | Varies by connector |

### Supported Connectors

| Connector | Source | Sink | Requires Profile |
|-----------|--------|------|-----------------|
| kafka | Yes | Yes | Yes |
| confluent | Yes | Yes | Yes |
| nats | Yes | Yes | Yes |
| mqtt | Yes | - | Yes |
| kinesis | Yes | - | Yes |
| redis | - | Yes | Yes |
| rabbitmq | Yes | - | Yes |
| sse | Yes | - | No |
| websocket | Yes | - | No |
| polling_http | Yes | - | No |
| filesystem | Yes | Yes | No |
| delta | - | Yes | No |
| iceberg | - | Yes | No |
| webhook | - | Yes | No |
| stdout | - | Yes | No |

---

## Detailed Usage

### Step-by-Step Guide

**Step 1: Discover Connectors**

```bash
python scripts/list_connectors.py --format table
```

This calls `GET /v1/connectors` and displays all available connector types with their capabilities.

**Step 2: Configure and Test Profile**

Profiles store reusable server credentials. Edit a config YAML with your connection details, then the setup script will test the profile before creating it.

**Step 3: Define Schema**

The schema builder supports multiple formats:

```python
from src.schemas.builder import SchemaBuilder

# JSON with inline schema
schema = SchemaBuilder().json_format().with_json_schema('{"type": "object", ...}').build()

# Avro with Schema Registry
schema = SchemaBuilder().avro_format(confluent_schema_registry=True).build()

# Protobuf with message name
schema = SchemaBuilder().protobuf_format(message_name="events.UserEvent").with_protobuf_schema(proto_def).build()

# Raw string (single TEXT column)
schema = SchemaBuilder().raw_string_format().build()
```

**Step 4: Create Connection Table**

```python
from src.tables.manager import TableManager

table = await TableManager(client).create(
    name="user_events",
    connector="kafka",
    config={"topic": "events", "type": {"source": {"offset": "latest"}}},
    schema=schema,
    connection_profile_id=profile.id,
)
```

**Step 5: Test Connection**

```bash
python scripts/test_connection.py --config config/kafka_source.yaml --max-messages 5
```

For source connectors, this streams sample messages via SSE to verify the full pipeline: connectivity, authentication, topic existence, and schema deserialization.

**Step 6: Use in SQL**

After setup, the table is available in Arroyo SQL:

```sql
-- Read from the source
SELECT user_id, event_type, timestamp
FROM user_events
WHERE event_type = 'purchase';

-- Write to a sink
INSERT INTO processed_events
SELECT user_id, COUNT(*) as event_count
FROM user_events
GROUP BY user_id, TUMBLE(interval '1 minute');
```

### Advanced Options

All scripts support `--base-url` and `--api-token` flags:

```bash
python scripts/setup_connection.py \
  --config config/kafka_source.yaml \
  --base-url http://arroyo.internal:8000 \
  --api-token "your-bearer-token" \
  --verbose
```

### Programmatic Usage

```python
import asyncio
from src.client import ArroyoClient
from src.connectors.registry import ConnectorRegistry

async def main():
    async with ArroyoClient("http://localhost:8000") as client:
        registry = ConnectorRegistry(client)
        await registry.load()
        for connector in registry.list_sources():
            print(f"{connector.name}: profile_required={connector.requires_profile}")

asyncio.run(main())
```

---

## Development

### Running Tests

```bash
pytest tests/
```

### Code Style

This project uses standard Python conventions:
- Type hints on all function signatures
- Docstrings with Args/Returns/Raises sections
- `logging` module for all output (no bare `print` in library code)

---

## References

- [Arroyo Documentation](https://doc.arroyo.dev) - Official Arroyo documentation
- [Arroyo Connectors Guide](https://doc.arroyo.dev/connectors) - Connector-specific configuration details
- [Arroyo GitHub Repository](https://github.com/ArroyoSystems/arroyo) - Source implementation
- Key source files in Arroyo:
  - `crates/arroyo-api/src/connectors.rs` - Connector listing API
  - `crates/arroyo-api/src/connection_profiles.rs` - Profile CRUD API
  - `crates/arroyo-api/src/connection_tables.rs` - Table CRUD and schema expansion
  - `crates/arroyo-operator/src/connector.rs` - Connector trait definition
  - `crates/arroyo-connectors/src/lib.rs` - Connector registry (21 connectors)

---

## License

MIT
