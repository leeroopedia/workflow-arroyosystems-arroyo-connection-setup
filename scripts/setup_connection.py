#!/usr/bin/env python3
"""
End-to-end connection setup for Arroyo.

Walks through the complete 6-step connection setup workflow:
  1. Select connector type
  2. Create connection profile
  3. Define schema
  4. Configure connection table
  5. Test connection
  6. Print SQL usage example

Usage:
    python scripts/setup_connection.py --config config/kafka_source.yaml
    python scripts/setup_connection.py --config config/kafka_source.yaml --base-url http://localhost:8000
    python scripts/setup_connection.py --help
"""

import argparse
import asyncio
import logging
import sys
from pathlib import Path

import yaml

# Add project root to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.client import ArroyoClient
from src.connectors.registry import ConnectorRegistry
from src.profiles.manager import ProfileManager
from src.schemas.builder import SchemaBuilder, SchemaFormat
from src.tables.manager import TableManager
from src.testing.tester import ConnectionTester

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def load_config(config_path: str) -> dict:
    """Load a YAML configuration file."""
    path = Path(config_path)
    if not path.exists():
        logger.error("Configuration file not found: %s", config_path)
        sys.exit(1)
    with open(path) as f:
        return yaml.safe_load(f)


def build_schema(schema_config: dict) -> "ConnectionSchema":
    """Build a ConnectionSchema from the schema section of the config."""
    builder = SchemaBuilder()

    fmt = schema_config.get("format", "json")
    if fmt == "json":
        builder.json_format(
            confluent_schema_registry=schema_config.get("confluent_schema_registry", False),
            timestamp_format=schema_config.get("timestamp_format", "rfc3339"),
        )
    elif fmt == "avro":
        builder.avro_format(
            confluent_schema_registry=schema_config.get("confluent_schema_registry", False),
        )
    elif fmt == "protobuf":
        builder.protobuf_format(
            message_name=schema_config.get("message_name"),
            confluent_schema_registry=schema_config.get("confluent_schema_registry", False),
        )
    elif fmt == "raw_string":
        builder.raw_string_format()
    elif fmt == "raw_bytes":
        builder.raw_bytes_format()

    # Add schema definition if provided
    definition = schema_config.get("definition")
    if definition:
        if "json_schema" in definition:
            builder.with_json_schema(definition["json_schema"])
        elif "avro_schema" in definition:
            builder.with_avro_schema(definition["avro_schema"])
        elif "protobuf_schema" in definition:
            builder.with_protobuf_schema(
                definition["protobuf_schema"],
                definition.get("dependencies"),
            )

    return builder.build()


async def run_setup(config: dict, base_url: str, api_token: str | None) -> None:
    """Execute the full connection setup workflow."""
    async with ArroyoClient(base_url=base_url, api_token=api_token) as client:
        # Step 1: Select Connector Type
        logger.info("Step 1: Discovering available connectors...")
        registry = ConnectorRegistry(client)
        await registry.load()

        connector_type = config["connector"]["type"]
        connector_meta = registry.get(connector_type)
        if connector_meta is None:
            logger.error("Connector type '%s' not found in Arroyo", connector_type)
            available = [c.name for c in registry.list_all()]
            logger.info("Available connectors: %s", ", ".join(available))
            sys.exit(1)

        logger.info(
            "Selected connector: %s (source=%s, sink=%s, requires_profile=%s)",
            connector_meta.name,
            connector_meta.can_source,
            connector_meta.can_sink,
            connector_meta.requires_profile,
        )

        # Step 2: Create Connection Profile (if required)
        profile_manager = ProfileManager(client)
        profile_id = None

        profile_config = config.get("profile")
        if profile_config and connector_meta.requires_profile:
            logger.info("Step 2: Creating connection profile...")

            # Test the profile first
            test_result = await profile_manager.test_profile(
                connector=connector_type,
                config=profile_config["config"],
            )
            if test_result.get("error"):
                logger.error("Profile test failed: %s", test_result["error"])
                sys.exit(1)
            logger.info("Profile test passed")

            # Create the profile
            profile = await profile_manager.create(
                name=profile_config["name"],
                connector=connector_type,
                config=profile_config["config"],
            )
            profile_id = profile.id
            logger.info("Created profile: %s (id=%s)", profile.name, profile.id)

            # Get autocomplete suggestions (e.g., available Kafka topics)
            try:
                autocomplete = await profile_manager.get_autocomplete(profile.id)
                if autocomplete:
                    for field_name, values in autocomplete.items():
                        logger.info("  %s: %s", field_name, ", ".join(values[:5]))
            except Exception:
                logger.debug("Autocomplete not available for this connector")
        else:
            logger.info("Step 2: Skipped (connector does not require a profile)")

        # Step 3: Define Schema
        logger.info("Step 3: Defining data schema...")
        schema_config = config.get("schema")
        schema = build_schema(schema_config) if schema_config else None
        if schema:
            logger.info("Schema format: %s", list(schema.format.keys())[0] if schema.format else "none")
        else:
            logger.info("No schema configured (connector will use defaults)")

        # Step 4: Configure Connection Table
        logger.info("Step 4: Creating connection table...")
        table_manager = TableManager(client)
        table_config = config["table"]

        table = await table_manager.create(
            name=table_config["name"],
            connector=connector_type,
            config=table_config["config"],
            schema=schema,
            connection_profile_id=profile_id,
        )
        logger.info(
            "Created table: %s (type=%s, id=%s)",
            table.name,
            table.table_type,
            table.pub_id,
        )

        # Step 5: Test Connection
        logger.info("Step 5: Testing connection...")
        tester = ConnectionTester(client)
        test_result = await tester.test_connection(
            name=table_config["name"],
            connector=connector_type,
            config=table_config["config"],
            schema=schema,
            connection_profile_id=profile_id,
            max_messages=5,
        )

        if test_result.success:
            logger.info("Connection test passed! Received %d messages", len(test_result.messages))
        else:
            logger.warning("Connection test failed: %s", test_result.error)
            logger.warning("The table was created but may not work correctly")

        # Step 6: Print SQL usage
        logger.info("Step 6: Connection ready for SQL pipelines")
        logger.info("=" * 60)
        logger.info("Connection table '%s' is now available in SQL.", table.name)
        logger.info("")
        if table.table_type == "source":
            logger.info("  Example source query:")
            logger.info("    SELECT * FROM %s;", table.name)
        elif table.table_type == "sink":
            logger.info("  Example sink query:")
            logger.info("    INSERT INTO %s SELECT * FROM source_table;", table.name)
        else:
            logger.info("  This table can be used as both source and sink.")
            logger.info("    SELECT * FROM %s;", table.name)
            logger.info("    INSERT INTO %s SELECT * FROM other_table;", table.name)
        logger.info("=" * 60)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        required=True,
        help="Path to YAML configuration file",
    )
    parser.add_argument(
        "--base-url",
        default="http://localhost:8000",
        help="Arroyo API base URL (default: http://localhost:8000)",
    )
    parser.add_argument(
        "--api-token",
        default=None,
        help="Bearer token for Arroyo API authentication",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable debug logging",
    )
    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    config = load_config(args.config)
    asyncio.run(run_setup(config, args.base_url, args.api_token))


if __name__ == "__main__":
    main()
