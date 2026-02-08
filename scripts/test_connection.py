#!/usr/bin/env python3
"""
Test an existing or new connection table configuration.

Sends a test request to the Arroyo API to validate connectivity,
authentication, and schema compatibility for a connection table.

Usage:
    python scripts/test_connection.py --config config/kafka_source.yaml
    python scripts/test_connection.py --config config/sse_source.yaml --max-messages 20
    python scripts/test_connection.py --help
"""

import argparse
import asyncio
import json
import logging
import sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.client import ArroyoClient
from src.testing.tester import ConnectionTester

# Reuse schema builder from setup script
from setup_connection import build_schema

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


async def run_test(config: dict, base_url: str, api_token: str | None, max_messages: int) -> None:
    """Test a connection table configuration."""
    async with ArroyoClient(base_url=base_url, api_token=api_token) as client:
        tester = ConnectionTester(client)

        connector_type = config["connector"]["type"]
        table_config = config["table"]
        schema_config = config.get("schema")
        schema = build_schema(schema_config) if schema_config else None

        profile_id = config.get("profile", {}).get("id")

        logger.info(
            "Testing connection: connector=%s, table=%s",
            connector_type,
            table_config["name"],
        )

        result = await tester.test_connection(
            name=table_config["name"],
            connector=connector_type,
            config=table_config["config"],
            schema=schema,
            connection_profile_id=profile_id,
            max_messages=max_messages,
        )

        if result.success:
            logger.info("Test PASSED")
            logger.info("Received %d messages:", len(result.messages))
            for i, msg in enumerate(result.messages):
                logger.info("  [%d] %s", i + 1, json.dumps(msg, default=str)[:200])
        else:
            logger.error("Test FAILED: %s", result.error)
            sys.exit(1)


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
        help="Arroyo API base URL",
    )
    parser.add_argument(
        "--api-token",
        default=None,
        help="Bearer token for Arroyo API authentication",
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=10,
        help="Maximum test messages to collect (default: 10)",
    )
    args = parser.parse_args()

    with open(args.config) as f:
        config = yaml.safe_load(f)

    asyncio.run(run_test(config, args.base_url, args.api_token, args.max_messages))


if __name__ == "__main__":
    main()
