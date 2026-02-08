#!/usr/bin/env python3
"""
Example: Set up a complete Kafka source-to-sink pipeline.

This example demonstrates the full connection setup workflow for Kafka,
creating both a source connection (reading from one topic) and a sink
connection (writing to another topic), then shows the SQL query that
would process data between them.

Prerequisites:
    - Arroyo running on localhost:8000
    - Kafka broker running on localhost:9092
    - Topics "raw-events" and "enriched-events" created
"""

import asyncio
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.client import ArroyoClient
from src.connectors.registry import ConnectorRegistry
from src.profiles.manager import ProfileManager
from src.schemas.builder import SchemaBuilder
from src.tables.manager import TableManager
from src.testing.tester import ConnectionTester

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


async def main() -> None:
    async with ArroyoClient(base_url="http://localhost:8000") as client:
        # Step 1: Verify Kafka connector is available
        registry = ConnectorRegistry(client)
        await registry.load()

        kafka = registry.get("kafka")
        if kafka is None:
            logger.error("Kafka connector not available")
            return
        logger.info("Kafka connector found: source=%s, sink=%s", kafka.can_source, kafka.can_sink)

        # Step 2: Create shared Kafka connection profile
        profile_mgr = ProfileManager(client)
        profile = await profile_mgr.create(
            name="local-kafka",
            connector="kafka",
            config={"bootstrap_servers": "localhost:9092"},
        )
        logger.info("Created profile: %s", profile.id)

        # Step 3: Build schemas for source and sink
        source_schema = (
            SchemaBuilder()
            .json_format()
            .with_json_schema(
                '{"type": "object", "properties": {'
                '"user_id": {"type": "string"}, '
                '"action": {"type": "string"}, '
                '"timestamp": {"type": "string", "format": "date-time"}'
                "}}"
            )
            .build()
        )

        sink_schema = (
            SchemaBuilder()
            .json_format()
            .build()
        )

        # Step 4: Create source and sink connection tables
        table_mgr = TableManager(client)

        source_table = await table_mgr.create(
            name="raw_events",
            connector="kafka",
            config={"topic": "raw-events", "type": {"source": {"offset": "latest"}}},
            schema=source_schema,
            connection_profile_id=profile.id,
        )
        logger.info("Created source table: %s (%s)", source_table.name, source_table.table_type)

        sink_table = await table_mgr.create(
            name="enriched_events",
            connector="kafka",
            config={"topic": "enriched-events", "type": {"sink": {}}},
            schema=sink_schema,
            connection_profile_id=profile.id,
        )
        logger.info("Created sink table: %s (%s)", sink_table.name, sink_table.table_type)

        # Step 5: Test the source connection
        tester = ConnectionTester(client)
        test_result = await tester.test_connection(
            name="raw_events",
            connector="kafka",
            config={"topic": "raw-events", "type": {"source": {"offset": "latest"}}},
            schema=source_schema,
            connection_profile_id=profile.id,
            max_messages=3,
        )
        logger.info("Source test: success=%s, messages=%d", test_result.success, len(test_result.messages))

        # Step 6: Show SQL pipeline usage
        logger.info("")
        logger.info("=" * 60)
        logger.info("Connection tables are ready! Example SQL pipeline:")
        logger.info("")
        logger.info("  INSERT INTO enriched_events")
        logger.info("  SELECT")
        logger.info("    user_id,")
        logger.info("    action,")
        logger.info("    timestamp,")
        logger.info("    CASE")
        logger.info("      WHEN action = 'purchase' THEN 'high'")
        logger.info("      WHEN action = 'view' THEN 'low'")
        logger.info("      ELSE 'medium'")
        logger.info("    END AS priority")
        logger.info("  FROM raw_events;")
        logger.info("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())
