#!/usr/bin/env python3
"""
List all available Arroyo connectors.

Fetches and displays metadata for all connector types registered in the
Arroyo deployment, including whether they support source/sink modes and
whether they require connection profiles.

Usage:
    python scripts/list_connectors.py
    python scripts/list_connectors.py --base-url http://arroyo:8000
    python scripts/list_connectors.py --format json
"""

import argparse
import asyncio
import json
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.client import ArroyoClient
from src.connectors.registry import ConnectorRegistry

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


async def list_connectors(base_url: str, api_token: str | None, output_format: str) -> None:
    """Fetch and display all available connectors."""
    async with ArroyoClient(base_url=base_url, api_token=api_token) as client:
        registry = ConnectorRegistry(client)
        await registry.load()

        connectors = registry.list_all()

        if output_format == "json":
            data = [
                {
                    "name": c.name,
                    "description": c.description,
                    "can_source": c.can_source,
                    "can_sink": c.can_sink,
                    "requires_profile": c.requires_profile,
                    "enabled": c.enabled,
                }
                for c in connectors
            ]
            print(json.dumps(data, indent=2))
        else:
            print(f"{'Connector':<20} {'Source':>6} {'Sink':>6} {'Profile':>8} {'Enabled':>8}")
            print("-" * 56)
            for c in connectors:
                src = "yes" if c.can_source else "-"
                snk = "yes" if c.can_sink else "-"
                prof = "yes" if c.requires_profile else "-"
                en = "yes" if c.enabled else "no"
                print(f"{c.name:<20} {src:>6} {snk:>6} {prof:>8} {en:>8}")
            print(f"\nTotal: {len(connectors)} connectors")


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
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
        "--format",
        choices=["table", "json"],
        default="table",
        dest="output_format",
        help="Output format (default: table)",
    )
    args = parser.parse_args()

    asyncio.run(list_connectors(args.base_url, args.api_token, args.output_format))


if __name__ == "__main__":
    main()
