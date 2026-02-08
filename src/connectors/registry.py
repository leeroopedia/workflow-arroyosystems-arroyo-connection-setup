"""
Connector registry for discovering and selecting available Arroyo connectors.

Maps to Arroyo's GET /v1/connectors endpoint which returns metadata for all
21 built-in connector types (Kafka, NATS, MQTT, Kinesis, Redis, etc.).

Reference: crates/arroyo-api/src/connectors.rs (get_connectors)
Reference: crates/arroyo-connectors/src/lib.rs (connectors() registry)
"""

import logging
from dataclasses import dataclass, field
from typing import Optional

from ..client import ArroyoClient

logger = logging.getLogger(__name__)

# All connector types available in Arroyo, categorized by direction
SOURCE_CONNECTORS = frozenset({
    "kafka", "confluent", "nats", "mqtt", "kinesis", "sse", "websocket",
    "polling_http", "filesystem", "fluvio", "rabbitmq", "impulse",
    "nexmark", "single_file",
})

SINK_CONNECTORS = frozenset({
    "kafka", "confluent", "nats", "redis", "filesystem", "delta",
    "iceberg", "webhook", "stdout", "blackhole", "preview",
})

# Connectors that require a connection profile (server-level credentials)
PROFILE_REQUIRED = frozenset({
    "kafka", "confluent", "nats", "mqtt", "redis", "rabbitmq", "fluvio",
    "kinesis",
})


@dataclass
class ConnectorMetadata:
    """Metadata describing a single Arroyo connector type.

    Attributes:
        name: Internal connector identifier (e.g., "kafka", "nats").
        description: Human-readable description of the connector.
        icon: URL or identifier for the connector's icon.
        connection_config: JSON Schema for the profile configuration, or None
            if the connector does not use profiles.
        table_config: JSON Schema for the table-level configuration.
        enabled: Whether the connector is available in this deployment.
        custom_schemas: Whether the connector supports user-defined schemas.
        can_source: Whether this connector can act as a data source.
        can_sink: Whether this connector can act as a data sink.
    """

    name: str
    description: str = ""
    icon: str = ""
    connection_config: Optional[str] = None
    table_config: str = ""
    enabled: bool = True
    custom_schemas: bool = True
    can_source: bool = False
    can_sink: bool = False

    @property
    def requires_profile(self) -> bool:
        """Whether this connector requires a connection profile."""
        return self.connection_config is not None


@dataclass
class ConnectorRegistry:
    """Registry for discovering and querying available Arroyo connectors.

    Fetches connector metadata from the Arroyo API and provides filtering
    and lookup capabilities.

    Args:
        client: An authenticated ArroyoClient instance.

    Example:
        >>> registry = ConnectorRegistry(client)
        >>> await registry.load()
        >>> kafka = registry.get("kafka")
        >>> sources = registry.list_sources()
    """

    client: ArroyoClient
    _connectors: dict[str, ConnectorMetadata] = field(
        default_factory=dict, init=False
    )

    async def load(self) -> None:
        """Fetch all available connectors from the Arroyo API.

        Calls GET /v1/connectors and populates the internal registry.

        Raises:
            httpx.HTTPStatusError: If the API request fails.
        """
        response = await self.client.get("/v1/connectors")
        data = response.json()

        self._connectors.clear()
        for item in data.get("data", []):
            meta = ConnectorMetadata(
                name=item["name"],
                description=item.get("description", ""),
                icon=item.get("icon", ""),
                connection_config=item.get("connectionConfig"),
                table_config=item.get("tableConfig", ""),
                enabled=item.get("enabled", True),
                custom_schemas=item.get("customSchemas", True),
            )
            # Infer source/sink from known sets
            meta.can_source = meta.name in SOURCE_CONNECTORS
            meta.can_sink = meta.name in SINK_CONNECTORS
            self._connectors[meta.name] = meta

        logger.info("Loaded %d connectors from Arroyo API", len(self._connectors))

    def get(self, name: str) -> Optional[ConnectorMetadata]:
        """Look up a connector by name.

        Args:
            name: The connector type identifier (e.g., "kafka").

        Returns:
            ConnectorMetadata if found, None otherwise.
        """
        return self._connectors.get(name)

    def list_all(self) -> list[ConnectorMetadata]:
        """Return all available connectors sorted by name."""
        return sorted(self._connectors.values(), key=lambda c: c.name)

    def list_sources(self) -> list[ConnectorMetadata]:
        """Return connectors that can act as data sources."""
        return [c for c in self.list_all() if c.can_source]

    def list_sinks(self) -> list[ConnectorMetadata]:
        """Return connectors that can act as data sinks."""
        return [c for c in self.list_all() if c.can_sink]

    def list_requiring_profiles(self) -> list[ConnectorMetadata]:
        """Return connectors that require a connection profile."""
        return [c for c in self.list_all() if c.requires_profile]
