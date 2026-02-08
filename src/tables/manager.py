"""
Connection table CRUD operations.

Manages creation, listing, and deletion of connection tables through the
Arroyo REST API. Connection tables define specific data endpoints with
schemas and are the primary interface for SQL pipelines to external systems.

Reference: crates/arroyo-api/src/connection_tables.rs
"""

import logging
from dataclasses import dataclass
from typing import Any, Optional

from ..client import ArroyoClient
from ..schemas.builder import ConnectionSchema

logger = logging.getLogger(__name__)


@dataclass
class ConnectionTable:
    """A persisted connection table.

    Attributes:
        id: Internal database ID.
        pub_id: Public identifier for API operations.
        name: Table name as it appears in SQL queries.
        connector: Connector type (e.g., "kafka").
        table_type: One of "source", "sink", or "lookup".
        config: Connector-specific table configuration.
        schema: The resolved connection schema.
        connection_profile: Optional associated profile metadata.
        consumers: Number of pipelines currently using this table.
        created_at: Creation timestamp in microseconds.
    """

    id: int
    pub_id: str
    name: str
    connector: str
    table_type: str
    config: dict[str, Any]
    schema: Optional[dict[str, Any]]
    connection_profile: Optional[dict[str, Any]]
    consumers: int
    created_at: int

    @classmethod
    def from_api_response(cls, data: dict[str, Any]) -> "ConnectionTable":
        """Construct a ConnectionTable from an API response dict."""
        return cls(
            id=data.get("id", 0),
            pub_id=data.get("pubId", data.get("pub_id", "")),
            name=data["name"],
            connector=data["connector"],
            table_type=data.get("tableType", data.get("table_type", "")),
            config=data.get("config", {}),
            schema=data.get("schema"),
            connection_profile=data.get("connectionProfile"),
            consumers=data.get("consumers", 0),
            created_at=data.get("createdAt", data.get("created_at", 0)),
        )


class TableManager:
    """Manages connection tables via the Arroyo API.

    Provides methods for creating, listing, and deleting connection tables.

    Args:
        client: An authenticated ArroyoClient instance.

    Example:
        >>> manager = TableManager(client)
        >>> table = await manager.create(
        ...     name="events",
        ...     connector="kafka",
        ...     config={"topic": "user-events"},
        ...     schema=schema,
        ...     connection_profile_id=profile.id,
        ... )
    """

    def __init__(self, client: ArroyoClient) -> None:
        self.client = client

    async def create(
        self,
        name: str,
        connector: str,
        config: dict[str, Any],
        schema: Optional[ConnectionSchema] = None,
        connection_profile_id: Optional[str] = None,
    ) -> ConnectionTable:
        """Create a new connection table.

        Combines the connector type, profile, schema, and endpoint config
        into a named table. The server validates the configuration against
        the connector's JSON Schema, expands the data schema, and persists
        the result.

        Args:
            name: Table name (must be unique, used as SQL table identifier).
            connector: Connector type string.
            config: Connector-specific table configuration. For Kafka, this
                includes topic, read mode (source/sink), offset config, etc.
            schema: Optional schema definition. If None, the connector may
                provide a default schema.
            connection_profile_id: Public ID of the connection profile to use.
                Required for connectors that need profiles (Kafka, NATS, etc.).

        Returns:
            The created ConnectionTable with its resolved schema.

        Raises:
            httpx.HTTPStatusError: On validation errors or missing profile.

        Reference: crates/arroyo-api/src/connection_tables.rs:L260-L311
        """
        payload: dict[str, Any] = {
            "name": name,
            "connector": connector,
            "config": config,
        }
        if connection_profile_id is not None:
            payload["connectionProfileId"] = connection_profile_id
        if schema is not None:
            payload["schema"] = schema.to_api_payload()

        response = await self.client.post("/v1/connection_tables", json=payload)
        table = ConnectionTable.from_api_response(response.json())
        logger.info(
            "Created connection table: %s (type=%s, connector=%s)",
            table.name,
            table.table_type,
            table.connector,
        )
        return table

    async def list_all(
        self,
        starting_after: Optional[str] = None,
        limit: int = 100,
    ) -> tuple[list[ConnectionTable], bool]:
        """List connection tables with pagination.

        Args:
            starting_after: Cursor for pagination (pub_id of last item).
            limit: Maximum number of results to return.

        Returns:
            Tuple of (list of ConnectionTable, has_more flag).

        Reference: crates/arroyo-api/src/connection_tables.rs:L386-L421
        """
        params: dict[str, Any] = {"limit": limit}
        if starting_after:
            params["starting_after"] = starting_after

        response = await self.client.get("/v1/connection_tables", params=params)
        data = response.json()
        tables = [
            ConnectionTable.from_api_response(item)
            for item in data.get("data", [])
        ]
        has_more = data.get("has_more", False)
        logger.info("Fetched %d connection tables (has_more=%s)", len(tables), has_more)
        return tables, has_more

    async def delete(self, table_pub_id: str) -> None:
        """Delete a connection table by its public ID.

        Deletion will fail if any pipelines reference this table.

        Args:
            table_pub_id: The public ID of the table to delete.

        Raises:
            httpx.HTTPStatusError: If the table is in use or not found.

        Reference: crates/arroyo-api/src/connection_tables.rs:L140-L160
        """
        await self.client.delete(f"/v1/connection_tables/{table_pub_id}")
        logger.info("Deleted connection table: %s", table_pub_id)
