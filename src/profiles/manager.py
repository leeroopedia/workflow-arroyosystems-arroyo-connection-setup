"""
Connection profile CRUD operations.

Manages creation, testing, listing, and deletion of connection profiles
through the Arroyo REST API. Profiles store reusable credentials and server
addresses that can be referenced by multiple connection tables.

Reference: crates/arroyo-api/src/connection_profiles.rs
"""

import logging
from dataclasses import dataclass
from typing import Any, Optional

from ..client import ArroyoClient

logger = logging.getLogger(__name__)


@dataclass
class ConnectionProfile:
    """A persisted connection profile.

    Attributes:
        id: Public identifier for the profile.
        name: Human-readable profile name.
        connector: Connector type (e.g., "kafka", "redis").
        config: Connector-specific configuration as a JSON-compatible dict.
        description: Auto-generated description of the connection.
    """

    id: str
    name: str
    connector: str
    config: dict[str, Any]
    description: str

    @classmethod
    def from_api_response(cls, data: dict[str, Any]) -> "ConnectionProfile":
        """Construct a ConnectionProfile from an API response dict."""
        return cls(
            id=data["id"],
            name=data["name"],
            connector=data["connector"],
            config=data.get("config", {}),
            description=data.get("description", ""),
        )


class ProfileManager:
    """Manages connection profiles via the Arroyo API.

    Provides methods for the full lifecycle of connection profiles:
    create, test, list, get autocomplete suggestions, and delete.

    Args:
        client: An authenticated ArroyoClient instance.

    Example:
        >>> manager = ProfileManager(client)
        >>> result = await manager.test_profile("kafka", kafka_config)
        >>> profile = await manager.create("my-kafka", "kafka", kafka_config)
    """

    def __init__(self, client: ArroyoClient) -> None:
        self.client = client

    async def test_profile(
        self, connector: str, config: dict[str, Any]
    ) -> dict[str, Any]:
        """Test a connection profile before persisting it.

        Validates that the provided credentials and server details can
        establish a connection to the external system.

        Args:
            connector: Connector type string (e.g., "kafka").
            config: Connector-specific configuration dict. For Kafka this
                includes bootstrap_servers, authentication settings, etc.

        Returns:
            A TestSourceMessage dict with the test result. Contains "done"
            field on completion and optional "error" if the test failed.

        Raises:
            httpx.HTTPStatusError: On API errors (e.g., invalid connector type).

        Reference: crates/arroyo-api/src/connection_profiles.rs:L60-L82
        """
        payload = {"connector": connector, "config": config}
        response = await self.client.post("/v1/connection_profiles/test", json=payload)
        result = response.json()
        logger.info("Profile test result for %s: %s", connector, result.get("message", ""))
        return result

    async def create(
        self, name: str, connector: str, config: dict[str, Any]
    ) -> ConnectionProfile:
        """Create and persist a new connection profile.

        The profile configuration is validated (including format validation
        via the connector's JSON Schema) before being stored in the database.

        Args:
            name: Human-readable profile name (must be unique).
            connector: Connector type string.
            config: Connector-specific configuration dict.

        Returns:
            The created ConnectionProfile with its assigned public ID.

        Raises:
            httpx.HTTPStatusError: On validation errors or duplicate names.

        Reference: crates/arroyo-api/src/connection_profiles.rs:L94-L131
        """
        payload = {"name": name, "connector": connector, "config": config}
        response = await self.client.post("/v1/connection_profiles", json=payload)
        profile = ConnectionProfile.from_api_response(response.json())
        logger.info("Created connection profile: %s (id=%s)", profile.name, profile.id)
        return profile

    async def list_all(self) -> list[ConnectionProfile]:
        """List all connection profiles for the current organization.

        Returns:
            List of ConnectionProfile objects.

        Reference: crates/arroyo-api/src/connection_profiles.rs:L142-L151
        """
        response = await self.client.get("/v1/connection_profiles")
        data = response.json()
        profiles = [
            ConnectionProfile.from_api_response(item)
            for item in data.get("data", [])
        ]
        logger.info("Fetched %d connection profiles", len(profiles))
        return profiles

    async def delete(self, profile_id: str) -> None:
        """Delete a connection profile by its public ID.

        Deletion will fail if any connection tables still reference this
        profile.

        Args:
            profile_id: The public ID of the profile to delete.

        Raises:
            httpx.HTTPStatusError: If the profile is in use or not found.

        Reference: crates/arroyo-api/src/connection_profiles.rs:L165-L185
        """
        await self.client.delete(f"/v1/connection_profiles/{profile_id}")
        logger.info("Deleted connection profile: %s", profile_id)

    async def get_autocomplete(self, profile_id: str) -> dict[str, list[str]]:
        """Get autocomplete suggestions for a profile (e.g., Kafka topics).

        Args:
            profile_id: The public ID of the profile.

        Returns:
            Dict mapping field names to lists of suggested values.
            For Kafka, this typically returns {"topic": ["topic1", "topic2"]}.

        Reference: crates/arroyo-api/src/connection_profiles.rs:L199-L228
        """
        response = await self.client.get(
            f"/v1/connection_profiles/{profile_id}/autocomplete"
        )
        data = response.json()
        values = data.get("values", {})
        logger.info(
            "Autocomplete for profile %s: %d fields",
            profile_id,
            len(values),
        )
        return values
