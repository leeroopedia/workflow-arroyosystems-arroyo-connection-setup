"""
Connection testing operations.

Tests the complete connection table configuration by sending a test request
to the Arroyo API. For source connectors, the API streams sample messages
back via Server-Sent Events (SSE) to verify both connectivity and schema
compatibility.

Reference: crates/arroyo-api/src/connection_tables.rs:L173-L194
"""

import json
import logging
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Optional

import httpx

from ..client import ArroyoClient
from ..schemas.builder import ConnectionSchema

logger = logging.getLogger(__name__)


@dataclass
class TestResult:
    """Result of a connection test.

    Attributes:
        success: Whether the test completed without errors.
        messages: List of test messages received during the test.
        error: Error message if the test failed.
    """

    success: bool = True
    messages: list[dict[str, Any]] = field(default_factory=list)
    error: Optional[str] = None


class ConnectionTester:
    """Tests connection table configurations against live external systems.

    Sends test requests to the Arroyo API which creates temporary connector
    instances to validate connectivity, authentication, topic/stream existence,
    and schema compatibility.

    Args:
        client: An authenticated ArroyoClient instance.

    Example:
        >>> tester = ConnectionTester(client)
        >>> result = await tester.test_connection(
        ...     name="events",
        ...     connector="kafka",
        ...     config={"topic": "user-events"},
        ...     schema=schema,
        ...     connection_profile_id=profile.id,
        ... )
        >>> if result.success:
        ...     print("Connection test passed!")
    """

    def __init__(self, client: ArroyoClient) -> None:
        self.client = client

    async def test_connection(
        self,
        name: str,
        connector: str,
        config: dict[str, Any],
        schema: Optional[ConnectionSchema] = None,
        connection_profile_id: Optional[str] = None,
        max_messages: int = 10,
    ) -> TestResult:
        """Test a connection table configuration.

        Sends the connection config to the test endpoint and collects SSE
        messages. For source connectors, this verifies the full pipeline:
        connectivity, authentication, topic existence, and format deserialization.

        Args:
            name: Table name for the test.
            connector: Connector type string.
            config: Connector-specific table configuration.
            schema: Optional schema definition.
            connection_profile_id: Profile ID if the connector requires one.
            max_messages: Maximum number of SSE messages to collect before
                stopping. Prevents infinite streaming for high-throughput sources.

        Returns:
            TestResult with collected messages and success/failure status.

        Reference: crates/arroyo-api/src/connection_tables.rs:L173-L194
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

        result = TestResult()

        try:
            async for message in self._stream_test_events(payload, max_messages):
                result.messages.append(message)
                if message.get("error"):
                    result.success = False
                    result.error = message["error"]
                    break
                if message.get("done"):
                    break
        except httpx.HTTPStatusError as exc:
            result.success = False
            result.error = f"HTTP {exc.response.status_code}: {exc.response.text}"
        except Exception as exc:
            result.success = False
            result.error = str(exc)

        if result.success:
            logger.info(
                "Connection test passed for %s/%s: %d messages",
                connector,
                name,
                len(result.messages),
            )
        else:
            logger.warning(
                "Connection test failed for %s/%s: %s",
                connector,
                name,
                result.error,
            )

        return result

    async def _stream_test_events(
        self, payload: dict[str, Any], max_messages: int
    ) -> AsyncIterator[dict[str, Any]]:
        """Stream SSE events from the test endpoint.

        The test endpoint returns Server-Sent Events with TestSourceMessage
        JSON payloads. Each event contains either test data or a completion/error
        indicator.

        Args:
            payload: The ConnectionTablePost request body.
            max_messages: Maximum events to consume.

        Yields:
            Parsed JSON event data dicts.
        """
        url = f"{self.client.base_url}/v1/connection_tables/test"
        headers = self.client._build_headers()
        headers["Accept"] = "text/event-stream"

        count = 0
        async with httpx.AsyncClient(timeout=30.0) as http_client:
            async with http_client.stream(
                "POST", url, json=payload, headers=headers
            ) as response:
                response.raise_for_status()
                async for line in response.aiter_lines():
                    if not line.startswith("data:"):
                        continue
                    data_str = line[len("data:"):].strip()
                    if not data_str:
                        continue
                    try:
                        event_data = json.loads(data_str)
                        yield event_data
                        count += 1
                        if count >= max_messages:
                            return
                    except json.JSONDecodeError:
                        logger.warning("Failed to parse SSE event: %s", data_str)

    async def test_schema(self, schema: ConnectionSchema) -> bool:
        """Test a schema definition without connecting to a data source.

        Validates that the schema definition can be correctly parsed and
        converted to Arrow field types.

        Args:
            schema: The schema to validate.

        Returns:
            True if the schema is valid.

        Raises:
            httpx.HTTPStatusError: If the schema is invalid (400 response).

        Reference: crates/arroyo-api/src/connection_tables.rs:L814-L850
        """
        response = await self.client.post(
            "/v1/connection_tables/schemas/test",
            json=schema.to_api_payload(),
        )
        return response.status_code == 200
