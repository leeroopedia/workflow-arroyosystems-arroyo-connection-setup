"""
HTTP client for the Arroyo REST API.

Provides authenticated access to the Arroyo API endpoints used throughout the
connection setup workflow. Wraps httpx for async HTTP operations with
configurable base URL and bearer token authentication.

Reference: Arroyo API serves on http://localhost:8000 by default.
"""

import logging
from typing import Any, Optional

import httpx

logger = logging.getLogger(__name__)

DEFAULT_BASE_URL = "http://localhost:8000"
DEFAULT_TIMEOUT = 30.0


class ArroyoClient:
    """Async HTTP client for the Arroyo REST API.

    Args:
        base_url: Base URL of the Arroyo API server.
        api_token: Bearer token for authentication. If None, requests are
            sent without authentication (suitable for local development).
        timeout: Request timeout in seconds.

    Example:
        >>> async with ArroyoClient("http://localhost:8000", token) as client:
        ...     response = await client.get("/v1/connectors")
    """

    def __init__(
        self,
        base_url: str = DEFAULT_BASE_URL,
        api_token: Optional[str] = None,
        timeout: float = DEFAULT_TIMEOUT,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_token = api_token
        self.timeout = timeout
        self._client: Optional[httpx.AsyncClient] = None

    def _build_headers(self) -> dict[str, str]:
        headers: dict[str, str] = {"Content-Type": "application/json"}
        if self.api_token:
            headers["Authorization"] = f"Bearer {self.api_token}"
        return headers

    async def _ensure_client(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(
                base_url=self.base_url,
                headers=self._build_headers(),
                timeout=self.timeout,
            )
        return self._client

    async def get(self, path: str, params: Optional[dict[str, Any]] = None) -> httpx.Response:
        """Send a GET request.

        Args:
            path: API path (e.g., "/v1/connectors").
            params: Optional query parameters.

        Returns:
            The HTTP response.

        Raises:
            httpx.HTTPStatusError: On 4xx/5xx responses.
        """
        client = await self._ensure_client()
        response = await client.get(path, params=params)
        response.raise_for_status()
        return response

    async def post(self, path: str, json: Optional[dict[str, Any]] = None) -> httpx.Response:
        """Send a POST request.

        Args:
            path: API path (e.g., "/v1/connection_profiles").
            json: Request body as a dictionary.

        Returns:
            The HTTP response.

        Raises:
            httpx.HTTPStatusError: On 4xx/5xx responses.
        """
        client = await self._ensure_client()
        response = await client.post(path, json=json)
        response.raise_for_status()
        return response

    async def delete(self, path: str) -> httpx.Response:
        """Send a DELETE request.

        Args:
            path: API path (e.g., "/v1/connection_profiles/{id}").

        Returns:
            The HTTP response.

        Raises:
            httpx.HTTPStatusError: On 4xx/5xx responses.
        """
        client = await self._ensure_client()
        response = await client.delete(path)
        response.raise_for_status()
        return response

    async def close(self) -> None:
        """Close the underlying HTTP client."""
        if self._client and not self._client.is_closed:
            await self._client.aclose()

    async def __aenter__(self) -> "ArroyoClient":
        await self._ensure_client()
        return self

    async def __aexit__(self, *args: Any) -> None:
        await self.close()
