"""
Connection table management.

Connection tables combine a connector type, an optional connection profile,
a data schema, and endpoint-specific settings into a named SQL table that
can be used in Arroyo streaming queries.
"""

from .manager import TableManager, ConnectionTable

__all__ = ["TableManager", "ConnectionTable"]
