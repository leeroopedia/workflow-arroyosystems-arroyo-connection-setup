"""
Connector type discovery and selection.

Arroyo provides 21 built-in connector types for interfacing with external systems.
This module handles listing available connectors and selecting the appropriate one
for a given use case.
"""

from .registry import ConnectorRegistry, ConnectorMetadata

__all__ = ["ConnectorRegistry", "ConnectorMetadata"]
