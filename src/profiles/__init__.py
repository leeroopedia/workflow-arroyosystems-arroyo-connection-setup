"""
Connection profile management.

Connection profiles store reusable server-level credentials and connection
details (e.g., Kafka bootstrap servers, NATS URLs, Redis addresses).
Profiles are shared across multiple connection tables.
"""

from .manager import ProfileManager

__all__ = ["ProfileManager"]
