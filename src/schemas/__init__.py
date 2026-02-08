"""
Schema definition and expansion.

Handles data schema definition for connection tables. Supports JSON Schema,
Avro (with Confluent Schema Registry integration), Protobuf, and raw formats.
Schemas are expanded and converted to Arrow field types for use in Arroyo's
SQL query engine.
"""

from .builder import SchemaBuilder, SchemaFormat, ConnectionSchema

__all__ = ["SchemaBuilder", "SchemaFormat", "ConnectionSchema"]
