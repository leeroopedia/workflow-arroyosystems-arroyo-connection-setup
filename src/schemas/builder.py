"""
Schema builder for constructing connection table schemas.

Provides a fluent API for building ConnectionSchema objects that define
the structure of records flowing through a connection. The schema is
expanded server-side by Arroyo's expand_schema function which converts
format-specific definitions (JSON Schema, Avro, Protobuf) into Arrow
field types.

Reference: crates/arroyo-api/src/connection_tables.rs:L425-L473 (expand_schema)
Reference: crates/arroyo-formats/src/avro/schema.rs (Avro to Arrow)
Reference: crates/arroyo-formats/src/json/schema.rs (JSON Schema to Arrow)
Reference: crates/arroyo-formats/src/proto/schema.rs (Protobuf to Arrow)
"""

import logging
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Optional

logger = logging.getLogger(__name__)


class SchemaFormat(Enum):
    """Supported data serialization formats.

    Each format has a corresponding server-side expander that converts
    its schema definition into Arrow field types.
    """

    JSON = "json"
    AVRO = "avro"
    PROTOBUF = "protobuf"
    RAW_STRING = "raw_string"
    RAW_BYTES = "raw_bytes"
    PARQUET = "parquet"


@dataclass
class SourceField:
    """A single field in a connection schema.

    Attributes:
        name: Field name as it appears in SQL queries.
        field_type: Arrow-compatible type descriptor.
        required: Whether the field is non-nullable.
        metadata_key: Optional connector metadata key (e.g., Kafka offset).
    """

    name: str
    field_type: str
    required: bool = True
    metadata_key: Optional[str] = None


@dataclass
class ConnectionSchema:
    """Schema definition for a connection table.

    Combines a format specification with an optional schema definition
    (JSON Schema, Avro schema, Protobuf descriptor) and the resulting
    expanded Arrow-compatible fields.

    Attributes:
        format: Data format configuration dict.
        definition: Format-specific schema definition dict.
        fields: List of expanded source fields (populated after server-side expansion).
        inferred: Whether the schema was inferred rather than explicitly defined.
    """

    format: Optional[dict[str, Any]] = None
    definition: Optional[dict[str, Any]] = None
    fields: list[SourceField] = field(default_factory=list)
    inferred: Optional[bool] = None

    def to_api_payload(self) -> dict[str, Any]:
        """Convert to the API request format for ConnectionTablePost.schema."""
        payload: dict[str, Any] = {}
        if self.format is not None:
            payload["format"] = self.format
        if self.definition is not None:
            payload["definition"] = self.definition
        if self.fields:
            payload["fields"] = [
                {
                    "name": f.name,
                    "fieldType": f.field_type,
                    "required": f.required,
                    **({"metadataKey": f.metadata_key} if f.metadata_key else {}),
                }
                for f in self.fields
            ]
        if self.inferred is not None:
            payload["inferred"] = self.inferred
        return payload


class SchemaBuilder:
    """Fluent builder for constructing connection schemas.

    Provides convenience methods for each supported format, handling the
    specific configuration each format requires.

    Example:
        >>> schema = (SchemaBuilder()
        ...     .json_format()
        ...     .with_json_schema('{"type": "object", "properties": {...}}')
        ...     .build())
    """

    def __init__(self) -> None:
        self._format: Optional[dict[str, Any]] = None
        self._definition: Optional[dict[str, Any]] = None
        self._fields: list[SourceField] = []

    def json_format(
        self,
        confluent_schema_registry: bool = False,
        include_schema: bool = False,
        debezium: bool = False,
        unstructured: bool = False,
        timestamp_format: str = "rfc3339",
    ) -> "SchemaBuilder":
        """Configure JSON format.

        Args:
            confluent_schema_registry: Pull schema from Confluent Schema Registry.
            include_schema: Whether messages include an embedded schema.
            debezium: Parse Debezium CDC envelope format.
            unstructured: Treat as unstructured JSON (single TEXT column).
            timestamp_format: Timestamp parsing format ("rfc3339", "unix_millis", etc.).

        Returns:
            Self for method chaining.
        """
        self._format = {
            "json": {
                "confluentSchemaRegistry": confluent_schema_registry,
                "includeSchema": include_schema,
                "debezium": debezium,
                "unstructured": unstructured,
                "timestampFormat": timestamp_format,
            }
        }
        return self

    def avro_format(
        self,
        confluent_schema_registry: bool = False,
        into_unstructured_json: bool = False,
    ) -> "SchemaBuilder":
        """Configure Avro format.

        Args:
            confluent_schema_registry: Pull schema from Confluent Schema Registry.
            into_unstructured_json: Decode Avro as unstructured JSON.

        Returns:
            Self for method chaining.
        """
        self._format = {
            "avro": {
                "confluentSchemaRegistry": confluent_schema_registry,
                "intoUnstructuredJson": into_unstructured_json,
            }
        }
        return self

    def protobuf_format(
        self,
        message_name: Optional[str] = None,
        confluent_schema_registry: bool = False,
    ) -> "SchemaBuilder":
        """Configure Protobuf format.

        Args:
            message_name: Fully-qualified Protobuf message name.
            confluent_schema_registry: Pull schema from Confluent Schema Registry.

        Returns:
            Self for method chaining.
        """
        self._format = {
            "protobuf": {
                "messageName": message_name,
                "confluentSchemaRegistry": confluent_schema_registry,
            }
        }
        return self

    def raw_string_format(self) -> "SchemaBuilder":
        """Configure raw string format (single TEXT column)."""
        self._format = {"raw_string": {}}
        return self

    def raw_bytes_format(self) -> "SchemaBuilder":
        """Configure raw bytes format (single BYTEA column)."""
        self._format = {"raw_bytes": {}}
        return self

    def with_json_schema(self, json_schema: str) -> "SchemaBuilder":
        """Set a JSON Schema definition.

        Args:
            json_schema: JSON Schema string defining the record structure.

        Returns:
            Self for method chaining.
        """
        self._definition = {"jsonSchema": {"schema": json_schema}}
        return self

    def with_avro_schema(self, avro_schema: str) -> "SchemaBuilder":
        """Set an Avro schema definition.

        Args:
            avro_schema: Avro schema JSON string.

        Returns:
            Self for method chaining.
        """
        self._definition = {"avroSchema": {"schema": avro_schema}}
        return self

    def with_protobuf_schema(
        self, schema: str, dependencies: Optional[dict[str, str]] = None
    ) -> "SchemaBuilder":
        """Set a Protobuf schema definition.

        Args:
            schema: Protobuf schema definition string (.proto file content).
            dependencies: Map of import paths to their .proto content.

        Returns:
            Self for method chaining.
        """
        self._definition = {
            "protobufSchema": {
                "schema": schema,
                "dependencies": dependencies or {},
            }
        }
        return self

    def add_field(
        self,
        name: str,
        field_type: str,
        required: bool = True,
        metadata_key: Optional[str] = None,
    ) -> "SchemaBuilder":
        """Add a manually-specified field to the schema.

        Args:
            name: Field name.
            field_type: Arrow-compatible type string.
            required: Whether the field is non-nullable.
            metadata_key: Optional connector metadata field key.

        Returns:
            Self for method chaining.
        """
        self._fields.append(
            SourceField(
                name=name,
                field_type=field_type,
                required=required,
                metadata_key=metadata_key,
            )
        )
        return self

    def build(self) -> ConnectionSchema:
        """Build the ConnectionSchema from configured options.

        Returns:
            A ConnectionSchema ready for use in connection table creation.
        """
        return ConnectionSchema(
            format=self._format,
            definition=self._definition,
            fields=list(self._fields),
        )
