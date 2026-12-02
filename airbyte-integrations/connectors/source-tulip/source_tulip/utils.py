# Copyright (c) 2026 Airbyte, Inc., all rights reserved.

"""Shared utility functions for Tulip connector.

Ported from the Fivetran connector reference implementation, adapted
for Airbyte JSON Schema types.
"""

import json
import logging
import re
from datetime import datetime, timedelta
from typing import Any, Dict, List, Mapping, Optional


logger = logging.getLogger("airbyte")

API_VERSION = "v3"
CURSOR_OVERLAP_SECONDS = 60

SYSTEM_FIELD_NAMES = ["id", "_createdAt", "_updatedAt", "_sequenceNumber"]

SYSTEM_FIELDS_SCHEMA = {
    "id": {"type": ["null", "string"]},
    "_createdAt": {"type": ["null", "string"], "format": "date-time"},
    "_updatedAt": {"type": ["null", "string"], "format": "date-time"},
    "_sequenceNumber": {"type": ["null", "integer"]},
}

TULIP_TO_JSON_SCHEMA = {
    "integer": {"type": ["null", "integer"]},
    "float": {"type": ["null", "number"]},
    "boolean": {"type": ["null", "boolean"]},
    "timestamp": {"type": ["null", "string"], "format": "date-time"},
    "datetime": {"type": ["null", "string"], "format": "date-time"},
    "interval": {"type": ["null", "integer"]},
    "user": {"type": ["null", "string"]},
}

DEFAULT_JSON_SCHEMA_TYPE = {"type": ["null", "string"]}

# Data types of the system fields, used by the column metadata stream.
SYSTEM_FIELD_TYPES = {
    "id": "string",
    "_createdAt": "timestamp",
    "_updatedAt": "timestamp",
    "_sequenceNumber": "integer",
}

# How destination column names are derived from Tulip columns.
#   id:           the Tulip column ID alone (e.g. rqoqm). Stable across label renames.
#   label_and_id: slug(label)__id (e.g. customer_name__rqoqm). Legacy behaviour; the
#                 name changes whenever the column label is renamed in Tulip.
COLUMN_NAMING_ID = "id"
COLUMN_NAMING_LABEL_AND_ID = "label_and_id"
COLUMN_NAMING_OPTIONS = (COLUMN_NAMING_ID, COLUMN_NAMING_LABEL_AND_ID)
# Applied when a config has no column_naming key, so connections created before the
# option existed keep emitting the column names they already have.
DEFAULT_COLUMN_NAMING = COLUMN_NAMING_LABEL_AND_ID


def get_column_naming(config: Mapping[str, Any]) -> str:
    """Return the column naming mode for a source config.

    Configs saved before the option existed have no column_naming key and
    resolve to the legacy label_and_id mode.

    Raises:
        ValueError: If the configured value is not a supported mode.
    """
    naming = config.get("column_naming") or DEFAULT_COLUMN_NAMING
    if naming not in COLUMN_NAMING_OPTIONS:
        raise ValueError(f"Unsupported column_naming '{naming}'. Expected one of: {', '.join(COLUMN_NAMING_OPTIONS)}")
    return naming


def generate_column_name(field_id: str, field_label: Optional[str] = None, naming: str = COLUMN_NAMING_LABEL_AND_ID) -> str:
    """Generate Snowflake-friendly column name from Tulip field ID and label.

    Combines the human-readable label with the field ID to create unique,
    descriptive column names in the format: label__id (e.g., customer_name__rqoqm).

    Ported exactly from the Fivetran connector.

    With naming="id" the label is ignored and the sanitized field ID alone is
    returned, so the name does not change when the label is renamed in Tulip.
    Stream (table) names always use the default label_and_id naming.

    Args:
        field_id: Tulip field ID (required, unique identifier).
        field_label: Tulip field label (human-readable name).
        naming: "label_and_id" (default, label__id) or "id" (ID only).

    Returns:
        Snowflake-compatible column name.

    Raises:
        ValueError: If naming is unsupported, or if naming="id" and the field
            ID has no usable characters.
    """
    if naming == COLUMN_NAMING_ID:
        clean_id = re.sub(r"[^a-z0-9_]", "", field_id.lower())
        if not clean_id:
            raise ValueError(f"Tulip field ID '{field_id}' has no characters usable in a column name")
        if clean_id[0].isdigit():
            clean_id = f"field_{clean_id}"
        return clean_id
    if naming != COLUMN_NAMING_LABEL_AND_ID:
        raise ValueError(f"Unsupported column naming '{naming}'")

    if field_label and field_label.strip():
        label = field_label.strip().lower()
        label = label.replace(" ", "_").replace("-", "_")
        label = re.sub(r"[^a-z0-9_]", "", label)
        label = re.sub(r"_+", "_", label)
        label = label.strip("_")

        if label and label[0].isdigit():
            label = f"field_{label}"

        if not label:
            label = field_id.lower()
    else:
        label = field_id.lower()

    clean_id = field_id.lower()
    clean_id = re.sub(r"[^a-z0-9_]", "", clean_id)

    column_name = f"{label}__{clean_id}"

    if not column_name or column_name[0].isdigit():
        column_name = f"field_{column_name}"

    return column_name


def map_tulip_type_to_json_schema(tulip_type: str) -> Dict[str, Any]:
    """Map a Tulip data type to a JSON Schema type definition.

    Always includes "null" in type arrays since Tulip fields can be null.

    Args:
        tulip_type: Tulip field data type string.

    Returns:
        JSON Schema type definition dict.
    """
    return TULIP_TO_JSON_SCHEMA.get(tulip_type, DEFAULT_JSON_SCHEMA_TYPE).copy()


def build_api_url(
    subdomain: str,
    workspace_id: Optional[str],
    table_id: str,
    endpoint_type: str = "",
) -> str:
    """Build Tulip API URL with optional workspace routing.

    Args:
        subdomain: Tulip instance subdomain.
        workspace_id: Workspace ID for workspace-scoped requests.
        table_id: Table ID.
        endpoint_type: Endpoint path segment; use '' for table metadata
            or 'records' for table data.

    Returns:
        Fully constructed API URL.
    """
    base_url = f"https://{subdomain}.tulip.co/api/{API_VERSION}"
    if workspace_id:
        return f"{base_url}/w/{workspace_id}/tables/{table_id}/{endpoint_type}".rstrip("/")
    return f"{base_url}/tables/{table_id}/{endpoint_type}".rstrip("/")


def build_tables_url(subdomain: str, workspace_id: Optional[str]) -> str:
    """Build URL for listing all Tulip tables.

    Args:
        subdomain: Tulip instance subdomain.
        workspace_id: Optional workspace ID.

    Returns:
        URL for the tables-listing endpoint.
    """
    base_url = f"https://{subdomain}.tulip.co/api/{API_VERSION}"
    if workspace_id:
        return f"{base_url}/w/{workspace_id}/tables"
    return f"{base_url}/tables"


def build_field_mapping(table_metadata: Mapping[str, Any], naming: str = COLUMN_NAMING_LABEL_AND_ID) -> Dict[str, str]:
    """Build mapping from Tulip field IDs to human-readable column names.

    Skips system fields (id, _createdAt, _updatedAt, _sequenceNumber)
    since those are passed through with their original names.

    Args:
        table_metadata: Table metadata from Tulip API.
        naming: Column naming mode, see generate_column_name.

    Returns:
        Mapping of field_id -> column_name.

    Raises:
        ValueError: If two fields would produce the same column name, or a
            column name would shadow a system field. Raising is deliberate:
            the alternative is one column silently overwriting another.
    """
    field_mapping: Dict[str, str] = {}
    owners: Dict[str, str] = {}
    for field in table_metadata.get("columns", []):
        field_id = field["name"]
        if field_id in SYSTEM_FIELD_NAMES:
            continue
        field_label = field.get("label", "")
        column_name = generate_column_name(field_id, field_label, naming)
        if column_name in SYSTEM_FIELD_NAMES:
            raise ValueError(f"Tulip field '{field_id}' maps to column '{column_name}', which is a reserved system field name")
        if column_name in owners:
            raise ValueError(
                f"Tulip fields '{owners[column_name]}' and '{field_id}' both map to column '{column_name}' "
                f"in table '{table_metadata.get('id')}'"
            )
        owners[column_name] = field_id
        field_mapping[field_id] = column_name
    return field_mapping


def build_column_metadata_records(
    table_metadata: Mapping[str, Any],
    naming: str,
    extracted_at: str,
) -> List[Dict[str, Any]]:
    """Build one metadata row per column of a Tulip table.

    Rows map the stable column ID to its current label and to the exact
    column name this connector emits, so a destination view can present
    readable names by joining on column_name instead of re-implementing the
    naming rules.

    Args:
        table_metadata: Table metadata from Tulip API.
        naming: Column naming mode in use for the table streams.
        extracted_at: Timestamp stamped on every row of this snapshot.

    Returns:
        List of column metadata records, system fields first.
    """
    table_id = table_metadata["id"]
    table_label = table_metadata.get("label", table_id)
    stream_name = generate_column_name(table_id, table_label)
    field_mapping = build_field_mapping(table_metadata, naming)

    def row(column_id: str, label: Optional[str], column_name: str, data_type: Optional[str], is_system: bool, is_excluded: bool):
        return {
            "table_id": table_id,
            "table_label": table_label,
            "stream_name": stream_name,
            "column_id": column_id,
            "column_label": label,
            "column_name": column_name,
            "data_type": data_type,
            "is_system_field": is_system,
            "is_excluded": is_excluded,
            "extracted_at": extracted_at,
        }

    records = [row(name, name, name, data_type, True, False) for name, data_type in SYSTEM_FIELD_TYPES.items()]
    for field in table_metadata.get("columns", []):
        field_id = field["name"]
        if field_id in SYSTEM_FIELD_NAMES:
            continue
        data_type = field.get("dataType", {}).get("type")
        records.append(row(field_id, field.get("label"), field_mapping[field_id], data_type, False, data_type == "tableLink"))
    return records


def build_allowed_fields(table_metadata: Mapping[str, Any]) -> List[str]:
    """Build list of non-tableLink field IDs for API requests.

    Excludes tableLink fields to reduce database load on Tulip API.
    Always includes system fields required for sync operations.

    Args:
        table_metadata: Table metadata from Tulip API.

    Returns:
        Field IDs to request, excluding tableLink types.
    """
    allowed_fields = list(SYSTEM_FIELD_NAMES)
    excluded_fields = []

    for field in table_metadata.get("columns", []):
        field_id = field["name"]
        field_type = field.get("dataType", {}).get("type")

        if field_id in allowed_fields:
            continue

        if field_type == "tableLink":
            excluded_fields.append(field_id)
            continue

        allowed_fields.append(field_id)

    if excluded_fields:
        logger.info(f"Excluding {len(excluded_fields)} tableLink fields: {excluded_fields}")

    return allowed_fields


def transform_record(record: Dict[str, Any], field_mapping: Dict[str, str]) -> Dict[str, Any]:
    """Transform Tulip record field IDs to human-readable column names.

    System fields (id, _createdAt, _updatedAt, _sequenceNumber) are
    passed through with their original names. Custom field IDs are
    mapped using the field_mapping dict.

    Args:
        record: Raw record from Tulip API.
        field_mapping: Mapping of field_id -> column_name.

    Returns:
        Transformed record with human-readable column names.
    """
    transformed: Dict[str, Any] = {}
    for field_id, value in record.items():
        if field_id in field_mapping:
            column_name = field_mapping[field_id]
        else:
            column_name = field_id
        if isinstance(value, (dict, list)):
            value = json.dumps(value)
        transformed[column_name] = value
    return transformed


def adjust_cursor_for_overlap(cursor: Optional[str]) -> Optional[str]:
    """Adjust cursor timestamp by subtracting the overlap window.

    Subtracts CURSOR_OVERLAP_SECONDS (60s) from cursor to account for
    concurrent updates that may have occurred during previous sync.

    Args:
        cursor: ISO 8601 timestamp string with optional Z suffix.

    Returns:
        Adjusted cursor timestamp, or None if input is empty.
    """
    if not cursor:
        return None

    clean_cursor = cursor.replace("Z", "+00:00")
    cursor_dt = datetime.fromisoformat(clean_cursor)
    cursor_dt = cursor_dt - timedelta(seconds=CURSOR_OVERLAP_SECONDS)
    return cursor_dt.isoformat().replace("+00:00", "Z")
