# Copyright (c) 2026 Airbyte, Inc., all rights reserved.

"""Unit tests for utility functions."""

import pytest
from source_tulip.utils import (
    COLUMN_NAMING_ID,
    adjust_cursor_for_overlap,
    build_allowed_fields,
    build_api_url,
    build_column_metadata_records,
    build_field_mapping,
    build_tables_url,
    generate_column_name,
    get_column_naming,
    map_tulip_type_to_json_schema,
    transform_record,
)


# --- generate_column_name ---


class TestGenerateColumnName:
    def test_with_label(self):
        assert generate_column_name("rqoqm", "Customer Name") == "customer_name__rqoqm"

    def test_without_label(self):
        assert generate_column_name("rqoqm") == "rqoqm__rqoqm"

    def test_none_label(self):
        assert generate_column_name("rqoqm", None) == "rqoqm__rqoqm"

    def test_empty_label(self):
        assert generate_column_name("rqoqm", "") == "rqoqm__rqoqm"

    def test_whitespace_only_label(self):
        assert generate_column_name("rqoqm", "   ") == "rqoqm__rqoqm"

    def test_special_chars_in_label(self):
        result = generate_column_name("abc", "Hello World! @#$%")
        assert result == "hello_world__abc"

    def test_hyphens_in_label(self):
        result = generate_column_name("xyz", "serial-number")
        assert result == "serial_number__xyz"

    def test_leading_digit_in_label(self):
        result = generate_column_name("abc", "123 Test")
        assert result == "field_123_test__abc"

    def test_leading_digit_in_final_name(self):
        # If field_id starts with digit and no label
        result = generate_column_name("123abc")
        assert result == "field_123abc__123abc"

    def test_multiple_underscores_collapsed(self):
        result = generate_column_name("abc", "hello___world")
        assert result == "hello_world__abc"

    def test_strips_leading_trailing_underscores(self):
        result = generate_column_name("abc", "_test_")
        assert result == "test__abc"

    def test_label_becomes_empty_after_sanitization(self):
        # All special chars => empty label => falls back to field_id
        result = generate_column_name("abc", "!@#$%")
        assert result == "abc__abc"

    def test_mixed_case(self):
        result = generate_column_name("AbCdE", "My Field")
        assert result == "my_field__abcde"


class TestGenerateColumnNameById:
    def test_returns_id_only(self):
        assert generate_column_name("rqoqm", "Customer Name", COLUMN_NAMING_ID) == "rqoqm"

    def test_rename_does_not_change_column_name(self):
        """The regression test for the bug: a label rename must not move the column."""
        before = generate_column_name("rqoqm", "Customer Name", COLUMN_NAMING_ID)
        after = generate_column_name("rqoqm", "Client Name", COLUMN_NAMING_ID)
        assert before == after

    def test_rename_changes_legacy_column_name(self):
        """Documents the legacy behaviour the id mode exists to avoid."""
        before = generate_column_name("rqoqm", "Customer Name")
        after = generate_column_name("rqoqm", "Client Name")
        assert before != after

    @pytest.mark.parametrize("label", [None, "", "   ", "!@#"])
    def test_label_is_ignored(self, label):
        assert generate_column_name("rqoqm", label, COLUMN_NAMING_ID) == "rqoqm"

    def test_ids_with_embedded_name_are_kept(self):
        assert generate_column_name("lpvpe_greaterthan_65", "Greater than 65", COLUMN_NAMING_ID) == "lpvpe_greaterthan_65"

    def test_mixed_case_is_lowercased(self):
        assert generate_column_name("AbCdE", None, COLUMN_NAMING_ID) == "abcde"

    def test_leading_digit_is_prefixed(self):
        assert generate_column_name("123abc", None, COLUMN_NAMING_ID) == "field_123abc"

    def test_unusable_id_raises(self):
        with pytest.raises(ValueError, match="no characters usable"):
            generate_column_name("!!!", "Label", COLUMN_NAMING_ID)

    def test_unknown_naming_raises(self):
        with pytest.raises(ValueError, match="Unsupported column naming"):
            generate_column_name("rqoqm", "Label", "label")

    def test_default_naming_is_unchanged(self):
        assert generate_column_name("rqoqm", "Customer Name") == "customer_name__rqoqm"


class TestGetColumnNaming:
    def test_missing_key_is_legacy(self):
        assert get_column_naming({"subdomain": "x"}) == "label_and_id"

    def test_none_is_legacy(self):
        assert get_column_naming({"column_naming": None}) == "label_and_id"

    def test_id(self):
        assert get_column_naming({"column_naming": "id"}) == "id"

    def test_label_and_id(self):
        assert get_column_naming({"column_naming": "label_and_id"}) == "label_and_id"

    def test_invalid_raises(self):
        with pytest.raises(ValueError, match="column_naming"):
            get_column_naming({"column_naming": "label"})


# --- map_tulip_type_to_json_schema ---


class TestMapTulipType:
    def test_integer(self):
        assert map_tulip_type_to_json_schema("integer") == {"type": ["null", "integer"]}

    def test_float(self):
        assert map_tulip_type_to_json_schema("float") == {"type": ["null", "number"]}

    def test_boolean(self):
        assert map_tulip_type_to_json_schema("boolean") == {"type": ["null", "boolean"]}

    def test_timestamp(self):
        result = map_tulip_type_to_json_schema("timestamp")
        assert result == {"type": ["null", "string"], "format": "date-time"}

    def test_datetime(self):
        result = map_tulip_type_to_json_schema("datetime")
        assert result == {"type": ["null", "string"], "format": "date-time"}

    def test_interval(self):
        assert map_tulip_type_to_json_schema("interval") == {"type": ["null", "integer"]}

    def test_user(self):
        assert map_tulip_type_to_json_schema("user") == {"type": ["null", "string"]}

    def test_unknown_defaults_to_string(self):
        assert map_tulip_type_to_json_schema("foobar") == {"type": ["null", "string"]}

    def test_returns_copy(self):
        """Ensure modifying the return value doesn't affect the original mapping."""
        result1 = map_tulip_type_to_json_schema("integer")
        result1["extra"] = True
        result2 = map_tulip_type_to_json_schema("integer")
        assert "extra" not in result2


# --- build_api_url ---


class TestBuildApiUrl:
    def test_without_workspace(self):
        url = build_api_url("acme", None, "T123", "records")
        assert url == "https://acme.tulip.co/api/v3/tables/T123/records"

    def test_with_workspace(self):
        url = build_api_url("acme", "W456", "T123", "records")
        assert url == "https://acme.tulip.co/api/v3/w/W456/tables/T123/records"

    def test_metadata_endpoint(self):
        url = build_api_url("acme", None, "T123", "")
        assert url == "https://acme.tulip.co/api/v3/tables/T123"

    def test_metadata_with_workspace(self):
        url = build_api_url("acme", "W456", "T123")
        assert url == "https://acme.tulip.co/api/v3/w/W456/tables/T123"


# --- build_tables_url ---


class TestBuildTablesUrl:
    def test_without_workspace(self):
        assert build_tables_url("acme", None) == "https://acme.tulip.co/api/v3/tables"

    def test_with_workspace(self):
        assert build_tables_url("acme", "W456") == "https://acme.tulip.co/api/v3/w/W456/tables"


# --- build_field_mapping ---


class TestBuildFieldMapping:
    def test_basic_mapping(self, mock_table_metadata):
        mapping = build_field_mapping(mock_table_metadata)
        assert "field1" in mapping
        assert "field2" in mapping
        assert mapping["field1"] == generate_column_name("field1", "Field One")
        assert mapping["field2"] == generate_column_name("field2", "Field Two")

    def test_excludes_system_fields(self):
        metadata = {
            "columns": [
                {"name": "id", "label": "ID", "dataType": {"type": "string"}},
                {
                    "name": "_createdAt",
                    "label": "Created",
                    "dataType": {"type": "timestamp"},
                },
                {"name": "custom", "label": "Custom", "dataType": {"type": "string"}},
            ]
        }
        mapping = build_field_mapping(metadata)
        assert "id" not in mapping
        assert "_createdAt" not in mapping
        assert "custom" in mapping

    def test_includes_tablelink_in_mapping(self, mock_table_metadata):
        """build_field_mapping doesn't filter tableLink — that's build_allowed_fields' job."""
        mapping = build_field_mapping(mock_table_metadata)
        assert "link1" in mapping

    def test_empty_columns(self):
        mapping = build_field_mapping({"columns": []})
        assert mapping == {}


class TestBuildFieldMappingById:
    def test_maps_to_ids(self, mock_table_metadata):
        mapping = build_field_mapping(mock_table_metadata, COLUMN_NAMING_ID)
        assert mapping["field1"] == "field1"
        assert mapping["field2"] == "field2"

    def test_collision_raises(self):
        """IDs differing only by case sanitize to the same name; never overwrite silently."""
        metadata = {
            "id": "T1",
            "columns": [
                {"name": "AbC", "label": "One", "dataType": {"type": "string"}},
                {"name": "abc", "label": "Two", "dataType": {"type": "string"}},
            ],
        }
        with pytest.raises(ValueError, match="both map to column 'abc'"):
            build_field_mapping(metadata, COLUMN_NAMING_ID)

    def test_system_field_shadow_raises(self):
        metadata = {
            "id": "T1",
            "columns": [{"name": "ID", "label": "Mine", "dataType": {"type": "string"}}],
        }
        with pytest.raises(ValueError, match="reserved system field"):
            build_field_mapping(metadata, COLUMN_NAMING_ID)

    def test_legacy_mapping_unchanged(self, mock_table_metadata):
        assert build_field_mapping(mock_table_metadata)["field1"] == "field_one__field1"


class TestBuildColumnMetadataRecords:
    EXTRACTED_AT = "2026-11-27T00:00:00Z"

    def _records(self, metadata, naming=COLUMN_NAMING_ID):
        return build_column_metadata_records(metadata, naming, self.EXTRACTED_AT)

    def test_includes_system_and_custom_columns(self, mock_table_metadata):
        ids = [r["column_id"] for r in self._records(mock_table_metadata)]
        assert ids == ["id", "_createdAt", "_updatedAt", "_sequenceNumber", "field1", "field2", "link1"]

    def test_custom_column_row(self, mock_table_metadata):
        row = next(r for r in self._records(mock_table_metadata) if r["column_id"] == "field1")
        assert row["table_id"] == "T123"
        assert row["table_label"] == "Test Table"
        assert row["stream_name"] == "test_table__t123"
        assert row["column_label"] == "Field One"
        assert row["column_name"] == "field1"
        assert row["data_type"] == "string"
        assert row["is_system_field"] is False
        assert row["is_excluded"] is False
        assert row["extracted_at"] == self.EXTRACTED_AT

    def test_system_field_rows(self, mock_table_metadata):
        row = next(r for r in self._records(mock_table_metadata) if r["column_id"] == "_sequenceNumber")
        assert row["column_name"] == "_sequenceNumber"
        assert row["is_system_field"] is True
        assert row["data_type"] == "integer"

    def test_tablelink_is_flagged_excluded(self, mock_table_metadata):
        row = next(r for r in self._records(mock_table_metadata) if r["column_id"] == "link1")
        assert row["is_excluded"] is True

    def test_column_name_follows_naming_mode(self, mock_table_metadata):
        legacy = self._records(mock_table_metadata, "label_and_id")
        row = next(r for r in legacy if r["column_id"] == "field1")
        assert row["column_name"] == "field_one__field1"

    def test_system_fields_in_metadata_are_not_duplicated(self):
        metadata = {
            "id": "T1",
            "label": "T",
            "columns": [
                {"name": "id", "label": "ID", "dataType": {"type": "string"}},
                {"name": "x", "label": "X", "dataType": {"type": "string"}},
            ],
        }
        ids = [r["column_id"] for r in self._records(metadata)]
        assert ids.count("id") == 1

    def test_label_rename_keeps_column_name_and_updates_label(self, mock_table_metadata):
        renamed = {**mock_table_metadata, "columns": [dict(c) for c in mock_table_metadata["columns"]]}
        renamed["columns"][0]["label"] = "Renamed Field"
        before = next(r for r in self._records(mock_table_metadata) if r["column_id"] == "field1")
        after = next(r for r in self._records(renamed) if r["column_id"] == "field1")
        assert before["column_name"] == after["column_name"]
        assert before["column_label"] == "Field One"
        assert after["column_label"] == "Renamed Field"


# --- build_allowed_fields ---


class TestBuildAllowedFields:
    def test_excludes_tablelink(self, mock_table_metadata):
        fields = build_allowed_fields(mock_table_metadata)
        assert "link1" not in fields

    def test_includes_non_tablelink(self, mock_table_metadata):
        fields = build_allowed_fields(mock_table_metadata)
        assert "field1" in fields
        assert "field2" in fields

    def test_always_includes_system_fields(self, mock_table_metadata):
        fields = build_allowed_fields(mock_table_metadata)
        for sys_field in ["id", "_createdAt", "_updatedAt", "_sequenceNumber"]:
            assert sys_field in fields

    def test_no_duplicate_system_fields(self):
        """System fields in columns list shouldn't be duplicated."""
        metadata = {
            "columns": [
                {"name": "id", "label": "ID", "dataType": {"type": "string"}},
                {"name": "custom", "label": "Custom", "dataType": {"type": "string"}},
            ]
        }
        fields = build_allowed_fields(metadata)
        assert fields.count("id") == 1


# --- transform_record ---


class TestTransformRecord:
    def test_maps_custom_fields(self):
        record = {"id": "1", "field1": "val1", "_sequenceNumber": 10}
        mapping = {"field1": "customer_name__field1"}
        result = transform_record(record, mapping)
        assert result["customer_name__field1"] == "val1"
        assert result["id"] == "1"
        assert result["_sequenceNumber"] == 10

    def test_passes_through_unmapped_fields(self):
        record = {"id": "1", "unknown_field": "val"}
        result = transform_record(record, {})
        assert result["unknown_field"] == "val"

    def test_empty_record(self):
        assert transform_record({}, {"a": "b"}) == {}

    def test_serializes_dict_to_json_string(self):
        """Color and other dict values should be serialized to JSON strings."""
        record = {
            "id": "1",
            "color_field": {"r": 0, "g": 0, "b": 0, "a": 1},
        }
        result = transform_record(record, {"color_field": "color__color_field"})
        assert result["color__color_field"] == '{"r": 0, "g": 0, "b": 0, "a": 1}'
        assert isinstance(result["color__color_field"], str)

    def test_serializes_list_to_json_string(self):
        """List values should be serialized to JSON strings."""
        record = {"id": "1", "tags": ["a", "b", "c"]}
        result = transform_record(record, {"tags": "tags__tags"})
        assert result["tags__tags"] == '["a", "b", "c"]'
        assert isinstance(result["tags__tags"], str)

    def test_primitive_values_unchanged(self):
        """String, int, float, bool, None values should pass through unchanged."""
        record = {
            "id": "1",
            "str_field": "hello",
            "int_field": 42,
            "float_field": 3.14,
            "bool_field": True,
            "null_field": None,
        }
        mapping = {
            "str_field": "str__str_field",
            "int_field": "int__int_field",
            "float_field": "float__float_field",
            "bool_field": "bool__bool_field",
            "null_field": "null__null_field",
        }
        result = transform_record(record, mapping)
        assert result["str__str_field"] == "hello"
        assert result["int__int_field"] == 42
        assert result["float__float_field"] == 3.14
        assert result["bool__bool_field"] is True
        assert result["null__null_field"] is None


# --- adjust_cursor_for_overlap ---


class TestAdjustCursorForOverlap:
    def test_subtracts_60_seconds(self):
        result = adjust_cursor_for_overlap("2026-01-01T00:01:00Z")
        assert result == "2026-01-01T00:00:00Z"

    def test_handles_none(self):
        assert adjust_cursor_for_overlap(None) is None

    def test_handles_empty_string(self):
        assert adjust_cursor_for_overlap("") is None

    def test_preserves_z_suffix(self):
        result = adjust_cursor_for_overlap("2026-06-15T12:30:00Z")
        assert result.endswith("Z")

    def test_crosses_midnight(self):
        result = adjust_cursor_for_overlap("2026-01-02T00:00:30Z")
        assert result == "2026-01-01T23:59:30Z"
