# Copyright (c) 2026 Airbyte, Inc., all rights reserved.

"""Unit tests for SourceTulip."""

import json

import pytest
import requests
import requests_mock
from source_tulip.source import SourceTulip
from source_tulip.streams import TulipColumnMetadataStream, TulipTableStream


@pytest.fixture
def source():
    return SourceTulip()


class TestCheckConnection:
    def test_success(self, source, mock_config):
        with requests_mock.Mocker() as m:
            m.get(
                "https://test.tulip.co/api/v3/w/W456/tables",
                json=[{"id": "T1", "label": "Table 1"}],
            )
            ok, err = source.check_connection(None, mock_config)
            assert ok is True
            assert err is None

    def test_success_without_workspace(self, source, mock_config_minimal):
        with requests_mock.Mocker() as m:
            m.get(
                "https://test.tulip.co/api/v3/tables",
                json=[{"id": "T1", "label": "Table 1"}],
            )
            ok, err = source.check_connection(None, mock_config_minimal)
            assert ok is True
            assert err is None

    def test_invalid_creds(self, source, mock_config):
        with requests_mock.Mocker() as m:
            m.get(
                "https://test.tulip.co/api/v3/w/W456/tables",
                status_code=401,
                json={"error": "Unauthorized"},
            )
            ok, err = source.check_connection(None, mock_config)
            assert ok is False
            assert "401" in err

    def test_missing_subdomain(self, source):
        config = {"api_key": "k", "api_secret": "s"}
        ok, err = source.check_connection(None, config)
        assert ok is False
        assert "subdomain" in err

    def test_missing_api_key(self, source):
        config = {"subdomain": "test", "api_secret": "s"}
        ok, err = source.check_connection(None, config)
        assert ok is False
        assert "api_key" in err

    def test_missing_api_secret(self, source):
        config = {"subdomain": "test", "api_key": "k"}
        ok, err = source.check_connection(None, config)
        assert ok is False
        assert "api_secret" in err

    def test_connection_error(self, source, mock_config):
        with requests_mock.Mocker() as m:
            m.get(
                "https://test.tulip.co/api/v3/w/W456/tables",
                exc=requests.exceptions.ConnectionError("refused"),
            )
            ok, err = source.check_connection(None, mock_config)
            assert ok is False
            assert "connect" in err.lower() or "Connect" in err


class TestStreams:
    def test_returns_multiple_streams(self, source, mock_config, mock_tables_list):
        with requests_mock.Mocker() as m:
            m.get(
                "https://test.tulip.co/api/v3/w/W456/tables",
                json=mock_tables_list,
            )
            streams = source.streams(mock_config)
            # Two tables plus the column metadata stream
            assert len(streams) == 3

    def test_stream_names_match_tables(self, source, mock_config, mock_tables_list):
        with requests_mock.Mocker() as m:
            m.get(
                "https://test.tulip.co/api/v3/w/W456/tables",
                json=mock_tables_list,
            )
            streams = source.streams(mock_config)
            names = [s.name for s in streams if isinstance(s, TulipTableStream)]
            # Each name should be generate_column_name(table_id, table_label)
            assert names == ["inventory__tbl_abc123", "quality_checks__tbl_def456"]

    def test_streams_without_workspace(self, source, mock_config_minimal, mock_tables_list):
        with requests_mock.Mocker() as m:
            m.get(
                "https://test.tulip.co/api/v3/tables",
                json=mock_tables_list,
            )
            streams = source.streams(mock_config_minimal)
            assert len(streams) == 3

    def test_empty_tables(self, source, mock_config):
        with requests_mock.Mocker() as m:
            m.get(
                "https://test.tulip.co/api/v3/w/W456/tables",
                json=[],
            )
            streams = source.streams(mock_config)
            assert streams == []

    def test_empty_tables_has_no_metadata_stream(self, source, mock_config):
        with requests_mock.Mocker() as m:
            m.get("https://test.tulip.co/api/v3/w/W456/tables", json=[])
            streams = source.streams(mock_config)
            assert not any(isinstance(s, TulipColumnMetadataStream) for s in streams)

    def test_includes_column_metadata_stream(self, source, mock_config, mock_tables_list):
        with requests_mock.Mocker() as m:
            m.get("https://test.tulip.co/api/v3/w/W456/tables", json=mock_tables_list)
            streams = source.streams(mock_config)
            metadata = [s for s in streams if isinstance(s, TulipColumnMetadataStream)]
            assert len(metadata) == 1
            assert metadata[0].name == "tulip_column_metadata"

    def test_column_naming_defaults_to_legacy(self, source, mock_config, mock_tables_list):
        """A config saved before the option existed must keep label__id columns."""
        assert "column_naming" not in mock_config
        with requests_mock.Mocker() as m:
            m.get("https://test.tulip.co/api/v3/w/W456/tables", json=mock_tables_list)
            table_streams = [s for s in source.streams(mock_config) if isinstance(s, TulipTableStream)]
            assert all(s.column_naming == "label_and_id" for s in table_streams)
            assert "sku__sku" in table_streams[0].get_json_schema()["properties"]

    def test_column_naming_id_reaches_streams(self, source, mock_config, mock_tables_list):
        mock_config["column_naming"] = "id"
        with requests_mock.Mocker() as m:
            m.get("https://test.tulip.co/api/v3/w/W456/tables", json=mock_tables_list)
            streams = source.streams(mock_config)
            table_streams = [s for s in streams if isinstance(s, TulipTableStream)]
            assert all(s.column_naming == "id" for s in table_streams)
            assert "sku" in table_streams[0].get_json_schema()["properties"]
            metadata = next(s for s in streams if isinstance(s, TulipColumnMetadataStream))
            sku_row = next(r for r in metadata.read_records(None) if r["column_id"] == "sku")
            assert sku_row["column_name"] == "sku"

    def test_invalid_column_naming_raises(self, source, mock_config, mock_tables_list):
        mock_config["column_naming"] = "label"
        with requests_mock.Mocker() as m:
            m.get("https://test.tulip.co/api/v3/w/W456/tables", json=mock_tables_list)
            with pytest.raises(ValueError, match="column_naming"):
                source.streams(mock_config)
