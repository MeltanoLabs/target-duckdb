"""Tests for DuckDB connection settings."""

import target_duckdb


def test_duckdb_connect_accepts_apostrophe_in_setting_value(tmp_path):
    spill_directory = str(tmp_path / "O'Brien")
    config = {
        "path": ":memory:",
        "default_target_schema": "main",
        "settings": {"temp_directory": spill_directory, "threads": 2},
    }

    with target_duckdb.duckdb_connect(config) as connection:
        assert connection.execute(
            "SELECT current_setting('temp_directory'), current_setting('threads')"
        ).fetchone() == (spill_directory, 2)
