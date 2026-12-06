"""Unit and integration tests for the GeoPulse SnowflakeLoader."""

import json
from pathlib import Path
import pytest

from src.member1_data_eng.warehouse.snowflake_loader import (
    SnowflakeConfigurationError,
    SnowflakeLoader,
    validate_sql_identifier,
)


def _clear_snowflake_env(monkeypatch):
    for key in [
        "SNOWFLAKE_ACCOUNT",
        "SNOWFLAKE_USER",
        "SNOWFLAKE_PASSWORD",
        "SNOWFLAKE_ROLE",
        "SNOWFLAKE_WAREHOUSE",
        "SNOWFLAKE_DATABASE",
        "SNOWFLAKE_SCHEMA",
    ]:
        monkeypatch.delenv(key, raising=False)


def test_validate_sql_identifier():
    assert validate_sql_identifier("geopulse_db") == "GEOPULSE_DB"
    assert validate_sql_identifier("RAW_STAGE") == "RAW_STAGE"
    with pytest.raises(SnowflakeConfigurationError):
        validate_sql_identifier("bad; DROP TABLE users;--")
    with pytest.raises(SnowflakeConfigurationError):
        validate_sql_identifier("123invalid")


def test_validate_credentials_rejects_missing_or_placeholders(monkeypatch):
    _clear_snowflake_env(monkeypatch)
    loader = SnowflakeLoader(load_env_file=False)
    with pytest.raises(SnowflakeConfigurationError, match="SNOWFLAKE_ACCOUNT"):
        loader.validate_credentials()

    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "your_org-your_account")
    monkeypatch.setenv("SNOWFLAKE_USER", "your_username")
    monkeypatch.setenv("SNOWFLAKE_PASSWORD", "your_password")
    loader2 = SnowflakeLoader(load_env_file=False)
    with pytest.raises(SnowflakeConfigurationError, match="SNOWFLAKE_PASSWORD"):
        loader2.validate_credentials()


def test_validate_credentials_accepts_env_vars(monkeypatch):
    _clear_snowflake_env(monkeypatch)
    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "xy12345.ap-south-1.aws")
    monkeypatch.setenv("SNOWFLAKE_USER", "GEOPULSE_USER")
    monkeypatch.setenv("SNOWFLAKE_PASSWORD", "test-secret-value")
    loader = SnowflakeLoader(load_env_file=False)
    loader.validate_credentials()
    assert loader.account == "xy12345.ap-south-1.aws"
    assert loader.user == "GEOPULSE_USER"


def test_dry_run_validates_actual_pipeline_outputs(monkeypatch):
    _clear_snowflake_env(monkeypatch)
    loader = SnowflakeLoader(load_env_file=False)
    report = loader.load_pipeline_outputs(dry_run=True)

    assert report.mode == "DRY_RUN"
    assert report.status == "SUCCESS"
    assert len(report.tables) == 7

    counts = {t.table_name: t.source_rows for t in report.tables}
    assert counts["RAW_GPS_TELEMETRY"] == 300
    assert counts["DIM_RETAIL_STORES"] == 5
    assert counts["FCT_STORE_VISITS"] == 9
    assert counts["FCT_STORE_VISIT_ANALYTICS"] == 5
    assert counts["FCT_HOURLY_VISIT_ANALYTICS"] == 5
    assert counts["FCT_DEVICE_MOBILITY_ANALYTICS"] == 5
    assert counts["FCT_CANNIBALIZATION_ANALYSIS"] == 10

    for table in report.tables:
        assert table.status == "DRY_RUN"
        assert any(stmt.startswith("CREATE TABLE IF NOT EXISTS") for stmt in table.sql_executed)
        assert any("COPY INTO" in stmt and "FORCE = TRUE" in stmt for stmt in table.sql_executed)
        assert any(stmt.startswith("DELETE FROM") for stmt in table.sql_executed)


def test_live_load_with_mocked_snowflake_connection(monkeypatch):
    _clear_snowflake_env(monkeypatch)
    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "xy12345.ap-south-1.aws")
    monkeypatch.setenv("SNOWFLAKE_USER", "GEOPULSE_USER")
    monkeypatch.setenv("SNOWFLAKE_PASSWORD", "test-secret-value")

    executed_sql = []
    expected_counts = {
        "RAW_GPS_TELEMETRY": 300,
        "DIM_RETAIL_STORES": 5,
        "FCT_STORE_VISITS": 9,
        "FCT_STORE_VISIT_ANALYTICS": 5,
        "FCT_HOURLY_VISIT_ANALYTICS": 5,
        "FCT_DEVICE_MOBILITY_ANALYTICS": 5,
        "FCT_CANNIBALIZATION_ANALYSIS": 10,
    }

    class FakeCursor:
        def __init__(self):
            self._last_count = 0

        def execute(self, sql):
            executed_sql.append(sql)
            if sql.startswith("SELECT COUNT(*) FROM"):
                table = sql.split(".")[-1]
                self._last_count = expected_counts[table]

        def fetchone(self):
            return (self._last_count,)

        def close(self):
            pass

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            pass

    loader = SnowflakeLoader(load_env_file=False)
    report = loader.load_pipeline_outputs(dry_run=False, conn=FakeConnection())

    assert report.mode == "LIVE"
    assert report.status == "SUCCESS"
    assert all(t.status == "LOADED" and t.loaded_rows == t.source_rows for t in report.tables)
    assert any("PUT file://" in sql and "@GEOPULSE_DB.RAW_STAGE.GEOPULSE_INTERNAL_STAGE" in sql for sql in executed_sql)
    assert any("COPY INTO GEOPULSE_DB.RAW_STAGE.RAW_GPS_TELEMETRY" in sql for sql in executed_sql)


def test_stage_and_copy_parquet_executes_copy(monkeypatch, tmp_path: Path):
    _clear_snowflake_env(monkeypatch)
    pq_file = tmp_path / "part-000.parquet"
    pq_file.write_bytes(b"PAR1")

    executed_sql = []

    class FakeCursor:
        def execute(self, sql):
            executed_sql.append(sql)

        def fetchone(self):
            return (1,)

        def close(self):
            pass

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            pass

    loader = SnowflakeLoader(load_env_file=False)
    ok = loader.stage_and_copy_parquet(
        str(tmp_path), "RAW_GPS_TELEMETRY", conn=FakeConnection()
    )
    assert ok is True
    assert any("FILE_FORMAT = (TYPE = PARQUET)" in s for s in executed_sql)


def test_create_table_ddl_rejects_unsafe_column_definitions(monkeypatch):
    _clear_snowflake_env(monkeypatch)
    loader = SnowflakeLoader(load_env_file=False)
    from src.member1_data_eng.warehouse.snowflake_loader import TableLoadSpec

    unsafe = TableLoadSpec(
        table_name="SAFE_TABLE",
        relative_source_path="unused.csv",
        file_format="csv",
        ddl_columns=[("VALUE", "VARCHAR(10)); DROP TABLE USERS;--")],
    )
    with pytest.raises(SnowflakeConfigurationError, match="Invalid Snowflake type"):
        loader.build_create_table_ddl(unsafe)


def test_csv_header_validation_rejects_mismatched_schema(monkeypatch, tmp_path: Path):
    _clear_snowflake_env(monkeypatch)
    loader = SnowflakeLoader(load_env_file=False)
    csv_file = tmp_path / "wrong.csv"
    csv_file.write_text("device_id,ping_id\\nD1,P1\\n", encoding="utf-8")

    from src.member1_data_eng.warehouse.snowflake_loader import SnowflakeLoadError

    with pytest.raises(SnowflakeLoadError, match="CSV header mismatch"):
        loader._count_csv_rows(csv_file, expected_columns=["ping_id", "device_id"])


def test_csv_copy_rolls_back_when_copy_fails(monkeypatch, tmp_path: Path):
    _clear_snowflake_env(monkeypatch)
    csv_file = tmp_path / "sample.csv"
    csv_file.write_text("ping_id\\nP1\\n", encoding="utf-8")
    executed_sql = []

    class FailingCursor:
        def execute(self, sql):
            executed_sql.append(sql)
            if sql.startswith("COPY INTO"):
                raise RuntimeError("simulated COPY failure")

        def close(self):
            pass

    class FakeConnection:
        def cursor(self):
            return FailingCursor()

        def close(self):
            pass

    loader = SnowflakeLoader(load_env_file=False)
    with pytest.raises(RuntimeError, match="simulated COPY failure"):
        loader.stage_and_copy_csv(
            str(csv_file), "RAW_GPS_TELEMETRY", conn=FakeConnection()
        )

    assert "BEGIN" in executed_sql
    assert any(sql.startswith("DELETE FROM") for sql in executed_sql)
    assert "ROLLBACK" in executed_sql
    assert "COMMIT" not in executed_sql
