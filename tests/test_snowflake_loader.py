"""Unit tests for SnowflakeLoader configuration, validation, and connection setup."""

import os
import sys
from types import ModuleType
from unittest.mock import MagicMock

import pytest

from src.member1_data_eng.warehouse import snowflake_loader as snowflake_loader_module
from src.member1_data_eng.warehouse.snowflake_loader import SnowflakeLoader

SNOWFLAKE_ENV_KEYS = (
    "SNOWFLAKE_ACCOUNT",
    "SNOWFLAKE_USER",
    "SNOWFLAKE_PASSWORD",
    "SNOWFLAKE_ROLE",
    "SNOWFLAKE_WAREHOUSE",
    "SNOWFLAKE_DATABASE",
    "SNOWFLAKE_SCHEMA",
)


@pytest.fixture(autouse=True)
def isolated_snowflake_env(tmp_path, monkeypatch):
    """Isolate tests from host environment variables and the repository .env file."""
    for key in SNOWFLAKE_ENV_KEYS:
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr(snowflake_loader_module, "get_project_root", lambda: tmp_path)
    return tmp_path


def test_loads_env_variables_from_project_root_dotenv(isolated_snowflake_env):
    """Verify SnowflakeLoader loads variables from the root .env file."""
    env_file = isolated_snowflake_env / ".env"
    env_file.write_text(
        (
            "SNOWFLAKE_ACCOUNT=test_org-test_acct\n"
            "SNOWFLAKE_USER=test_user\n"
            "SNOWFLAKE_PASSWORD=dummy_password_value\n"
            "SNOWFLAKE_ROLE=ANALYST_ROLE\n"
            "SNOWFLAKE_WAREHOUSE=CUSTOM_WH\n"
            "SNOWFLAKE_DATABASE=CUSTOM_DB\n"
            "SNOWFLAKE_SCHEMA=CUSTOM_SCHEMA\n"
        ),
        encoding="utf-8",
    )

    loader = SnowflakeLoader(config={})

    assert loader.account == "test_org-test_acct"
    assert loader.user == "test_user"
    assert loader.role == "ANALYST_ROLE"
    assert loader.warehouse == "CUSTOM_WH"
    assert loader.database == "CUSTOM_DB"
    assert loader.schema == "CUSTOM_SCHEMA"
    assert os.getenv("SNOWFLAKE_PASSWORD") == "dummy_password_value"


def test_preserves_default_warehouse_database_and_schema(monkeypatch):
    """Verify default warehouse, database, and schema are preserved when unset."""
    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "test_org-test_acct")
    monkeypatch.setenv("SNOWFLAKE_USER", "test_user")

    loader = SnowflakeLoader(config={})

    assert loader.warehouse == "COMPUTE_WH"
    assert loader.database == "GEOPULSE_DB"
    assert loader.schema == "RAW_STAGE"
    assert loader.role is None


def test_get_connection_passes_expected_arguments_including_role(monkeypatch):
    """Verify get_connection passes all expected arguments to snowflake.connector.connect."""
    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "test_org-test_acct")
    monkeypatch.setenv("SNOWFLAKE_USER", "test_user")
    monkeypatch.setenv("SNOWFLAKE_PASSWORD", "dummy_password_value")
    monkeypatch.setenv("SNOWFLAKE_ROLE", "TRANSFORMER_ROLE")

    mock_conn = MagicMock(name="SnowflakeConnection")
    mock_connect = MagicMock(return_value=mock_conn)

    fake_connector = ModuleType("snowflake.connector")
    fake_connector.connect = mock_connect  # type: ignore[attr-defined]
    fake_snowflake = ModuleType("snowflake")
    fake_snowflake.connector = fake_connector  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "snowflake", fake_snowflake)
    monkeypatch.setitem(sys.modules, "snowflake.connector", fake_connector)

    loader = SnowflakeLoader(config={})
    conn = loader.get_connection()

    assert conn is mock_conn
    mock_connect.assert_called_once_with(
        account="test_org-test_acct",
        user="test_user",
        password="dummy_password_value",
        role="TRANSFORMER_ROLE",
        warehouse="COMPUTE_WH",
        database="GEOPULSE_DB",
        schema="RAW_STAGE",
    )


@pytest.mark.parametrize(
    "missing_var",
    ["SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD"],
)
def test_missing_required_credentials_raises_without_exposing_secrets(
    monkeypatch, capsys, missing_var
):
    """Verify missing required credentials raise ValueError without leaking secrets."""
    secret_password = "SUPER_SECRET_DO_NOT_LOG"
    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "test_org-test_acct")
    monkeypatch.setenv("SNOWFLAKE_USER", "test_user")
    monkeypatch.setenv("SNOWFLAKE_PASSWORD", secret_password)
    monkeypatch.delenv(missing_var, raising=False)

    mock_connect = MagicMock()
    fake_connector = ModuleType("snowflake.connector")
    fake_connector.connect = mock_connect  # type: ignore[attr-defined]
    fake_snowflake = ModuleType("snowflake")
    fake_snowflake.connector = fake_connector  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "snowflake", fake_snowflake)
    monkeypatch.setitem(sys.modules, "snowflake.connector", fake_connector)

    loader = SnowflakeLoader(config={})
    with pytest.raises(ValueError) as exc_info:
        loader.get_connection()

    err_msg = str(exc_info.value)
    captured = capsys.readouterr()
    assert missing_var in err_msg
    assert secret_password not in err_msg
    assert secret_password not in captured.err
    assert secret_password not in captured.out
    mock_connect.assert_not_called()


def test_missing_connector_dependency_raises_import_error(monkeypatch):
    """Verify missing snowflake-connector-python raises ImportError instead of returning None."""
    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "test_org-test_acct")
    monkeypatch.setenv("SNOWFLAKE_USER", "test_user")
    monkeypatch.setenv("SNOWFLAKE_PASSWORD", "dummy_password_value")
    monkeypatch.setitem(sys.modules, "snowflake.connector", None)

    loader = SnowflakeLoader(config={})
    with pytest.raises(ImportError, match="snowflake-connector-python"):
        loader.get_connection()
