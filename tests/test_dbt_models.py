"""Tests validating the GeoPulse dbt transformation project, models, sources, and tests."""

import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest
import yaml

from src.common.config_loader import get_project_root
from src.member1_data_eng.warehouse.snowflake_loader import SnowflakeLoader

DBT_DIR = get_project_root() / "src" / "member2_analytics_viz" / "dbt_transforms"


def test_dbt_project_and_profile_template_valid_yaml():
    project_cfg = yaml.safe_load((DBT_DIR / "dbt_project.yml").read_text(encoding="utf-8"))
    assert project_cfg["name"] == "geopulse_analytics"
    assert project_cfg["profile"] == "geopulse_snowflake"

    profile_text = (DBT_DIR / "profiles.yml.template").read_text(encoding="utf-8")
    assert "env_var('SNOWFLAKE_ACCOUNT')" in profile_text
    assert "env_var('SNOWFLAKE_USER')" in profile_text
    assert "env_var('SNOWFLAKE_PASSWORD')" in profile_text


def test_dbt_sources_match_snowflake_loader_tables():
    sources_cfg = yaml.safe_load(
        (DBT_DIR / "models" / "staging" / "sources.yml").read_text(encoding="utf-8")
    )
    source_tables = {
        tbl["name"] for src in sources_cfg["sources"] for tbl in src["tables"]
    }
    loader_tables = {spec.table_name for spec in SnowflakeLoader(load_env_file=False).get_default_table_specs()}
    assert source_tables.issubset(loader_tables)
    assert {"RAW_GPS_TELEMETRY", "DIM_RETAIL_STORES", "FCT_STORE_VISITS"}.issubset(source_tables)


def test_expected_dbt_models_and_singular_tests_exist():
    expected_sql = [
        DBT_DIR / "models" / "staging" / "stg_gps_telemetry.sql",
        DBT_DIR / "models" / "staging" / "stg_retail_stores.sql",
        DBT_DIR / "models" / "staging" / "stg_store_visits.sql",
        DBT_DIR / "models" / "staging" / "stg_cannibalization_pairs.sql",
        DBT_DIR / "models" / "intermediate" / "int_store_visit_enriched.sql",
        DBT_DIR / "models" / "marts" / "fct_store_performance.sql",
        DBT_DIR / "models" / "marts" / "fct_hourly_footfall.sql",
        DBT_DIR / "models" / "marts" / "fct_device_mobility.sql",
        DBT_DIR / "models" / "marts" / "fct_store_cannibalization.sql",
        DBT_DIR / "tests" / "assert_non_negative_dwell_duration.sql",
        DBT_DIR / "tests" / "assert_store_performance_parity.sql",
    ]
    for path in expected_sql:
        assert path.exists(), f"Missing dbt SQL file: {path}"
        assert path.read_text(encoding="utf-8").strip() != ""


def test_dbt_parse_succeeds_when_dbt_installed(tmp_path: Path):
    dbt_bin = Path(sys.executable).parent / "dbt"
    if not dbt_bin.exists():
        pytest.skip("dbt CLI not installed in active Python environment")

    profiles_dir = tmp_path / "profiles"
    profiles_dir.mkdir()
    shutil.copy(DBT_DIR / "profiles.yml.template", profiles_dir / "profiles.yml")

    env = os.environ.copy()
    env.update(
        {
            "DBT_PROFILES_DIR": str(profiles_dir),
            "SNOWFLAKE_ACCOUNT": "parse_only_account",
            "SNOWFLAKE_USER": "parse_only_user",
            "SNOWFLAKE_PASSWORD": "parse_only_password",
        }
    )

    result = subprocess.run(
        [str(dbt_bin), "parse", "--no-version-check"],
        cwd=str(DBT_DIR),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"dbt parse failed:\n{result.stdout}\n{result.stderr}"
