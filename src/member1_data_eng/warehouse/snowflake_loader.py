"""Snowflake Data Warehouse Loader for GeoPulse.

Automates the staging, DDL initialization, and ingestion of processed spatial
mobility Parquet, CSV, and GeoJSON pipeline outputs into Snowflake RAW_STAGE
tables via internal stages and COPY INTO.

All credentials are read strictly from environment variables (never hardcoded).
"""

import argparse
import csv
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import tempfile
from typing import Any, Dict, List, Optional, Tuple

from dotenv import load_dotenv

from src.common.config_loader import get_project_root, load_yaml_config
from src.common.logger import get_logger

logger = get_logger(__name__)

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class SnowflakeConfigurationError(ValueError):
    """Raised when required Snowflake environment variables are missing or invalid."""


class SnowflakeLoadError(RuntimeError):
    """Raised when Snowflake staging, COPY INTO, or verification fails."""


def validate_sql_identifier(name: str, label: str = "identifier") -> str:
    """Validate Snowflake SQL identifier against safe alphanumeric/underscore rules."""
    if not name or not _IDENTIFIER_RE.match(name):
        raise SnowflakeConfigurationError(
            f"Invalid Snowflake {label} '{name}'. Must match ^[A-Za-z_][A-Za-z0-9_]*$."
        )
    return name.upper()


@dataclass(frozen=True)
class TableLoadSpec:
    """Mapping between a pipeline output file and a target Snowflake table."""

    table_name: str
    relative_source_path: str
    file_format: str  # "parquet" | "csv" | "geojson_stores"
    ddl_columns: List[Tuple[str, str]]


@dataclass
class TableLoadResult:
    """Verification outcome for a single Snowflake table load."""

    table_name: str
    source_path: str
    source_rows: int
    loaded_rows: Optional[int]
    status: str  # "LOADED" | "DRY_RUN" | "FAILED"
    sql_executed: List[str] = field(default_factory=list)
    error_message: Optional[str] = None


@dataclass
class SnowflakeLoadReport:
    """Structured execution report for Snowflake ingestion."""

    executed_at_utc: str
    database: str
    warehouse: str
    raw_schema: str
    mode: str  # "LIVE" | "DRY_RUN"
    status: str  # "SUCCESS" | "FAILED"
    tables: List[TableLoadResult] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


class SnowflakeLoader:
    """Manages Snowflake configuration, staging, DDL creation, and verified COPY INTO loads."""

    STAGE_NAME = "GEOPULSE_INTERNAL_STAGE"

    def __init__(
        self,
        config: Optional[Dict[str, Any]] = None,
        base_dir: Optional[Path] = None,
        load_env_file: bool = True,
    ):
        if load_env_file:
            load_dotenv(override=False)

        self.root = Path(base_dir) if base_dir else get_project_root()
        self.config = config or load_yaml_config()
        sf_cfg = self.config.get("snowflake", {})
        schemas_cfg = sf_cfg.get("schemas", {})
        tables_cfg = sf_cfg.get("tables", {})

        self.account = os.getenv("SNOWFLAKE_ACCOUNT")
        self.user = os.getenv("SNOWFLAKE_USER")
        self.password = os.getenv("SNOWFLAKE_PASSWORD")
        self.role = os.getenv("SNOWFLAKE_ROLE", "SYSADMIN")
        self.warehouse = validate_sql_identifier(
            os.getenv("SNOWFLAKE_WAREHOUSE") or sf_cfg.get("warehouse", "COMPUTE_WH"),
            "warehouse",
        )
        self.database = validate_sql_identifier(
            os.getenv("SNOWFLAKE_DATABASE") or sf_cfg.get("database", "GEOPULSE_DB"),
            "database",
        )
        self.schema = validate_sql_identifier(
            os.getenv("SNOWFLAKE_SCHEMA") or schemas_cfg.get("raw", "RAW_STAGE"),
            "schema",
        )
        self.staging_schema = validate_sql_identifier(
            schemas_cfg.get("staging", "STAGING"), "staging schema"
        )
        self.analytics_schema = validate_sql_identifier(
            schemas_cfg.get("marts", "ANALYTICS"), "analytics schema"
        )

        self.raw_pings_table = validate_sql_identifier(
            tables_cfg.get("raw_pings", "RAW_GPS_TELEMETRY"), "raw_pings table"
        )
        self.store_metadata_table = validate_sql_identifier(
            tables_cfg.get("store_metadata", "DIM_RETAIL_STORES"), "store_metadata table"
        )
        self.store_visits_table = validate_sql_identifier(
            tables_cfg.get("store_visits", "FCT_STORE_VISITS"), "store_visits table"
        )

    def validate_credentials(self) -> None:
        """Ensure required Snowflake credentials are present in environment variables."""
        missing = []
        if not self.account or self.account.startswith("your_"):
            missing.append("SNOWFLAKE_ACCOUNT")
        if not self.user or self.user.startswith("your_"):
            missing.append("SNOWFLAKE_USER")
        if not self.password or self.password in {"your_password", "YourSecurePasswordHere"}:
            missing.append("SNOWFLAKE_PASSWORD")

        if missing:
            raise SnowflakeConfigurationError(
                "Missing or placeholder Snowflake environment variables: "
                + ", ".join(missing)
                + ". Configure them via environment variables or .env (see config/snowflake.template.env)."
            )

    def get_connection(self) -> Any:
        """Establish an authenticated Snowflake connection using environment variables."""
        self.validate_credentials()
        try:
            import snowflake.connector
        except ImportError as exc:
            raise SnowflakeLoadError(
                "snowflake-connector-python is not installed. "
                "Install warehouse dependencies with: pip install -r requirements-snowflake.txt"
            ) from exc

        logger.info(
            f"Connecting to Snowflake account='{self.account}' database='{self.database}' "
            f"schema='{self.schema}' warehouse='{self.warehouse}'."
        )
        return snowflake.connector.connect(
            account=self.account,
            user=self.user,
            password=self.password,
            role=self.role,
            warehouse=self.warehouse,
            database=self.database,
            schema=self.schema,
        )

    def get_default_table_specs(self) -> List[TableLoadSpec]:
        """Return canonical table load definitions mapped to actual GeoPulse outputs."""
        return [
            TableLoadSpec(
                table_name=self.raw_pings_table,
                relative_source_path="data/processed/cleaned_gps_data.csv",
                file_format="csv",
                ddl_columns=[
                    ("PING_ID", "VARCHAR(64)"),
                    ("DEVICE_ID", "VARCHAR(32)"),
                    ("TIMESTAMP_UTC", "TIMESTAMP_TZ"),
                    ("LATITUDE", "DOUBLE"),
                    ("LONGITUDE", "DOUBLE"),
                    ("ALTITUDE_METERS", "DOUBLE"),
                    ("HORIZONTAL_ACCURACY_METERS", "DOUBLE"),
                    ("SPEED_MPS", "DOUBLE"),
                    ("HEADING_DEGREES", "DOUBLE"),
                    ("IS_SYNTHETIC", "BOOLEAN"),
                    ("PROFILE_TYPE", "VARCHAR(64)"),
                ],
            ),
            TableLoadSpec(
                table_name=self.store_metadata_table,
                relative_source_path="data/spatial/store_catchments_500m.geojson",
                file_format="geojson_stores",
                ddl_columns=[
                    ("STORE_ID", "VARCHAR(64)"),
                    ("STORE_NAME", "VARCHAR(255)"),
                    ("STORE_CATEGORY", "VARCHAR(128)"),
                    ("LATITUDE", "DOUBLE"),
                    ("LONGITUDE", "DOUBLE"),
                    ("BUFFER_RADIUS_METERS", "DOUBLE"),
                    ("BUFFER_CRS", "VARCHAR(32)"),
                    ("AREA_SQ_METERS", "DOUBLE"),
                    ("CATCHMENT_GEOJSON", "VARCHAR"),
                ],
            ),
            TableLoadSpec(
                table_name=self.store_visits_table,
                relative_source_path="data/processed/store_catchment_events.csv",
                file_format="csv",
                ddl_columns=[
                    ("EVENT_ID", "VARCHAR(128)"),
                    ("DEVICE_ID", "VARCHAR(32)"),
                    ("TRAJECTORY_ID", "VARCHAR(64)"),
                    ("STORE_ID", "VARCHAR(64)"),
                    ("STORE_NAME", "VARCHAR(255)"),
                    ("STORE_CATEGORY", "VARCHAR(128)"),
                    ("ENTRY_TIMESTAMP_UTC", "TIMESTAMP_TZ"),
                    ("EXIT_TIMESTAMP_UTC", "TIMESTAMP_TZ"),
                    ("DWELL_DURATION_SECONDS", "DOUBLE"),
                    ("DWELL_DURATION_MINUTES", "DOUBLE"),
                    ("PING_COUNT", "INTEGER"),
                    ("AVG_SPEED_MPS", "DOUBLE"),
                    ("MAX_SPEED_MPS", "DOUBLE"),
                    ("EVENT_TYPE", "VARCHAR(64)"),
                    ("IS_CONFIRMED_VISIT", "BOOLEAN"),
                    ("BUFFER_RADIUS_METERS", "DOUBLE"),
                ],
            ),
            TableLoadSpec(
                table_name="FCT_STORE_VISIT_ANALYTICS",
                relative_source_path="data/processed/analytics/store_visit_analytics.csv",
                file_format="csv",
                ddl_columns=[
                    ("STORE_ID", "VARCHAR(64)"),
                    ("STORE_NAME", "VARCHAR(255)"),
                    ("STORE_CATEGORY", "VARCHAR(128)"),
                    ("TOTAL_DETECTED_VISITS", "INTEGER"),
                    ("CONFIRMED_VISITS", "INTEGER"),
                    ("CATCHMENT_PRESENCE_EVENTS", "INTEGER"),
                    ("UNIQUE_DEVICES", "INTEGER"),
                    ("TOTAL_DWELL_MINUTES", "DOUBLE"),
                    ("AVG_DWELL_MINUTES", "DOUBLE"),
                    ("MIN_DWELL_MINUTES", "DOUBLE"),
                    ("MAX_DWELL_MINUTES", "DOUBLE"),
                ],
            ),
            TableLoadSpec(
                table_name="FCT_HOURLY_VISIT_ANALYTICS",
                relative_source_path="data/processed/analytics/hourly_visit_analytics.csv",
                file_format="csv",
                ddl_columns=[
                    ("HOUR_OF_DAY_UTC", "INTEGER"),
                    ("STORE_ID", "VARCHAR(64)"),
                    ("STORE_NAME", "VARCHAR(255)"),
                    ("STORE_CATEGORY", "VARCHAR(128)"),
                    ("VISIT_COUNT", "INTEGER"),
                    ("CONFIRMED_VISIT_COUNT", "INTEGER"),
                    ("UNIQUE_DEVICES", "INTEGER"),
                    ("AVG_DWELL_MINUTES", "DOUBLE"),
                    ("IS_PEAK_HOUR", "BOOLEAN"),
                ],
            ),
            TableLoadSpec(
                table_name="FCT_DEVICE_MOBILITY_ANALYTICS",
                relative_source_path="data/processed/analytics/device_mobility_analytics.csv",
                file_format="csv",
                ddl_columns=[
                    ("DEVICE_ID", "VARCHAR(32)"),
                    ("TOTAL_DETECTED_VISITS", "INTEGER"),
                    ("CONFIRMED_VISITS", "INTEGER"),
                    ("CATCHMENT_PRESENCE_EVENTS", "INTEGER"),
                    ("TOTAL_STORES_VISITED", "INTEGER"),
                    ("UNIQUE_STORES_VISITED", "INTEGER"),
                    ("TOTAL_DWELL_MINUTES", "DOUBLE"),
                    ("AVG_DWELL_MINUTES", "DOUBLE"),
                    ("MIN_DWELL_MINUTES", "DOUBLE"),
                    ("MAX_DWELL_MINUTES", "DOUBLE"),
                    ("FIRST_VISIT_UTC", "TIMESTAMP_TZ"),
                    ("LAST_VISIT_UTC", "TIMESTAMP_TZ"),
                ],
            ),
            TableLoadSpec(
                table_name="FCT_CANNIBALIZATION_ANALYSIS",
                relative_source_path="data/processed/analytics/cannibalization_analysis.csv",
                file_format="csv",
                ddl_columns=[
                    ("STORE_A", "VARCHAR(64)"),
                    ("STORE_B", "VARCHAR(64)"),
                    ("UNIQUE_VISITORS_A", "INTEGER"),
                    ("UNIQUE_VISITORS_B", "INTEGER"),
                    ("SHARED_VISITORS", "INTEGER"),
                    ("VISITOR_OVERLAP_PERCENTAGE", "DOUBLE"),
                    ("JACCARD_SIMILARITY", "DOUBLE"),
                    ("CATCHMENT_INTERSECTION_AREA", "DOUBLE"),
                    ("CATCHMENT_OVERLAP_PERCENTAGE", "DOUBLE"),
                    ("CANNIBALIZATION_RISK_CATEGORY", "VARCHAR(32)"),
                ],
            ),
        ]

    def build_setup_ddl(self) -> List[str]:
        """Generate idempotent DDL statements for warehouse schemas and internal stage."""
        return [
            f"CREATE DATABASE IF NOT EXISTS {self.database}",
            f"USE DATABASE {self.database}",
            f"CREATE SCHEMA IF NOT EXISTS {self.database}.{self.schema}",
            f"CREATE SCHEMA IF NOT EXISTS {self.database}.{self.staging_schema}",
            f"CREATE SCHEMA IF NOT EXISTS {self.database}.{self.analytics_schema}",
            f"USE SCHEMA {self.database}.{self.schema}",
            f"CREATE STAGE IF NOT EXISTS {self.database}.{self.schema}.{self.STAGE_NAME}",
        ]

    def build_create_table_ddl(self, spec: TableLoadSpec) -> str:
        """Generate CREATE TABLE DDL after validating every identifier and type."""
        table_id = validate_sql_identifier(spec.table_name, "table")
        validated_columns = []
        seen_columns = set()
        type_pattern = re.compile(
            r"^(?:VARCHAR(?:\([1-9][0-9]{0,3}\))?|DOUBLE|FLOAT|INTEGER|BOOLEAN|TIMESTAMP_TZ|DATE)$",
            re.IGNORECASE,
        )
        for column_name, column_type in spec.ddl_columns:
            column_id = validate_sql_identifier(column_name, "column")
            normalized_type = str(column_type).strip().upper()
            if not type_pattern.fullmatch(normalized_type):
                raise SnowflakeConfigurationError(
                    f"Invalid Snowflake type '{column_type}' for column '{column_name}'."
                )
            if column_id in seen_columns:
                raise SnowflakeConfigurationError(
                    f"Duplicate column '{column_name}' in table '{table_id}'."
                )
            seen_columns.add(column_id)
            validated_columns.append(f"{column_id} {normalized_type}")

        if not validated_columns:
            raise SnowflakeConfigurationError(
                f"Table '{table_id}' must define at least one column."
            )
        cols_sql = ", ".join(validated_columns)
        return (
            f"CREATE TABLE IF NOT EXISTS "
            f"{self.database}.{self.schema}.{table_id} ({cols_sql})"
        )

    def _prepare_store_csv(self, geojson_path: Path, target_csv_path: Path) -> int:
        """Validate and flatten a GeoJSON FeatureCollection into a Snowflake CSV."""
        with open(geojson_path, "r", encoding="utf-8") as f:
            fc = json.load(f)

        if not isinstance(fc, dict) or fc.get("type") != "FeatureCollection":
            raise SnowflakeLoadError(
                f"Expected a GeoJSON FeatureCollection in {geojson_path}."
            )
        features = fc.get("features")
        if not isinstance(features, list) or not features:
            raise SnowflakeLoadError(
                f"GeoJSON file contains no valid features: {geojson_path}."
            )

        fieldnames = [
            "store_id",
            "store_name",
            "store_category",
            "latitude",
            "longitude",
            "buffer_radius_meters",
            "buffer_crs",
            "area_sq_meters",
            "catchment_geojson",
        ]
        with open(target_csv_path, "w", encoding="utf-8", newline="") as out:
            writer = csv.DictWriter(out, fieldnames=fieldnames)
            writer.writeheader()
            for index, feat in enumerate(features):
                if not isinstance(feat, dict) or feat.get("type") != "Feature":
                    raise SnowflakeLoadError(
                        f"Invalid GeoJSON feature at index {index} in {geojson_path}."
                    )
                props = feat.get("properties")
                geometry = feat.get("geometry")
                if not isinstance(props, dict) or not isinstance(geometry, dict):
                    raise SnowflakeLoadError(
                        f"GeoJSON feature {index} is missing properties or geometry."
                    )
                store_id = props.get("store_id")
                store_name = props.get("name") or props.get("store_name")
                if not store_id or not store_name:
                    raise SnowflakeLoadError(
                        f"GeoJSON feature {index} is missing store_id or store name."
                    )
                writer.writerow(
                    {
                        "store_id": store_id,
                        "store_name": store_name,
                        "store_category": props.get("category"),
                        "latitude": props.get("latitude"),
                        "longitude": props.get("longitude"),
                        "buffer_radius_meters": props.get("buffer_radius_meters"),
                        "buffer_crs": props.get("buffer_crs", "EPSG:32643"),
                        "area_sq_meters": props.get("area_sq_meters"),
                        "catchment_geojson": json.dumps(geometry),
                    }
                )
        return len(features)

    def _count_csv_rows(
        self, csv_path: Path, expected_columns: Optional[List[str]] = None
    ) -> int:
        """Count CSV records and optionally enforce the exact expected header."""
        with open(csv_path, "r", encoding="utf-8-sig", newline="") as f:
            reader = csv.reader(f)
            header = next(reader, None)
            if not header:
                raise SnowflakeLoadError(f"CSV file is empty or has no header: {csv_path}")
            if len(header) != len(set(header)):
                raise SnowflakeLoadError(f"CSV contains duplicate column names: {csv_path}")
            if expected_columns is not None:
                expected = [column.lower() for column in expected_columns]
                actual = [column.strip().lower() for column in header]
                if actual != expected:
                    raise SnowflakeLoadError(
                        f"CSV header mismatch for {csv_path.name}: "
                        f"expected {expected}, found {actual}."
                    )
            return sum(1 for _ in reader)

    def _stage_uri(self, local_path: Path) -> str:
        resolved = local_path.resolve().as_posix()
        return f"file://{resolved}"

    def _build_copy_sql(
        self, staged_filename: str, target_table: str, file_format: str
    ) -> List[str]:
        table_id = validate_sql_identifier(target_table, "table")
        fq_table = f"{self.database}.{self.schema}.{table_id}"
        fq_stage = f"@{self.database}.{self.schema}.{self.STAGE_NAME}"

        if file_format == "parquet":
            copy_stmt = (
                f"COPY INTO {fq_table} "
                f"FROM {fq_stage}/{staged_filename} "
                f"FILE_FORMAT = (TYPE = PARQUET) "
                f"MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE "
                f"FORCE = TRUE ON_ERROR = 'ABORT_STATEMENT'"
            )
        else:
            copy_stmt = (
                f"COPY INTO {fq_table} "
                f"FROM {fq_stage}/{staged_filename} "
                f"FILE_FORMAT = (TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '\"' NULL_IF = ('', 'NULL', 'null')) "
                f"FORCE = TRUE ON_ERROR = 'ABORT_STATEMENT'"
            )

        return [
            f"DELETE FROM {fq_table}",
            copy_stmt,
        ]

    def stage_and_copy_parquet(
        self, local_parquet_path: str, target_table: str, conn: Optional[Any] = None
    ) -> bool:
        """Stage Parquet files and replace target contents transactionally."""
        src_path = Path(local_parquet_path)
        if not src_path.exists():
            raise FileNotFoundError(f"Parquet path does not exist: {src_path}")

        parquet_files = (
            sorted(src_path.glob("*.parquet")) if src_path.is_dir() else [src_path]
        )
        if not parquet_files:
            raise SnowflakeLoadError(f"No .parquet files found under {src_path}")

        own_conn = conn is None
        active_conn = conn or self.get_connection()
        table_id = validate_sql_identifier(target_table, "table")
        fq_table = f"{self.database}.{self.schema}.{table_id}"
        fq_stage = f"@{self.database}.{self.schema}.{self.STAGE_NAME}"
        cursor = None
        transaction_started = False

        try:
            cursor = active_conn.cursor()
            for stmt in self.build_setup_ddl():
                cursor.execute(stmt)
            # PUT is performed before the transaction because it stages local files,
            # but does not modify the destination table.
            for pq_file in parquet_files:
                cursor.execute(
                    f"PUT {self._stage_uri(pq_file)} {fq_stage} "
                    "AUTO_COMPRESS=FALSE OVERWRITE=TRUE"
                )

            cursor.execute("BEGIN")
            transaction_started = True
            cursor.execute(f"DELETE FROM {fq_table}")
            for pq_file in parquet_files:
                copy_statements = self._build_copy_sql(
                    pq_file.name, table_id, "parquet"
                )
                cursor.execute(copy_statements[1])

            cursor.execute(f"SELECT COUNT(*) FROM {fq_table}")
            row = cursor.fetchone()
            if not row or row[0] is None:
                raise SnowflakeLoadError(
                    f"Could not verify loaded row count for {table_id}."
                )
            int(row[0])  # Ensure the returned count is numeric.
            cursor.execute("COMMIT")
            transaction_started = False
            return True
        except Exception:
            if transaction_started and cursor is not None:
                try:
                    cursor.execute("ROLLBACK")
                except Exception:
                    logger.exception("Snowflake rollback failed for %s.", table_id)
            raise
        finally:
            if cursor is not None:
                cursor.close()
            if own_conn and active_conn is not None:
                active_conn.close()

    def stage_and_copy_csv(
        self, local_csv_path: str, target_table: str, conn: Optional[Any] = None
    ) -> int:
        """Stage CSV, replace target contents transactionally, and verify row count."""
        csv_path = Path(local_csv_path)
        if not csv_path.exists():
            raise FileNotFoundError(f"CSV file does not exist: {csv_path}")

        source_rows = self._count_csv_rows(csv_path)
        table_id = validate_sql_identifier(target_table, "table")
        fq_table = f"{self.database}.{self.schema}.{table_id}"
        fq_stage = f"@{self.database}.{self.schema}.{self.STAGE_NAME}"

        own_conn = conn is None
        active_conn = conn or self.get_connection()
        cursor = None
        transaction_started = False

        try:
            cursor = active_conn.cursor()
            cursor.execute(
                f"PUT {self._stage_uri(csv_path)} {fq_stage} "
                "AUTO_COMPRESS=TRUE OVERWRITE=TRUE"
            )
            cursor.execute("BEGIN")
            transaction_started = True
            for stmt in self._build_copy_sql(
                f"{csv_path.name}.gz", table_id, "csv"
            ):
                cursor.execute(stmt)
            cursor.execute(f"SELECT COUNT(*) FROM {fq_table}")
            row = cursor.fetchone()
            loaded_rows = int(row[0]) if row and row[0] is not None else 0
            if loaded_rows != source_rows:
                raise SnowflakeLoadError(
                    f"Row count mismatch for {table_id}: "
                    f"expected {source_rows}, loaded {loaded_rows}."
                )
            cursor.execute("COMMIT")
            transaction_started = False
            return loaded_rows
        except Exception:
            if transaction_started and cursor is not None:
                try:
                    cursor.execute("ROLLBACK")
                except Exception:
                    logger.exception("Snowflake rollback failed for %s.", table_id)
            raise
        finally:
            if cursor is not None:
                cursor.close()
            if own_conn and active_conn is not None:
                active_conn.close()

    def load_pipeline_outputs(
        self, dry_run: bool = False, conn: Optional[Any] = None
    ) -> SnowflakeLoadReport:
        """Validate, stage, and load all core GeoPulse pipeline outputs into Snowflake.

        When `dry_run=True`, verifies all local files, computes source row counts,
        and generates DDL/COPY SQL without requiring a Snowflake network connection.
        """
        specs = self.get_default_table_specs()
        results: List[TableLoadResult] = []
        overall_failed = False

        active_conn = None
        own_conn = False
        if not dry_run:
            active_conn = conn or self.get_connection()
            own_conn = conn is None

        try:
            if not dry_run and active_conn is not None:
                cursor = active_conn.cursor()
                try:
                    for stmt in self.build_setup_ddl():
                        cursor.execute(stmt)
                finally:
                    cursor.close()

            with tempfile.TemporaryDirectory() as tmp_dir:
                tmp_path = Path(tmp_dir)
                for spec in specs:
                    source_path = self.root / spec.relative_source_path
                    if not source_path.exists():
                        overall_failed = True
                        results.append(
                            TableLoadResult(
                                table_name=spec.table_name,
                                source_path=str(source_path),
                                source_rows=0,
                                loaded_rows=None,
                                status="FAILED",
                                error_message=f"Missing source file: {source_path}",
                            )
                        )
                        continue

                    upload_csv = source_path
                    if spec.file_format == "geojson_stores":
                        upload_csv = tmp_path / f"{spec.table_name.lower()}.csv"
                        source_rows = self._prepare_store_csv(source_path, upload_csv)
                    else:
                        source_rows = self._count_csv_rows(
                            source_path,
                            expected_columns=[name for name, _ in spec.ddl_columns],
                        )

                    create_ddl = self.build_create_table_ddl(spec)
                    copy_sql = self._build_copy_sql(
                        f"{upload_csv.name}.gz", spec.table_name, "csv"
                    )
                    sql_plan = [create_ddl, *copy_sql]

                    if dry_run:
                        results.append(
                            TableLoadResult(
                                table_name=spec.table_name,
                                source_path=str(source_path),
                                source_rows=source_rows,
                                loaded_rows=None,
                                status="DRY_RUN",
                                sql_executed=sql_plan,
                            )
                        )
                        continue

                    try:
                        cursor = active_conn.cursor()
                        try:
                            cursor.execute(create_ddl)
                        finally:
                            cursor.close()

                        loaded_rows = self.stage_and_copy_csv(
                            str(upload_csv), spec.table_name, conn=active_conn
                        )
                        if loaded_rows != source_rows:
                            raise SnowflakeLoadError(
                                f"Row count mismatch for {spec.table_name}: "
                                f"expected {source_rows}, loaded {loaded_rows}."
                            )
                        results.append(
                            TableLoadResult(
                                table_name=spec.table_name,
                                source_path=str(source_path),
                                source_rows=source_rows,
                                loaded_rows=loaded_rows,
                                status="LOADED",
                                sql_executed=sql_plan,
                            )
                        )
                    except Exception as exc:
                        overall_failed = True
                        logger.error(f"Failed loading {spec.table_name}: {exc}")
                        results.append(
                            TableLoadResult(
                                table_name=spec.table_name,
                                source_path=str(source_path),
                                source_rows=source_rows,
                                loaded_rows=None,
                                status="FAILED",
                                sql_executed=sql_plan,
                                error_message=str(exc),
                            )
                        )
        finally:
            if own_conn and active_conn is not None:
                active_conn.close()

        return SnowflakeLoadReport(
            executed_at_utc=datetime.now(timezone.utc).isoformat(),
            database=self.database,
            warehouse=self.warehouse,
            raw_schema=self.schema,
            mode="DRY_RUN" if dry_run else "LIVE",
            status="FAILED" if overall_failed else "SUCCESS",
            tables=results,
        )


def main() -> None:
    """CLI entrypoint for Snowflake pipeline ingestion or dry-run validation."""
    parser = argparse.ArgumentParser(description="GeoPulse Snowflake Loader")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate local source files and generate DDL/COPY SQL without connecting.",
    )
    args = parser.parse_args()

    loader = SnowflakeLoader()
    report = loader.load_pipeline_outputs(dry_run=args.dry_run)
    print(json.dumps(report.to_dict(), indent=2))
    if report.status != "SUCCESS":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
