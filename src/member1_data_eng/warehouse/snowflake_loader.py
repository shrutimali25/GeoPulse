"""Snowflake Data Warehouse Loader for GeoPulse.

Automates the staging and ingestion of processed spatial mobility parquet files
into Snowflake RAW_STAGE tables via COPY INTO or Snowpark.

Status: Staged for Day 6 implementation.
"""

import os
from typing import Any

from dotenv import load_dotenv

from src.common.config_loader import get_project_root, load_yaml_config
from src.common.logger import get_logger

logger = get_logger(__name__)


class SnowflakeLoader:
    """Manages Snowflake connections, internal/external staging, and table loads."""

    REQUIRED_ENV_VARS = ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD")

    def __init__(self, config: dict[str, Any] | None = None):
        env_path = get_project_root() / ".env"
        load_dotenv(dotenv_path=env_path)

        self.config = config or load_yaml_config()
        self.account = os.getenv("SNOWFLAKE_ACCOUNT")
        self.user = os.getenv("SNOWFLAKE_USER")
        self.role = os.getenv("SNOWFLAKE_ROLE") or None
        self.warehouse = os.getenv("SNOWFLAKE_WAREHOUSE") or "COMPUTE_WH"
        self.database = os.getenv("SNOWFLAKE_DATABASE") or "GEOPULSE_DB"
        self.schema = os.getenv("SNOWFLAKE_SCHEMA") or "RAW_STAGE"

    def _validate_credentials(self, password: str | None) -> None:
        """Validate required Snowflake connection environment variables."""
        values = {
            "SNOWFLAKE_ACCOUNT": self.account,
            "SNOWFLAKE_USER": self.user,
            "SNOWFLAKE_PASSWORD": password,
        }
        missing = [
            var_name
            for var_name in self.REQUIRED_ENV_VARS
            if not values[var_name] or not str(values[var_name]).strip()
        ]
        if missing:
            message = (
                "Missing required Snowflake connection environment variable(s): "
                f"{', '.join(missing)}"
            )
            logger.error(message)
            raise ValueError(message)

    def get_connection(self) -> Any:
        """Establish connection using snowflake-connector-python."""
        password = os.getenv("SNOWFLAKE_PASSWORD")
        self._validate_credentials(password)

        try:
            import snowflake.connector
        except ImportError as exc:
            message = (
                "snowflake-connector-python is not installed. "
                "Install Phase 3 dependencies: pip install -r requirements-snowflake.txt"
            )
            logger.error(message)
            raise ImportError(message) from exc

        return snowflake.connector.connect(
            account=self.account,
            user=self.user,
            password=password,
            role=self.role,
            warehouse=self.warehouse,
            database=self.database,
            schema=self.schema,
        )

    def stage_and_copy_parquet(
        self, local_parquet_path: str, target_table: str
    ) -> bool:
        """Stage local parquet files and execute COPY INTO target Snowflake table.

        Scheduled for Day 6.
        """
        raise NotImplementedError("Snowflake loader scheduled for Day 6.")
