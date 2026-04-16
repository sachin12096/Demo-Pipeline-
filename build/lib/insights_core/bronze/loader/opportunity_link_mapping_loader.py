from __future__ import annotations

import json
import logging
import os
import sys
from dataclasses import dataclass, replace
from typing import Any, Dict, List, Optional, Tuple

from notebookutils import mssparkutils
from pyspark.sql import DataFrame, SparkSession

from insights_core.deltalake.delta_lake import DeltaLake
from insights_core.utils.spark_builder import SparkBuilder


@dataclass(frozen=True)
class MappingDefinition:
    """
    One mapping target config:
      - filter on status_column=status_value
      - select columns per select_map (alias -> source_column)
      - dedupe per AppRowId using ROW_NUMBER over dedupe_order_by
      - reconcile into target_table using Delta merge with delete-missing (snapshot)
    """

    name: str
    target_table: str
    key_columns: List[str]
    status_column: str
    status_value: str
    select_map: Dict[str, str]  # target_alias -> source_column
    dedupe_order_by: List[str]
    extra_where: str = ""  # optional additional AND clause, without leading WHERE


@dataclass(frozen=True)
class LoaderConfig:
    warehouse_name: str
    warehouse_sql_endpoint: str  # overridden by env var WAREHOUSE_SQL_ENDPOINT
    source_table: str
    jdbc_fetchsize: int = 10_000
    targets: Tuple[MappingDefinition, ...] = ()


class OpportunityLinkMappingLoader:
    """
    Daily snapshot reconcile loader for small tables (~5k rows):
      - Reads CURRENT snapshot from Warehouse source table (deduped per key)
      - MERGE into Lakehouse Delta target tables
      - DELETE target rows missing from source snapshot (hard delete propagation)

    Assumes DeltaLake exposes: reconcile_snapshot(df, target_table, key_columns)
      -> internally does merge + whenNotMatchedBySourceDelete(), ideally with empty-source guard.
    """

    def __init__(
        self,
        config: LoaderConfig,
        *,
        running_locally: bool = False,
        spark: Optional[SparkSession] = None,
        delta_lake: Optional[DeltaLake] = None,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self._logger = logger or logging.getLogger(__name__)

        # Enforce endpoint from env var
        warehouse_sql_endpoint = os.environ.get("WAREHOUSE_SQL_ENDPOINT")
        if not warehouse_sql_endpoint:
            raise EnvironmentError(
                "WAREHOUSE_SQL_ENDPOINT environment variable is not set."
            )

        self._config = replace(config, warehouse_sql_endpoint=warehouse_sql_endpoint)
        self._validate_config(self._config)

        self._spark = (
            spark
            or SparkBuilder(
                running_locally=running_locally, logger=self._logger
            ).create_session()
        )

        self._delta_lake = delta_lake or DeltaLake(
            spark_session=self._spark, logger=self._logger
        )

    @staticmethod
    def from_json(
        config_json: str,
        *,
        running_locally: bool = False,
        spark: Optional[SparkSession] = None,
        delta_lake: Optional[DeltaLake] = None,
        logger: Optional[logging.Logger] = None,
    ) -> "OpportunityLinkMappingLoader":
        data = json.loads(config_json)
        config = OpportunityLinkMappingLoader._parse_config_dict(data)
        return OpportunityLinkMappingLoader(
            config=config,
            running_locally=running_locally,
            spark=spark,
            delta_lake=delta_lake,
            logger=logger,
        )

    @staticmethod
    def from_json_file(
        path: str,
        *,
        running_locally: bool = False,
        spark: Optional[SparkSession] = None,
        delta_lake: Optional[DeltaLake] = None,
        logger: Optional[logging.Logger] = None,
    ) -> "OpportunityLinkMappingLoader":
        with open(path, "r", encoding="utf-8") as f:
            return OpportunityLinkMappingLoader.from_json(
                f.read(),
                running_locally=running_locally,
                spark=spark,
                delta_lake=delta_lake,
                logger=logger,
            )

    def run(self) -> None:
        """
        Run snapshot reconcile for all mappings.
        This is intended to run daily, but it does not use a time window.
        """
        self._logger.info(
            "OpportunityLinkMappingLoader(snapshot) | warehouse=%s | source=%s | targets=%d",
            self._config.warehouse_name,
            self._config.source_table,
            len(self._config.targets),
        )

        for mapping in self._config.targets:
            self._ensure_target_exists(mapping)
            self._process_mapping_snapshot(mapping)

        self._logger.info("✅ Completed OpportunityLinkMappingLoader(snapshot)")

    @staticmethod
    def _parse_config_dict(data: Dict[str, Any]) -> LoaderConfig:
        targets: List[MappingDefinition] = []
        for t in data.get("targets", []):
            targets.append(
                MappingDefinition(
                    name=str(t["name"]),
                    target_table=str(t["target_table"]),
                    key_columns=list(t.get("key_columns") or ["AppRowId"]),
                    status_column=str(t["status_column"]),
                    status_value=str(t["status_value"]),
                    select_map=dict(t["select_map"]),
                    dedupe_order_by=list(
                        t.get("dedupe_order_by") or ["UpdatedAt DESC", "CreatedAt DESC"]
                    ),
                    extra_where=str(t.get("extra_where") or ""),
                )
            )

        return LoaderConfig(
            warehouse_name=str(data["warehouse_name"]),
            warehouse_sql_endpoint=str(
                data.get("warehouse_sql_endpoint", "")
            ),  # overridden by env
            source_table=str(
                data.get("source_table") or "dbo.dev_opportunity_link_table"
            ),
            jdbc_fetchsize=int(data.get("jdbc_fetchsize") or 10_000),
            targets=tuple(targets),
        )

    @staticmethod
    def _validate_config(config: LoaderConfig) -> None:
        if not config.warehouse_name:
            raise ValueError("warehouse_name is required")
        if not config.warehouse_sql_endpoint:
            raise ValueError(
                "warehouse_sql_endpoint is required (provided via env override)"
            )
        if "." not in config.source_table:
            raise ValueError(
                "source_table must be schema-qualified, e.g. dbo.opportunity_link_table"
            )
        if not config.targets:
            raise ValueError("targets must contain at least one MappingDefinition")

        for t in config.targets:
            if not t.name:
                raise ValueError("each mapping must have a non-empty name")
            if not t.target_table:
                raise ValueError(f"target_table is required for mapping '{t.name}'")
            if not t.status_column:
                raise ValueError(f"status_column is required for mapping '{t.name}'")
            if not t.key_columns:
                raise ValueError(
                    f"key_columns must be non-empty for mapping '{t.name}'"
                )
            if not t.select_map:
                raise ValueError(f"select_map must be non-empty for mapping '{t.name}'")
            if "AppRowId" not in t.select_map:
                raise ValueError(
                    f"select_map must include 'AppRowId' for mapping '{t.name}' "
                    f"(needed as merge key / dedupe partition)"
                )

    def _ensure_target_exists(self, mapping: MappingDefinition) -> None:
        if self._spark.catalog.tableExists(mapping.target_table):
            return

        cols_ddl = ",\n".join(
            [f"{alias} STRING" for alias in mapping.select_map.keys()]
        )
        self._logger.info("Creating Lakehouse Delta table: %s", mapping.target_table)
        self._spark.sql(f"CREATE TABLE {mapping.target_table} ({cols_ddl}) USING DELTA")

    def _process_mapping_snapshot(self, mapping: MappingDefinition) -> None:
        sql = self._build_mapping_snapshot_sql(mapping)
        df = self._read_warehouse_query(sql)

        # Safety: if snapshot returns 0 rows, don't run reconcile-delete.
        if not self._has_rows(df):
            self._logger.warning(
                "Snapshot query returned 0 rows for mapping=%s; skipping reconcile to avoid deleting target.",
                mapping.name,
            )
            return

        # Ensure DF matches target schema exactly (drop anything extra just in case)
        df = self._align_to_target_schema(df, mapping.target_table)

        # Reconcile snapshot: upsert + delete missing
        self._delta_lake.reconcile_snapshot(
            df, mapping.target_table, mapping.key_columns
        )

        self._logger.info(
            "✅ Reconciled mapping=%s into %s (including deletes)",
            mapping.name,
            mapping.target_table,
        )

    def _align_to_target_schema(self, df: DataFrame, target_table: str) -> DataFrame:
        """
        Select only columns that exist in target table.
        This protects against accidental extra columns (e.g., if a query is modified later).
        """
        target_cols = self._spark.table(target_table).columns
        keep = [c for c in df.columns if c in target_cols]
        return df.select(*keep)

    @staticmethod
    def _aad_token() -> str:
        return mssparkutils.credentials.getToken("https://database.windows.net/")

    def _jdbc_url(self) -> str:
        return (
            f"jdbc:sqlserver://{self._config.warehouse_sql_endpoint}:1433;"
            f"database={self._config.warehouse_name};"
            "encrypt=true;"
            "trustServerCertificate=false;"
            "hostNameInCertificate=*.datawarehouse.fabric.microsoft.com;"
            "loginTimeout=30;"
        )

    def _read_warehouse_query(self, sql_query: str) -> DataFrame:
        """
        Snapshot read: single JDBC read is enough (table is small).
        """
        token = self._aad_token()
        url = self._jdbc_url()

        return (
            self._spark.read.format("jdbc")
            .option("url", url)
            .option("dbtable", f"({sql_query}) AS src")
            .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
            .option("accessToken", token)
            .option("fetchsize", self._config.jdbc_fetchsize)
            .load()
        )

    def _build_mapping_snapshot_sql(self, mapping: MappingDefinition) -> str:
        """
        Builds a FULL snapshot query (no date window), deduped to 1 row per AppRowId.
        """
        # Final select uses aliases (target schema)
        select_lines = [
            f"{src} AS {alias}" for alias, src in mapping.select_map.items()
        ]
        select_sql = ",\n            ".join(select_lines)

        order_sql = ", ".join(mapping.dedupe_order_by)
        extra_where = (
            f" AND ({mapping.extra_where})" if mapping.extra_where.strip() else ""
        )

        # Subquery needs: AppRowId + any referenced source cols + any cols used in order_by (e.g. UpdatedAt/CreatedAt)
        subquery_columns = ["CAST(AppRowId AS varchar(36)) AS AppRowId"]

        other_columns = [
            col for col in set(mapping.select_map.values()) if col != "AppRowId"
        ]

        # Include UpdatedAt/CreatedAt only if dedupe ordering references them
        needs_updatedat = any("UpdatedAt" in x for x in mapping.dedupe_order_by)
        needs_createdat = any("CreatedAt" in x for x in mapping.dedupe_order_by)

        if needs_updatedat and "UpdatedAt" not in other_columns:
            other_columns.append("UpdatedAt")
        if needs_createdat and "CreatedAt" not in other_columns:
            other_columns.append("CreatedAt")

        subquery_select = ",\n                ".join(subquery_columns + other_columns)

        return f"""
        SELECT
            {select_sql}
        FROM (
            SELECT
                {subquery_select},
                ROW_NUMBER() OVER (
                    PARTITION BY AppRowId
                    ORDER BY {order_sql}
                ) AS rn
            FROM {self._config.source_table}
            WHERE {mapping.status_column} = '{mapping.status_value}'
            {extra_where}
        ) s
        WHERE rn = 1
        """

    @staticmethod
    def _has_rows(df: DataFrame) -> bool:
        return len(df.take(1)) > 0


if __name__ == "__main__":
    logging.basicConfig(
        stream=sys.stdout,
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    try:
        loader = OpportunityLinkMappingLoader.from_json_file(
            "insights_core/config/linktables/opportunity_link_loader.json",
            running_locally=True,
        )
        loader.run()
    except FileNotFoundError as e:
        logging.error(f"Config file not found: {e}")
    except Exception as e:
        logging.error(f"An error occurred while running the loader: {e}")
