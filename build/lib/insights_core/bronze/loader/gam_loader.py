import os
import sys
import yaml
import re
import logging
from datetime import date, timedelta, datetime, timezone
from pathlib import Path
from typing import Optional

from pyspark.sql import Window
from pyspark.sql.functions import monotonically_increasing_id, row_number
from googleads import ad_manager
from insights_core.utils.spark_builder import SparkBuilder
from insights_core.deltalake.delta_lake import DeltaLake
from notebookutils import mssparkutils


class GAMReportLoader:
    """
    Extract and load Google Ad Manager (GAM) reports into Delta Lake.
    Supports 'historical' performance reports, 'reach' reports, and 'region' reports.
    """

    def __init__(
        self,
        application_name: Optional[str] = None,
        network_code: Optional[str] = None,
        client_id: Optional[str] = None,
        client_secret: Optional[str] = None,
        refresh_token: Optional[str] = None,
        metrics_config_path: str = "insights_core/config/gam/gam_metrics_config.yaml",
        table_config: Optional[dict] = None,
        local_download_dir: str = "gam_csv_exports",
        batch_size: Optional[int] = 10000,
        running_locally: bool = False,
        logger: Optional[logging.Logger] = None,
        failed_dir="file:/lakehouse/default/Files/gam_exports_failed",
    ):
        # Logger
        self._logger = logger or logging.getLogger(__name__)

        # Read from env if not provided
        self.application_name = application_name or os.getenv("GAM_APPLICATION_NAME")
        self.network_code = network_code or os.getenv("GAM_NETWORK_CODE")
        self.client_id = client_id or os.getenv("GAM_CLIENT_ID")
        self.client_secret = client_secret or os.getenv("GAM_CLIENT_SECRET")
        self.refresh_token = refresh_token or os.getenv("GAM_REFRESH_TOKEN")
        self.failed_dir = failed_dir

        # Verify credentials
        if not all(
            [
                self.application_name,
                self.network_code,
                self.client_id,
                self.client_secret,
                self.refresh_token,
            ]
        ):
            raise ValueError(
                "Missing required Google Ad Manager authentication credentials."
            )

        if table_config is None:
            table_config = self._get_table_config()

        self.config = self._prepare_config()
        self._metrics_config_path = metrics_config_path
        self._table_hist = table_config["table_hist"]
        self._table_reach = table_config["table_reach"]
        self._table_hist_region = table_config["table_hist_region"]
        self._local_download_dir = local_download_dir
        self._gam_client = self.load_gam_client()
        self._load_metrics_config()
        self._spark = SparkBuilder(
            running_locally=running_locally, logger=self._logger
        ).create_session()
        self._delta_lake = DeltaLake(spark_session=self._spark, logger=self._logger)
        self._batch_size = batch_size
        self._ensure_local_dir()

    def _get_table_config(self) -> dict:
        return {
            "table_hist": "gam_historical_master",
            "table_reach": "gam_reach",
            "table_hist_region": "gam_historical_region",
        }

    def _prepare_config(self) -> dict:
        return {
            "ad_manager": {
                "application_name": self.application_name,
                "network_code": self.network_code,
                "client_id": self.client_id,
                "client_secret": self.client_secret,
                "refresh_token": self.refresh_token,
            }
        }

    def load_gam_client(self):
        """Load GAM client directly from injected config."""
        yaml_str = yaml.dump(self.config, default_flow_style=False)
        self._logger.info("Initializing GAM client from in-memory config...")
        client = ad_manager.AdManagerClient.LoadFromString(yaml_str)
        self._logger.info("✅ GAM client loaded successfully.")
        return client

    def _ensure_local_dir(self):
        os.makedirs(self._local_download_dir, exist_ok=True)

    def _load_metrics_config(self):
        """Load GAM metrics and dimensions from YAML config, else use defaults."""
        try:
            with open(self._metrics_config_path, "r") as file:
                config = yaml.safe_load(file) or {}
            gam_cfg = config.get("gam_config", {})

            self.HISTORICAL_DIMENSIONS = gam_cfg.get("historical_dimensions", None)
            self.HISTORICAL_REGION_DIMENSIONS = gam_cfg.get(
                "historical_region_dimensions", None
            )
            self.HISTORICAL_COLUMNS = gam_cfg.get("historical_columns", None)
            self.HISTORICAL_DIMENSIONS_ATTRIBUTES = gam_cfg.get(
                "historical_dimensions_attributes", []
            )
            self.HISTORICAL_REGION_COLUMNS = gam_cfg.get(
                "historical_region_columns", None
            )
            self.REACH_DIMENSIONS = gam_cfg.get("reach_dimensions", None)
            self.REACH_COLUMNS = gam_cfg.get("reach_columns", None)

            if not all(
                [
                    self.HISTORICAL_DIMENSIONS,
                    self.HISTORICAL_COLUMNS,
                    self.REACH_DIMENSIONS,
                    self.REACH_COLUMNS,
                    self.HISTORICAL_REGION_DIMENSIONS,
                    self.HISTORICAL_REGION_COLUMNS,
                    self.HISTORICAL_DIMENSIONS_ATTRIBUTES,
                ]
            ):
                self._logger.warning(
                    "Incomplete YAML config — falling back to defaults."
                )
                self._set_default_metrics_config()
            else:
                self._logger.info(
                    f"✅ Metrics config loaded from {self._metrics_config_path}"
                )
        except FileNotFoundError:
            self._logger.warning(f"Config file {self._metrics_config_path} not found.")
            self._set_default_metrics_config()
        except yaml.YAMLError as e:
            self._logger.error(
                f"YAML parsing error in {self._metrics_config_path}: {e}"
            )
            self._set_default_metrics_config()

    def _set_default_metrics_config(self):
        """Fallback default metrics/dimensions."""
        self.HISTORICAL_DIMENSIONS = [
            "AD_UNIT_ID",
            "COUNTRY_NAME",
            "ORDER_NAME",
            "CREATIVE_NAME",
            "LINE_ITEM_NAME",
            "LINE_ITEM_TYPE",
            "ADVERTISER_NAME",
            "PLACEMENT_NAME",
            "DEVICE_CATEGORY_ID",
            "DEVICE_CATEGORY_NAME",
            "MOBILE_INVENTORY_TYPE",
            "DATE",
            "MONTH_AND_YEAR",
        ]

        self.HISTORICAL_DIMENSIONS_ATTRIBUTES = [
            "LINE_ITEM_PRIORITY",
            "LINE_ITEM_COST_PER_UNIT",
            "LINE_ITEM_COST_TYPE",
            "LINE_ITEM_CURRENCY_CODE",
            "LINE_ITEM_GOAL_QUANTITY",
            "LINE_ITEM_CONTRACTED_QUANTITY",
            "LINE_ITEM_CREATIVE_START_DATE",
            "LINE_ITEM_CREATIVE_END_DATE",
            "ORDER_SALESPERSON",
        ]

        self.HISTORICAL_REGION_DIMENSIONS = [
            "AD_UNIT_ID",
            "CITY_NAME",
            "COUNTRY_NAME",
            "DEVICE_CATEGORY_NAME",
            "DATE",
        ]

        self.HISTORICAL_REGION_COLUMNS = [
            "AD_SERVER_IMPRESSIONS",
            "AD_SERVER_CLICKS",
            "AD_SERVER_CTR",
        ]

        self.HISTORICAL_COLUMNS = [
            "AD_SERVER_IMPRESSIONS",
            "AD_SERVER_CLICKS",
            "AD_SERVER_CTR",
            "AD_SERVER_ACTIVE_VIEW_VIEWABLE_IMPRESSIONS",
            "AD_SERVER_ACTIVE_VIEW_REVENUE",
            "AD_SERVER_WITHOUT_CPD_AVERAGE_ECPM",
            "AD_SERVER_WITH_CPD_AVERAGE_ECPM",
            "TOTAL_LINE_ITEM_LEVEL_ALL_REVENUE",
            "TOTAL_LINE_ITEM_LEVEL_CPM_AND_CPC_REVENUE",
            "TOTAL_LINE_ITEM_LEVEL_IMPRESSIONS",
            "TOTAL_LINE_ITEM_LEVEL_CLICKS",
        ]

        self.REACH_DIMENSIONS = [
            "COUNTRY_NAME",
            "LINE_ITEM_NAME",
            "DATE",
            "MONTH_AND_YEAR",
            "ORDER_NAME",
            "PLACEMENT_NAME",
        ]

        self.REACH_COLUMNS = [
            "UNIQUE_REACH",
            "UNIQUE_REACH_IMPRESSIONS",
            "UNIQUE_REACH_FREQUENCY",
        ]

        self._logger.info("⚠️ Using default GAM metrics/dimensions configuration.")

    def _date_to_dict(self, d: date) -> dict:
        return {"year": d.year, "month": d.month, "day": d.day}

    def _build_historical_report(
        self, start_date: date, end_date: date, ad_unit_view: Optional[str] = None
    ) -> dict:
        report_query = {
            "dimensions": self.HISTORICAL_DIMENSIONS,
            "columns": self.HISTORICAL_COLUMNS,
            "dimensionAttributes": self.HISTORICAL_DIMENSIONS_ATTRIBUTES,
            "dateRangeType": "CUSTOM_DATE",
            "startDate": self._date_to_dict(start_date),
            "endDate": self._date_to_dict(end_date),
            "customFieldIds": [56642],
            "timeZoneType": "PUBLISHER",
        }
        if ad_unit_view:
            report_query["adUnitView"] = ad_unit_view
        return {"reportQuery": report_query}

    def _build_historical_region_report(self, start_date: date, end_date: date) -> dict:
        return {
            "reportQuery": {
                "dimensions": self.HISTORICAL_REGION_DIMENSIONS,
                "columns": self.HISTORICAL_REGION_COLUMNS,
                "dateRangeType": "CUSTOM_DATE",
                "startDate": self._date_to_dict(start_date),
                "endDate": self._date_to_dict(end_date),
                "timeZoneType": "PUBLISHER",
            }
        }

    def _build_reach_report(self, start_date: date, end_date: date) -> dict:
        return {
            "reportQuery": {
                "dimensions": self.REACH_DIMENSIONS,
                "columns": self.REACH_COLUMNS,
                "dateRangeType": "CUSTOM_DATE",
                "startDate": self._date_to_dict(start_date),
                "endDate": self._date_to_dict(end_date),
                "timeZoneType": "PUBLISHER",
            }
        }

    def _download_report_csv(
        self,
        report_job: dict,
        date_or_range: date | tuple[date, date],
        report_kind: str,
    ) -> str:

        start_date, end_date = date_or_range
        date_str = f"{start_date.isoformat()}_to_{end_date.isoformat()}"

        if report_kind == "historical":
            filename = f"gam_hist_{date_str}.csv"
        elif report_kind == "reach":
            filename = f"gam_reach_{date_str}.csv"
        elif report_kind == "historical_region":
            filename = f"gam_hist_region_{date_str}.csv"

        local_path = Path(self._local_download_dir) / filename

        self._logger.info(f"Starting {report_kind} report job for {date_str}...")

        downloader = self._gam_client.GetDataDownloader()
        job_id = downloader.WaitForReport(report_job)

        # Download to local file
        with open(local_path, "wb") as fh:
            downloader.DownloadReportToFile(
                job_id, "CSV_DUMP", fh, use_gzip_compression=False
            )

        self._logger.info(f"✅ Report downloaded locally: {local_path}")

        lakehouse_file_path = self._upload_to_lakehouse(filename, local_path)

        return lakehouse_file_path

    def _upload_to_lakehouse(self, filename, local_path):
        target_dir = "file:/lakehouse/default/Files/gam_exports"
        lakehouse_file_path = f"{target_dir}/{filename}"
        # Ensure lakehouse directory exists
        if not mssparkutils.fs.exists(target_dir):
            self._logger.info(f"Creating Lakehouse directory: {target_dir}")
            mssparkutils.fs.mkdirs(target_dir)
        # Copy local file to lakehouse directory
        local_file_uri = f"file:{local_path.resolve()}"
        mssparkutils.fs.cp(local_file_uri, lakehouse_file_path)
        self._logger.info(f"✅ Report uploaded to Lakehouse: {lakehouse_file_path}")
        return lakehouse_file_path

    def _load_csv_with_partition(self, csv_path: str):
        df = (
            self._spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(csv_path)
        )
        for col_name in df.columns:
            clean_name = (
                col_name.replace("Dimension.", "")
                .replace("Column.", "")
                .replace("DimensionAttribute.", "")
            )
            df = df.withColumnRenamed(col_name, clean_name)
        df = df.withColumn("date_data", df["DATE"])
        dates = [row["DATE"] for row in df.select("DATE").distinct().collect()]
        dates_str = [d.strftime("%Y-%m-%d") for d in dates]
        self._logger.info(f"✅ Loaded {df.count()} rows for partition(s)={dates_str}")

        return df

    def batch_write_by_row_count(self, df, table_name):

        df = df.withColumn("tmp_id", monotonically_increasing_id())
        w = (
            Window.partitionBy("DATE")
            .orderBy("tmp_id")
            .rowsBetween(Window.unboundedPreceding, Window.currentRow)
        )
        df = df.withColumn("row_num", row_number().over(w) - 1).drop("tmp_id")
        date_values = [row["DATE"] for row in df.select("DATE").distinct().collect()]
        overall_processed = 0

        for date in date_values:
            group_df = df.filter(df["DATE"] == date)
            max_row_num = group_df.agg({"row_num": "max"}).collect()[0]["max(row_num)"]
            for start_idx in range(0, max_row_num + 1, self._batch_size):
                end_idx = min(start_idx + self._batch_size, max_row_num + 1)
                batch_df = group_df.filter(
                    (group_df.row_num >= start_idx) & (group_df.row_num < end_idx)
                ).drop("row_num")
                batch_count = batch_df.count()
                overall_processed += batch_count
                self._logger.info(
                    f"Writing data for DATE={date}, rows {start_idx} to {end_idx - 1} into {table_name}"
                )
                try:
                    self._write_to_delta_lake(batch_df, table_name)
                except Exception:
                    self._logger.exception(
                        f"Batch failed for DATE={date}, rows {start_idx}–{end_idx - 1}"
                    )
                    raise

        self._logger.info(f"ALL PARTITIONS: Total rows written: {overall_processed}")

    def sanitize_column_names(self, df):
        pattern = re.compile(r"\W")
        new_columns = [pattern.sub("", c.replace(" ", "_")) for c in df.columns]
        for old_col, new_col in zip(df.columns, new_columns):
            if old_col != new_col:
                df = df.withColumnRenamed(old_col, new_col)
        return df

    def _write_to_delta_lake(self, spark_df, table_name):
        self._logger.info(
            f"Sanitizing and writing DataFrame to Delta Lake table {table_name}"
        )
        sanitized_df = self.sanitize_column_names(spark_df)
        self._delta_lake.merge_into_table(
            source_df=sanitized_df, target_table=table_name
        )

    def _cleanup_job(self):
        directory_path = "Files/gam_exports"

        if mssparkutils.fs.exists(directory_path):
            mssparkutils.fs.rm(directory_path, recurse=True)
            self._logger.info(f"✅ Directory '{directory_path}' deleted successfully.")
        else:
            self._logger.info(f"Directory '{directory_path}' does not exist.")

    def load(
        self,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        report_type: str = "all",  # new
    ):
        """
        Main ETL runner with configurable date range and report selection.
        start_date / end_date: YYYY-MM-DD strings. If None, defaults to yesterday.
        report_type: 'historical', 'reach', 'historical_region', or 'all'
        """
        start_dt = (
            date.fromisoformat(start_date)
            if start_date
            else date.today() - timedelta(days=1)
        )
        end_dt = (
            date.fromisoformat(end_date)
            if end_date
            else date.today() - timedelta(days=1)
        )

        report_type = report_type.lower()

        self._logger.info("🚀 Starting GAM Reports Extraction")
        self._logger.info(f"Date range: {start_dt} to {end_dt}")
        self._logger.info(f"Running report type: {report_type}")

        if report_type in ("historical", "all"):
            hist_job = self._build_historical_report(
                start_dt, end_dt, ad_unit_view="HIERARCHICAL"
            )
            lakehouse_hist = self._download_report_csv(
                hist_job, (start_dt, end_dt), "historical"
            )
            try:
                hist_spark_df = self._load_csv_with_partition(lakehouse_hist)
                self.batch_write_by_row_count(hist_spark_df, self._table_hist)
            except Exception:
                self._quarantine_csv(lakehouse_hist, "historical")

        if report_type in ("historical_region", "all"):
            hist_region_job = self._build_historical_region_report(start_dt, end_dt)
            lakehouse_hist_region = self._download_report_csv(
                hist_region_job, (start_dt, end_dt), "historical_region"
            )
            try:
                hist_region_spark_df = self._load_csv_with_partition(
                    lakehouse_hist_region
                )
                self.batch_write_by_row_count(
                    hist_region_spark_df, self._table_hist_region
                )
            except Exception:
                self._quarantine_csv(lakehouse_hist_region, "historical_region")

        if report_type in ("reach", "all"):
            reach_job = self._build_reach_report(start_dt, end_dt)
            lakehouse_reach = self._download_report_csv(
                reach_job, (start_dt, end_dt), "reach"
            )
            try:
                reach_spark_df = self._load_csv_with_partition(lakehouse_reach)
                self.batch_write_by_row_count(reach_spark_df, self._table_reach)
            except Exception:
                self._quarantine_csv(lakehouse_reach, "reach")

        self._logger.info("Running Cleanup Job")
        self._cleanup_job()
        self._logger.info("✅ GAM Reports ETL Process Completed")

    def _quarantine_csv(self, lakehouse_csv_path: str, report_kind: str) -> str:
        """
        Copies the entire CSV into a failed folder in Lakehouse.
        """
        if not mssparkutils.fs.exists(self.failed_dir):
            mssparkutils.fs.mkdirs(self.failed_dir)

        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        base_name = Path(lakehouse_csv_path).name
        failed_name = f"{ts}__{report_kind}__{base_name}"
        failed_csv_path = f"{self.failed_dir}/{failed_name}"

        mssparkutils.fs.cp(lakehouse_csv_path, failed_csv_path)

        self._logger.error(f"❌ Entire CSV quarantined: {failed_csv_path}")
        return failed_csv_path


if __name__ == "__main__":
    from dotenv import load_dotenv

    load_dotenv()

    logging.basicConfig(
        stream=sys.stdout,
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    loader = GAMReportLoader(running_locally=True)
    loader.load(
        start_date=os.getenv("GAM_START_DATE"),
        end_date=os.getenv("GAM_END_DATE"),
        report_type=os.getenv("GAM_REPORT_TYPE", "all"),
    )
