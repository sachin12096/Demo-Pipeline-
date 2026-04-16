from datetime import date, timedelta
from typing import List, Optional, Union, Tuple
import yaml
import os
from pathlib import Path
import pandas as pd
from googleads import ad_manager


class GAMLoader:
    """
    Extract and load Google Ad Manager (GAM) reports into Delta Lake.
    Supports 'historical' performance reports and 'reach' reports.
    """

    def __init__(
            self,
            credentials_path: str,
            metrics_config_path: str = "gam_metrics_config.yaml",
            table_hist: str = "gam_report_historical",
            table_reach: str = "gam_report_reach",
            local_download_dir: str = "/tmp/gam_download",
    ):
        self._credentials_path = credentials_path
        self._metrics_config_path = metrics_config_path
        self._table_hist = table_hist
        self._table_reach = table_reach
        self._local_download_dir = local_download_dir
        self._credentials = self._load_credentials(credentials_path)
        self._gam_client = self._load_gam_client()
        self._load_metrics_config()
        self._ensure_local_dir()

    def _load_credentials(self, yaml_path: str) -> dict:
        with open(yaml_path, "r") as f:
            config = yaml.safe_load(f)
        if "ad_manager" not in config:
            raise ValueError("Missing 'ad_manager' section in YAML file.")
        print(f"✅ Credentials loaded from {yaml_path}")
        return config["ad_manager"]

    def _ensure_local_dir(self):
        os.makedirs(self._local_download_dir, exist_ok=True)

    def _load_metrics_config(self):
        """Load GAM metrics and dimensions from YAML config, else use defaults."""
        try:
            with open(self._metrics_config_path, "r") as file:
                config = yaml.safe_load(file) or {}
            gam_cfg = config.get("gam_config", {})

            self.HISTORICAL_DIMENSIONS = gam_cfg.get("historical_dimensions", None)
            self.HISTORICAL_COLUMNS = gam_cfg.get("historical_columns", None)
            self.REACH_DIMENSIONS = gam_cfg.get("reach_dimensions", None)
            self.REACH_COLUMNS = gam_cfg.get("reach_columns", None)

            # If any are missing, fallback to defaults
            if not all([self.HISTORICAL_DIMENSIONS, self.HISTORICAL_COLUMNS,
                        self.REACH_DIMENSIONS, self.REACH_COLUMNS]):
                print("⚠️ Incomplete YAML config — falling back to defaults.")
                self._set_default_metrics_config()
            else:
                print(f"✅ Metrics config loaded from {self._metrics_config_path}")

        except FileNotFoundError:
            print(f"⚠️ Config file {self._metrics_config_path} not found.")
            self._set_default_metrics_config()
        except yaml.YAMLError as e:
            print(f"⚠️ YAML parsing error in {self._metrics_config_path}: {e}")
            self._set_default_metrics_config()

    def _set_default_metrics_config(self):
        """Fallback default metrics/dimensions if YAML config is unavailable or broken."""

        # Historical report defaults
        self.HISTORICAL_DIMENSIONS = [
            "DATE",
            "AD_UNIT_NAME",
            "TOP_LEVEL_AD_UNIT_NAME",
            "COUNTRY_NAME",
            "REGION_NAME",
            "LINE_ITEM_NAME",
            "PLACEMENT_NAME",
            "MONTH_AND_YEAR",
        ]
        self.HISTORICAL_COLUMNS = [
            "AD_SERVER_IMPRESSIONS",
            "AD_SERVER_CLICKS",
            "AD_SERVER_WITHOUT_CPD_AVERAGE_ECPM",
            "AD_SERVER_CTR",
            "AD_SERVER_CPM_AND_CPC_REVENUE",
        ]

        # Reach report defaults
        self.REACH_DIMENSIONS = [
            "MONTH_AND_YEAR",
            "COUNTRY_NAME",
            "DATE",
            "LINE_ITEM_NAME",
            "ORDER_NAME",
            "PLACEMENT_NAME",
        ]
        self.REACH_COLUMNS = [
            "UNIQUE_REACH",
            "UNIQUE_REACH_IMPRESSIONS",
            "UNIQUE_REACH_FREQUENCY",
        ]

        print("⚠️ Using default GAM metrics/dimensions configuration.")

    def _load_gam_client(self):
        client = ad_manager.AdManagerClient.LoadFromStorage(self._credentials_path)
        print("✅ GAM client loaded")
        return client

    @staticmethod
    def _date_to_dict(d: date) -> dict:
        """Convert date object to GAM API date dictionary format."""
        return {"year": d.year, "month": d.month, "day": d.day}

    def _build_historical_report(self, single_date: date, ad_unit_view: Optional[str] = None) -> dict:
        report_query = {
            "dimensions": self.HISTORICAL_DIMENSIONS,
            "columns": self.HISTORICAL_COLUMNS,
            "dateRangeType": "CUSTOM_DATE",
            "startDate": self._date_to_dict(single_date),
            "endDate": self._date_to_dict(single_date),
            "timeZoneType": "PUBLISHER",
        }
        if ad_unit_view:
            report_query["adUnitView"] = ad_unit_view
        return {"reportQuery": report_query}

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
            date_or_range: Union[date, Tuple[date, date]],
            report_kind: str
    ) -> Tuple[Path, str]:
        """Run GAM report job, download CSV locally, and copy to Lakehouse."""
        if report_kind == "historical":
            date_str = date_or_range.isoformat()
            filename = f"gam_hist_{date_str}.csv"
            partition = f"date_data={date_str}"
        else:
            start_date, end_date = date_or_range
            date_str = f"{start_date.isoformat()}_to_{end_date.isoformat()}"
            filename = f"gam_reach_{date_str}.csv"
            partition = f"date_range={date_str}"

        local_path = Path(self._local_download_dir) / filename

        downloader = self._gam_client.GetDataDownloader()
        job_id = downloader.WaitForReport(report_job)
        with open(local_path, "wb") as fh:
            downloader.DownloadReportToFile(job_id, "CSV", fh, use_gzip_compression=False)

        print(f"✅ Report downloaded: {local_path}")

        return local_path, partition

    def _load_csv_with_partition(self, csv_path: Path, partition_value: str) -> pd.DataFrame:
        """Load CSV file into Pandas DataFrame and add partition column."""
        df = pd.read_csv(csv_path)
        df.columns = [col.replace('Dimension.', '').replace('Column.', '') for col in df.columns]
        df["partition"] = partition_value
        print(f"✅ Loaded {len(df)} rows for partition={partition_value}")
        df.head()
        return df


    def load(self):
        """Main runner: extracts historical & reach GAM data, saves to Delta Lake."""
        print("🚀 Starting GAM Reports Extraction...")

        # Historical data
        hist_date = date.today() - timedelta(days=1)
        hist_job = self._build_historical_report(hist_date, ad_unit_view="HIERARCHICAL")
        local_hist, _ = self._download_report_csv(hist_job, hist_date, "historical")
        self._load_csv_with_partition(local_hist, hist_date.isoformat())

        # Reach data
        reach_end = date.today() - timedelta(days=1)
        reach_start = reach_end - timedelta(days=10)
        reach_job = self._build_reach_report(reach_start, reach_end)
        local_reach, _ = self._download_report_csv(reach_job, (reach_start, reach_end), "reach")
        self._load_csv_with_partition(local_reach, f"{reach_start.isoformat()}_to_{reach_end.isoformat()}")

        print("✅ GAM Reports ETL Process Completed")


if __name__ == "__main__":
    loader = GAMLoader(credentials_path="googleads.yaml")
    loader.load()
