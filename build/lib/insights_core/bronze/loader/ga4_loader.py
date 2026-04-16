import json
import os
import sys
import time
import logging
from pathlib import Path
from importlib import resources
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Union

import pandas as pd
import yaml

from google.analytics.data_v1beta import BetaAnalyticsDataClient
from google.analytics.data_v1beta.types import (
    DateRange,
    Dimension,
    Filter,
    FilterExpression,
    Metric,
    OrderBy,
    RunReportRequest,
)
from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, lit
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from insights_core.utils.spark_builder import SparkBuilder
from insights_core.deltalake.delta_lake import DeltaLake


class GA4Loader:
    """
    Extract GA4 metrics for dashboard using configuration mapping
    Iterates through configured accounts/properties to pull dimensions level data
    """

    def __init__(
        self,
        ga4_client_id: Optional[str] = None,
        ga4_client_secret: Optional[str] = None,
        ga4_refresh_token: Optional[str] = None,
        accounts_config_path="insights_core/config/ga4/ga4_broadcast_med_config.json",
        metrics_config_path="insights_core/config/ga4/ga4_metrics_config.yml",
        running_locally=False,
        logger=None,
        api_batch_size=10000,
        batch_size=100000,
    ):
        """
        Initialize extractor with OAuth Credentials and configuration

        Args:
            ga4_client_id (str): Google Analytics 4 Client ID
            ga4_client_secret (str): Google Analytics 4 Client Secret
            ga4_refresh_token (str): Google Analytics 4 Refresh Token
            accounts_config_path (str): Path to GA4 configuration mapping file
            metrics_config_path (str): Path to GA4 metrics configuration file
            running_locally (bool): Whether to run locally or in a cluster environment
            logger (logging.Logger): Optional custom logger instance
        """
        self._scopes = ["https://www.googleapis.com/auth/analytics.readonly"]
        self._calls = {"oauth_refresh": 0, "data_api": 0}
        self._ga4_client_id = ga4_client_id
        self._ga4_client_secret = ga4_client_secret
        self._ga4_refresh_token = ga4_refresh_token
        self._accounts_config_path = Path(accounts_config_path)
        self._metrics_config_path = Path(metrics_config_path)
        self._logger = logger or logging.getLogger()
        self._credentials = self._load_credentials()
        self._config = self._load_accounts_config()
        self._client = BetaAnalyticsDataClient(credentials=self._credentials)
        self._load_metrics_config()
        self._spark = SparkBuilder(
            running_locally=running_locally, logger=self._logger
        ).create_session()
        self._delta_lake = DeltaLake(spark_session=self._spark, logger=self._logger)
        self._api_batch_size = api_batch_size
        self._batch_size = batch_size

    def _load_credentials(self) -> Credentials:
        """Create and refresh OAuth2 Credentials"""
        cfg = self._load_oauth_config()

        creds = Credentials(
            None,
            refresh_token=cfg["refresh_token"],
            token_uri="https://oauth2.googleapis.com/token",
            client_id=cfg["client_id"],
            client_secret=cfg["client_secret"],
            scopes=self._scopes,
        )

        # Refresh OAuth token
        creds.refresh(Request())
        self._calls["oauth_refresh"] += 1

        return creds

    def _load_oauth_config(self) -> dict:
        """Load OAuth configuration from init secrets"""
        if (
            not self._ga4_client_id
            or not self._ga4_client_secret
            or not self._ga4_refresh_token
        ):
            raise ValueError("OAuth credentials not provided. Exiting...")
        cfg = {
            "client_id": self._ga4_client_id,
            "client_secret": self._ga4_client_secret,
            "refresh_token": self._ga4_refresh_token,
        }
        return cfg

    def _load_accounts_config(self) -> dict:
        """Load GA4 configuration mapping"""
        if not self._accounts_config_path.exists():
            raise FileNotFoundError(
                f"File {self._accounts_config_path} not Found, Please fill in your account/property mappings."
            )

        return json.loads(self._accounts_config_path.read_text(encoding="utf-8"))

    def _load_metrics_config(self):
        """Load configuration from YAML file"""
        try:
            with open(self._metrics_config_path, "r") as file:
                config = yaml.safe_load(file)
            ga4_config = config.get("ga4_metrics_config", {})
            self._dashboard_metrics = ga4_config.get("base_metrics", [])
            self._base_dimensions = ga4_config.get("base_dimensions", [])
            self._traffic_dimensions = ga4_config.get("traffic_dimensions", [])
            self._geo_device_dimensions = ga4_config.get("geo_device_dimensions", [])

        except FileNotFoundError:
            self._logger.error(
                f"Config file {self._metrics_config_path} not found. Using default values."
            )
            self._set_default_metrics_config()
        except yaml.YAMLError as e:
            self._logger.error(f"Error parsing YAML file: {e}. Using default values.")
            self._set_default_metrics_config()

    def _set_default_metrics_config(self):
        """Fallback default metrics configuration"""
        self._dashboard_metrics = [
            "screenPageViews",
            "totalUsers",
            "sessions",
            "averageSessionDuration",
            "userEngagementDuration",
            "engagedSessions",
            "bounceRate",
            "newUsers",
            "conversions",
            "totalRevenue",
        ]
        self._base_dimensions = ["date", "pageTitle", "fullPageUrl"]
        self._traffic_dimensions = [
            "sessionDefaultChannelGroup",
            "sessionSource",
            "sessionMedium",
        ]
        self._geo_device_dimensions = [
            "country",
            "region",
            "deviceCategory",
            "operatingSystem",
            "browser",
        ]

    def _process_property(
        self, property_id: str, start_date: str, end_date: str
    ) -> dict:
        """Process comprehensive date-level data for a single property with batch processing"""

        base_dimensions = [
            Dimension(name=dim_name) for dim_name in self._base_dimensions
        ]
        metrics = [Metric(name=metric) for metric in self._dashboard_metrics]

        # Process geo-device breakdown in batches
        geo_device_dimensions = base_dimensions + [
            Dimension(name=dim) for dim in self._geo_device_dimensions
        ]

        self._process_data_type_in_batches(
            property_id=property_id,
            dimensions=base_dimensions,
            metrics=metrics,
            start_date=start_date,
            end_date=end_date,
            data_type="base_metrics",
            property_name=self._get_property_name_by_id(property_id),
            account_name=self._get_account_name_by_property_id(property_id),
            account_id=self._get_account_id_by_property_id(property_id),
        )

        self._process_data_type_in_batches(
            property_id=property_id,
            dimensions=geo_device_dimensions,
            metrics=metrics,
            start_date=start_date,
            end_date=end_date,
            data_type="geo_device_breakdown",
            property_name=self._get_property_name_by_id(property_id),
            account_name=self._get_account_name_by_property_id(property_id),
            account_id=self._get_account_id_by_property_id(property_id),
        )

        return {"status": "processed_in_batches"}

    def _get_property_name_by_id(self, property_id: str) -> str:
        """Get property name by property ID"""
        for account_name, account_config in self._config["accounts"].items():
            if property_id in account_config["properties"]:
                return account_config["properties"][property_id]["property_name"]
        return ""

    def _get_account_name_by_property_id(self, property_id: str) -> str:
        """Get account name by property ID"""
        for account_name, account_config in self._config["accounts"].items():
            if property_id in account_config["properties"]:
                return account_name
        return ""

    def _get_account_id_by_property_id(self, property_id: str) -> str:
        """Get account ID by property ID"""
        for account_name, account_config in self._config["accounts"].items():
            if property_id in account_config["properties"]:
                return account_config["account_id"]
        return ""

    def _process_data_type_in_batches(
        self,
        property_id: str,
        dimensions: list,
        metrics: list,
        start_date: str,
        end_date: str,
        data_type: str,
        property_name: str,
        account_name: str,
        account_id: str,
    ):
        """Process a specific data type (base_metrics, geo_device, etc.) in batches"""
        offset = 0
        batch_number = 1
        batch_data = {
            "data": [],
            "totals": {},
            "row_count": 0,
        }
        while True:
            # Step 1: Pull an API batch of data from GA4
            api_batch_data = self._get_single_batch_from_ga4(
                property_id=property_id,
                dimensions=dimensions,
                metrics=metrics,
                start_date=start_date,
                end_date=end_date,
                limit=self._api_batch_size,
                offset=offset,
            )

            # Step 2: Merge the API batch data into the current batch
            batch_data = self._merge_processed_response_dicts(
                batch_data, api_batch_data
            )

            # Step 3: Check if the batch is complete (means we're ready to write it to the delta lake)
            if (
                batch_data.get("row_count") >= self._batch_size
                or api_batch_data.get("row_count") < self._api_batch_size
            ):
                self._filter_and_flush_batch_to_delta_lake(
                    account_id,
                    account_name,
                    batch_data,
                    batch_number,
                    data_type,
                    property_id,
                    property_name,
                )
                batch_number += 1
                batch_data = {
                    "data": [],
                    "totals": {},
                    "row_count": 0,
                }

            # Step 4: Check if we need to continue fetching more data
            if api_batch_data.get("row_count") < self._api_batch_size:
                self._logger.info(
                    f"No more data to process for property {property_id} - {data_type}"
                )
                break

            offset += self._api_batch_size
            time.sleep(0.1)  # Rate limiting

    def _filter_and_flush_batch_to_delta_lake(
        self,
        account_id,
        account_name,
        batch_data,
        batch_number,
        data_type,
        property_id,
        property_name,
    ):
        # Step 2: Load to pandas DF and do filtering
        filtered_dfs_by_publication = self._process_batch_to_pandas_and_filter(
            batch_data=batch_data,
            property_id=property_id,
            property_name=property_name,
            account_name=account_name,
            account_id=account_id,
        )
        # Step 3: Load to Spark DF and Write to Delta Lake
        total_rows_written = 0
        for publication_data in filtered_dfs_by_publication:
            if not publication_data.empty:
                total_rows_written += len(publication_data)
                self._write_batch_to_delta_lake(publication_data, data_type)

        self._logger.info(
            f"Batch {batch_number} processed for property {property_id} - {data_type}; rows_written={total_rows_written}"
        )

    def _get_single_batch_from_ga4(
        self,
        property_id: str,
        dimensions: list,
        metrics: list,
        start_date: str,
        end_date: str,
        limit: int,
        offset: int,
    ) -> dict:
        """Get a single batch of data from GA4"""

        request = RunReportRequest(
            property=f"properties/{property_id}",
            dimensions=dimensions,
            metrics=metrics,
            date_ranges=[DateRange(start_date=start_date, end_date=end_date)],
            order_bys=[
                OrderBy(dimension=OrderBy.DimensionOrderBy(dimension_name="date"))
            ],
            limit=limit,
            offset=offset,
        )

        response = self._client.run_report(request)
        self._calls["data_api"] += 1

        return self._process_response(response)

    def _process_batch_to_pandas_and_filter(
        self,
        batch_data: dict,
        property_id: str,
        property_name: str,
        account_name: str,
        account_id: str,
    ) -> List[pd.DataFrame]:
        """Convert batch data to pandas DataFrame and apply filtering per publication"""

        if not batch_data["data"]:
            return []

        # Get property configuration
        property_config = None
        for account_config in self._config["accounts"].values():
            if property_id in account_config["properties"]:
                property_config = account_config["properties"][property_id]
                break

        if not property_config:
            return []

        # Create base DataFrame from batch data
        base_df = pd.DataFrame(batch_data["data"])

        # Add metadata columns
        base_df["account_id"] = account_id
        base_df["account_name"] = account_name
        base_df["property_id"] = property_id
        base_df["property_name"] = property_name

        filtered_dfs = []

        # Create URL patterns for exclusion
        url_patterns_to_exclude = [
            pub["url_pattern"] for pub in property_config["publications"]
        ]
        exclude_pattern = "|".join(url_patterns_to_exclude)

        # Filter for each publication
        for pub_info in property_config["publications"]:
            pub_df = base_df.copy()

            # Add publication-specific metadata
            pub_df["business_unit"] = pub_info.get("business_unit")
            pub_df["publication"] = pub_info.get("publication")
            pub_df["url_pattern"] = pub_info.get("url_pattern")
            pub_df["measurement_id"] = pub_info.get("measurement_id")

            # Apply URL filtering
            filtered_df = self._filter_df_on_url_pattern(
                pub_df,
                exclude_pattern,
                pub_info.get("url_pattern"),
                pub_info.get("suppress_url_pattern", None),
            )

            if not filtered_df.empty:
                filtered_dfs.append(filtered_df)

        return filtered_dfs

    def _write_batch_to_delta_lake(self, pandas_df: pd.DataFrame, data_type: str):
        """Convert pandas DF to Spark DF and write to Delta Lake"""

        # Convert pandas to Spark DataFrame
        spark_df = self._spark.createDataFrame(pandas_df)

        # Map data type to table name
        tables_mapping = {
            "base_metrics": "ga4_base_metrics",
            "traffic_sources": "ga4_traffic_sources_metrics",
            "geo_device_breakdown": "ga4_geo_device_metrics",
        }

        table_name = tables_mapping.get(data_type)
        if not table_name:
            self._logger.warning(f"Unknown data type: {data_type}")
            return

        # Write to Delta Lake
        self._delta_lake.merge_into_table(source_df=spark_df, target_table=table_name)

    def _extract_and_load_data(self, start_date: str, end_date: str) -> dict:
        """
        Iterates over the accounts and property configs
        Extract dashboard data in batches
        Loads the batch data into deltalake and repeats
        """

        self._logger.info("Starting batch processing for all accounts and properties")

        # Iterate through all configured accounts
        for account_name, account_config in self._config["accounts"].items():
            self._logger.info(f"Processing account: {account_name}")

            # Iterate through all properties in the account
            for property_id, property_config in account_config["properties"].items():
                self._logger.info(
                    f"Processing property: {property_id} - {property_config['property_name']}"
                )

                try:
                    # Process property data in batches
                    self._process_property(
                        property_id=property_id,
                        start_date=start_date,
                        end_date=end_date,
                    )

                except Exception as e:
                    self._logger.error(
                        f"Error processing property {property_id}: {str(e)}"
                    )

        return {"status": "batch_processing_complete"}

    def _filter_df_on_url_pattern(
        self, base_df, exclude_pattern, url_pattern, suppress_url_pattern=None
    ):
        if url_pattern == "__OTHER__":
            base_df = base_df[
                ~base_df["fullPageUrl"].str.contains(
                    exclude_pattern, case=False, na=False
                )
            ]
        elif url_pattern:
            base_df = base_df[
                base_df["fullPageUrl"].str.contains(url_pattern, case=False, na=False)
            ]
        if suppress_url_pattern:
            base_df = base_df[
                ~base_df["fullPageUrl"].str.contains(
                    suppress_url_pattern, case=False, na=False
                )
            ]
        return base_df

    def _process_response(self, response) -> dict:
        """Process GA4 API response into structured data"""

        if not response.rows:
            return {"data": [], "totals": {}, "row_count": 0}

        # Extract dimension headers
        dimension_headers = [header.name for header in response.dimension_headers]

        # Extract metric headers
        metric_headers = [header.name for header in response.metric_headers]

        # Process rows
        processed_rows = []
        for row in response.rows:
            row_data = {}

            # Add dimensions
            for i, dim_value in enumerate(row.dimension_values):
                row_data[dimension_headers[i]] = dim_value.value

            # Add metrics
            for i, metric_value in enumerate(row.metric_values):
                row_data[metric_headers[i]] = (
                    float(metric_value.value) if metric_value.value else 0.0
                )

            processed_rows.append(row_data)

        # Calculate totals if available
        totals = {}
        if response.totals:
            for i, total in enumerate(response.totals[0].metric_values):
                totals[metric_headers[i]] = float(total.value) if total.value else 0.0

        return {
            "data": processed_rows,
            "totals": totals,
            "row_count": len(processed_rows),
        }

    def _merge_processed_response_dicts(self, resp1, resp2):
        """Merge two processed response dictionaries"""
        merged_data = resp1.get("data") + resp2.get("data")
        merged_totals = {**resp1.get("totals"), **resp2.get("totals")}
        merged_row_count = resp1.get("row_count") + resp2.get("row_count")

        return {
            "data": merged_data,
            "totals": merged_totals,
            "row_count": merged_row_count,
        }

    def load(
        self,
        start_date=(datetime.now() - timedelta(days=3)).strftime("%Y-%m-%d"),
        end_date=datetime.now().strftime("%Y-%m-%d"),
    ):
        try:
            self._logger.info(
                "Starting GA4 dashboard data extraction with batch processing..."
            )
            self._logger.info(
                f"Config loaded: {len(self._config['accounts'])} accounts configured"
            )
            self._logger.info(f"Batch size configured: {self._batch_size}")
            self._logger.info(f"Extracting data from {start_date} to {end_date}")

            # Process all data in batches
            self._extract_and_load_data(start_date=start_date, end_date=end_date)

            # Summary
            total_properties = sum(
                len(account_config["properties"])
                for account_config in self._config["accounts"].values()
            )

            self._logger.info("\nBatch Processing Summary:")
            self._logger.info(f"Total Accounts: {len(self._config['accounts'])}")
            self._logger.info(f"Total Properties: {total_properties}")
            self._logger.info(f"Batch Size: {self._batch_size}")
            self._logger.info(f"Total API Calls: {sum(self._calls.values())}")
            self._logger.info(f"Date Range: {start_date} to {end_date}")

        except FileNotFoundError as e:
            self._logger.error(f"Configuration Error: {e}")
        except Exception as e:
            self._logger.error(f"Extraction Error: {e}")


if __name__ == "__main__":
    from dotenv import load_dotenv

    load_dotenv()

    logging.basicConfig(
        stream=sys.stdout,
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    ga4_loader = GA4Loader(
        ga4_client_id=os.getenv("GA4_CLIENT_ID"),
        ga4_client_secret=os.getenv("GA4_CLIENT_SECRET"),
        ga4_refresh_token=os.getenv("GA4_REFRESH_TOKEN"),
        running_locally=True,
        metrics_config_path="insights_core/config/ga4/ga4_metrics_config.yml",
        accounts_config_path="insights_core/config/ga4/ga4_ada_config.json",
        api_batch_size=10000,
    )
    ga4_loader.load(start_date="2025-08-10", end_date="2025-08-18")
