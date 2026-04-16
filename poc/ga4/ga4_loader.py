import pandas as pd
import yaml
from google.analytics.data_v1beta import BetaAnalyticsDataClient
from google.analytics.data_v1beta.types import (
    RunReportRequest,
    Dimension,
    Metric,
    DateRange,
    FilterExpression,
    Filter,
    OrderBy
)
from google.oauth2.credentials import Credentials
from google.auth.transport.requests import Request
from datetime import datetime, timedelta
from pathlib import Path
import json
from typing import Dict, List, Optional, Union, Any
import time
import os


class GA4Loader:
    """
    Extract GA4 metrics for dashboard using configuration mapping
    Iterates through configured accounts/properties to pull dimensions level data
    """

    def __init__(self, oauth_secrets_path="client_secret.json", accounts_config_path="ga4_accounts_config.json",
                 metrics_config_path="ga4_metrics_config.json"):
        """
        Initialize extractor with OAuth Credentials and configuration

        Args:
            oauth_secrets_path (str): Path to OAuth secrets JSON file
            accounts_config_path (str): Path to GA4 configuration mapping file
        """
        self._secrets_path = Path(oauth_secrets_path)
        self._scopes = ["https://www.googleapis.com/auth/analytics.readonly"]
        self._calls = {"oauth_refresh": 0, "data_api": 0}
        self._accounts_config_path = Path(accounts_config_path)
        self._metrics_config_path = Path(metrics_config_path)
        self._credentials = self._load_credentials()
        self._client = BetaAnalyticsDataClient(credentials=self._credentials)
        self._config = self._load_accounts_config()
        self._load_metrics_config()

    def _load_oauth_config(self) -> dict:
        """Load OAuth configuration from secrets file"""
        if not self._secrets_path.exists():
            print(
                f"Missing {self._secrets_path}. Create it with: client_id, client_secret, refresh_token"
            )

        cfg = json.loads(self._secrets_path.read_text(encoding="utf-8"))

        for key in ("client_id", "client_secret", "refresh_token"):
            if not cfg.get(key):
                raise ValueError(f"{key} is missing in {self._secrets_path}")

        return cfg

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

    def _load_accounts_config(self) -> dict:
        """Load GA4 configuration mapping"""
        if not self._accounts_config_path.exists():
            raise FileNotFoundError(
                f"Created template _config at {self._accounts_config_path}. Please fill in your account/property mappings."
            )

        return json.loads(self._accounts_config_path.read_text(encoding="utf-8"))

    def _get_property_data(self, property_id: str, start_date: str, end_date: str) -> dict:
        """Get comprehensive date-level data for a single property with pagination"""

        base_dimensions = [Dimension(name="date"), Dimension(name="pageTitle"), Dimension(name="fullPageUrl")]
        metrics = [Metric(name=metric) for metric in self.DASHBOARD_METRICS]

        # Get base metrics by date with pagination
        base_data = self._get_paginated_data(
            property_id=property_id,
            dimensions=base_dimensions,
            metrics=metrics,
            start_date=start_date,
            end_date=end_date
        )

        property_data = {
            "property_id": property_id,
            "date_range": {"start": start_date, "end": end_date},
            "base_metrics": base_data
        }

        # Continue with other data extractions...
        traffic_data = self._get_paginated_data(
            property_id=property_id,
            dimensions=base_dimensions + [Dimension(name=dim) for dim in self.TRAFFIC_DIMENSIONS],
            metrics=metrics,
            start_date=start_date,
            end_date=end_date
        )
        property_data["traffic_sources"] = traffic_data

        device_data = self._get_paginated_data(
            property_id=property_id,
            dimensions=base_dimensions + [Dimension(name=dim) for dim in self.GEO_DEVICE_DIMENSIONS],
            metrics=metrics,
            start_date=start_date,
            end_date=end_date
        )
        property_data["geo_device_breakdown"] = device_data

        return property_data

    def _get_paginated_data(self, property_id: str, dimensions: list, metrics: list,
                            start_date: str, end_date: str) -> dict[str, list[Any]]:
        """Get all data with pagination"""
        all_rows = []
        offset = 0
        limit = 10000

        while True:
            request = RunReportRequest(
                property=f"properties/{property_id}",
                dimensions=dimensions,
                metrics=metrics,
                date_ranges=[DateRange(start_date=start_date, end_date=end_date)],
                order_bys=[OrderBy(dimension=OrderBy.DimensionOrderBy(dimension_name="date"))],
                limit=limit,
                offset=offset
            )

            response = self._client.run_report(request)
            self._calls["data_api"] += 1

            # Process this batch - extract the 'data' key from the dict
            batch_response = self._process_response(response)
            batch_data = batch_response['data']
            all_rows.extend(batch_data)

            # Check if we got fewer rows than requested (means we're done)
            if len(batch_data) < limit:
                break

            # Move to next batch
            offset += limit

            # Add delay for rate limiting
            time.sleep(0.1)

            # Optional: Add progress logging
            print(f"    Retrieved {len(all_rows)} rows so far...")

        return {"data": all_rows}

    def _extract_data(self,
                      start_date: str,
                      end_date: str) -> dict:
        """
        Extract dashboard data for all configured accounts and properties

        Args:
            start_date (str): Start date in YYYY-MM-DD format
            end_date (str): End date in YYYY-MM-DD format

        Returns:
            dict: Complete dashboard dataset
        """

        dashboard_data = {
            "metadata": {
                "extraction_date": datetime.now().isoformat(),
                "date_range": {"start": start_date, "end": end_date},
                "config_file": str(self._accounts_config_path),
                "api_calls_start": dict(self._calls)
            },
            "accounts": {}
        }

        # Iterate through all configured accounts
        for account_name, account_config in self._config["accounts"].items():
            print(f"Processing account: {account_name}")

            account_data = {
                "account_id": account_config["account_id"],
                "account_name": account_name,
                "properties": {}
            }

            # Iterate through all properties in the account
            for property_id, property_config in account_config["properties"].items():
                print(f"  Processing property: {property_id} - {property_config['property_name']}")

                try:
                    # Get property data
                    property_data = self._get_property_data(
                        property_id=property_id,
                        start_date=start_date,
                        end_date=end_date
                    )

                    # Add publication mappings to property data
                    property_data["property_name"] = property_config["property_name"]
                    property_data["publications"] = property_config["publications"]

                    account_data["properties"][property_id] = property_data

                    # print(f"    ✓ Extracted {property_data['base_metrics']['row_count']} date records")

                except Exception as e:
                    print(f"    ✗ Error extracting property {property_id}: {str(e)}")
                    account_data["properties"][property_id] = {
                        "error": str(e),
                        "property_name": property_config["property_name"],
                        "publications": property_config["publications"]
                    }

            dashboard_data["accounts"][account_name] = account_data

        # Add final API call counts
        dashboard_data["metadata"]["api_calls_final"] = dict(self._calls)
        dashboard_data["metadata"]["total_api_calls"] = sum(self._calls.values())

        return dashboard_data

    def _load_to_csv(self, dashboard_data: dict, output_dir: str = "csv_exports") -> List[str]:
        """Export dashboard data to CSV files for easier analysis"""

        os.makedirs(output_dir, exist_ok=True)
        exported_files = []

        for account_name, account_data in dashboard_data["accounts"].items():
            account_safe_name = account_name.replace(" ", "_").replace("-", "_")

            for property_id, property_data in account_data["properties"].items():
                if "error" in property_data:
                    continue

                property_name_safe = property_data["property_name"].replace(" ", "_").replace("/", "_").replace(":", "")

                url_patterns_to_exclude = [pub["url_pattern"] for pub in property_data["publications"]]
                exclude_pattern = '|'.join(url_patterns_to_exclude)

                # For each publication in this property, create separate rows
                for pub_info in property_data["publications"]:
                    pub_safe_name = pub_info["publication"].replace(" ", "_").replace("/", "_").replace(":", "")

                    # Export base metrics for this publication
                    if property_data["base_metrics"]["data"]:
                        base_df = pd.DataFrame(property_data["base_metrics"]["data"])

                        # Add metadata columns for this specific publication
                        base_df["account_id"] = account_data["account_id"]
                        base_df["account_name"] = account_name
                        base_df["property_id"] = property_id
                        base_df["property_name"] = property_data["property_name"]
                        base_df["business_unit"] = pub_info["business_unit"]
                        base_df["publication"] = pub_info["publication"]
                        base_df["url_pattern"] = pub_info["url_pattern"]
                        base_df["measurement_id"] = pub_info["measurement_id"]

                        base_df = self._filter_df_on_url_pattern(base_df, exclude_pattern, pub_info)

                        base_file = f"{output_dir}/{account_safe_name}_{property_id}_{property_name_safe}_{pub_safe_name}_base_metrics.csv"
                        base_df.to_csv(base_file, index=False)
                        exported_files.append(base_file)

                    # Export traffic sources for this publication
                    if "traffic_sources" in property_data and property_data["traffic_sources"]["data"]:
                        traffic_df = pd.DataFrame(property_data["traffic_sources"]["data"])
                        traffic_df["account_id"] = account_data["account_id"]
                        traffic_df["account_name"] = account_name
                        traffic_df["property_id"] = property_id
                        traffic_df["property_name"] = property_data["property_name"]
                        traffic_df["business_unit"] = pub_info["business_unit"]
                        traffic_df["publication"] = pub_info["publication"]
                        traffic_df["url_pattern"] = pub_info["url_pattern"]
                        traffic_df["measurement_id"] = pub_info["measurement_id"]

                        traffic_df = self._filter_df_on_url_pattern(traffic_df, exclude_pattern, pub_info)

                        traffic_file = f"{output_dir}/{account_safe_name}_{property_id}_{property_name_safe}_{pub_safe_name}_traffic_sources.csv"
                        traffic_df.to_csv(traffic_file, index=False)
                        exported_files.append(traffic_file)

                    # Export geographical-device breakdown for this publication
                    if "geo_device_breakdown" in property_data and property_data["geo_device_breakdown"]["data"]:
                        geo_df = pd.DataFrame(property_data["geo_device_breakdown"]["data"])
                        geo_df["account_id"] = account_data["account_id"]
                        geo_df["account_name"] = account_name
                        geo_df["property_id"] = property_id
                        geo_df["property_name"] = property_data["property_name"]
                        geo_df["business_unit"] = pub_info["business_unit"]
                        geo_df["publication"] = pub_info["publication"]
                        geo_df["url_pattern"] = pub_info["url_pattern"]
                        geo_df["measurement_id"] = pub_info["measurement_id"]

                        geo_df = self._filter_df_on_url_pattern(geo_df, exclude_pattern, pub_info)

                        geo_file = f"{output_dir}/{account_safe_name}_{property_id}_{property_name_safe}_{pub_safe_name}_geo_device_breakdown.csv"
                        geo_df.to_csv(geo_file, index=False)
                        exported_files.append(geo_file)

        return exported_files

    def _filter_df_on_url_pattern(self, base_df, exclude_pattern, pub_info):
        if pub_info["url_pattern"] == "__OTHER__":
            base_df = base_df[~base_df["fullPageUrl"].str.contains(exclude_pattern, case=False, na=False)]
        elif pub_info["url_pattern"]:
            base_df = base_df[base_df["fullPageUrl"].str.contains(pub_info["url_pattern"], case=False, na=False)]
        return base_df

    def _process_response(self, response) -> dict:
        """Process GA4 API response into structured data"""

        if not response.rows:
            return {'data': [], 'totals': {}, 'row_count': 0}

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
                row_data[metric_headers[i]] = float(metric_value.value) if metric_value.value else 0.0

            processed_rows.append(row_data)

        # Calculate totals if available
        totals = {}
        if response.totals:
            for i, total in enumerate(response.totals[0].metric_values):
                totals[metric_headers[i]] = float(total.value) if total.value else 0.0

        return {
            'data': processed_rows,
            'totals': totals,
            'row_count': len(processed_rows)
        }

    def _load_metrics_config(self):
        """Load configuration from YAML file"""
        try:
            with open(self._metrics_config_path, 'r') as file:
                config = yaml.safe_load(file)
            ga4_config = config.get('ga4_config', {})
            self.DASHBOARD_METRICS = ga4_config.get('dashboard_metrics', [])
            self.TRAFFIC_DIMENSIONS = ga4_config.get('traffic_dimensions', [])
            self.GEO_DEVICE_DIMENSIONS = ga4_config.get('geo_device_dimensions', [])

        except FileNotFoundError:
            print(f"Config file {self._metrics_config_path} not found. Using default values.")
            self._set_default_metrics_config()
        except yaml.YAMLError as e:
            print(f"Error parsing YAML file: {e}. Using default values.")
            self._set_default_metrics_config()

    def _set_default_metrics_config(self):
        """Fallback default metrics configuration"""
        self.DASHBOARD_METRICS = [
            "screenPageViews", "totalUsers", "sessions",
            "averageSessionDuration", "userEngagementDuration",
            "engagedSessions", "bounceRate", "newUsers",
            "conversions", "totalRevenue"
        ]
        self.TRAFFIC_DIMENSIONS = [
            "sessionDefaultChannelGroup", "sessionSource", "sessionMedium"
        ]
        self.GEO_DEVICE_DIMENSIONS = [
            "country", "region", "deviceCategory", "operatingSystem", "browser"
        ]

    def load(self, start_date=(datetime.now() - timedelta(days=3)).strftime("%Y-%m-%d"), end_date=datetime.now().strftime("%Y-%m-%d")):
        try:
            print("Starting GA4 dashboard data extraction...")
            print(f"Config loaded: {len(self._config['accounts'])} accounts configured")

            print(f"Extracting data from {start_date} to {end_date}")

            dashboard_data = self._extract_data(
                start_date=start_date,
                end_date=end_date
            )

            csv_files = self._load_to_csv(dashboard_data)
            print(f"Loaded {len(csv_files)} CSV files to csv_exports/")

            # Print summary
            total_properties = sum(
                len(account_data["properties"])
                for account_data in dashboard_data["accounts"].values()
            )

            print("\nExtraction Summary:")
            print(f"  Total Accounts: {len(dashboard_data['accounts'])}")
            print(f"  Total Properties: {total_properties}")
            print(f"  Total API Calls: {dashboard_data['metadata']['total_api_calls']}")
            print(f"  Date Range: {start_date} to {end_date}")

        except FileNotFoundError as e:
            print(f"Configuration Error: {e}")
            print("Please fill in the generated _config template with your account/property details.")
        except Exception as e:
            print(f"Extraction Error: {e}")


if __name__ == "__main__":
    loader = GA4Loader(
        oauth_secrets_path="client_secret.json",
        accounts_config_path="ga4_broadcast_med_config.json",
        metrics_config_path="ga4_metrics_config.json"
    )
    loader.load()
