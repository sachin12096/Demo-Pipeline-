import os
import json
import csv
import logging
import time
from datetime import datetime, timedelta, timezone
import requests
from simple_salesforce import Salesforce, SalesforceAuthenticationFailed
from requests.exceptions import RequestException

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler()]
)
logger = logging.getLogger(__name__)

class SalesforceExporter:
    MAX_RETRIES = 3
    BACKOFF_FACTOR = 2

    def __init__(self, tokens_path="sf_tokens.json", days_back=20, output_dir="."):
        self.tokens_path = tokens_path
        self.days_back = int(days_back)
        self.output_dir = output_dir
        self.access_token = None
        self.instance_url = None
        self.refresh_token = None
        self.client_id = None
        self.client_secret = None
        self.sf = None

        self._load_creds_from_file()

    def _load_creds_from_file(self):
        try:
            with open(self.tokens_path, "r") as f:
                tokens = json.load(f)
            required = ["access_token", "refresh_token", "client_id", "client_secret", "instance_url"]
            if not all(k in tokens for k in required):
                missing = ', '.join(set(required) - set(tokens))
                raise ValueError(f"Missing keys in credentials file: {missing}")
            self.access_token = tokens["access_token"]
            self.refresh_token = tokens["refresh_token"]
            self.client_id = tokens["client_id"]
            self.client_secret = tokens["client_secret"]
            self.instance_url = tokens["instance_url"]
        except Exception as e:
            logger.error(f"Could not load Salesforce credentials: {e}")
            raise

    def refresh_access_token(self):
        url = "https://login.salesforce.com/services/oauth2/token"
        payload = {
            "grant_type": "refresh_token",
            "client_id": self.client_id,
            "client_secret": self.client_secret,
            "refresh_token": self.refresh_token,
        }
        try:
            response = requests.post(url, data=payload, timeout=10)
            response.raise_for_status()
            data = response.json()
            self.access_token = data["access_token"]
            self.instance_url = data.get("instance_url", self.instance_url)
            self._update_token_file(self.access_token)
            logger.info("Access token refreshed and updated in JSON file.")
        except RequestException as e:
            logger.error(f"Failed to refresh access token: {e}")
            raise

    def _update_token_file(self, new_access_token):
        try:
            with open(self.tokens_path, "r") as f:
                tokens = json.load(f)
            tokens["access_token"] = new_access_token
            with open(self.tokens_path, "w") as f:
                json.dump(tokens, f, indent=2)
            logger.info("Token file updated with the new access token.")
        except Exception as e:
            logger.warning(f"Failed to update token file: {e}")

    def _init_salesforce_client(self):
        if not (self.access_token and self.instance_url):
            self.refresh_access_token()
        self.sf = Salesforce(instance_url=self.instance_url, session_id=self.access_token)

    def _refresh_and_reinit(self):
        logger.info("Refreshing Salesforce access token due to auth failure...")
        self.refresh_access_token()
        self._init_salesforce_client()

    def _salesforce_query_all(self, soql):
        attempt = 0
        while attempt < self.MAX_RETRIES:
            try:
                return self.sf.query_all(soql).get("records", [])
            except SalesforceAuthenticationFailed:
                self._refresh_and_reinit()
            except RequestException as e:
                logger.warning(f"Request error ({e}), attempt {attempt + 1}")
                time.sleep(self.BACKOFF_FACTOR ** attempt)
                attempt += 1
            except Exception as e:
                logger.error(f"Unexpected error with Salesforce query: {e}")
                break
        return []

    def fetch_opportunities(self, start_datetime, end_datetime):
        start_str = start_datetime.strftime("%Y-%m-%dT%H:%M:%SZ")
        end_str = end_datetime.strftime("%Y-%m-%dT%H:%M:%SZ")
        soql = (
            "SELECT Id, Name, Amount, CloseDate, StageName, Owner.Name, CreatedDate "
            f"FROM Opportunity WHERE CreatedDate >= '{start_str}' AND CreatedDate <= '{end_str}' "
            "ORDER BY CreatedDate DESC"
        )
        records = self._salesforce_query_all(soql)
        logger.info(f"Fetched {len(records)} opportunities.")
        return records

    def fetch_opportunity_products(self, opportunity_id):
        safe_id = opportunity_id.replace("'", "\\'")
        soql = (
            "SELECT Id, OpportunityId, Quantity, TotalPrice, PricebookEntry.Product2.Name "
            f"FROM OpportunityLineItem WHERE OpportunityId = '{safe_id}'"
        )
        return self._salesforce_query_all(soql)

    def export_to_csv(self, opportunities):
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        csv_path = os.path.join(self.output_dir, f"opportunity_products_{timestamp}.csv")
        with open(csv_path, mode="w", newline="", encoding="utf-8") as csvfile:
            writer = csv.writer(csvfile)
            writer.writerow([
                "Opportunity ID", "Opportunity Name", "Amount", "Close Date",
                "Stage", "Owner", "Product ID", "Product Name", "Quantity", "Total Price"
            ])
            for opp in opportunities:
                opp_id = opp.get("Id", "")
                opp_name = opp.get("Name", "")
                amount = opp.get("Amount", "")
                close_date = opp.get("CloseDate", "")
                stage = opp.get("StageName", "")
                owner = opp.get("Owner", {}).get("Name", "")
                products = self.fetch_opportunity_products(opp_id)
                if not products:
                    writer.writerow([
                        opp_id, opp_name, amount, close_date, stage, owner, "", "", "", ""
                    ])
                else:
                    for product in products:
                        writer.writerow([
                            opp_id, opp_name, amount, close_date, stage, owner,
                            product.get("Id", ""),
                            product.get("PricebookEntry", {}).get("Product2", {}).get("Name", ""),
                            product.get("Quantity", ""),
                            product.get("TotalPrice", "")
                        ])
        logger.info(f"CSV file written: {csv_path}")

    def run(self):
        self._init_salesforce_client()
        end_dt = datetime.now(timezone.utc)
        start_dt = end_dt - timedelta(days=self.days_back)
        logger.info(f"Fetching Opportunities: {start_dt} to {end_dt} UTC...")
        opportunities = self.fetch_opportunities(start_dt, end_dt)
        if opportunities:
            self.export_to_csv(opportunities)
        else:
            logger.info("No Opportunities found in the given date range.")

if __name__ == "__main__":
    try:
        import sys
        days_back = int(os.environ.get("DAYS_BACK", 1))
        output_dir = os.environ.get("OUTPUT_DIR", ".")
        exporter = SalesforceExporter(days_back=days_back, output_dir=output_dir)
        exporter.run()
    except Exception as e:
        logger.error(f"Fatal error: {e}")
