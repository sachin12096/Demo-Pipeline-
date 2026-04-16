import json
import logging
import os
from dataclasses import dataclass
from typing import Dict, List, Optional
from pyspark.sql import SparkSession

import requests
from requests_oauthlib import OAuth1

from insights_core.deltalake.delta_lake import DeltaLake
from insights_core.utils.spark_builder import SparkBuilder
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    DoubleType,
    BooleanType,
    TimestampType,
    DateType,
)


@dataclass
class LoaderJob:
    source_table: str
    target_table: str
    merge_keys: List[str]
    incremental_date_key: Optional[str] = None
    query: Optional[str] = None
    group_by: Optional[List[str]] = None
    order_by: Optional[List[str]] = None


class NSLoader:
    """
    ETL Loader that reads data from Netsuite and merges into Delta Lake.
    """

    def __init__(
        self,
        *,
        running_locally: bool = False,
        batch_size: int = 50000,
        logger: Optional[logging.Logger] = None,
        config_path: Optional[
            str
        ] = "insights_core/config/netsuite/netsuite_config.json",
        account_id: str,
        consumer_key: str,
        consumer_secret: str,
        token_id: str,
        token_secret: str,
    ) -> None:
        self._logger = logger or logging.getLogger(__name__)
        self._spark: SparkSession = SparkBuilder(
            running_locally=running_locally, logger=self._logger
        ).create_session()
        self._delta_lake = DeltaLake(spark_session=self._spark, logger=self._logger)
        self._batch_size = int(batch_size)
        self._raw_config = self._load_config(config_path)
        self._jobs: List[LoaderJob] = [
            LoaderJob(**job) for job in self._raw_config.get("jobs", [])
        ]
        self._base_url = f"https://{account_id}.suitetalk.api.netsuite.com/services/rest/query/v1/suiteql"
        self._auth = OAuth1(
            client_key=consumer_key,
            client_secret=consumer_secret,
            resource_owner_key=token_id,
            resource_owner_secret=token_secret,
            realm=account_id,
            signature_method="HMAC-SHA256",
        )
        self._header = {"Content-Type": "application/json", "Prefer": "transient"}

    def _load_config(self, path: Optional[str]) -> Dict:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)

    def load(self, start_date: str, end_date: str) -> None:
        self._logger.info(
            f"NSLoader: starting load window {start_date} → {end_date} (batch_size={self._batch_size})"
        )
        success_count = 0
        failure_count = 0

        for job in self._jobs:
            try:
                self._process_job(job, start_date, end_date)
                success_count += 1
            except Exception as e:
                self._logger.exception(
                    f"NSLoader: job FAILED for source_table={job.source_table} | reason={str(e)} | action=skip_and_continue"
                )
                failure_count += 1
        self._logger.info(
            f"NSLoader: All jobs completed. Successful jobs: {success_count}, Failed jobs: {failure_count}"
        )

    def _process_job(self, job: LoaderJob, start_date: str, end_date: str) -> None:
        self._logger.info(
            "Job start: src=%s → table=%s",
            job.source_table,
            job.target_table,
        )
        total_rows = 0
        try:
            for batch_df, batch_rows in self._get_netsuite_data_in_batches(
                job, start_date, end_date
            ):
                self._logger.info(
                    "Merging batch of %d rows into %s",
                    batch_rows,
                    job.target_table,
                )
                self._delta_lake.merge_into_table(
                    source_df=batch_df,
                    target_table=job.target_table,
                    merge_columns=job.merge_keys,
                    update_all=True,
                )
                total_rows += batch_rows
            self._logger.info(
                "Job done: %s | total_rows=%d", job.source_table, total_rows
            )
        except Exception as e:
            self._logger.exception(
                "Job FAILED: %s | reason=%s | action=skip_and_continue",
                job.source_table,
                str(e),
            )

    def _get_next_href(self, links):
        """Return the href for rel=='next' or None if not present."""
        if not links:
            return None
        for link in links:
            if link.get("rel") == "next":
                return link.get("href")
        return None

    def _get_netsuite_data_in_batches(
        self, job: LoaderJob, start_date: str, end_date: str
    ):
        query = self._build_query(start_date, end_date, job)
        offset = 0
        limit = 1000
        while True:
            url = f"{self._base_url}?limit={limit}&offset={offset}"
            response = requests.post(
                url, auth=self._auth, headers=self._header, json={"q": query}
            )
            response.raise_for_status()
            data = response.json()
            items = data.get("items") or []
            if not items:
                break
            self._normalize_link_table(items, job)
            rows_as_strings, schema = self._build_schema(items)
            df = self._spark.createDataFrame(rows_as_strings, schema=schema)
            df = df.dropDuplicates(job.merge_keys)
            yield df, len(items)
            if len(items) < limit:
                break

            offset += limit

    def _normalize_link_table(self, items, job):
        if (
            job.source_table == "NextTransactionLineLink"
            and job.target_table == "netsuite_invoice_transaction_links"
        ):
            self._logger.info("Normalizing data for: %s", job.source_table)
            for data in items:
                data.setdefault("amount_applied_to_invoice", None)

    def _build_schema(self, items: List[Dict]) -> (List[Dict], StructType):
        all_keys = items[0].keys()
        all_keys = sorted(all_keys)  # deterministic order
        # convert every value to a string (complex types -> json string), keep None as None
        rows_as_strings = []
        for it in items:
            row = {}
            for k in all_keys:
                v = it.get(k)
                if v is None:
                    row[k] = None
                elif isinstance(v, (dict, list, tuple)):
                    row[k] = json.dumps(v, ensure_ascii=False)
                else:
                    row[k] = v if isinstance(v, str) else str(v)
            rows_as_strings.append(row)
        schema = StructType([StructField(k, StringType(), True) for k in all_keys])
        return rows_as_strings, schema

    def _build_query(self, start_date: str, end_date: str, job: LoaderJob) -> str:
        query = (job.query or f"SELECT * FROM {job.source_table}").strip().rstrip(";")

        if job.incremental_date_key:
            if " where " in query.lower():
                query += (
                    f" AND {job.incremental_date_key} BETWEEN "
                    f"TO_DATE('{start_date}', 'YYYY-MM-DD') AND TO_DATE('{end_date}', 'YYYY-MM-DD')"
                )
            else:
                query += (
                    f" WHERE {job.incremental_date_key} BETWEEN "
                    f"TO_DATE('{start_date}', 'YYYY-MM-DD') AND TO_DATE('{end_date}', 'YYYY-MM-DD')"
                )

        if job.group_by:
            query += f" GROUP BY {', '.join(job.group_by)}"

        if job.order_by:
            query += f" ORDER BY {', '.join(job.order_by)}"  # ✅ always last

        return query


if __name__ == "__main__":
    import sys
    import dotenv

    dotenv.load_dotenv()

    logging.basicConfig(
        stream=sys.stdout,
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
    )

    loader = NSLoader(
        running_locally=True,
        config_path="insights_core/config/netsuite/nestsuite_payment_config.json",
        batch_size=10000,
        account_id=os.getenv("NETSUITE_ACCOUNT_ID"),
        consumer_key=os.getenv("NETSUITE_CONSUMER_KEY"),
        consumer_secret=os.getenv("NETSUITE_CONSUMER_SECRET"),
        token_id=os.getenv("NETSUITE_TOKEN_ID"),
        token_secret=os.getenv("NETSUITE_TOKEN_SECRET"),
    )
    loader.load("1900-01-01", "2025-12-31")
