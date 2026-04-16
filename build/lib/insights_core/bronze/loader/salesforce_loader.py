import json
import logging
import os
import sys
import uuid
from dataclasses import dataclass
from typing import Any, Dict, Generator, List, Optional, Set, Tuple

import requests
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, lit
from pyspark.sql.types import StringType, StructField, StructType

from insights_core.deltalake.delta_lake import DeltaLake
from insights_core.utils.spark_builder import SparkBuilder


@dataclass
class LoaderJob:
    source_table: str
    target_table: str
    merge_keys: List[str]
    incremental_date_key: Optional[str] = None
    query: Optional[str] = (
        None  # kept for backward compatibility, but config can omit it
    )

    # Reconciliation mode
    mode: str = "incremental"  # "incremental" | "reconcile_by_parent"
    parent_source_table: Optional[str] = None
    parent_id_field: Optional[str] = None
    parent_incremental_date_key: Optional[str] = None
    child_parent_field: Optional[str] = None


@dataclass
class SalesforceCreds:
    access_token: str = ""
    refresh_token: str = ""
    signature: str = ""
    scope: str = ""
    instance_url: str = ""
    id: str = ""
    token_type: str = ""
    issued_at: str = ""
    client_id: str = ""
    client_secret: str = ""


class SalesforceLoader:
    """
    ETL Loader that reads data from Salesforce and merges into Delta Lake.

    Modes:
    - incremental:
        Upserts records returned by SOQL (no delete behavior).
    - reconcile_by_parent (for OpportunityLineItem):
        1) Find parent Opportunities changed in the window (via queryAll so deleted parents are included).
        2) Parent flag handling:
           - Parent__c == True  => set IsIgnored=1 on Opportunity + its line items
           - Parent__c == False => set IsIgnored=0 (unignore) on Opportunity + its line items
        3) Deletions:
           - If parent Opportunity IsDeleted == True => hard delete ALL line items for that OpportunityId.
           - Else:
               - Fetch child line items via queryAll (so we can see deleted children).
               - Upsert active ones.
               - Hard delete deleted children by Id.
    """

    def __init__(
        self,
        *,
        running_locally: bool = False,
        batch_size: int = 50000,
        logger: Optional[logging.Logger] = None,
        config_path: str = "insights_core/config/salesforce/salesforce_config.json",
        credentials: Optional[Dict[str, Any]] = None,
    ) -> None:
        self._api_token_url = "https://login.salesforce.com/services/oauth2/token"
        self._api_version = "v60.0"
        self._logger = logger or logging.getLogger(__name__)
        self._spark: SparkSession = SparkBuilder(
            running_locally=running_locally, logger=self._logger
        ).create_session()
        self._delta_lake = DeltaLake(spark_session=self._spark, logger=self._logger)
        self._batch_size = int(batch_size)

        self._raw_config = self._load_config(config_path)
        self._creds = SalesforceCreds(**(credentials or {}))
        self._jobs: List[LoaderJob] = [
            LoaderJob(**job) for job in self._raw_config.get("jobs", [])
        ]

        self._describe_cache: Dict[str, Dict] = {}

        self._logger.info(
            "SalesforceLoader INIT instance_url=%s api_version=%s batch_size=%d jobs=%d",
            self._creds.instance_url,
            self._api_version,
            self._batch_size,
            len(self._jobs),
        )

    def _load_config(self, path: str) -> Dict:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)

    def _get_headers(self) -> Dict[str, str]:
        return {
            "Authorization": f"Bearer {self._creds.access_token}",
            "Content-Type": "application/json",
        }

    def _refresh_access_token(self) -> None:
        self._logger.info("SF_AUTH refresh_access_token start")
        if not (
            self._creds.refresh_token
            and self._creds.client_id
            and self._creds.client_secret
        ):
            raise RuntimeError(
                "Missing refresh_token/client_id/client_secret — cannot refresh Salesforce token"
            )

        data = {
            "grant_type": "refresh_token",
            "client_id": self._creds.client_id,
            "client_secret": self._creds.client_secret,
            "refresh_token": self._creds.refresh_token,
        }
        resp = requests.post(self._api_token_url, data=data, timeout=60)
        if resp.status_code != 200:
            self._logger.error(
                "SF_AUTH refresh failed status=%d body=%s", resp.status_code, resp.text
            )
            resp.raise_for_status()

        token_data = resp.json()
        new_access = token_data.get("access_token")
        if not new_access:
            raise RuntimeError("No access token returned on refresh")

        self._creds.access_token = new_access
        self._logger.info("SF_AUTH refresh_access_token success")

    def _request_with_refresh(
        self, method: str, url: str, retry_refresh: bool = True, **kwargs
    ) -> requests.Response:
        headers = dict(kwargs.pop("headers", {}))
        headers.update(self._get_headers())
        resp = requests.request(method, url, headers=headers, timeout=60, **kwargs)

        if resp.status_code == 401 and retry_refresh:
            self._logger.info("SF_AUTH 401 -> refresh + retry url=%s", url)
            self._refresh_access_token()
            headers = dict(kwargs.pop("headers", {}))
            headers.update(self._get_headers())
            resp = requests.request(method, url, headers=headers, timeout=60, **kwargs)

        return resp

    def _describe_sobject(self, sobject_name: str) -> Dict:
        if sobject_name in self._describe_cache:
            return self._describe_cache[sobject_name]

        url = f"{self._creds.instance_url}/services/data/{self._api_version}/sobjects/{sobject_name}/describe"
        resp = self._request_with_refresh("get", url)
        if resp.status_code != 200:
            self._logger.error(
                "SF_DESCRIBE failed sobject=%s status=%d body=%s",
                sobject_name,
                resp.status_code,
                resp.text,
            )
            resp.raise_for_status()

        data = resp.json()
        self._describe_cache[sobject_name] = data
        self._logger.info(
            "SF_DESCRIBE ok sobject=%s fields=%d",
            sobject_name,
            len(data.get("fields", []) or []),
        )
        return data

    def _safe_field_list_for_soql(self, fields: List[Dict]) -> str:
        return ", ".join([f.get("name") for f in fields if f.get("name")])

    def _soql_time_window_filter(
        self, field_name: str, start_date: str, end_date: str
    ) -> str:
        start_iso = f"{start_date}T00:00:00Z"
        end_iso = f"{end_date}T23:59:59Z"
        return f"{field_name} >= {start_iso} AND {field_name} <= {end_iso}"

    def _build_soql(self, job: LoaderJob, start_date: str, end_date: str) -> str:
        if job.query:
            soql = job.query
            if job.incremental_date_key:
                date_filter = self._soql_time_window_filter(
                    job.incremental_date_key, start_date, end_date
                )
                if " WHERE " in soql.upper():
                    soql += f" AND {date_filter}"
                else:
                    soql += f" WHERE {date_filter}"
            return soql

        desc = self._describe_sobject(job.source_table)
        fields = desc.get("fields", [])
        field_list = self._safe_field_list_for_soql(fields)

        where_clause = ""
        if job.incremental_date_key:
            where_clause = f" WHERE {self._soql_time_window_filter(job.incremental_date_key, start_date, end_date)}"

        return f"SELECT {field_list} FROM {job.source_table}{where_clause}"

    def _query_soql_pages(
        self, soql: str, *, use_query_all: bool = False
    ) -> Generator[List[Dict], None, None]:
        endpoint = "queryAll" if use_query_all else "query"
        url = f"{self._creds.instance_url}/services/data/{self._api_version}/{endpoint}"

        resp = self._request_with_refresh("get", url, params={"q": soql})
        if resp.status_code != 200:
            self._logger.error(
                "SF_SOQL_ERROR endpoint=%s status=%d body=%s soql=%s",
                endpoint,
                resp.status_code,
                (resp.text or "")[:2000],
                soql[:1200],
            )
            resp.raise_for_status()

        data = resp.json()
        total_size = data.get("totalSize")
        done = data.get("done")
        recs = data.get("records", []) or []
        self._logger.info(
            "SF_SOQL_OK endpoint=%s totalSize=%s done=%s page_records=%d",
            endpoint,
            str(total_size),
            str(done),
            len(recs),
        )
        yield recs

        next_url = data.get("nextRecordsUrl")
        page = 1
        while next_url:
            full_next = self._creds.instance_url + next_url
            resp = self._request_with_refresh("get", full_next)
            if resp.status_code != 200:
                self._logger.error(
                    "SF_SOQL_NEXT_ERROR endpoint=%s page=%d status=%d body=%s",
                    endpoint,
                    page,
                    resp.status_code,
                    (resp.text or "")[:2000],
                )
                resp.raise_for_status()

            data = resp.json()
            recs = data.get("records", []) or []
            self._logger.info(
                "SF_SOQL_NEXT_OK endpoint=%s page=%d page_records=%d done=%s",
                endpoint,
                page,
                len(recs),
                str(data.get("done")),
            )
            yield recs
            next_url = data.get("nextRecordsUrl")
            page += 1

    def _build_schema(self, items: List[Dict]) -> Tuple[List[Dict], StructType]:
        if not items:
            return [], StructType([])
        all_keys = sorted({k for item in items for k in item.keys()})
        rows_as_strings = []
        for it in items:
            row = {}
            for k in all_keys:
                v = it.get(k)
                if v is None:
                    row[k] = None
                elif isinstance(v, (dict, list, tuple)):
                    try:
                        row[k] = json.dumps(v, ensure_ascii=False)
                    except Exception:
                        row[k] = str(v)
                else:
                    row[k] = v if isinstance(v, str) else str(v)
            rows_as_strings.append(row)

        schema = StructType([StructField(k, StringType(), True) for k in all_keys])
        return rows_as_strings, schema

    def _extract_id(self, record: Dict, field: str = "Id") -> Optional[str]:
        v = record.get(field)
        if not v:
            return None
        s = str(v).strip()
        return s or None

    def _is_truthy_str(self, v: Optional[str]) -> bool:
        if v is None:
            return False
        s = str(v).strip().lower()
        return s in ("true", "1", "yes", "y", "t")

    def _build_in_clause(self, ids: List[str]) -> str:
        return ", ".join([f"'{x}'" for x in ids])

    def _now_iso_utc(self) -> str:
        return self._spark.sql(
            "SELECT date_format(current_timestamp(), \"yyyy-MM-dd'T'HH:mm:ss.SSS'Z'\") AS ts"
        ).collect()[0]["ts"]

    def _target_table_for_source(self, source_table: str) -> Optional[str]:
        for j in self._jobs:
            if (j.source_table or "").lower() == source_table.lower():
                return j.target_table
        return None

    # ----------------------------------------------------------------------------------
    # DELETE HELPERS (DELTA)
    # ----------------------------------------------------------------------------------
    def _hard_delete_by_ids_sql(self, target_table: str, ids_df: DataFrame) -> int:
        ids_df = ids_df.select(col("Id").cast("string").alias("Id")).dropna().distinct()
        candidate = ids_df.count()
        if candidate == 0:
            self._logger.info(
                "DEL_IDS skip target=%s reason=no_candidates", target_table
            )
            return 0

        # how many match currently
        match_cnt = (
            self._spark.table(target_table)
            .select(col("Id").cast("string").alias("Id"))
            .join(ids_df, "Id", "inner")
            .count()
        )

        self._logger.info(
            "DEL_IDS start target=%s candidate_ids=%d matches_in_target=%d",
            target_table,
            candidate,
            match_cnt,
        )
        if match_cnt == 0:
            return 0

        tmp_view = f"tmp_delete_ids_{uuid.uuid4().hex}"
        ids_df.createOrReplaceTempView(tmp_view)
        try:
            self._spark.sql(
                f"""
                MERGE INTO {target_table} AS t
                USING {tmp_view} AS s
                ON t.Id = s.Id
                WHEN MATCHED THEN DELETE
                """
            )
        finally:
            self._spark.catalog.dropTempView(tmp_view)

        self._logger.info(
            "DEL_IDS done target=%s deleted_matches=%d", target_table, match_cnt
        )
        return int(match_cnt)

    def _hard_delete_line_items_by_opportunity_ids(
        self,
        *,
        li_target_table: str,
        opp_ids: List[str],
        opp_id_col: str,
    ) -> int:
        """
        Hard delete all line items in li_target_table for given Opportunity IDs.
        Returns number of rows matched (deleted).
        """
        if not opp_ids:
            return 0

        opp_df = (
            self._spark.createDataFrame(
                [{opp_id_col: x} for x in opp_ids],
                schema=StructType([StructField(opp_id_col, StringType(), True)]),
            )
            .dropna()
            .distinct()
        )

        # count matches before delete
        match_cnt = (
            self._spark.table(li_target_table)
            .select(col(opp_id_col).cast("string").alias(opp_id_col))
            .join(opp_df, opp_id_col, "inner")
            .count()
        )

        self._logger.info(
            "DEL_OPP_LI start li_table=%s opp_ids=%d matches_in_target=%d",
            li_target_table,
            opp_df.count(),
            match_cnt,
        )
        if match_cnt == 0:
            return 0

        tmp = f"tmp_del_li_by_opp_{uuid.uuid4().hex}"
        opp_df.createOrReplaceTempView(tmp)
        try:
            self._spark.sql(
                f"""
                MERGE INTO {li_target_table} AS t
                USING {tmp} AS s
                ON t.{opp_id_col} = s.{opp_id_col}
                WHEN MATCHED THEN DELETE
            """
            )
        finally:
            self._spark.catalog.dropTempView(tmp)

        self._logger.info(
            "DEL_OPP_LI done li_table=%s deleted_matches=%d", li_target_table, match_cnt
        )
        return int(match_cnt)

    # ----------------------------------------------------------------------------------
    # IGNORE/UNIGNORE HELPERS (PARENT FLAG)
    # ----------------------------------------------------------------------------------
    def _apply_parent_flag_state_to_opportunities(
        self,
        *,
        opp_target_table: str,
        parent_true_ids: List[str],
        parent_false_ids: List[str],
    ) -> None:
        """
        Ensure ignore state reflects Parent__c *current state*:
        - Parent__c True  => IsIgnored=1, Reason=ParentOpportunity, IgnoredAtUtc=now
        - Parent__c False => IsIgnored=0, Reason=NULL, IgnoredAtUtc=NULL
        """
        now_iso = self._now_iso_utc()

        updates: List[Dict[str, Any]] = []
        for oid in parent_true_ids:
            updates.append(
                {
                    "Id": oid,
                    "IsIgnored": "1",
                    "IgnoredReason": "ParentOpportunity",
                    "IgnoredAtUtc": now_iso,
                }
            )
        for oid in parent_false_ids:
            updates.append(
                {
                    "Id": oid,
                    "IsIgnored": "0",
                    "IgnoredReason": None,
                    "IgnoredAtUtc": None,
                }
            )

        if not updates:
            return

        schema = StructType(
            [
                StructField("Id", StringType(), True),
                StructField("IsIgnored", StringType(), True),
                StructField("IgnoredReason", StringType(), True),
                StructField("IgnoredAtUtc", StringType(), True),
            ]
        )
        df = self._spark.createDataFrame(updates, schema=schema)

        self._logger.info(
            "PARENT_FLAG_OPP apply target=%s parent_true=%d parent_false=%d",
            opp_target_table,
            len(parent_true_ids),
            len(parent_false_ids),
        )

        self._delta_lake.merge_into_table(
            source_df=df,
            target_table=opp_target_table,
            merge_columns=["Id"],
            update_all=True,
        )

    def _apply_parent_flag_state_to_line_items(
        self,
        *,
        li_target_table: str,
        opp_id_field: str,
        parent_true_ids: List[str],
        parent_false_ids: List[str],
    ) -> None:
        """
        Apply ignore/unignore to all line items for the given opportunity ids.
        """
        now_iso = self._now_iso_utc()

        def _update_for_opps(
            opps: List[str], is_ignored: str, reason: Optional[str], at: Optional[str]
        ) -> int:
            if not opps:
                return 0
            affected_ids_df = (
                self._spark.table(li_target_table)
                .where(col(opp_id_field).isin(opps))
                .select(col("Id").cast("string").alias("Id"))
                .distinct()
            )
            cnt = affected_ids_df.count()
            if cnt == 0:
                return 0

            updates_df = (
                affected_ids_df.withColumn("IsIgnored", lit(is_ignored))
                .withColumn("IgnoredReason", lit(reason).cast("string"))
                .withColumn("IgnoredAtUtc", lit(at).cast("string"))
            )

            self._delta_lake.merge_into_table(
                source_df=updates_df,
                target_table=li_target_table,
                merge_columns=["Id"],
                update_all=True,
            )
            return int(cnt)

        true_cnt = _update_for_opps(parent_true_ids, "1", "ParentOpportunity", now_iso)
        false_cnt = _update_for_opps(parent_false_ids, "0", None, None)

        self._logger.info(
            "PARENT_FLAG_LI apply li_table=%s parent_true_opps=%d li_rows_touched_true=%d parent_false_opps=%d li_rows_touched_false=%d",
            li_target_table,
            len(parent_true_ids),
            true_cnt,
            len(parent_false_ids),
            false_cnt,
        )

    # ----------------------------------------------------------------------------------
    # MAIN ENTRY
    # ----------------------------------------------------------------------------------
    def load(self, start_date: str, end_date: str) -> None:
        self._logger.info(
            "RUN_START window=%s->%s jobs=%d", start_date, end_date, len(self._jobs)
        )

        success_count, failure_count = 0, 0
        for job in self._jobs:
            try:
                self._process_job(job, start_date, end_date)
                success_count += 1
            except Exception as e:
                self._logger.exception(
                    "JOB_FAILED source=%s target=%s mode=%s err=%s",
                    job.source_table,
                    job.target_table,
                    job.mode,
                    str(e),
                )
                failure_count += 1

        self._logger.info("RUN_DONE success=%d failed=%d", success_count, failure_count)

    def _process_job(self, job: LoaderJob, start_date: str, end_date: str) -> None:
        mode = (job.mode or "incremental").lower()
        if mode == "reconcile_by_parent":
            self._process_job_reconcile_by_parent(job, start_date, end_date)
        else:
            self._process_job_incremental(job, start_date, end_date)

    # ----------------------------------------------------------------------------------
    # INCREMENTAL
    # ----------------------------------------------------------------------------------
    def _process_job_incremental(
        self, job: LoaderJob, start_date: str, end_date: str
    ) -> None:
        soql = self._build_soql(job, start_date, end_date)
        self._logger.info(
            "JOB_INCREMENTAL start source=%s target=%s merge_keys=%s",
            job.source_table,
            job.target_table,
            job.merge_keys,
        )
        self._logger.info(
            "JOB_INCREMENTAL soql=%s",
            (soql[:1200] + ("..." if len(soql) > 1200 else "")),
        )

        total_rows = 0
        page_count = 0
        for page_records in self._query_soql_pages(soql, use_query_all=False):
            page_count += 1
            if not page_records:
                continue

            for i in range(0, len(page_records), self._batch_size):
                chunk = page_records[i : i + self._batch_size]
                rows_as_strings, schema = self._build_schema(chunk)
                if not rows_as_strings:
                    continue
                df = self._spark.createDataFrame(rows_as_strings, schema=schema)

                self._delta_lake.merge_into_table(
                    source_df=df,
                    target_table=job.target_table,
                    merge_columns=job.merge_keys,
                    update_all=True,
                )
                total_rows += len(chunk)

        self._logger.info(
            "JOB_INCREMENTAL done source=%s total_rows=%d pages=%d",
            job.source_table,
            total_rows,
            page_count,
        )

    # ----------------------------------------------------------------------------------
    # RECONCILE BY PARENT
    # ----------------------------------------------------------------------------------
    def _process_job_reconcile_by_parent(
        self, job: LoaderJob, start_date: str, end_date: str
    ) -> None:
        if not job.parent_source_table or not job.child_parent_field:
            raise ValueError(
                "reconcile_by_parent requires parent_source_table and child_parent_field"
            )

        parent_key = job.parent_incremental_date_key or "LastModifiedDate"
        parent_id_field = job.parent_id_field or "Id"

        date_filter = self._soql_time_window_filter(parent_key, start_date, end_date)

        # ✅ include IsDeleted and Parent__c so we can:
        # - include deleted parents (use queryAll)
        # - apply ignore/unignore based on Parent__c
        parent_soql = (
            f"SELECT {parent_id_field}, Parent__c, IsDeleted "
            f"FROM {job.parent_source_table} WHERE {date_filter}"
        )

        self._logger.info(
            "JOB_RECON_PARENT start child=%s target=%s parent=%s window=%s->%s parent_key=%s",
            job.source_table,
            job.target_table,
            job.parent_source_table,
            start_date,
            end_date,
            parent_key,
        )
        self._logger.info("JOB_RECON_PARENT soql=%s", parent_soql)

        changed_ids: List[str] = []
        deleted_parent_ids: List[str] = []
        parent_true_ids: List[str] = []
        parent_false_ids: List[str] = []

        # ✅ MUST be queryAll to capture deleted opportunities
        for page in self._query_soql_pages(parent_soql, use_query_all=True):
            for rec in page:
                oid = self._extract_id(rec, parent_id_field)
                if not oid:
                    continue
                changed_ids.append(oid)

                if self._is_truthy_str(rec.get("IsDeleted")):
                    deleted_parent_ids.append(oid)

                if self._is_truthy_str(rec.get("Parent__c")):
                    parent_true_ids.append(oid)
                else:
                    parent_false_ids.append(oid)

        if not changed_ids:
            self._logger.info("JOB_RECON_PARENT skip reason=no_changed_parents")
            return

        self._logger.info(
            "JOB_RECON_PARENT parents changed=%d deleted=%d parent_true=%d parent_false=%d",
            len(changed_ids),
            len(deleted_parent_ids),
            len(parent_true_ids),
            len(parent_false_ids),
        )

        # 1) Apply parent flag state (ignore/unignore) to Opportunity + its line items
        opp_target_table = (
            self._target_table_for_source("Opportunity") or "salesforce_opportunity"
        )
        self._apply_parent_flag_state_to_opportunities(
            opp_target_table=opp_target_table,
            parent_true_ids=parent_true_ids,
            parent_false_ids=parent_false_ids,
        )
        self._apply_parent_flag_state_to_line_items(
            li_target_table=job.target_table,
            opp_id_field=job.child_parent_field,
            parent_true_ids=parent_true_ids,
            parent_false_ids=parent_false_ids,
        )

        # 2) If parent opp deleted => delete ALL line items for those opps
        deleted_li_rows = self._hard_delete_line_items_by_opportunity_ids(
            li_target_table=job.target_table,
            opp_ids=deleted_parent_ids,
            opp_id_col=job.child_parent_field,
        )

        # 3) For remaining active parents, do normal reconcile via child queryAll
        deleted_parent_set = set(deleted_parent_ids)
        active_parent_ids = [x for x in changed_ids if x not in deleted_parent_set]

        total_upserts = 0
        total_child_deletes = 0

        chunk_size = 200
        for idx in range(0, len(active_parent_ids), chunk_size):
            chunk = active_parent_ids[idx : idx + chunk_size]
            u, d = self._reconcile_line_items_for_opps(job, chunk, job.target_table)
            total_upserts += u
            total_child_deletes += d

        self._logger.info(
            "JOB_RECON_PARENT done parents_changed=%d parents_active=%d parents_deleted=%d li_deleted_by_parent=%d child_upserts=%d child_deleted_by_ids=%d",
            len(changed_ids),
            len(active_parent_ids),
            len(deleted_parent_ids),
            deleted_li_rows,
            total_upserts,
            total_child_deletes,
        )

    def _reconcile_line_items_for_opps(
        self, job: LoaderJob, opp_ids: List[str], tgt_table: str
    ) -> Tuple[int, int]:
        if not opp_ids:
            return 0, 0

        desc = self._describe_sobject(job.source_table)
        fields = desc.get("fields", [])
        field_names = [f.get("name") for f in fields if f.get("name")]

        if "IsDeleted" not in field_names:
            field_names.append("IsDeleted")

        field_list = ", ".join(field_names)
        in_clause = self._build_in_clause(opp_ids)

        soql = (
            f"SELECT {field_list} FROM {job.source_table} "
            f"WHERE {job.child_parent_field} IN ({in_clause})"
        )

        self._logger.info(
            "RECON_CHILD start parents=%d li_target=%s soql_preview=%s",
            len(opp_ids),
            tgt_table,
            soql[:500] + ("..." if len(soql) > 500 else ""),
        )

        upserted_rows = 0
        deleted_ids: Set[str] = set()

        page_idx = 0
        for page_records in self._query_soql_pages(soql, use_query_all=True):
            page_idx += 1
            if not page_records:
                continue

            active_chunk: List[Dict] = []
            page_deleted = 0

            for rec in page_records:
                lid = self._extract_id(rec, "Id")
                if not lid:
                    continue
                if self._is_truthy_str(rec.get("IsDeleted")):
                    deleted_ids.add(lid)
                    page_deleted += 1
                else:
                    active_chunk.append(rec)

            self._logger.info(
                "RECON_CHILD page=%d total=%d active=%d deleted=%d",
                page_idx,
                len(page_records),
                len(active_chunk),
                page_deleted,
            )

            for i in range(0, len(active_chunk), self._batch_size):
                chunk = active_chunk[i : i + self._batch_size]
                if not chunk:
                    continue

                rows_as_strings, schema = self._build_schema(chunk)
                if not rows_as_strings:
                    continue

                df = self._spark.createDataFrame(rows_as_strings, schema=schema)

                # Keep IsDeleted consistent as string because your lake schema appears string/bool-ish.
                # If your Delta schema is boolean, switch to lit(False) and cast.
                df = df.withColumn("IsDeleted", lit("false"))

                # ensure ignore columns exist (do not override if SF sends them)
                if "IsIgnored" not in df.columns:
                    df = df.withColumn("IsIgnored", lit("0"))
                if "IgnoredReason" not in df.columns:
                    df = df.withColumn("IgnoredReason", lit(None).cast("string"))
                if "IgnoredAtUtc" not in df.columns:
                    df = df.withColumn("IgnoredAtUtc", lit(None).cast("string"))

                self._delta_lake.merge_into_table(
                    source_df=df,
                    target_table=tgt_table,
                    merge_columns=job.merge_keys,
                    update_all=True,
                )
                upserted_rows += len(chunk)

        child_deleted = 0
        if deleted_ids:
            ids_df = self._spark.createDataFrame(
                [{"Id": x} for x in deleted_ids],
                schema=StructType([StructField("Id", StringType(), True)]),
            )
            child_deleted = self._hard_delete_by_ids_sql(tgt_table, ids_df)

        self._logger.info(
            "RECON_CHILD done parents=%d upserts=%d deleted_ids=%d deleted_matches=%d",
            len(opp_ids),
            upserted_rows,
            len(deleted_ids),
            child_deleted,
        )
        return upserted_rows, int(child_deleted)


if __name__ == "__main__":
    import dotenv

    dotenv.load_dotenv()

    logging.basicConfig(
        stream=sys.stdout,
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )
    logger = logging.getLogger("salesforce_loader")

    creds = {
        "access_token": os.getenv("SALESFORCE_ACCESS_TOKEN", ""),
        "refresh_token": os.getenv("SALESFORCE_REFRESH_TOKEN", ""),
        "signature": os.getenv("SALESFORCE_SIGNATURE", ""),
        "scope": os.getenv("SALESFORCE_SCOPE", ""),
        "instance_url": os.getenv("SALESFORCE_INSTANCE_URL", ""),
        "id": os.getenv("SALESFORCE_ID", ""),
        "token_type": os.getenv("SALESFORCE_TOKEN_TYPE", ""),
        "issued_at": os.getenv("SALESFORCE_ISSUED_AT", ""),
        "client_id": os.getenv("SALESFORCE_CLIENT_ID", ""),
        "client_secret": os.getenv("SALESFORCE_CLIENT_SECRET", ""),
    }

    loader = SalesforceLoader(
        running_locally=True,
        batch_size=int(os.getenv("SF_BATCH_SIZE", "10000")),
        config_path=os.getenv(
            "SF_CONFIG_PATH", "insights_core/config/salesforce/salesforce_config.json"
        ),
        credentials=creds,
        logger=logger,
    )

    # example:
    loader.load("2026-02-10", "2026-02-10")
