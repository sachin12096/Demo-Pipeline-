import os
import re
import json
import uuid
import logging
import posixpath
import tempfile
import shutil
from dataclasses import dataclass
from datetime import date, datetime
from typing import Dict, List, Optional, Tuple

from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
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
    MapType,
)

from concurrent.futures import ThreadPoolExecutor, as_completed
from functools import reduce

from insights_core.sftp.sftp_client import SFTPClient
from insights_core.utils.spark_builder import SparkBuilder
from insights_core.deltalake.delta_lake import DeltaLake
from notebookutils import mssparkutils


_TYPE_MAP = {
    "string": StringType(),
    "int": IntegerType(),
    "integer": IntegerType(),
    "long": LongType(),
    "double": DoubleType(),
    "float": DoubleType(),
    "boolean": BooleanType(),
    "bool": BooleanType(),
    "timestamp": TimestampType(),
    "date": DateType(),
}


class IngestionMode:
    INCREMENTAL = "incremental"
    HISTORICAL_AUTO = "historical_auto"
    HISTORICAL_DATE = "historical_date"


@dataclass
class LoaderJob:
    source_dir: str
    date_format: str
    target_table: str
    merge_keys: List[str]
    processed_dir: str
    name_prefix: Optional[str] = None
    name_suffix: Optional[str] = None
    historical_migration: bool = False
    header: bool = True
    delimiter: str = ","
    infer_schema: bool = False
    schema: Optional[List[Dict]] = None
    sample_rows: int = 100000
    flatten_nested_field: Optional[str] = None
    nested_fields: Optional[List[str]] = None
    dedup_key: Optional[str] = None


def _normalize(c: str) -> str:
    return (
        c.strip()
        .replace(" ", "")
        .replace("-", "")
        .replace("/", "")
        .replace("(", "")
        .replace(")", "")
        .replace(".", "")
        .replace("\ufeff", "")
        .lower()
    )


def _month_str_to_int(month_str: str) -> Optional[int]:
    month_str = (month_str or "").strip()
    if not month_str:
        return None
    for fmt in ("%B", "%b"):
        try:
            return datetime.strptime(month_str, fmt).month
        except ValueError:
            pass
    table = {
        "january": 1,
        "jan": 1,
        "february": 2,
        "feb": 2,
        "march": 3,
        "mar": 3,
        "april": 4,
        "apr": 4,
        "may": 5,
        "june": 6,
        "jun": 6,
        "july": 7,
        "jul": 7,
        "august": 8,
        "aug": 8,
        "september": 9,
        "sep": 9,
        "sept": 9,
        "october": 10,
        "oct": 10,
        "november": 11,
        "nov": 11,
        "december": 12,
        "dec": 12,
    }
    return table.get(month_str.lower())


def _parse_mmmmyyyy_second(parts) -> Optional[date]:
    if len(parts) < 2:
        return None
    m = re.match(r"^([A-Za-z]+)(\d{4})$", parts[1].strip())
    if not m:
        return None
    month = _month_str_to_int(m.group(1))
    if month is None:
        return None
    return date(int(m.group(2)), month, 1)


def _parse_numeric_date(parts, fmt: str) -> Optional[date]:
    if len(parts) < 3:
        return None
    try:
        if fmt == "dd-mm-yyyy":
            dd, mm, yyyy = int(parts[0]), int(parts[1]), int(parts[2])
        elif fmt in ("mm-dd-yyyy", "mm_dd_yyyy"):
            mm, dd, yyyy = int(parts[0]), int(parts[1]), int(parts[2])
        else:
            return None
        return date(int(yyyy), int(mm), int(dd))
    except Exception:
        return None


def _validate_filename(filename: str, base: str) -> bool:
    if not filename or "/" in filename or "\\" in filename:
        return False
    if not filename.lower().endswith(".csv"):
        return False
    if not base:
        return False
    return (
        filename.startswith(base + "_")
        or filename.startswith(base + "-")
        or filename[:-4].endswith("_" + base)
        or filename[:-4].endswith("-" + base)
    )


def _extract_tail(filename: str, base: str) -> Optional[str]:
    if not _validate_filename(filename, base):
        return None
    name_no_ext = filename[:-4]
    for sep in ("_", "-"):
        pfx = base + sep
        if name_no_ext.startswith(pfx):
            return name_no_ext[len(pfx) :]
    for sep in ("_", "-"):
        sfx = sep + base
        if name_no_ext.endswith(sfx):
            return name_no_ext[: -len(sfx)]
    return None


def _parse_dated_filename(
    filename: str, base: str, fmt: str, start: Optional[date], end: Optional[date]
) -> Optional[date]:
    tail = _extract_tail(filename, base)
    if tail is None:
        return None
    parts = tuple(p.strip() for p in re.split(r"[-_]", tail))
    parsed = None
    if fmt in ("dd-mm-yyyy", "mm-dd-yyyy", "mm_dd_yyyy"):
        parsed = _parse_numeric_date(parts, fmt)
    elif fmt == "MMMMyyyy-MMMMyyyy":
        parsed = _parse_mmmmyyyy_second(parts)
    if parsed is None:
        return None
    if start is None or end is None:
        return parsed
    return parsed if start <= parsed <= end else None


def _build_struct_type(schema_cfg: Optional[List[Dict]]) -> Optional[StructType]:
    if not schema_cfg:
        return None
    fields = []
    for col in schema_cfg:
        typ = str(col.get("type", "string")).lower()
        dt = _TYPE_MAP.get(typ)
        if dt is None:
            raise ValueError(f"Unsupported type {typ} for {col['name']}")
        fields.append(StructField(col["name"], dt, bool(col.get("nullable", True))))
    return StructType(fields)


def _with_retries(fn, *, retries=3, base_sleep=1.0, logger: logging.Logger, why: str):
    import time

    for attempt in range(1, retries + 1):
        try:
            return fn()
        except Exception as e:
            if attempt == retries:
                logger.error("PERMANENT_FAILURE | why=%s | err=%s", why, str(e)[:500])
                raise
            sleep_s = base_sleep * (2 ** (attempt - 1))
            logger.warning(
                "RETRY | attempt=%d/%d | why=%s | sleep=%.1fs | err=%s",
                attempt,
                retries,
                why,
                sleep_s,
                str(e)[:500],
            )
            time.sleep(sleep_s)


class SFTPLoader:
    """
    SFTP → Lakehouse Files (staging) → per-file Spark read → align-to-Delta → unionByName → Delta MERGE.
    Logging is control-plane only (no Spark actions for logging).
    """

    def __init__(
        self,
        *,
        running_locally: bool = False,
        logger: Optional[logging.Logger] = None,
        config_path: Optional[str] = None,
        sftp_client: Optional[SFTPClient] = None,
        number_of_partitions: Optional[int] = None,
        chunk_size: int = 10,
        max_workers: int = 6,
        merge_retries: int = 3,
        download_retries: int = 3,
        staging_dir: str = "file:/lakehouse/default/Files/sftp_downloads",
        keep_staged: bool = False,
    ) -> None:
        self._logger = logger or logging.getLogger(__name__)
        self._spark: SparkSession = SparkBuilder(
            running_locally=running_locally, logger=self._logger
        ).create_session()

        self._spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
        self._spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

        self._delta_lake = DeltaLake(spark_session=self._spark, logger=self._logger)

        self._raw_config = self._load_config(config_path)
        self._jobs: List[LoaderJob] = [
            LoaderJob(**job) for job in self._raw_config.get("jobs", [])
        ]
        if not self._jobs:
            raise ValueError("No jobs in config")

        if sftp_client is None:
            raise ValueError("sftp_client is required")
        self._sftp_client = sftp_client

        self._number_of_partitions = number_of_partitions
        self._chunk_size = max(1, int(chunk_size))
        self._max_workers = max(1, int(max_workers))
        self._merge_retries = max(1, int(merge_retries))
        self._download_retries = max(1, int(download_retries))
        self._staging_root = staging_dir.rstrip("/")
        self._keep_staged = bool(keep_staged)

        self._validate_jobs()
        self._ensure_staging_root()

    def _log(self, level: str, event: str, **kv) -> None:
        # Avoid heavy JSON formatting; keep it readable in Fabric logs.
        payload = " | ".join(f"{k}={v}" for k, v in kv.items())
        msg = f"{event}" + (f" | {payload}" if payload else "")
        getattr(self._logger, level)(msg)

    def _load_config(self, path: Optional[str]) -> Dict:
        if not path:
            raise ValueError("config_path is required.")
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)

    def _validate_jobs(self) -> None:
        for j in self._jobs:
            if not j.source_dir or not j.target_table or not j.processed_dir:
                raise ValueError(f"Invalid job directories/table: {j}")
            if not j.merge_keys:
                raise ValueError(f"merge_keys required for {j.target_table}")
            if j.date_format not in (
                "dd-mm-yyyy",
                "mm-dd-yyyy",
                "mm_dd_yyyy",
                "MMMMyyyy-MMMMyyyy",
            ):
                raise ValueError(f"Unsupported date_format: {j.date_format}")
            _ = _build_struct_type(j.schema)

    def _ensure_staging_root(self) -> None:
        if not mssparkutils.fs.exists(self._staging_root):
            self._log("info", "STAGING_ROOT_CREATE", path=self._staging_root)
            mssparkutils.fs.mkdirs(self._staging_root)

    def load(
        self,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        mode: Optional[str] = IngestionMode.INCREMENTAL,
    ) -> None:
        mode = mode or IngestionMode.INCREMENTAL
        if mode not in (
            IngestionMode.INCREMENTAL,
            IngestionMode.HISTORICAL_AUTO,
            IngestionMode.HISTORICAL_DATE,
        ):
            raise ValueError(f"Unsupported mode: {mode}")

        # Mode contract:
        # 1) incremental: requires start/end
        # 2) historical_auto: ignores dates (discover all)
        # 3) historical_date: same as incremental
        date_filtered = mode in (
            IngestionMode.INCREMENTAL,
            IngestionMode.HISTORICAL_DATE,
        )

        sdt: Optional[date] = None
        edt: Optional[date] = None

        if date_filtered:
            if not start_date or not end_date:
                raise ValueError(
                    "Start/End date required for incremental/historical_date mode"
                )
            sdt = datetime.strptime(start_date, "%Y-%m-%d").date()
            edt = datetime.strptime(end_date, "%Y-%m-%d").date()
            if sdt > edt:
                raise ValueError("Start Date must be <= End Date")

        with self._sftp_client as sftp:
            for job in self._jobs:
                self._log(
                    "info",
                    "JOB_START",
                    table=job.target_table,
                    mode=mode,
                    source_dir=job.source_dir,
                )
                if date_filtered:
                    self._process_job(sftp, job, sdt, edt)
                else:
                    self._process_job(sftp, job, None, None)
                self._log("info", "JOB_DONE", table=job.target_table)

    def _process_job(
        self,
        sftp: SFTPClient,
        job: LoaderJob,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> None:
        discovered = self._discover_files(
            sftp, job, job.source_dir, start_date, end_date
        )
        total = len(discovered)

        if not discovered:
            self._log("info", "NO_MATCHING_FILES", table=job.target_table)
            return

        chunks = [
            discovered[i : i + self._chunk_size]
            for i in range(0, total, self._chunk_size)
        ]
        self._log(
            "info",
            "DISCOVERY_SUMMARY",
            table=job.target_table,
            files=total,
            chunks=len(chunks),
            chunk_size=self._chunk_size,
            date_filter=(
                f"{start_date}->{end_date}" if (start_date and end_date) else "none"
            ),
        )

        processed_so_far = 0

        for idx, chunk in enumerate(chunks, start=1):
            chunk_files = [f for f, _ in chunk]
            self._log(
                "info",
                "CHUNK_START",
                table=job.target_table,
                chunk=f"{idx}/{len(chunks)}",
                files=len(chunk),
                first=chunk_files[0],
                last=chunk_files[-1],
            )

            downloads = self._download_all_files_in_parallel(
                sftp, chunk, job, max_workers=self._max_workers
            )
            chunk_bytes = sum(meta["size_bytes"] for meta in downloads.values())

            self._log(
                "info",
                "CHUNK_DOWNLOADED",
                table=job.target_table,
                chunk=f"{idx}/{len(chunks)}",
                files=len(chunk),
                bytes=chunk_bytes,
            )

            chunk_folder = f"{self._staging_root}/{uuid.uuid4().hex}"
            mssparkutils.fs.mkdirs(chunk_folder)

            staged_paths: List[str] = []

            try:
                for file_name, _ in chunk:
                    meta = downloads.get(file_name)
                    if not meta:
                        raise RuntimeError(f"Missing local file meta for {file_name}")

                    local_csv = meta["path"]
                    staged_uri = f"{chunk_folder}/{file_name}"
                    src_uri = f"file:{local_csv}"

                    mssparkutils.fs.cp(src_uri, staged_uri, recurse=False)
                    staged_paths.append(staged_uri)

                    self._log(
                        "info",
                        "STAGED",
                        table=job.target_table,
                        file=file_name,
                        size_bytes=meta["size_bytes"],
                        staged_uri=staged_uri,
                    )

                per_file_dfs: List[DataFrame] = []
                total_csv_extra_cols = 0

                for p in staged_paths:
                    file_name = os.path.basename(p)

                    df_raw = self._read_one_file_resilient(p, job)
                    self._log(
                        "info",
                        "PARSE_OK",
                        table=job.target_table,
                        file=file_name,
                        cols=len(df_raw.columns),
                    )

                    df_flat = self._flatten_json(df_raw, job)

                    df_aligned, delta_cols, extra_cols = self._resolve_and_align_schema(
                        df_flat, job
                    )
                    total_csv_extra_cols += len(extra_cols)

                    self._log(
                        "info",
                        "ALIGN_OK",
                        table=job.target_table,
                        file=file_name,
                        delta_cols=len(delta_cols),
                        extra_cols=len(extra_cols),
                    )

                    per_file_dfs.append(df_aligned)

                df_union = self._union_by_name_allow_missing(per_file_dfs)

                df_final = self._apply_dedup(df_union, job.merge_keys, job.dedup_key)

                if self._number_of_partitions:
                    df_final = df_final.repartition(self._number_of_partitions)

                delta_fields = self._get_delta_schema_fields(job)
                delta_cols = [f.name for f in delta_fields]
                df_for_merge = df_final.select(*delta_cols) if delta_cols else df_final

                self._log(
                    "info",
                    "MERGE_START",
                    table=job.target_table,
                    merge_keys=job.merge_keys,
                    merge_cols=len(df_for_merge.columns),
                    files=len(chunk),
                    total_extra_cols_seen=total_csv_extra_cols,
                )

                def _merge():
                    self._delta_lake.merge_into_table(
                        source_df=df_for_merge,
                        target_table=job.target_table,
                        merge_columns=job.merge_keys,
                        update_all=True,
                    )

                _with_retries(
                    _merge,
                    retries=self._merge_retries,
                    base_sleep=2.0,
                    logger=self._logger,
                    why="delta.merge",
                )

                self._log(
                    "info",
                    "MERGE_DONE",
                    table=job.target_table,
                    chunk=f"{idx}/{len(chunks)}",
                    files=len(chunk),
                )

                for file_name, _ in chunk:
                    remote_path = posixpath.join(job.source_dir, file_name)
                    self._move_to_processed(sftp, job, remote_path, file_name)
                    self._log(
                        "info",
                        "FILE_PROCESSED",
                        table=job.target_table,
                        file=file_name,
                        dest=job.processed_dir,
                    )

                processed_so_far += len(chunk)
                self._log(
                    "info",
                    "PROGRESS",
                    table=job.target_table,
                    processed=processed_so_far,
                    remaining=(total - processed_so_far),
                    total=total,
                )

            finally:
                if not self._keep_staged:
                    self._cleanup_staging_folder(chunk_folder)

                # cleanup local temp downloads
                for file_name, _ in chunk:
                    meta = downloads.get(file_name)
                    if meta:
                        self._safe_remove_temp(meta.get("path"))

    def _get_delta_schema_fields(self, job: LoaderJob) -> List[StructField]:
        try:
            delta_df = self._spark.read.table(job.target_table)
            return list(delta_df.schema.fields)
        except Exception:
            return []

    def _detect_delimiter_from_header(self, sample_path: str, fallback: str) -> str:
        try:
            head = mssparkutils.fs.head(sample_path)
            header_line = head.splitlines()[0] if head else ""
        except Exception:
            header_line = ""

        candidates, seen = [], set()
        for d in [fallback or ",", ",", "|", "\t", ";"]:
            if d and d not in seen:
                seen.add(d)
                candidates.append(d)

        counts = {d: header_line.count(d) for d in candidates}
        best = max(counts, key=lambda k: counts[k]) if counts else (fallback or ",")
        return best if counts.get(best, 0) > 0 else (fallback or ",")

    def _read_csv_attempt(
        self, paths: List[str], delimiter: str, header: bool
    ) -> DataFrame:
        return self._spark.read.options(
            header=str(header).lower(),
            delimiter=delimiter,
            multiLine="true",
            quote='"',
            escape="\\",
            mode="PERMISSIVE",
            enforceSchema="false",
            inferSchema="false",
            preferDate="false",
            columnNameOfCorruptRecord="_corrupt_record",
        ).csv(paths)

    def _read_csv_resilient(
        self, staged_paths: List[str], fallback_delim: str
    ) -> DataFrame:
        detected = self._detect_delimiter_from_header(
            staged_paths[0], fallback_delim or ","
        )
        order, seen = [], set()
        for d in [detected, fallback_delim, ",", "|", "\t", ";"]:
            if d and d not in seen:
                seen.add(d)
                order.append(d)

        last_err: Optional[Exception] = None
        for delim in order:
            try:
                df = self._read_csv_attempt(staged_paths, delim, header=True)
                if len(df.columns) >= 2:
                    self._log(
                        "info",
                        "CSV_READ_OK",
                        delimiter=repr(delim),
                        cols=len(df.columns),
                        path=staged_paths[0],
                    )
                    return df
                self._log(
                    "warning",
                    "CSV_DELIM_BAD",
                    delimiter=repr(delim),
                    cols=len(df.columns),
                    path=staged_paths[0],
                )
            except Exception as e:
                last_err = e
                self._log(
                    "warning",
                    "CSV_READ_FAIL",
                    delimiter=repr(delim),
                    err=str(e)[:250],
                    path=staged_paths[0],
                )

        best = detected
        df_nf = self._read_csv_attempt(staged_paths, best, header=False)
        first_row = df_nf.limit(1).collect()
        if first_row:
            header_values = [
                str(v) if v is not None else f"col_{i}"
                for i, v in enumerate(first_row[0])
            ]
            seen_cols, final_cols = set(), []
            for i, name in enumerate(header_values):
                base = re.sub(r"\s+", "_", name.strip()) or f"col_{i}"
                norm = re.sub(r"[^A-Za-z0-9_]", "", base)
                candidate, j = norm, 1
                while candidate in seen_cols:
                    candidate = f"{norm}_{j}"
                    j += 1
                seen_cols.add(candidate)
                final_cols.append(candidate)

            df_body = (
                df_nf.rdd.zipWithIndex()
                .filter(lambda r: r[1] > 0)
                .map(lambda r: r[0])
                .toDF(df_nf.schema)
            )
            self._log(
                "warning",
                "CSV_HEADER_PROMOTED",
                delimiter=repr(best),
                cols=len(final_cols),
                path=staged_paths[0],
            )
            return df_body.toDF(*final_cols)

        raise last_err or RuntimeError(
            "Failed to read CSVs with any delimiter/header strategy."
        )

    def _read_one_file_resilient(self, path: str, job: LoaderJob) -> DataFrame:
        is_activities = _normalize(job.target_table) == _normalize("marketo_activities")

        if is_activities:
            df = self._read_one_file_from_csv_ddl(path, job)
            self._log("info", "CSV_FROM_CSV_OK", path=path, cols=len(df.columns))

            df = self._force_string_cols(df, ["Marketo GUID", "MarketoGUID"])
        else:
            df = self._read_csv_resilient([path], job.delimiter or ",")
            self._log("info", "CSV_READ_OK_GENERIC", path=path, cols=len(df.columns))

        if "_corrupt_record" in df.columns:
            corrupt_cnt = df.filter(F.col("_corrupt_record").isNotNull()).count()
            self._log("info", "CORRUPT_RECORDS", path=path, corrupt_rows=corrupt_cnt)

        return df

    def _resolve_and_align_schema(
        self, df: DataFrame, job: LoaderJob
    ) -> Tuple[DataFrame, List[str], List[str]]:
        """
        Delta columns: cast to Delta dtypes.
        Extra CSV columns: keep as STRING (will be dropped before merge).
        """
        norm_map = {c: _normalize(c) for c in df.columns}
        df = df.toDF(*[norm_map[c] for c in df.columns])

        delta_fields = self._get_delta_schema_fields(job)
        delta_norm_to_field: Dict[str, StructField] = {
            _normalize(f.name): f for f in delta_fields
        }
        delta_names_ordered = [f.name for f in delta_fields]

        select_exprs: List[F.Column] = []
        for f in delta_fields:
            norm = _normalize(f.name)
            if norm in df.columns:
                src = F.col(norm)
                cleaned = F.when(src.isNull() | (src == ""), F.lit(None)).otherwise(src)
                select_exprs.append(cleaned.cast(f.dataType).alias(f.name))
            else:
                select_exprs.append(F.lit(None).cast(f.dataType).alias(f.name))

        extra_norms = [c for c in df.columns if c not in delta_norm_to_field]
        extra_cols_out: List[str] = []
        for en in extra_norms:
            select_exprs.append(F.col(en).cast(StringType()).alias(en))
            extra_cols_out.append(en)

        aligned = df.select(*select_exprs)
        return aligned, delta_names_ordered, extra_cols_out

    def _union_by_name_allow_missing(self, dfs: List[DataFrame]) -> DataFrame:
        if not dfs:
            raise ValueError("No dataframes to union.")
        if len(dfs) == 1:
            return dfs[0]
        return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)

    def _apply_dedup(
        self, df: DataFrame, merge_keys: List[str], dedup_key: Optional[str]
    ) -> DataFrame:
        if not merge_keys:
            return df
        if dedup_key and dedup_key in df.columns:
            nz = (
                F.when(F.col(dedup_key).isNull() | (F.col(dedup_key) == ""), F.lit(0))
                .otherwise(F.lit(1))
                .alias("__nz")
            )
            w = Window.partitionBy(*merge_keys).orderBy(F.desc("__nz"))
            return (
                df.withColumn("__nz", nz)
                .withColumn("__rn", F.row_number().over(w))
                .filter(F.col("__rn") == 1)
                .drop("__nz", "__rn")
            )

        w = Window.partitionBy(*merge_keys).orderBy(
            *(F.col(k).asc_nulls_last() for k in merge_keys)
        )
        return (
            df.withColumn("__rn", F.row_number().over(w))
            .filter(F.col("__rn") == 1)
            .drop("__rn")
        )

    def _flatten_json(self, df: DataFrame, job: LoaderJob) -> DataFrame:
        col_name = (job.flatten_nested_field or "").strip()
        keys = job.nested_fields or []
        if not col_name or not keys:
            return df

        want = _normalize(col_name)
        actual = next((c for c in df.columns if _normalize(c) == want), None)
        if not actual:
            return df

        parsed_col = "__parsed_json"
        norm_col = "__norm_json"

        df = df.withColumn(
            parsed_col,
            F.from_json(F.col(actual), MapType(StringType(), StringType())),
        )

        df = df.withColumn(
            norm_col,
            F.map_from_entries(
                F.transform(
                    F.map_entries(F.col(parsed_col)),
                    lambda x: F.struct(
                        F.regexp_replace(x["key"], r"\s+", "").alias("key"),
                        x["value"].alias("value"),
                    ),
                )
            ),
        )

        for k in keys:
            nk = re.sub(r"\s+", "", str(k))
            df = df.withColumn(nk, F.col(norm_col).getItem(nk))

        return df.drop(parsed_col, norm_col)

    def _download_single_file(
        self, sftp: SFTPClient, remote_path: str, local_path: str, file_name: str
    ) -> Tuple[str, str, int, float]:
        start = datetime.utcnow()

        self._log("info", "DOWNLOAD_START", file=file_name, remote=remote_path)

        def _do():
            # new client per thread
            client = SFTPClient(sftp._host, sftp._port, sftp._username, sftp._password)
            with client:
                ok = client.download_large_file(remote_path, local_path)
                if (
                    (not ok)
                    or (not os.path.exists(local_path))
                    or (os.path.getsize(local_path) == 0)
                ):
                    raise RuntimeError(f"Download failed/empty: {remote_path}")
            return True

        _with_retries(
            lambda: _do(),
            retries=self._download_retries,
            base_sleep=1.0,
            logger=self._logger,
            why=f"download:{file_name}",
        )

        size_bytes = os.path.getsize(local_path)
        dur_s = (datetime.utcnow() - start).total_seconds()

        self._log(
            "info",
            "DOWNLOAD_DONE",
            file=file_name,
            size_bytes=size_bytes,
            duration_sec=round(dur_s, 2),
        )
        return file_name, local_path, size_bytes, dur_s

    def _download_all_files_in_parallel(
        self, sftp: SFTPClient, discovered, job, max_workers=None
    ) -> Dict[str, Dict]:
        results: Dict[str, Dict] = {}
        futures = []

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            for file_name, _ in discovered:
                remote_path = posixpath.join(job.source_dir, file_name)
                temp_dir = tempfile.mkdtemp(prefix="sftp_dl_")
                local_path = os.path.join(temp_dir, file_name)
                futures.append(
                    executor.submit(
                        self._download_single_file,
                        sftp,
                        remote_path,
                        local_path,
                        file_name,
                    )
                )

            for f in as_completed(futures):
                name, path, size_bytes, dur_s = f.result()
                results[name] = {
                    "path": path,
                    "size_bytes": size_bytes,
                    "duration_sec": dur_s,
                }

        self._log(
            "info",
            "DOWNLOAD_SUMMARY",
            files=len(results),
            total_bytes=sum(v["size_bytes"] for v in results.values()),
        )
        return results

    def _discover_files(
        self,
        sftp: SFTPClient,
        job: LoaderJob,
        remote_dir: str,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> List[Tuple[str, date]]:
        files = sftp.listdir(remote_dir)
        discovered: List[Tuple[str, date]] = []

        for name in files:
            parsed_date = None
            if job.name_prefix:
                parsed_date = _parse_dated_filename(
                    name, job.name_prefix, job.date_format, start_date, end_date
                )
            if (parsed_date is None) and job.name_suffix:
                parsed_date = _parse_dated_filename(
                    name, job.name_suffix, job.date_format, start_date, end_date
                )

            if parsed_date:
                discovered.append((name, parsed_date))
                self._log(
                    "info",
                    "DISCOVERED_FILE",
                    table=job.target_table,
                    file=name,
                    date=parsed_date.isoformat(),
                )

        discovered.sort(key=lambda x: x[1])
        return discovered

    def _move_to_processed(
        self, sftp: SFTPClient, job: LoaderJob, remote_path: str, file_name: str
    ) -> None:
        processed_dir = job.processed_dir.rstrip("/")
        if not sftp.is_dir(processed_dir):
            sftp.makedirs(processed_dir)
        dest_path = posixpath.join(processed_dir, file_name)
        sftp.rename(remote_path, dest_path)

    @staticmethod
    def _safe_remove_temp(local_path: Optional[str]) -> None:
        try:
            if not local_path:
                return
            d = os.path.dirname(local_path)
            if os.path.isfile(local_path):
                os.remove(local_path)
            if d and os.path.isdir(d):
                shutil.rmtree(d, ignore_errors=True)
        except Exception:
            pass

    def _cleanup_staging_folder(self, folder_uri: str) -> None:
        try:
            if mssparkutils.fs.exists(folder_uri):
                mssparkutils.fs.rm(folder_uri, recurse=True)
                self._log("info", "STAGING_CLEANED", path=folder_uri)
        except Exception as e:
            self._log(
                "warning", "STAGING_CLEANUP_FAIL", path=folder_uri, err=str(e)[:300]
            )

    def _force_string_cols(self, df: DataFrame, cols: List[str]) -> DataFrame:
        """
        Force specific columns to STRING, matching by normalized name.
        This prevents numeric parsing / casting from collapsing IDs.
        """
        norm_to_actual = {_normalize(c): c for c in df.columns}

        for c in cols:
            want = _normalize(c)
            actual = norm_to_actual.get(want)
            if actual and actual in df.columns:
                df = df.withColumn(actual, F.col(actual).cast(StringType()))
        return df

    def _ddl_from_job_schema(self, job: LoaderJob) -> str:
        """
        Build a DDL schema string for from_csv() using job.schema names (backticked).
        Read everything as STRING; casting happens later in _resolve_and_align_schema().
        """
        if not job.schema:
            raise ValueError(
                f"job.schema required for from_csv reader: {job.target_table}"
            )

        return ", ".join([f"`{c['name']}` STRING" for c in job.schema])

    def _read_one_file_from_csv_ddl(self, path: str, job: LoaderJob) -> DataFrame:
        """
        Robust per-file read using text() + from_csv(DDL) to correctly parse rows where a column
        contains embedded JSON with commas/quotes (Marketo Secondary Attributes).
        """
        ddl = self._ddl_from_job_schema(job)

        raw = self._spark.read.text(path).select(F.col("value").alias("__line"))
        body = (
            raw.rdd.zipWithIndex()
            .filter(lambda x: x[1] > 0)
            .map(lambda x: x[0])
            .toDF(raw.schema)
        )

        opts = {
            "sep": job.delimiter or ",",
            "quote": '"',
            "escape": '"',  # ✅ handles "" escaping used by Marketo
            "mode": "PERMISSIVE",
        }

        return body.select(F.from_csv(F.col("__line"), ddl, opts).alias("__r")).select(
            "__r.*"
        )


if __name__ == "__main__":
    import sys
    from dotenv import load_dotenv

    load_dotenv()
    logging.basicConfig(
        stream=sys.stdout,
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    host = os.getenv("SFTP_HOST", "harborsidesftp.blob.core.windows.net")
    port = int(os.getenv("SFTP_PORT", "22"))
    username = os.getenv("SFTP_USERNAME", "harborsidesftp.insights360sftpuser")
    password = os.getenv("SFTP_PASSWORD")

    sftp_client = SFTPClient(host, port, username, password)

    loader = SFTPLoader(
        running_locally=True,
        sftp_client=sftp_client,
        config_path="insights_core/config/marketo/marketo_emails_activities_config.json",
        number_of_partitions=32,
        chunk_size=10,
        max_workers=6,
        staging_dir="/lakehouse/default/Files/sftp_downloads",
        keep_staged=False,
    )

    # Examples:
    # 1) incremental (date filtered)
    loader.load("2025-08-24", "2025-08-24", mode=IngestionMode.INCREMENTAL)

    # 2) historical_auto (no date filtering)
    # loader.load(mode=IngestionMode.HISTORICAL_AUTO)

    # 3) historical_date (date filtered, like incremental)
    # loader.load("2025-08-01", "2025-08-31", mode=IngestionMode.HISTORICAL_DATE)
