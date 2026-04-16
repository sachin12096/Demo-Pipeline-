import json
import logging
import os
import csv
import shutil
from dataclasses import dataclass
from typing import Dict, Iterator, List, Optional, Tuple

from pyspark.sql import SparkSession, DataFrame, Row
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
)

from insights_core.utils.spark_builder import SparkBuilder
from insights_core.deltalake.delta_lake import DeltaLake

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


@dataclass
class LoaderJob:
    source_dir: str
    target_table: str
    merge_keys: List[str]
    header: bool = True
    delimiter: str = ","
    infer_schema: bool = False
    schema: Optional[List[Dict]] = None


class CSVLoader:
    """
    ETL Loader that reads CSVs from a local directory and merges into Delta Lake.
    """

    def __init__(
        self,
        *,
        running_locally: bool = False,
        batch_size: int = 100000,
        logger: Optional[logging.Logger] = None,
        config_path: Optional[str] = "temp.json",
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

    def _load_config(self, path: Optional[str]) -> Dict:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)

    def _build_schema(self, schema_spec: Optional[List[Dict]]) -> Optional[StructType]:
        if not schema_spec:
            return None
        fields: List[StructField] = []
        for col in schema_spec:
            name = col["name"]
            typ = col.get("type", "string").lower()
            nullable = bool(col.get("nullable", True))
            dtype = _TYPE_MAP.get(typ)
            if dtype is None:
                raise ValueError(f"Unsupported schema type: {typ}")
            fields.append(StructField(name, dtype, nullable))
        return StructType(fields)

    def load(self) -> None:
        self._logger.info(f"CSVLoader: starting load (batch_size={self._batch_size})")

        for job in self._jobs:
            self._process_job(job)

        self._logger.info("CSVLoader: all jobs completed")

    def _process_job(self, job: LoaderJob) -> None:
        source_dir = job.source_dir

        self._logger.info(
            "Job start: src=%s → table=%s | infer_schema=%s",
            source_dir,
            job.target_table,
            job.infer_schema,
        )

        discovered = self._discover_files(job)
        if not discovered:
            self._logger.info(
                f"Job for source {job.source_dir}: no matching files to process."
            )
            return

        configured_schema = self._build_schema(job.schema)

        success_count = 0
        failure_count = 0
        total_rows = 0

        for file_name in discovered:
            local_csv_path = os.path.join(source_dir, file_name)
            self._logger.info(
                "File start: %s header=%s delimiter='%s'",
                local_csv_path,
                job.header,
                job.delimiter,
            )

            try:
                schema_to_use = self._resolve_the_schema_for_csv_file(
                    configured_schema, file_name, job, local_csv_path
                )

                row_count = self._load_in_batches_and_write_to_delta(
                    file_name, job, local_csv_path, schema_to_use
                )
                total_rows += row_count

                success_count += 1
                self._logger.info(f"File done: {file_name} | total_rows={row_count}")

            except Exception as e:
                failure_count += 1
                self._logger.exception(
                    "File FAILED: %s | reason=%s | action=skip_and_continue",
                    file_name,
                    str(e),
                )
                continue

        self._logger.info(
            "Job summary: source_dir=%s success=%d failure=%d total_rows=%d",
            job.source_dir,
            success_count,
            failure_count,
            total_rows,
        )

    def _load_in_batches_and_write_to_delta(
        self, file_name, job, local_csv, schema_to_use
    ):
        batch_idx = 0
        total_rows = 0
        for batch_idx, batch_rows, batch_df in self._read_csv_in_batches_to_spark(
            local_csv, job, schema_to_use
        ):
            self._logger.info(
                "Batch start: file=%s batch=%d rows=%d",
                file_name,
                batch_idx,
                batch_rows,
            )
            self._delta_lake.merge_into_table(
                source_df=batch_df,
                target_table=job.target_table,
                merge_columns=job.merge_keys,
                update_all=True,
            )
            total_rows += batch_rows
            self._logger.info(
                "Batch done: file=%s batch=%d rows=%d cumulative_rows=%d",
                file_name,
                batch_idx,
                batch_rows,
                total_rows,
            )
        return total_rows

    def _resolve_the_schema_for_csv_file(
        self, configured_schema, file_name, job, local_csv
    ):
        schema_to_use = configured_schema
        if schema_to_use is None:
            cols = self._read_header(local_csv, job)
            schema_to_use = StructType(
                [StructField(c, StringType(), True) for c in cols]
            )
            self._logger.info(
                "Schema defaulted to all-string for %s with %d columns",
                file_name,
                len(cols),
            )
        return schema_to_use

    def _discover_files(self, job: LoaderJob) -> List[str]:
        source_dir = job.source_dir
        if not os.path.isdir(source_dir):
            self._logger.warning(f"Source directory not found: {source_dir}")
            return []

        files = [f for f in os.listdir(source_dir) if f.lower().endswith(".csv")]
        self._logger.info(f"Discovery: FOUND {len(files)} csv files in {source_dir}")
        return files

    def _read_header(self, local_csv: str, job: LoaderJob) -> List[str]:
        with open(local_csv, "r", encoding="utf-8") as f:
            reader = csv.reader(f, delimiter=job.delimiter)
            first = next(reader)
            if job.header:
                return first
            return [f"_c{i}" for i in range(len(first))]

    def _apply_schema_casts(self, df: DataFrame, schema: StructType) -> DataFrame:
        for field in schema.fields:
            col = F.col(field.name)

            # Normalize empty strings to null
            base_col = F.when(col.isNull() | (col == ""), F.lit(None)).otherwise(col)

            if isinstance(field.dataType, TimestampType):
                # Example: M/d/yyyy h:mm:ss a
                casted_col = F.expr(
                    f"try_to_timestamp({field.name}, 'M/d/yyyy h:mm:ss a')"
                )

            elif isinstance(field.dataType, DateType):
                # Normalize commas out of possible Excel serial numbers
                numeric_clean = F.regexp_replace(base_col, ",", "")

                # A numeric date could be an integer or a float string
                is_numeric = numeric_clean.rlike("^[0-9]+(\\.[0-9]+)?$")

                casted_col = F.coalesce(
                    F.when(
                        ~is_numeric, F.expr(f"try_to_timestamp({field.name}, 'M/d/yy')")
                    ).otherwise(F.lit(None)),
                    F.when(
                        ~is_numeric,
                        F.expr(f"try_to_timestamp({field.name}, 'MM/d/yy')"),
                    ).otherwise(F.lit(None)),
                    F.when(
                        ~is_numeric,
                        F.expr(f"try_to_timestamp({field.name}, 'M/dd/yy')"),
                    ).otherwise(F.lit(None)),
                    F.when(
                        ~is_numeric,
                        F.expr(f"try_to_timestamp({field.name}, 'MM/dd/yy')"),
                    ).otherwise(F.lit(None)),
                    F.when(
                        ~is_numeric,
                        F.expr(f"try_to_timestamp({field.name}, 'M/d/yyyy')"),
                    ).otherwise(F.lit(None)),
                    F.when(
                        ~is_numeric,
                        F.expr(f"try_to_timestamp({field.name}, 'MM/d/yyyy')"),
                    ).otherwise(F.lit(None)),
                    F.when(
                        ~is_numeric,
                        F.expr(f"try_to_timestamp({field.name}, 'M/dd/yyyy')"),
                    ).otherwise(F.lit(None)),
                    F.when(
                        ~is_numeric,
                        F.expr(f"try_to_timestamp({field.name}, 'MM/dd/yyyy')"),
                    ).otherwise(F.lit(None)),
                    # Excel serial numbers (integer or float, with/without commas)
                    F.when(
                        is_numeric,
                        F.expr(
                            f"date_add(DATE '1899-12-30', try_cast(regexp_replace({field.name}, ',', '') AS int))"
                        ),
                    ).otherwise(F.lit(None)),
                )
            elif isinstance(field.dataType, IntegerType):
                # Remove commas from thousands separators
                cleaned = F.regexp_replace(base_col, ",", "")
                casted_col = cleaned.cast(field.dataType)
            else:
                casted_col = base_col.cast(field.dataType)

            df = df.withColumn(field.name, casted_col)

        return df

    def _read_csv_in_batches_to_spark(
        self,
        local_csv: str,
        job: LoaderJob,
        schema: StructType,
    ) -> Iterator[Tuple[int, int, DataFrame]]:
        """Stream local CSV into Spark DataFrames in fixed-size row batches.
        Yields: (batch_index, row_count, DataFrame)
        """
        batched_rows: List[Row] = []
        cols = [f.name for f in schema.fields]
        batch_idx = -1

        with open(local_csv, "r", encoding="utf-8") as f:
            reader = csv.reader(f, delimiter=job.delimiter)

            if job.header:
                try:
                    next(reader)  # skip header
                except StopIteration:
                    return  # empty file

            for rec in reader:
                if len(rec) != len(cols):
                    self._logger.warning(
                        f"Skipping row in {local_csv} due to column count mismatch. Expected {len(cols)}, got {len(rec)}. Row: {rec}"
                    )
                    continue
                row = dict(zip(cols, rec))
                batched_rows.append(Row(**row))
                if len(batched_rows) >= self._batch_size:
                    batch_idx += 1
                    df = self._load_to_spark_df_and_typecast(batched_rows, schema)
                    yield batch_idx, len(batched_rows), df
                    batched_rows = []

        if batched_rows:
            batch_idx += 1
            df = self._load_to_spark_df_and_typecast(batched_rows, schema)
            yield batch_idx, len(batched_rows), df

    def _load_to_spark_df_and_typecast(self, batched_rows, schema):
        df = self._spark.createDataFrame(batched_rows)
        if schema is not None:
            df = self._apply_schema_casts(df, schema)
        return df


if __name__ == "__main__":
    import sys
    import dotenv

    dotenv.load_dotenv()

    logging.basicConfig(
        stream=sys.stdout,
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
    )

    # This is an example of how to run the loader.
    # It assumes a configuration file is available at 'temp.json'
    # in the root of the project, as per the user's request.
    # The 'source_dir' in the config should be an accessible path.

    loader = CSVLoader(
        running_locally=True,
        batch_size=10000,
        config_path="insights_core/config/ga4/ga4_mapping_config.json",
    )
    loader.load()
