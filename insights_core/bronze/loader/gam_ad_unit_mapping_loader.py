import logging
from typing import Optional
from insights_core.utils.spark_builder import SparkBuilder
from insights_core.deltalake.delta_lake import DeltaLake
import re
import sys


class GamAdUnitMappingLoader:
    def __init__(
        self,
        source_path: str,
        target_table: str = "gam_ad_unit_publication_bu_mapping",
        running_locally: bool = False,
        logger: Optional[logging.Logger] = None,
    ):
        self._logger = logger or logging.getLogger(__name__)
        self._source_path = source_path
        if not self._source_path:
            raise ValueError("Source csv path must be provided")
        self._target_table = target_table
        self._spark = SparkBuilder(
            running_locally=running_locally, logger=self._logger
        ).create_session()
        self._delta_lake = DeltaLake(spark_session=self._spark, logger=self._logger)

    def _sanitize_column_names(self, df):
        pattern = re.compile(r"\W")
        new_columns = [pattern.sub("", c.replace(" ", "_")) for c in df.columns]
        for old_col, new_col in zip(df.columns, new_columns):
            if old_col != new_col:
                df = df.withColumnRenamed(old_col, new_col)
        return df

    def _write_to_delta_lake(self, spark_df):
        self._logger.info(
            f"Sanitizing and writing DataFrame to Delta Lake table {self._target_table}"
        )
        sanitized_df = self._sanitize_column_names(spark_df)
        self._delta_lake.merge_into_table(
            source_df=sanitized_df, target_table=self._target_table
        )
        self._logger.info(f"Data loaded into {self._target_table} successfully.")

    def _load_csv(self):
        self._logger.info(f"Loading CSV data from {self._source_path}")
        df = (
            self._spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(self._source_path)
        )
        return df

    def load(self):
        df = self._load_csv()
        self._logger.info(
            f"Loaded DataFrame with {df.count()} rows and {len(df.columns)} columns"
        )
        self._write_to_delta_lake(df)
        self._logger.info("Process Completed")


if __name__ == "__main__":
    logging.basicConfig(
        stream=sys.stdout,
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )
    loader = GamAdUnitMappingLoader(running_locally=True)
    loader.load()
