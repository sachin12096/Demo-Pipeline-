import logging
from typing import Optional
from insights_core.utils.spark_builder import SparkBuilder
from insights_core.deltalake.delta_lake import DeltaLake
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import re
import sys


class MatomoSiteMappingLoader:
    """
    Loader class to read Matomo → Publication/Brand/Specialty mapping CSV
    and write it into Delta Lake as a gold lookup table.
    """

    def __init__(
        self,
        source_path: str,
        target_table: str = "matomo_site_publication_brand_speciality_mapping",
        running_locally: bool = False,
        logger: Optional[logging.Logger] = None,
    ):
        self._logger = logger or logging.getLogger(__name__)
        self._source_path = source_path
        if not self._source_path:
            raise ValueError("Source CSV path must be provided")
        self._target_table = target_table
        self._spark = SparkBuilder(
            running_locally=running_locally, logger=self._logger
        ).create_session()
        self._delta_lake = DeltaLake(spark_session=self._spark, logger=self._logger)

    def _sanitize_column_names(self, df):
        """Clean column names to be Delta Lake–friendly."""
        pattern = re.compile(r"\W")
        new_columns = [pattern.sub("", c.replace(" ", "_")) for c in df.columns]
        for old_col, new_col in zip(df.columns, new_columns):
            if old_col != new_col:
                df = df.withColumnRenamed(old_col, new_col)
        return df

    def _write_to_delta_lake(self, spark_df):
        """Write sanitized dataframe to Delta table."""
        self._logger.info(
            f"Writing Matomo mapping data into Delta table {self._target_table}"
        )
        sanitized_df = self._sanitize_column_names(spark_df)
        self._delta_lake.merge_into_table(
            source_df=sanitized_df, target_table=self._target_table
        )
        self._logger.info(f"Data loaded into {self._target_table} successfully.")

    def _load_csv(self):
        """Read the Matomo mapping CSV file."""
        self._logger.info(f"Loading CSV data from {self._source_path}")
        df = (
            self._spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(self._source_path)
        )

        # Clean column names (strip whitespaces, remove BOM)
        for col in df.columns:
            clean_col = col.strip().replace("ï»¿", "")
            if clean_col != col:
                df = df.withColumnRenamed(col, clean_col)

        # Forward-fill missing values for ID, Matomo Measurable Name, and BU
        window_spec = Window.orderBy(F.monotonically_increasing_id())

        df = (
            df.withColumn("ID", F.last("ID", ignorenulls=True).over(window_spec))
            .withColumn(
                "Matomo Measurable Name",
                F.last("Matomo Measurable Name", ignorenulls=True).over(window_spec),
            )
            .withColumn("BU", F.last("BU", ignorenulls=True).over(window_spec))
        )

        df = df.dropna(subset=["ID"])  # remove any trailing garbage rows

        self._logger.info("Schema after cleaning and filling:")
        df.printSchema()
        df.show(10, truncate=False)
        return df

    def load(self):
        """Main entrypoint — read CSV and load into Delta."""
        df = self._load_csv()
        self._logger.info(
            f"Loaded Matomo mapping DataFrame with {df.count()} rows and {len(df.columns)} columns"
        )
        self._write_to_delta_lake(df)
        self._logger.info("Matomo mapping load completed successfully.")


if __name__ == "__main__":
    logging.basicConfig(
        stream=sys.stdout,
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )
    # Example usage
    loader = MatomoSiteMappingLoader(
        source_path="/path/to/Matomo_SiteID_Mapping.csv", running_locally=True
    )
    loader.load()
