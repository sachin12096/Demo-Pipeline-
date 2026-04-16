import os
import random
import logging
from typing import List
from pyspark.sql.functions import lit
from datetime import date
from insights_core.deltalake.delta_lake import DeltaLake
from insights_core.utils.spark_builder import SparkBuilder


class SF_GAM_MappingGenerator:
    """
    Randomly generates a one-to-many mapping between Salesforce Line Item IDs and GAM Line Item IDs,
    read from CSVs, and writes it to a Delta table.
    """

    def __init__(
        self,
        sf_csv_path: str,
        gam_csv_path: str,
        target_table: str = "sf_gam_line_item_mapping",
        running_locally: bool = False,
        logger: logging.Logger = None,
    ):
        self.sf_csv_path = sf_csv_path
        self.gam_csv_path = gam_csv_path
        self.target_table = target_table
        self._logger = logger or logging.getLogger(__name__)

        # Initialize Spark + Delta
        self._spark = SparkBuilder(
            running_locally=running_locally, logger=self._logger
        ).create_session()
        self._delta_lake = DeltaLake(spark_session=self._spark, logger=self._logger)

        # Load data from CSVs
        self.sf_ids = self._load_ids_from_csv(self.sf_csv_path, "Id")
        self.gam_ids = self._load_ids_from_csv(self.gam_csv_path, "LINE_ITEM_ID")

    def _load_ids_from_csv(self, file_path: str, column_name: str) -> List[str]:
        """Read IDs from a CSV file inside Fabric Lakehouse."""
        self._logger.info(f"📥 Loading IDs from {file_path} ...")
        df = self._spark.read.format("csv").option("header", "true").load(file_path)
        ids = [row[column_name] for row in df.select(column_name).distinct().collect()]
        self._logger.info(f"✅ Loaded {len(ids)} unique IDs from {file_path}.")
        return ids

    def _generate_mapping(self, min_links: int = 1, max_links: int = 4):
        """
        For each Salesforce Line Item ID, randomly assign 1–N GAM IDs.
        """
        mapping_data = []
        for sf_id in self.sf_ids:
            n_links = random.randint(min_links, max_links)
            gam_sample = random.sample(self.gam_ids, min(len(self.gam_ids), n_links))
            for gam_id in gam_sample:
                mapping_data.append((sf_id, gam_id))
        self._logger.info(f"Generated {len(mapping_data)} random mappings.")
        return mapping_data

    def _write_to_delta(self, data):
        df = self._spark.createDataFrame(
            data, ["salesforce_line_item_id", "gam_line_item_id"]
        )
        df = df.withColumn(
            "ingestion_date", lit(os.getenv("RUN_DATE") or str(date.today()))
        )
        self._logger.info(
            f"Writing {df.count()} records to Delta table: {self.target_table}"
        )
        self._delta_lake.merge_into_table(source_df=df, target_table=self.target_table)

    def run(self, min_links: int = 1, max_links: int = 4):
        mapping_data = self._generate_mapping(min_links=min_links, max_links=max_links)
        self._write_to_delta(mapping_data)
        self._logger.info("✅ Random SF–GAM mapping generation completed successfully.")


if __name__ == "__main__":
    import sys
    from dotenv import load_dotenv

    load_dotenv()

    logging.basicConfig(
        stream=sys.stdout,
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    sf_csv = "Files/salesforce_line_item_ids/part-00000-abc.csv"
    gam_csv = "Files/gam_line_item_ids/part-00000-xyz.csv"

    generator = SF_GAM_MappingGenerator(
        sf_csv_path=sf_csv,
        gam_csv_path=gam_csv,
        target_table="sf_gam_line_item_mapping",
        running_locally=False,
    )

    generator.run(min_links=1, max_links=3)
