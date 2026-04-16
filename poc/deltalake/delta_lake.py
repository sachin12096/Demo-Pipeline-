from pyspark.sql import SparkSession, DataFrame
from delta.tables import DeltaTable
from typing import List, Optional

import logging


class DeltaLake:
    """
    A class for loading data into Delta Lake tables.
    Supports merge operations, table reading, and basic Delta Lake operations.
    """

    def __init__(self, spark_session: Optional[SparkSession] = None):
        """
        Initialize the DeltaLake.

        Args:
            spark_session: Optional SparkSession. If None, creates a new session.
        """
        self.spark = spark_session
        self.logger = logging.getLogger(__name__)

    def merge_into_table(self,
                         source_df: DataFrame,
                         target_table: str,
                         merge_columns: Optional[List[str]] = None,
                         update_all: bool = True) -> None:
        """
        Merge source DataFrame into existing Delta table.

        Args:
            source_df: Source DataFrame to merge
            target_table: Target Delta table name or path
            merge_columns: Columns to use for matching. If None, uses all columns as keys
            update_all: If True, updates all columns. If False, only inserts new records
        """
        try:
            # Check if table exists
            if not self._table_exists(target_table):
                self.logger.info(f"Table {target_table} doesn't exist. Creating new table.")
                source_df.write.format("delta").mode("overwrite").saveAsTable(target_table)
                return

            # Get merge columns
            if merge_columns is None:
                merge_columns = source_df.columns

            # Load target table
            target_delta = DeltaTable.forName(self.spark, target_table)

            # Create merge condition
            merge_condition = " AND ".join([f"target.{col} = source.{col}" for col in merge_columns])

            # Perform merge
            merge_builder = target_delta.alias("target").merge(
                source_df.alias("source"),
                merge_condition
            )

            if update_all:
                # Update existing and insert new
                merge_builder = merge_builder.whenMatchedUpdateAll().whenNotMatchedInsertAll()
            else:
                # Only insert new records
                merge_builder = merge_builder.whenNotMatchedInsertAll()

            merge_builder.execute()
            self.logger.info(f"Successfully merged data into {target_table}")

        except Exception as e:
            self.logger.error(f"Error merging into {target_table}: {str(e)}")
            raise

    def read_delta_table(self, table_name: str) -> DataFrame:
        """
        Read a Delta table and return as DataFrame.

        Args:
            table_name: Name or path of the Delta table

        Returns:
            DataFrame containing the table data
        """
        try:
            if table_name.startswith("/") or table_name.startswith("s3://") or table_name.startswith("hdfs://"):
                # It's a path
                df = self.spark.read.format("delta").load(table_name)
            else:
                # It's a table name
                df = self.spark.read.table(table_name)

            self.logger.info(f"Successfully read table {table_name}")
            return df

        except Exception as e:
            self.logger.error(f"Error reading table {table_name}: {str(e)}")
            raise

    def upsert_data(self,
                    source_df: DataFrame,
                    target_table: str,
                    key_columns: List[str]) -> None:
        """
        Upsert data into Delta table (update if exists, insert if not).

        Args:
            source_df: Source DataFrame
            target_table: Target table name
            key_columns: Columns to use as keys for matching
        """
        self.merge_into_table(source_df, target_table, key_columns, update_all=True)

    def append_data(self, source_df: DataFrame, target_table: str) -> None:
        """
        Append data to Delta table without any merge logic.

        Args:
            source_df: Source DataFrame to append
            target_table: Target table name
        """
        try:
            source_df.write.format("delta").mode("append").saveAsTable(target_table)
            self.logger.info(f"Successfully appended data to {target_table}")
        except Exception as e:
            self.logger.error(f"Error appending to {target_table}: {str(e)}")
            raise

    def overwrite_table(self, source_df: DataFrame, target_table: str) -> None:
        """
        Overwrite entire Delta table with new data.

        Args:
            source_df: Source DataFrame
            target_table: Target table name
        """
        try:
            source_df.write.format("delta").mode("overwrite").saveAsTable(target_table)
            self.logger.info(f"Successfully overwritten table {target_table}")
        except Exception as e:
            self.logger.error(f"Error overwriting {target_table}: {str(e)}")
            raise

    def _table_exists(self, table_name: str) -> bool:
        """Check if a table exists."""
        try:
            self.spark.read.table(table_name).limit(1).collect()
            return True
        except:
            return False


# Example usage
if __name__ == "__main__":

    delta_lake = DeltaLake(spark_session=spark)

    # Create sample data
    data = [(1, "Alice", "Engineering", 75000),
            (2, "Bob", "Marketing", 60000),
            (3, "Carol", "Engineering", 85000)]
    columns = ["id", "name", "department", "salary"]
    df = spark.createDataFrame(data, columns)

    # Create initial table
    delta_lake.overwrite_table(df, "employees")

    # # Create update data
    # update_data = [(1, "Alice", "Engineering", 80000),  # Updated salary
    #                (4, "David", "Sales", 55000)]  # New employee
    # update_df = delta_lake.spark.createDataFrame(update_data, columns)
    #
    # # Merge based on ID column
    # delta_lake.merge_into_table(update_df, "employees", merge_columns=["id"])
    #
    # # Read and show result
    # result = delta_lake.read_delta_table("employees")
    # result.show()
