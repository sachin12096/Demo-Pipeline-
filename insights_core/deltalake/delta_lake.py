from pyspark.sql import SparkSession, DataFrame
from delta.tables import DeltaTable
from typing import List, Optional

import logging


class DeltaLake:
    """
    A class for loading data into Delta Lake tables.
    Supports merge operations, table reading, and basic Delta Lake operations.
    """

    def __init__(self, spark_session: Optional[SparkSession] = None, logger=None):
        """
        Initialize the DeltaLake.
        """
        self._spark = spark_session
        self._logger = logger or logging.getLogger()

    def merge_into_table(
        self,
        source_df: DataFrame,
        target_table: str,
        merge_columns: Optional[List[str]] = None,
        update_all: bool = True,
        *,
        delete_missing: bool = False,
        fail_on_empty_source: bool = True,
    ) -> None:
        """
        Merge source DataFrame into existing Delta table.

        delete_missing:
          - If True, deletes target rows that are not present in source_df
            (WHEN NOT MATCHED BY SOURCE THEN DELETE).
          - Only use this when source_df represents the full desired snapshot.

        fail_on_empty_source:
          - If True and delete_missing=True, abort merge when source_df is empty
            to prevent wiping the target due to upstream issues.
        """
        try:
            # If source is empty and we'd delete missing, protect the table.
            if delete_missing and fail_on_empty_source:
                if len(source_df.take(1)) == 0:
                    raise ValueError(
                        f"Refusing to merge with delete_missing=True into {target_table} "
                        f"because source_df is empty."
                    )

            # Create table if missing.
            if not self._table_exists(target_table):
                self._logger.info(
                    f"Table {target_table} doesn't exist. Creating new table."
                )
                source_df.write.format("delta").mode("overwrite").saveAsTable(
                    target_table
                )
                return

            if merge_columns is None:
                merge_columns = source_df.columns

            target_delta = DeltaTable.forName(self._spark, target_table)

            merge_condition = " AND ".join(
                [f"target.{c} = source.{c}" for c in merge_columns]
            )

            merge_builder = (
                target_delta.alias("target")
                .merge(source_df.alias("source"), merge_condition)
                .withSchemaEvolution()
            )

            if update_all:
                merge_builder = (
                    merge_builder.whenMatchedUpdateAll().whenNotMatchedInsertAll()
                )
            else:
                merge_builder = merge_builder.whenNotMatchedInsertAll()

            if delete_missing:
                merge_builder = merge_builder.whenNotMatchedBySourceDelete()

            merge_builder.execute()

        except Exception as e:
            self._logger.error(f"Error merging into {target_table}: {str(e)}")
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
            if (
                table_name.startswith("/")
                or table_name.startswith("s3://")
                or table_name.startswith("hdfs://")
            ):
                # It's a path
                df = self._spark.read.format("delta").load(table_name)
            else:
                # It's a table name
                df = self._spark.read.table(table_name)

            self._logger.info(f"Successfully read table {table_name}")
            return df

        except Exception as e:
            self._logger.error(f"Error reading table {table_name}: {str(e)}")
            raise

    def upsert_data(
        self, source_df: DataFrame, target_table: str, key_columns: List[str]
    ) -> None:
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
            self._logger.info(f"Successfully appended data to {target_table}")
        except Exception as e:
            self._logger.error(f"Error appending to {target_table}: {str(e)}")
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
            self._logger.info(f"Successfully overwritten table {target_table}")
        except Exception as e:
            self._logger.error(f"Error overwriting {target_table}: {str(e)}")
            raise

    def reconcile_snapshot(
        self,
        source_df: DataFrame,
        target_table: str,
        key_columns: List[str],
        *,
        fail_on_empty_source: bool = True,
    ) -> None:
        """Convenience wrapper for snapshot reconcile (upsert + delete missing)."""
        self.merge_into_table(
            source_df,
            target_table,
            merge_columns=key_columns,
            update_all=True,
            delete_missing=True,
            fail_on_empty_source=fail_on_empty_source,
        )

    def _table_exists(self, table_name: str) -> bool:
        """Check if a table exists."""
        try:
            self._spark.read.table(table_name).limit(1).collect()
            return True
        except Exception as e:
            self._logger.warning(f"Table {table_name} does not exist: {str(e)}")
            return False


# Example usage
if __name__ == "__main__":
    import sys

    logging.basicConfig(
        stream=sys.stdout,
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )
    from insights_core.utils.spark_builder import SparkBuilder

    spark = SparkBuilder(running_locally=True).create_session()
    delta_lake = DeltaLake(spark_session=spark)
    columns = ["id", "name", "department", "salary"]

    # # Create sample data
    # data = [
    #     (1, "Alice", "Engineering", 75000),
    #     (2, "Bob", "Marketing", 60000),
    #     (3, "Carol", "Engineering", 85000),
    # ]
    # df = spark.createDataFrame(data, columns)
    #
    # # Create initial table
    # delta_lake.overwrite_table(df, "employees")
    #
    result = delta_lake.read_delta_table("employees")
    result.show()

    # Create update data
    update_data = [
        (1, "Alice", "Engineering", 80000),  # Updated salary
        (11, "David", "Sales", 55000),
    ]  # New employee
    update_df = delta_lake._spark.createDataFrame(update_data, columns)

    # Merge based on ID column
    delta_lake.merge_into_table(
        update_df, "employees", merge_columns=["id"], update_all=True
    )

    # Read and show result
    result = delta_lake.read_delta_table("employees")
    result.show()

    spark.sql("SHOW TABLES").show()

    print(spark.sparkContext.getConf().getAll())
