import logging

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


class SparkBuilder:
    def __init__(
        self, app_name="BronzeLayerSession", running_locally=False, logger=None
    ):
        """
        Initialize SparkBuilder with configuration options.

        Args:
            app_name (str): Name of the Spark application
            running_locally (bool): Whether running locally or in distributed environment
        """
        self._app_name = app_name
        self._running_locally = running_locally
        self._builder = None
        self._logger = logger or logging.getLogger()
        self._setup_builder()

    def _setup_builder(self):
        """Set up the Spark session builder with Delta Lake configuration."""
        self._builder = (
            SparkSession.builder.appName(self._app_name)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
            .config("spark.sql.warehouse.dir", "bronze/Tables")
            .config("spark.sql.catalogImplementation", "hive")
            .config(
                "javax.jdo.option.ConnectionURL", "jdbc:derby:metastore_db;create=true"
            )
        )

    def add_config(self, key, value):
        """
        Add additional Spark configuration.
        """
        if self._builder:
            self._builder = self._builder.config(key, value)
        return self

    def set_master(self, master):
        """
        Set Spark master URL.
        """
        if self._builder:
            self._builder = self._builder.master(master)
        return self

    def create_session(self):
        """
        Create and return the Spark session.
        """
        if not self._running_locally:
            spark_session = self._builder.getOrCreate()
            self._logger.info("Spark Fabric Setup Complete")
            return spark_session

        spark_session = configure_spark_with_delta_pip(self._builder).getOrCreate()
        self._logger.info("Spark Local Setup Complete")
        return spark_session


if __name__ == "__main__":
    # Example usage
    # Create a Spark session for a distributed application
    spark_builder = SparkBuilder("MyDistributedApp", running_locally=False)
    spark = spark_builder.create_session()
