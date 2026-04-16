# from pyspark.sql import SparkSession
#
# # Create Spark session
# spark = SparkSession._builder.appName("SimpleDelta") \
#     .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
#     .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
#     .getOrCreate()
#
# # Create small DataFrame
# data = [("Alice", 25), ("Bob", 30), ("Carol", 35)]
# columns = ["name", "age"]
# df = spark.createDataFrame(data, columns)
#
# # Save as table
# df.write.mode("overwrite").format("delta").saveAsTable("people")
#
# # Verify
# df.show()
# spark.sql("SELECT * FROM people").show()
#
# spark.stop()


# import pyspark
# print(pyspark.__version__)
#
# spark = pyspark.sql.SparkSession._builder.getOrCreate()
# print(spark.version)  # Spark version
# print(spark.sparkContext._jvm.scala.util.Properties.versionString())


