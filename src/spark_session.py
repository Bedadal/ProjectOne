from pyspark.sql import SparkSession
import os

def get_spark_session():
    postgres_jar = "file:///C:/spark-jars/postgresql-42.7.3.jar"

    spark = (
        SparkSession.builder
        .appName("Apple Data Analysis")
        .config("spark.jars", postgres_jar)
        .config("spark.sql.warehouse.dir", "file:///C:/tmp/spark-warehouse")
        .getOrCreate()
    )
    return spark


