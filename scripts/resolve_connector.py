from pyspark.sql import SparkSession
spark = SparkSession.builder.master('local[1]').appName('resolve-connector').getOrCreate()
spark.stop()
