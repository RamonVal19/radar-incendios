from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("exportar-csv").getOrCreate()
for tabla in ["focos", "resultado"]:
    df = spark.read.parquet(f"hdfs://namenode:9000/clean/{tabla}/")
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"hdfs://namenode:9000/export/{tabla}/")
    print(f"{tabla}: {df.count()} filas -> /export/{tabla}/")
spark.stop()
