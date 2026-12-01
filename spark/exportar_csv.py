"""Exporta las tablas `focos` y `resultado` de /clean/ a CSV en /export/, para cargarlas en
Elasticsearch con scripts/cargar_es.py. Cada tabla queda en un único archivo con encabezado.

Ejecución (PowerShell, desde la carpeta del repositorio):
  docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/exportar_csv.py 2>$null
"""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("exportar-csv").getOrCreate()
for tabla in ["focos", "resultado"]:
    df = spark.read.parquet(f"hdfs://namenode:9000/clean/{tabla}/")
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"hdfs://namenode:9000/export/{tabla}/")
    print(f"{tabla}: {df.count()} filas -> /export/{tabla}/")
spark.stop()
