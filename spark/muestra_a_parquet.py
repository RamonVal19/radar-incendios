"""Convierte los CSV de data/sample/ a Parquet en HDFS, con la misma estructura que generan
los trabajos de Spark sobre los datos reales.

Responsable: Matías Vera. Contrato: schemas/esquemas.md.

Permite probar Hive con archivos equivalentes a los de la ejecución final: Los mismos tipos
del contrato, Parquet escrito por Spark y `resultado` particionada por `anio` y `zona`
(carpetas anio=2025/zona=-37/). También permite comprobar que Hive interpreta
correctamente las fechas (tipo date) que escribe Spark.

Los tipos se fijan con un esquema explícito en lugar de inferirse, porque Hive 3 no puede
leer una columna Parquet INT64 (bigint) declarada como INT, y Spark guarda como bigint
cualquier conteo obtenido con count() si no se convierte explícitamente.

Ejecución (PowerShell, desde la carpeta del repositorio):
  docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/muestra_a_parquet.py
Revisión:
  docker exec namenode hdfs dfs -ls -R /prueba/resultado

Opcionalmente, muestra_a_parquet.py <carpeta_entrada> <carpeta_salida> permite usar otras rutas.
"""
import sys

from pyspark.sql import SparkSession
from pyspark.sql.types import (BooleanType, DateType, DoubleType, IntegerType,
                               StringType, StructField, StructType)

# ---------------------------------------------------------------------------
# Rutas (pueden indicarse como argumentos)
# ---------------------------------------------------------------------------
ENTRADA = "file:///opt/proyecto/data/sample/"
SALIDA = "hdfs://namenode:9000/prueba/"

if len(sys.argv) >= 3:
    ENTRADA, SALIDA = sys.argv[1], sys.argv[2]
ENTRADA = ENTRADA.rstrip("/") + "/"
SALIDA = SALIDA.rstrip("/") + "/"

S, D, I, B, F = StringType(), DoubleType(), IntegerType(), BooleanType(), DateType()


def esquema(*columnas):
    return StructType([StructField(nombre, tipo, True) for nombre, tipo in columnas])


# Esquemas según schemas/esquemas.md, en el mismo orden que los CSV
ESQUEMAS = {
    "celdas": esquema(("celda_id", S), ("lat_celda", D), ("lon_celda", D), ("zona", I),
                      ("es_control", B)),
    "focos": esquema(("fecha", F), ("hora_utc", S), ("lat", D), ("lon", D), ("celda_id", S),
                     ("frp", D), ("confidence", S), ("daynight", S)),
    "clima_horario": esquema(("fecha", F), ("hora", I), ("celda_id", S), ("temp", D), ("hr", D),
                             ("viento", D), ("rafaga", D), ("lluvia_hora", D)),
    "clima_diario": esquema(("fecha", F), ("celda_id", S), ("tmax", D), ("hr_min", D),
                            ("viento_max", D), ("rafaga_max", D), ("lluvia_dia", D),
                            ("horas_regla", I), ("horas_regla_rafaga", I)),
    "resultado": esquema(("fecha", F), ("anio", I), ("temporada", I), ("es_validacion", B),
                         ("celda_id", S), ("lat_celda", D), ("lon_celda", D), ("zona", I),
                         ("es_control", B), ("n_focos", I), ("frp_total", D), ("tmax", D),
                         ("hr_min", D), ("viento_max", D), ("rafaga_max", D), ("lluvia_dia", D),
                         ("horas_regla", I), ("horas_regla_rafaga", I), ("tmax_d1", D),
                         ("hr_min_d1", D), ("rafaga_max_d1", D), ("dias_sin_lluvia", I),
                         ("regla_diaria", B), ("regla_simultanea", B), ("regla_rafaga", B),
                         ("regla_diaria_d1", B), ("dia_muchos_focos", B)),
    "evaluacion_regla": esquema(("version", S), ("temporada", I), ("dias_alerta", I),
                                ("aciertos", I), ("falsas_alarmas", I), ("omisiones", I),
                                ("focos_en_alerta", I), ("focos_totales", I), ("tasa_base", D)),
}

spark = SparkSession.builder.appName("muestra-a-parquet").getOrCreate()

for tabla, sch in ESQUEMAS.items():
    # mode FAILFAST: Si una fila no coincide con el tipo del contrato, el trabajo se detiene
    df = (spark.read.csv(ENTRADA + tabla + ".csv", header=True, schema=sch,
                         dateFormat="yyyy-MM-dd", mode="FAILFAST"))
    escritor = df.coalesce(1).write.mode("overwrite")
    if tabla == "resultado":
        escritor = escritor.partitionBy("anio", "zona")
    escritor.parquet(SALIDA + tabla + "/")
    print(f"{tabla}: {df.count()} filas -> {SALIDA}{tabla}/")

# Comprobación: Se relee resultado tal como lo verá Hive, con sus particiones
res = spark.read.parquet(SALIDA + "resultado/")
res.printSchema()
res.groupBy("anio", "zona").count().orderBy("anio", "zona").show()

spark.stop()
