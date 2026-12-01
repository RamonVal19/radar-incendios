-- Crea la base radar y sus tablas EXTERNAL sobre los Parquet que escribe Spark.
-- Responsable: Matías Vera. Contrato: schemas/esquemas.md.
--
-- La carpeta base se indica como variable, de modo que el mismo script sirve para la muestra
-- y para los datos reales:
--   Muestra:        ruta=hdfs://namenode:9000/prueba
--   Datos reales:   ruta=hdfs://namenode:9000/clean
--
-- Ejecución (PowerShell, desde la carpeta del repositorio):
--   docker exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive --hivevar ruta=hdfs://namenode:9000/clean -f /opt/proyecto/hive/crear_tablas.sql
--
-- Las tablas son EXTERNAL: Eliminarlas no elimina los Parquet, por lo que el script puede repetirse.

-- La base se ubica en HDFS. Sin LOCATION, Hive intenta crearla en su disco local
-- (file:/user/hive/warehouse) y la operación falla.
CREATE DATABASE IF NOT EXISTS radar
LOCATION 'hdfs://namenode:9000/user/hive/warehouse/radar.db';
USE radar;

DROP TABLE IF EXISTS celdas;
CREATE EXTERNAL TABLE celdas (
  celda_id    STRING,
  lat_celda   DOUBLE,
  lon_celda   DOUBLE,
  zona        INT,
  es_control  BOOLEAN
)
STORED AS PARQUET
LOCATION '${hivevar:ruta}/celdas/';

DROP TABLE IF EXISTS focos;
CREATE EXTERNAL TABLE focos (
  fecha       DATE,
  hora_utc    STRING,
  lat         DOUBLE,
  lon         DOUBLE,
  celda_id    STRING,
  frp         DOUBLE,
  confidence  STRING,
  daynight    STRING
)
STORED AS PARQUET
LOCATION '${hivevar:ruta}/focos/';

DROP TABLE IF EXISTS clima_horario;
CREATE EXTERNAL TABLE clima_horario (
  fecha        DATE,
  hora         INT,
  celda_id     STRING,
  temp         DOUBLE,
  hr           DOUBLE,
  viento       DOUBLE,
  rafaga       DOUBLE,
  lluvia_hora  DOUBLE
)
STORED AS PARQUET
LOCATION '${hivevar:ruta}/clima_horario/';

DROP TABLE IF EXISTS clima_diario;
CREATE EXTERNAL TABLE clima_diario (
  fecha               DATE,
  celda_id            STRING,
  tmax                DOUBLE,
  hr_min              DOUBLE,
  viento_max          DOUBLE,
  rafaga_max          DOUBLE,
  lluvia_dia          DOUBLE,
  horas_regla         INT,
  horas_regla_rafaga  INT
)
STORED AS PARQUET
LOCATION '${hivevar:ruta}/clima_diario/';

-- anio y zona no se declaran como columnas, porque corresponden a las carpetas
-- anio=.../zona=... que genera partitionBy("anio", "zona") en Spark.
DROP TABLE IF EXISTS resultado;
CREATE EXTERNAL TABLE resultado (
  fecha               DATE,
  temporada           INT,
  es_validacion       BOOLEAN,
  celda_id            STRING,
  lat_celda           DOUBLE,
  lon_celda           DOUBLE,
  es_control          BOOLEAN,
  n_focos             INT,
  frp_total           DOUBLE,
  tmax                DOUBLE,
  hr_min              DOUBLE,
  viento_max          DOUBLE,
  rafaga_max          DOUBLE,
  lluvia_dia          DOUBLE,
  horas_regla         INT,
  horas_regla_rafaga  INT,
  tmax_d1             DOUBLE,
  hr_min_d1           DOUBLE,
  rafaga_max_d1       DOUBLE,
  dias_sin_lluvia     INT,
  regla_diaria        BOOLEAN,
  regla_simultanea    BOOLEAN,
  regla_rafaga        BOOLEAN,
  regla_diaria_d1     BOOLEAN,
  dia_muchos_focos    BOOLEAN
)
PARTITIONED BY (anio INT, zona INT)
STORED AS PARQUET
LOCATION '${hivevar:ruta}/resultado/';

DROP TABLE IF EXISTS evaluacion_regla;
CREATE EXTERNAL TABLE evaluacion_regla (
  version          STRING,
  temporada        INT,
  dias_alerta      INT,
  aciertos         INT,
  falsas_alarmas   INT,
  omisiones        INT,
  focos_en_alerta  INT,
  focos_totales    INT,
  tasa_base        DOUBLE
)
STORED AS PARQUET
LOCATION '${hivevar:ruta}/evaluacion_regla/';

-- Sin este paso Hive no reconoce las carpetas anio= y zona= y resultado aparece vacía.
MSCK REPAIR TABLE radar.resultado;

-- Verificación de las particiones y de la cantidad de filas
SHOW PARTITIONS radar.resultado;
SELECT 'celdas' AS tabla, COUNT(*) AS filas FROM radar.celdas
UNION ALL SELECT 'focos', COUNT(*) FROM radar.focos
UNION ALL SELECT 'clima_horario', COUNT(*) FROM radar.clima_horario
UNION ALL SELECT 'clima_diario', COUNT(*) FROM radar.clima_diario
UNION ALL SELECT 'resultado', COUNT(*) FROM radar.resultado
UNION ALL SELECT 'evaluacion_regla', COUNT(*) FROM radar.evaluacion_regla;
