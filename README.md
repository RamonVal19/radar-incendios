# Radar de incendios forestales en Chile

Proyecto Big Data, curso IF1026-1.

Integrantes: Matías Vera, Alan Caro, Ramón Valenzuela y Daniel Herrero.

## Descripción

La zona centro-sur de Chile, entre las regiones de Valparaíso y La Araucanía, concentra la mayor parte de los focos de incendio del país (83 % en 2021 y 91 % en 2023, según datos satelitales de la NASA). Se conoce dónde ocurrieron los incendios, pero no en qué condiciones climáticas es más probable que se produzca el siguiente.

El proyecto cruza los focos de calor detectados por satélite con datos de clima horario, en celdas de aproximadamente 25 km, y evalúa si la regla 30-30-30 (temperatura sobre 30 °C, humedad bajo 30 % y viento sobre 30 km/h) permite anticipar los días con más focos. Las temporadas 2013 a 2024 se utilizan como histórico y la temporada 2025 se reserva para validación.

## Arquitectura

```
NASA FIRMS (focos)  ──┐
                      ├──> HDFS /raw ──> Spark ──> HDFS /clean (Parquet) ──┬──> Hive (consultas SQL)
Open-Meteo (clima) ───┘                                                    └──> Elasticsearch + Kibana (búsqueda y mapa)
```

El sistema se ejecuta en Docker en un solo computador.

| Herramienta | Uso en el proyecto |
|---|---|
| HDFS | Almacena los datos crudos (`/raw/`) y las tablas limpias en Parquet (`/clean/`) |
| Spark | Limpia los focos, resume cerca de 31 millones de filas de clima horario a nivel diario, cruza focos con clima y evalúa la regla. Cada paso queda registrado en un job reproducible |
| Hive | Expone las tablas de Spark para consultas SQL de agregación, sin copiar los datos |
| Elasticsearch y Kibana | Búsqueda por fecha y ubicación, y mapa de alertas recorrible día a día |

No se utiliza Kafka, ya que los datos son históricos y se procesan por lotes. Su incorporación queda como trabajo futuro, por ejemplo para recibir los focos diarios a medida que FIRMS los publica.

## Requisitos

- Docker Desktop con al menos 8 GB de memoria asignada. Con menos memoria no se recomienda mantener Hive y Elasticsearch encendidos al mismo tiempo.
- Git.
- Python 3, solo para `scripts/descargar_clima.py`. Los demás scripts se ejecutan dentro de los contenedores.

```
git clone https://github.com/RamonVal19/radar-incendios.git
cd radar-incendios
```

Los comandos se ejecutan en PowerShell desde la carpeta del repositorio, salvo que se indique otra cosa, y en el orden de las secciones de este documento. Al final de los comandos de Spark se puede agregar `2>$null` para ocultar los mensajes internos.

## Datos crudos (data/raw/)

| Archivo | Fuente | Contenido |
|---|---|---|
| `firms/viirs-snpp_2023_Chile.csv` | NASA FIRMS, descarga anual por país: https://firms.modaps.eosdis.nasa.gov/country/ (VIIRS S-NPP, 2023, Chile) | Focos de calor detectados por satélite en Chile durante 2023, sin filtrar |
| `open-meteo/open-meteo-36.87S72.36W96m.csv` | Open-Meteo, API histórica: https://archive-api.open-meteo.com/v1/archive | Clima horario de febrero 2023 (temperatura, humedad, viento, ráfagas y lluvia) en la celda -36.875_-72.375 de Ñuble |

El repositorio incluye solo estos dos archivos de ejemplo. Los datos completos se descargan con los pasos de las secciones siguientes y se guardan tal como se descargaron. La limpieza se realiza en Spark y las tablas resultantes se describen en `schemas/esquemas.md`.

La carpeta `data/sample/` contiene datos de muestra sintéticos (5 celdas y 20 días de la temporada 2025) para probar cada etapa sin los datos reales.

## Infraestructura y focos

### Servicios

| Servicio | Imagen | Función |
|---|---|---|
| `namenode` | bde2020/hadoop-namenode (Hadoop 3.2.1) | Espacio de nombres de HDFS. Interfaz web en http://localhost:9870 |
| `datanode` | bde2020/hadoop-datanode (Hadoop 3.2.1) | Almacenamiento de bloques de HDFS |
| `spark-master` | apache/spark:3.5.3-python3 | Recepción y reparto de trabajos. Interfaz web en http://localhost:8080 |
| `spark-worker` | apache/spark:3.5.3-python3 | Ejecución de tareas, con 2 núcleos y 2 GB de memoria |

El repositorio se monta en los contenedores de Spark en `/opt/proyecto`, y la carpeta `data/` en el namenode en `/data`. Los datos de HDFS se guardan en volúmenes de Docker y se conservan al apagar los contenedores.

### Fuente de los focos

Los focos provienen de NASA FIRMS (Fire Information for Resource Management System), sensor VIIRS del satélite Suomi NPP (S-NPP), con resolución de 375 m desde 2012. Se descargaron 14 archivos anuales por país, `viirs-snpp_AAAA_Chile.csv` de 2012 a 2025, que suman 416.813 detecciones y unos 33 MB.

Cada detección incluye latitud y longitud, fecha y hora en UTC (`acq_date` y `acq_time`), potencia radiativa del fuego (`frp`), nivel de confianza y tipo de fuente (`type`). El tipo 0 corresponde a incendios presuntos de vegetación, y los demás tipos a volcanes, fuentes de calor fijas y detecciones en el mar.

### Archivos

| Archivo | Descripción |
|---|---|
| `docker-compose.yml` | Clúster de HDFS y Spark |
| `hadoop.env` | Configuración de Hadoop compartida por el namenode y el datanode |
| `spark/prueba_hdfs.py` | Verifica la lectura desde HDFS: Cuenta los focos y los agrupa por tipo |
| `spark/generar_celdas.py` | Genera la grilla de celdas de 0,25° y la guarda en `data/celdas.csv` y `/clean/celdas/` |
| `spark/limpiar_focos.py` | Limpia los focos, los asigna a su celda y calcula el umbral de día con muchos focos |
| `spark/exportar_csv.py` | Exporta las tablas `focos` y `resultado` a CSV en `/export/` para Elasticsearch |
| `data/celdas.csv` | Las 276 celdas del estudio |
| `data/umbral.txt` | Umbral calculado (`umbral=8`) |

### Ejecución

1. Levantar el clúster. Las interfaces de HDFS (http://localhost:9870) y Spark (http://localhost:8080) responden después de aproximadamente un minuto.
```
docker compose up -d
```

2. Descargar desde https://firms.modaps.eosdis.nasa.gov/country/ el archivo `viirs-snpp_AAAA_Chile.csv` de VIIRS S-NPP para cada año entre 2012 y 2025, y guardarlos en `data/raw/firms/`.

3. Subir los focos a HDFS. El listado debe mostrar 14 archivos.
```
docker exec namenode bash -c "hdfs dfs -mkdir -p /raw/firms && hdfs dfs -put -f /data/raw/firms/*.csv /raw/firms/ && hdfs dfs -ls /raw/firms"
```
Verificación de lectura desde Spark:
```
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/prueba_hdfs.py 2>$null
```

4. Generar las celdas. Con los datos completos se obtienen 276 celdas: 274 con al menos un foco de vegetación entre las temporadas 2013 y 2024, y 2 celdas de control sin focos.
```
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/generar_celdas.py 2>$null
```

5. Limpiar los focos y calcular el umbral. El job informa los focos por temporada y finaliza con `Percentil 90: 8.0 -> UMBRAL dia_muchos_focos = n_focos >= 8`. Con los datos completos quedan 278.102 focos en `/clean/focos/`, sin descartes por caer fuera de las celdas.
```
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/limpiar_focos.py 2>$null
```

6. Exportar a CSV para Elasticsearch. Este paso se ejecuta al final, una vez generado `/clean/resultado/`.
```
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/exportar_csv.py 2>$null
```

### Criterios de limpieza

| Criterio | Detalle |
|---|---|
| Zona de estudio | Latitud entre -39,6 y -32,0, longitud entre -74,0 y -70,0 (regiones de Valparaíso a La Araucanía) |
| Tipo de foco | Solo `type = 0`, para excluir volcanes y fuentes de calor fijas |
| Hora local | `acq_date` y `acq_time` se combinan y se convierten de UTC a `America/Santiago`, de modo que cada foco quede asignado a su día local y coincida con el clima de ese día |
| Temporada | De julio a junio. La temporada 2023 corresponde al período entre el 1 de julio de 2022 y el 30 de junio de 2023 |
| Celda | Centro de la celda de 0,25° calculado como `floor(coordenada / 0,25) × 0,25 + 0,125`, con identificador `latitud_longitud` (ej. `-36.875_-72.375`). Coincide con la resolución del reanálisis de Open-Meteo |
| Umbral | Percentil 90 de focos por celda y día en el histórico (2013-2024), considerando solo días con al menos un foco. Resultado: 8 focos |

Solo se obtuvieron 2 celdas de control porque casi todo el territorio chileno de la zona registró al menos un foco en las 12 temporadas del histórico. El umbral se calcula sin la temporada 2025 para no usar información de la validación.

### Focos por temporada

| Temporada | Focos | Temporada | Focos |
|---|---|---|---|
| 2013 | 12.205 | 2020 | 19.869 |
| 2014 | 18.718 | 2021 | 12.834 |
| 2015 | 25.066 | 2022 | 19.597 |
| 2016 | 12.022 | 2023 | 48.612 |
| 2017 | 49.679 | 2024 | 12.834 |
| 2018 | 14.595 | 2025 (validación) | 17.160 |
| 2019 | 14.911 | **Total** | **278.102** |

Las temporadas 2017 y 2023, correspondientes a los megaincendios de la zona centro-sur, concentran más de un tercio de los focos del período.

## Clima y cruce de datos

### Descarga del clima (`scripts/descargar_clima.py`)

El clima se obtiene de la API histórica de Open-Meteo. Para cada celda de `data/celdas.csv` se solicita el clima horario entre el 30 de junio de 2012 y el 30 de junio de 2025, con cinco variables: Temperatura, humedad relativa, viento medio y ráfagas a 10 m, y precipitación. Se utiliza la hora de Chile (`America/Santiago`) y el viento en km/h. El 30 de junio de 2012 se incluye como día anterior del primer día del histórico.

El script guarda un archivo por celda, `<celda_id>.csv`, en el formato entregado por la API. Cada celda contiene 113.976 filas horarias (4.749 días por 24 horas) y pesa cerca de 4,5 MB. Las 276 celdas suman cerca de 31 millones de filas y 1,2 GB sin comprimir.

Open-Meteo permite cerca de 10.000 llamadas diarias por dirección IP, y una consulta de 13 años por hora equivale a unas 175 llamadas. Las 276 celdas requerían cerca de 48.000 llamadas, por lo que la descarga se dividió en tres tramos de `celdas.csv` (0-92, 92-184 y 184-276), cada uno ejecutado desde una red distinta con las opciones `--desde` y `--hasta`. El script:

- Omite las celdas ya descargadas, por lo que se retoma con el mismo comando.
- Escribe cada archivo como `.tmp` y lo renombra al terminar, para evitar archivos incompletos.
- Ante un error 429 por límite por minuto u hora, espera y reintenta. Si se agota el límite diario, se detiene.
- Registra cada celda en `descargas_log.csv` (tiempo, tamaño y filas).

La opción `--diario` descarga variables diarias en lugar de horarias. Estaba prevista como alternativa en caso de que el clima horario no cupiera en la cuota, y no fue necesario utilizarla.

Comando para Git Bash:
```bash
python scripts/descargar_clima.py --desde 0 --hasta 92 \
  --inicio 2012-06-30 --fin 2025-06-30 --salida ~/clima
```

### Resumen diario (`spark/clima_diario.py`)

El job lee los CSV de Open-Meteo y genera las tablas `clima_horario` y `clima_diario`. Spark omite las tres líneas de metadatos de cada archivo y obtiene el `celda_id` desde el nombre del archivo, lo que permite procesar todas las celdas en una sola lectura. `clima_horario` registra, para cada hora local, la temperatura, la humedad, el viento medio, las ráfagas y la lluvia.

`clima_diario` agrupa por celda y fecha: Temperatura máxima, humedad mínima, viento y ráfaga máximos, y lluvia total. La columna `horas_regla` cuenta las horas del día en que se cumplieron simultáneamente las tres condiciones de la regla, y `horas_regla_rafaga` aplica el mismo criterio con la ráfaga en lugar del viento medio. Esto permite comparar la versión diaria de la regla, que combina máximos que pueden ocurrir en horas distintas, con la versión simultánea, que exige que las tres condiciones coincidan en la misma hora.

Ambas tablas se guardan en Parquet en `/clean/clima_horario/` y `/clean/clima_diario/`.

```
# Datos reales: Lee /raw/open-meteo/ y genera clima_horario y clima_diario
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/clima_diario.py

# Prueba con la muestra (guarda en /prueba/ y se compara con data/sample/clima_diario.csv)
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/clima_diario.py --muestra
```

### Cruce y evaluación de la regla (`spark/cruce.py`)

El job une los focos limpios, el clima diario y la lista de celdas. Genera una fila por celda y día, con o sin focos, que incluye la cantidad de focos (`n_focos`), la potencia total (`frp_total`), el año, la temporada y la indicación de si el día pertenece a la temporada de validación. Los días sin focos son necesarios para contabilizar las falsas alarmas.

Mediante una ventana de Spark por celda ordenada por fecha, se calculan las columnas del día anterior (`lag`) y los días consecutivos sin lluvia. Se evalúan cuatro versiones de la regla:

| Versión | Criterio |
|---|---|
| Diaria | Los máximos del día superan los tres umbrales, aunque no en la misma hora |
| Simultánea | Las tres condiciones se cumplen en una misma hora. Requiere el clima horario |
| Ráfaga | Igual que la simultánea, con ráfagas en lugar de viento medio |
| Diaria del día anterior | Regla diaria del día previo, para evaluar su capacidad de anticipación |

Un día con muchos focos corresponde a una celda-día con 8 focos o más. La tabla `evaluacion_regla` resume cada versión por temporada: Días con alerta, aciertos (alerta en un día con muchos focos), falsas alarmas (alerta en un día sin focos), omisiones (día con muchos focos sin alerta), focos en días con alerta y tasa base (proporción de días con muchos focos). Los días con 1 a 7 focos no se contabilizan como acierto ni como falsa alarma.

`resultado` se guarda en Parquet particionada por año y zona, y `evaluacion_regla` en Parquet.

```
# Prueba con la muestra (se compara con data/sample/resultado.csv y evaluacion_regla.csv)
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/cruce.py --umbral 3 --comparar

# Datos reales (lee /clean/ y guarda en /clean/resultado/ y /clean/evaluacion_regla/)
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/cruce.py --real
```

Como control de calidad, el job informa la cantidad de focos que quedan fuera del cruce por pertenecer a una celda no registrada o a un día sin clima. El valor esperado es 0.

## Consultas con Hive

Hive registra las tablas Parquet de `/clean/` como tablas EXTERNAL de la base `radar`. Hive almacena solo su definición y apunta a las carpetas de HDFS, por lo que eliminar una tabla no elimina los datos. Las preguntas del proyecto (zonas con más focos, clima en los días con muchos focos y desempeño de la regla) corresponden a consultas de agregación sobre tablas grandes.

### Archivos

| Archivo | Descripción |
|---|---|
| `docker-compose.matias.yml` | Agrega Hive 3.1.3, Elasticsearch y Kibana al clúster de `docker-compose.yml` sin modificarlo |
| `spark/muestra_a_parquet.py` | Convierte los CSV de `data/sample/` a Parquet en `/prueba/` con los tipos del contrato de datos |
| `hive/crear_tablas.sql` | Crea la base `radar` y sus 6 tablas EXTERNAL, y registra las particiones de `resultado` |
| `hive/consultas.sql` | Crea tres vistas con las consultas del proyecto |

### Configuración

Hive utiliza el metastore embebido (Derby) en su propio contenedor. La integración con HDFS requirió tres ajustes, ya incluidos en `docker-compose.matias.yml` y `crear_tablas.sql`:

- La base `radar` se crea en `hdfs://namenode:9000/user/hive/warehouse/radar.db`.
- Hive opera con el usuario `hive` del contenedor, por lo que beeline se conecta con `-n hive`.
- El namenode autoriza a Hive a actuar en nombre del usuario conectado (`hadoop.proxyuser`).

### Ejecución

1. Levantar HDFS, Spark, Hive y Elasticsearch. Hive tarda uno o dos minutos en aceptar conexiones.
```
docker compose -f docker-compose.yml -f docker-compose.matias.yml up -d
```

2. Verificar que Hive responde. Debe aparecer la base `default`. Si se obtiene "Connection refused", Hive aún está iniciando.
```
docker exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive -e "SHOW DATABASES;"
```

3. Convertir la muestra a Parquet (solo para pruebas). Con los datos reales este paso se omite, ya que los jobs de Spark escriben en `/clean/`.
```
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/muestra_a_parquet.py 2>$null
```

4. Crear la base y las tablas. La ruta de los datos se pasa como variable, por lo que el mismo script sirve para la muestra y para los datos reales. Con la muestra se obtienen 5 celdas, 83 focos, 2.400 filas en `clima_horario`, 100 en `clima_diario`, 100 en `resultado` y 4 en `evaluacion_regla`.
```
# Muestra
docker exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive --hivevar ruta=hdfs://namenode:9000/prueba -f /opt/proyecto/hive/crear_tablas.sql

# Datos reales
docker exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive --hivevar ruta=hdfs://namenode:9000/clean -f /opt/proyecto/hive/crear_tablas.sql
```

5. Revisar fechas y particiones. Con la muestra, la primera fila es `2025-01-25 | -33.125_-71.125 | 0 | true | 2025 | -34`, igual que en `data/sample/resultado.csv`.
```
docker exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive -e "SELECT fecha, celda_id, n_focos, regla_simultanea, anio, zona FROM radar.resultado ORDER BY fecha, celda_id LIMIT 5;"
```

6. Ejecutar las consultas del proyecto.
```
docker exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive -f /opt/proyecto/hive/consultas.sql
```

| Vista | Contenido |
|---|---|
| `zonas_propensas` | Bandas de latitud con más focos, separando histórico (2013-2024) y validación (2025) |
| `condiciones_dias_muchos_focos` | Clima promedio por zona en los días con muchos focos frente al resto de los días, incluido el día anterior (`_d1`) |
| `evaluacion_2025` | Aciertos, falsas alarmas y omisiones de cada versión de la regla en 2025, con precisión (aciertos / alertas) y cobertura (aciertos / días con muchos focos) |

Las vistas quedan guardadas en la base `radar` y pueden consultarse posteriormente, por ejemplo con `SELECT * FROM radar.evaluacion_2025;`.

### Observaciones

- `anio` y `zona` no se almacenan dentro del Parquet de `resultado`, sino como carpetas `anio=2025/zona=-37/` generadas por `partitionBy`. Por ello se declaran con `PARTITIONED BY` y el script finaliza con `MSCK REPAIR TABLE radar.resultado`. Sin este paso la tabla aparece vacía.
- Hive no lee columnas bigint de Parquet declaradas como INT. Los jobs de Spark guardan los conteos, como `n_focos`, con `.cast("int")`.
- Si el contenedor de Hive se detiene, no se reinicia correctamente desde Docker Desktop, ya que intenta crear nuevamente el metastore. Debe recrearse y repetirse el paso 4. Los datos de HDFS no se pierden.
```
docker compose -f docker-compose.yml -f docker-compose.matias.yml up -d --force-recreate hive
```

## Búsqueda con Elasticsearch

Elasticsearch almacena los focos y el resultado diario por celda en los índices `focos` y `resultado`. Cada documento incluye un campo `fecha` de tipo date y un campo `ubicacion` de tipo geo_point, construido con la latitud y longitud del foco o del centro de la celda. Elasticsearch complementa a Hive en las búsquedas puntuales por fecha y ubicación, como las celdas con alerta en un día determinado, y en la visualización en mapa.

### Archivos

| Archivo | Descripción |
|---|---|
| `docker-compose.matias.yml` | Elasticsearch 8.15.3 en modo de un solo nodo y sin seguridad, y Kibana en la misma versión |
| `scripts/cargar_es.py` | Crea los índices `focos` y `resultado` y carga los CSV por lotes con la API `_bulk` |
| `scripts/consultar_es.py` | Consulta las celda-días con alerta en una fecha |

Ambos scripts usan solo la biblioteca estándar de Python y se ejecutan dentro del contenedor de Spark. `cargar_es.py` recrea los índices en cada ejecución y asigna identificadores fijos a los documentos, por lo que puede repetirse sin duplicar datos.

### Ejecución

1. Levantar el entorno con el mismo comando de la sección de Hive. Si Elasticsearch no inicia en Windows, ejecutar antes `wsl -d docker-desktop sysctl -w vm.max_map_count=262144`.
```
docker compose -f docker-compose.yml -f docker-compose.matias.yml up -d
```

2. Verificar que http://localhost:9200 responde con un JSON que incluye `"number" : "8.15.3"`.

3. Cargar los índices. Con la muestra deben quedar 83 documentos en `focos` y 100 en `resultado`.
```
docker exec spark-master python3 /opt/proyecto/scripts/cargar_es.py --ruta /opt/proyecto/data/sample --es http://elasticsearch:9200
```
Con los datos reales, `spark/exportar_csv.py` deja los CSV en `/export/` en HDFS. Deben copiarse primero a `data/export/` (carpeta excluida del repositorio) y luego cargarse:
```
docker exec namenode hdfs dfs -get -f /export /data/export
```
```
docker exec spark-master python3 /opt/proyecto/scripts/cargar_es.py --ruta /opt/proyecto/data/export --es http://elasticsearch:9200
```

4. Verificar los tipos en http://localhost:9200/resultado/_mapping: `ubicacion` debe ser `geo_point` y `fecha` debe ser `date`.

5. Consultar las alertas de un día. La opción `--regla` selecciona la versión (`diaria`, `simultanea`, `rafaga` o `diaria_d1`), y por defecto se usa `simultanea`. Con la muestra se obtienen 2 celda-días con alerta: `-36.875_-72.375`, con 4 focos, y `-37.125_-72.625`, con 1.
```
docker exec spark-master python3 /opt/proyecto/scripts/consultar_es.py --fecha 2025-02-06 --es http://elasticsearch:9200
```

### Observaciones

- Dentro de Docker la dirección es `http://elasticsearch:9200`. Desde el navegador o desde Python en Windows es `http://localhost:9200`.
- Los valores vacíos del CSV, como las columnas `_d1` del primer día de cada celda, no se cargan, de modo que Elasticsearch los trata como faltantes y no como cero.
- Elasticsearch utiliza 1 GB de memoria (`ES_JAVA_OPTS=-Xms1g -Xmx1g`).

## Mapa de alertas con Kibana

El dashboard "dash radar incendios" contiene el mapa "Alertas regla simultánea", que muestra las celda-días donde `regla_simultanea` es verdadera, con un color según `n_focos` (de azul, sin focos, a rojo, con muchos focos). El mapa utiliza el data view `resultado`, con `fecha` como campo de tiempo y `ubicacion` como campo geográfico. La configuración está exportada en `kibana/export.ndjson`.

### Ejecución

1. Levantar Kibana, que se inicia solo con el perfil `kibana` por su consumo de memoria (cerca de 1 GB). Queda disponible en http://localhost:5601 después de uno o dos minutos.
```
docker compose -f docker-compose.yml -f docker-compose.matias.yml --profile kibana up -d kibana
```

2. En ☰ → Stack Management → Advanced Settings, cambiar `dateFormat:tz` ("Timezone for date formatting") de "Browser" a UTC. Elasticsearch almacena cada fecha como la medianoche en UTC, y la hora de Chile desplazaría las alertas al día anterior.

3. En ☰ → Stack Management → Saved Objects → Import, importar `kibana/export.ndjson`, que incluye el data view `resultado` y el dashboard.

4. En ☰ → Dashboards → "dash radar incendios", seleccionar el rango de fechas. Con la muestra se usa del 25 de enero al 14 de febrero de 2025, y con los datos reales la temporada 2025 completa (julio de 2024 a junio de 2025). Para recorrer día a día se selecciona un rango de un solo día.

Si Kibana no está disponible, la misma información se obtiene con `scripts/consultar_es.py --fecha AAAA-MM-DD`.

## Resultados

En la temporada de validación 2025 se registraron 476 celda-días con muchos focos (8 o más) y 17.160 focos en total. La tasa base, es decir, la proporción de celda-días con muchos focos, fue de 0,0047.

| Versión | Días con alerta | Aciertos | Falsas alarmas | Omisiones | Focos en días con alerta |
|---|---|---|---|---|---|
| Diaria | 5 | 1 | 4 | 475 | 12 |
| Diaria del día anterior | 5 | 0 | 5 | 476 | 0 |
| Ráfaga | 2.596 | 26 | 2.392 | 450 | 1.001 |
| Simultánea | 2 | 1 | 1 | 475 | 12 |

Las versiones diaria y simultánea emitieron alerta en 1 de los 476 celda-días con muchos focos. La versión con ráfagas detectó 26, a costa de 2.392 falsas alarmas, y la del día anterior no registró aciertos. En la zona centro-sur, la regla 30-30-30 en su forma original no permite anticipar los días con más focos.
