## Infraestructura y focos de incendio

### Propósito

Esta sección describe el entorno de ejecución del proyecto y el proceso que transforma los focos de calor de NASA FIRMS en una tabla depurada, apta para su cruce con las variables climáticas. El proceso genera tres insumos que utilizan las etapas posteriores: La grilla de celdas de 0,25°, la tabla `focos` y el umbral que define un "día con muchos focos".

### Infraestructura

El proyecto se ejecuta íntegramente en contenedores Docker, sobre un clúster local definido en `docker-compose.yml`:

| Servicio | Imagen | Función |
|---|---|---|
| `namenode` | bde2020/hadoop-namenode (Hadoop 3.2.1) | Administra el espacio de nombres de HDFS. Interfaz web en http://localhost:9870 |
| `datanode` | bde2020/hadoop-datanode (Hadoop 3.2.1) | Almacena los bloques de datos de HDFS |
| `spark-master` | apache/spark:3.5.3-python3 | Recibe los trabajos y distribuye las tareas. Interfaz web en http://localhost:8080 |
| `spark-worker` | apache/spark:3.5.3-python3 | Ejecuta las tareas, con 2 núcleos y 2 GB de memoria |

El repositorio se monta en los contenedores de Spark en la ruta `/opt/proyecto`, y la carpeta `data/` se monta en el namenode en la ruta `/data`. De este modo, los trabajos se ejecutan directamente desde el repositorio, sin copias manuales de archivos. Los datos de HDFS residen en volúmenes de Docker, por lo que persisten aunque se detengan los contenedores.

HDFS se organiza en dos áreas: `/raw/` contiene los archivos en su estado original de descarga (`/raw/firms/` y `/raw/open-meteo/`), mientras que `/clean/` contiene las tablas depuradas en formato Parquet que generan los trabajos de Spark.

### Fuente de datos de focos

Los focos provienen de NASA FIRMS (Fire Information for Resource Management System), específicamente del sensor VIIRS a bordo del satélite Suomi NPP (S-NPP), que detecta anomalías térmicas con una resolución espacial de 375 m desde 2012. El portal https://firms.modaps.eosdis.nasa.gov/country/ ofrece archivos anuales por país, lo que evitó descargar los archivos de cobertura mundial, cuyo tamaño varía entre 300 y 385 MB por año. Se obtuvieron 14 archivos, `viirs-snpp_AAAA_Chile.csv` para los años 2012 a 2025, que en conjunto suman cerca de 33 MB y 416.813 detecciones.

Cada detección incluye su latitud y longitud, la fecha y hora en UTC (`acq_date`, `acq_time`), la potencia radiativa del fuego (`frp`), el nivel de confianza y el tipo de fuente (`type`). El tipo 0 corresponde a incendios presuntos de vegetación, mientras que los demás valores identifican volcanes activos, fuentes térmicas estáticas, como instalaciones industriales, y detecciones costa afuera.

### Archivos

| Archivo | Descripción |
|---|---|
| `docker-compose.yml` | Define el clúster de HDFS y Spark |
| `hadoop.env` | Configuración de Hadoop compartida por el namenode y el datanode |
| `spark/prueba_hdfs.py` | Verifica que Spark lee correctamente desde HDFS: Cuenta los focos y los agrupa por tipo |
| `spark/generar_celdas.py` | Construye la grilla de celdas de 0,25° a partir de los focos históricos y la almacena en `data/celdas.csv` y en `/clean/celdas/` |
| `spark/limpiar_focos.py` | Depura los focos, los asigna a su celda y calcula el umbral de "día con muchos focos" |
| `spark/exportar_csv.py` | Exporta las tablas `focos` y `resultado` a CSV en `/export/`, para su carga en Elasticsearch |
| `data/celdas.csv` | Listado de las 276 celdas del estudio, utilizado también por `scripts/descargar_clima.py` |
| `data/umbral.txt` | Umbral calculado (`umbral=8`) |

### Ejecución paso a paso

Todos los comandos se ejecutan en PowerShell desde la carpeta del repositorio. La instrucción `2>$null` al final de los comandos de Spark suprime los mensajes de registro y conserva solo el resultado.

**1. Iniciar el clúster:** Transcurrido aproximadamente un minuto, las interfaces de HDFS (http://localhost:9870) y Spark (http://localhost:8080) deben estar disponibles.

```
docker compose up -d
```

**2. Descargar los focos:** En https://firms.modaps.eosdis.nasa.gov/country/ se selecciona VIIRS S-NPP, luego cada año entre 2012 y 2025, y se descarga el archivo `viirs-snpp_AAAA_Chile.csv`. Los 14 archivos se almacenan en `data/raw/firms/`.

**3. Cargar los focos en HDFS:**

```
docker exec namenode bash -c "hdfs dfs -mkdir -p /raw/firms && hdfs dfs -put -f /data/raw/firms/*.csv /raw/firms/ && hdfs dfs -ls /raw/firms"
```

El listado debe mostrar 14 archivos. Para verificar que Spark accede a ellos:

```
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/prueba_hdfs.py 2>$null
```

**4. Generar las celdas:**

```
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/generar_celdas.py 2>$null
```

Con los datos completos se obtienen 276 celdas: 274 con al menos un foco de vegetación entre las temporadas 2013 y 2024, y 2 celdas de control sin focos.

**5. Depurar los focos y calcular el umbral:**

```
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/limpiar_focos.py 2>$null
```

El trabajo informa la cantidad de focos por temporada y finaliza con `Percentil 90: 8.0 -> UMBRAL dia_muchos_focos = n_focos >= 8`. Con los datos completos se almacenan 278.102 focos en `/clean/focos/`, sin focos descartados por quedar fuera de las celdas.

**6. Exportar a CSV para Elasticsearch:** Este paso se ejecuta al final del proceso, una vez que existe `/clean/resultado/` (ver la sección de Elasticsearch).

```
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/exportar_csv.py 2>$null
```

### Criterios de depuración

**Zona de estudio:** Corresponde a la zona centro-sur de Chile, entre las latitudes -39,6 y -32,0 y las longitudes -74,0 y -70,0, desde la Región de Valparaíso hasta la Región de La Araucanía. En esta zona se concentran los grandes incendios forestales del país.

**Focos de vegetación:** Se conservan únicamente los registros con `type = 0`. Con ello se excluyen los volcanes y las fuentes térmicas estáticas, cuya ocurrencia no depende de las condiciones climáticas.

**Hora local:** FIRMS registra la hora en UTC. Spark combina `acq_date` y `acq_time` y convierte el instante resultante a la zona horaria `America/Santiago`. Sin esta conversión, un foco detectado durante la noche en Chile podría asignarse al día siguiente y no coincidiría con el clima de su fecha real.

**Temporadas:** Cada temporada abarca de julio a junio, de modo que cada verano quede contenido en una sola temporada (por ejemplo, la temporada 2023 comprende del 1 de julio de 2022 al 30 de junio de 2023). Las temporadas 2013 a 2024 conforman el período histórico y la temporada 2025 se reserva para la validación.

**Celdas de 0,25°:** Cada foco se asigna a la celda cuyo centro se calcula como `floor(coordenada / 0,25) × 0,25 + 0,125`, con el identificador `latitud_longitud` (por ejemplo, `-36.875_-72.375`). Esta resolución coincide con la del reanálisis climático de Open-Meteo, por lo que cada celda dispone de una única serie climática. Solo se obtuvieron 2 celdas de control, debido a que casi la totalidad del territorio chileno de la zona registró al menos un foco durante las 12 temporadas del período histórico.

**Umbral de "día con muchos focos":** Corresponde al percentil 90 de la cantidad de focos por celda y día, calculado solo sobre los días con al menos un foco y solo con el período histórico (2013-2024), para no incorporar información de la temporada de validación. El valor obtenido es 8: Una celda-día con 8 o más focos se clasifica como día con muchos focos. Este criterio excluye los focos aislados y retiene el 10% de los días de mayor actividad.

### Resultados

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
