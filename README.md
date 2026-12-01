# Radar de incendios forestales en Chile

Proyecto del curso Big Data IF1026-1.

Integrantes: Matías Vera, Alan Caro, Ramón Valenzuela y Daniel Herrero.

## El problema

La zona centro-sur de Chile, de Valparaíso a La Araucanía, concentra casi todos los focos de incendio del país (83 % en 2021 y 91 % en 2023, según los datos satelitales de la NASA). Sabemos dónde hubo incendios, pero no en qué condiciones de clima es más probable que aparezca el siguiente.

Por eso cruzamos los focos de calor detectados por satélite con datos de clima por hora, en celdas de unos 25 km, para ver qué condiciones se repiten en los días con más focos. La pregunta central es si la regla 30-30-30 (más de 30 °C, menos de 30 % de humedad y más de 30 km/h de viento) sirve para anticipar esos días. Usamos las temporadas 2013 a 2024 para estudiar el pasado y dejamos la temporada 2025 aparte para validar.

## Arquitectura

```
NASA FIRMS (focos)  ──┐
                      ├──> HDFS /raw ──> Spark ──> HDFS /clean (Parquet) ──┬──> Hive (consultas SQL)
Open-Meteo (clima) ───┘                                                    └──> Elasticsearch + Kibana (búsqueda y mapa)
```

Todo corre en Docker, en un solo computador. Elegimos cada herramienta por lo que el proyecto necesitaba, no por usar la mayor cantidad posible:

| Herramienta | Para qué la usamos |
|---|---|
| HDFS | Guarda los datos crudos tal como se descargan (`/raw/`) y las tablas limpias en Parquet (`/clean/`) |
| Spark | Hace toda la limpieza y el cálculo: pasa los focos a hora de Chile, resume unos 31 millones de filas de clima horario a nivel diario, cruza focos con clima y evalúa la regla. Al hacerlo en Spark y no en scripts sueltos, cada paso queda registrado y se puede repetir |
| Hive | Deja las tablas de Spark disponibles para consultas SQL, sin copiar los datos, y responde las preguntas de agregación del proyecto |
| Elasticsearch y Kibana | Permiten buscar por fecha y ubicación al instante y mostrar las alertas en un mapa que se recorre día a día |

No usamos Kafka porque los datos son históricos y se procesan por lotes, así que no hay un flujo en tiempo real que lo justifique. Queda como trabajo futuro, por ejemplo para recibir los focos del día a medida que FIRMS los publica.

## Requisitos

- Docker Desktop con al menos 8 GB de memoria asignada. Con menos, conviene no tener Hive y Elasticsearch encendidos al mismo tiempo.
- Git, para clonar el repositorio.
- Python 3, solo para descargar el clima con `scripts/descargar_clima.py`. Los demás scripts corren dentro de los contenedores.

```
git clone https://github.com/RamonVal19/radar-incendios.git
cd radar-incendios
```

Todos los comandos de este README se ejecutan en PowerShell desde la carpeta del repositorio, salvo que se indique otra cosa. El orden de ejecución sigue el de las secciones: primero la infraestructura y los focos, luego el clima y el cruce, y al final Hive, Elasticsearch y Kibana.

## Datos crudos (data/raw/)

| Archivo | Fuente | Contenido |
|---|---|---|
| `firms/viirs-snpp_2023_Chile.csv` | NASA FIRMS, descarga anual por país: https://firms.modaps.eosdis.nasa.gov/country/ (VIIRS S-NPP, 2023, Chile) | Focos de calor detectados por satélite en Chile durante 2023, sin filtrar |
| `open-meteo/open-meteo-36.87S72.36W96m.csv` | Open-Meteo, API histórica: https://archive-api.open-meteo.com/v1/archive | Clima horario de febrero 2023 (temperatura, humedad, viento, ráfagas y lluvia) en la celda -36.875_-72.375 de Ñuble |

En el repositorio solo quedan estos dos archivos de ejemplo. Los datos completos se descargan con los pasos de las secciones siguientes y se guardan tal como vienen. La limpieza se hace en Spark, y las tablas que resultan se describen en `schemas/esquemas.md`.

En `data/sample/` hay archivos de muestra inventados, con 5 celdas y 20 días de la temporada 2025, que sirven para probar cada parte sin tener los datos reales.

## Infraestructura y focos de incendio

### Para qué sirve esta parte

Aquí se levanta el entorno y se transforman los focos de NASA FIRMS en una tabla limpia, lista para cruzarla con el clima. De esta etapa salen tres cosas que usan las demás: la grilla de celdas de 0,25°, la tabla `focos` y el umbral de "día con muchos focos".

### Infraestructura

El clúster está definido en `docker-compose.yml`:

| Servicio | Imagen | Función |
|---|---|---|
| `namenode` | bde2020/hadoop-namenode (Hadoop 3.2.1) | Maneja el espacio de nombres de HDFS. Interfaz web en http://localhost:9870 |
| `datanode` | bde2020/hadoop-datanode (Hadoop 3.2.1) | Guarda los bloques de datos de HDFS |
| `spark-master` | apache/spark:3.5.3-python3 | Recibe los trabajos y reparte las tareas. Interfaz web en http://localhost:8080 |
| `spark-worker` | apache/spark:3.5.3-python3 | Ejecuta las tareas, con 2 núcleos y 2 GB de memoria |

El repositorio se monta en los contenedores de Spark en `/opt/proyecto`, y la carpeta `data/` en el namenode en `/data`. Así los jobs corren directo desde el repo, sin copiar archivos a mano. Los datos de HDFS viven en volúmenes de Docker, por lo que no se pierden al apagar los contenedores.

HDFS tiene dos áreas: `/raw/` guarda los archivos tal como se descargaron (`/raw/firms/` y `/raw/open-meteo/`) y `/clean/` guarda las tablas limpias en Parquet que generan los jobs de Spark.

### De dónde salen los focos

Los focos vienen de NASA FIRMS (Fire Information for Resource Management System), del sensor VIIRS del satélite Suomi NPP (S-NPP), que detecta anomalías térmicas con una resolución de 375 m desde 2012. El portal https://firms.modaps.eosdis.nasa.gov/country/ tiene archivos anuales por país, así que no hubo que bajar los archivos mundiales, que pesan entre 300 y 385 MB por año. Bajamos 14 archivos, `viirs-snpp_AAAA_Chile.csv` de 2012 a 2025, que juntos pesan unos 33 MB y suman 416.813 detecciones.

Cada detección trae su latitud y longitud, la fecha y hora en UTC (`acq_date` y `acq_time`), la potencia radiativa del fuego (`frp`), el nivel de confianza y el tipo de fuente (`type`). El tipo 0 son incendios presuntos de vegetación. Los otros tipos son volcanes, fuentes de calor fijas como industrias y detecciones en el mar.

### Archivos

| Archivo | Qué hace |
|---|---|
| `docker-compose.yml` | Define el clúster de HDFS y Spark |
| `hadoop.env` | Configuración de Hadoop que comparten el namenode y el datanode |
| `spark/prueba_hdfs.py` | Comprueba que Spark lee bien desde HDFS: cuenta los focos y los agrupa por tipo |
| `spark/generar_celdas.py` | Arma la grilla de celdas de 0,25° a partir de los focos históricos y la guarda en `data/celdas.csv` y en `/clean/celdas/` |
| `spark/limpiar_focos.py` | Limpia los focos, los asigna a su celda y calcula el umbral de "día con muchos focos" |
| `spark/exportar_csv.py` | Exporta las tablas `focos` y `resultado` a CSV en `/export/`, para cargarlas en Elasticsearch |
| `data/celdas.csv` | Las 276 celdas del estudio. También lo usa `scripts/descargar_clima.py` |
| `data/umbral.txt` | El umbral calculado (`umbral=8`) |

### Ejecución paso a paso

Al final de los comandos de Spark se puede agregar `2>$null` para ocultar los mensajes internos y ver solo el resultado.

**1. Levantar el clúster.** Después de un minuto más o menos deberían responder las interfaces de HDFS (http://localhost:9870) y de Spark (http://localhost:8080).
```
docker compose up -d
```

**2. Bajar los focos.** En https://firms.modaps.eosdis.nasa.gov/country/ se elige VIIRS S-NPP y se baja el archivo `viirs-snpp_AAAA_Chile.csv` de cada año entre 2012 y 2025. Los 14 archivos van en `data/raw/firms/`.

**3. Subir los focos a HDFS.**
```
docker exec namenode bash -c "hdfs dfs -mkdir -p /raw/firms && hdfs dfs -put -f /data/raw/firms/*.csv /raw/firms/ && hdfs dfs -ls /raw/firms"
```
El listado tiene que mostrar 14 archivos. Para comprobar que Spark los lee:
```
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/prueba_hdfs.py 2>$null
```

**4. Generar las celdas.**
```
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/generar_celdas.py 2>$null
```
Con los datos completos salen 276 celdas: 274 con al menos un foco de vegetación entre las temporadas 2013 y 2024, y 2 celdas de control sin focos.

**5. Limpiar los focos y calcular el umbral.**
```
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/limpiar_focos.py 2>$null
```
El job muestra cuántos focos hay por temporada y termina con `Percentil 90: 8.0 -> UMBRAL dia_muchos_focos = n_focos >= 8`. Con los datos completos quedan 278.102 focos en `/clean/focos/`, y ninguno se descarta por caer fuera de las celdas.

**6. Exportar a CSV para Elasticsearch.** Este paso va al final, cuando ya existe `/clean/resultado/` (ver la sección de Elasticsearch).
```
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/exportar_csv.py 2>$null
```

### Cómo se limpian los focos

- **Zona de estudio.** Es la zona centro-sur de Chile, entre las latitudes -39,6 y -32,0 y las longitudes -74,0 y -70,0, de la Región de Valparaíso a la de La Araucanía. Ahí se concentran los grandes incendios forestales del país.
- **Solo vegetación.** Nos quedamos con los registros con `type = 0`. Así salen los volcanes y las fuentes de calor fijas, que no dependen del clima.
- **Hora de Chile.** FIRMS registra la hora en UTC. Spark junta `acq_date` y `acq_time` y pasa ese instante a la zona horaria `America/Santiago`. Sin esta conversión, un foco detectado de noche en Chile podría quedar en el día siguiente y no calzaría con el clima de su día real.
- **Temporadas.** Cada temporada va de julio a junio, para que cada verano quede completo en una sola. Por ejemplo, la temporada 2023 va del 1 de julio de 2022 al 30 de junio de 2023. Las temporadas 2013 a 2024 son el histórico, y la 2025 queda para validar.
- **Celdas de 0,25°.** Cada foco se asigna a la celda cuyo centro es `floor(coordenada / 0,25) × 0,25 + 0,125`, con el identificador `latitud_longitud` (por ejemplo, `-36.875_-72.375`). Es la misma resolución del reanálisis de clima de Open-Meteo, así que cada celda tiene una sola serie de clima. Solo salieron 2 celdas de control, porque casi todo el territorio chileno de la zona tuvo al menos un foco en las 12 temporadas del histórico.
- **Umbral de "día con muchos focos".** Es el percentil 90 de los focos por celda y día, contando solo los días con al menos un foco y solo el histórico (2013-2024), para no usar información de la temporada de validación. Dio 8, o sea, una celda-día con 8 focos o más cuenta como día con muchos focos. Con esto quedan fuera los focos aislados y se toma el 10 % de los días con más actividad.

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

Las temporadas 2017 y 2023, las de los megaincendios de la zona centro-sur, juntan más de un tercio de todos los focos del período.

## Clima y cruce de datos

### Descarga del clima (`scripts/descargar_clima.py`)

El clima viene de la API histórica de Open-Meteo, que es gratis y no pide registro. Para cada celda de `data/celdas.csv` se pide el clima por hora del 30 de junio de 2012 al 30 de junio de 2025, con cinco variables: temperatura, humedad relativa, viento medio y ráfagas a 10 metros, y precipitación. Se usa la hora de Chile (`America/Santiago`) y el viento en km/h, para comparar directo con la regla 30-30-30. El histórico parte en julio de 2012, y el 30 de junio se incluye para tener el "día anterior" del primer día.

El script guarda un archivo por celda, `<celda_id>.csv`, tal como lo entrega la API, que es lo que después lee `spark/clima_diario.py`. Cada celda trae 113.976 filas horarias (4.749 días por 24 horas) y pesa unos 4,5 MB. Las 276 celdas suman cerca de 31 millones de filas y 1,2 GB sin comprimir.

La descarga tenía un límite práctico. Open-Meteo permite unas 10.000 llamadas diarias por dirección IP, y una consulta de 13 años por hora cuenta como unas 175 llamadas. Las 276 celdas necesitaban cerca de 48.000 llamadas, así que repartimos la descarga entre tres integrantes, cada uno desde su propia red, con las opciones `--desde` y `--hasta`, que eligen un tramo de filas de `celdas.csv` (0-92, 92-184 y 184-276). Para que aguantara cortes y límites, el script:

- Se salta las celdas que ya están bajadas, así que se retoma con el mismo comando.
- Escribe cada archivo primero como `.tmp` y lo renombra al terminar, para no dejar archivos a medias.
- Si recibe el error 429 por el límite por minuto u hora, espera y vuelve a intentar solo. Si se agotó el límite diario, se detiene y se retoma al día siguiente.
- Anota cada celda en `descargas_log.csv` (tiempo, tamaño y filas), lo que permite revisar que todas llegaron completas.

También acepta `--diario`, que baja variables diarias en vez de horarias. Era el plan B por si el clima horario no cabía en la cuota, pero no hizo falta.

Este comando se ejecuta en Git Bash:
```bash
python scripts/descargar_clima.py --desde 0 --hasta 92 \
  --inicio 2012-06-30 --fin 2025-06-30 --salida ~/clima
```

### Del clima horario al diario (`spark/clima_diario.py`)

Este job toma los CSV de Open-Meteo, uno por celda, y arma dos tablas: `clima_horario` y `clima_diario`. Spark se salta las tres líneas de metadatos que trae cada archivo y saca el `celda_id` del nombre del archivo, así que puede procesar cientos de celdas en una sola lectura. Cada fila de `clima_horario` guarda la fecha y la hora de Chile, junto con la temperatura, la humedad, el viento medio, las ráfagas y la lluvia de esa hora.

Después agrupa por celda y fecha para sacar la temperatura máxima, la humedad mínima, el viento y la ráfaga máximos y la lluvia total del día. También cuenta en `horas_regla` cuántas horas del día cumplieron a la vez las tres condiciones de la regla 30-30-30, y en `horas_regla_rafaga` lo mismo pero con la ráfaga en vez del viento medio. Esto es lo que permite comparar la versión diaria de la regla, que mezcla máximos que pueden pasar a horas distintas, con la versión simultánea, que pide que las tres condiciones se den en la misma hora.

Las dos tablas se guardan en Parquet en HDFS (`/clean/clima_horario/` y `/clean/clima_diario/`), y Hive define encima las tablas del mismo nombre en la base `radar`.

```
# Lee los CSV crudos de /raw/open-meteo/ y arma clima_horario y clima_diario
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/clima_diario.py

# Prueba del resumen diario con la muestra (se compara con data/sample/clima_diario.csv)
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/clima_diario.py --muestra
```

### Cruce y evaluación de la regla (`spark/cruce.py`)

Este job une los focos limpios, el clima diario y la lista de celdas, y responde la pregunta central del proyecto: ¿sirve la regla 30-30-30 para anticipar los días con más focos?

Primero arma una fila por cada celda y día, haya o no focos ese día, con la cantidad de focos (`n_focos`), su potencia total (`frp_total`), el año, la temporada (de julio a junio) y si el día es de la temporada de validación 2025. Incluir los días sin focos es lo que permite contar las falsas alarmas.

Luego, con una ventana de Spark por celda ordenada por fecha, calcula las columnas del día anterior (`lag`) y los días seguidos sin lluvia. Con eso evalúa cuatro versiones de la regla:

- **Diaria:** Los máximos del día pasan los tres umbrales (más de 30 °C, menos de 30 % de humedad y más de 30 km/h de viento), aunque no sea a la misma hora.
- **Simultánea:** Las tres condiciones se cumplen en una misma hora, que es lo que la regla pide de verdad. Esta versión solo se puede calcular porque bajamos el clima por hora.
- **Ráfaga:** Igual que la simultánea, pero con ráfagas en vez de viento medio, porque el viento medio casi nunca pasa los 30 km/h.
- **Diaria del día anterior:** La regla diaria del día previo, para ver si sirve para anticipar y no solo para describir.

Un "día con muchos focos" es una celda-día con 8 focos o más, según el umbral calculado en la sección de focos.

Al final, la tabla `evaluacion_regla` resume cada versión por temporada: días con alerta, aciertos (alerta en un día con muchos focos), falsas alarmas (alerta en un día sin focos), omisiones (día con muchos focos sin alerta), focos que cayeron en días con alerta y la tasa base, que es la proporción de días con muchos focos y sirve para ver si la regla le gana al azar. Los días con 1 a 7 focos no cuentan ni como acierto ni como falsa alarma.

`resultado` se guarda en Parquet particionada por año y zona, para que Hive y Elasticsearch la lean directo, y `evaluacion_regla` también queda en Parquet.

```
# Prueba con la muestra (tiene que coincidir con data/sample/resultado.csv y evaluacion_regla.csv)
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/cruce.py --umbral 3 --comparar

# Datos reales (lee de /clean/ y guarda en /clean/resultado/ y /clean/evaluacion_regla/)
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/cruce.py --real
```

Como control de calidad, el job muestra cuántos focos quedan fuera del cruce, ya sea por caer en una celda que no está en la lista o en un día sin clima. Debería dar 0.

## Consultas con Hive

### Para qué sirve esta parte

Spark deja las tablas limpias en HDFS como archivos Parquet, y Hive las ordena como tablas de la base `radar` para consultarlas con SQL sin mover ni copiar los datos. Las tablas son EXTERNAL, es decir, Hive solo guarda su descripción y apunta a las carpetas de HDFS, así que borrar una tabla no borra los datos.

Usamos Hive porque las preguntas del proyecto (qué zonas tienen más focos, qué clima se repite en los días con muchos focos y cuánto acierta la regla) son consultas de agregación sobre tablas grandes, que es justo para lo que sirve Hive. Además lee directo el Parquet que escribe Spark y aprovecha que `resultado` está particionada por año y zona.

### Archivos

| Archivo | Qué hace |
|---|---|
| `docker-compose.matias.yml` | Agrega Hive 3.1.3, Elasticsearch y Kibana al clúster de `docker-compose.yml`, sin modificarlo |
| `spark/muestra_a_parquet.py` | Pasa los CSV de `data/sample/` a Parquet en `/prueba/` con los tipos del contrato, para probar Hive con archivos iguales a los reales |
| `hive/crear_tablas.sql` | Crea la base `radar` y sus 6 tablas EXTERNAL, y registra las particiones de `resultado` |
| `hive/consultas.sql` | Crea tres vistas con las consultas que responden la propuesta |

### Configuración

Hive usa el metastore embebido (Derby) dentro de su propio contenedor, sin un servidor aparte. Para que funcionara con nuestro HDFS tuvimos que ajustar tres cosas, que ya quedaron en `docker-compose.matias.yml` y en `crear_tablas.sql`:

- La base `radar` se crea en `hdfs://namenode:9000/user/hive/warehouse/radar.db`. Si no se indica, Hive intenta crearla en su disco local y falla.
- Hive trabaja como el usuario `hive` del contenedor, que es el dueño de su carpeta de trabajo. Por eso beeline siempre se conecta con `-n hive`.
- El namenode autoriza a Hive a actuar en HDFS en nombre de quien se conecta (`hadoop.proxyuser`).

### Ejecución paso a paso

**1. Levantar el entorno.** Se levantan HDFS, Spark, Hive y Elasticsearch. Hive se demora uno o dos minutos en aceptar conexiones.
```
docker compose -f docker-compose.yml -f docker-compose.matias.yml up -d
```

**2. Revisar que Hive responde.** Tiene que aparecer la base `default`. Si sale "Connection refused", Hive todavía está arrancando y hay que esperar un poco más.
```
docker exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive -e "SHOW DATABASES;"
```

**3. Dejar la muestra en Parquet (solo para probar).** `muestra_a_parquet.py` escribe en `/prueba/`. Con los datos reales este paso no se hace, porque los jobs de Spark ya dejan las tablas en `/clean/`.
```
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/muestra_a_parquet.py 2>$null
```

**4. Crear la base y las tablas.** La carpeta de los datos va como variable, así que el mismo script sirve para la prueba y para los datos reales.
```
# Prueba con la muestra
docker exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive --hivevar ruta=hdfs://namenode:9000/prueba -f /opt/proyecto/hive/crear_tablas.sql

# Datos reales
docker exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive --hivevar ruta=hdfs://namenode:9000/clean -f /opt/proyecto/hive/crear_tablas.sql
```
Al final el script muestra las particiones de `resultado` y cuántas filas tiene cada tabla. Con la muestra salen celdas 5, focos 83, clima_horario 2400, clima_diario 100, resultado 100 y evaluacion_regla 4.

**5. Revisar fechas y particiones.**
```
docker exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive -e "SELECT fecha, celda_id, n_focos, regla_simultanea, anio, zona FROM radar.resultado ORDER BY fecha, celda_id LIMIT 5;"
```
Con la muestra, la primera fila es `2025-01-25 | -33.125_-71.125 | 0 | true | 2025 | -34`, igual que en `data/sample/resultado.csv`.

**6. Correr las consultas del proyecto.** `consultas.sql` crea tres vistas en `radar` y muestra lo que devuelve cada una.
```
docker exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive -f /opt/proyecto/hive/consultas.sql
```

| Vista | Qué responde |
|---|---|
| `zonas_propensas` | Qué bandas de latitud tienen más focos, separando el histórico (2013-2024) de la validación (2025) |
| `condiciones_dias_muchos_focos` | El clima promedio por zona en los días con muchos focos comparado con el resto de los días, incluido el día anterior (`_d1`) |
| `evaluacion_2025` | Aciertos, falsas alarmas y omisiones de cada versión de la regla en 2025, con su precisión (aciertos / alertas) y su cobertura (aciertos / días con muchos focos) |

Por ejemplo, con la muestra, en la zona -39 los días con muchos focos tienen en promedio 31,8 °C de máxima y 25 % de humedad mínima, contra 28,0 °C y 31,9 % el resto de los días. Como las vistas quedan guardadas, se pueden volver a consultar cuando se quiera con un `SELECT * FROM radar.evaluacion_2025;`.

### Cosas a tener en cuenta

- **Particiones de `resultado`.** `anio` y `zona` no van dentro del Parquet, sino como carpetas `anio=2025/zona=-37/` que crea Spark con `partitionBy`. Por eso se declaran con `PARTITIONED BY` y el script termina con `MSCK REPAIR TABLE radar.resultado`. Sin ese paso Hive no ve las carpetas y la tabla sale vacía.
- **Enteros.** Hive no puede leer un Parquet con enteros largos (bigint) en una columna declarada INT. Por eso los jobs de Spark guardan los conteos, como `n_focos`, con `.cast("int")`.
- **Reiniciar Hive.** Si el contenedor de Hive se detiene, no vuelve a arrancar con el botón de Docker Desktop, porque intenta crear de nuevo su metastore y falla. Hay que recrearlo y después repetir el paso 4 (los datos en HDFS no se pierden):
  ```
  docker compose -f docker-compose.yml -f docker-compose.matias.yml up -d --force-recreate hive
  ```

## Búsqueda con Elasticsearch

### Para qué sirve esta parte

Elasticsearch guarda los focos y el resultado diario por celda en dos índices, `focos` y `resultado`, para buscarlos por fecha y por ubicación en milisegundos. Cada documento tiene un campo `fecha` de tipo date y un campo `ubicacion` de tipo geo_point, armado con la latitud y longitud del foco o del centro de la celda. Con eso Kibana dibuja el mapa de alertas.

Lo usamos porque para la demostración necesitábamos responder rápido cosas como "qué celdas tenían alerta el 6 de febrero de 2025" y verlas en un mapa. Hive responde bien las agregaciones sobre toda la historia, pero no está pensado para búsquedas puntuales ni para mapas.

### Archivos

| Archivo | Qué hace |
|---|---|
| `docker-compose.matias.yml` | Agrega Elasticsearch 8.15.3 en modo de un solo nodo y sin seguridad, y Kibana en la misma versión |
| `scripts/cargar_es.py` | Crea los índices `focos` y `resultado` con sus tipos y carga los CSV por lotes con la API `_bulk` |
| `scripts/consultar_es.py` | Consulta de ejemplo que muestra las celda-días con alerta en una fecha |

Los dos scripts usan solo la biblioteca estándar de Python y corren dentro del contenedor de Spark, así que no hay que instalar nada. `cargar_es.py` borra y vuelve a crear los índices cada vez que se ejecuta, y le da a cada documento un identificador fijo, así que se puede repetir sin duplicar datos.

### Ejecución paso a paso

**1. Levantar el entorno.** Es el mismo comando de la sección de Hive. Si Elasticsearch no arranca en Windows, antes hay que ejecutar `wsl -d docker-desktop sysctl -w vm.max_map_count=262144`.
```
docker compose -f docker-compose.yml -f docker-compose.matias.yml up -d
```

**2. Revisar que responde.** Al abrir http://localhost:9200 en el navegador tiene que aparecer un JSON con `"number" : "8.15.3"`.

**3. Cargar los índices.** Con la muestra, el script lee `data/sample/focos.csv` y `data/sample/resultado.csv`, y tienen que quedar 83 documentos en `focos` y 100 en `resultado`, sin errores.
```
docker exec spark-master python3 /opt/proyecto/scripts/cargar_es.py --ruta /opt/proyecto/data/sample --es http://elasticsearch:9200
```
Con los datos reales, `spark/exportar_csv.py` deja los CSV en `/export/` dentro de HDFS. Como `cargar_es.py` lee archivos del disco, primero hay que copiarlos a la carpeta `data/export/` del repo (que no se sube a GitHub). Son dos comandos distintos:
```
docker exec namenode hdfs dfs -get -f /export /data/export
```
```
docker exec spark-master python3 /opt/proyecto/scripts/cargar_es.py --ruta /opt/proyecto/data/export --es http://elasticsearch:9200
```

**4. Revisar los tipos.** En http://localhost:9200/resultado/_mapping, `ubicacion` tiene que ser `geo_point` y `fecha` tiene que ser `date`.

**5. Ver las alertas de un día.** Con `--regla` se elige la versión de la regla (`diaria`, `simultanea`, `rafaga` o `diaria_d1`). Si no se indica, usa `simultanea`.
```
docker exec spark-master python3 /opt/proyecto/scripts/consultar_es.py --fecha 2025-02-06 --es http://elasticsearch:9200
```
Con la muestra salen 2 celda-días con alerta: `-36.875_-72.375`, con 4 focos, y `-37.125_-72.625`, con 1.

### Cosas a tener en cuenta

- Dentro de Docker la dirección es `http://elasticsearch:9200`. Desde el navegador o desde Python en Windows es `http://localhost:9200`.
- Los valores vacíos del CSV, como las columnas `_d1` del primer día de cada celda, no se cargan. Así Elasticsearch los trata como faltantes y no como cero.
- Elasticsearch usa 1 GB de memoria (`ES_JAVA_OPTS=-Xms1g -Xmx1g`).

## Mapa de alertas con Kibana

### Para qué sirve esta parte

Kibana es la interfaz de Elasticsearch, y la usamos para la demostración. El dashboard "dash radar incendios" tiene un mapa con la capa "Alertas regla simultánea", que muestra solo las celda-días donde `regla_simultanea` es verdadera y pinta cada punto según `n_focos`, de azul (sin focos) a rojo (muchos focos). Así se ve de un vistazo si las alertas de la regla coincidieron con los días con más focos.

El mapa usa el data view `resultado`, con `fecha` como campo de tiempo y `ubicacion` como campo geográfico. Todo quedó exportado en `kibana/export.ndjson`, para no tener que armarlo a mano en otro computador.

### Ejecución paso a paso

**1. Levantar Kibana.** Kibana solo arranca con el perfil `kibana`, porque ocupa cerca de 1 GB de memoria.
```
docker compose -f docker-compose.yml -f docker-compose.matias.yml --profile kibana up -d kibana
```
En uno o dos minutos queda disponible en http://localhost:5601. Si sale "Kibana server is not ready yet", hay que esperar otro minuto y recargar.

**2. Mostrar las fechas en UTC.** En ☰ → Stack Management → Advanced Settings, el ajuste `dateFormat:tz` ("Timezone for date formatting") se cambia de "Browser" a **UTC** y se guarda con "Save changes". Hace falta porque Elasticsearch guarda cada fecha como la medianoche en UTC. Si Kibana las muestra en hora de Chile, cada día aparece tres horas antes y las alertas quedan en el día anterior.

**3. Importar el dashboard.** En ☰ → Stack Management → Saved Objects → Import se elige `kibana/export.ndjson`. Con eso se importan el data view `resultado` y el dashboard con el mapa.

**4. Ver el mapa.** En ☰ → Dashboards → "dash radar incendios" se elige el rango de fechas arriba a la derecha. Con la muestra, el rango va del 25 de enero al 14 de febrero de 2025, y se ven 4 celdas con alerta entre Valparaíso y Los Ángeles. Con los datos reales se usa la temporada 2025 completa (julio de 2024 a junio de 2025).

**5. Recorrer los días.** Para ir día por día se elige un rango de un solo día, por ejemplo del 6 al 7 de febrero de 2025. Con la muestra, ese día aparecen 2 alertas cerca de Concepción, una roja porque tuvo 4 focos.

Si Kibana no estuviera disponible, la misma consulta se puede hacer sin interfaz con `scripts/consultar_es.py --fecha AAAA-MM-DD`, que se explica en la sección de Elasticsearch.