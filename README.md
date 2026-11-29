Radar de incendios forestales en Chile

Proyecto Big Data

Integrantes: Matías Vera, Alan Caro, Ramón Valenzuela y Daniel Herrero.

Datos crudos (data/raw/)
Archivo	Fuente	Contenido
firms/viirs-snpp_2023_Chile.csv	NASA FIRMS, descarga anual por país: https://firms.modaps.eosdis.nasa.gov/country/ (VIIRS S-NPP, 2023, Chile)	Focos de calor detectados por satélite en Chile durante 2023, sin filtrar
open-meteo/open-meteo-36.87S72.36W96m.csv	Open-Meteo, API histórica: https://archive-api.open-meteo.com/v1/archive	Clima horario de febrero 2023 (temperatura, humedad, viento, ráfagas y lluvia) en la celda -36.875_-72.375 de Ñuble

Los archivos se guardan tal como se descargaron. La limpieza se hace en Spark y las tablas resultantes se describen en schemas/esquemas.md.

Consulta con Hive
Qué hace Hive en el proyecto

Spark deja los datos limpios en HDFS como archivos Parquet. Hive los organiza como tablas de la base radar, para consultarlos con SQL sin mover ni copiar los datos. Las tablas son EXTERNAL: Hive solo guarda su descripción y apunta a las carpetas de HDFS, así que borrar una tabla no borra los datos.

Se eligió Hive porque las preguntas del proyecto (qué zonas concentran más focos, qué clima se repite en los días con muchos focos y cuánto acierta la regla 30-30-30) son consultas de agregación sobre tablas grandes, que es justo para lo que está hecho Hive. Además, Hive lee directamente el Parquet que escribe Spark y aprovecha la partición por año y zona de la tabla resultado.

Archivos
Archivo	Qué hace
docker-compose.matias.yml	Agrega Hive 3.1.3, Elasticsearch y Kibana al cluster de docker-compose.yml, sin modificarlo
spark/muestra_a_parquet.py	Convierte los CSV de data/sample/ a Parquet en /prueba/ con los tipos del contrato, para probar Hive con archivos iguales a los de la ejecución final
hive/crear_tablas.sql	Crea la base radar y sus 6 tablas EXTERNAL, y registra las particiones de resultado
Configuración de Hive

Hive usa el metastore embebido (Derby), dentro del mismo contenedor y sin un servidor aparte. Para que funcione con el HDFS del proyecto, docker-compose.matias.yml hace tres ajustes:

Base en HDFS: La base radar se crea en hdfs://namenode:9000/user/hive/warehouse/radar.db, porque por defecto Hive intenta crearla en su disco local y falla.
Usuario hive: Hive trabaja como el usuario hive del contenedor, que es el dueño de su carpeta de trabajo. Por eso beeline siempre se conecta con -n hive.
Permiso en el namenode: El namenode autoriza a Hive a actuar en HDFS en nombre del usuario que se conecta (hadoop.proxyuser).
Ejecución paso a paso

Todos los comandos se ejecutan en PowerShell, desde la carpeta del repositorio. Docker Desktop necesita unos 8 GB de RAM asignados.

1. Levantar el entorno: Se levantan HDFS, Spark, Hive y Elasticsearch. Hive tarda uno o dos minutos en aceptar conexiones.

docker compose -f docker-compose.yml -f docker-compose.matias.yml up -d

2. Comprobar que Hive responde: Debe aparecer la base default. Si aparece "Connection refused", Hive todavía está arrancando y hay que esperar un minuto más.

docker exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive -e "SHOW DATABASES;"

3. Dejar los datos en Parquet: Con la muestra se usa muestra_a_parquet.py, que escribe en /prueba/. En la ejecución final este paso no se hace, porque los jobs de Spark ya dejan las tablas en /clean/.

docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/proyecto/spark/muestra_a_parquet.py 2>$null

4. Crear la base y las tablas: La carpeta de los datos se pasa como variable, así que el mismo script sirve para la prueba y para la ejecución final.

# Prueba con la muestra
docker exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive --hivevar ruta=hdfs://namenode:9000/prueba -f /opt/proyecto/hive/crear_tablas.sql

# Ejecución final
docker exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive --hivevar ruta=hdfs://namenode:9000/clean -f /opt/proyecto/hive/crear_tablas.sql

Al final, el script muestra las particiones de resultado y cuántas filas tiene cada tabla. Con la muestra deben salir celdas 5, focos 83, clima_horario 2400, clima_diario 100, resultado 100 y evaluacion_regla 4.

5. Comprobar fechas y particiones:

docker exec hive beeline -u jdbc:hive2://localhost:10000/ -n hive -e "SELECT fecha, celda_id, n_focos, regla_simultanea, anio, zona FROM radar.resultado ORDER BY fecha, celda_id LIMIT 5;"

Con la muestra, la primera fila es 2025-01-25 | -33.125_-71.125 | 0 | true | 2025 | -34, igual que en data/sample/resultado.csv.

Detalles a tener en cuenta
Particiones de resultado: anio y zona no se guardan dentro del Parquet, sino como carpetas anio=2025/zona=-37/ que crea Spark con partitionBy. Por eso se declaran con PARTITIONED BY, y el script termina con MSCK REPAIR TABLE radar.resultado. Sin ese paso, Hive no ve las carpetas y la tabla devuelve cero filas.
Tipos enteros: Hive no puede leer un Parquet con enteros largos (bigint) en una columna declarada INT. Los jobs de Spark tienen que guardar los conteos, como n_focos, con .cast("int").
Si se recrea el contenedor de Hive: El metastore embebido se borra y Hive deja de ver las tablas, pero los datos en HDFS siguen intactos. Basta con repetir el paso 4.
Búsqueda y mapa con Elasticsearch
Qué hace Elasticsearch en el proyecto

Elasticsearch guarda los focos y el resultado diario por celda en dos índices, focos y resultado, para buscarlos por fecha y por ubicación en milisegundos. Cada documento tiene un campo ubicacion de tipo geo_point, armado con la latitud y longitud del foco o del centro de la celda, y un campo fecha de tipo date. Con eso, Kibana (la interfaz de Elasticsearch) dibuja el mapa de alertas y lo recorre día a día durante la temporada de validación 2025.

Se eligió Elasticsearch porque la demostración necesita responder rápido preguntas como "qué celdas tenían alerta el 6 de febrero de 2025" y mostrarlas sobre un mapa. Hive responde bien consultas de agregación sobre toda la historia, pero no está hecho para búsquedas puntuales ni para mapas.

Archivos
Archivo	Qué hace
docker-compose.matias.yml	Agrega Elasticsearch 8.15.3 en modo de un solo nodo y sin seguridad, y Kibana en la misma versión
scripts/cargar_es.py	Crea los índices focos y resultado con sus tipos y carga los CSV en lotes con la API _bulk
scripts/consultar_es.py	Consulta de ejemplo que muestra los celda-días con alerta en una fecha

Los dos scripts usan solo la biblioteca estándar de Python y corren dentro del contenedor de Spark, así que no hay que instalar nada. cargar_es.py borra y vuelve a crear los índices cada vez que se ejecuta, y le da a cada documento un identificador fijo, por lo que se puede repetir sin duplicar datos.

Ejecución paso a paso

Todos los comandos se ejecutan en PowerShell, desde la carpeta del repositorio.

1. Levantar el entorno: Es el mismo comando de la sección de Hive. Si Elasticsearch no arranca en Windows, primero hay que ejecutar wsl -d docker-desktop sysctl -w vm.max_map_count=262144.

docker compose -f docker-compose.yml -f docker-compose.matias.yml up -d

2. Comprobar que Elasticsearch responde: Al abrir http://localhost:9200 en el navegador debe aparecer un JSON con "number" : "8.15.3".

3. Cargar los índices: Con la muestra, el script lee data/sample/focos.csv y data/sample/resultado.csv.

docker exec spark-master python3 /opt/proyecto/scripts/cargar_es.py --ruta /opt/proyecto/data/sample --es http://elasticsearch:9200

Con la muestra deben quedar 83 documentos en focos y 100 en resultado, sin errores.

En la ejecución final, spark/exportar_csv.py deja los CSV en /export/ dentro de HDFS. Como cargar_es.py lee archivos del disco, primero se copian a la carpeta data/export/ del repositorio (que no se sube a GitHub) y después se cargan:

docker exec namenode hdfs dfs -get -f /export /data/export
docker exec spark-master python3 /opt/proyecto/scripts/cargar_es.py --ruta /opt/proyecto/data/export --es http://elasticsearch:9200

4. Comprobar los tipos: Al abrir http://localhost:9200/resultado/_mapping, el campo ubicacion debe ser geo_point y fecha debe ser date.

5. Consultar las alertas de una fecha: La opción --regla permite elegir la versión de la regla (diaria, simultanea, rafaga o diaria_d1), y por defecto usa simultanea.

docker exec spark-master python3 /opt/proyecto/scripts/consultar_es.py --fecha 2025-02-06 --es http://elasticsearch:9200

Con la muestra salen 2 celda-días con alerta: -36.875_-72.375, con 4 focos, y -37.125_-72.625, con 1.

Detalles a tener en cuenta
Dirección de Elasticsearch: Dentro de Docker se usa http://elasticsearch:9200, y desde el navegador o desde Python instalado en Windows se usa http://localhost:9200.
Campos vacíos: Los valores vacíos del CSV, como las columnas _d1 del primer día de cada celda, no se cargan como campo. Así Elasticsearch los trata como faltantes y no como cero.
Memoria: Elasticsearch usa 1 GB de memoria (ES_JAVA_OPTS=-Xms1g -Xmx1g). Con todo el entorno encendido, Docker Desktop necesita unos 8 GB.