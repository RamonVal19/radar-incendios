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