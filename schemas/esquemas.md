# Contrato de datos

Este documento define la estructura de las tablas que se transfieren entre las etapas del proyecto. Su objetivo fue permitir que cada integrante desarrollara su etapa en paralelo, utilizando los datos de muestra de `data/sample/`.

## Responsables
| Etapa | Responsable | Tablas que produce |
|---|---|---|
| Celdas y focos | Ramón Valenzuela | `celdas`, `focos` |
| Clima | Alan Caro (descarga) y Daniel Herrero (`clima_diario.py`) | `clima_horario`, `clima_diario` |
| Cruce y evaluación | Alan Caro | `resultado`, `evaluacion_regla` |
| Consultas y visualización | Matías Vera | Tablas de Hive, índices de Elasticsearch y mapa de Kibana |

## Reglas comunes
- **Zona de estudio:** Latitud entre -39,6 y -32,0, y longitud entre -74,0 y -70,0 (zona centro-sur continental).
- **Fechas:** Hora local de Chile (America/Santiago), formato AAAA-MM-DD.
- **Grilla:** Celdas de 0,25°. `celda_id` es el centro de la celda como texto `"<lat>_<lon>"` con 3 decimales, por ejemplo `-36.875_-72.375`. El centro se calcula como `floor(v / 0.25) * 0.25 + 0.125` y el texto con `format_string('%.3f_%.3f', lat, lon)`.
- **Zona:** Banda de 1° de latitud, `zona = floor(lat_celda)`, por ejemplo -37. Se utiliza para particionar la tabla `resultado`.
- **Temporada:** Abarca del 1 de julio al 30 de junio y se identifica con el año en que termina. La temporada 2025 abarca del 1 de julio de 2024 al 30 de junio de 2025.
- **Histórico y validación:** El histórico corresponde a las temporadas 2013 a 2024 y la validación a la temporada 2025. Ningún umbral se ajusta con datos de la temporada 2025.
- **Formato:** CSV con encabezado, coma como separador y punto decimal en `data/sample/`, y Parquet en HDFS.

## 1. celdas
Lista fija de las celdas utilizadas en todo el proyecto. Se genera una sola vez a partir de los focos de las temporadas 2013 a 2024 y se guarda en `data/celdas.csv` y en `/clean/celdas/`. El clima se descarga para estas celdas.

| columna | tipo | descripción |
|---|---|---|
| celda_id | string | Celda de 0,25° |
| lat_celda, lon_celda | double | Centro de la celda |
| zona | int | Banda de latitud |
| es_control | boolean | true si la celda no registró focos en el histórico. Se eligen al azar en territorio chileno, hasta 30 celdas, y con los datos reales se obtuvieron 2 |

## 2. focos
Un registro por cada detección VIIRS S-NPP de vegetación (`type = 0`) dentro de la zona de estudio.

| columna | tipo | descripción |
|---|---|---|
| fecha | date | Fecha local de la detección |
| hora_utc | string | Hora HHMM en UTC con 4 dígitos, completada con ceros a la izquierda |
| lat, lon | double | Coordenadas del foco |
| celda_id | string | Celda de 0,25° |
| frp | double | Potencia radiativa del fuego (MW) |
| confidence | string | Confianza de la detección: l (baja), n (normal) o h (alta) |
| daynight | string | D (día) o N (noche) |

## 3. clima_horario
Un registro por celda y hora, obtenido de la API histórica de Open-Meteo con `timezone=America/Santiago` y `wind_speed_unit=kmh`.

| columna | tipo | descripción |
|---|---|---|
| fecha | date | Fecha local |
| hora | int | Hora local (0-23) |
| celda_id | string | Celda de 0,25° |
| temp | double | Temperatura a 2 m (°C), `temperature_2m` |
| hr | double | Humedad relativa a 2 m (%), `relative_humidity_2m` |
| viento | double | Viento medio a 10 m (km/h), `wind_speed_10m` |
| rafaga | double | Ráfaga a 10 m (km/h), `wind_gusts_10m` |
| lluvia_hora | double | Precipitación de la hora (mm), `precipitation` |

En los cambios de horario una hora puede repetirse o faltar, lo que no afecta el resultado porque los datos se resumen por `fecha`.

## 4. clima_diario
Calculada por Spark a partir de `clima_horario`.
Un registro por celda y día.

| columna | tipo | descripción |
|---|---|---|
| fecha | date | Fecha local |
| celda_id | string | Celda de 0,25° |
| tmax | double | Temperatura máxima del día (°C) |
| hr_min | double | Humedad relativa mínima del día (%) |
| viento_max | double | Viento medio máximo del día (km/h) |
| rafaga_max | double | Ráfaga máxima del día (km/h) |
| lluvia_dia | double | Precipitación total del día (mm) |
| horas_regla | int | Horas del día con temp > 30, hr < 30 y viento > 30 a la vez |
| horas_regla_rafaga | int | Igual que la anterior, con rafaga > 30 en lugar de viento |

Como alternativa, en caso de que la cuota de Open-Meteo no permitiera descargar el clima horario, se previó descargar el clima diario con las mismas columnas, dejando `horas_regla` y `horas_regla_rafaga` vacías. La cuota fue suficiente y esta alternativa no se utilizó.

## 5. resultado
Un registro por celda y día para todas las celdas de `celdas`, con o sin focos. Es la tabla que consultan Hive y Elasticsearch.

| columna | tipo | descripción |
|---|---|---|
| fecha | date | Fecha local |
| anio | int | Año calendario (partición) |
| temporada | int | Temporada jul-jun |
| es_validacion | boolean | true si temporada = 2025 |
| celda_id, lat_celda, lon_celda, zona, es_control | | Copiados de `celdas` |
| n_focos | int | Focos de la celda ese día (0 si no hubo) |
| frp_total | double | Suma de frp (0 si no hubo focos) |
| tmax, hr_min, viento_max, rafaga_max, lluvia_dia | double | Copiados de `clima_diario` |
| tmax_d1, hr_min_d1, rafaga_max_d1 | double | Los mismos valores del día anterior (`lag` en Spark) |
| dias_sin_lluvia | int | Días consecutivos con lluvia_dia < 1 mm hasta ese día. Vale 0 si ese día llovió |
| regla_diaria | boolean | tmax > 30 y hr_min < 30 y viento_max > 30 (máximos del día) |
| regla_simultanea | boolean | horas_regla >= 1 (las tres condiciones en la misma hora) |
| regla_rafaga | boolean | horas_regla_rafaga >= 1 |
| regla_diaria_d1 | boolean | regla_diaria del día anterior (para anticipar) |
| dia_muchos_focos | boolean | n_focos >= 8. El umbral corresponde al percentil 90 de n_focos en los días con focos del histórico, sin considerar 2025. Los datos de muestra usan un umbral de 3 |

## 6. evaluacion_regla
Un registro por versión de la regla y temporada. Responde la pregunta central de la propuesta.

| columna | tipo | descripción |
|---|---|---|
| version | string | diaria, simultanea, rafaga o diaria_d1 |
| temporada | int | Temporada evaluada |
| dias_alerta | int | Celda-días con la regla en true |
| aciertos | int | Alerta y dia_muchos_focos |
| falsas_alarmas | int | Alerta y n_focos = 0 |
| omisiones | int | dia_muchos_focos sin alerta |
| focos_en_alerta | int | Focos ocurridos en celda-días con alerta |
| focos_totales | int | Focos de la temporada |
| tasa_base | double | Proporción de celda-días con dia_muchos_focos, que sirve de referencia para evaluar la regla |

## Rutas y nombres
- **HDFS:** `/raw/firms/`, `/raw/open-meteo/`, `/clean/celdas/`, `/clean/focos/`, `/clean/clima_horario/`, `/clean/clima_diario/`, `/clean/resultado/`, `/clean/evaluacion_regla/` (Parquet).
- **Hive:** Base `radar`, una tabla por sección con el mismo nombre. `resultado` se particiona por `anio` y `zona`.
- **Elasticsearch:** Índice `focos` y índice `resultado`, cada uno con un campo `ubicacion` de tipo `geo_point` (`{lat, lon}`) y `fecha` de tipo `date`.
- **Muestras:** `data/sample/<tabla>.csv`, con estas mismas columnas.

## Reglas de limpieza de focos (trabajo de Spark)
1. Zona de estudio: Latitud y longitud según las reglas comunes.
2. Solo focos de vegetación: `type = 0`.
3. Fecha: `acq_date` y `acq_time` (UTC) se combinan y se convierten a America/Santiago.
4. `celda_id`: Se calcula con la fórmula de las reglas comunes.

## Lectura de Open-Meteo
El CSV contiene 3 líneas de metadatos antes de la tabla, que se omiten en la lectura. La columna `time` tiene el formato `AAAA-MM-DDTHH:MM` en hora local, y de ella se obtienen `fecha` y `hora`.
