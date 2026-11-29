-- Consultas que responden la propuesta. Responsable: Matías Vera (rol D).
-- Cada consulta queda como una vista con nombre en la base radar, para poder
-- repetirla en el video o desde otra herramienta con un simple SELECT.
--
-- Requiere haber ejecutado antes hive/crear_tablas.sql.
-- Ejecutar (PowerShell, desde la carpeta del repo):
--   docker exec hive beeline -u jdbc:hive2://localhost:10000/ -n root -f /opt/proyecto/hive/consultas.sql

USE radar;

-- ---------------------------------------------------------------------------
-- Consulta 1: zonas_propensas
-- ¿Qué bandas de latitud concentran más focos? Se separa histórico (2013-2024)
-- de validación (2025) para no mezclar ambos periodos.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW zonas_propensas AS
SELECT
  zona,
  CASE WHEN es_validacion THEN 'validacion' ELSE 'historico' END AS periodo,
  COUNT(DISTINCT celda_id)                            AS celdas,
  SUM(n_focos)                                        AS focos,
  ROUND(SUM(frp_total), 1)                            AS frp_total,
  SUM(CASE WHEN n_focos > 0 THEN 1 ELSE 0 END)        AS dias_con_focos,
  SUM(CASE WHEN dia_muchos_focos THEN 1 ELSE 0 END)   AS dias_muchos_focos,
  ROUND(SUM(n_focos) / COUNT(DISTINCT celda_id), 1)   AS focos_por_celda
FROM resultado
GROUP BY zona, CASE WHEN es_validacion THEN 'validacion' ELSE 'historico' END;

SELECT * FROM zonas_propensas ORDER BY periodo, focos DESC;

-- ---------------------------------------------------------------------------
-- Consulta 2: condiciones_dias_muchos_focos
-- Clima promedio por zona en los días con muchos focos, comparado con el resto
-- de los días de la misma zona. Incluye el día anterior (_d1) para ver qué
-- condiciones se repiten antes de esos días.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW condiciones_dias_muchos_focos AS
SELECT
  zona,
  CASE WHEN dia_muchos_focos THEN 'muchos_focos' ELSE 'resto' END AS tipo_dia,
  COUNT(*)                          AS celda_dias,
  ROUND(AVG(tmax), 1)               AS tmax,
  ROUND(AVG(hr_min), 1)             AS hr_min,
  ROUND(AVG(viento_max), 1)         AS viento_max,
  ROUND(AVG(rafaga_max), 1)         AS rafaga_max,
  ROUND(AVG(dias_sin_lluvia), 1)    AS dias_sin_lluvia,
  ROUND(AVG(tmax_d1), 1)            AS tmax_d1,
  ROUND(AVG(hr_min_d1), 1)          AS hr_min_d1,
  ROUND(AVG(rafaga_max_d1), 1)      AS rafaga_max_d1
FROM resultado
WHERE dia_muchos_focos IS NOT NULL
GROUP BY zona, CASE WHEN dia_muchos_focos THEN 'muchos_focos' ELSE 'resto' END;

SELECT * FROM condiciones_dias_muchos_focos ORDER BY zona, tipo_dia;

-- ---------------------------------------------------------------------------
-- Consulta 3: evaluacion_2025
-- Aciertos y falsas alarmas de cada versión de la regla 30-30-30 en la
-- temporada de validación. precision = aciertos / alertas, y cobertura =
-- aciertos / días con muchos focos. Se comparan contra tasa_base, que es lo que
-- acertaría una alerta al azar.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW evaluacion_2025 AS
SELECT
  version,
  dias_alerta,
  aciertos,
  falsas_alarmas,
  omisiones,
  ROUND(aciertos / NULLIF(dias_alerta, 0), 3)            AS precision_alerta,
  ROUND(aciertos / NULLIF(aciertos + omisiones, 0), 3)   AS cobertura,
  tasa_base,
  focos_en_alerta,
  focos_totales,
  ROUND(focos_en_alerta / NULLIF(focos_totales, 0), 3)   AS fraccion_focos_en_alerta
FROM evaluacion_regla
WHERE temporada = 2025;

SELECT * FROM evaluacion_2025 ORDER BY version;
