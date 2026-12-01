# Datos de muestra sintéticos

Estos archivos CSV tienen las mismas columnas definidas en `schemas/esquemas.md`, pero sus valores son inventados. Se utilizaron para desarrollar y probar los trabajos de Spark, Hive y Elasticsearch antes de contar con los datos reales, y no forman parte de los resultados del proyecto.

- **Contenido:** 5 celdas, una de ellas de control, y 20 días, entre el 25 de enero y el 13 de febrero de 2025 (temporada 2025).
- **Generación:** Se obtienen con `python scripts/generar_muestras_sinteticas.py`.
- **Coherencia:** `clima_diario` se calcula a partir de `clima_horario`, y `resultado` y `evaluacion_regla` a partir de `focos`, `clima_diario` y `celdas`, según las reglas del contrato. Esto permite comparar la salida de cada trabajo con el CSV esperado.

| Archivo | Filas | Uso |
|---|---|---|
| celdas.csv | 5 | Entrada de `cruce.py` |
| clima_horario.csv | 2.400 | Entrada de prueba de `clima_diario.py` |
| clima_diario.csv | 100 | Entrada de `cruce.py` y salida esperada de `clima_diario.py` |
| focos.csv | 83 | Entrada de `cruce.py` e índice `focos` de Elasticsearch |
| resultado.csv | 100 | Salida esperada de `cruce.py`, tabla de Hive e índice `resultado` de Elasticsearch |
| evaluacion_regla.csv | 4 | Salida esperada de `cruce.py` y tabla de Hive |
