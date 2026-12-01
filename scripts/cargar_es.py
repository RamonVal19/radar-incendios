"""Carga los CSV de focos y resultado en Elasticsearch, con fecha de tipo date y ubicacion de tipo geo_point.

Responsable: Matías Vera. Contrato: schemas/esquemas.md.

Utiliza solo la biblioteca estándar de Python, por lo que se ejecuta dentro del contenedor de
Spark sin instalar paquetes. Para cada índice busca, dentro de la carpeta --ruta:
  - <indice>.csv (por ejemplo data/sample/focos.csv), o
  - una carpeta <indice>/ con los archivos part-*.csv que genera Spark al exportar con
    df.write.csv(..., header=True).

En cada ejecución elimina y vuelve a crear los índices, por lo que puede repetirse.

Ejecución (PowerShell, desde la carpeta del repositorio, con Elasticsearch en funcionamiento):
  Prueba con la muestra:
    docker exec spark-master python3 /opt/proyecto/scripts/cargar_es.py --ruta /opt/proyecto/data/sample --es http://elasticsearch:9200
  Datos reales (después de spark/exportar_csv.py y de copiar /export a data/export/):
    docker exec spark-master python3 /opt/proyecto/scripts/cargar_es.py --ruta /opt/proyecto/data/export --es http://elasticsearch:9200
  Desde Windows con Python instalado se usa --es http://localhost:9200.
"""
import argparse
import csv
import glob
import json
import os
import sys
import urllib.error
import urllib.request

ENTERO, DECIMAL, BOOL, TEXTO = "integer", "double", "boolean", "keyword"

# Tipos de cada columna según el contrato. "fecha" se trata aparte (date).
COLUMNAS = {
    "focos": {
        "hora_utc": TEXTO, "lat": DECIMAL, "lon": DECIMAL, "celda_id": TEXTO,
        "frp": DECIMAL, "confidence": TEXTO, "daynight": TEXTO,
    },
    "resultado": {
        "anio": ENTERO, "temporada": ENTERO, "es_validacion": BOOL, "celda_id": TEXTO,
        "lat_celda": DECIMAL, "lon_celda": DECIMAL, "zona": ENTERO, "es_control": BOOL,
        "n_focos": ENTERO, "frp_total": DECIMAL, "tmax": DECIMAL, "hr_min": DECIMAL,
        "viento_max": DECIMAL, "rafaga_max": DECIMAL, "lluvia_dia": DECIMAL,
        "horas_regla": ENTERO, "horas_regla_rafaga": ENTERO, "tmax_d1": DECIMAL,
        "hr_min_d1": DECIMAL, "rafaga_max_d1": DECIMAL, "dias_sin_lluvia": ENTERO,
        "regla_diaria": BOOL, "regla_simultanea": BOOL, "regla_rafaga": BOOL,
        "regla_diaria_d1": BOOL, "dia_muchos_focos": BOOL,
    },
}
# Columnas con las que se construye ubicacion
COORDENADAS = {"focos": ("lat", "lon"), "resultado": ("lat_celda", "lon_celda")}


def pedir(es, metodo, ruta, cuerpo=None, ndjson=False):
    datos = None
    cabeceras = {}
    if cuerpo is not None:
        datos = cuerpo.encode("utf-8") if isinstance(cuerpo, str) else json.dumps(cuerpo).encode("utf-8")
        cabeceras["Content-Type"] = "application/x-ndjson" if ndjson else "application/json"
    req = urllib.request.Request(es.rstrip("/") + ruta, data=datos, headers=cabeceras, method=metodo)
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def mapping(indice):
    props = {"fecha": {"type": "date", "format": "yyyy-MM-dd"}, "ubicacion": {"type": "geo_point"}}
    for col, tipo in COLUMNAS[indice].items():
        props[col] = {"type": tipo}
    return {"settings": {"number_of_shards": 1, "number_of_replicas": 0},
            "mappings": {"properties": props}}


def convertir(valor, tipo):
    if valor is None or valor == "":
        return None
    if tipo == ENTERO:
        return int(float(valor))
    if tipo == DECIMAL:
        return float(valor)
    if tipo == BOOL:
        return valor.strip().lower() == "true"
    return valor


def archivos_de(ruta, indice):
    unico = os.path.join(ruta, indice + ".csv")
    if os.path.isfile(unico):
        return [unico]
    partes = sorted(glob.glob(os.path.join(ruta, indice, "*.csv")))
    if not partes:
        sys.exit(f"No se encontró {unico} ni archivos .csv en {os.path.join(ruta, indice)}/")
    return partes


def documentos(indice, archivos):
    lat_col, lon_col = COORDENADAS[indice]
    for archivo in archivos:
        with open(archivo, newline="", encoding="utf-8") as f:
            for fila in csv.DictReader(f):
                doc = {"fecha": fila["fecha"]}
                for col, tipo in COLUMNAS[indice].items():
                    v = convertir(fila.get(col), tipo)
                    if v is not None:   # los valores vacíos (por ejemplo, los _d1 del primer día) se omiten
                        doc[col] = v
                doc["ubicacion"] = {"lat": float(fila[lat_col]), "lon": float(fila[lon_col])}
                # _id fijo: Una segunda carga no duplica los documentos
                if indice == "resultado":
                    _id = f"{fila['celda_id']}_{fila['fecha']}"
                else:
                    _id = f"{fila['fecha']}_{fila['hora_utc']}_{fila['lat']}_{fila['lon']}"
                yield _id, doc


def cargar(es, indice, ruta, lote):
    archivos = archivos_de(ruta, indice)
    pedir(es, "DELETE", "/" + indice)
    estado, resp = pedir(es, "PUT", "/" + indice, mapping(indice))
    if estado >= 300:
        sys.exit(f"Error creando el índice {indice}: {resp}")

    enviados, errores, buffer = 0, 0, []

    def enviar():
        nonlocal enviados, errores
        cuerpo = "".join(buffer)
        estado, resp = pedir(es, "POST", f"/{indice}/_bulk", cuerpo, ndjson=True)
        if estado >= 300:
            sys.exit(f"Error en _bulk de {indice}: {resp}")
        if resp.get("errors"):
            fallas = [i["index"] for i in resp["items"] if "error" in i["index"]]
            errores += len(fallas)
            print("  Ejemplo de error:", fallas[0]["error"])
        enviados += len(buffer) // 2
        buffer.clear()

    for _id, doc in documentos(indice, archivos):
        buffer.append(json.dumps({"index": {"_id": _id}}) + "\n")
        buffer.append(json.dumps(doc) + "\n")
        if len(buffer) >= 2 * lote:
            enviar()
            print(f"  {indice}: {enviados} documentos enviados")
    if buffer:
        enviar()

    pedir(es, "POST", f"/{indice}/_refresh")
    _, cuenta = pedir(es, "GET", f"/{indice}/_count")
    print(f"{indice}: {enviados} filas leídas de {len(archivos)} archivo(s), "
          f"{errores} con error, {cuenta.get('count')} documentos en el índice")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--ruta", required=True, help="Carpeta con focos.csv y resultado.csv (o carpetas focos/ y resultado/)")
    p.add_argument("--es", default="http://localhost:9200", help="URL de Elasticsearch")
    p.add_argument("--indices", nargs="+", default=["focos", "resultado"], choices=list(COLUMNAS))
    p.add_argument("--lote", type=int, default=5000, help="Documentos por envío a _bulk")
    a = p.parse_args()

    estado, info = pedir(a.es, "GET", "/")
    if estado != 200:
        sys.exit(f"Elasticsearch no responde en {a.es}")
    print("Elasticsearch", info.get("version", {}).get("number"), "en", a.es)
    for indice in a.indices:
        cargar(a.es, indice, a.ruta, a.lote)


if __name__ == "__main__":
    main()
