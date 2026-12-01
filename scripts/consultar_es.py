"""Consulta en Elasticsearch las celda-días con alerta en una fecha determinada.

Responsable: Matías Vera. Ofrece la misma información que el mapa de Kibana cuando este
no está disponible.

Ejecución (PowerShell, desde la carpeta del repositorio):
  docker exec spark-master python3 /opt/proyecto/scripts/consultar_es.py --fecha 2025-02-05 --es http://elasticsearch:9200
Opciones:
  --regla  diaria | simultanea | rafaga | diaria_d1   (por defecto simultanea)

La misma consulta, para ejecutarla en Kibana > Dev Tools:
  GET resultado/_search
  {
    "size": 100,
    "query": {"bool": {"filter": [
      {"term": {"fecha": "2025-02-05"}},
      {"term": {"regla_simultanea": true}}
    ]}},
    "sort": [{"n_focos": "desc"}],
    "_source": ["celda_id", "zona", "n_focos", "tmax", "hr_min", "viento_max", "rafaga_max", "dia_muchos_focos"]
  }
"""
import argparse
import json
import sys
import urllib.request

CAMPOS = ["celda_id", "zona", "n_focos", "tmax", "hr_min", "viento_max", "rafaga_max", "dia_muchos_focos"]


def main():
    p = argparse.ArgumentParser(description="Celda-días con alerta en una fecha")
    p.add_argument("--fecha", required=True, help="AAAA-MM-DD")
    p.add_argument("--regla", default="simultanea", choices=["diaria", "simultanea", "rafaga", "diaria_d1"])
    p.add_argument("--es", default="http://localhost:9200")
    a = p.parse_args()

    consulta = {
        "size": 100,
        "query": {"bool": {"filter": [
            {"term": {"fecha": a.fecha}},
            {"term": {f"regla_{a.regla}": True}},
        ]}},
        "sort": [{"n_focos": "desc"}],
        "_source": CAMPOS,
    }
    req = urllib.request.Request(a.es.rstrip("/") + "/resultado/_search",
                                 data=json.dumps(consulta).encode(), method="POST",
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        resp = json.loads(r.read())

    filas = [h["_source"] for h in resp["hits"]["hits"]]
    print(f"{a.fecha}, regla {a.regla}: {resp['hits']['total']['value']} celda-días con alerta")
    if not filas:
        sys.exit(0)
    print("  ".join(f"{c:>16}" for c in CAMPOS))
    for f in filas:
        print("  ".join(f"{str(f.get(c, '')):>16}" for c in CAMPOS))


if __name__ == "__main__":
    main()
