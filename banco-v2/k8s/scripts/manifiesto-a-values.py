#!/usr/bin/env python3
"""
manifiesto-a-values.py - Traduce un manifiesto declarativo de arquitectura al
values.yaml del chart de Helm.

Es el sucesor de `deploy-zone.sh`: donde aquel interpretaba el manifiesto con
bash + jq + envsubst y escupia Docker Compose, este produce los valores que el
chart convierte en recursos de Kubernetes (decision D-3.1).

Acepta los dos formatos:
  - v1 ampliado: {"nodes":[{"name","kind",...}], "edges":[...]}  (Fase 3 §3.2)
  - v1 original: {"apps":[{"name","downstream_calls"}]}  (`scenario` se ignora, D-2.3)

Uso:
    ./manifiesto-a-values.py k8s/arquitecturas/arq-a.json --id a > values-a.yaml
"""

import argparse
import json
import sys
from pathlib import Path


def convertir(datos, arq_id, gateway):
    """Acepta los tres formatos, del mas nuevo al mas viejo:

      1. `nodes` + `edges`   — la forma completa de Fase 3 §3.2. Las aristas son
         de primera clase, asi que un nodo puede ser destino de varias (fan-in) y
         una arista puede no ser HTTP (`shared-state`).
      2. `nodes` con `downstream_calls` embebidos — forma intermedia.
      3. `apps` con `downstream_calls` — el manifiesto v1 (`zone1.json`).

    El caso 1 es el que hace falta para la arquitectura B: en 2 y 3 la topologia
    solo puede ser un arbol de salidas, porque las aristas viven DENTRO del nodo
    origen y no hay donde declarar que dos nodos distintos apuntan al mismo
    destino con semanticas distintas.
    """
    nodos = []
    if "nodes" in datos:
        for n in datos["nodes"]:
            nodo = {
                "nombre": n["name"],
                "kind": n.get("kind", "stateless-service"),
            }
            if nodo["kind"] == "cache":
                # Un nodo `cache` no ejecuta comportamiento simulado ni llama a
                # nadie: es estado. Solo lleva su techo de memoria.
                if n.get("maxmemory"):
                    nodo["maxmemory"] = n["maxmemory"]
                nodos.append(nodo)
                continue
            # D-2.3: ya no hay `scenario`. El nodo declara un peso
            # adimensional de carga y sus umbrales; la latencia es consecuencia
            # del trabajo real contra ellos. Lo que no se declare cae al defecto
            # del chart (values.yaml -> recursos.motor).
            if "scenario" in n:
                raise SystemExit(
                    f"'{n['name']}' declara `scenario`, que se retiro en D-2.3 "
                    "(2026-09-05). Un componente no tiene estado uniforme: "
                    "declara `carga` {media,sigma} y `umbral` {cpu,en_vuelo,"
                    "deadline_ms}. Ver BITÁCORA §19.")
            carga = n.get("carga", {})
            if "media" in carga:
                nodo["carga_media"] = str(carga["media"])
            if "sigma" in carga:
                nodo["carga_sigma"] = str(carga["sigma"])
            umbral = n.get("umbral", {})
            if "cpu" in umbral:
                nodo["umbral_cpu"] = str(umbral["cpu"])
            # `cpu_requests` separado de `cpu` (que es el LIMITE). Kubernetes
            # reparte bajo contencion por requests, no por limits: declararlos
            # iguales desperdicia nodo, y dejarlos nominales (10m) hace que el
            # planificador trate al cuello como carga despreciable. El valor sale
            # del consumo MEDIDO, no de una estimacion [Detti-2023-uBench].
            if "cpu_requests" in umbral:
                nodo["umbral_cpu_req"] = str(umbral["cpu_requests"])
            if "en_vuelo" in umbral:
                nodo["max_en_vuelo"] = str(umbral["en_vuelo"])
            if "deadline_ms" in umbral:
                nodo["deadline_ms"] = str(umbral["deadline_ms"])
            if n.get("politica_dependencia"):
                nodo["politica_dependencia"] = n["politica_dependencia"]
            mem = n.get("memoria", {})
            if "residente_mb" in mem:
                nodo["residente_mb"] = str(mem["residente_mb"])
            if "toque_kb_media" in mem:
                nodo["toque_kb_media"] = str(mem["toque_kb_media"])
            if "toque_kb_sigma" in mem:
                nodo["toque_kb_sigma"] = str(mem["toque_kb_sigma"])
            red = n.get("red", {})
            if "resp_bytes_media" in red:
                nodo["resp_bytes_media"] = str(red["resp_bytes_media"])
            if "resp_bytes_sigma" in red:
                nodo["resp_bytes_sigma"] = str(red["resp_bytes_sigma"])
            nodo["downstream"] = list(n.get("downstream_calls", []))
            if n.get("fanout"):
                nodo["modo_downstream"] = n["fanout"]
            nodos.append(nodo)
    else:
        for app in datos.get("apps", []):
            nodos.append({
                "nombre": app["name"],
                "kind": "stateless-service",
                # El formato v1 traia `scenario`; se ignora a proposito
                # (D-2.3). Un manifiesto v1 se despliega con los defectos del
                # motor, no con el escenario que declaraba.
                "downstream": list(app.get("downstream_calls", [])),
            })

    # Las aristas declaradas aparte se reparten sobre sus nodos origen.
    por_nombre = {n["nombre"]: n for n in nodos}
    for e in datos.get("edges", []):
        origen = por_nombre.get(e["from"])
        if origen is None:
            raise SystemExit(f"arista con origen desconocido: {e['from']}")
        kind = e.get("kind", "sync-http")
        if kind == "sync-http":
            arista = {
                "target": e["to"],
                "path": e.get("path", f"/{e['to']}/products"),
                "probability": e.get("probability", 1.0),
            }
            # Mecanismo B: el plazo es propiedad de la ARISTA, no constante del
            # codigo. Permite un llamador impaciente y otro paciente sobre el
            # mismo destino, que es lo que da firmas distintas ante la misma
            # degradacion. Si no se declara, index.js usa 5000 ms.
            if e.get("timeout_ms"):
                arista["timeout_ms"] = e["timeout_ms"]
            origen.setdefault("downstream", []).append(arista)
        elif kind == "shared-state":
            # Un nodo solo puede compartir estado con UN nodo `cache`: si
            # necesitara dos, el efecto observable (contencion) dejaria de ser
            # atribuible a un unico recurso y el ground truth de Fase 4 se
            # volveria ambiguo. Se rechaza explicitamente en vez de silenciarlo.
            if "estado_compartido" in origen:
                raise SystemExit(f"{e['from']} declara dos aristas shared-state")
            origen["estado_compartido"] = {
                "host": e["to"],
                "port": e.get("port", 6379),
                "clave": e.get("key", "estado"),
                "ops": e.get("ops", ["incr"]),
            }
        elif kind == "async-queue":
            raise SystemExit("async-queue aun no implementado (arquitectura C)")
        else:
            raise SystemExit(f"tipo de arista desconocido: {kind}")

    # Anidamiento de plazos (2026-09-15). En la LINEA BASE, para toda arista
    # u -> v:  deadline(v) < timeout(u->v) < deadline(u).
    # Es la intencion de D-2.3 escrita en index.js ("el servicio que falla escribe
    # SU fila; el timeout del llamador solo actua cuando ni ese plazo se respeta"),
    # y estaba invertida en las 7 aristas de A y B: el llamador abortaba antes de
    # que el llamado pudiera fallar por su cuenta, y el fallo quedaba registrado
    # como `status 0` sin causa (E-21). Un llamador impaciente es el mecanismo B
    # como FALLO INYECTADO (campana `timeout-arista`), no como estado normal.
    # Aviso y no error: una campana con actuador `manifiesto` puede violarlo a
    # proposito.
    deadline = {n["nombre"]: int(n.get("deadline_ms") or 4000) for n in nodos}
    for e in datos.get("edges", []):
        if e.get("kind", "sync-http") != "sync-http":
            continue
        t = int(e.get("timeout_ms") or 5000)
        dv, du = deadline.get(e["to"], 4000), deadline.get(e["from"], 4000)
        if not (dv < t < du):
            print(f"AVISO plazos: {e['from']} -> {e['to']} timeout {t} ms fuera de "
                  f"({dv}, {du}) = (deadline destino, deadline origen): el llamador "
                  f"abortara antes de que el llamado falle por su cuenta (E-21)",
                  file=sys.stderr)

    gw = datos.get("gateway", {})
    return {
        "arquitectura": {
            "id": arq_id,
            "gateway": {
                "nombre": gw.get("nombre", gateway),
                "puerto": gw.get("puerto", 80),
            },
            "nodos": nodos,
        }
    }


def yaml_min(obj, indent=0):
    """Serializador YAML minimo: evita depender de PyYAML, igual que el resto
    de tools/banco-metrics (sin dependencias externas)."""
    pad = "  " * indent
    out = []
    if isinstance(obj, dict):
        for k, v in obj.items():
            if isinstance(v, (dict, list)) and v:
                out.append(f"{pad}{k}:")
                out.append(yaml_min(v, indent + 1))
            elif isinstance(v, (dict, list)):
                out.append(f"{pad}{k}: {'{}' if isinstance(v, dict) else '[]'}")
            else:
                out.append(f"{pad}{k}: {json.dumps(v)}")
    elif isinstance(obj, list):
        for it in obj:
            if isinstance(it, dict):
                cuerpo = yaml_min(it, indent + 1).split("\n")
                out.append(f"{pad}- {cuerpo[0].strip()}")
                out.extend(cuerpo[1:])
            else:
                out.append(f"{pad}- {json.dumps(it)}")
    return "\n".join(out)


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("manifiesto")
    ap.add_argument("--id", default="a", help="identificador de la arquitectura")
    ap.add_argument("--gateway", default="api-gateway")
    args = ap.parse_args()

    datos = json.loads(Path(args.manifiesto).read_text())
    vals = convertir(datos, args.id, args.gateway)
    print(f"# Generado desde {args.manifiesto} por manifiesto-a-values.py")
    print("# No editar a mano: regenerar tras cualquier cambio del manifiesto.")
    print(yaml_min(vals))
    return 0


if __name__ == "__main__":
    sys.exit(main())
