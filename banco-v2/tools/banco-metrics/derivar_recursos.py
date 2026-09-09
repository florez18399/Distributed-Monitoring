#!/usr/bin/env python3
"""Deriva requests/limits de Kubernetes a partir de una corrida de banco-metrics.

    python3 derivar_recursos.py corridas/<corrida>.jsonl [--md]

Politica (documentada en docs/plan-trabajo/artefactos-fase3/dimensionamiento-recursos.md):
  requests.memory = p95 observado * 1.10, redondeado a 16 Mi (minimo 32 Mi)
  limits.memory   = maximo observado * 1.50, redondeado a 32 Mi (minimo 64 Mi)
  requests.cpu    = media observada en milicores (1% de un nucleo = 10m), redondeada a 10m
  limits.cpu      = no se emite a proposito: la cuota CFS frena el contenedor y anade
                    latencia de cola indistinguible de una latencia inyectada.

Los pods identicos se agrupan por plantilla, no por contenedor: los 12 <app>-core
comparten un solo par de valores, igual que los Envoy y los Fluent Bit.

Volver a ejecutarlo tras una corrida bajo carga de experimento (no nominal) sustituye
las cifras de partida por las definitivas.
"""
import argparse, collections, json, math, re, statistics as st

MIB = 1048576.0


def p95(valores):
    v = sorted(valores)
    return v[min(len(v) - 1, int(round(0.95 * (len(v) - 1))))]


def plantilla(nombre, rol):
    """Nombre de la plantilla de pod a la que pertenece un contenedor."""
    fijos = {"app-core": "<app>-core", "envoy-sidecar": "<app>-envoy",
             "fluent-bit": "<app>-fluentbit", "nginx-gateway": "api-gateway"}
    if rol in fijos:
        return fijos[rol]
    if nombre.startswith("trino-worker"):
        return "trino-worker"
    return re.sub(r"^zone\d+-", "", nombre)


def cargar(ruta):
    grupos = collections.defaultdict(lambda: {"n": 0, "mem": [], "cpu": [], "lim": set()})
    n_muestras = 0
    with open(ruta, encoding="utf-8") as fh:
        for linea in fh:
            if not linea.strip():
                continue
            muestra = json.loads(linea)
            n_muestras += 1
            for c in muestra["docker"]["containers"]:
                g = grupos[plantilla(c["name"], c["role"])]
                g["mem"].append(c["mem_bytes"])
                g["cpu"].append(c["cpu_pct"])
                g["lim"].add(c["mem_limit_bytes"])
                if n_muestras == 1:
                    g["n"] += 1
    return grupos, n_muestras


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("jsonl")
    ap.add_argument("--md", action="store_true", help="salida en tabla Markdown")
    args = ap.parse_args()

    grupos, n_muestras = cargar(args.jsonl)
    r16 = lambda m: max(32, int(math.ceil(m / 16.0)) * 16)
    r32 = lambda m: max(64, int(math.ceil(m / 32.0)) * 32)

    filas, tot_req, tot_lim, tot_cpu, tot_pods = [], 0, 0, 0, 0
    for nombre, g in sorted(grupos.items(), key=lambda kv: -max(kv[1]["mem"]) * kv[1]["n"]):
        p, mx = p95(g["mem"]) / MIB, max(g["mem"]) / MIB
        cpu_medio, cpu_max = st.mean(g["cpu"]), max(g["cpu"])
        req, lim = r16(p * 1.10), r32(mx * 1.50)
        cpu_req = max(10, int(math.ceil(cpu_medio * 10 / 10.0)) * 10)
        # Un maximo que toca el limite no revela la necesidad, solo el techo impuesto.
        saturado = any(l and mx >= (l / MIB) * 0.95 for l in g["lim"])
        tot_req += req * g["n"]; tot_lim += lim * g["n"]
        tot_cpu += cpu_req * g["n"]; tot_pods += g["n"]
        filas.append((nombre, g["n"], p, mx, g["lim"], req, lim, cpu_req,
                      cpu_medio, cpu_max, saturado))

    if args.md:
        print(f"<!-- {args.jsonl} · {n_muestras} muestras -->")
        print("| plantilla de pod | réplicas | mem p95 | mem máx | límite v1 | "
              "**requests.memory** | **limits.memory** | **requests.cpu** | cpu media / máx |")
        print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
        for f in filas:
            n, reps, p, mx, lims, req, lim, cpu, cm, cx, sat = f
            lv = ", ".join(f"{l/MIB:.0f}Mi" if l else "—" for l in sorted(lims))
            print(f"| `{n}`{' ⚠️' if sat else ''} | {reps} | {p:.0f} Mi | {mx:.0f} Mi | {lv} | "
                  f"**{req} Mi** | **{lim} Mi** | {cpu}m | {cm:.1f}% / {cx:.1f}% |")
        print(f"| **TOTAL** | **{tot_pods}** | | | | **{tot_req} Mi ({tot_req/1024:.2f} GiB)** | "
              f"**{tot_lim} Mi ({tot_lim/1024:.2f} GiB)** | **{tot_cpu}m ({tot_cpu/1000:.2f} cores)** | |")
    else:
        print(f"{args.jsonl} · {n_muestras} muestras · {tot_pods} pods")
        print(f"{'plantilla':26} {'n':>3} {'p95':>8} {'max':>8} {'REQ':>7} {'LIM':>7} {'cpu':>6}")
        for f in filas:
            n, reps, p, mx, lims, req, lim, cpu, cm, cx, sat = f
            print(f"{n:26} {reps:3d} {p:7.0f}M {mx:7.0f}M {req:6d}M {lim:6d}M {cpu:5d}m"
                  f"{'  <- saturado' if sat else ''}")
        print(f"\nrequests: {tot_req} Mi ({tot_req/1024:.2f} GiB) y {tot_cpu}m "
              f"({tot_cpu/1000:.2f} cores) · limits: {tot_lim/1024:.2f} GiB")
    print()
    print("limits.cpu se omite a proposito (ver docstring).", flush=True)


if __name__ == "__main__":
    main()
