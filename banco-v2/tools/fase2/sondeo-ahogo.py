#!/usr/bin/env python3
"""T-229 — ahogo de cuota CFS medido en los 25 nodos, por DELTAS.

    tools/fase2/sondeo-ahogo.py                 # dos muestras separadas 60 s
    tools/fase2/sondeo-ahogo.py --espera 300    # ventana mas larga
    tools/fase2/sondeo-ahogo.py --json

QUE MIDE. `cpu.stat` del cgroup de cada contenedor `core`:
    nr_periods       periodos en que el cgroup estuvo ejecutable
    nr_throttled     de esos, en cuantos se agoto la cuota
    throttled_usec   tiempo total que estuvo frenado
y `cpu.max` da la cuota `q` y el periodo `P`. Son acumulados desde que arranco
el pod, asi que se toman DOS muestras y se restan: un pod reiniciado hace 3 min
y otro de 3 dias no son comparables por sus totales.

QUE CONTRASTA, Y UN ERROR QUE ESTA VERSION CORRIGE. La primera version exigia que
`throttled_usec / nr_throttled` valiera `P - q`, el termino de espera de N3. Esta
MAL: `P - q` es la espera de una peticion que agota la cuota EXACTAMENTE al llegar
al ms `q` del periodo. La cuota se puede agotar mas tarde —si el trabajo llego
troceado o compartido con el servidor HTTP—, y entonces la espera es `P - t` con
`t >= q`. Luego **`P - q` es una COTA SUPERIOR**, no la media, y N3 ya promedia
sobre la fase de llegada: el contraste correcto es ratio <= 1, no ratio == 1.
Un ratio > 1 con muestra suficiente SI seria una anomalia que explicar.

Y SEPARA LOS DOS REGIMENES de D-2.7:
  (i)  W > q   una SOLA peticion no cabe en la cuota del periodo -> se ahoga sin
               necesidad de contencion. Barato en CPU del host.
  (ii) demanda agregada > q   varias peticiones concurrentes mas el servidor HTTP
               y las sondas superan la cuota aunque cada una quepa. Es contencion.
El regimen se deduce del signo de `W - q`: si un nodo con W < q se ahoga, el
ahogo es (ii) por construccion, y eso NO lo predice N3.
"""
import argparse, json, re, subprocess, sys, time, os

RAIZ = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
ARQS = os.path.join(RAIZ, "k8s", "arquitecturas")
UNIDAD = 10.0     # ms de CPU por unidad (T-228)


def kc(*a):
    r = subprocess.run(["kubectl", *a], capture_output=True, text=True)
    return r.stdout.strip() if r.returncode == 0 else ""


def nodos_declarados():
    """(zona, nodo) -> (carga.media, umbral.cpu en miliCPU)."""
    out = {}
    for f in sorted(os.listdir(ARQS)):
        if not f.startswith("arq-") or not f.endswith(".json"):
            continue
        d = json.load(open(os.path.join(ARQS, f), encoding="utf-8"))
        for n in d["nodes"]:
            c, u = n.get("carga"), n.get("umbral")
            if not c or not u:
                continue
            out[(d["id"], n["name"])] = (c["media"], int(str(u["cpu"]).rstrip("m")))
    return out


def muestra(zona, nodo):
    ns = "arq-" + zona
    st = kc("exec", "-n", ns, "deploy/" + nodo, "-c", "core", "--", "cat", "/sys/fs/cgroup/cpu.stat")
    mx = kc("exec", "-n", ns, "deploy/" + nodo, "-c", "core", "--", "cat", "/sys/fs/cgroup/cpu.max")
    if not st or not mx:
        return None
    v = dict(re.findall(r"(\w[\w.]*)\s+(-?\d+)", st))
    q_us, p_us = mx.split()
    return {
        "per": int(v.get("nr_periods", 0)), "thr": int(v.get("nr_throttled", 0)),
        "thr_us": int(v.get("throttled_usec", 0)), "uso_us": int(v.get("usage_usec", 0)),
        "q_ms": None if q_us == "max" else int(q_us) / 1000.0, "P_ms": int(p_us) / 1000.0,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--espera", type=int, default=60, help="segundos entre las dos muestras")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()

    decl = nodos_declarados()
    if not decl:
        sys.exit("no leo los manifiestos en " + ARQS)

    print("muestra 1 de %d nodos..." % len(decl), file=sys.stderr)
    m1 = {k: muestra(*k) for k in decl}
    time.sleep(a.espera)
    print("muestra 2 (%d s despues)..." % a.espera, file=sys.stderr)
    m2 = {k: muestra(*k) for k in decl}

    filas = []
    for k, (media, cpu_m) in sorted(decl.items()):
        s1, s2 = m1.get(k), m2.get(k)
        if not s1 or not s2 or s2["q_ms"] is None:
            continue
        per = s2["per"] - s1["per"]
        thr = s2["thr"] - s1["thr"]
        thr_ms = (s2["thr_us"] - s1["thr_us"]) / 1000.0
        uso_ms = (s2["uso_us"] - s1["uso_us"]) / 1000.0
        q, P = s2["q_ms"], s2["P_ms"]
        W = media * UNIDAD
        filas.append({
            "zona": k[0], "nodo": k[1], "W_ms": W, "q_ms": q, "P_ms": P,
            "limite_u": cpu_m / 100.0, "servicio_u": media, "k": (cpu_m / 100.0) / media,
            "periodos": per, "ahogados": thr,
            "tasa_ahogo_pct": 100.0 * thr / per if per else None,
            "espera_media_ms": thr_ms / thr if thr else None,
            "P_menos_q_ms": P - q,
            "ocupacion_pct": 100.0 * uso_ms / (per * q) if per and q else None,
            "regimen": "(i) W>q" if W > q else "(ii) agregado",
        })

    if a.json:
        print(json.dumps(filas, indent=1, ensure_ascii=False))
        return 0

    print("\nT-229 · AHOGO DE CUOTA, ventana de %d s  (unidad = %g ms, T-228)\n" % (a.espera, UNIDAD))
    print("%-3s %-14s %6s %5s %5s %6s %7s %7s %8s %9s %s"
          % ("arq", "nodo", "W ms", "q ms", "k", "per", "ahogad", "%ahogo",
             "espera", "ocup %", "regimen"))
    for f in filas:
        print("%-3s %-14s %6.1f %5.0f %5.2f %6d %7d %6.1f%% %7s %8s  %s"
              % (f["zona"], f["nodo"], f["W_ms"], f["q_ms"], f["k"], f["periodos"], f["ahogados"],
                 f["tasa_ahogo_pct"] or 0,
                 "-" if f["espera_media_ms"] is None else "%.0f ms" % f["espera_media_ms"],
                 "-" if f["ocupacion_pct"] is None else "%.1f" % f["ocupacion_pct"],
                 f["regimen"]))

    # Contraste con N3: la espera por ahogo tiene que ser ~ P - q.
    con = [f for f in filas if f["espera_media_ms"] and f["ahogados"] >= 10]
    print("\nCONTRASTE CON N3 — `P - q` es COTA SUPERIOR de la espera por ahogo")
    print("  (se piden >= 10 periodos ahogados por nodo: con 1 o 2 la media no dice nada)")
    if con:
        r = [f["espera_media_ms"] / f["P_menos_q_ms"] for f in con]
        viol = [f for f, x in zip(con, r) if x > 1.0]
        print("  nodos con muestra: %d de %d · ratio espera/(P-q): medio %.2f · rango %.2f a %.2f"
              % (len(con), len(filas), sum(r) / len(r), min(r), max(r)))
        print("  la cota se respeta en %d de %d%s" % (len(con) - len(viol), len(con),
              "" if not viol else " — VIOLADA en " + ", ".join(
                  "%s/%s" % (f["zona"], f["nodo"]) for f in viol)))
        print("  lectura: la cuota no se agota en el ms `q` sino mas tarde, asi que la espera real")
        print("  es una fraccion de la cota. Es coherente con N3 promediado, no con N3 alineado al borde.")
    else:
        print("  ningun nodo acumulo 10 periodos ahogados en la ventana: alargar --espera.")
    # Los dos regimenes.
    ii = [f for f in filas if f["regimen"].startswith("(ii)") and (f["ahogados"] or 0) > 0]
    if ii:
        print("\nNODOS AHOGADOS CON W < q — el ahogo NO es de una sola peticion, es agregado,")
        print("y eso N3 no lo predice: %s" % ", ".join("%s/%s" % (f["zona"], f["nodo"]) for f in ii))
    return 0


if __name__ == "__main__":
    sys.exit(main())
