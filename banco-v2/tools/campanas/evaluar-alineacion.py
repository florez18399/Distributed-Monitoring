#!/usr/bin/env python3
"""T-219 — evaluador de alineacion de campanas entre arquitecturas.

    tools/campanas/evaluar-alineacion.py                      # todo el conjunto
    tools/campanas/evaluar-alineacion.py --informe inf.md      # ademas lo archiva

POR QUE EXISTE (R-6). El usuario decidio el 2026-10-04 que las campanas nombren
nodos EXPLICITOS por arquitectura, sin resolutor de roles. Se gana transparencia
—lo que la campana golpea esta escrito— y se asume un riesgo: nada garantiza que
`c-0NN-a` y `c-0NN-b` produzcan EL MISMO FENOMENO. Si no lo producen, el bloque de
P-15 queda incompleto sin que nadie lo note y la agregacion por rangos entre
arquitecturas (que es como la Fase 7 agrega) deja de ser valida.

Y el riesgo mayor NO es el objetivo sino la INTENSIDAD: 250 ms de latencia sobre
un nodo cuyo p50 es 20 ms es catastrofico, y sobre uno de 800 ms es invisible.
Un parametro absoluto no es portable entre arquitecturas, por mucho que el nodo
elegido sea el correcto.

QUE COMPRUEBA:
  A. cobertura  — cada mecanismo del catalogo definido en TODAS las arquitecturas
  B. roles      — los objetivos del mismo mecanismo ocupan papeles equivalentes
  C. intensidad — los parametros son comparables en unidades del propio nodo
  D. informe    — se archiva junto al dataset, para que un lector futuro sepa
                  que se comparo contra que

NO toca el banco: solo lee manifiestos y descriptores.
"""
import argparse, collections, glob, json, os, sys

RAIZ = os.path.dirname(os.path.abspath(__file__))
ARQS = os.path.normpath(os.path.join(RAIZ, "..", "..", "k8s", "arquitecturas"))

# Parametros cuyo valor absoluto NO es comparable entre arquitecturas: hay que
# leerlos en unidades del nodo. El divisor dice contra que se normalizan.
RELATIVOS = {
    "red.latencia_ms":     "deadline",
    "red.jitter_ms":       "deadline",
    "http.delay_ms":       "deadline",
    "reloj.desfase_ms":    "deadline",
    "umbral.deadline_ms":  "deadline",
    "carga.media":         "carga",
    "memoria.residente_mb": "memoria",
}


def manifiestos():
    out = {}
    for f in sorted(glob.glob(os.path.join(ARQS, "arq-*.json"))):
        m = json.load(open(f))
        out[m["id"]] = m
    return out


def roles(arq, nodo):
    N = {n["name"]: n for n in arq["nodes"]}
    if nodo not in N:
        return "desconocido"
    if N[nodo].get("kind", "stateless-service") != "stateless-service":
        return "con-estado"
    sal, ent = collections.defaultdict(list), collections.defaultdict(list)
    for e in arq["edges"]:
        if e.get("kind", "sync-http") != "sync-http":
            continue
        sal[e["from"]].append(e); ent[e["to"]].append(e)
    entrada = [n for n in N if n not in ent and
               N[n].get("kind", "stateless-service") == "stateless-service"]
    llega = {n: (1.0 if n in entrada else 0.0) for n in N}
    for _ in range(len(N) + 2):
        nv = {n: (1.0 if n in entrada else 0.0) for n in N}
        for e in arq["edges"]:
            if e.get("kind", "sync-http") == "sync-http":
                nv[e["to"]] += llega[e["from"]] * e["probability"]
        llega = nv
    def dem(n):
        c = (N[n].get("carga") or {}).get("media")
        cpu = (N[n].get("umbral") or {}).get("cpu")
        return c * llega[n] / int(str(cpu).rstrip("m")) * 1000 if c and cpu else 0.0
    cuello = max(N, key=dem)
    r = []
    if nodo in entrada: r.append("entrada")
    if nodo not in sal: r.append("hoja")
    if nodo not in entrada and nodo in sal: r.append("intermedio")
    if len(sal[nodo]) > 1: r.append("divergencia")
    if len(ent[nodo]) > 1: r.append("convergencia")
    if nodo == cuello: r.append("cuello")
    return "+".join(r) or "sin-rol"


def referencia(arq, nodo, clase):
    """Valor del nodo contra el que se normaliza un parametro absoluto."""
    N = {n["name"]: n for n in arq["nodes"]}
    if nodo not in N:
        return None
    n = N[nodo]
    if clase == "deadline":
        return (n.get("umbral") or {}).get("deadline_ms")
    if clase == "carga":
        return (n.get("carga") or {}).get("media")
    if clase == "memoria":
        return (n.get("memoria") or {}).get("residente_mb")
    return None


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dir", default=os.path.join(RAIZ, "campanas"))
    ap.add_argument("--informe", default=None, help="archiva el informe en Markdown")
    ap.add_argument("--umbral-dispersion", type=float, default=1.5,
                    help="cociente max/min tolerado de una intensidad normalizada")
    a = ap.parse_args()

    arqs = manifiestos()
    camps = []
    for f in sorted(glob.glob(os.path.join(a.dir, "*.json"))):
        try:
            camps.append((os.path.basename(f), json.load(open(f))))
        except Exception as e:
            print("ILEGIBLE %s: %s" % (f, e)); return 2

    # mecanismo -> zona -> [(campana, evento, nodo, rol, parametros)]
    idx = collections.defaultdict(lambda: collections.defaultdict(list))
    for nombre, c in camps:
        z = c["arquitectura"]
        for ev in c["eventos"]:
            if ev["etiqueta"] == "normal":
                continue                      # el control negativo no es un fallo
            o = ev["objetivo"]
            nodo = o.get("nodo") or "%s->%s" % (o["arista"]["de"], o["arista"]["a"])
            base = o.get("nodo") or o["arista"]["de"]
            rol = roles(arqs[z], base) if z in arqs else "arq-desconocida"
            idx[ev["mecanismo"]][z].append((c["campana"], ev["id"], nodo, rol,
                                            ev.get("parametros", {})))

    zonas = sorted(arqs)
    lineas, fallos, estructurales, avisos = [], 0, 0, 0
    lineas.append("# Informe de alineacion de campanas (T-219)\n")
    lineas.append("Arquitecturas: %s · campanas: %d · mecanismos usados: %d\n"
                  % (", ".join(zonas), len(camps), len(idx)))

    # --- A. cobertura --------------------------------------------------------
    lineas.append("\n## A. Cobertura por mecanismo\n")
    lineas.append("| mecanismo | " + " | ".join(zonas) + " | veredicto |")
    lineas.append("|---|" + "---|" * (len(zonas) + 1))
    for mec in sorted(idx):
        presentes = [("si" if idx[mec].get(z) else "**NO**") for z in zonas]
        falta = [z for z in zonas if not idx[mec].get(z)]
        if falta:
            fallos += 1
            v = "**INCOMPLETO** — falta en %s" % ", ".join(falta)
        else:
            v = "completo"
        lineas.append("| `%s` | %s | %s |" % (mec, " | ".join(presentes), v))

    # --- B. roles ------------------------------------------------------------
    lineas.append("\n## B. Papeles de los objetivos\n")
    lineas.append("| mecanismo | roles por arquitectura | veredicto |")
    lineas.append("|---|---|---|")
    for mec in sorted(idx):
        por_zona = {z: sorted({r for _, _, _, r, _ in idx[mec][z]}) for z in zonas if idx[mec].get(z)}
        conj = {tuple(v) for v in por_zona.values()}
        txt = " · ".join("%s=%s" % (z, "/".join(v)) for z, v in sorted(por_zona.items()))
        if len(conj) > 1:
            # "Elegiste mal" y "no hay alternativa" son cosas distintas. Si la
            # arquitectura desviada NO tiene ningun nodo con el papel mayoritario,
            # la desalineacion la impone su topologia — y la topologia es justo lo
            # que el eje de complejidad mide, asi que no se puede "arreglar" sin
            # borrar la diferencia entre arquitecturas.
            modal = collections.Counter(tuple(v) for v in por_zona.values()).most_common(1)[0][0]
            forzadas, evitables = [], []
            for z, v in sorted(por_zona.items()):
                if tuple(v) == modal:
                    continue
                hay = any(roles(arqs[z], n["name"]).split("+") == list(modal)
                          for n in arqs[z]["nodes"]
                          if n.get("kind", "stateless-service") == "stateless-service")
                (evitables if hay else forzadas).append(z)
            if evitables:
                fallos += 1
                v = "**DESALINEADO EVITABLE** — %s tiene un nodo con el papel mayoritario" % ", ".join(evitables)
            else:
                estructurales += 1
                v = "desalineado **estructural** (%s: su topologia no admite `%s`)" % (
                    ", ".join(forzadas), "/".join(modal))
        else:
            v = "alineado"
        lineas.append("| `%s` | %s | %s |" % (mec, txt, v))

    # --- C. intensidad -------------------------------------------------------
    lineas.append("\n## C. Intensidades en unidades del propio nodo\n")
    lineas.append("Un valor absoluto igual en dos arquitecturas **no** es el mismo "
                  "estimulo. Se normaliza contra la referencia del nodo objetivo y se "
                  "reporta la dispersion; por encima de %.2fx el fenomeno no es el mismo.\n"
                  % a.umbral_dispersion)
    lineas.append("| mecanismo · parametro | normalizado por arquitectura | disp. | veredicto |")
    lineas.append("|---|---|--:|---|")
    for mec in sorted(idx):
        pares = collections.defaultdict(dict)
        for z in zonas:
            for _, _, nodo, _, par in idx[mec].get(z, []):
                for p, salto in par.items():
                    if p not in RELATIVOS:
                        continue
                    val = salto.get("a")
                    ref = referencia(arqs[z], nodo.split("->")[0], RELATIVOS[p])
                    if isinstance(val, (int, float)) and isinstance(ref, (int, float)) and ref:
                        pares[p][z] = val / float(ref)
        for p, porz in sorted(pares.items()):
            if len(porz) < 2:
                continue
            vals = list(porz.values())
            disp = max(vals) / min(vals) if min(vals) > 0 else float("inf")
            txt = " · ".join("%s=%.3f" % (z, v) for z, v in sorted(porz.items()))
            if disp > a.umbral_dispersion:
                avisos += 1
                v = "**NO COMPARABLE** (%.2fx)" % disp
            else:
                v = "comparable"
            lineas.append("| `%s` · `%s` | %s | %.2fx | %s |" % (mec, p, txt, disp, v))

    lineas.append("\n## Veredicto\n")
    lineas.append("- fallos de alineacion: **%d**" % fallos)
    lineas.append("- desalineaciones estructurales (declaradas, no corregibles): **%d**"
                  % estructurales)
    lineas.append("- avisos de intensidad (parametro no comparable entre arquitecturas): **%d**"
                  % avisos)
    lineas.append("\n> Un fallo de alineacion significa que el bloque de P-15 esta "
                  "incompleto: ese mecanismo no puede entrar en la agregacion por "
                  "rangos entre arquitecturas.")

    salida = "\n".join(lineas)
    print(salida)
    if a.informe:
        open(a.informe, "w").write(salida + "\n")
        print("\ninforme archivado en %s" % a.informe, file=sys.stderr)
    return 1 if fallos else 0


if __name__ == "__main__":
    sys.exit(main())
