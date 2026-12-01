#!/usr/bin/env python3
"""T-229 — el SUELO PRACTICO de `umbral.cpu` para un nodo del banco.

    tools/fase2/suelo-cpu.py --zona d --nodo archive-d
    tools/fase2/suelo-cpu.py --zona d --nodo archive-d --escalones 100,50,30,20,15,10

QUE DECIDE. E-50 dejo dos ramas para subir la ocupacion y ninguna gratis: subir la
demanda x11, o bajar los limites hasta ~21m por nodo. La segunda solo existe si un
proceso Node con sondas HTTP puede vivir con ese techo. Esta herramienta lo mide
bajando el techo por escalones hasta que el pod deja de poder estar LISTO.

QUE OBSERVA en cada escalon, tras recrear el pod:
  - si llega a Ready, y en cuanto tiempo
  - reinicios (la sonda de vitalidad mata el contenedor a los 3 fallos de 1 s)
  - latencia de la sonda `/api/health`, medida desde dentro del cluster
  - ahogo de cuota del escalon (nr_throttled / nr_periods)

AVISO DE HOMOGENEIDAD (E-17). Mientras dura, ESE nodo no es comparable con sus
homologos de las otras arquitecturas. La herramienta restaura el techo al salir,
incluso si falla, y la ventana queda impresa para anotarla en el artefacto.
"""
import argparse, json, re, subprocess, sys, time


def kc(*a, **kw):
    r = subprocess.run(["kubectl", *a], capture_output=True, text=True)
    return r.stdout.strip() if r.returncode == 0 else ("" if kw.get("quiet") else "ERR:" + r.stderr.strip()[:200])


def pon_techo(ns, dep, lim_m, req_m):
    patch = {"spec": {"template": {"spec": {"containers": [
        {"name": "core", "resources": {
            "limits": {"cpu": "%dm" % lim_m}, "requests": {"cpu": "%dm" % req_m}}}]}}}}
    return kc("patch", "deploy", dep, "-n", ns, "--type", "strategic", "-p", json.dumps(patch))


def estado(ns, dep):
    # La etiqueta del chart es `nodo=<nombre>`, NO `app=<nombre>`: con `app` el
    # selector no devuelve nada y la herramienta daba "no esta listo" para todos
    # los escalones, incluido uno que el pod sostenia de sobra.
    j = kc("get", "pods", "-n", ns, "-l", "nodo=" + dep, "-o", "json", quiet=True)
    if not j:
        return None
    pods = [p for p in json.loads(j)["items"] if not p["metadata"].get("deletionTimestamp")]
    if not pods:
        return None
    p = sorted(pods, key=lambda x: x["metadata"]["creationTimestamp"])[-1]
    cs = [c for c in p["status"].get("containerStatuses", []) if c["name"] == "core"]
    return {
        "pod": p["metadata"]["name"],
        "ready": bool(cs and cs[0]["ready"]),
        "restarts": cs[0]["restartCount"] if cs else 0,
        "fase": p["status"]["phase"],
    }


def sonda_ms(ns, dep, ruta):
    """Latencia de la sonda, medida DESDE DENTRO del pod para no medir la red."""
    out = kc("exec", "-n", ns, "deploy/" + dep, "-c", "core", "--", "node", "-e", """
const http=require('http');const t=process.hrtime.bigint();
http.get('http://127.0.0.1:8081%s',r=>{r.resume();r.on('end',()=>{
  console.log(String(Number(process.hrtime.bigint()-t)/1e6), r.statusCode);});})
 .on('error',e=>console.log('-1', e.code));
""" % ruta, quiet=True)
    m = re.match(r"([\d.-]+)\s+(\S+)", out or "")
    return (float(m.group(1)), m.group(2)) if m else (None, "?")


def ahogo(ns, dep):
    st = kc("exec", "-n", ns, "deploy/" + dep, "-c", "core", "--", "cat", "/sys/fs/cgroup/cpu.stat", quiet=True)
    v = dict(re.findall(r"(\w[\w.]*)\s+(-?\d+)", st or ""))
    return int(v.get("nr_periods", 0)), int(v.get("nr_throttled", 0))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--zona", required=True)
    ap.add_argument("--nodo", required=True)
    ap.add_argument("--escalones", default="100,50,30,20,15,10,5")
    ap.add_argument("--espera", type=int, default=50, help="s de observacion por escalon")
    ap.add_argument("--techo-original", default="200m")
    a = ap.parse_args()
    ns, dep = "arq-" + a.zona, a.nodo
    ruta = "/%s/api/health" % dep

    orig = kc("get", "deploy", dep, "-n", ns, "-o",
              "jsonpath={range .spec.template.spec.containers[?(@.name=='core')]}"
              "{.resources.limits.cpu}/{.resources.requests.cpu}{end}")
    print("T-229 · suelo practico de umbral.cpu en %s/%s" % (ns, dep))
    print("techo/reserva originales: %s · ventana abierta: %s\n"
          % (orig, time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())))
    print("%6s %6s %7s %9s %9s %8s %9s" % ("techo", "reserva", "listo", "t_listo", "reinicios",
                                           "sonda", "%ahogo"))
    filas, suelo = [], None
    try:
        for lim in [int(x) for x in a.escalones.split(",")]:
            req = min(10, max(1, lim // 2))
            r = pon_techo(ns, dep, lim, req)
            if r.startswith("ERR"):
                print("%6dm %6dm   patch rechazado: %s" % (lim, req, r[:80])); break
            t0 = time.time()
            listo, t_listo, st = False, None, None
            while time.time() - t0 < a.espera:
                st = estado(ns, dep)
                if st and st["ready"]:
                    listo, t_listo = True, time.time() - t0
                    break
                time.sleep(2)
            if listo:
                time.sleep(max(0, a.espera - (t_listo or 0)))   # observar ya listo
            p0, h0 = ahogo(ns, dep)
            ms, code = sonda_ms(ns, dep, ruta)
            st = estado(ns, dep) or {}
            p1, h1 = ahogo(ns, dep)
            tasa = 100.0 * (h1 - h0) / (p1 - p0) if p1 > p0 else (100.0 * h1 / p1 if p1 else 0)
            print("%6dm %6dm %7s %9s %9s %8s %8.1f%%"
                  % (lim, req, "si" if st.get("ready") else "NO",
                     "-" if t_listo is None else "%.0f s" % t_listo,
                     st.get("restarts", "?"),
                     "-" if ms is None else ("%.0f ms" % ms if ms >= 0 else "fallo"), tasa))
            filas.append({"techo_m": lim, "listo": bool(st.get("ready")), "sonda_ms": ms,
                          "reinicios": st.get("restarts"), "tasa_ahogo_pct": tasa})
            if not st.get("ready") or (ms is not None and ms < 0) or (ms or 0) > 1000:
                suelo = lim
                print("\n>> SUELO ALCANZADO en %dm: el pod no sostiene sonda+servicio." % lim)
                break
    finally:
        lim_o, req_o = (orig.split("/") + ["", ""])[:2]
        print("\n>> restaurando %s/%s" % (lim_o or a.techo_original, req_o or "60m"))
        pon_techo(ns, dep, int(str(lim_o or a.techo_original).rstrip("m")),
                  int(str(req_o or "60m").rstrip("m")))
        for _ in range(30):
            st = estado(ns, dep)
            if st and st["ready"]:
                print(">> %s LISTO de nuevo (%s) · ventana cerrada: %s"
                      % (dep, st["pod"], time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())))
                break
            time.sleep(3)
        else:
            print(">> ATENCION: %s no volvio a Ready. Arreglar con "
                  "`helm upgrade` de arq-%s antes de seguir." % (dep, a.zona))
    if filas:
        ok = [f["techo_m"] for f in filas if f["listo"] and (f["sonda_ms"] or 0) >= 0]
        print("\nResultado: ultimo techo viable %s · primer techo inviable %s"
              % (("%dm" % min(ok)) if ok else "ninguno", ("%dm" % suelo) if suelo else "ninguno probado"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
