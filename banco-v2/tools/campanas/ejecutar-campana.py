#!/usr/bin/env python3
"""Ejecutor de campanas de fallos — T-215 y T-216 (2026-09-15).

    ejecutar-campana.py ejemplos/c-010-b-contencion-inventory.json --dry-run
    ejecutar-campana.py ejemplos/c-010-b-contencion-inventory.json            # ejecuta

Cierra el hueco que el validador anunciaba en cada corrida: existia el lenguaje
para declarar una campana (T-210) y nadie que la ejecutara.

UNA CAMPANA ES GROUND TRUTH ANTES QUE ORDEN. Por eso el ejecutor hace tres cosas
con el mismo evento, en este orden:
  1. escribe en `banco.campanas` lo que VA a pasar (estado 'en-curso'), con el
     instante real de reloj;
  2. lo realiza con su actuador;
  3. al terminar, reescribe la fila con el fin real (estado 'hecho' o 'fallido')
     y crea la anotacion en Grafana (tablero 6.2).
Si el paso 2 falla, la fila queda 'fallido': un evento declarado que no se
inyecto NO puede etiquetar ventanas como anomalas.

Actuadores:
  endpoint-admin  POST a 127.0.0.1:8082 dentro del pod (`kubectl exec`), fuera de
                  Envoy: las ordenes no escriben filas de traza. Rampa por pasos.
  chaos-mesh      CRD con `duration`; se borra al terminar. Sin rampa: la subida
                  se aplica a intensidad de meseta y se avisa.
Eventos con etiqueta `normal` NO se inyectan: solo se registran (control negativo).

Pase lo que pase (error, Ctrl-C), al salir se borran los CRD creados y se
restauran las perillas tocadas, salvo las de `configuration-drift`, que por
definicion no se revierten.
"""
import argparse
import importlib.util
import json
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone

AQUI = os.path.dirname(os.path.abspath(__file__))
_spec = importlib.util.spec_from_file_location("validar_campana", os.path.join(AQUI, "validar-campana.py"))
validar_campana = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(validar_campana)

KUBECONFIG = os.environ.get("KUBECONFIG", "/etc/rancher/k3s/k3s.yaml")
GRAFANA = os.environ.get("GRAFANA_URL", "http://localhost/grafana")
GRAFANA_AUTH = os.environ.get("GRAFANA_AUTH", "admin:admin")
ADMIN = "http://127.0.0.1:8082"

DDL_CAMPANAS = """
CREATE TABLE IF NOT EXISTS banco.campanas
(
  campana       String,
  evento        String,
  repeticion    UInt16,
  zona          LowCardinality(String),
  objetivo_tipo LowCardinality(String),
  objetivo      String,
  mecanismo     LowCardinality(String),
  actuador      LowCardinality(String),
  etiqueta      LowCardinality(String),
  intensidad    Float32,
  parametros    String,
  ini_plan      DateTime64(3),
  fin_plan      DateTime64(3),
  ini_real      DateTime64(3),
  fin_real      Nullable(DateTime64(3)),
  estado        LowCardinality(String),
  detalle       String,
  -- Anadidas el 2026-10-05. Las cuatro existen porque sin ellas el ground truth
  -- no se puede auditar DESPUES, y un ground truth no auditable no sirve como
  -- etiqueta para la Fase 7.
  --
  -- rol_objetivo: el papel DERIVADO del nodo al que se apunto. El usuario decidio
  --   (R-6) que las campanas nombren nodos explicitos por arquitectura; sin
  --   registrar que ROL jugaba ese nodo, nadie puede comprobar despues si
  --   `c-0NN-a` y `c-0NN-b` golpearon papeles equivalentes. Es el insumo de T-219.
  -- intensidad_final / convergio: en lazo cerrado el estimulo NO se declara, se
  --   alcanza. Sin el valor final no se puede reportar que recibio cada
  --   arquitectura, y sin `convergio` no se distingue una campana lograda de una
  --   que se rindio en el tope — que no son el mismo experimento.
  -- fase_ciclo: la RTA de D-B establece la fase del ciclo como covariable, y P-13
  --   exige estratificar las instancias entre pico y valle. Sin registrarla aqui,
  --   esa estratificacion no es verificable.
  -- fase_ciclo_fin (T-230, 2026-11-10): la fase al CERRAR el segmento. Un escalar
  --   no describe un barrido: con aceleracion 150 una campana de 1800 s cruza 12 h
  --   simuladas, asi que el control y la meseta caen en fases distintas. Sin los
  --   dos extremos no hay forma de comprobar A POSTERIORI si el confusor de fase
  --   actuo, ni de aplicar F5/F6 (control por fase homologa) sobre el corpus ya
  --   capturado. Los dos son `dia:hora` del reloj simulado.
  rol_objetivo     String,
  intensidad_final Nullable(Float32),
  convergio        Nullable(UInt8),
  fase_ciclo       String,
  fase_ciclo_fin   String,
  version       UInt64
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (zona, campana, evento, repeticion)
"""


def ahora():
    return time.time()


def fase_simulada(banco, zona, dry_run=False):
    """`dia:hora` del reloj simulado AHORA, leido de `banco.reloj`.

    T-230: se llama al abrir Y al cerrar cada segmento. Devuelve "" si no hay
    reloj que leer, nunca revienta: una campana no se detiene por no poder
    anotar su covariable, pero la fila lo deja en blanco y eso se ve.
    """
    if dry_run:
        return ""
    try:
        f = banco.clickhouse(
            "SELECT concat(toString(any(dia_semana)), ':', "
            "toString(round(avg(hora_sim), 2))) FROM banco.reloj "
            "WHERE zona = '%s' AND ts > now() - INTERVAL 1 MINUTE FORMAT TSV" % zona) or ""
        return f.strip()
    except Exception:
        return ""


def iso(t):
    return datetime.fromtimestamp(t, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


class Banco:
    """Todas las operaciones sobre el cluster pasan por aqui; en --dry-run solo se imprimen."""

    def __init__(self, dry, bitacora):
        self.dry, self.bitacora = dry, bitacora

    def _log(self, tipo, **kw):
        fila = {"t": iso(ahora()), "tipo": tipo, **kw}
        self.bitacora.write(json.dumps(fila, ensure_ascii=False) + "\n")
        self.bitacora.flush()
        print("  [%s] %s %s" % (fila["t"][11:19], tipo,
                                json.dumps({k: v for k, v in kw.items() if k != "manifiesto"},
                                           ensure_ascii=False)[:220]))

    def kubectl(self, args, entrada=None):
        cmd = ["kubectl", "--kubeconfig", KUBECONFIG] + args
        self._log("kubectl", cmd=" ".join(args)[:300])
        if self.dry:
            return ""
        r = subprocess.run(cmd, input=entrada, capture_output=True, text=True, timeout=120)
        if r.returncode != 0:
            raise RuntimeError("kubectl %s: %s" % (args[:3], r.stderr.strip()[:300]))
        return r.stdout

    def clickhouse(self, sql, entrada=None):
        args = ["-n", "banco-base", "exec", "-i", "deploy/clickhouse", "--",
                "clickhouse-client", "--query", sql]
        return self.kubectl(args, entrada)

    def perillas(self, zona, nodo, cuerpo, ruta="/perillas"):
        datos = json.dumps(cuerpo, ensure_ascii=False)
        salida = self.kubectl(["-n", "arq-%s" % zona, "exec", "deploy/%s" % nodo, "-c", "core", "--",
                               "wget", "-qO-", "--header=Content-Type: application/json",
                               "--post-data=%s" % datos, ADMIN + ruta])
        if salida and '"error"' in salida:
            raise RuntimeError("actuador %s: %s" % (nodo, salida[:300]))
        return salida

    def anotar(self, t_ini, t_fin, tags, texto):
        self._log("anotacion", tags=tags, texto=texto)
        if self.dry:
            return
        cuerpo = json.dumps({"time": int(t_ini * 1000), "timeEnd": int(t_fin * 1000),
                             "tags": tags, "text": texto})
        subprocess.run(["curl", "-s", "-u", GRAFANA_AUTH, "-H", "Content-Type: application/json",
                        "-X", "POST", "-d", cuerpo, GRAFANA + "/api/annotations"],
                       capture_output=True, timeout=30)


# --- Traduccion evento -> CRD de Chaos Mesh ---------------------------------------

def crd_chaos(camp, ev, rep, dur_s):
    zona, nodo = camp["arquitectura"], ev["objetivo"]["nodo"]
    nombre = ("%s-%s-%d" % (camp["campana"], ev["id"], rep))[:63].rstrip("-")
    meta = {"name": nombre, "namespace": "arq-%s" % zona,
            "labels": {"banco/campana": camp["campana"][:63], "banco/evento": ev["id"]}}
    selector = {"namespaces": ["arq-%s" % zona], "labelSelectors": {"nodo": nodo}}
    inten = ev.get("intensidad", 1)
    par = ev.get("parametros", {})
    val = lambda k, defecto: par.get(k, {}).get("a", defecto)
    mec = ev["mecanismo"]
    if mec in ("saturacion", "fail-slow"):
        kind = "StressChaos"
        spec = {"mode": "one", "selector": selector, "containerNames": ["core"],
                "stressors": {"cpu": {"workers": 1, "load": max(1, min(100, round(100 * inten)))}}}
    elif mec == "presion-memoria":
        kind = "StressChaos"
        mb = val("memoria.residente_mb", round(64 * inten))
        spec = {"mode": "one", "selector": selector, "containerNames": ["core"],
                "stressors": {"memory": {"workers": 1, "size": "%dMB" % int(mb)}}}
    elif mec == "latencia-red":
        kind = "NetworkChaos"
        lat = val("red.latencia_ms", 200) * inten
        jit = val("red.jitter_ms", 0)
        spec = {"action": "delay", "mode": "all", "selector": selector, "direction": "to",
                "delay": {"latency": "%dms" % lat, "jitter": "%dms" % jit, "correlation": "25"}}
    elif mec == "perdida-red":
        kind = "NetworkChaos"
        spec = {"action": "loss", "mode": "all", "selector": selector, "direction": "to",
                "loss": {"loss": str(round(val("red.perdida_pct", 10) * inten, 2)), "correlation": "25"}}
    elif mec == "cola-pesada":
        # [Dean-Barroso-2013]. Se distingue de 'latencia-red' por la FORMA, no por
        # la magnitud: jitter >> latencia, de modo que el p50 apenas se mueve y el
        # p99 se dispara. Si los dos suben juntos, es un delay plano y la campana
        # no produjo lo que declaro (falsador de Fase 4 §4.2).
        kind = "NetworkChaos"
        lat = val("red.latencia_ms", 30) * inten
        jit = val("red.jitter_ms", 400) * inten
        spec = {"action": "delay", "mode": "all", "selector": selector, "direction": "to",
                "delay": {"latency": "%dms" % lat, "jitter": "%dms" % jit, "correlation": "0"}}
    elif mec == "fallo-por-endpoint":
        # [Lou-2020]. Cierra R-1 SIN declarar coste por endpoint en la app.
        # Intercepta en el puerto del CORE (8081), no en el de Envoy (8080): asi el
        # fallo ocurre por debajo de Envoy y queda REGISTRADO en la traza con su
        # status. Interceptando en 8080 el sintoma no llegaria al access.log.
        kind = "HTTPChaos"
        ruta = val("http.path", "/")
        spec = {"mode": "all", "selector": selector, "target": "Request",
                "port": 8081, "path": ruta}
        dl = par.get("http.delay_ms", {}).get("a")
        if dl is not None:
            spec["delay"] = "%dms" % int(dl * inten)
        else:
            spec["abort"] = True
    elif mec == "vecino-ruidoso":
        # [Liu-2021-ResourceContention]. El CRD es un StressChaos corriente; lo que
        # lo hace 'vecino ruidoso' es que el nodo estresado NO es el que se observa.
        # Esa relacion vive en la campana, no en el CRD, y el evaluador (T-219) es
        # quien debe comprobar que el objetivo observado esta declarado.
        kind = "StressChaos"
        spec = {"mode": "one", "selector": selector, "containerNames": ["core"],
                "stressors": {"cpu": {
                    "workers": int(val("stress.cpu_workers", 2)),
                    "load": max(1, min(100, int(val("stress.cpu_load", 80) * inten)))}}}
    elif mec == "desfase-reloj":
        # Desplaza el reloj de ENVOY, no solo el del core: es Envoy quien escribe
        # %START_TIME% en el access.log, asi que el desfase solo es observable en la
        # traza si se mueve su reloj. Solo detectable desde E-35 (2026-10-04): con
        # resolucion de 1 s un desfase sub-segundo era invisible.
        kind = "TimeChaos"
        ms = int(val("reloj.desfase_ms", 500) * inten)
        spec = {"mode": "one", "selector": selector,
                "containerNames": ["core", "envoy"],
                "timeOffset": "%dms" % ms}
    elif mec == "caida":
        kind = "PodChaos"
        spec = {"action": "pod-failure", "mode": "one", "selector": selector}
    else:
        raise ValueError("chaos-mesh no sabe realizar '%s'" % mec)
    spec["duration"] = "%ds" % int(dur_s)
    return {"apiVersion": "chaos-mesh.org/v1alpha1", "kind": kind, "metadata": meta, "spec": spec}


# --- Rol derivado del objetivo: AUDITORIA, no seleccion ---------------------------
#
# El usuario decidio el 2026-10-04 que las campanas nombren nodos EXPLICITOS por
# arquitectura (R-6). Esta funcion NO elige el objetivo: registra que papel jugaba
# el nodo que la campana nombro, para que despues se pueda comprobar si dos
# campanas "equivalentes" de dos arquitecturas golpearon papeles equivalentes.
# Es el insumo de T-219 y lo unico que hace falsable la alineacion.
def roles_derivados(arq, nodo):
    N = {n["name"]: n for n in arq["nodes"]}
    if nodo not in N:
        return "desconocido"
    sal, ent = {}, {}
    for e in arq["edges"]:
        if e.get("probability") is None:
            continue
        sal.setdefault(e["from"], []).append(e)
        ent.setdefault(e["to"], []).append(e)
    entrada = [n for n in N if n not in ent]
    llega = {n: (1.0 if n in entrada else 0.0) for n in N}
    for _ in range(len(N)):
        for e in arq["edges"]:
            p = e.get("probability")
            if p is not None:
                llega[e["to"]] = max(llega[e["to"]], llega.get(e["from"], 0) * p)
    def demanda(n):
        nd = N[n]
        c = (nd.get("carga") or {}).get("media")
        cpu = (nd.get("umbral") or {}).get("cpu")
        if not c or not cpu:
            return 0.0
        return c * llega[n] / int(str(cpu).rstrip("m")) * 1000
    cuello = max(N, key=demanda)
    r = []
    # Un nodo con estado se alcanza por aristas `shared-state`, que no declaran
    # `probability`: el filtro de arriba no las ve, asi que sin esta guarda un
    # `cache` saldria etiquetado como entrada Y hoja a la vez.
    de_estado = N[nodo].get("kind", "stateless-service") != "stateless-service"
    if de_estado:
        return "con-estado"
    if nodo in entrada: r.append("entrada")
    if nodo not in sal: r.append("hoja")
    if nodo not in entrada and nodo in sal: r.append("intermedio")
    if len(sal.get(nodo, [])) > 1: r.append("divergencia")
    if len(ent.get(nodo, [])) > 1: r.append("convergencia")
    if N[nodo].get("kind", "stateless-service") != "stateless-service": r.append("con-estado")
    if nodo == cuello: r.append("cuello")
    return "+".join(r) or "sin-rol"


# --- Plan: eventos -> acciones con instante de reloj -------------------------------

def valor_en(salto, fraccion, inten):
    de = salto.get("de")
    if "factor" in salto:
        a = None if de is None else de * salto["factor"]
    else:
        a = salto["a"]
    if isinstance(a, str) or isinstance(de, str) or de is None:
        return a if fraccion > 0 else de
    return round(de + (a - de) * inten * fraccion, 4)


def planificar(camp, t0, paso_s):
    k = validar_campana.seg_sim_por_seg_reloj(camp.get("aceleracion", 150))
    a_reloj = (lambda s: s) if camp["base_tiempo"] == "reloj" else (lambda s: s / k)
    acciones, intervalos = [], []
    for ev in camp["eventos"]:
        p = ev["perfil"]
        sub, mes, baj = (a_reloj(p.get("subida_s", 0)), a_reloj(p["meseta_s"]), a_reloj(p.get("bajada_s", 0)))
        for rep, (ini, _fin) in enumerate(validar_campana.intervalos(p)):
            i = t0 + a_reloj(ini)
            f = i + sub + mes + baj
            iv = {"ev": ev, "rep": rep, "ini": i, "fin": f}
            intervalos.append(iv)
            acciones.append((i, 0, "inicio", iv))
            if ev["etiqueta"] != "normal":
                if ev["actuador"] == "endpoint-admin":
                    n = max(1, int(sub // paso_s)) if sub > 0 else 0
                    for j in range(1, n + 1):
                        acciones.append((i + sub * (j - 1) / n, 1, "perilla", dict(iv, fraccion=j / n)))
                    acciones.append((i + sub, 1, "perilla", dict(iv, fraccion=1.0)))
                    nb = max(1, int(baj // paso_s)) if baj > 0 else 0
                    for j in range(1, nb + 1):
                        acciones.append((i + sub + mes + baj * j / nb, 1, "perilla", dict(iv, fraccion=1 - j / nb)))
                elif ev["actuador"] == "chaos-mesh":
                    acciones.append((i, 1, "crd", iv))
            acciones.append((f, 2, "fin", iv))
    acciones.sort(key=lambda a: (a[0], a[1]))
    return acciones, intervalos


def rellenar_factores(camp):
    """El validador rellena `de` solo en saltos absolutos; un `factor` tambien
    necesita su punto de partida para poder rampar. Sale del manifiesto.

    Devuelve el manifiesto cargado: `main` lo necesita para `roles_derivados`
    y cargarlo dos veces seria leer dos veces el mismo fichero."""
    arq, _ = validar_campana.cargar_arquitectura(camp["arquitectura"])
    nodos = {n["name"]: n for n in arq["nodes"]}
    aristas = {"%s->%s" % (e["from"], e["to"]): e for e in arq["edges"]}
    for ev in camp["eventos"]:
        tipo, nombre, _, _ = objetivo(ev)
        origen = nodos.get(nombre) if tipo == "nodo" else aristas.get(nombre)
        for perilla, salto in ev.get("parametros", {}).items():
            if "factor" not in salto or "de" in salto or origen is None:
                continue
            val = origen
            for k in validar_campana.RUTA_PERILLA.get(perilla, ()):
                val = val.get(k) if isinstance(val, dict) else None
            if isinstance(val, (int, float)):
                salto["de"] = val
    return arq


def objetivo(ev):
    o = ev["objetivo"]
    if "nodo" in o:
        return "nodo", o["nodo"], o["nodo"], None
    return "arista", "%s->%s" % (o["arista"]["de"], o["arista"]["a"]), o["arista"]["de"], o["arista"]["a"]


def fila_verdad(camp, iv, estado, fin_real=None, detalle=""):
    ev = iv["ev"]
    tipo, nombre, _, _ = objetivo(ev)
    # intensidad_final: el comentario del DDL la justifica por el lazo cerrado,
    # pero su razon —"sin el valor final no se puede reportar que recibio cada
    # arquitectura"— vale igual en lazo abierto, y ahi el valor es deterministico:
    # el de la meseta (fraccion 1,0). Se rellena solo cuando el evento declara UNA
    # perilla; con dos (cola-pesada, latencia-red) una sola columna Float32 no
    # puede representarlas y elegir una seria arbitrario, asi que queda NULL y el
    # detalle vive en `parametros`.
    final = iv.get("intensidad_final")
    pars = ev.get("parametros", {})
    if final is None and len(pars) == 1:
        final = valor_en(next(iter(pars.values())), 1.0, ev.get("intensidad", 1))
    return {"campana": camp["campana"], "evento": ev["id"], "repeticion": iv["rep"],
            "zona": camp["arquitectura"], "objetivo_tipo": tipo, "objetivo": nombre,
            "mecanismo": ev["mecanismo"], "actuador": ev["actuador"], "etiqueta": ev["etiqueta"],
            "intensidad": ev.get("intensidad", 1), "parametros": json.dumps(ev.get("parametros", {})),
            "ini_plan": iso(iv["ini"]), "fin_plan": iso(iv["fin"]),
            "ini_real": iso(iv.get("ini_real", iv["ini"])),
            "fin_real": iso(fin_real) if fin_real else None,
            "rol_objetivo": iv.get("rol_objetivo", ""),
            "intensidad_final": final,
            "convergio": iv.get("convergio"),
            "fase_ciclo": iv.get("fase_ciclo", ""),
            "fase_ciclo_fin": iv.get("fase_ciclo_fin", ""),
            "estado": estado, "detalle": detalle[:500], "version": int(ahora() * 1000)}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("campana")
    ap.add_argument("--dry-run", action="store_true", help="imprime el plan y las ordenes sin tocar el banco")
    ap.add_argument("--t0", help="inicio absoluto ISO-8601 UTC (por defecto: ahora + 10 s)")
    ap.add_argument("--paso", type=float, default=30.0, help="segundos entre pasos de una rampa (endpoint-admin)")
    a = ap.parse_args()

    with open(a.campana, encoding="utf-8") as fh:
        camp = json.load(fh)
    r, camp = validar_campana.validar(camp)
    validar_campana.informe(os.path.basename(a.campana), r)
    if not r.ok:
        return 1

    arq = rellenar_factores(camp)
    t0 = (datetime.fromisoformat(a.t0.replace("Z", "+00:00")).timestamp() if a.t0 else ahora() + 10)
    acciones, intervalos = planificar(camp, t0, a.paso)
    os.makedirs(os.path.join(AQUI, "corridas"), exist_ok=True)
    ruta_bit = os.path.join(AQUI, "corridas", "%s-%s%s.jsonl" % (
        camp["campana"], datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"), "-dryrun" if a.dry_run else ""))
    banco = Banco(a.dry_run, open(ruta_bit, "w", encoding="utf-8"))
    zona = camp["arquitectura"]
    print("\n%s campana '%s' sobre arq-%s — %d eventos, %d acciones, de %s a %s UTC\n  bitacora: %s"
          % ("SIMULACRO" if a.dry_run else "EJECUCION", camp["campana"], zona, len(camp["eventos"]),
             len(acciones), iso(t0)[:19], iso(max(iv["fin"] for iv in intervalos))[:19], ruta_bit))

    crds, tocados, abortar = [], set(), {"si": False}
    signal.signal(signal.SIGINT, lambda *_: abortar.update(si=True))
    signal.signal(signal.SIGTERM, lambda *_: abortar.update(si=True))

    def registrar(fila):
        banco.clickhouse("INSERT INTO banco.campanas FORMAT JSONEachRow", json.dumps(fila) + "\n")

    codigo = 0
    try:
        banco.clickhouse(DDL_CAMPANAS)
        for t, _, tipo, iv in acciones:
            while not abortar["si"] and not a.dry_run:
                falta = t - ahora()
                if falta <= 0:
                    break
                time.sleep(min(falta, 5))
            if abortar["si"]:
                raise KeyboardInterrupt
            ev = iv["ev"]
            _, nombre_obj, nodo, destino = objetivo(ev)
            if tipo == "inicio":
                iv["ini_real"] = ahora() if not a.dry_run else iv["ini"]
                _, _, nodo_obj, _ = objetivo(ev)
                iv["rol_objetivo"] = roles_derivados(arq, nodo_obj)
                # La fase del ciclo simulado en el instante de la inyeccion. Sin
                # esto, la estratificacion pico/valle de P-13 no es verificable.
                iv["fase_ciclo"] = fase_simulada(banco, camp["arquitectura"], a.dry_run)
                registrar(fila_verdad(camp, iv, "en-curso"))
            elif tipo == "perilla":
                cambios = []
                for perilla, salto in ev.get("parametros", {}).items():
                    c = {"perilla": perilla, "valor": valor_en(salto, iv["fraccion"], ev.get("intensidad", 1))}
                    if destino:
                        c["destino"] = destino
                    cambios.append(c)
                banco.perillas(zona, nodo, {"campana": camp["campana"], "evento": ev["id"], "cambios": cambios})
                if ev["mecanismo"] != "configuration-drift":
                    tocados.add(nodo)
            elif tipo == "crd":
                crd = crd_chaos(camp, ev, iv["rep"], iv["fin"] - iv["ini"])
                banco.kubectl(["apply", "-f", "-"], json.dumps(crd))
                crds.append((crd["kind"], crd["metadata"]["namespace"], crd["metadata"]["name"]))
                iv["crd"] = crds[-1]
            elif tipo == "fin":
                if iv.get("crd"):
                    k_, ns, n = iv["crd"]
                    banco.kubectl(["-n", ns, "delete", k_.lower(), n, "--ignore-not-found"])
                    crds.remove(iv["crd"])
                if ev["actuador"] == "endpoint-admin" and ev["etiqueta"] != "normal" \
                        and ev["mecanismo"] != "configuration-drift":
                    banco.perillas(zona, nodo, {"campana": camp["campana"], "evento": ev["id"]}, "/restaurar")
                fin = ahora() if not a.dry_run else iv["fin"]
                # T-230: la fase al cerrar, no solo al abrir.
                iv["fase_ciclo_fin"] = fase_simulada(banco, camp["arquitectura"], a.dry_run)
                registrar(fila_verdad(camp, iv, "hecho", fin))
                iv["hecho"] = True
                banco.anotar(iv["ini_real"], fin,
                             [camp["campana"], "arq-%s" % zona, ev["etiqueta"], ev["mecanismo"]],
                             "%s · %s sobre %s (%s)" % (ev["id"], ev["mecanismo"], nombre_obj, ev["etiqueta"]))
    except KeyboardInterrupt:
        print("\n  interrumpida: restaurando el banco")
        codigo = 130
    except Exception as e:  # noqa: BLE001 — cualquier fallo deja el banco restaurado
        print("\n  ERROR: %s — restaurando el banco" % e)
        codigo = 1
    finally:
        for k_, ns, n in list(crds):
            try:
                banco.kubectl(["-n", ns, "delete", k_.lower(), n, "--ignore-not-found"])
            except Exception as e:  # noqa: BLE001
                print("  NO se pudo borrar %s/%s: %s" % (ns, n, e))
        for nodo in sorted(tocados):
            try:
                banco.perillas(zona, nodo, {"campana": camp["campana"], "evento": "restauracion-final"}, "/restaurar")
            except Exception as e:  # noqa: BLE001
                print("  NO se pudo restaurar %s: %s" % (nodo, e))
        if codigo:
            for iv in intervalos:
                if "ini_real" in iv and not iv.get("hecho"):
                    try:
                        registrar(fila_verdad(camp, iv, "fallido", ahora(), "campana interrumpida o con error"))
                    except Exception:  # noqa: BLE001
                        pass
    print("\n%s. Bitacora: %s" % ("Terminada" if codigo == 0 else "Abortada (codigo %d)" % codigo, ruta_bit))
    return codigo


if __name__ == "__main__":
    sys.exit(main())
