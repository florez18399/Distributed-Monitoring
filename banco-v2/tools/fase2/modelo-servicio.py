#!/usr/bin/env python3
"""Las once formulas de `docs/plan-trabajo/16-manual-de-formulas.md`, aplicadas a los
manifiestos de las cuatro arquitecturas y contrastadas contra lo medido en `banco.trazas`.

    tools/fase2/modelo-servicio.py              # flujo (N7), servicio (N3-N6) y ventanas (N8-N12)
    tools/fase2/modelo-servicio.py --ventana    # la ventana de 2026-10-25 — SUPERADA, ver T-225
    tools/fase2/modelo-servicio.py --medir      # mide el banco A 10 ms y escribe medido-10ms.json
    tools/fase2/modelo-servicio.py --medir --desde '2026-11-30 20:30:56' --hasta '2026-11-30 22:30:56'

POR QUE NO LEE CLICKHOUSE POR DEFECTO. Las cifras medidas estan incrustadas abajo a proposito:
son la ventana de 26 h del 2026-10-25 que valido el modelo, y el fichero tiene que seguir
reproduciendo ESA validacion aunque el banco de hoy este en otro punto.

MEDIDA A 10 ms (T-225, 2026-11-30). `--medir` ya no imprime una consulta para copiar a mano:
mide por hora de reloj (= un dia simulado) el TIEMPO PROPIO de cada nodo (menos sus hijos,
como `verificar-unidad.py`, E-65), su histograma en cubos de 5 ms, lambda media y por hora
simulada, y los 5xx por causa, y lo deja en `artefactos-fase2/medido-10ms.json`. La ventana
no puede cruzar un reinicio ni sus 30 min de calentamiento (T-235, E-68): los reinicios
fortuitos no alimentan ningun modelo. Validacion y prototipos de B17: `t225-prototipos/`.
"""
import argparse, itertools, json, math, os, random, subprocess

RAIZ = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
ARQS = os.path.join(RAIZ, "k8s", "arquitecturas")

UNIDAD = 10.0     # UNIDAD_TRABAJO_MS — T-228 (2026-11-10): 15 -> 10, la UNIDAD DE
#                 COMPUTO de D-2.7. 1 u = 10 ms de CPU en el periodo de 100 ms
#                 = 100 miliCPU, luego limite(u/periodo) = umbral.cpu / 100 y
#                 funcion de servicio(u) = carga.media quedan en la misma unidad.
#                 Los 25 carga.media se reescalaron x1,5 a la vez: el trabajo
#                 absoluto (media x UNIDAD) no cambia. Se creyo que por eso la
#                 tabla MEDIDO de abajo seguia valida sin volver a medir: E-62
#                 (2026-11-17) lo REFUTO — con el mismo trabajo absoluto,
#                 `payments-api` sale +15 % a 15 ms frente a 10 ms, porque la
#                 cuota corta en otro sitio. MEDIDO describe el banco A 15 ms y
#                 reproduce la validacion del 2026-10-25; NO sirve para calibrar
#                 el banco de hoy. T-225 la sustituye por una medicion a 10 ms.
REBANADA = 2.0    # REBANADA_MS
C_REB = 0.40      # ms de sobrecoste por rebanada (N4, ajustado sobre 25 nodos)
PERIODO = 100.0   # periodo CFS, ms
SIGMA_REL = 0.25  # carga.sigma / carga.media en todo el banco
PROPUESTA = os.path.normpath(os.path.join(RAIZ, "..", "docs", "plan-trabajo", "artefactos-fase2", "plazos-s1-propuesta.json"))
DATOS = os.path.normpath(os.path.join(RAIZ, "..", "docs", "plan-trabajo", "artefactos-fase2", "medido-10ms.json"))

# (lambda 24 h, E[S] ms, lambda pico horario) — ventana de 26 h, 2026-10-25
MEDIDO = {
 "a": {"catalog-api": (0.8427, 63.2, 1.2369), "orders-api": (0.3725, 120.1, 0.5608),
       "payments-api": (0.1852, 153.0, 0.2811), "auth-api": (0.1832, 11.1, 0.2725)},
 "b": {"edge-api": (0.9126, 88.0, 1.3697), "inventory-api": (0.9033, 23.2, 1.3558),
       "pricing-api": (0.9033, 67.5, 1.3558), "ledger-api": (0.9058, 10.7, 1.3578)},
 "c": {"front-c": (0.8589, 155.7, 1.2389), "auth-c": (0.8504, 12.3, 1.2250),
       "search-c": (0.7648, 68.5, 1.1036), "basket-c": (0.4258, 199.3, 0.6150),
       "index-c": (0.6115, 23.1, 0.8792), "price-c": (0.4257, 162.3, 0.6150),
       "ledger-c": (0.7341, 18.6, 1.0464), "audit-c": (0.4399, 6.6, 0.6367)},
 "d": {"edge-d": (0.8388, 188.6, 1.2153), "session-d": (0.8302, 19.8, 1.2000),
       "catalog-d": (0.7885, 65.0, 1.1422), "order-d": (0.4989, 223.1, 0.7219),
       "inventory-d": (0.5517, 36.8, 0.7967), "payment-d": (0.4989, 170.3, 0.7219),
       "ledger-d": (0.9536, 26.8, 1.3858), "audit-d": (0.6672, 11.1, 0.9675),
       "archive-d": (0.2621, 5.0, 0.3747)}}

# --- N2 ---------------------------------------------------------------------
def cuota(cpu):
    """q: ms de CPU por periodo de 100 ms, desde `umbral.cpu` en miliCPU."""
    return int(str(cpu).rstrip("m")) / 10.0


# --- N3 ---------------------------------------------------------------------
def T(W, q, P=PERIODO):
    """Termino de cuota CFS, PROMEDIADO sobre la fase de llegada en el periodo.

    La forma alineada al borde, W + (P-q)*(ceil(W/q)-1), es el PEOR CASO: supone que la
    peticion llega justo al inicio del periodo. Una que llega tarde gasta su presupuesto
    contra un reloj que ya se acaba y cruza el borde sin ahogarse. Verificado exacto contra
    la simulacion de la contabilidad del cgroup.
    """
    if W <= q:
        return W
    k = math.ceil(W / q)
    w = W - (k - 1) * q
    return W + (P - q) * ((k - 2) + (P - q + 2 * w) / (2 * P))


# --- N4, N5 -----------------------------------------------------------------
def propio(media, q, n=600, semilla=7):
    """S_propio = E_W[ T(W) + R(W) ]. La esperanza va SOBRE W: T es discontinua, asi que
    E[T(W)] != T(E[W])."""
    random.seed(semilla)
    s = 0.0
    for _ in range(n):
        W = max(0.0, random.gauss(media, media * SIGMA_REL)) * UNIDAD
        s += T(W, q) + math.ceil(W / REBANADA) * C_REB
    return s / n


# --- N6 ---------------------------------------------------------------------
def subarbol(N, sync, n, ES):
    hijos = [(e["to"], e["probability"]) for e in sync if e["from"] == n]
    if not hijos:
        return 0.0, "hoja"
    if N[n].get("fanout") == "paralelo":
        tot = 0.0
        for bits in itertools.product([0, 1], repeat=len(hijos)):
            pr, vals = 1.0, []
            for (h, p), b in zip(hijos, bits):
                pr *= p if b else (1 - p)
                if b:
                    vals.append(ES[h])
            if pr > 0:
                tot += pr * (max(vals) if vals else 0.0)
        return tot, "E[max] paralelo"
    return sum(p * ES[h] for h, p in hijos), "suma secuencial"


# --- N9 ---------------------------------------------------------------------
def erlang_b(L, m):
    inv = 1.0
    for k in range(1, m + 1):
        inv = 1.0 + inv * k / L
    return 1.0 / inv


def L_para(p, m):
    lo, hi = 1e-7, 80.0
    for _ in range(300):
        mid = (lo + hi) / 2
        lo, hi = (mid, hi) if erlang_b(mid, m) < p else (lo, mid)
    return hi


def carga_para(objetivo, q):
    """Invierte S_propio -> carga.media. Monotona aunque T sea discontinua."""
    lo, hi = 0.0, 60.0
    for _ in range(60):
        mid = (lo + hi) / 2
        lo, hi = (mid, hi) if propio(mid, q, 200) < objetivo else (lo, mid)
    return hi


# --- N2b ----------------------------------------------------------------------
def holgura(nodo):
    """k = limite(u/periodo) / funcion de servicio(u) = (umbral.cpu/100) / carga.media.
    Los periodos de cuota que tarda una peticion son ~1/k; el tamano del nodo se cancela."""
    return (int(str(nodo["umbral"]["cpu"]).rstrip("m")) / 100.0) / nodo["carga"]["media"]


def cuello(N, svc, sync, entrada):
    """T-222 / E-57: el cuello es el de MENOR HOLGURA k, con la demanda N11 de desempate.
    Es el mismo criterio que `tools/campanas/generar-campanas.py`, y tiene que serlo: el
    rol `cuello` de las campanas y el nodo que se calibra son el mismo nodo (R-5).
    La demanda solo decide la saturacion cuando hay cola, y medido no hay (en_vuelo
    maximo observado = 1): lo que satura es UNA peticion contra la cuota."""
    dem = demanda(N, svc, sync, entrada)
    return min(svc, key=lambda n: (holgura(N[n]), -dem(n)))


# --- N11 --------------------------------------------------------------------
def demanda(N, svc, sync, entrada):
    """N11: trafico x trabajo / techo. Criterio SECUNDARIO desde E-57; devuelve la funcion."""
    llega = {n: (1.0 if n == entrada else 0.0) for n in N}
    for _ in range(len(N) + 2):
        nv = {n: (1.0 if n == entrada else 0.0) for n in N}
        for e in sync:
            nv[e["to"]] += llega[e["from"]] * e["probability"]
        llega = nv
    def dem(n):
        return (N[n]["carga"]["media"] * llega[n] / cuota(N[n]["umbral"]["cpu"]) * 100.0)
    return dem


def cargar(z):
    m = json.load(open(os.path.join(ARQS, "arq-%s.json" % z)))
    N = {n["name"]: n for n in m["nodes"]}
    svc = [n for n in N if N[n].get("kind", "stateless-service") == "stateless-service"]
    sync = [e for e in m["edges"] if e.get("kind", "sync-http") == "sync-http"]
    return m, N, svc, sync


def orden_inverso(svc, sync):
    orden, hijos = [], {n: [e["to"] for e in sync if e["from"] == n] for n in svc}
    while len(orden) < len(svc):
        for n in svc:
            if n not in orden and all(h in orden for h in hijos[n]):
                orden.append(n)
                break
        else:
            break
    return orden


def seccion_flujo():
    print("=" * 76)
    print("N7 — RELACION DE LAMBDA ENTRE NODOS    a_n = lam_n - sum_u lam_u*p(u->n)")
    print("=" * 76)
    for z in "abcd":
        m, N, svc, sync = cargar(z)
        lam = {n: MEDIDO[z][n][0] for n in svc}
        puertas = sorted({v["nodo"] for v in m.get("trafico", {}).values()})
        print("\narq-%s   puertas declaradas en `trafico`: %s" % (z, ", ".join(puertas)))
        print("  %-15s %8s %8s %9s %7s" % ("nodo", "lam", "interno", "a_n", "a/lam"))
        tot = 0.0
        for n in svc:
            interno = sum(lam[e["from"]] * e["probability"] for e in sync if e["to"] == n)
            a = lam[n] - interno
            tot += max(0.0, a)
            print("  %-15s %8.4f %8.4f %+9.4f %6.1f%%%s" %
                  (n, lam[n], interno, a, 100 * a / lam[n], "   <- puerta" if n in puertas else ""))
        print("  tasa exogena de la arquitectura: %.4f req/s  (NO declarada: E-41)" % tot)


def seccion_servicio():
    print("\n" + "=" * 76)
    print("N3-N6 — TIEMPO DE SERVICIO, HACIA ATRAS DESDE LAS HOJAS")
    print("=" * 76)
    errs = []
    for z in "abcd":
        m, N, svc, sync = cargar(z)
        ES = {n: MEDIDO[z][n][1] for n in svc}
        print("\narq-%s" % z)
        print("  %-15s %5s %4s %6s %8s %8s %8s %7s  %s" %
              ("nodo", "carga", "q", "W", "propio", "modelo", "E[S] mod", "err", "subarbol"))
        for n in orden_inverso(svc, sync):
            q = cuota(N[n]["umbral"]["cpu"])
            cm = N[n]["carga"]["media"]
            ab, kind = subarbol(N, sync, n, ES)
            pr = MEDIDO[z][n][1] - ab
            mod = propio(cm, q)
            e = 100 * (mod - pr) / pr if pr > 0 else 0.0
            errs.append(abs(e))
            print("  %-15s %5.2f %4.0f %6.1f %8.1f %8.1f %8.1f %+6.0f%%  %6.1f %s" %
                  (n, cm, q, cm * UNIDAD, pr, mod, mod + ab, e, ab, kind))
    print("\nerror absoluto medio sobre %d nodos: %.0f %%" % (len(errs), sum(errs) / len(errs)))


def seccion_ventana(solo_cuello=False):
    print("\n" + "=" * 76)
    print("N8-N12 — VENTANA DE OPERACION   P(shed) en [0,5 %, 2 %] en el pico,  E[S] <= deadline/3")
    print("=" * 76)
    print("SUPERADA (2026-11-30): busca la banda bajando en_vuelo (Erlang-B, error = shed).")
    print("Desde D-2.7 en_vuelo es RAIL y el error sale del PLAZO (B17, D-2.10); ademas usa")
    print("MEDIDO, tomado a 15 ms. Se conserva para reproducir el razonamiento del 2026-10-25.")
    print("El punto de operacion lo emite T-225 (modo --holgura). No aplicar nada de aqui.")
    for z in "abcd":
        m, N, svc, sync = cargar(z)
        ES = {n: MEDIDO[z][n][1] for n in svc}
        entrada = [n for n in svc if not any(e["to"] == n for e in sync)][0]
        cu = cuello(N, svc, sync, entrada)
        print("\narq-%s   cuello (holgura minima, E-57): %s  k = %.2f" % (z, cu, holgura(N[cu])))
        for n in ([cu] if solo_cuello else svc):
            lp = MEDIDO[z][n][2]
            q = cuota(N[n]["umbral"]["cpu"])
            dl3 = N[n]["umbral"]["deadline_ms"] / 3.0
            ab, _ = subarbol(N, sync, n, ES)
            print("  %-15s m_hoy=%-3d carga_hoy=%-4.1f q=%-3.0f subarbol=%6.1f dl/3=%5.0f lam_pico=%.3f"
                  % (n, N[n]["umbral"]["en_vuelo"], N[n]["carga"]["media"], q, ab, dl3, lp))
            elegible = None
            for mm in (1, 2, 3, 4):
                esLo = L_para(0.005, mm) / lp * 1000.0
                esHi = L_para(0.02, mm) / lp * 1000.0
                if esLo - ab <= 0:
                    print("      m=%d  el subarbol ya excede la banda" % mm)
                    continue
                cLo, cHi = carga_para(esLo - ab, q), carga_para(esHi - ab, q)
                ok = esLo <= dl3
                if ok and elegible is None:
                    elegible = (mm, cLo, cHi)
                print("      m=%d  carga %6.2f -> %6.2f   E[S] %5.0f -> %5.0f ms   L %.3f -> %.3f   %s"
                      % (mm, cLo, cHi, esLo, esHi, esLo * lp / 1000, esHi * lp / 1000,
                         "OK" if ok else "excede dl/3"))
            if elegible:
                print("      PROPUESTA: en_vuelo=%d, carga.media en [%.1f, %.1f] — apuntar a la MITAD BAJA"
                      % elegible)
            else:
                print("      sin solucion bajo el plazo anidado")


# --- MEDIDA A 10 ms (T-225, 2026-11-30) -------------------------------------
ORIGEN = "2026-09-09 05:57:52"   # RELOJ_ORIGEN (E-25)
ACEL = 150.0                     # s de reloj por hora simulada: 1 h de reloj = 1 dia
BIN_MS = 5                       # ancho del histograma de tiempo propio

SQL_PROPIO = """
WITH toDateTime('{a0}','UTC') AS a0, toDateTime('{a1}','UTC') AS a1
SELECT p.zona, p.app, count(), sum(v), sum(v*v), sum(p.tot / p.k),
       sumMap([toUInt16(least(greatest(floor(v / {b}), 0), 999))], [toUInt64(1)])
FROM (
  SELECT p.zona AS zona, p.app AS app, p.tot AS tot, p.k AS k,
         (p.tot - if(p.app IN ({par}), h.m, h.s)) / p.k AS v
  FROM (SELECT zona, replaceRegexpOne(id_recurso, '-[0-9]+$', '') AS app, id_transaccion,
               sum(time_transaction) AS tot, count() AS k
        FROM banco.trazas WHERE event_timestamp >= a0 AND event_timestamp < a1
        GROUP BY zona, app, id_transaccion HAVING min(event_timestamp) >= a0) AS p
  LEFT JOIN (SELECT id_transaccion, source_service AS padre,
                    sum(time_transaction) AS s, max(time_transaction) AS m
        FROM banco.trazas WHERE event_timestamp >= a0 AND event_timestamp < a1 + INTERVAL 1 MINUTE
        GROUP BY id_transaccion, padre) AS h
  ON p.id_transaccion = h.id_transaccion AND p.app = h.padre) AS p
GROUP BY p.zona, p.app FORMAT TSV"""

SQL_FILAS = """
WITH toDateTime('{a0}','UTC') AS a0, toDateTime('{a1}','UTC') AS a1,
     toUnixTimestamp(toDateTime('{origen}','UTC')) AS origen
SELECT zona, replaceRegexpOne(id_recurso, '-[0-9]+$', '') AS app,
       toUInt8(floor(modulo((toUnixTimestamp(event_timestamp) - origen) / {acel}, 24))) AS h,
       count(), countIf(status_response >= 500), countIf(causa_error = 'deadline'),
       countIf(causa_error = 'shed'), countIf(causa_error = 'dependencia'),
       countIf(causa_error = 'degradado')
FROM banco.trazas WHERE event_timestamp >= a0 AND event_timestamp < a1
GROUP BY zona, app, h FORMAT TSV"""

SQL_TX = """
WITH toDateTime('{a0}','UTC') AS a0, toDateTime('{a1}','UTC') AS a1
SELECT zona, count(), countIf(e > 0) FROM (
  SELECT zona, id_transaccion, countIf(status_response >= 500) AS e
  FROM banco.trazas WHERE event_timestamp >= a0 AND event_timestamp < a1
  GROUP BY zona, id_transaccion) GROUP BY zona FORMAT TSV"""


def ch(sql):
    pod = subprocess.run(["kubectl", "get", "pod", "-n", "banco-base", "-l", "app=clickhouse",
                          "-o", "jsonpath={.items[0].metadata.name}"],
                         capture_output=True, text=True).stdout.strip()
    r = subprocess.run(["kubectl", "exec", "-n", "banco-base", pod, "--",
                        "clickhouse-client", "-q", sql], capture_output=True, text=True)
    if r.returncode:
        raise SystemExit(r.stderr.strip()[:500])
    return [l.split("\t") for l in r.stdout.strip().split("\n") if l]


def medir(desde, hasta, salida):
    """Mide el banco a 10 ms en [desde, hasta) y lo deja en un JSON fechado.

    Por hora de reloj (= un dia simulado), porque el cruce por transaccion de muchas
    horas excede la memoria de ClickHouse (E-34). La ventana NO debe cruzar un
    reinicio ni su calentamiento de 30 min (T-235, E-68): los reinicios fortuitos
    no alimentan ningun modelo (decision del 2026-11-30)."""
    import datetime as dt
    f = "%Y-%m-%d %H:%M:%S"
    t0, t1 = dt.datetime.strptime(desde, f), dt.datetime.strptime(hasta, f)
    par = sorted(n for z in "abcd" for n, v in cargar(z)[1].items() if v.get("fanout") == "paralelo")
    par = ", ".join("'%s'" % n for n in par)
    nodos, tx, cob = {}, {}, [0.0] * 24
    o = dt.datetime.strptime(ORIGEN, f)
    s = t0
    while s < t1:                                   # segundos de reloj por hora simulada
        cob[int(((s - o).total_seconds() / ACEL) % 24)] += 1.0
        s += dt.timedelta(seconds=1)
    a = t0
    while a < t1:
        b = min(a + dt.timedelta(hours=1), t1)
        a0, a1 = a.strftime(f), b.strftime(f)
        for z, n, k, sv, sv2, st, hist in ch(SQL_PROPIO.format(a0=a0, a1=a1, b=BIN_MS, par=par)):
            d = nodos.setdefault(z + "/" + n, {"n": 0, "s": 0.0, "s2": 0.0, "tot": 0.0, "hist": {},
                                              "filas": 0, "e5xx": 0, "deadline": 0, "shed": 0,
                                              "dependencia": 0, "degradado": 0, "por_hora": [0] * 24})
            d["n"] += int(k); d["s"] += float(sv); d["s2"] += float(sv2); d["tot"] += float(st)
            ks, vs = json.loads(hist.replace("(", "[").replace(")", "]"))
            for kk, vv in zip(ks, vs):
                d["hist"][str(kk)] = d["hist"].get(str(kk), 0) + vv
        for z, n, h, k, e, dl, sh, dep, deg in ch(SQL_FILAS.format(a0=a0, a1=a1, origen=ORIGEN, acel=ACEL)):
            d = nodos.get(z + "/" + n)
            if d is None:
                continue
            d["filas"] += int(k); d["e5xx"] += int(e); d["deadline"] += int(dl); d["shed"] += int(sh)
            d["dependencia"] += int(dep); d["degradado"] += int(deg); d["por_hora"][int(h)] += int(k)
        for z, k, e in ch(SQL_TX.format(a0=a0, a1=a1)):
            t = tx.setdefault(z, [0, 0]); t[0] += int(k); t[1] += int(e)
        print("  %s -> %s" % (a0, a1), flush=True)
        a = b
    dur = (t1 - t0).total_seconds()
    out = {"desde": desde, "hasta": hasta, "segundos": dur, "dias_simulados": dur / (24 * ACEL),
           "unidad_ms": UNIDAD, "bin_ms": BIN_MS, "cobertura_hora_sim_s": cob,
           "transacciones": tx, "nodos": {}}
    for key, d in sorted(nodos.items()):
        if d["n"] == 0:
            continue
        m = d["s"] / d["n"]
        tasas = [d["por_hora"][h] / cob[h] for h in range(24) if cob[h] >= 0.5 * ACEL]
        out["nodos"][key] = {
            "lam": d["filas"] / dur, "lam_pico": max(tasas) if tasas else None,
            "propio": m, "propio_sd": math.sqrt(max(0.0, d["s2"] / d["n"] - m * m)),
            "total": d["tot"] / d["n"], "visitas": d["n"], "filas": d["filas"],
            "e5xx": d["e5xx"], "deadline": d["deadline"], "shed": d["shed"],
            "dependencia": d["dependencia"], "degradado": d["degradado"], "hist": d["hist"],
            "tasa_hora": [d["por_hora"][h] / cob[h] if cob[h] else None for h in range(24)]}
    json.dump(out, open(salida, "w"), indent=1, sort_keys=True)
    print("escrito %s (%d nodos, %.2f dias simulados)" % (salida, len(out["nodos"]), out["dias_simulados"]))


def cargar_medido(ruta):
    """{zona: {nodo: dict}} desde el JSON de `--medir`."""
    d = json.load(open(ruta))
    M = {}
    for key, v in d["nodos"].items():
        z, n = key.split("/")
        M.setdefault(z, {})[n] = v
    return d, M


# --- S1: PLAZOS POR CUANTIL (T-225, 2026-12-01; D-2.10 eje B, sale de E-69) -------------
#
# plazo(n) = cuantil (1 - p) del tiempo de n EN EL PICO (time_transaction, subarbol incluido)
#            + 1 ms, porque el motor falla si t >= plazo;
#            con el anidamiento de N10 como piso:  plazo(u) >= plazo(v) + 2*delta
# timeout(u->v) = plazo(v) + delta.
# Una sola p = "todos igual de cerca de fallar" (la intencion de B17), sin tocar carga ni
# cuota: la distribucion medida HOY es la que vera el plazo nuevo, asi que no hace falta
# modelo. Se valida REPRODUCIENDO las transacciones reales con los plazos nuevos.
DELTA = 10            # ms, holgura del anidamiento
PICO_FRAC = 0.8       # horas simuladas con >= 80 % de las transacciones del maximo

SQL_VISITAS = """
WITH toDateTime('{a0}','UTC') AS a0, toDateTime('{a1}','UTC') AS a1,
     toUnixTimestamp(toDateTime('{origen}','UTC')) AS o
SELECT zona, id_transaccion, replaceRegexpOne(id_recurso, '-[0-9]+$', ''), source_service,
       time_transaction, toUInt8(floor(modulo((toUnixTimestamp(event_timestamp) - o) / {acel}, 24)))
FROM banco.trazas WHERE event_timestamp >= a0 AND event_timestamp < a1
ORDER BY zona, id_transaccion, event_timestamp FORMAT TSV"""


def visitas(desde, hasta, cache):
    """Transacciones {(zona, id): [(app, padre, ms, hora_sim, dia)]}, por hora de reloj (E-34)."""
    import datetime as dt
    f = "%Y-%m-%d %H:%M:%S"
    if not os.path.exists(cache):
        t0, t1 = dt.datetime.strptime(desde, f), dt.datetime.strptime(hasta, f)
        with open(cache + ".tmp", "w") as out:
            a, dia = t0, 0
            while a < t1:
                b = min(a + dt.timedelta(hours=1), t1)
                for fila in ch(SQL_VISITAS.format(a0=a.strftime(f), a1=b.strftime(f),
                                                  origen=ORIGEN, acel=ACEL)):
                    out.write("\t".join(fila + [str(dia)]) + "\n")
                a, dia = b, dia + 1
        os.rename(cache + ".tmp", cache)
    TX = {}
    for l in open(cache):
        z, t, app, src, ms, hs, dia = l.rstrip("\n").split("\t")
        TX.setdefault((z, t), []).append((app, src, int(ms), int(hs), int(dia)))
    return TX


class Repeticion:
    """Las transacciones de una arquitectura en el pico, y lo que pasaria con otros plazos."""

    def __init__(self, z, TX, dias=None):
        self.z = z
        self.N, self.svc, self.sync = cargar(z)[1:]
        self.H = {n: [e["to"] for e in self.sync if e["from"] == n] for n in self.svc}
        todas = [v for (zz, _), v in TX.items() if zz == z]
        cuenta = {}
        for v in todas:
            cuenta[v[0][3]] = cuenta.get(v[0][3], 0) + 1
        self.pico = sorted(h for h in cuenta if cuenta[h] >= PICO_FRAC * max(cuenta.values()))
        self.tx = [v for v in todas if v[0][3] in self.pico and (dias is None or v[0][4] in dias)]
        self.val = {}
        for v in self.tx:
            for app, _, ms, _, _ in v:
                self.val.setdefault(app, []).append(ms)
        for x in self.val.values():
            x.sort()

    def cuantil(self, n, p):
        x = self.val[n]
        return x[min(len(x) - 1, max(0, int(math.ceil((1 - p) * len(x))) - 1))]

    def plazos(self, p, delta=DELTA):
        dl, piso = {}, {}
        for n in orden_inverso(self.svc, self.sync):
            base = self.cuantil(n, p) + 1
            fl = max([dl[h] + 2 * delta for h in self.H[n]], default=0)
            dl[n], piso[n] = max(base, fl), fl > base
        return dl, piso

    def reproducir(self, dl, tx=None):
        """Tasa e2e (transacciones con algun 5xx) y fallos de ORIGEN por nodo: el nodo pasa su
        plazo y ningun hijo suyo lo paso en esa transaccion. Aproximacion declarada: no se
        trunca el tiempo del padre cuando un hijo falla (ya cuenta como transaccion fallida)."""
        vis, own, err, tx = {n: 0 for n in self.svc}, {n: 0 for n in self.svc}, 0, tx or self.tx
        for v in tx:
            exc = {app for app, _, ms, _, _ in v if ms >= dl[app]}
            for app, _, _, _, _ in v:
                vis[app] += 1
            if exc:
                err += 1
                for app in exc:
                    if not any(h in exc for h in self.H[app]):
                        own[app] += 1
        return err / max(1, len(tx)), own, vis


def biseca(f, obj, lo=1e-4, hi=0.08):
    for _ in range(30):
        mid = (lo * hi) ** 0.5
        lo, hi = (mid, hi) if f(mid) < obj else (lo, mid)
    return (lo * hi) ** 0.5


PAPEL = {"80m": "entrada", "70m": "intermedio", "50m": "hoja", "110m": "pesado"}


def rol(R, n):
    """El papel DECLARADO (T-227: cpu_requests por papel), no uno deducido (R-5)."""
    return PAPEL.get(str(R.N[n]["umbral"].get("cpu_requests")), "?")


def seccion_plazos(TX, banda=(0.005, 0.02), centro=0.0125, salida=None):
    print("=" * 76)
    print("S1 — PLAZO = CUANTIL (1-p) DEL TIEMPO EN EL PICO, con N10 como piso (delta %d ms)" % DELTA)
    print("=" * 76)
    print("Criterios declarados ANTES de calibrar (2026-12-01):")
    print("  C1 los 25 nodos originan error en el pico (tasa propia > 0)")
    print("  C2 la tasa propia de cada nodo cae en [p/4, 4p] de la p de su arquitectura")
    print("  C3 con el escalar por arquitectura, la e2e al pico cae en %.1f-%.1f %%" % (100 * banda[0], 100 * banda[1]))
    R = {z: Repeticion(z, TX) for z in "abcd"}
    e2e = lambda z, p: R[z].reproducir(R[z].plazos(p)[0])[0]
    p1 = biseca(lambda p: sum(e2e(z, p) for z in "abcd") / 4, centro)
    p2 = {z: biseca(lambda p: e2e(z, p), centro) for z in "abcd"}
    propuesta = {}
    for nombre, pz in (("PASADA 1 — constante unica (el hallazgo)", {z: p1 for z in "abcd"}),
                       ("PASADA 2 — escalar por arquitectura (A1, gobierna las campanas)", p2)):
        print("\n" + nombre)
        c = [True, True, True]
        for z in "abcd":
            r = R[z]
            dl, piso = r.plazos(pz[z])
            e, own, vis = r.reproducir(dl)
            tot = sum(own.values()) or 1
            c[2] &= banda[0] <= e <= banda[1]
            print("  arq-%s  p = %.3f %%   e2e al pico = %.2f %%   (%d transacciones, horas sim %s)"
                  % (z, 100 * pz[z], 100 * e, len(r.tx), ",".join(map(str, r.pico))))
            for n in r.svc:
                t = own[n] / max(1, vis[n])
                ok1, ok2 = t > 0, pz[z] / 4 <= t <= 4 * pz[z]
                c[0] &= ok1; c[1] &= ok2
                print("    %-14s %-10s plazo %5d -> %4d%s  propia %5.2f %%  %3.0f %% del origen (%3d)%s"
                      % (n, rol(r, n), r.N[n]["umbral"]["deadline_ms"], dl[n], "*" if piso[n] else " ",
                         100 * t, 100 * own[n] / tot, own[n],
                         "" if ok2 else "  <- C2" + (" (piso N10)" if piso[n] else "")))
            if nombre.startswith("PASADA 2"):
                propuesta[z] = {"p": pz[z], "e2e_pico": e,
                                "plazos": dl, "piso_n10": [n for n in r.svc if piso[n]],
                                "timeouts": {"%s->%s" % (u["from"], u["to"]): dl[u["to"]] + DELTA
                                             for u in r.sync}}
            por_rol = {}
            for n in r.svc:
                por_rol[rol(r, n)] = por_rol.get(rol(r, n), 0) + own[n]
            print("    origen por papel: " + "  ".join("%s %.0f %%" % (k, 100 * v / tot) for k, v in sorted(por_rol.items())))
        print("  C1 %s · C2 %s · C3 %s   (* = el piso de N10 manda sobre el cuantil)"
              % tuple("CUMPLE" if x else "NO CUMPLE" for x in c))
    print("\nVALIDACION FUERA DE MUESTRA: plazos ajustados con unos dias, e2e en los otros")
    dias = sorted({v[0][4] for v in TX.values()})
    for k in range(len(dias)):
        prueba = {dias[k], dias[(k + 1) % len(dias)]}
        ajuste = set(dias) - prueba
        Ra = {z: Repeticion(z, TX, ajuste) for z in "abcd"}
        Rp = {z: Repeticion(z, TX, prueba) for z in "abcd"}
        fila = []
        for z in "abcd":
            pa = biseca(lambda p: Ra[z].reproducir(Ra[z].plazos(p)[0])[0], centro)
            fila.append(Rp[z].reproducir(Ra[z].plazos(pa)[0])[0])
        print("  prueba dias %s: %s%s" % (sorted(prueba), "  ".join("%s %.2f %%" % (z, 100 * e) for z, e in zip("abcd", fila)),
                                         "" if all(banda[0] <= e <= banda[1] for e in fila) else "   <- fuera de banda"))
    if salida:
        json.dump({"regla": "S1 por cuantil, N10 como piso", "delta_ms": DELTA, "pico_frac": PICO_FRAC,
                   "banda": banda, "centro": centro, "p_pasada1": p1, "arquitecturas": propuesta},
                  open(salida, "w"), indent=1, sort_keys=True)
        print("\npropuesta (pasada 2) escrita en %s — NO aplicada al banco" % salida)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ventana", action="store_true", help="solo la ventana de operacion")
    ap.add_argument("--cuellos", action="store_true", help="la ventana, solo del cuello declarado")
    ap.add_argument("--medir", action="store_true",
                    help="mide el banco a 10 ms en [--desde, --hasta) y escribe --datos")
    ap.add_argument("--desde", default="2026-11-30 20:30:56",
                    help="inicio, UTC; por defecto el fin del calentamiento tras el reinicio E-66")
    ap.add_argument("--hasta", default=None, help="fin, UTC (por defecto: ahora, al minuto)")
    ap.add_argument("--datos", default=DATOS, help="JSON de la medida a 10 ms")
    ap.add_argument("--plazos", action="store_true",
                    help="S1: plazos por cuantil, dos pasadas, criterios C1-C3 y validacion fuera de muestra")
    ap.add_argument("--visitas", default=None, help="cache TSV de visitas (por defecto ~/.cache/banco/)")
    ap.add_argument("--propuesta", default=PROPUESTA, help="JSON donde se escribe la pasada 2")
    a = ap.parse_args()
    if a.plazos:
        import datetime as dt
        h = a.hasta or dt.datetime.utcnow().replace(minute=0, second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")
        cache = a.visitas or os.path.join(os.path.expanduser("~/.cache/banco"),
                                          "visitas-%s-%s.tsv" % (a.desde.replace(" ", "T"), h.replace(" ", "T")))
        os.makedirs(os.path.dirname(cache), exist_ok=True)
        seccion_plazos(visitas(a.desde, h, cache), salida=a.propuesta)
    elif a.medir:
        import datetime as dt
        h = a.hasta or dt.datetime.utcnow().replace(second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")
        medir(a.desde, h, a.datos)
    elif a.ventana or a.cuellos:
        seccion_ventana(solo_cuello=a.cuellos)
    else:
        seccion_flujo()
        seccion_servicio()
        seccion_ventana(solo_cuello=True)
