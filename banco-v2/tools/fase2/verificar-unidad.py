#!/usr/bin/env python3
"""Compara E[S] por nodo a los dos lados de un cambio, emparejando por fase del ciclo.

Nacio para T-228 (¿fue neutro el cambio de unidad?) y desde el 2026-11-30 sirve para
cualquier frontera: el A/B de E-62, el reinicio con kernel nuevo de E-66 (T-235).

    tools/fase2/verificar-unidad.py                      # desde el cambio por defecto
    tools/fase2/verificar-unidad.py --cambio 2026-11-10T04:30
    tools/fase2/verificar-unidad.py --cambio '2026-11-30 20:00:56' --calentamiento 20
    tools/fase2/verificar-unidad.py --cambio '2026-11-17 02:19:42' --hasta '2026-11-17 03:43:00'
    tools/fase2/verificar-unidad.py --total               # la medida vieja, con esperas
    tools/fase2/verificar-unidad.py --tol 5 --min-n 200

TIEMPO PROPIO (por defecto desde el 2026-11-30, E-65). `time_transaction` es la
duracion de la peticion VISTA EN ESE NODO, esperas aguas abajo incluidas, asi que
mover un nodo mueve a todos sus llamadores y la prueba de signos contaba un solo
efecto tantas veces como saltos tiene la cadena (E-65: 18 de 25, p = 0,043, con
un unico nodo tratado). Aqui se mide lo que el nodo gasta EL MISMO:

    propio = sum(time_transaction del nodo en la transaccion)
             - sum(hijos)   si el nodo llama en serie   (DOWNSTREAM_MODE=secuencial)
             - max(hijos)   si llama en paralelo        (DOWNSTREAM_MODE=paralelo)

dividido por las visitas del nodo en esa transaccion (ledger-*, audit-d entran
varias veces). Los hijos se encuentran por `id_transaccion` + `source_service`, y
el modo de cada nodo se lee del banco vivo, no se copia. Lo que queda en el tiempo
propio y no es computo del nodo —el salto de red y los dos Envoy— es constante a
los dos lados del cambio. `--total` recupera la medida vieja.

POR DIAS (`--dias N`, 2026-11-30, T-235). El modo por defecto compara las filas de
despues contra las de antes y su error estandar solo ve el ruido DENTRO de la ventana.
Pero el banco tiene variabilidad ENTRE dias simulados (T-217: ruido por dia y por zona),
y una ventana de 1 h es UN dia simulado: el control negativo del 2026-11-30 —la misma
prueba sobre una frontera falsa, sin cambio— dio 8 nodos «fuera» y 24 de 25 positivos,
p < 0,0001. Ese modo sobreafirma. `--dias N` toma cada hora de reloj (= un dia simulado
completo, todas las fases) como UNA observacion: compara la hora siguiente al
calentamiento contra las N horas anteriores al cambio, por nodo (z sobre la dispersion
entre dias) y en conjunto (mediana de los 25 desvios), y calibra el criterio contra si
mismo: cada dia previo contra los demas da la tasa de falsas alarmas.

CALENTAMIENTO. Tras un reinicio de pods el E[S] sale ~+5 % los primeros minutos
(JIT, E-52). `--calentamiento N` descarta N minutos despues del cambio, y `--hasta`
cierra la ventana de despues (para un A/B que ya se revirtio).

`--cambio` acepta ISO 8601 con o sin la `T`, con o sin segundos y con o sin `Z`
final, y tambien una fecha sola (= 00:00:00). Siempre se interpreta en UTC, que
es la zona de `event_timestamp`. El valor se NORMALIZA antes de entrar en el SQL:
ClickHouse no parsea `2026-11-10T04:30` y fallaba con un Code 41 que no decia
cual era la forma buena (E-61).

QUE COMPRUEBA Y POR QUE ASI. `UNIDAD_TRABAJO_MS` paso de 15 a 10 ms y los 25
`carga.media` se multiplicaron por 1,5 a la vez, asi que `W = carga.media x U` no
se movio y el `E[S]` de cada nodo tiene que ser EL MISMO. El checkpoint de T-228
es +-5 % por nodo.

El error que esta herramienta existe para evitar: comparar "antes" y "despues" a
secas. El banco tiene ciclo diario, asi que dos ventanas de reloj consecutivas
estan en FASES distintas y la diferencia que sale es del ciclo, no del cambio.
Aqui se compara SOLO contra las mismas horas simuladas de dias simulados
anteriores — la regla de D-B: toda medicion va condicionada a la fase del ciclo.

La hora simulada se reconstruye del reloj, que es determinista:
    hora_sim = ((ts - RELOJ_ORIGEN) / TIME_ACCELERATION) mod 24
Validado contra `banco.reloj` el 2026-11-10: coincide a 0,004 h.
"""
import argparse, datetime, json, math, re, subprocess, sys

ORIGEN = "2026-09-09 05:57:52"   # RELOJ_ORIGEN del generador (E-25)
ACEL = 150.0                     # TIME_ACCELERATION: s de reloj por hora simulada
CAMBIO = "2026-11-10 02:47:00"   # despliegue de T-228 (unidadMs 15 -> 10)


FORMAS = ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d")


def instante(txt):
    """Normaliza un instante a 'YYYY-MM-DD HH:MM:SS' en UTC para el SQL.

    ClickHouse solo parsea esa forma; aceptar aqui las variantes ISO evita el
    Code 41 del servidor, que ademas iba sin pista de cual era la forma buena.
    """
    t = (txt or "").strip().strip("'\"").replace("T", " ")
    if t.endswith("Z"):
        t = t[:-1].strip()
    t = re.sub(r"(?:[+-]\d{2}:?\d{2})$", "", t).strip()
    t = t.split(".")[0]
    for f in FORMAS:
        try:
            return datetime.datetime.strptime(t, f).strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            pass
    sys.exit("no entiendo el instante %r. Formas aceptadas (siempre UTC):\n"
             "  2026-11-10 04:30:00 · 2026-11-10T04:30 · 2026-11-10T04:30:00Z · 2026-11-10"
             % txt)


def ch(sql):
    pod = subprocess.run(["kubectl", "get", "pod", "-n", "banco-base", "-l", "app=clickhouse",
                          "-o", "jsonpath={.items[0].metadata.name}"],
                         capture_output=True, text=True).stdout.strip()
    if not pod:
        sys.exit("no encuentro el pod de ClickHouse (KUBECONFIG?)")
    r = subprocess.run(["kubectl", "exec", "-n", "banco-base", pod, "--",
                        "clickhouse-client", "-q", sql], capture_output=True, text=True)
    if r.returncode:
        sys.exit(r.stderr.strip()[:500])
    return [l.split("\t") for l in r.stdout.strip().split("\n") if l]


SQL = """
WITH toUnixTimestamp(toDateTime('{origen}','UTC')) AS origen,
     toDateTime('{cambio}','UTC') AS cambio,
     toDateTime('{desde}','UTC') AS desde,
     toDateTime('{hasta}','UTC') AS hasta
SELECT zona, app,
       countIf(lado = 1) AS n_desp, avgIf(v, lado = 1) AS desp, stddevSampIf(v, lado = 1) AS sd_desp,
       countIf(lado = 0) AS n_antes, avgIf(v, lado = 0) AS antes, stddevSampIf(v, lado = 0) AS sd_antes,
       countIf(v < 0) AS negativos
FROM (
    SELECT p.zona AS zona, p.app AS app, p.lado AS lado, p.fase AS fase,
           if({total}, p.tot, p.tot - if(p.app IN ({paralelos}), h.m, h.s)) / p.k AS v
    FROM (
        SELECT zona, replaceRegexpOne(id_recurso, '-[0-9]+$', '') AS app, id_transaccion,
               sum(time_transaction) AS tot, count() AS k,
               if(min(event_timestamp) >= desde, 1, 0) AS lado,
               floor(modulo((toUnixTimestamp(min(event_timestamp)) - origen)/{acel}, 24)*{cubos})/{cubos} AS fase
        FROM banco.trazas
        WHERE event_timestamp > cambio - INTERVAL {atras} HOUR AND event_timestamp < hasta
          AND (event_timestamp < cambio OR event_timestamp >= desde)
        GROUP BY zona, app, id_transaccion
    ) AS p
    LEFT JOIN (
        SELECT id_transaccion, source_service AS padre,
               sum(time_transaction) AS s, max(time_transaction) AS m
        FROM banco.trazas
        WHERE event_timestamp > cambio - INTERVAL {atras} HOUR AND event_timestamp < hasta
          AND (event_timestamp < cambio OR event_timestamp >= desde)
        GROUP BY id_transaccion, padre
    ) AS h ON p.id_transaccion = h.id_transaccion AND p.app = h.padre
)
WHERE fase IN (
      SELECT DISTINCT floor(modulo((toUnixTimestamp(event_timestamp) - origen)/{acel}, 24)*{cubos})/{cubos}
      FROM banco.trazas WHERE event_timestamp >= desde AND event_timestamp < hasta )
GROUP BY zona, app
HAVING n_desp >= {minn} AND n_antes >= {minn}
ORDER BY zona, app
FORMAT TSV
"""


SQL_DIA = """
WITH toDateTime('{a0}','UTC') AS a0
SELECT p.zona, p.app, avg(if({total}, p.tot, p.tot - if(p.app IN ({paralelos}), h.m, h.s)) / p.k), count()
FROM (SELECT zona, replaceRegexpOne(id_recurso, '-[0-9]+$', '') AS app, id_transaccion,
             sum(time_transaction) AS tot, count() AS k
      FROM banco.trazas WHERE event_timestamp >= a0 AND event_timestamp < a0 + INTERVAL 1 HOUR
      GROUP BY zona, app, id_transaccion HAVING min(event_timestamp) >= a0) AS p
LEFT JOIN (SELECT id_transaccion, source_service AS padre,
                  sum(time_transaction) AS s, max(time_transaction) AS m
      FROM banco.trazas WHERE event_timestamp >= a0 AND event_timestamp < a0 + INTERVAL 61 MINUTE
      GROUP BY id_transaccion, padre) AS h
ON p.id_transaccion = h.id_transaccion AND p.app = h.padre
GROUP BY p.zona, p.app
FORMAT TSV
"""


def por_dias(a, desde, par):
    """Una consulta por hora: el cruce de 49 h de golpe excede la memoria de ClickHouse (E-34)."""
    import statistics as st
    d0 = datetime.datetime.strptime(desde, "%Y-%m-%d %H:%M:%S")
    c = datetime.datetime.strptime(a.cambio, "%Y-%m-%d %H:%M:%S")
    ventanas = [0]
    w = -1
    while len(ventanas) <= a.dias:
        if d0 + datetime.timedelta(hours=w + 1) <= c:      # la hora previa entera cae ANTES del cambio
            ventanas.append(w)
        w -= 1
    d = {}
    for w in ventanas:
        a0 = (d0 + datetime.timedelta(hours=w)).strftime("%Y-%m-%d %H:%M:%S")
        for z, n, v, cnt in ch(SQL_DIA.format(a0=a0, total=1 if a.total else 0,
                                              paralelos=", ".join("'%s'" % p for p in par) or "''")):
            if int(cnt) >= a.min_n // 10:
                d.setdefault((z, n), {})[w] = float(v)
    print("E[S] %s POR DIAS SIMULADOS: la hora %s -> +1 h contra %d horas previas al cambio %s"
          % ("TOTAL" if a.total else "PROPIO", desde, a.dias, a.cambio))
    print("(cada hora de reloj = un dia simulado completo = una observacion)\n")
    print("%-3s %-14s %8s %7s %8s %7s %6s  %s" % ("arq", "nodo", "media", "sd/dia", "dia 0", "dif", "z", "rango"))
    zs, rel = {}, {}
    for (z, n), s in sorted(d.items()):
        ref = [s[w] for w in s if w < 0]
        if 0 not in s or len(ref) < max(5, a.dias // 2):
            continue
        m, sd = st.mean(ref), st.stdev(ref)
        zz = (s[0] - m) / sd if sd else 0.0
        zs[(z, n)] = zz
        for w in s:
            rel.setdefault(w, []).append(s[w] / m - 1)
        print("%-3s %-14s %8.2f %6.1f%% %8.2f %+6.1f%% %+6.2f  %d/%d%s"
              % (z, n, m, 100 * sd / m, s[0], 100 * (s[0] / m - 1), zz,
                 sum(r < s[0] for r in ref), len(ref), "  <-" if abs(zz) > 2 else ""))
    if not zs:
        print("sin nodos comparables"); return 1
    g = {w: 100 * st.median(v) for w, v in rel.items() if len(v) >= len(zs) // 2}
    r = [g[w] for w in g if w < 0]
    zg = (g[0] - st.mean(r)) / st.stdev(r)
    fuera = sum(abs(v) > 2 for v in zs.values())
    # control: cada dia previo contra los demas, con el mismo criterio
    fa = []
    for w0 in [w for w in g if w < 0]:
        k = 0
        for key, s in d.items():
            ref = [s[w] for w in s if w < 0 and w != w0]
            if w0 in s and len(ref) > 2 and st.stdev(ref):
                k += abs((s[w0] - st.mean(ref)) / st.stdev(ref)) > 2
        fa.append(k)
    print("\nCONJUNTO: desplazamiento del dia 0 (mediana de %d nodos) %+.2f %% · entre dias sd %.2f %%"
          " · z = %+.2f · %s" % (len(zs), g[0], st.stdev(r), zg,
                                 "FUERA de lo normal" if abs(zg) > 2 else "dentro de lo normal"))
    print("POR NODO: %d con |z| > 2 · control (cada dia previo contra los demas): media %.1f, "
          "maximo %d, dias con >= %d: %d de %d"
          % (fuera, st.mean(fa), max(fa), fuera, sum(f >= fuera for f in fa), len(fa)))
    print("Ojo: un reinicio de pods SIN otro cambio ya desplaza nodos sueltos ±10-18 % (E-68).")
    print("Un cambio que reinicia pods no se separa de ese sorteo con un solo reinicio.")
    return 2 if abs(zg) > 2 else 0


def paralelos():
    """Nodos con DOWNSTREAM_MODE=paralelo, leidos de los deployments vivos."""
    out = []
    for ns in ("arq-a", "arq-b", "arq-c", "arq-d"):
        r = subprocess.run(["kubectl", "get", "deploy", "-n", ns, "-o", "json"],
                           capture_output=True, text=True)
        if r.returncode:
            continue
        for it in json.loads(r.stdout)["items"]:
            env = {e["name"]: e.get("value") for e in
                   it["spec"]["template"]["spec"]["containers"][0].get("env", [])}
            if env.get("DOWNSTREAM_MODE") == "paralelo":
                out.append(env.get("APP_NAME") or it["metadata"]["name"])
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cambio", default=CAMBIO, help="instante del despliegue (UTC)")
    ap.add_argument("--tol", type=float, default=5.0, help="tolerancia en %% (checkpoint: 5)")
    ap.add_argument("--min-n", type=int, default=100, help="filas minimas por lado y nodo")
    ap.add_argument("--cubos", type=int, default=2, help="cubos por hora simulada al emparejar fase")
    ap.add_argument("--atras", type=int, default=12, help="horas de reloj de historia que se miran")
    ap.add_argument("--calentamiento", type=float, default=0.0,
                    help="minutos que se descartan despues del cambio (JIT, E-52)")
    ap.add_argument("--hasta", default=None, help="fin de la ventana de despues (UTC); por defecto, ahora")
    ap.add_argument("--dias", type=int, default=0,
                    help="comparar POR DIAS simulados contra N horas previas (recomendado: 48)")
    ap.add_argument("--total", action="store_true",
                    help="medir time_transaction con esperas aguas abajo (la medida de antes de E-65)")
    a = ap.parse_args()
    a.cambio = instante(a.cambio)
    c = datetime.datetime.strptime(a.cambio, "%Y-%m-%d %H:%M:%S")
    desde = (c + datetime.timedelta(minutes=a.calentamiento)).strftime("%Y-%m-%d %H:%M:%S")
    hasta = instante(a.hasta) if a.hasta else \
        datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    par = paralelos()
    if not a.total and not par:
        print("aviso: no leo ningun nodo en paralelo del cluster; el tiempo propio de los")
        print("nodos de entrada en abanico saldra restando la SUMA de sus hijos.")

    if a.dias:
        return por_dias(a, desde, par)
    print("aviso: el modo por filas sobreafirma entre dias distintos (control negativo de T-235);")
    print("para concluir sobre un cambio, usar --dias 48.\n")
    filas = ch(SQL.format(origen=ORIGEN, cambio=a.cambio, desde=desde, hasta=hasta, acel=ACEL,
                          cubos=a.cubos, minn=a.min_n, atras=a.atras,
                          total=1 if a.total else 0,
                          paralelos=", ".join("'%s'" % p for p in par) or "''"))
    if not filas:
        print("Sin pares comparables todavia: hace falta mas corpus DESPUES del cambio,")
        print("o bajar --min-n. El emparejamiento exige la misma fase del ciclo a los dos")
        print("lados, asi que no hay nada que comparar hasta que el reloj simulado vuelva")
        print("a pasar por las mismas horas (1 h de reloj = 1 dia simulado).")
        return 1

    print("E[S] %s por nodo, EMPAREJADO POR FASE del ciclo (cubos de %.2f h simulada)"
          % ("TOTAL (con esperas aguas abajo)" if a.total else "PROPIO (sin hijos, E-65)",
             1.0 / a.cubos))
    print("cambio: %s · despues: %s -> %s · tolerancia: +-%.0f %%"
          % (a.cambio, desde, hasta, a.tol))
    if not a.total:
        print("en paralelo (se resta el hijo mas lento): %s" % (", ".join(par) or "ninguno"))
    print()
    print("%-3s %-14s %7s %8s %7s %8s %8s %8s  %s"
          % ("arq", "nodo", "n_ant", "ant ms", "n_desp", "desp ms", "dif", "+-2EE", "veredicto"))
    peor, fuera, ruido = 0.0, [], []
    negs = []
    for z, nodo, nd, d, sdd, na, an, sda, ng in filas:
        if int(ng):
            negs.append("%s/%s %s" % (z, nodo, ng))
        d, an, sdd, sda = float(d), float(an), float(sdd or 0), float(sda or 0)
        nd, na = int(nd), int(na)
        dif = 100.0 * (d - an) / an if an else 0.0
        # error estandar de la DIFERENCIA de medias, en % de la media de antes.
        # E[S] es de cola larga, asi que con n pequeno el ruido es grande: sin
        # esto, cada repeticion invita a concluir que el cambio no fue neutro.
        ee = 100.0 * math.sqrt(sdd * sdd / nd + sda * sda / na) / an if an else 0.0
        sig = abs(dif) > 2 * ee                       # distinguible del ruido
        if abs(dif) > abs(peor):
            peor = dif
        if abs(dif) > a.tol and sig:
            fuera.append((z, nodo, dif, ee)); v = "FUERA"
        elif abs(dif) > a.tol:
            ruido.append((z, nodo, dif, ee)); v = "ruido"
        else:
            v = "OK"
        print("%-3s %-14s %7d %8.2f %7d %8.2f %+7.1f%% %7.1f%%  %s"
              % (z, nodo, na, an, nd, d, dif, 2 * ee, v))
    print("\nnodos comparados: %d · peor desvio: %+.1f %% · fuera de banda Y significativos: %d"
          % (len(filas), peor, len(fuera)))
    # Prueba de signos. Es la que importa: desvios dentro del ruido NODO A NODO
    # pueden ser un sesgo sistematico si casi todos van en la misma direccion, y
    # eso no lo ve ninguna comparacion por nodo. P(>= k de n por azar), binomial.
    # Con --total esta prueba mide la TOPOLOGIA, no el efecto (E-65): un nodo
    # movido arrastra a sus llamadores y cuenta varias veces. Con el tiempo propio
    # cada nodo es su propia observacion, y un efecto comun a todos —un kernel
    # distinto, un coinquilino— es justo lo que la prueba debe detectar.
    pos = sum(1 for f in filas if float(f[3]) > float(f[6]))
    n = len(filas)
    if n:
        p = sum(math.comb(n, i) for i in range(max(pos, n - pos), n + 1)) / 2.0 ** n * 2
        print("prueba de signos: %d de %d desvios POSITIVOS  ->  p = %.4f %s"
              % (pos, n, min(p, 1.0),
                 "(SESGO SISTEMATICO: no es ruido)" if p < 0.05 else "(compatible con ruido)"))
        if a.total:
            print("  ojo (E-65): con --total un nodo movido arrastra a sus llamadores; la prueba")
            print("  cuenta el mismo efecto una vez por salto. Usar el tiempo propio para concluir.")
    if negs:
        print("transacciones con tiempo propio NEGATIVO (hijo mas largo que el padre: timeout o")
        print("ventana cortada): " + ", ".join(negs))
    if ruido:
        print("fuera de la banda pero DENTRO del ruido (|dif| <= 2 EE), o sea no concluyentes: "
              + ", ".join("%s/%s (%+.1f %% con +-%.1f %%)" % (z, n, dd, 2 * e)
                          for z, n, dd, e in ruido))
    if fuera:
        print("CHECKPOINT NO CUMPLIDO en: "
              + ", ".join("%s/%s (%+.1f %% con +-%.1f %%)" % (z, n, dd, 2 * e)
                          for z, n, dd, e in fuera))
        print("Antes de concluir que el cambio no fue neutro, descartar: (1) muestras cortas")
        print("—subir --min-n y esperar mas corpus—; (2) coinquilinos del host en uno de los")
        print("dos lados: `tools/banco-metrics`.")
        return 2
    print("CHECKPOINT CUMPLIDO: el trabajo absoluto se conserva en los %d nodos comparados."
          % len(filas))
    return 0


if __name__ == "__main__":
    sys.exit(main())
