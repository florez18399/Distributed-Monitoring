#!/usr/bin/env python3
"""Genera los dashboards de Fase 6. Fuente unica: este fichero.

El JSON de Grafana se ESCRIBE, no se exporta desde la UI. Un dashboard editado a
mano en el navegador vive en el PVC y se pierde en cuanto el PVC se recrea; peor,
deja de ser reproducible — que es la misma leccion de T-031 con `:latest`. Aqui
el JSON es un artefacto derivado, como values-<id>.yaml lo es del manifiesto.

Salida: k8s/paneles/*.json, que desplegar.sh empaqueta en el ConfigMap
`grafana-paneles` y Grafana provisiona en solo lectura.
"""
import json
import os
import re
import sys

DS = {"type": "grafana-clickhouse-datasource", "uid": "clickhouse-uid"}
RUTA = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                    "..", "..", "k8s", "paneles")


def q(sql, formato=1, ref="A"):
    """formato 1 = serie temporal, 2 = tabla (convenio del plugin ClickHouse)."""
    return {"refId": ref, "datasource": DS, "editorType": "sql",
            "queryType": "table", "format": formato, "rawSql": sql.strip()}


def panel(tipo, titulo, gp, targets, **extra):
    p = {"type": tipo, "title": titulo, "datasource": DS, "gridPos": gp,
         "targets": targets, "id": panel.n}
    panel.n += 1
    p.update(extra)
    return p


panel.n = 1


def campos(unidad, dec=None, **kw):
    return {"defaults": dict({"unit": unidad, "decimals": dec}, **kw),
            "overrides": []}


FILTRO = "$__timeFilter(event_timestamp) AND zona = '$zona'"


# =============================================================================
# 6.1 — Vista general por arquitectura
# =============================================================================
# Los cuatro golden signals de [Beyer-2016-SRE] mas las dos cosas que este banco
# tiene y un dashboard operativo corriente no: la CAUSA del error (E-2) y la
# falla gris del mecanismo D, que por definicion no aparece en la tasa de error.
def vista_general():
    ps = []

    # --- Fila 1: el estado en seis numeros -----------------------------------
    resumen = [
        ("Peticiones/s", "count() / $__interval_s", "reqps", 2),
        ("Transacciones/s", "uniqExact(id_transaccion) / $__interval_s", "reqps", 2),
        # Saltos por transaccion: es una propiedad de la TOPOLOGIA, no del
        # trafico, y por eso sirve de comprobacion de que la arquitectura
        # desplegada es la declarada (a = 1,736 y b = 4,000 en el manifiesto).
        ("Saltos/transaccion", "count() / uniqExact(id_transaccion)", "none", 2),
        ("Latencia p95", "quantileExact(0.95)(time_transaction)", "ms", 0),
        ("Errores 5xx", "100 * countIf(status_response >= 500) / count()", "percent", 2),
        ("Degradadas (falla gris)",
         "100 * countIf(causa_error = 'degradado') / count()", "percent", 2),
    ]
    for i, (titulo, expr, unidad, dec) in enumerate(resumen):
        ps.append(panel(
            "stat", titulo, {"h": 4, "w": 4, "x": 4 * i, "y": 0},
            [q("SELECT %s AS valor FROM banco.trazas WHERE %s" % (expr, FILTRO), 2)],
            fieldConfig=campos(unidad, dec),
            options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "",
                                       "values": False},
                     "textMode": "auto", "colorMode": "value",
                     "graphMode": "none"}))

    # --- Trafico y latencia --------------------------------------------------
    ps.append(panel(
        "timeseries", "Trafico — peticiones/s y transacciones/s",
        {"h": 8, "w": 12, "x": 0, "y": 4},
        [q("""
SELECT $__timeInterval(event_timestamp) AS time,
       count()                     / $__interval_s AS "peticiones/s",
       uniqExact(id_transaccion)   / $__interval_s AS "transacciones/s"
FROM banco.trazas WHERE %s
GROUP BY time ORDER BY time""" % FILTRO)],
        fieldConfig=campos("reqps", 2,
                           custom={"fillOpacity": 10, "lineWidth": 2})))

    # p50 y p95 juntos porque la LINEA BASE de este banco ya es bimodal: el
    # shedding produce p50 ~100 ms y p95 ~1 500 ms en operacion normal. Mirar
    # solo la media esconde exactamente el fenomeno que se quiere medir.
    ps.append(panel(
        "timeseries", "Latencia — p50 / p95 / p99",
        {"h": 8, "w": 12, "x": 12, "y": 4},
        [q("""
SELECT $__timeInterval(event_timestamp) AS time,
       quantileExact(0.50)(time_transaction) AS p50,
       quantileExact(0.95)(time_transaction) AS p95,
       quantileExact(0.99)(time_transaction) AS p99
FROM banco.trazas WHERE %s
GROUP BY time ORDER BY time""" % FILTRO)],
        fieldConfig=campos("ms", 0, custom={"lineWidth": 2})))

    # --- Errores: separados por clase Y por causa ----------------------------
    ps.append(panel(
        "timeseries", "Errores — 5xx y 4xx por separado",
        {"h": 8, "w": 12, "x": 0, "y": 12},
        [q("""
SELECT $__timeInterval(event_timestamp) AS time,
       100 * countIf(status_response >= 500) / count() AS "5xx %%",
       100 * countIf(status_response >= 400 AND status_response < 500) / count() AS "4xx %%"
FROM banco.trazas WHERE %s
GROUP BY time ORDER BY time""" % FILTRO)],
        fieldConfig=campos("percent", 2, custom={"lineWidth": 2}),
        description="El 4xx es un rasgo INDEPENDIENTE del estado del servidor: "
                    "deberia mantenerse plano mientras el 5xx sube y baja con el "
                    "ciclo. Si se mueven juntos, algo esta mal."))

    ps.append(panel(
        "timeseries", "Causa del error (E-2)",
        {"h": 8, "w": 12, "x": 12, "y": 12},
        [q("""
SELECT $__timeInterval(event_timestamp) AS time,
       countIf(causa_error = 'shed')        AS "saturacion (shedding)",
       countIf(causa_error = 'deadline')    AS "deadline propio",
       countIf(causa_error = 'dependencia') AS "dependencia (cascada)",
       countIf(causa_error = 'degradado')   AS "degradado (200, falla gris)",
       countIf(causa_error = 'interno')     AS "interno"
FROM banco.trazas WHERE %s
GROUP BY time ORDER BY time""" % FILTRO)],
        fieldConfig=campos("short", 0,
                           custom={"fillOpacity": 60,
                                   "stacking": {"mode": "normal", "group": "A"},
                                   "lineWidth": 0}),
        description="Los tres 503 del motor son el mismo codigo de estado. Esta "
                    "columna es lo unico que los separa, y sin ella el ground "
                    "truth de Fase 4 es ambiguo. 'degradado' NO es un 503: es un "
                    "200 con el cuerpo recortado."))

    # --- La falla gris, que por definicion no esta en la tasa de error -------
    ps.append(panel(
        "timeseries", "Falla gris — tamano de respuesta",
        {"h": 8, "w": 12, "x": 0, "y": 20},
        [q("""
SELECT $__timeInterval(event_timestamp) AS time,
       avg(resp_body_size)                 AS "bytes medios",
       quantileExact(0.05)(resp_body_size) AS "p05 bytes"
FROM banco.trazas WHERE %s AND status_response < 400
GROUP BY time ORDER BY time""" % FILTRO)],
        fieldConfig=campos("bytes", 0, custom={"lineWidth": 2}),
        description="El mecanismo D con politica 'parcial' responde 200 con un "
                    "cuerpo pequeno. El codigo de estado no delata nada y la "
                    "latencia ENGANA — la respuesta degradada es mas rapida que "
                    "la sana, porque se salta el trabajo. La caida del p05 del "
                    "tamano es la senal."))

    ps.append(panel(
        "table", "Por servicio — golden signals",
        {"h": 8, "w": 12, "x": 12, "y": 20},
        [q("""
SELECT id_recurso                                             AS servicio,
       round(count() / $__interval_s, 2)                      AS "req/s",
       round(quantileExact(0.50)(time_transaction))           AS "p50 ms",
       round(quantileExact(0.95)(time_transaction))           AS "p95 ms",
       round(100 * countIf(status_response >= 500) / count(), 2) AS "5xx %%",
       round(100 * countIf(status_response >= 400 AND status_response < 500) / count(), 2) AS "4xx %%",
       round(100 * countIf(causa_error = 'degradado') / count(), 2) AS "degrad %%",
       round(avg(resp_body_size))                             AS "bytes"
FROM banco.trazas WHERE %s
GROUP BY servicio ORDER BY "req/s" DESC""" % FILTRO, 2)]))

    # --- Aristas: la topologia tal como la ejerce el trafico -----------------
    # Es la granularidad C de Fase 5 dibujada en vivo. El exterior se colapsa a
    # UN nodo: `source_service` lleva el id de sesion y sin normalizar da
    # 215 955 origenes distintos.
    ps.append(panel(
        "table", "Aristas — la topologia que el trafico realmente recorre",
        {"h": 8, "w": 24, "x": 0, "y": 28},
        [q("""
SELECT concat(if(consumer_type = 'external', 'externo', source_service),
              '  ->  ', id_recurso)                           AS arista,
       count()                                                AS peticiones,
       round(count() / $__interval_s, 2)                      AS "req/s",
       round(quantileExact(0.95)(time_transaction))           AS "p95 ms",
       round(100 * countIf(status_response >= 500) / count(), 2) AS "5xx %%",
       round(100 * countIf(causa_error != '') / count(), 2)   AS "no-normal %%",
       round(avg(resp_body_size))                             AS "bytes"
FROM banco.trazas WHERE %s
GROUP BY arista ORDER BY peticiones DESC""" % FILTRO, 2)]))

    return {
        "uid": "banco-6-1-vista-general",
        "title": "6.1 · Vista general por arquitectura",
        "description": "Golden signals por arquitectura, mas la causa del error "
                       "y la falla gris — las dos cosas que este banco produce a "
                       "proposito y un dashboard operativo corriente no muestra.",
        "tags": ["banco", "fase6", "operativo"],
        "timezone": "browser",
        "schemaVersion": 39,
        "version": 1,
        "refresh": "30s",
        "time": {"from": "now-1h", "to": "now"},
        "templating": {"list": [{
            "name": "zona", "label": "Arquitectura", "type": "query",
            "datasource": DS, "refresh": 1, "includeAll": False, "multi": False,
            # El selector SE PUEBLA DEL DATO, no de una lista escrita a mano:
            # desplegar una arquitectura nueva la hace aparecer aqui sola.
            "query": {"refId": "zona", "datasource": DS, "editorType": "sql",
                      "queryType": "table", "format": 2,
                      "rawSql": "SELECT DISTINCT zona FROM banco.trazas ORDER BY zona"},
            "current": {}, "options": [],
        }]},
        "panels": ps,
    }


# =============================================================================
# 6.3 — Series de Fase 5
# =============================================================================
# NO es un dashboard operativo: es un INSPECTOR DE DATASET. 6.1 mira el banco en
# vivo; este mira lo que `ventanear.py` dejo escrito en banco.series, que es la
# entrada de los modelos de Fase 7. Son objetos distintos y se confunden con
# facilidad — una serie bonita en 6.1 no dice nada sobre si el dataset derivado
# es utilizable.
#
# Por eso las consultas NO llevan $__timeFilter: un dataset es una ventana
# historica fija, y filtrarlo por el rango del navegador lo vaciaria. El rango
# propio del dataset se imprime arriba para que el selector se pueda ajustar.
DS_FILTRO = "dataset_id = '$dataset'"


def series_fase5():
    ps = []

    # --- Fila 1: que es este dataset ----------------------------------------
    # Leido de banco.datasets, no de banco.series: el catalogo es la fuente de
    # verdad sobre los tres ejes con que se construyo, y comprobar que coincide
    # con lo que hay en la tabla es media verificacion gratis.
    meta = [
        ("Arquitectura", "any(zona)", "none"),
        ("Granularidad", "toString(any(granularidad))", "none"),
        ("Ventana W", "any(ventana_seg)", "s"),
        ("Stride s", "any(stride_seg)", "s"),
        ("Solape W/s", "round(any(ventana_seg) / any(stride_seg), 1)", "none"),
        ("Particion", "any(particion)", "none"),
    ]
    for i, (titulo, expr, unidad) in enumerate(meta):
        ps.append(panel(
            "stat", titulo, {"h": 3, "w": 4, "x": 4 * i, "y": 0},
            [q("SELECT %s AS v FROM banco.datasets WHERE %s" % (expr, DS_FILTRO), 2)],
            fieldConfig=campos(unidad),
            options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "",
                                       "values": False},
                     "textMode": "auto", "colorMode": "none", "graphMode": "none"}))

    ps.append(panel(
        "stat", "Rango del dataset — ajusta aqui el selector de tiempo",
        {"h": 3, "w": 12, "x": 0, "y": 3},
        [q("""
SELECT concat(formatDateTime(any(rango_ini), '%%Y-%%m-%%d %%H:%%M'), '   ->   ',
              formatDateTime(any(rango_fin), '%%Y-%%m-%%d %%H:%%M')) AS rango
FROM banco.datasets WHERE %s""" % DS_FILTRO, 2)],
        options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "",
                                   "values": False},
                 "textMode": "value", "colorMode": "none", "graphMode": "none"},
        description="Las series de este panel viven en este rango. Si los paneles "
                    "de abajo salen vacios es que el selector de tiempo de Grafana "
                    "no lo cubre — no que el dataset este mal."))

    ps.append(panel(
        "stat", "Entidades", {"h": 3, "w": 4, "x": 12, "y": 3},
        [q("SELECT uniqExact(entidad) AS v FROM banco.series WHERE %s" % DS_FILTRO, 2)],
        fieldConfig=campos("none"),
        options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "",
                                   "values": False}, "textMode": "auto",
                 "colorMode": "none", "graphMode": "none"}))
    ps.append(panel(
        "stat", "Ventanas", {"h": 3, "w": 4, "x": 16, "y": 3},
        [q("SELECT uniqExact(ventana_ini) AS v FROM banco.series WHERE %s" % DS_FILTRO, 2)],
        fieldConfig=campos("none"),
        options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "",
                                   "values": False}, "textMode": "auto",
                 "colorMode": "none", "graphMode": "none"}))
    ps.append(panel(
        "stat", "Estadisticos", {"h": 3, "w": 4, "x": 20, "y": 3},
        [q("SELECT uniqExact(estadistico) AS v FROM banco.series WHERE %s" % DS_FILTRO, 2)],
        fieldConfig=campos("none"),
        options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "",
                                   "values": False}, "textMode": "auto",
                 "colorMode": "none", "graphMode": "none"}))

    # --- La serie elegida, una linea por entidad -----------------------------
    ps.append(panel(
        "timeseries", "$estadistico — una serie por entidad",
        {"h": 9, "w": 24, "x": 0, "y": 6},
        [q("""
SELECT ventana_ini AS time, entidad, valor
FROM banco.series
WHERE %s AND estadistico = '$estadistico' AND NOT isNaN(valor)
ORDER BY time""" % DS_FILTRO, 1)],
        fieldConfig=campos("none", custom={"lineWidth": 1, "fillOpacity": 5,
                                           "showPoints": "never"}),
        description="Esto es literalmente lo que consumira un modelo de Fase 7: "
                    "una matriz entidad x tiempo para un estadistico. Las NaN se "
                    "excluyen aqui y se cuentan en el panel de abajo — dibujarlas "
                    "como ceros seria inventar dato."))

    # --- Adecuacion de muestreo: el criterio de T-038, dibujado --------------
    # D-B se resolvio midiendo, no discutiendo: el criterio p05 >= 20 se cumple
    # en la fase activa del ciclo y falla en el valle. Esta es esa medicion
    # puesta donde se ve, en vez de en una tabla de un informe.
    ps.append(panel(
        "timeseries", "Adecuacion de muestreo — n_filas por ventana (T-038 / D-B)",
        {"h": 8, "w": 12, "x": 0, "y": 15},
        [q("""
SELECT ventana_ini AS time, entidad, valor
FROM banco.series
WHERE %s AND estadistico = 'n_filas'
ORDER BY time""" % DS_FILTRO, 1)],
        fieldConfig={"defaults": {"unit": "none", "custom": {
            "lineWidth": 1, "fillOpacity": 0, "showPoints": "never",
            "thresholdsStyle": {"mode": "line"}},
            "thresholds": {"mode": "absolute", "steps": [
                {"color": "red", "value": None}, {"color": "green", "value": 20}]}},
            "overrides": []},
        description="La linea en 20 es el criterio de T-038. D-B lo dejo "
                    "condicionado a la fase del ciclo: por debajo en el valle NO "
                    "es un defecto de muestreo, es el fenomeno — un sistema real "
                    "tampoco tiene trafico de madrugada, y el valle es justo donde "
                    "los detectores producen falsos positivos."))

    ps.append(panel(
        "table", "p05 de n_filas por entidad — el numero que T-038 exige",
        {"h": 8, "w": 12, "x": 12, "y": 15},
        [q("""
SELECT entidad,
       round(quantileExact(0.05)(valor)) AS "p05",
       round(quantileExact(0.50)(valor)) AS "mediana",
       round(quantileExact(0.95)(valor)) AS "p95",
       min(valor)                        AS "minimo",
       countIf(valor < 20)               AS "ventanas < 20",
       round(100 * countIf(valor < 20) / count(), 1) AS "%% pobres"
FROM banco.series
WHERE %s AND estadistico = 'n_filas'
GROUP BY entidad ORDER BY "p05" ASC""" % DS_FILTRO, 2)],
        description="Ordenada por p05 ascendente: la primera fila es el servicio "
                    "mas pobre, que es el que T-038 nombra explicitamente."))

    # --- Que estadisticos NO son calculables --------------------------------
    # El panel que ningun dashboard operativo tendria, y que aqui es de los mas
    # informativos: lat_asimetria y lat_curtosis son NaN cuando la ventana no
    # tiene bastantes muestras. Un modelo alimentado con esa columna recibe
    # huecos, y conviene saberlo ANTES de entrenar, no despues.
    ps.append(panel(
        "table", "Cobertura — ventanas sin estadistico definido (NaN)",
        {"h": 9, "w": 12, "x": 0, "y": 23},
        [q("""
SELECT estadistico,
       count()                                          AS "ventanas",
       countIf(isNaN(valor))                            AS "NaN",
       round(100 * countIf(isNaN(valor)) / count(), 1)  AS "%% NaN",
       round(minIf(valor, NOT isNaN(valor)), 3)         AS "min",
       round(avgIf(valor, NOT isNaN(valor)), 3)         AS "media",
       round(maxIf(valor, NOT isNaN(valor)), 3)         AS "max"
FROM banco.series WHERE %s
GROUP BY estadistico ORDER BY "%% NaN" DESC, estadistico""" % DS_FILTRO, 2)],
        description="Un estadistico con 40 %% de NaN no es una columna del "
                    "dataset: es una columna con huecos, y el modelo tiene que "
                    "saber que hacer con ellos. Los momentos de orden alto "
                    "(asimetria, curtosis) son los primeros en caer cuando la "
                    "ventana tiene pocas muestras."))

    ps.append(panel(
        "table", "Por entidad — resumen de todos los estadisticos",
        {"h": 9, "w": 12, "x": 12, "y": 23},
        [q("""
SELECT entidad, estadistico,
       round(avgIf(valor, NOT isNaN(valor)), 3) AS "media",
       round(stddevPopIf(valor, NOT isNaN(valor)), 3) AS "desv",
       round(maxIf(valor, NOT isNaN(valor)), 3) AS "max"
FROM banco.series
WHERE %s AND estadistico IN ('tasa_error','tasa_shed','tasa_degradado',
                             'tasa_4xx','lat_p95','lat_cv','resp_bytes_cv')
GROUP BY entidad, estadistico ORDER BY entidad, estadistico""" % DS_FILTRO, 2)],
        description="Restringido a los estadisticos que trazan a un mecanismo de "
                    "Fase 4. Una entidad con media y desviacion 0 en todos ellos "
                    "no aporta variable dependiente al experimento."))

    # --- Comparativa entre datasets -----------------------------------------
    # El unico panel que NO filtra por $dataset, a proposito: los tres ejes de
    # Fase 5 son variables experimentales, y su efecto solo se ve comparando
    # datasets entre si.
    ps.append(panel(
        "table", "Todos los datasets — los tres ejes de Fase 5 uno al lado del otro",
        {"h": 8, "w": 24, "x": 0, "y": 32},
        [q("""
SELECT d.dataset_id                                  AS dataset,
       d.zona                                        AS arq,
       toString(d.granularidad)                      AS gran,
       d.ventana_seg                                 AS "W",
       d.stride_seg                                  AS "s",
       d.particion                                   AS particion,
       d.campana                                     AS campana,
       uniqExact(s.entidad)                          AS entidades,
       uniqExact(s.ventana_ini)                      AS ventanas,
       count()                                       AS filas,
       round(100 * countIf(isNaN(s.valor)) / count(), 1) AS "%% NaN"
FROM banco.datasets AS d
LEFT JOIN banco.series AS s ON s.dataset_id = d.dataset_id
GROUP BY dataset, arq, gran, "W", "s", particion, campana
ORDER BY dataset""", 2)],
        description="`campana` vacio = dataset EXPLORATORIO, sin ground truth "
                    "declarado (T-210). Los ocho primeros lo son, y ademas son "
                    "anteriores a la frontera E-17, asi que no deben cruzarse con "
                    "los posteriores."))

    return {
        "uid": "banco-6-3-series-fase5",
        "title": "6.3 · Series de Fase 5",
        "description": "Inspector de los datasets que produce ventanear.py. Mira "
                       "banco.series, no banco.trazas: es lo que consumiran los "
                       "modelos de Fase 7, no lo que hace el banco ahora.",
        "tags": ["banco", "fase6", "fase5", "dataset"],
        "timezone": "browser",
        "schemaVersion": 39,
        "version": 1,
        "refresh": "",
        # Rango ancho a proposito: los datasets son ventanas historicas y con
        # `now-1h` el dashboard nace vacio, que parece un fallo y no lo es.
        "time": {"from": "now-7d", "to": "now"},
        "templating": {"list": [
            {"name": "dataset", "label": "Dataset", "type": "query",
             "datasource": DS, "refresh": 1, "includeAll": False, "multi": False,
             "query": {"refId": "dataset", "datasource": DS, "editorType": "sql",
                       "queryType": "table", "format": 2,
                       "rawSql": "SELECT dataset_id FROM banco.datasets "
                                 "ORDER BY creado DESC"},
             "current": {}, "options": []},
            {"name": "estadistico", "label": "Estadistico", "type": "query",
             "datasource": DS, "refresh": 2, "includeAll": False, "multi": False,
             # refresh 2 = al cambiar el rango; depende de $dataset, asi que se
             # repuebla cuando el dataset cambia.
             "query": {"refId": "estadistico", "datasource": DS,
                       "editorType": "sql", "queryType": "table", "format": 2,
                       "rawSql": "SELECT DISTINCT estadistico FROM banco.series "
                                 "WHERE dataset_id = '$dataset' "
                                 "ORDER BY estadistico"},
             "current": {}, "options": []},
        ]},
        "panels": ps,
    }


# =============================================================================
# 6.5 — Explorador de estadisticos (2026-09-15)
# =============================================================================
# El hueco entre 6.1 y 6.3. 6.1 agrega por `$__interval`, que Grafana elige
# segun el zoom: el ancho de ventana del estadistico CAMBIA al hacer zoom, y un
# p95 "de 30 s" y uno "de 10 min" no son el mismo estadistico. 6.3 solo ve lo que
# ventanear.py ya materializo. Aqui la ventana W y el solape son VARIABLES del
# tablero, el estadistico sale del MISMO catalogo que usa el ventaneo, y el
# rango del navegador solo decide que tramo se mira: moverlo desliza la ventana.
#
# Semantica de cada punto: el valor pintado en t resume [t - W, t). Se dibuja al
# FINAL de la ventana porque es lo que un detector puede saber en el instante t.
#
# Stride automatico: s = W/K mientras el rango quepa en MAX_PUNTOS ventanas; si
# no, s crece en multiplos de W (sin solape, con huecos entre ventanas). W no
# cambia nunca con el zoom — solo la densidad de muestreo de la ventana movil.
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                "..", "ventaneo"))
from catalogo import CATALOGO, GRANULARIDADES  # noqa: E402

MAX_PUNTOS = 1500

# E-27 (2026-09-15). El enum `format` del plugin ClickHouse 4.x es 0 = serie
# temporal, 1 = tabla, 2 = logs, 3 = trazas — NO el que dice el docstring de q().
# Con 1, una consulta (time, entidad, valor) vuelve como UNA tabla larga; con 0
# vuelve ancha, una serie por valor de `entidad` como etiqueta. 6.1 y 6.3 usan
# el convenio viejo y se ven bien por casualidad (sus series ya son anchas).
SERIE, TABLA = 0, 1


def _aceleracion():
    """TIME_ACCELERATION del generador desplegado (s reales por hora simulada).
    Se lee del manifiesto para que las etiquetas "h sim" no mientan si cambia."""
    ruta = os.path.join(RUTA, "..", "base", "40-gateway-observabilidad.yaml")
    m = re.search(r'TIME_ACCELERATION,\s*value:\s*"(\d+(?:\.\d+)?)"', open(ruta).read())
    return float(m.group(1)) if m else 150.0


def _custom(nombre, etiqueta, pares, multi=False, actual=None):
    """Variable custom `texto : valor`. Grafana separa opciones por coma y texto
    de valor por ' : ' (el ULTIMO), asi que ninguno de los dos puede contener
    ' : ' y las comas de ambos van escapadas. Se comprueba aqui, no en el
    navegador."""
    for t, v in pares:
        assert " : " not in v and " : " not in t, (nombre, t)
    esc = lambda x: x.replace(",", "\\,")
    consulta = ", ".join("%s : %s" % (esc(t), esc(v)) for t, v in pares)
    opciones = [{"text": t, "value": v, "selected": False} for t, v in pares]
    t0, v0 = actual or pares[0]
    return {"name": nombre, "label": etiqueta, "type": "custom", "query": consulta,
            "multi": multi, "includeAll": False, "options": opciones,
            "current": {"text": [t0] if multi else t0,
                        "value": [v0] if multi else v0}}


def _sql_ventana(expr, desfase="0", sufijo=""):
    return """
WITH toDateTime64($__fromTime, 3) AS t0, toDateTime64($__toTime, 3) AS t1,
     ${W:raw} AS W, ${K:raw} AS K, %d AS MAXP,
     intDiv(W, K) AS s0,
     toUInt32(dateDiff('second', t0, t1)) AS rango,
     if(intDiv(rango, s0) <= MAXP, s0, W * toUInt32(ceil(rango / (MAXP * W)))) AS s,
     if(s = s0, K, 1) AS kk,
     %s AS desfase
SELECT ventana_ini + toIntervalSecond(W) AS time, entidad, valor FROM (
  SELECT zona || '/' || (${gran:raw}) || '%s' AS entidad,
         toStartOfInterval(event_timestamp + toIntervalSecond(desfase), toIntervalSecond(s))
           - toIntervalSecond(d * s) AS ventana_ini,
         toFloat64(%s) AS valor
  FROM banco.trazas ARRAY JOIN range(kk) AS d
  WHERE desfase >= 0 AND zona IN (${zona:singlequote})
    AND (${gran:raw}) IN (${entidad:singlequote})
    AND event_timestamp >= t0 - toIntervalSecond(W + desfase)
    AND event_timestamp <  t1 - toIntervalSecond(desfase)
    AND event_timestamp + toIntervalSecond(desfase) < ventana_ini + toIntervalSecond(W)
  GROUP BY zona, entidad, ventana_ini
  HAVING ventana_ini + toIntervalSecond(W) > t0 AND ventana_ini + toIntervalSecond(W) <= t1
)
ORDER BY time
SETTINGS max_execution_time = 60""" % (MAX_PUNTOS, desfase, sufijo, expr)


def _ventana_w(ventanas, sim):
    pares = [("%s (%s sim)" % (("%d s" % w) if w < 3600 else ("%g h" % (w / 3600)),
                               ("%g min" % (sim(w) * 60)) if sim(w) < 1 else ("%g h" % sim(w))),
              str(w)) for w in ventanas]
    return _custom("W", "Ventana W", pares, actual=[p for p in pares if p[1] == "300"][0])


def explorador():
    ps = []
    acel = _aceleracion()
    sim = lambda seg: seg / acel  # horas simuladas

    guia = (
        "**Cada punto en t resume la ventana [t − W, t)** — se dibuja al final "
        "porque es lo que un detector sabe en t. Elija *Ventana W* y *Solape*; "
        "el selector de tiempo solo decide qué tramo se mira: **arrastrar sobre "
        "un gráfico hace zoom, `Ctrl+Z` lo deshace y las flechas `<` `>` del "
        "selector desplazan el rango**. W no cambia con el zoom. Si el rango no "
        "cabe en %d ventanas, el stride crece (sin solape) y lo indica el panel "
        "*stride efectivo*.\n\n"
        "Base de tiempo: `TIME_ACCELERATION = %g` → 1 h simulada = %g s de reloj, "
        "1 día simulado = %g min, 1 semana simulada = %g h. *Comparar con* "
        "superpone (discontinua) la misma serie un día o una semana simulada "
        "antes: lo que se separa de su propio pasado es lo que un detector "
        "estacional debería marcar.\n\n"
        "Las ventanas **sin filas no se dibujan** (valle nocturno): no son 0, "
        "son ausencia de muestra. Ver `n_filas`." % (
            MAX_PUNTOS, acel, acel, acel * 24 / 60, acel * 168 / 3600))
    ps.append(panel("text", "Cómo leer este tablero", {"h": 6, "w": 12, "x": 0, "y": 0},
                    [], options={"mode": "markdown", "content": guia}))

    # --- Contexto: que se esta mirando -----------------------------------------
    contexto = [
        ("Stride efectivo", "s", "s"),
        ("Ventanas en el rango", "intDiv(rango, s)", "short"),
    ]
    for i, (titulo, expr, unidad) in enumerate(contexto):
        ps.append(panel(
            "stat", titulo, {"h": 3, "w": 6, "x": 12 + 6 * i, "y": 0},
            [q("""
WITH toDateTime64($__fromTime, 3) AS t0, toDateTime64($__toTime, 3) AS t1,
     ${W:raw} AS W, ${K:raw} AS K, intDiv(W, K) AS s0,
     toUInt32(dateDiff('second', t0, t1)) AS rango,
     if(intDiv(rango, s0) <= %d, s0, W * toUInt32(ceil(rango / (%d * W)))) AS s
SELECT %s AS valor""" % (MAX_PUNTOS, MAX_PUNTOS, expr), TABLA)],
            fieldConfig=campos(unidad, 0),
            options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                     "colorMode": "none", "graphMode": "none"}))
    ps.append(panel(
        "stat", "Filas en el rango", {"h": 3, "w": 12, "x": 12, "y": 3},
        [q("SELECT count() AS valor FROM banco.trazas WHERE $__timeFilter(event_timestamp) "
           "AND zona IN (${zona:singlequote}) AND (${gran:raw}) IN (${entidad:singlequote})", TABLA)],
        fieldConfig=campos("short", 0),
        options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                 "colorMode": "none", "graphMode": "none"}))

    serie = {"defaults": {"displayName": "${__field.labels.entidad}",
                          "custom": {"lineWidth": 1, "showPoints": "never",
                                     "spanNulls": False}},
             "overrides": [{"matcher": {"id": "byRegexp", "options": ".*periodo anterior.*"},
                            "properties": [{"id": "custom.lineStyle",
                                            "value": {"fill": "dash", "dash": [6, 4]}},
                                           {"id": "custom.lineWidth", "value": 1}]}]}

    # --- Adecuacion de muestreo: fija, porque es el denominador de todo lo demas
    n = dict(serie, defaults=dict(serie["defaults"], unit="short",
             thresholds={"mode": "absolute",
                         "steps": [{"color": "red", "value": None},
                                   {"color": "transparent", "value": 20}]}))
    n["defaults"]["custom"] = dict(serie["defaults"]["custom"],
                                   thresholdsStyle={"mode": "line+area"})
    ps.append(panel(
        "timeseries", "n_filas por ventana (T-038: bajo 20 = muestra pobre)",
        {"h": 7, "w": 24, "x": 0, "y": 6},
        [q(_sql_ventana(CATALOGO["n_filas"][0]), SERIE),
         q(_sql_ventana(CATALOGO["n_filas"][0], "${comparar:raw}", " · periodo anterior"), SERIE, ref="B")],
        fieldConfig=n,
        description="Denominador de todos los estadísticos. Una curtosis sobre 3 "
                    "filas se dibuja igual que una sobre 3 000."))

    # --- Un grafico por estadistico elegido (repeat) ---------------------------
    # La expresion viaja como VALOR de la variable. `{W}` del catalogo pasa a ser
    # el alias W de la consulta, asi que `tasa_req` sigue siendo filas/s de W.
    ps.append(panel(
        "timeseries", "${estadistico:text}", {"h": 8, "w": 12, "x": 0, "y": 13},
        [q(_sql_ventana("${estadistico:raw}"), SERIE),
         q(_sql_ventana("${estadistico:raw}", "${comparar:raw}", " · periodo anterior"), SERIE, ref="B")],
        fieldConfig=serie, repeat="estadistico", repeatDirection="h", maxPerRow=2,
        description="Expresión exacta de tools/ventaneo/catalogo.py: el mismo "
                    "número que ventanear.py escribiría en banco.series."))

    familias = {}
    for nombre, (expr, familia, mecanismo) in CATALOGO.items():
        if nombre == "n_filas":
            continue
        familias.setdefault(familia, []).append(
            ("%s · %s" % (nombre, mecanismo), expr.replace("{W}", "W")))
    estadisticos = [par for f in ("nivel", "dispersion", "forma", "calidad")
                    for par in familias.get(f, [])]
    por_defecto = [p for p in estadisticos if p[0].startswith("lat_p95")][0]

    return {
        "uid": "banco-6-5-explorador",
        "title": "6.5 · Explorador de estadísticos",
        "description": "Cada estadístico del catálogo de Fase 5 calculado en vivo "
                       "sobre banco.trazas, con ventana W y solape elegibles.",
        "tags": ["banco", "fase6", "fase5", "explorador"],
        "timezone": "browser",
        "schemaVersion": 39,
        "version": 1,
        "refresh": "",
        "time": {"from": "now-7h", "to": "now"},
        "templating": {"list": [
            {"name": "zona", "label": "Arquitectura", "type": "query",
             "datasource": DS, "refresh": 1, "includeAll": True, "multi": True,
             "query": {"refId": "zona", "datasource": DS, "editorType": "sql",
                       "queryType": "table", "format": 2,
                       "rawSql": "SELECT DISTINCT zona FROM banco.trazas ORDER BY zona"},
             "current": {"text": ["All"], "value": ["$__all"]}, "options": []},
            _custom("gran", "Granularidad", [
                ("A · servicio", GRANULARIDADES["A"]),
                ("B · endpoint", "id_recurso || ' ' || endpoint"),
                # Misma arista que GRANULARIDADES["C"], sin comas ni ' : '.
                ("C · arista", "(consumer_type='external'?'externo':source_service)"
                               " || ' -> ' || id_recurso"),
            ]),
            {"name": "entidad", "label": "Entidad", "type": "query",
             "datasource": DS, "refresh": 2, "includeAll": True, "multi": True,
             "query": {"refId": "entidad", "datasource": DS, "editorType": "sql",
                       "queryType": "table", "format": 2,
                       "rawSql": "SELECT DISTINCT ${gran:raw} AS e FROM banco.trazas "
                                 "WHERE zona IN (${zona:singlequote}) AND "
                                 "event_timestamp > now() - INTERVAL 1 DAY ORDER BY e"},
             "current": {"text": ["All"], "value": ["$__all"]}, "options": []},
            _custom("estadistico", "Estadístico", estadisticos, multi=True,
                    actual=por_defecto),
            _ventana_w([30, 60, 300, 900, 3600, 21600], sim),
            _custom("K", "Solape", [("sin solape (s = W)", "1"), ("50 % (s = W/2)", "2"),
                                    ("75 % (s = W/4)", "4")], actual=("50 % (s = W/2)", "2")),
            _custom("comparar", "Comparar con", [
                ("nada", "-1"),
                ("día simulado anterior", str(int(acel * 24))),
                ("semana simulada anterior", str(int(acel * 168)))]),
        ]},
        "panels": ps,
    }


if __name__ == "__main__":
    os.makedirs(RUTA, exist_ok=True)
    for nombre, constructor in [("6.1-vista-general", vista_general),
                                ("6.3-series-fase5", series_fase5),
                                ("6.5-explorador-estadisticos", explorador)]:
        destino = os.path.join(RUTA, "%s.json" % nombre)
        panel.n = 1
        tablero = constructor()
        with open(destino, "w") as f:
            json.dump(tablero, f, indent=2, ensure_ascii=False)
            f.write("\n")
        print("escrito k8s/paneles/%s.json  (%d paneles)"
              % (nombre, len(tablero["panels"])))
