"""Catalogo de estadisticos por ventana — Eje 2 de la Fase 5.

REGLA DE ADMISION, tomada del propio plan (Fase 5, Eje 2): *cada estadistico
anadido debe trazarse a al menos un tipo de fallo que lo vuelve observable*. Por
eso cada entrada lleva `mecanismo`: si no se puede rellenar, el estadistico no
entra. Es la barrera contra la explosion combinatoria de columnas.

Los mecanismos son los de Fase 4 tal como los implementa el motor (README §2):
  A shedding · B timeout de arista · C deadline propio · D propagacion
  (estricta -> 503, parcial -> 200 degradado) · E presion de memoria · 4xx cliente

Todo se calcula en SQL sobre ClickHouse. `quantileExact`, `stddevPop`, `skewPop`
y `kurtPop` son nativos y EXACTOS — no aproximados — asi que el ventaneo no es un
problema de ingenieria (T-CD5, medido: 280 ms sobre 500 000 filas).
"""

# nombre -> (expresion SQL, familia, mecanismo que lo justifica)
CATALOGO = {
    # --- Adecuacion de muestreo -------------------------------------------
    # No es un estadistico del fenomeno: es el DENOMINADOR de todos los demas.
    # T-038 pide "p05 >= 20 filas por ventana en el servicio mas pobre"; sin
    # emitirlo como serie, ese criterio no es verificable sobre el dataset ya
    # generado, y el plan lo exige como COVARIABLE en toda comparacion A vs B.
    "n_filas": ("toFloat64(count())", "muestreo", "—"),

    # --- Nivel -------------------------------------------------------------
    "tasa_req":   ("count() / {W}",                     "nivel", "todos (el volumen es la base del ciclo)"),
    "lat_media":  ("avg(time_transaction)",             "nivel", "A, C, E"),
    "lat_p50":    ("quantileExact(0.5)(time_transaction)", "nivel", "A, C, E"),

    # --- Dispersion --------------------------------------------------------
    # El shedding produce una linea base YA BIMODAL (p50 ~100 ms, p95 ~1 500 ms)
    # en operacion normal: la dispersion no es aqui un refinamiento, es la
    # variable donde vive el fenomeno.
    "lat_desv":   ("stddevPop(time_transaction)",       "dispersion", "A, B, E"),
    "lat_iqr":    ("quantileExact(0.75)(time_transaction) - quantileExact(0.25)(time_transaction)",
                                                        "dispersion", "A, B, E"),
    "lat_cv":     ("if(avg(time_transaction) = 0, 0, stddevPop(time_transaction) / avg(time_transaction))",
                                                        "dispersion", "A, B, E"),

    # --- Forma -------------------------------------------------------------
    "lat_p95":       ("quantileExact(0.95)(time_transaction)", "forma", "A, B, C (heavy-tail)"),
    "lat_p99":       ("quantileExact(0.99)(time_transaction)", "forma", "A, B, C (heavy-tail)"),
    "lat_asimetria": ("skewPop(time_transaction)",             "forma", "shapelet / heavy-tail"),
    "lat_curtosis":  ("kurtPop(time_transaction)",             "forma", "shapelet / heavy-tail"),

    # --- Calidad -----------------------------------------------------------
    "tasa_error": ("countIf(status_response >= 500) / count()", "calidad", "A, B, C, D-estricta"),
    "tasa_4xx":   ("countIf(status_response >= 400 AND status_response < 500) / count()",
                                                                "calidad", "4xx de cliente"),

    # E-2 (2026-09-09). Los tres 503 del motor eran el MISMO dato hasta que la
    # columna causa_error existio. Separarlos convierte `tasa_error` —una mezcla
    # de tres fenomenos— en tres series con significado propio: saturacion,
    # lentitud propia y propagacion. Es lo que hace calculable el estadistico de
    # "timeout/omission" que el Eje 2 pedia y que no lo era.
    "tasa_shed":        ("countIf(causa_error = 'shed') / count()",        "calidad", "A"),
    "tasa_deadline":    ("countIf(causa_error = 'deadline') / count()",    "calidad", "C"),
    "tasa_dependencia": ("countIf(causa_error = 'dependencia') / count()", "calidad", "D-estricta"),

    # E-21 (2026-09-15). EL TIMEOUT DE ARISTA VISTO DESDE EL LLAMADO. Cuando el
    # llamador aborta (mecanismo B, `timeout_ms` de la arista), el Envoy del
    # servicio llamado registra la fila con status_response = 0 y flags_envoy =
    # 'DC' (downstream connection termination), time_transaction ~ timeout.
    # `tasa_error` (>= 500) NO la cuenta: medido del 2026-09-11 al 09-15,
    # payments-api tiene 0,13 % de 5xx y 1,94 % de filas abortadas a ~2 500 ms
    # — su modo de fallo dominante era invisible para el catalogo.
    "tasa_abortada":    ("countIf(status_response = 0) / count()",         "calidad", "B (lado llamado)"),

    # E-3 (2026-09-09). LA FALLA GRIS. El catalogo original definia error como
    # `status_response >= 500`, y el mecanismo D con politica `parcial` responde
    # 200. Peor: esas respuestas son MAS RAPIDAS que las sanas (p95 239 ms
    # contra 1 258), porque el camino degradado se salta el trabajo — un modelo
    # que asuma "latencia alta = malo" las puntua como especialmente sanas.
    # Sin estas dos series el mecanismo D es invisible en el dataset.
    "tasa_degradado": ("countIf(causa_error = 'degradado') / count()", "calidad", "D-parcial (falla gris)"),
    # El complemento SIN cabecera: funciona retroactivamente sobre el corpus ya
    # capturado, donde causa_error no existia. La degradacion recorta el cuerpo,
    # asi que su firma es un salto en la DISPERSION del tamano de respuesta.
    "resp_bytes_media": ("avg(resp_body_size)", "calidad", "D-parcial, E"),
    "resp_bytes_cv":    ("if(avg(resp_body_size) = 0, 0, stddevPop(resp_body_size) / avg(resp_body_size))",
                                                "calidad", "D-parcial (falla gris, sin cabecera)"),
}

# Conjunto por defecto: el catalogo entero. Son 20 estadisticos, no 200 — cada
# uno con su mecanismo. Se acota con --estadisticos cuando haga falta.
POR_DEFECTO = list(CATALOGO.keys())

# Granularidad — Eje 1. La expresion define QUE es una entidad (una columna del
# dataset), no como se agrega.
GRANULARIDADES = {
    # A — por servicio. Habilita USAD, OmniAnomaly y TranAD.
    "A": "id_recurso",

    # B — por endpoint (Nedelkoski-2019). Es la que hace observable el
    # *partial failure por endpoint* de Fase 4.
    "B": "concat(id_recurso, ' ', endpoint)",

    # C — por arista origen->destino (Zhang-2019-MSCRED). Puebla los pesos de
    # arista del grafo de Fase 3, que es lo que GDN necesita como estructura.
    #
    # NORMALIZAR EL EXTERIOR NO ES COSMETICO. `source_service` lleva el id de
    # sesion de la persona: medido el 2026-09-09, 215 955 valores distintos de
    # 215 961. Usarlo tal cual da un dataset de 215 961 "aristas" de una
    # observacion cada una. Colapsado a `externo`, el banco entero tiene ONCE
    # aristas — 6 en arq-a y 5 en arq-b — que son exactamente las del
    # manifiesto. El exterior es UN nodo del grafo, no doscientos mil.
    "C": "concat(if(consumer_type = 'external', 'externo', source_service), ' -> ', id_recurso)",
}
