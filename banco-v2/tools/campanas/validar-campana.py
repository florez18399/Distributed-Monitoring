#!/usr/bin/env python3
"""Validador de campanas de fallos. Fase 2, T-210.

    validar-campana.py ejemplos/c-saturacion-payments.json
    validar-campana.py --linea-tiempo campana.json     # imprime el plan resuelto
    validar-campana.py --autotest                      # corre los casos de prueba

DOS VALIDACIONES, NO UNA. El JSON Schema comprueba la FORMA y no puede hacer mas:
no sabe que nodos tiene `arq-a`, ni que `timeout-arista` necesita una arista, ni
que dos eventos con etiquetas distintas sobre el mismo nodo a la misma hora hacen
el ground truth ambiguo. Eso es lo que rompe una campana de verdad, y va aqui.

POR QUE EL SOLAPE NO ES UN ERROR. Fase 2 §2.4 se titula "escenarios mixtos
SIMULTANEOS": superponer mecanismos sobre un mismo nodo es el objetivo, no un
accidente. Lo que no puede pasar es que dos ETIQUETAS distintas cubran el mismo
objetivo en el mismo instante — entonces la ventana no tiene ground truth y Fase 7
no puede evaluar nada sobre ella. Esa es la unica exclusion, y es por eso.

SALIDA. Codigo 0 si es aplicable, 1 si no. Los avisos no bloquean: describen
riesgos metodologicos (una anomalia mas corta que la ventana de Fase 5, un
actuador que todavia no existe), no errores de declaracion.
"""
import argparse
import json
import os
import sys

try:
    import jsonschema
except ImportError:
    sys.exit("falta jsonschema: pip install jsonschema")

AQUI = os.path.dirname(os.path.abspath(__file__))
ESQUEMA = os.path.join(AQUI, "esquema-campana.json")
ARQUITECTURAS = os.path.normpath(os.path.join(AQUI, "..", "..", "k8s", "arquitecturas"))

TODAS_LAS_PERILLAS = {
    "carga.media", "carga.sigma", "umbral.cpu", "umbral.en_vuelo",
    "umbral.deadline_ms", "memoria.residente_mb", "red.resp_bytes_media",
    "politica_dependencia", "arista.timeout_ms", "arista.probability",
    "generador.tasa_malformadas", "red.latencia_ms", "red.jitter_ms", "red.perdida_pct",
    "http.path", "http.abort_pct", "http.delay_ms",
    "reloj.desfase_ms", "stress.cpu_workers", "stress.cpu_load", "bizantino.pct",
}

# mecanismo -> (objetivos admisibles, perillas admisibles, actuadores admisibles)
#
# Esta tabla es el contrato entre el descriptor y lo que el banco SABE HACER. Cada
# fila se puede rastrear a un mecanismo del motor (`apps/generic-app/index.js`) o
# a un CRD de Chaos Mesh. Anadir una fila sin implementacion detras es exactamente
# el fallo que este validador existe para impedir.
MECANISMOS = {
    "saturacion":          ({"nodo"}, {"carga.media", "carga.sigma",
                                       "umbral.en_vuelo", "umbral.cpu"},
                            {"endpoint-admin", "chaos-mesh", "manifiesto"}),
    "deadline-propio":     ({"nodo"}, {"umbral.deadline_ms"},
                            {"endpoint-admin", "manifiesto"}),
    "timeout-arista":      ({"arista"}, {"arista.timeout_ms"},
                            {"endpoint-admin", "manifiesto"}),
    "propagacion":         ({"nodo"}, {"politica_dependencia"},
                            {"endpoint-admin", "manifiesto"}),
    "presion-memoria":     ({"nodo"}, {"memoria.residente_mb"},
                            {"endpoint-admin", "chaos-mesh", "manifiesto"}),
    "malformadas":         ({"nodo"}, {"generador.tasa_malformadas"},
                            {"generador"}),
    "fail-slow":           ({"nodo"}, {"carga.media", "umbral.cpu"},
                            {"endpoint-admin", "chaos-mesh"}),
    "configuration-drift": ({"nodo", "arista"}, TODAS_LAS_PERILLAS,
                            {"endpoint-admin", "manifiesto"}),
    "caida":               ({"nodo"}, set(), {"chaos-mesh"}),
    # L1 (2026-09-15). Faltaban: el vocabulario no podia declarar un fallo de RED,
    # que es la capa L1 de Fase 4 (timing y omission de [Avizienis-2004]).
    "latencia-red":        ({"nodo"}, {"red.latencia_ms", "red.jitter_ms"}, {"chaos-mesh"}),
    "perdida-red":         ({"nodo"}, {"red.perdida_pct"}, {"chaos-mesh"}),
    # Catalogo de 19 cerrado el 2026-10-04 (Fase 4 §4). Cada fila tiene su
    # falsador escrito en la lista de comprobacion de Fase 4 §4.2: un fallo que
    # no deja sintoma en la traza no es ground truth, es una etiqueta falsa.
    "cola-pesada":         ({"nodo"}, {"red.latencia_ms", "red.jitter_ms"}, {"chaos-mesh"}),
    "fallo-por-endpoint":  ({"nodo"}, {"http.path", "http.abort_pct", "http.delay_ms"},
                            {"chaos-mesh"}),
    "vecino-ruidoso":      ({"nodo"}, {"stress.cpu_workers", "stress.cpu_load"}, {"chaos-mesh"}),
    "desfase-reloj":       ({"nodo"}, {"reloj.desfase_ms"}, {"chaos-mesh"}),
    "cambio-de-nivel":     ({"nodo", "arista"}, TODAS_LAS_PERILLAS, {"endpoint-admin"}),
    "bizantino":           ({"nodo"}, {"bizantino.pct"}, {"endpoint-admin"}),
}

# Actuadores que todavia no existen. Es un aviso, no un error: una campana debe
# poder escribirse y revisarse ANTES de que su actuador este construido —
# si no, T-210 quedaria bloqueada por T-215 y T-216, que es justo al reves.
# Mecanismos declarados cuyo soporte NO existe todavia. Igual que con los
# actuadores: una campana debe poder escribirse y revisarse antes de que su
# mecanismo este construido, pero el ejecutor tiene que negarse a correrla.
MECANISMOS_PENDIENTES = {
    "bizantino": "T-216(b) implementado 2026-10-04; requiere generic-app:2.2 construida y desplegada",
}

ACTUADORES_PENDIENTES = {
    # Construido el 2026-09-15; solo existe en el cluster cuando la imagen
    # generic-app con el listener :8082 este importada y los pods reiniciados.
    "endpoint-admin": "T-216 construido; requiere la imagen generic-app con el actuador desplegada",
}

# Ruta dentro del manifiesto para leer el valor de partida de cada perilla.
RUTA_PERILLA = {
    "carga.media":          ("carga", "media"),
    "carga.sigma":          ("carga", "sigma"),
    "umbral.cpu":           ("umbral", "cpu"),
    "umbral.en_vuelo":      ("umbral", "en_vuelo"),
    "umbral.deadline_ms":   ("umbral", "deadline_ms"),
    "memoria.residente_mb": ("memoria", "residente_mb"),
    "red.resp_bytes_media": ("red", "resp_bytes_media"),
    "politica_dependencia": ("politica_dependencia",),
    "arista.timeout_ms":    ("timeout_ms",),
    "arista.probability":   ("probability",),
}


def seg_sim_por_seg_reloj(acel):
    """TIME_ACCELERATION NO ES UN COCIENTE ADIMENSIONAL, y confundirlo cuesta un
    factor 6,25. `traffic_generator.py:504` lo dice: son los SEGUNDOS DE RELOJ
    que dura una HORA simulada. A 150, una hora simulada cuesta 150 s de reloj,
    un dia simulado 3 600 s = 1 h, y una semana 7 h — que es lo que se midio en
    el corpus. Luego 1 s de reloj = 3600/acel segundos simulados = 24 a 150.

    Este validador se equivoco aqui la primera vez que corrio, multiplicando por
    `acel` en vez de por 3600/acel. Se deja escrito porque es exactamente la
    ambiguedad que el campo `base_tiempo` existe para impedir, y cayo en ella el
    propio instrumento que iba a impedirla."""
    return 3600.0 / acel


class Resultado:
    def __init__(self):
        self.errores, self.avisos = [], []

    def error(self, ev, msg):
        self.errores.append("  [%s] %s" % (ev, msg))

    def aviso(self, ev, msg):
        self.avisos.append("  [%s] %s" % (ev, msg))

    @property
    def ok(self):
        return not self.errores


def cargar_arquitectura(arq_id):
    ruta = os.path.join(ARQUITECTURAS, "arq-%s.json" % arq_id)
    if not os.path.exists(ruta):
        return None, ruta
    with open(ruta, encoding="utf-8") as f:
        return json.load(f), ruta


def clave_objetivo(obj):
    if "nodo" in obj:
        return ("nodo", obj["nodo"])
    a = obj["arista"]
    return ("arista", "%s->%s" % (a["de"], a["a"]))


def intervalos(perfil):
    """Devuelve los [ini, fin] que ocupa un evento, repeticiones incluidas."""
    dur = (perfil.get("subida_s", 0) + perfil["meseta_s"]
           + perfil.get("bajada_s", 0))
    rep = perfil.get("repetir")
    if not rep:
        return [(perfil["inicio_s"], perfil["inicio_s"] + dur)]
    return [(perfil["inicio_s"] + i * rep["cada_s"],
             perfil["inicio_s"] + i * rep["cada_s"] + dur)
            for i in range(rep["veces"])]


def se_solapan(a, b):
    return a[0] < b[1] and b[0] < a[1]


def validar(camp, ventana_fase5=300):
    r = Resultado()

    # --- 1. Forma -----------------------------------------------------------
    with open(ESQUEMA, encoding="utf-8") as f:
        esquema = json.load(f)
    validador = jsonschema.Draft202012Validator(esquema)
    fallos = sorted(validador.iter_errors(camp), key=lambda e: list(e.path))
    if fallos:
        for e in fallos:
            r.error("esquema", "%s: %s" % ("/".join(str(p) for p in e.path) or "<raiz>",
                                           e.message))
        return r, None

    # --- 2. La arquitectura existe y el objetivo esta en ella ---------------
    arq, ruta = cargar_arquitectura(camp["arquitectura"])
    if arq is None:
        r.error("arquitectura", "no existe %s" % ruta)
        return r, None

    nodos = {n["name"]: n for n in arq["nodes"]}
    aristas = {("%s->%s" % (e["from"], e["to"])): e for e in arq["edges"]}

    acel = camp.get("aceleracion", 150)
    ocupacion = {}   # clave_objetivo -> [(ini, fin, etiqueta, id_evento)]

    for ev in camp["eventos"]:
        eid = ev["id"]
        mec = ev["mecanismo"]
        objs, perillas_ok, actuadores_ok = MECANISMOS[mec]
        tipo, nombre = clave_objetivo(ev["objetivo"])

        if tipo not in objs:
            r.error(eid, "el mecanismo '%s' actua sobre %s, no sobre %s"
                    % (mec, "/".join(sorted(objs)), tipo))
        elif tipo == "nodo" and nombre not in nodos:
            r.error(eid, "el nodo '%s' no existe en arq-%s (hay: %s)"
                    % (nombre, camp["arquitectura"], ", ".join(sorted(nodos))))
        elif tipo == "arista" and nombre not in aristas:
            r.error(eid, "la arista '%s' no existe en arq-%s (hay: %s)"
                    % (nombre, camp["arquitectura"], ", ".join(sorted(aristas))))

        # --- 3. Actuador compatible con el mecanismo ------------------------
        if ev["actuador"] not in actuadores_ok:
            r.error(eid, "'%s' no puede realizar '%s'; solo %s"
                    % (ev["actuador"], mec, ", ".join(sorted(actuadores_ok))))
        elif ev["actuador"] in ACTUADORES_PENDIENTES:
            r.aviso(eid, "actuador '%s' — %s"
                    % (ev["actuador"], ACTUADORES_PENDIENTES[ev["actuador"]]))
        if ev["mecanismo"] in MECANISMOS_PENDIENTES:
            r.aviso(eid, "mecanismo '%s' SIN IMPLEMENTACION — %s. La campana se puede "
                         "escribir y revisar, pero el ejecutor debe negarse a correrla"
                    % (ev["mecanismo"], MECANISMOS_PENDIENTES[ev["mecanismo"]]))
        if ev["actuador"] == "manifiesto":
            r.aviso(eid, "actuador 'manifiesto': exige redespliegue, no es en "
                         "caliente, y abre una discontinuidad en el corpus (E-17)")

        # --- 4. Perillas coherentes con el mecanismo ------------------------
        params = ev.get("parametros", {})
        if ev["etiqueta"] == "normal":
            if params:
                r.error(eid, "etiqueta 'normal' es un control negativo: no puede "
                             "declarar parametros, porque no se inyecta nada")
        elif mec == "caida":
            if params:
                r.error(eid, "'caida' no toma parametros: el nodo desaparece")
        elif not params:
            r.aviso(eid, "sin 'parametros': el actuador usara su escala por "
                         "defecto y la campana no es autocontenida")
        for p in params:
            if p not in perillas_ok:
                r.error(eid, "'%s' no es una perilla de '%s'; admite %s"
                        % (p, mec, ", ".join(sorted(perillas_ok)) or "ninguna"))

        # --- 5. Drift que se revierte no es drift ---------------------------
        if mec == "configuration-drift":
            if ev["perfil"].get("bajada_s", 0) > 0:
                r.error(eid, "un 'configuration-drift' con bajada_s > 0 se "
                             "revierte, y entonces no es drift sino una anomalia")
            if ev["etiqueta"] != "cambio-de-regimen":
                r.aviso(eid, "un drift deja un estado nuevo permanente: la "
                             "etiqueta esperable es 'cambio-de-regimen', no '%s'"
                             % ev["etiqueta"])

        # --- 6. Rellenar 'de' desde el manifiesto ---------------------------
        origen = nodos.get(nombre) if tipo == "nodo" else aristas.get(nombre)
        for p, salto in params.items():
            if "factor" in salto or "de" in salto or origen is None:
                continue
            ruta_p = RUTA_PERILLA.get(p)
            if not ruta_p:
                continue           # generador.*: no vive en el manifiesto
            val, falta = origen, False
            for k in ruta_p:
                if not isinstance(val, dict) or k not in val:
                    falta = True
                    break
                val = val[k]
            if falta:
                r.aviso(eid, "'%s' no esta declarada en el manifiesto de '%s': "
                             "el valor de partida es el del motor, no el del banco"
                        % (p, nombre))
            else:
                salto["de"] = val

        # --- 7. Duracion contra la ventana de Fase 5 ------------------------
        meseta = ev["perfil"]["meseta_s"]
        k = seg_sim_por_seg_reloj(acel)
        meseta_reloj = meseta if camp["base_tiempo"] == "reloj" else meseta / k
        if meseta_reloj < ventana_fase5:
            r.aviso(eid, "meseta de %.0f s de reloj < ventana de Fase 5 (%d s): "
                         "ninguna ventana cae entera dentro del evento, asi que "
                         "toda ventana que lo toque mezcla anomalia y linea base"
                    % (meseta_reloj, ventana_fase5))

        for iv in intervalos(ev["perfil"]):
            ocupacion.setdefault((tipo, nombre), []).append(
                (iv[0], iv[1], ev["etiqueta"], eid))

    # --- 8. Ambiguedad del ground truth ------------------------------------
    for obj, tramos in ocupacion.items():
        for i in range(len(tramos)):
            for j in range(i + 1, len(tramos)):
                a, b = tramos[i], tramos[j]
                if a[3] == b[3] or not se_solapan(a, b):
                    continue
                if a[2] != b[2]:
                    r.error(a[3], "solapa con '%s' sobre %s %s con etiqueta "
                                  "distinta ('%s' vs '%s'): la ventana comun no "
                                  "tiene ground truth" % (b[3], obj[0], obj[1],
                                                          a[2], b[2]))
                else:
                    r.aviso(a[3], "solapa con '%s' sobre %s %s — escenario mixto "
                                  "(Fase 2 §2.4), etiqueta comun '%s'"
                            % (b[3], obj[0], obj[1], a[2]))
    return r, camp


def linea_tiempo(camp):
    acel = camp.get("aceleracion", 150)
    reloj = camp["base_tiempo"] == "reloj"
    k = seg_sim_por_seg_reloj(acel)
    filas = []
    for ev in camp["eventos"]:
        for rep, (ini, fin) in enumerate(intervalos(ev["perfil"])):
            tipo, nombre = clave_objetivo(ev["objetivo"])
            i_r, f_r = (ini, fin) if reloj else (ini / k, fin / k)
            i_s, f_s = (ini * k, fin * k) if reloj else (ini, fin)
            filas.append((i_r, f_r, i_s, f_s, ev["id"] + ("" if rep == 0 else "#%d" % (rep + 1)),
                          nombre, ev["mecanismo"], ev["etiqueta"]))
    filas.sort()
    print("\nLinea de tiempo resuelta — campana '%s' sobre arq-%s"
          % (camp["campana"], camp["arquitectura"]))
    print("  aceleracion %g s de reloj por hora simulada  =>  1 s de reloj = %g s "
          "simulados; 1 dia simulado = %.0f s de reloj" % (acel, k, 86400 / k))
    print("  %-19s %-19s %-14s %-16s %-20s %s"
          % ("reloj [s]", "simulado [h]", "evento", "objetivo", "mecanismo", "etiqueta"))
    for i_r, f_r, i_s, f_s, eid, obj, mec, et in filas:
        print("  %8.0f -%8.0f %8.2f -%8.2f %-14s %-16s %-20s %s"
              % (i_r, f_r, i_s / 3600, f_s / 3600, eid, obj, mec, et))
    if filas:
        print("  total: %.0f s de reloj (%.1f h) = %.1f dias simulados"
              % (max(f[1] for f in filas), max(f[1] for f in filas) / 3600,
                 max(f[3] for f in filas) / 86400))


def informe(nombre, r):
    if r.errores:
        print("RECHAZADA  %s" % nombre)
        print("\n".join(r.errores))
    else:
        print("APLICABLE  %s" % nombre)
    if r.avisos:
        print("  --- avisos (no bloquean) ---")
        print("\n".join(r.avisos))
    return 0 if r.ok else 1


def autotest():
    """Cada caso declara el veredicto esperado. Un validador sin casos negativos
    no prueba nada: lo dificil no es aceptar lo correcto, es rechazar lo que
    parece correcto."""
    dir_ej = os.path.join(AQUI, "ejemplos")
    casos = sorted(f for f in os.listdir(dir_ej) if f.endswith(".json"))
    fallos = 0
    for f in casos:
        ruta = os.path.join(dir_ej, f)
        with open(ruta, encoding="utf-8") as fh:
            camp = json.load(fh)
        espera_ok = not f.startswith("no-")
        r, _ = validar(camp)
        bien = (r.ok == espera_ok)
        fallos += 0 if bien else 1
        print("%s  %-44s espera=%-8s obtiene=%-8s %s"
              % ("ok  " if bien else "FALLO", f,
                 "valida" if espera_ok else "rechazo",
                 "valida" if r.ok else "rechazo",
                 "" if r.ok else "| " + r.errores[0].strip()))
    print("\n%d casos, %d fallos" % (len(casos), fallos))
    return 1 if fallos else 0


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("campana", nargs="?", help="fichero JSON de campana")
    ap.add_argument("--linea-tiempo", action="store_true",
                    help="imprime el plan resuelto en las dos bases de tiempo")
    ap.add_argument("--ventana-fase5", type=int, default=300,
                    help="ancho de ventana contra el que avisar (por defecto 300 s)")
    ap.add_argument("--autotest", action="store_true")
    a = ap.parse_args()

    if a.autotest:
        return autotest()
    if not a.campana:
        ap.error("falta el fichero de campana (o usa --autotest)")
    with open(a.campana, encoding="utf-8") as f:
        camp = json.load(f)
    r, resuelta = validar(camp, a.ventana_fase5)
    codigo = informe(os.path.basename(a.campana), r)
    if a.linea_tiempo and resuelta:
        linea_tiempo(resuelta)
    return codigo


if __name__ == "__main__":
    sys.exit(main())
