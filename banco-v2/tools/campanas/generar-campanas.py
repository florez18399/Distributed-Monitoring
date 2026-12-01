#!/usr/bin/env python3
"""Emite las campanas del catalogo de 19 (Fase 4 §4) para TODAS las arquitecturas.

    tools/campanas/generar-campanas.py            # escribe campanas/*.json
    tools/campanas/generar-campanas.py --listar    # solo muestra que haria

POR QUE UN GENERADOR SI EL USUARIO PIDIO CAMPANAS EXPLICITAS. Lo que el usuario
descarto (R-6) fue resolver el objetivo EN EJECUCION: no quiere que el ejecutor
decida a que nodo apunta. Esto es otra cosa — ayuda de AUTORIA. La salida son
ficheros JSON con el nodo escrito literalmente, auditables y editables a mano;
el generador no participa en la ejecucion.

LA PIEZA QUE RESUELVE EL PROBLEMA DE LA INTENSIDAD. Un valor absoluto no es
portable: 250 ms sobre un nodo de p50 20 ms es catastrofico y sobre uno de 800 ms
es invisible. El modo `fraccion-plazo` no esta implementado en ejecucion (se
decidio dejarlo para Fase 7), asi que aqui se aplica **en tiempo de autoria**: el
generador calcula el valor como una fraccion fija del `deadline` del objetivo de
CADA arquitectura. Los ficheros llevan numeros absolutos distintos, pero su valor
NORMALIZADO es identico — y eso es lo que el evaluador T-219 comprueba.
"""
import argparse, collections, glob, json, os

RAIZ = os.path.dirname(os.path.abspath(__file__))
ARQS = os.path.normpath(os.path.join(RAIZ, "..", "..", "k8s", "arquitecturas"))
SALIDA = os.path.join(RAIZ, "campanas")

# (num, mecanismo, actuador, rol objetivo, etiqueta, parametros relativos, nota)
#   f:<frac>  -> fraccion del deadline del objetivo
#   x:<factor>-> factor sobre el valor declarado de esa perilla en el objetivo
#   =<valor>  -> absoluto, porque ya es una proporcion o una categoria
CATALOGO = [
 (100, "saturacion",        "endpoint-admin", "cuello",     "anomalia",
  {"carga.media": "x:1.8"}, "Grupo A·1 resource contention: empuja al cuello mas alla de su codo por trabajo real"),
 (101, "deadline-propio",   "endpoint-admin", "cuello",     "anomalia",
  {"umbral.deadline_ms": "f:0.55"}, "Grupo A·4 timing fault: aprieta el plazo propio hasta que el p99 lo cruza. OJO: el plazo nuevo puede quedar POR DEBAJO del timeout de las aristas salientes, rompiendo el anidamiento a proposito — es lo que hace que la causa dominante sea `deadline` y no `dependencia`. `verificar-e2e.sh` reportara la violacion mientras la campana corre: es esperado, no una regresion"),
 (102, "timeout-arista",    "endpoint-admin", "arista",     "anomalia",
  {"arista.timeout_ms": "f:0.50"}, "Grupo A·5 omission vista desde el llamado: status 0 y flags DC. La INVERSION del anidamiento (timeout < deadline del llamado) ES el mecanismo del fallo (E-21), no un error de la campana"),
 (103, "propagacion",       "endpoint-admin", "entrada",    "degradacion",
  {"politica_dependencia": "=parcial"}, "Grupo A·2 y 3: conmuta la propagacion y con ella en que columna aparece el fallo"),
 (104, "malformadas",       "generador",      "entrada",    "anomalia",
  {"generador.tasa_malformadas": "=0.05"}, "Grupo A·6: sube la tasa de 4xx del generador"),
 (105, "presion-memoria",   "endpoint-admin", "hoja",       "degradacion",
  {"memoria.residente_mb": "x:4"}, "Mecanismo E. Inyectable en CUALQUIER nodo: es lo que permite dejar `con-estado` fuera del piso minimo"),
 (106, "latencia-red",      "chaos-mesh",     "hoja",       "anomalia",
  {"red.latencia_ms": "f:0.40", "red.jitter_ms": "f:0.10"}, "Grupo B·7 timing fault de red. Mirar al LLAMADOR: el delay actua sobre eth0, no sobre localhost"),
 (107, "cola-pesada",       "chaos-mesh",     "intermedio", "anomalia",
  {"red.latencia_ms": "f:0.08", "red.jitter_ms": "f:0.60"}, "Grupo B·9 heavy-tail. Falsador: si p50 y p99 suben JUNTOS es un delay plano, no cola pesada"),
 (108, "perdida-red",       "chaos-mesh",     "hoja",       "anomalia",
  {"red.perdida_pct": "=8"}, "Grupo B·10 omission real. Falsador: si los saltos por transaccion no bajan, no hubo perdida"),
 (109, "fallo-por-endpoint","chaos-mesh",     "entrada",    "anomalia",
  {"http.abort_pct": "=20"}, "Grupo B·11 partial failure [Lou-2020]. Cierra R-1. Visible en granularidad B, diluido en A"),
 (110, "caida",             "chaos-mesh",     "hoja",       "anomalia",
  {}, "Grupo B·12 fail-stop. Falsador: sin hueco de filas no murio. NO confundir con un reinicio de Fluent Bit (E-7)"),
 (111, "vecino-ruidoso",    "chaos-mesh",     "intermedio", "anomalia",
  {"stress.cpu_workers": "=2", "stress.cpu_load": "=85"}, "Grupo B·13. El mas probable que falle: el host va al 21 % y puede no haber escasez que disputar"),
 (112, "desfase-reloj",     "chaos-mesh",     "intermedio", "anomalia",
  {"reloj.desfase_ms": "f:0.30"}, "Grupo B·15 TimeChaos. SOLO detectable desde E-35: con resolucion de 1 s un desfase sub-segundo era invisible"),
 (113, "fail-slow",         "endpoint-admin", "cuello",     "degradacion",
  {"carga.media": "x:2.5"}, "Grupo C·17 fail-slow gradual [Gunawi-2018]: rampa de trabajo propio, no contencion de un vecino"),
 (114, "configuration-drift","endpoint-admin","intermedio", "cambio-de-regimen",
  {"carga.media": "x:1.4"}, "Grupo C·16 [Huang-2017]: la firma estadistica cambia y NO se revierte, sin un solo log de error"),
 (115, "cambio-de-nivel",   "endpoint-admin", "intermedio", "cambio-de-regimen",
  {"carga.media": "x:1.5"}, "Grupo C·18 changepoint: salto sostenido, sin rampa. Se diferencia del drift en que es un escalon"),
 (116, "bizantino",         "endpoint-admin", "cuello",     "anomalia",
  {"bizantino.pct": "=5"}, "Grupo C·19 [Lamport-1982]: 200 con longitud coherente y un campo alterado. El UNICO que ningun estadistico ve"),
]

PERFIL = {"anomalia":          {"inicio_s": 900, "subida_s": 120, "meseta_s": 900, "bajada_s": 120},
          "degradacion":       {"inicio_s": 900, "subida_s": 300, "meseta_s": 900, "bajada_s": 300},
          "cambio-de-regimen": {"inicio_s": 900, "meseta_s": 1800}}


def analizar(m):
    N = {n["name"]: n for n in m["nodes"]}
    sync = [e for e in m["edges"] if e.get("kind", "sync-http") == "sync-http"]
    sal, ent = collections.defaultdict(list), collections.defaultdict(list)
    for e in sync:
        sal[e["from"]].append(e); ent[e["to"]].append(e)
    svc = [n for n in N if N[n].get("kind", "stateless-service") == "stateless-service"]

    # --- T-222 (E-46): las PUERTAS salen del bloque `trafico`, no del grado de
    # entrada. `arq-a` declara tres —catalog-api, orders-api y auth-api— y solo
    # catalog-api tiene grado de entrada 0, asi que el criterio viejo veia una.
    # Medido, por ahi entra el 9,5 % y el 19,1 % del caudal de esos dos nodos.
    puertas = sorted({v["nodo"] for v in (m.get("trafico") or {}).values()
                      if isinstance(v, dict) and v.get("nodo") in N}) \
        or [n for n in svc if n not in ent]
    # La PUERTA PRINCIPAL —la que el rol `entrada` apunta— es la que no recibe
    # llamadas de nadie: es la puerta de la calle. Las otras son puertas de
    # servicio y entran en `puertas`, para quien quiera dirigirse a todas.
    principal = [n for n in puertas if n not in ent] or puertas
    entrada = sorted(principal)[0]

    llega = {n: (1.0 if n == entrada else 0.0) for n in N}
    for _ in range(len(N) + 2):
        nv = {n: (1.0 if n == entrada else 0.0) for n in N}
        for e in sync: nv[e["to"]] += llega[e["from"]] * e["probability"]
        llega = nv

    def dem(n):
        """N11. Demanda relativa: trafico x trabajo / techo. Queda como criterio
        SECUNDARIO — ver el comentario de `cuello`."""
        c = (N[n].get("carga") or {}).get("media"); cpu = (N[n].get("umbral") or {}).get("cpu")
        return c * llega[n] / int(str(cpu).rstrip("m")) * 1000 if c and cpu else 0.0

    def holgura(n):
        """`k` = limite(unidades por periodo) / funcion de servicio(unidades).
        Los periodos que tarda una peticion son 1/k y el tamano del nodo se
        cancela (D-2.7, T-228, N2b)."""
        c = (N[n].get("carga") or {}).get("media"); cpu = (N[n].get("umbral") or {}).get("cpu")
        if not c or not cpu: return float("inf")
        return (int(str(cpu).rstrip("m")) / 100.0) / c

    # --- T-222 / E-57: el CUELLO es el de MENOR HOLGURA, no el de mayor demanda.
    # `dem()` pondera por caudal, y eso solo decide la saturacion cuando hay cola.
    # Medido el 2026-11-10: la concurrencia maxima en vuelo es **1** en los cinco
    # nodos mas cargados, asi que no hay cola que repartir y lo que satura es el
    # trabajo de UNA peticion contra la cuota del periodo, o sea `k`. En la misma
    # medida, `k` ordena el ahogo de los 25 nodos con Spearman -0,952.
    # Consecuencia: en `arq-a` el rol `cuello` pasa de `catalog-api` (mas caudal,
    # k = 1,67, ahogo 2,1 %) a `payments-api` (k = 0,53, ahogo 25,9 %), que es el
    # nodo que de verdad se satura. En `b`, `c` y `d` los dos criterios coinciden.
    cuello = min(svc, key=lambda n: (holgura(n), -dem(n)))
    hojas = [n for n in svc if n not in sal]
    # Excluye la puerta PRINCIPAL y el cuello, no todas las puertas: en `arq-a`,
    # `orders-api` recibe algo de caudal exogeno pero sigue siendo un nodo
    # intermedio —tiene arista de entrada y de salida—, y excluirlo por ser
    # puerta de servicio dejaba `intermedio` vacio y lo hacia caer en el cuello,
    # o sea dos roles distintos apuntando al mismo nodo.
    inter = [n for n in svc if n in sal and n != entrada and n != cuello]
    e0 = sal[entrada][0]
    return {"entrada": entrada, "puertas": puertas, "cuello": cuello,
            "hoja": sorted(hojas)[0],
            "intermedio": sorted(inter)[0] if inter else cuello,
            "arista": (e0["from"], e0["to"]), "N": N,
            "holgura_cuello": holgura(cuello), "dem_cuello": dem(cuello)}


def valor(spec, nodo, perilla, N):
    n = N[nodo]
    if spec.startswith("="):
        v = spec[1:]
        try: return float(v) if "." in v else int(v)
        except ValueError: return v
    if spec.startswith("f:"):
        dl = (n.get("umbral") or {}).get("deadline_ms")
        return int(round(float(spec[2:]) * dl / 10.0) * 10)
    if spec.startswith("x:"):
        base = {"carga.media": (n.get("carga") or {}).get("media"),
                "memoria.residente_mb": (n.get("memoria") or {}).get("residente_mb"),
                "umbral.deadline_ms": (n.get("umbral") or {}).get("deadline_ms")}[perilla]
        v = float(spec[2:]) * base
        return int(round(v)) if perilla == "memoria.residente_mb" else round(v, 3)
    raise ValueError(spec)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--listar", action="store_true")
    a = ap.parse_args()
    os.makedirs(SALIDA, exist_ok=True)
    escritos = 0
    for f in sorted(glob.glob(os.path.join(ARQS, "arq-*.json"))):
        m = json.load(open(f)); z = m["id"]; A = analizar(m)
        for num, mec, act, rol, etq, pars, nota in CATALOGO:
            if rol == "arista":
                obj = {"arista": {"de": A["arista"][0], "a": A["arista"][1]}}
                ref = A["arista"][1]
            else:
                obj = {"nodo": A[rol]}; ref = A[rol]
            if rol == "arista":
                par = {p: {"a": int(round(float(s[2:]) * (A["N"][ref].get("umbral") or {}).get("deadline_ms") / 10.0) * 10)}
                       for p, s in pars.items()}
            else:
                par = {p: {"a": valor(s, ref, p, A["N"])} for p, s in pars.items()}
            nombre = "c-%d-%s-%s" % (num, z, mec)
            camp = {"campana": nombre,
                    "descripcion": "%s — objetivo por rol `%s` = `%s` en arq-%s. %s"
                                   % (nota, rol, ref, z,
                                      "Intensidades derivadas como fraccion/factor del propio nodo, "
                                      "para que el valor NORMALIZADO sea identico en las cuatro arquitecturas."),
                    "arquitectura": z, "base_tiempo": "reloj", "aceleracion": 150,
                    "eventos": [
                      {"id": "control", "objetivo": obj, "mecanismo": mec, "actuador": act,
                       "perfil": {"inicio_s": 0, "meseta_s": 600}, "etiqueta": "normal",
                       "notas": "Control negativo: nada inyectado. Da la linea base del objetivo "
                                "y permite distinguir si el detector reacciona a la anomalia o a la campana."},
                      dict({"id": mec, "objetivo": obj, "mecanismo": mec, "actuador": act,
                            "perfil": PERFIL[etq], "etiqueta": etq, "notas": nota},
                           **({"parametros": par} if par else {}))]}
            if a.listar:
                print("  %-28s rol=%-11s objetivo=%-16s %s" % (nombre, rol, ref, json.dumps(par)))
            else:
                json.dump(camp, open(os.path.join(SALIDA, nombre + ".json"), "w"),
                          indent=2, ensure_ascii=False)
                escritos += 1
    if not a.listar:
        print("campanas escritas: %d" % escritos)


if __name__ == "__main__":
    main()
