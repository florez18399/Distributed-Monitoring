#!/usr/bin/env python3
"""D-2.12 / T-038 — que anchos de ventana son VIABLES sobre el corpus que hay.

    tools/ventaneo/barrido-ventanas.py
    tools/ventaneo/barrido-ventanas.py --horas 48 --ventanas 30,60,120,300
    tools/ventaneo/barrido-ventanas.py --zonas a,c --granularidades A,C

POR QUE EXISTE. La decision D-2.12 se cerro el 2026-11-17 dejando el reloj como
esta (aceleracion 150) y convirtiendo el ancho de ventana en algo que se PRUEBA
con varios valores en vez de fijarse por gusto. Pero el ancho no es libre: con
caudal constante, estrechar la ventana reparte las mismas filas entre mas
ventanas, y por debajo de cierto ancho la ventana se queda sin muestra. El
criterio ya estaba escrito —T-038: p05 de filas por ventana >= 20— y lo que
faltaba era medir donde cae.

Esto NO ventanea ni escribe nada: cuenta filas por cubo directamente sobre
`banco.trazas` y dice, para cada (zona, granularidad, W), cuantas entidades
pasan el criterio y cual es la peor. Es lo que hay que mirar ANTES de gastar una
pasada de `ventanear.py`.

OJO AL TRAMO. Por defecto mira las ultimas `--horas` horas de reloj, que es
donde el banco esta sano y sin huecos. Sobre el corpus entero el resultado NO
vale: hay cinco huecos de ingesta (E-63) y una ventana que cae en un hueco tiene
cero filas sin que eso diga nada del ancho.
"""
import argparse
import os
import subprocess
import sys

ORIGEN = "2026-09-09 05:57:52"   # RELOJ_ORIGEN del generador (E-25)
ACEL = 150.0                     # TIME_ACCELERATION

CH = ("kubectl exec -n banco-base deploy/clickhouse -- "
      "clickhouse-client --database banco")

# Las expresiones de entidad NO se copian aqui: se importan del catalogo, que es
# donde viven. Copiarlas costo una medicion falsa el 2026-11-17 — la granularidad
# C sin normalizar el exterior da 33 338 "aristas" de una observacion cada una en
# vez de las 6 del manifiesto, porque `source_service` lleva el id de sesion de
# la persona (el aviso estaba escrito en catalogo.py, en la entrada de la C).
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from catalogo import GRANULARIDADES   # noqa: E402

ETIQUETAS = {"A": "por servicio", "B": "por endpoint", "C": "por arista"}
GRAN = {k: (v, ETIQUETAS.get(k, "")) for k, v in GRANULARIDADES.items()}


def ch(sql, cmd):
    p = subprocess.run(cmd.split() + ["-q", sql + " FORMAT TSV"],
                       capture_output=True, text=True)
    if p.returncode:
        sys.exit(p.stderr.strip()[:400])
    return [l.split("\t") for l in p.stdout.strip().split("\n") if l]


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--horas", type=int, default=24, help="horas de reloj hacia atras")
    ap.add_argument("--ventanas", default="15,30,60,120,300,600")
    ap.add_argument("--zonas", default="a,b,c,d")
    ap.add_argument("--granularidades", default="A,B,C")
    ap.add_argument("--minimo", type=int, default=20, help="criterio T-038")
    # T-038 NO es un criterio global: quedo declarado CONDICIONADO A LA FASE del
    # ciclo el 2026-09-15, porque el valle falla por diseno y aplanarlo le
    # quitaria al experimento su parte mas informativa —es donde los detectores
    # producen falsos positivos—. Por defecto se mide sobre la fase activa; con
    # `--fase todo` se mide el dia entero, que es la cota pesimista.
    ap.add_argument("--fase", default="7-18",
                    help="horas simuladas de la fase activa, 'ini-fin', o 'todo'")
    ap.add_argument("--ch", default=CH)
    a = ap.parse_args()
    ventanas = [int(v) for v in a.ventanas.split(",")]
    if a.fase == "todo":
        filtro_fase, etiq_fase = "", "dia simulado COMPLETO (cota pesimista)"
    else:
        ini, fin = (int(x) for x in a.fase.split("-"))
        # hora_sim reconstruida del reloj determinista (E-25): el mismo calculo
        # que `verificar-unidad.py`, para que las dos herramientas hablen de la
        # misma hora simulada.
        filtro_fase = (
            "HAVING modulo((toUnixTimestamp(cubo) - "
            "toUnixTimestamp(toDateTime('%s','UTC')))/%s, 24) >= %d "
            "AND modulo((toUnixTimestamp(cubo) - "
            "toUnixTimestamp(toDateTime('%s','UTC')))/%s, 24) + {W}/%s <= %d"
            % (ORIGEN, ACEL, ini, ORIGEN, ACEL, ACEL, fin))
        etiq_fase = "fase activa, horas simuladas [%d, %d)" % (ini, fin)

    print("Barrido de anchos de ventana · ultimas %d h de reloj · %s\n"
          "criterio T-038: p05 de filas por ventana >= %d\n"
          % (a.horas, etiq_fase, a.minimo))
    for g in a.granularidades.split(","):
        expr, etiq = GRAN[g]
        print("granularidad %s (%s)" % (g, etiq))
        print("%-5s %6s %10s %10s %10s   %s"
              % ("zona", "W", "entidades", "pasan", "peor p05", "peor entidad"))
        for z in a.zonas.split(","):
            for W in ventanas:
                sql = """
                SELECT entidad, quantileExact(0.05)(n) AS p05
                FROM (
                  SELECT {expr} AS entidad,
                         toStartOfInterval(event_timestamp, INTERVAL {W} SECOND) AS cubo,
                         count() AS n
                  FROM banco.trazas
                  WHERE zona = '{z}'
                    AND event_timestamp > now() - INTERVAL {h} HOUR
                  GROUP BY entidad, cubo
                  {fase})
                GROUP BY entidad ORDER BY p05""".format(expr=expr, W=W, z=z, h=a.horas,
                                                        fase=filtro_fase.format(W=W))
                filas = ch(sql, a.ch)
                if not filas:
                    continue
                pasan = sum(1 for _, p in filas if float(p) >= a.minimo)
                peor, p05 = filas[0][0], float(filas[0][1])
                marca = "" if pasan == len(filas) else "   <-- no pasa"
                print("%-5s %6d %10d %10s %10.0f   %s%s"
                      % (z, W, len(filas), "%d/%d" % (pasan, len(filas)),
                         p05, peor[:38], marca))
        print()
    print("Lectura: el ancho minimo utilizable de una zona/granularidad es el primer W")
    print("cuya columna `pasan` esta completa. Por debajo, el dataset se puede generar")
    print("igual — y se vera normal — pero sus estadisticos de forma (curtosis, p95)")
    print("estaran calculados sobre muestras de unas pocas filas.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
