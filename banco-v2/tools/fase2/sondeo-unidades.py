#!/usr/bin/env python3
"""Sondeo de ocupacion en UNIDADES DE COMPUTO (D-2.7, evidencia de E-50).

Una unidad de computo = 10 ms de CPU dentro del periodo CFS de 100 ms = 100 miliCPU.
Con eso el limite del nodo y su funcion de servicio quedan en la misma unidad:

    limite (unidades por periodo) = umbral.cpu / 100
    funcion de servicio (unidades)  = carga.media        (tras T-228, con UNIDAD = 10 ms)

Mientras UNIDAD_TRABAJO_MS siga en 15, `carga.media` se reescala aqui por 15/10 para
leer los manifiestos de hoy en la unidad nueva sin tocarlos.

Uso:  python3 banco-v2/tools/fase2/sondeo-unidades.py [--unidad-vieja 15] [--unidad 10]
"""
import argparse
import glob
import json
import os
import re

RAIZ = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
MANIFIESTOS = os.path.join(RAIZ, "k8s", "arquitecturas", "arq-*.json")
MODELO = os.path.join(os.path.dirname(os.path.abspath(__file__)), "modelo-servicio.py")
PERIODO_MS = 100.0


def lambdas_medidas():
    """La tabla MEDIDO de modelo-servicio.py: (lambda_media, E[S] ms, lambda_pico)."""
    src = open(MODELO, encoding="utf-8").read()
    m = re.search(r"MEDIDO = (\{.*?\})\n\nCONSULTA", src, re.S)
    if not m:
        raise SystemExit("no se encontro la tabla MEDIDO en modelo-servicio.py")
    return eval(m.group(1))  # noqa: S307 - tabla literal del propio repositorio


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--unidad", type=float, default=10.0,
                    help="ms de CPU por unidad de computo (objetivo de T-228)")
    ap.add_argument("--unidad-vieja", type=float, default=15.0,
                    help="UNIDAD_TRABAJO_MS con que estan escritos los manifiestos de hoy")
    a = ap.parse_args()

    medido = lambdas_medidas()
    por_periodo = 1000.0 / PERIODO_MS   # periodos por segundo

    print("1 unidad = %g ms de CPU en un periodo de %g ms  =>  limite(u/periodo) = umbral.cpu / %g"
          % (a.unidad, PERIODO_MS, a.unidad * PERIODO_MS / 10.0))
    print("carga.media leida con UNIDAD_TRABAJO_MS = %g y reescalada a la unidad nueva (x%.3f)\n"
          % (a.unidad_vieja, a.unidad_vieja / a.unidad))

    total_dem = total_lim = 0.0
    for f in sorted(glob.glob(MANIFIESTOS)):
        d = json.load(open(f, encoding="utf-8"))
        z = d["id"]
        if z not in medido:
            continue
        print("== arq-%s" % z)
        print("  %-14s %8s %7s %9s %9s %8s" %
              ("nodo", "lim u/P", "sf u", "lam pico", "dem u/s", "ocup"))
        dem_arq = lim_arq = 0.0
        for s in d["nodes"]:
            n = s.get("name") or s.get("id")
            if n not in medido[z]:
                continue
            cpu_m = int(str(s["umbral"]["cpu"]).rstrip("m"))
            lim_P = cpu_m / (a.unidad * PERIODO_MS / 10.0)   # unidades por periodo
            lim_s = lim_P * por_periodo                      # unidades por segundo
            sf = s["carga"]["media"] * a.unidad_vieja / a.unidad
            lam_pico = medido[z][n][2]
            dem = lam_pico * sf
            dem_arq += dem
            lim_arq += lim_s
            print("  %-14s %8.1f %7.2f %9.3f %9.2f %7.1f%%" %
                  (n, lim_P, sf, lam_pico, dem, 100.0 * dem / lim_s))
        print("  %-14s %8s %7s %9s %9.2f %7.1f%%   (%.0fm de %.0fm declarados)\n" %
              ("TOTAL", "", "", "", dem_arq, 100.0 * dem_arq / lim_arq,
               dem_arq * a.unidad, lim_arq * a.unidad))
        total_dem += dem_arq
        total_lim += lim_arq

    print("las cuatro juntas: %.0fm demandados en el pico de %.0fm declarados en limites (%.1f%%)"
          % (total_dem * a.unidad, total_lim * a.unidad, 100.0 * total_dem / total_lim))
    print()
    print("Llevar los 25 nodos a ocupacion 0,85 tiene DOS extremos, y ninguno es gratis:")
    print("  (i) subir la demanda con los limites de hoy: %.2f nucleos quemados"
          % (0.85 * total_lim * a.unidad / 1000.0))
    print("      (demanda x%.1f, por carga por peticion o por caudal)"
          % (0.85 * total_lim / total_dem))
    print("  (ii) bajar los limites con la demanda de hoy: %.2f nucleos declarados en total,"
          % (total_dem / 0.85 * a.unidad / 1000.0))
    print("       o sea ~%.0fm por nodo de media -- por debajo del suelo practico de un proceso"
          % (total_dem / 0.85 * a.unidad / 25.0))
    print("       Node con sondas HTTP. Ese suelo lo mide T-229; es el que decide el regimen.")


if __name__ == "__main__":
    main()
