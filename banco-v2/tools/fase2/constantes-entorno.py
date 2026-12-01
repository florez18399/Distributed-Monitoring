#!/usr/bin/env python3
"""T-227 — las CONSTANTES DE ENTORNO del corpus, leidas del banco vivo.

    tools/fase2/constantes-entorno.py            # texto
    tools/fase2/constantes-entorno.py --json     # para pegar en banco.datasets.notas

POR QUE EXISTE. El modelo del banco (N1-N12) descansa en constantes que NO estan
en el manifiesto: el tramo CFS del kernel, la unidad de computo, la aceleracion
del reloj, su origen y las imagenes en vuelo. Una replica que no las iguale mide
otra cosa, y hasta ahora solo estaban escritas en el plan — es decir, no viajaban
con los datos. Esto las emite en una linea para sellarlas en cada dataset.

LA QUE MAS IMPORTA. `1 unidad de computo = 10 ms de CPU en el periodo CFS de
100 ms = 100 miliCPU` (D-2.7, T-228). El periodo es del KERNEL y es bandera del
kubelet, no campo del Pod: otro `--cpu-cfs-quota-period` obliga a reescalar
`carga.media` y `umbral.cpu` A LA VEZ, o `limite(u/periodo) = umbral.cpu/100`
deja de valer. Se lee del cgroup, no se supone.
"""
import argparse, json, re, subprocess, sys, platform


def kc(*a):
    r = subprocess.run(["kubectl", *a], capture_output=True, text=True)
    return r.stdout.strip() if r.returncode == 0 else ""


def env_de(ns, dep, cont, nombre):
    return kc("get", "deploy", dep, "-n", ns, "-o",
              "jsonpath={range .spec.template.spec.containers[?(@.name=='%s')].env[?(@.name=='%s')]}"
              "{.value}{end}" % (cont, nombre))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--zona", default="a")
    ap.add_argument("--nodo", default="catalog-api")
    a = ap.parse_args()
    ns = "arq-" + a.zona

    cpumax = kc("exec", "-n", ns, "deploy/" + a.nodo, "-c", "core", "--",
                "cat", "/sys/fs/cgroup/cpu.max")
    q_us, p_us = (cpumax.split() + ["", ""])[:2] if cpumax else ("", "")
    periodo_ms = int(p_us) / 1000.0 if p_us.isdigit() else None
    unidad_ms = env_de(ns, a.nodo, "core", "UNIDAD_TRABAJO_MS")
    gen = "mock-traffic-generator"
    c = {
        "medido_en": subprocess.run(["date", "-u", "+%Y-%m-%dT%H:%M:%SZ"],
                                    capture_output=True, text=True).stdout.strip(),
        "kernel": platform.release(),
        "cgroup": "v2",
        "cfs_periodo_ms": periodo_ms,
        "unidad_trabajo_ms": float(unidad_ms) if unidad_ms else None,
        "unidad_mcpu": (float(unidad_ms) / periodo_ms * 1000) if unidad_ms and periodo_ms else None,
        "regla_limite": "limite(unidades por periodo) = umbral.cpu / 100",
        "regla_servicio": "funcion de servicio(unidades) = carga.media",
        "time_acceleration_s_por_hora_sim": float(env_de("banco-base", gen, "generador",
                                                         "TIME_ACCELERATION") or 0) or None,
        "reloj_origen": env_de("banco-base", gen, "generador", "RELOJ_ORIGEN") or None,
        "ciclo_semanal": env_de("banco-base", gen, "generador", "CICLO_SEMANAL") or None,
        "semilla_variabilidad": env_de("banco-base", gen, "generador", "SEMILLA") or None,
        "persona_pool_size": env_de("banco-base", gen, "generador", "PERSONA_POOL_SIZE") or None,
        "imagen_generador": kc("get", "deploy", gen, "-n", "banco-base", "-o",
                               "jsonpath={.spec.template.spec.containers[0].image}") or None,
        "imagen_app": kc("get", "deploy", a.nodo, "-n", ns, "-o",
                         "jsonpath={range .spec.template.spec.containers[?(@.name=='core')]}"
                         "{.image}{end}") or None,
        "instruccion_de_replica": ("si el kubelet usa otro --cpu-cfs-quota-period, reescalar "
                                   "carga.media y umbral.cpu A LA VEZ por el mismo factor"),
    }
    if a.json:
        print(json.dumps(c, ensure_ascii=False, separators=(",", ":")))
        return 0
    print("CONSTANTES DE ENTORNO DEL CORPUS  (T-227 · leidas del banco vivo)\n")
    ancho = max(len(k) for k in c)
    for k, v in c.items():
        print("  %-*s  %s" % (ancho, k, v))
    falta = [k for k, v in c.items() if v is None]
    if falta:
        print("\nNO SE PUDO LEER: %s — el corpus NO debe sellarse con huecos." % ", ".join(falta))
        return 2
    print("\nTodas leidas. Sellar con --json en `banco.datasets.notas` de cada dataset (T-205).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
