#!/usr/bin/env python3
"""E-62 — A/B de UN SOLO NODO para separar la unidad de computo de la reserva.

    tools/fase2/ab-unidad.py --zona a --nodo payments-api --unidad 15   # ensayo
    tools/fase2/ab-unidad.py --zona a --nodo payments-api --unidad 15 --aplicar
    tools/fase2/ab-unidad.py --zona a --revertir

POR QUE EXISTE. El redespliegue del 2026-11-10 04:26-04:30 aplico DOS cambios a
la vez: la unidad de computo (T-228, 15 -> 10 ms con los 25 `carga.media` x1,5) y
las reservas por papel (T-227). Los dos mueven `E[S]`, asi que el desvio por nodo
que quedo —7 de 25 fuera de +-5 %, en las dos direcciones— no se puede atribuir a
ninguno de los dos. Esto es E-62, y la salida elegida por el usuario el
2026-11-17 es dirimirlo: mover la unidad SOLA, en UN nodo, sin tocar su reserva.

QUE HACE. Reescribe la unidad de ese nodo y divide su `carga.media`/`carga.sigma`
por el mismo factor, de modo que el trabajo absoluto

    W = carga.media x UNIDAD_TRABAJO_MS

quede IDENTICO hasta el ultimo decimal (se comprueba con Decimal y se aborta si
no es exacto: un redondeo aqui seria indistinguible del efecto que se busca).
Todo lo demas del nodo —y las tres arquitecturas restantes, y los otros tres
nodos de esta— se queda como esta. Un cambio por redespliegue, que es la regla
que E-62 dejo escrita.

COMO SE LEE EL RESULTADO. Pasada ~1 h de reloj (= 1 dia simulado) se compara
emparejando por fase del ciclo:

    tools/fase2/verificar-unidad.py --cambio '<instante que imprime esto>' \
                                    --atras 24 --min-n 500

Los otros tres nodos de la zona son el CONTROL: no se han tocado, asi que su
desvio es la deriva del banco en esa ventana. El veredicto es la DIFERENCIA entre
el desvio del nodo tratado y el de los controles, no el desvio a secas.

  - tratado dentro del ruido de los controles -> la unidad es neutra, y el
    desvio del 2026-11-10 lo explica la reserva (o la recolocacion de pods);
    T-228 cierra con el checkpoint cumplido.
  - tratado fuera -> la unidad NO es neutra y hay que buscarlo en `quemar()`,
    no en los manifiestos.

El manifiesto NO se toca: el values-<zona>-ab.yaml es un artefacto derivado,
igual que values-<zona>.yaml, y `--revertir` (o cualquier `desplegar.sh`) vuelve
a la linea base declarada.
"""
import argparse
import datetime
import importlib.util
import json
import pathlib
import re
import subprocess
import sys
from decimal import Decimal

RAIZ = pathlib.Path(__file__).resolve().parents[2]
CHART = RAIZ / "k8s/charts/arquitectura"
REGISTRO = RAIZ.parent / "docs/plan-trabajo/artefactos-fase2/ab-e62-registro.json"


def conversor():
    """Importa manifiesto-a-values.py (el guion lleva guiones: no es importable
    por nombre). Se reutiliza EL MISMO traductor que usa desplegar.sh para que
    el values del A/B y el de la linea base no puedan divergir."""
    ruta = RAIZ / "k8s/scripts/manifiesto-a-values.py"
    spec = importlib.util.spec_from_file_location("m2v", ruta)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def unidad_base():
    """La unidad del chart (motor.unidadMs de values.yaml)."""
    txt = (CHART / "values.yaml").read_text(encoding="utf-8")
    m = re.search(r"^motor:\s*$(.*?)^\S", txt, re.M | re.S)
    cuerpo = m.group(1) if m else txt
    u = re.search(r"^\s+unidadMs:\s*\"?([0-9.]+)\"?", cuerpo, re.M)
    if not u:
        sys.exit("no encuentro motor.unidadMs en values.yaml")
    return Decimal(u.group(1))


def helm(zona, valores, kubeconfig):
    env = {"KUBECONFIG": kubeconfig} if kubeconfig else None
    cmd = ["helm", "upgrade", "--install", "arq-%s" % zona, str(CHART),
           "-f", str(valores), "--namespace", "arq-%s" % zona,
           "--create-namespace", "--wait", "--timeout", "20m"]
    print("   " + " ".join(cmd))
    import os
    e = dict(os.environ)
    if kubeconfig:
        e["KUBECONFIG"] = kubeconfig
    r = subprocess.run(cmd, env=e)
    if r.returncode:
        sys.exit("helm fallo con codigo %d — el banco puede haber quedado a "
                 "medias. Comprueba `helm list -n arq-%s` ANTES de medir nada."
                 % (r.returncode, zona))


def ahora():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def main():
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--zona", required=True)
    p.add_argument("--nodo", help="nodo tratado (obligatorio salvo con --revertir)")
    p.add_argument("--unidad", type=Decimal, help="UNIDAD_TRABAJO_MS para ESE nodo")
    p.add_argument("--aplicar", action="store_true", help="sin esto solo se ensaya")
    p.add_argument("--revertir", action="store_true",
                   help="vuelve a la linea base declarada en el manifiesto")
    p.add_argument("--kubeconfig", default="/etc/rancher/k3s/k3s.yaml")
    a = p.parse_args()

    conv = conversor()
    man = RAIZ / ("k8s/arquitecturas/arq-%s.json" % a.zona)
    datos = json.loads(man.read_text(encoding="utf-8"))
    vals = conv.convertir(datos, a.zona, "api-gateway")
    base = CHART / ("values-%s.yaml" % a.zona)

    def escribir(destino, v):
        destino.write_text("# Generado por ab-unidad.py (E-62). Derivado: no editar.\n"
                           + conv.yaml_min(v) + "\n", encoding="utf-8")

    if a.revertir:
        escribir(base, vals)
        print("REVERTIR arq-%s a la linea base del manifiesto" % a.zona)
        if not a.aplicar and not a.revertir:
            return 0
        t0 = ahora()
        helm(a.zona, base, a.kubeconfig)
        t1 = ahora()
        print("\nrevertido · inicio %s · fin %s (UTC)" % (t0, t1))
        apuntar({"accion": "revertir", "zona": a.zona, "inicio": t0, "fin": t1})
        return 0

    if not a.nodo or a.unidad is None:
        sys.exit("hacen falta --nodo y --unidad (o --revertir)")

    nodos = vals["arquitectura"]["nodos"]
    nodo = next((n for n in nodos if n["nombre"] == a.nodo), None)
    if nodo is None:
        sys.exit("en arq-%s no hay un nodo %r. Hay: %s"
                 % (a.zona, a.nodo, ", ".join(n["nombre"] for n in nodos)))

    u0 = unidad_base()
    media0 = Decimal(nodo.get("carga_media", "1.0"))
    sigma0 = Decimal(nodo.get("carga_sigma", "0.25"))
    # El trabajo absoluto tiene que quedar IGUAL. Si la division no es exacta en
    # decimal, el A/B mediria el redondeo y no la unidad: se aborta.
    media1 = (media0 * u0) / a.unidad
    sigma1 = (sigma0 * u0) / a.unidad
    for nombre, v0, v1 in (("carga.media", media0, media1), ("carga.sigma", sigma0, sigma1)):
        if v0 * u0 != v1 * a.unidad:
            sys.exit("%s no se puede reescalar exactamente de %s a %s ms "
                     "(%s x %s != %s x %s). Elige otra unidad."
                     % (nombre, u0, a.unidad, v0, u0, v1, a.unidad))

    nodo["unidad_trabajo_ms"] = str(a.unidad)
    nodo["carga_media"] = str(media1.normalize())
    nodo["carga_sigma"] = str(sigma1.normalize())

    print("A/B de E-62 · arq-%s · nodo TRATADO: %s" % (a.zona, a.nodo))
    print("  unidad      %s ms  ->  %s ms" % (u0, a.unidad))
    print("  carga.media %s     ->  %s" % (media0, media1.normalize()))
    print("  carga.sigma %s     ->  %s" % (sigma0, sigma1.normalize()))
    print("  W = media x unidad: %s ms  ->  %s ms  (identico)"
          % (media0 * u0, media1 * a.unidad))
    print("  reserva, limite, plazo, en_vuelo y memoria: SIN TOCAR")
    print("  CONTROLES (misma zona, sin tocar): %s"
          % ", ".join(n["nombre"] for n in nodos if n["nombre"] != a.nodo))

    ab = CHART / ("values-%s-ab.yaml" % a.zona)
    escribir(ab, vals)
    print("\nvalues del A/B: %s" % ab)
    if not a.aplicar:
        print("\nENSAYO: no se ha tocado el banco. Repite con --aplicar.")
        return 0

    t0 = ahora()
    helm(a.zona, ab, a.kubeconfig)
    t1 = ahora()
    corte = (datetime.datetime.strptime(t1, "%Y-%m-%d %H:%M:%S")
             + datetime.timedelta(minutes=15)).strftime("%Y-%m-%d %H:%M:%S")
    print("\nA/B APLICADO · despliegue %s -> %s (UTC)" % (t0, t1))
    print("corte recomendado para medir: %s" % corte)
    print("  (+15 min: el bucle de `quemar()` depende del JIT de V8 y los primeros")
    print("   minutos de un pod recien arrancado llevan el sesgo de calentamiento")
    print("   que E-52 confundio con un sesgo del cambio.)")
    print("\nDentro de ~1 h de reloj (= 1 dia simulado):")
    print("  tools/fase2/verificar-unidad.py --cambio '%s' --atras 24 --min-n 500" % corte)
    print("Y para volver a la linea base:")
    print("  tools/fase2/ab-unidad.py --zona %s --revertir --aplicar" % a.zona)
    apuntar({"accion": "aplicar", "zona": a.zona, "nodo": a.nodo,
             "unidad_antes": str(u0), "unidad_despues": str(a.unidad),
             "carga_media_antes": str(media0), "carga_media_despues": str(media1.normalize()),
             "inicio": t0, "fin": t1, "corte": corte})
    return 0


def apuntar(fila):
    """Deja el instante por escrito. Un A/B cuyo instante solo vive en la
    terminal es un A/B que no se puede volver a medir."""
    hist = []
    if REGISTRO.exists():
        hist = json.loads(REGISTRO.read_text(encoding="utf-8"))
    hist.append(fila)
    REGISTRO.write_text(json.dumps(hist, indent=1, ensure_ascii=False) + "\n",
                        encoding="utf-8")
    print("registrado en %s" % REGISTRO)


if __name__ == "__main__":
    sys.exit(main())
