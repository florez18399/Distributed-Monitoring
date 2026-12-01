#!/usr/bin/env python3
"""Sella la cabecera de cada documento del plan: version y fecha de ultima edicion.

    ./sellar-cabeceras.py            # solo informa (por defecto no escribe)
    ./sellar-cabeceras.py --aplicar  # escribe las cabeceras

POR QUE EXISTE. La regla 4.1 del plan dice que al tocar un fichero se sube su
cabecera. A mano no se cumple: el 2026-11-14 los 17 documentos declaraban una
version ANTERIOR a su ultima edicion, y la Fase 2 —el documento mas editado—
decia 0.17.0 (2026-09-09) habiendose editado el 2026-11-10. Un lector que se fia
de la cabecera cree estar leyendo algo de hace dos meses, o al contrario.

COMO DECIDE LA VERSION. No la invento: es la version mas alta del CHANGELOG cuya
fecha es <= la fecha de ultima edicion del fichero (mtime). Asi la cabecera dice
"la version del plan que estaba en vigor cuando esto se edito por ultima vez",
que es lo que la regla 4.1 quiere decir.

LIMITE CONOCIDO. mtime es la ultima escritura del fichero, no la ultima edicion
de CONTENIDO: un `sed` que corrige una cita mueve la fecha igual que una
reescritura. Es el precio de tener una cabecera verificable en vez de una que
nadie actualiza; si hace falta precision, el historial fino esta en CHANGELOG.md.
"""
import argparse, datetime, os, re, sys

AQUI = os.path.dirname(os.path.abspath(__file__))
# Cabecera a mano, no se sella: su version es la del plan entero.
EXCLUIDOS = {"README.md", "ESTADO-ACTUAL.md", "CHANGELOG.md"}

RE_VER = re.compile(r"(\*\*Versión del plan:\*\* *)([0-9]+\.[0-9]+\.[0-9]+)")
RE_FECHA = re.compile(r"(\*\*(?:Última edición|Fecha|Última revisión):\*\* *)([0-9]{4}-[0-9]{2}-[0-9]{2})")


def versiones():
    """[(fecha, version)] del CHANGELOG, de mas nueva a mas vieja."""
    out = []
    for l in open(os.path.join(AQUI, "CHANGELOG.md"), encoding="utf-8"):
        m = re.match(r"## \[?([0-9]+\.[0-9]+\.[0-9]+)\]? *- *([0-9]{4}-[0-9]{2}-[0-9]{2})", l)
        if m:
            out.append((m.group(2), m.group(1)))
    if not out:
        sys.exit("no pude leer versiones del CHANGELOG")
    return out


def version_en(fecha, vs):
    """Version en vigor en esa fecha, o None si es anterior al CHANGELOG vivo.

    Las versiones 0.1.0-0.17.0 estan archivadas en historico/, asi que un fichero
    mas antiguo que la entrada mas vieja del CHANGELOG no se puede fechar desde
    aqui: se informa y se deja su version como esta, en vez de inventarle una.
    """
    for f, v in vs:          # ya viene de mas nueva a mas vieja
        if f <= fecha:
            return v
    return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--aplicar", action="store_true", help="escribe (por defecto solo informa)")
    a = ap.parse_args()
    vs = versiones()
    print("%-54s %-18s %-18s %s" % ("FICHERO", "CABECERA", "SELLO", ""))
    tocados = sin_cabecera = 0
    for n in sorted(os.listdir(AQUI)):
        if not n.endswith(".md") or n in EXCLUIDOS:
            continue
        ruta = os.path.join(AQUI, n)
        fecha = datetime.date.fromtimestamp(os.path.getmtime(ruta)).isoformat()
        ver = version_en(fecha, vs)
        s = open(ruta, encoding="utf-8").read()
        mv, mf = RE_VER.search(s), RE_FECHA.search(s)
        if ver is None:
            print("%-54s %-18s %-18s anterior al CHANGELOG vivo (0.1.0-0.17.0 estan en historico/)"
                  % (n, "%s / %s" % (mv.group(2) if mv else "—", mf.group(2) if mf else "—"),
                     "— / %s" % fecha))
            continue
        if not mv:
            print("%-54s %-18s %-18s sin cabecera de version" % (n, "—", "%s / %s" % (ver, fecha)))
            sin_cabecera += 1
            continue
        antes = "%s / %s" % (mv.group(2), mf.group(2) if mf else "—")
        if mv.group(2) == ver and mf and mf.group(2) == fecha:
            print("%-54s %-18s %-18s ya sellada" % (n, antes, "="))
            continue
        # Primero la fecha, DESPUES la version: al reves, el texto de la version
        # ya ha cambiado y el ancla con el que se inserta la fecha no se encuentra
        # (fallo silencioso: version sellada y fecha ausente).
        nuevo = s
        if mf:
            nuevo = RE_FECHA.sub(lambda m: m.group(1) + fecha, nuevo, count=1)
        else:
            nuevo = nuevo.replace(mv.group(0), mv.group(0) + " · **Última edición:** " + fecha, 1)
        nuevo = RE_VER.sub(lambda m: m.group(1) + ver, nuevo, count=1)
        print("%-54s %-18s %-18s %s" % (n, antes, "%s / %s" % (ver, fecha),
                                        "SELLADA" if a.aplicar else "(seria sellada)"))
        if a.aplicar:
            # El sello NO debe mover la fecha del fichero: si la moviera, la
            # proxima corrida leeria la fecha del sello como "ultima edicion" y
            # el fichero se auto-promocionaria a la version vigente sin que su
            # contenido haya cambiado. Se captura el mtime ANTES de escribir.
            st = os.stat(ruta)
            open(ruta, "w", encoding="utf-8").write(nuevo)
            os.utime(ruta, (st.st_atime, st.st_mtime))
        tocados += 1
    print("\n%d cabeceras %s · %d sin cabecera de version"
          % (tocados, "selladas" if a.aplicar else "por sellar", sin_cabecera))
    return 0


if __name__ == "__main__":
    sys.exit(main())
