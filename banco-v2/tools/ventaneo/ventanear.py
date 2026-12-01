#!/usr/bin/env python3
"""Job de ventaneo traza -> serie temporal. Fase 5, entregable 1.

    ventanear.py --zona a --granularidad A --ventana 60 --stride 30 \
                 --desde '2026-09-09 00:00:00' --hasta '2026-09-09 06:00:00'

Escribe formato LARGO en `banco.series` (una fila por dataset x entidad x
estadistico x ventana) y registra el dataset en `banco.datasets`. La matriz
plana (Estructura 1) y el tensor (Estructura 2) se derivan de ahi con un pivote:
ver `exportar.py`.

TRES DECISIONES, TRES PARAMETROS. Ninguna de las tres esta cableada, porque las
tres son variables experimentales de la tesis, no constantes:
  Eje 1 granularidad  --granularidad A|B|C
  Eje 2 estadisticos  --estadisticos (por defecto el catalogo entero)
  Eje 3 estructura    fuera de este job: banco.series es el registro canonico
                      y las estructuras 1/2/3 se exportan desde el.

VENTANAS SOLAPADAS SIN AUTOJOIN. Con stride s y ventana W = k*s, cada fila
pertenece a exactamente k ventanas. En vez de un join de la tabla consigo misma
—que sobre millones de filas es caro— se replica la fila k veces con
`arrayJoin(range(k))` y se le resta el desplazamiento al inicio de su cubo de
ancho s. Es exacto y de un solo barrido. Exige W multiplo de s, y se comprueba.

IDEMPOTENTE. `banco.series` es ReplacingMergeTree con el dataset_id en la clave:
reejecutar el mismo dataset_id reemplaza en vez de duplicar. Importa, porque el
ventaneo se va a repetir muchas veces mientras se afina el catalogo (y este
banco ya perdio tiempo una vez persiguiendo duplicados inexistentes, T-DUP1).
"""
import argparse
import json
import subprocess
import sys
from datetime import datetime

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from catalogo import CATALOGO, POR_DEFECTO, GRANULARIDADES   # noqa: E402

CH_POR_DEFECTO = ("kubectl exec -n banco-base deploy/clickhouse -- "
                  "clickhouse-client --database banco")


def clickhouse(sql, ch_cmd, formato=None):
    if formato:
        sql = f"{sql} FORMAT {formato}"
    p = subprocess.run(ch_cmd.split() + ["--multiquery", "-q", sql],
                       capture_output=True, text=True)
    if p.returncode != 0:
        sys.stderr.write(p.stderr)
        raise SystemExit(f"clickhouse fallo ({p.returncode})")
    return p.stdout.strip()


def construir_sql(a):
    k = a.ventana // a.stride
    entidad = GRANULARIDADES[a.granularidad]
    stats = [(n, CATALOGO[n][0].format(W=a.ventana)) for n in a.estadisticos]

    # El formato largo se produce con un solo arrayJoin sobre pares
    # (nombre, valor): asi anadir un estadistico es anadir un elemento al
    # array, no una columna al esquema ni una rama al SQL.
    pares = ",\n            ".join(
        f"('{n}', toFloat64({e}))" for n, e in stats)

    filtro_zona = f"AND zona = '{a.zona}'" if a.zona != "*" else ""

    return f"""
INSERT INTO banco.series
SELECT
    '{a.dataset_id}'                        AS dataset_id,
    zona,
    '{a.granularidad}'                      AS granularidad,
    entidad,
    ventana_ini,
    tupla.1                                 AS estadistico,
    tupla.2                                 AS valor
FROM (
    SELECT
        zona,
        {entidad}                           AS entidad,
        toStartOfInterval(event_timestamp, INTERVAL {a.stride} SECOND)
            - INTERVAL desplazamiento * {a.stride} SECOND
                                            AS ventana_ini,
        [
            {pares}
        ]                                   AS tuplas
    FROM banco.trazas
    ARRAY JOIN range({k})                   AS desplazamiento
    WHERE event_timestamp >= toDateTime64('{a.desde}', 3)
      AND event_timestamp <  toDateTime64('{a.hasta}', 3)
      {filtro_zona}
    GROUP BY zona, entidad, ventana_ini
    -- Las k-1 primeras y ultimas ventanas del rango estan TRUNCADAS: solo ven
    -- la parte del intervalo que cae dentro del filtro. Se descartan aqui, no
    -- en el consumidor, porque una ventana a medias no es un dato malo — es un
    -- dato que parece bueno y vale menos.
    HAVING ventana_ini >= toDateTime64('{a.desde}', 3)
       AND ventana_ini + INTERVAL {a.ventana} SECOND <= toDateTime64('{a.hasta}', 3)
)
ARRAY JOIN tuplas AS tupla
"""


def main():
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--zona", default="a", help="arquitectura, o '*' para todas")
    p.add_argument("--granularidad", choices=list(GRANULARIDADES), default="A")
    p.add_argument("--ventana", type=int, required=True, help="ancho W, segundos")
    p.add_argument("--stride", type=int, help="salto s, segundos (por defecto W: sin solape)")
    p.add_argument("--desde", required=True, help="'YYYY-MM-DD HH:MM:SS'")
    p.add_argument("--hasta", required=True)
    p.add_argument("--estadisticos", help="lista separada por comas; por defecto, todo el catalogo")
    p.add_argument("--dataset-id", help="por defecto <zona>-<gran>-W<W>s<s>-<fecha>")
    p.add_argument("--campana", default="", help="campana de Fase 4 de origen; vacio = NORMAL")
    p.add_argument("--particion", default="mixto",
                   choices=["train", "test", "mixto"],
                   help="T-039 pedira ademas 'calibracion': hoy el Enum de "
                        "banco.datasets no lo tiene y anadirlo es un ALTER")
    p.add_argument("--notas", default="")
    p.add_argument("--ch-cmd", default=CH_POR_DEFECTO)
    p.add_argument("--dry-run", action="store_true", help="imprime el SQL y sale")
    a = p.parse_args()

    a.stride = a.stride or a.ventana
    if a.ventana % a.stride:
        raise SystemExit(f"la ventana ({a.ventana} s) debe ser multiplo del "
                         f"stride ({a.stride} s): el solape se construye "
                         f"replicando cada fila W/s veces")
    a.estadisticos = ([s.strip() for s in a.estadisticos.split(",")]
                      if a.estadisticos else list(POR_DEFECTO))
    desconocidos = [s for s in a.estadisticos if s not in CATALOGO]
    if desconocidos:
        raise SystemExit(f"estadisticos fuera del catalogo: {desconocidos}\n"
                         f"disponibles: {', '.join(CATALOGO)}")
    if not a.dataset_id:
        a.dataset_id = (f"{a.zona}-{a.granularidad}-W{a.ventana}s{a.stride}"
                        f"-{datetime.now():%Y%m%d}")

    sql = construir_sql(a)
    if a.dry_run:
        print(sql)
        return

    print(f">> {a.dataset_id}: granularidad {a.granularidad}, W={a.ventana}s "
          f"s={a.stride}s, {len(a.estadisticos)} estadisticos")
    clickhouse(f"ALTER TABLE banco.series DELETE WHERE dataset_id = '{a.dataset_id}'",
               a.ch_cmd)
    clickhouse(sql, a.ch_cmd)

    resumen = clickhouse(f"""
        SELECT count(), uniqExact(entidad), uniqExact(ventana_ini),
               min(ventana_ini), max(ventana_ini)
        FROM banco.series WHERE dataset_id = '{a.dataset_id}'""",
        a.ch_cmd, "TSV").split("\t")
    filas, entidades, ventanas, ini, fin = resumen

    # El catalogo del dataset. Sustituye a la "convencion de nombres de fichero"
    # que el checklist de Fase 5 pedia: es un INSERT, y se consulta con SQL.
    estad = "[" + ",".join(f"'{s}'" for s in a.estadisticos) + "]"
    clickhouse(f"""
        INSERT INTO banco.datasets
        (dataset_id, zona, granularidad, estructura, ventana_seg, stride_seg,
         estadisticos, rango_ini, rango_fin, campana, particion, notas)
        VALUES ('{a.dataset_id}', '{a.zona}', '{a.granularidad}', 'plana',
                {a.ventana}, {a.stride}, {estad},
                toDateTime64('{a.desde}',3), toDateTime64('{a.hasta}',3),
                '{a.campana}', '{a.particion}',
                '{a.notas}')""", a.ch_cmd)

    print(f"   {int(filas):,} filas · {entidades} entidades · {ventanas} ventanas"
          .replace(",", " "))
    print(f"   {ini} -> {fin}")

    # Adecuacion de muestreo (T-038). Se imprime SIEMPRE, sin pedirlo: un
    # dataset cuyo p05 de n_filas es 1 se ve exactamente igual que uno bueno
    # hasta que alguien calcula una curtosis sobre una muestra de tamano uno.
    if "n_filas" in a.estadisticos:
        print("\n   adecuacion de muestreo — filas por ventana (T-038: p05 >= 20)")
        print(clickhouse(f"""
            SELECT entidad,
                   round(quantileExact(0.05)(valor)) AS p05,
                   round(median(valor))              AS mediana,
                   countIf(valor < 20) / count()     AS frac_pobres
            FROM banco.series
            WHERE dataset_id = '{a.dataset_id}' AND estadistico = 'n_filas'
            GROUP BY entidad ORDER BY p05 LIMIT 12""",
            a.ch_cmd, "PrettyCompactMonoBlock"))


if __name__ == "__main__":
    main()
