#!/usr/bin/env bash
# Purga del corpus: borra las trazas anteriores a un instante de corte, las
# derivadas que dependian de ellas y deja el historico homogeneo.
#
#   k8s/scripts/purgar-corpus.sh '2026-09-26 03:05:00'          # pide confirmacion
#   k8s/scripts/purgar-corpus.sh '2026-09-26 03:05:00' --si     # sin preguntar
#
# POR QUE EXISTE. Cada cambio en la forma del dato abre una frontera en el
# corpus (E-17): las filas de antes y las de despues no son el mismo
# experimento, y un dataset que cruce la frontera mezcla dos instrumentos. Una
# vez que el regimen nuevo esta verificado, lo anterior es ruido que ademas
# ocupa disco y hace que las invariantes de corpus completo no quepan en el
# presupuesto de consulta (E-34).
#
# QUE BORRA, EN ESTE ORDEN:
#   1. las PARTICIONES de banco.trazas enteramente anteriores al corte
#      (instantaneo: se tira el directorio, no se reescribe nada);
#   2. las filas sueltas anteriores al corte dentro de la particion del dia del
#      corte (mutacion, mas cara, por eso va despues y solo sobre ese dia);
#   3. banco.series y banco.datasets: toda serie derivada de trazas que ya no
#      existen es irreproducible. Regenerarlas cuesta 1-2 s por dataset con
#      tools/ventaneo/ventanear.py.
#
# NO BORRA: banco.reloj (es el registro del generador, no del trafico) ni
# banco.campanas (es ground truth: sin el, las anomalias inyectadas dejan de
# ser interpretables).
set -euo pipefail
CORTE="${1:-}"
[ -n "$CORTE" ] || { echo "uso: $0 'YYYY-MM-DD HH:MM:SS' [--si]" >&2; exit 2; }
export KUBECONFIG="${KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}"
CH() { kubectl exec -n banco-base deploy/clickhouse -- clickhouse-client -q "$1"; }

DIA_CORTE=$(date -u -d "$CORTE" +%Y%m%d)
FILAS_ANTES=$(CH "SELECT count() FROM banco.trazas")
FILAS_BORRAR=$(CH "SELECT count() FROM banco.trazas WHERE event_timestamp < '$CORTE'")
DISCO_ANTES=$(CH "SELECT formatReadableSize(sum(bytes_on_disk)) FROM system.parts WHERE database='banco' AND active")
mapfile -t PARTES < <(CH "SELECT DISTINCT partition FROM system.parts WHERE database='banco' AND table='trazas' AND active AND partition NOT LIKE '%${DIA_CORTE}%' FORMAT TSVRaw")

echo "corte:        $CORTE"
echo "filas:        $FILAS_ANTES en total, $FILAS_BORRAR por debajo del corte"
echo "particiones:  ${#PARTES[@]} anteriores al dia $DIA_CORTE"
echo "disco actual: $DISCO_ANTES"
echo "tambien se vacian banco.series y banco.datasets (derivadas del corpus viejo)"
if [ "${2:-}" != "--si" ]; then
    read -r -p "ESTO NO SE PUEDE DESHACER. Escriba PURGAR para continuar: " r
    [ "$r" = "PURGAR" ] || { echo "cancelado"; exit 1; }
fi

for p in "${PARTES[@]}"; do
    [ -n "$p" ] || continue
    CH "ALTER TABLE banco.trazas DROP PARTITION $p"
done
echo "particiones borradas: ${#PARTES[@]}"

CH "ALTER TABLE banco.trazas DELETE WHERE event_timestamp < '$CORTE' SETTINGS mutations_sync = 2"
CH "TRUNCATE TABLE banco.series"
CH "TRUNCATE TABLE banco.datasets"

echo
echo "filas restantes: $(CH "SELECT count() FROM banco.trazas")"
echo "rango:           $(CH "SELECT concat(toString(min(event_timestamp)), ' -> ', toString(max(event_timestamp))) FROM banco.trazas")"
echo "disco:           $(CH "SELECT formatReadableSize(sum(bytes_on_disk)) FROM system.parts WHERE database='banco' AND active")"
echo "series/datasets: $(CH "SELECT count() FROM banco.series") / $(CH "SELECT count() FROM banco.datasets")"
echo
echo "Actualice la frontera en docs/plan-trabajo/ESTADO-ACTUAL.md §1."
