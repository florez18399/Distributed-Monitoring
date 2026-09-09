#!/usr/bin/env bash
# Destruye el banco v3. Por defecto conserva los datos (PVC de ClickHouse,
# Kafka y Grafana), igual que el apagado no destructivo de la v1.
#
#   k8s/scripts/destruir.sh              # todas las arquitecturas desplegadas
#   k8s/scripts/destruir.sh b            # solo la arquitectura b, deja el resto
#   k8s/scripts/destruir.sh --con-datos  # borra tambien los PVCs
#
# Sin argumentos descubre las arquitecturas por sus namespaces `arq-*`, no por
# una lista escrita a mano: es la contrapartida de T-029 en el lado del
# despliegue.
set -euo pipefail
RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$RAIZ"

con_datos=0
if [ "${1:-}" = "--con-datos" ]; then
    con_datos=1
    shift
fi

arqs=("$@")
if [ ${#arqs[@]} -eq 0 ]; then
    mapfile -t arqs < <(kubectl get ns -o name 2>/dev/null \
        | sed -n 's|^namespace/arq-||p')
fi

for id in "${arqs[@]}"; do
    echo ">> Retirando arquitectura ${id}"
    helm uninstall "arq-${id}" --namespace "arq-${id}" 2>/dev/null || true
done

# Solo se retira el piso global si no queda ninguna arquitectura en pie: es
# compartido, y tirarlo mientras otra arquitectura sigue viva le quitaria a esa
# el ClickHouse donde escribe.
restantes=$(kubectl get ns -o name 2>/dev/null | grep -c '^namespace/arq-' || true)
if [ "${restantes:-0}" -le "${#arqs[@]}" ]; then
    echo ">> Retirando el piso global"
    kubectl delete -f k8s/base/ --ignore-not-found=true
else
    echo ">> Piso global conservado: aun hay arquitecturas desplegadas"
fi

if [ "$con_datos" = "1" ]; then
    echo ">> Borrando PVCs (los datos de ClickHouse/Kafka/Grafana se pierden)"
    kubectl delete pvc --all -n banco-base --ignore-not-found=true
    for id in "${arqs[@]}"; do
        kubectl delete pvc --all -n "arq-${id}" --ignore-not-found=true
    done
else
    echo ">> PVCs conservados. Para borrarlos: $0 --con-datos"
    kubectl get pvc -A 2>/dev/null | grep -E "banco-base|arq-" || true
fi
