#!/usr/bin/env bash
# Despliega el banco v3: piso global + las arquitecturas indicadas.
#
#   k8s/scripts/desplegar.sh              # piso global + arquitectura a
#   k8s/scripts/desplegar.sh a b          # piso global + arquitecturas a y b
#   k8s/scripts/desplegar.sh --solo-base  # solo el piso global
#
# Cada <id> necesita k8s/arquitecturas/arq-<id>.json (manifiesto declarativo) y
# produce el namespace arq-<id>. El values-<id>.yaml se REGENERA desde el
# manifiesto en cada despliegue: el manifiesto es la fuente, el values un
# artefacto derivado que no se edita a mano.
#
# Idempotente: puede reejecutarse. Simetrico con destruir.sh.
set -euo pipefail
RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$RAIZ"

solo_base=0
if [ "${1:-}" = "--solo-base" ]; then
    solo_base=1
    shift
fi
arqs=("$@")
[ ${#arqs[@]} -eq 0 ] && arqs=(a)

manifiestos=()
for id in "${arqs[@]}"; do
    m="k8s/arquitecturas/arq-${id}.json"
    [ -f "$m" ] || { echo "falta el manifiesto $m" >&2; exit 1; }
    manifiestos+=("$m")
done

echo ">> Comprobando presupuesto antes de desplegar"
if [ "$solo_base" = "1" ]; then
    ./tools/banco-metrics/capacidad.py --perfil arranque | tail -10
else
    ./tools/banco-metrics/capacidad.py --perfil arranque "${manifiestos[@]}" | tail -12
fi
echo

echo ">> Piso global (namespace banco-base)"
kubectl apply -f k8s/base/

if [ "$solo_base" = "0" ]; then
    primera=1
    for id in "${arqs[@]}"; do
        echo
        echo ">> Arquitectura ${id} (namespace arq-${id})"
        ./k8s/scripts/manifiesto-a-values.py "k8s/arquitecturas/arq-${id}.json" --id "$id" \
            > "k8s/charts/arquitectura/values-${id}.yaml"
        # Recorte D (aprobado 2026-08-23): UN solo consumer-test en todo el
        # banco, no uno por arquitectura. Conserva una via de verificacion de
        # trazas independiente del pipeline sin pagarla N veces.
        helm upgrade --install "arq-${id}" k8s/charts/arquitectura \
            -f "k8s/charts/arquitectura/values-${id}.yaml" \
            --set "ingesta.consumerTest.enabled=$([ $primera = 1 ] && echo true || echo false)" \
            --namespace "arq-${id}" --create-namespace --wait --timeout 10m
        primera=0
    done
fi

echo
echo ">> Estado"
kubectl get pods -n banco-base
for id in "${arqs[@]}"; do kubectl get pods -n "arq-${id}"; done
