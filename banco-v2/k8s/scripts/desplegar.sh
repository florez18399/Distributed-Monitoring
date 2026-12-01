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

# `kubectl` de k3s cae por defecto en /etc/rancher/k3s/k3s.yaml; helm NO, y sin
# KUBECONFIG apunta a localhost:8080 y falla con "Kubernetes cluster
# unreachable" DESPUES de haber aplicado ya el piso global — un despliegue a
# medias. Se fija aqui para que las dos herramientas hablen del mismo cluster.
if [ -z "${KUBECONFIG:-}" ] && [ -r /etc/rancher/k3s/k3s.yaml ]; then
    export KUBECONFIG=/etc/rancher/k3s/k3s.yaml
fi

solo_base=0
if [ "${1:-}" = "--solo-base" ]; then
    solo_base=1
    shift
fi
arqs=("$@")
# Por defecto, TODAS las arquitecturas declaradas. Antes el defecto era `(a)`, y
# eso convertia un `desplegar.sh` sin argumentos en un despliegue A MEDIAS: arq-a
# pasaba al chart nuevo y arq-b se quedaba en el viejo, sin un solo mensaje que
# lo dijera. Dos arquitecturas en revisiones distintas del mismo chart son dos
# instrumentos distintos midiendo el mismo experimento — la misma clase de
# inhomogeneidad silenciosa que E-17, y en la variable independiente de la tesis.
# Para desplegar una sola hay que NOMBRARLA: `desplegar.sh a`.
if [ ${#arqs[@]} -eq 0 ]; then
    for m in k8s/arquitecturas/arq-*.json; do
        [ -e "$m" ] || continue
        id="${m##*/arq-}"; arqs+=("${id%.json}")
    done
    echo ">> Sin argumentos: se despliegan todas las arquitecturas declaradas (${arqs[*]})"
fi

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
# Los namespaces primero: el ConfigMap de manifiestos vive en banco-base y hay
# que crearlo ANTES del resto del piso, porque el generador de trafico lo monta.
kubectl apply -f k8s/base/00-namespaces.yaml

# E-6 (2026-09-09). Los manifiestos llegaban al generador por un `hostPath` con
# la ruta ABSOLUTA de este repositorio escrita en el YAML. Consecuencias: el
# repositorio no se podia mover (mordio al reestructurar en banco-v1/banco-v2:
# el pod vivo sobrevivio solo porque `mv` conserva el inodo, y el siguiente
# reinicio habria fallado con un volumen inexistente) y el banco no se podia
# desplegar en otra maquina sin editar el manifiesto a mano.
#
# El ConfigMap se genera aqui, desde los mismos ficheros que ya lee
# manifiesto-a-values.py: una sola fuente, y el cluster deja de saber donde
# esta el repositorio. Se regenera en cada despliegue, como values-<id>.yaml.
echo "   manifiestos -> ConfigMap arquitecturas-manifiestos"
kubectl create configmap arquitecturas-manifiestos \
    --namespace banco-base \
    $(for f in k8s/arquitecturas/*.json; do printf -- "--from-file=%s " "$f"; done) \
    --dry-run=client -o yaml | kubectl apply -f -

# Fase 6. Mismo patron que los manifiestos: el ConfigMap se genera desde los
# ficheros del repositorio, y los ficheros los escribe el generador. Editar el
# JSON a mano en Grafana no sirve de nada — el proveedor va en solo lectura.
if compgen -G "k8s/paneles/*.json" > /dev/null; then
    echo "   paneles -> ConfigMap grafana-paneles"
    ./tools/paneles/generar-paneles.py > /dev/null
    kubectl create configmap grafana-paneles \
        --namespace banco-base \
        $(for f in k8s/paneles/*.json; do printf -- "--from-file=%s " "$f"; done) \
        --dry-run=client -o yaml | kubectl apply -f -
fi

kubectl apply -f k8s/base/

if [ "$solo_base" = "0" ]; then
    for id in "${arqs[@]}"; do
        echo
        echo ">> Arquitectura ${id} (namespace arq-${id})"
        ./k8s/scripts/manifiesto-a-values.py "k8s/arquitecturas/arq-${id}.json" --id "$id" \
            > "k8s/charts/arquitectura/values-${id}.yaml"
        # consumer-test: lo decide values.yaml (hoy false en las cuatro), no
        # este script. El `$primera` de antes era por INVOCACION, no global:
        # desplegar una arquitectura sola la volvia "la primera" y le encendia
        # el consumer-test, dejando las zonas en condiciones distintas sin que
        # nadie lo notara. Para encenderlo, values.yaml y en las cuatro.
        # E-56 (2026-11-10): el --timeout era 10m y `arq-d` no cabe. El chart
        # despliega los deployments EN SERIE y arq-d tiene 9 nodos mas infra;
        # con el host trabajando, la revision 5 acabo en `failed: context
        # deadline exceeded` HABIENDO APLICADO todo. Una release en `failed` no
        # es inocua: el siguiente upgrade parte de ahi y `helm list` miente.
        helm upgrade --install "arq-${id}" k8s/charts/arquitectura \
            -f "k8s/charts/arquitectura/values-${id}.yaml" \
            --namespace "arq-${id}" --create-namespace --wait --timeout 20m
    done
fi

echo
echo ">> Estado"
kubectl get pods -n banco-base
for id in "${arqs[@]}"; do kubectl get pods -n "arq-${id}"; done
