#!/usr/bin/env bash
# PLAN B. Desde el 2026-09-11 Grafana tiene URL fija por Ingress:
#
#     http://localhost/grafana/            (o http://192.168.40.100/grafana/)
#
# Este script sigue aqui porque un tunel no depende de Traefik ni del Ingress:
# si el Ingress esta mal, si Traefik no arranca, o si hace falta llegar a
# Grafana desde una maquina sin ruta a la red del nodo, esta es la via que no
# puede fallar por configuracion.
#
#   k8s/scripts/abrir-grafana.sh [puerto]     # por defecto 13000
#
# Ctrl-C para cerrarlo. Mientras corra, el panel esta en
#   http://localhost:<puerto>/grafana/        admin / admin
#
# POR QUE UN TUNEL LLEGA DONDE LA RED NO. `kubectl port-forward` no crea una
# ruta: abre un socket local y reenvia los bytes por la conexion ya autenticada
# con el apiserver, que los entrega al pod. Escucha en 127.0.0.1, vive mientras
# viva el proceso y va autenticado como tu.
#
# EL SUB-PATH `/grafana/` NO ES OPCIONAL, tampoco por aqui. Grafana corre con
# GF_SERVER_SERVE_FROM_SUB_PATH=true, asi que responde como si viviera en
# `/grafana/` aunque hables directamente con su puerto 3000. Entrar por la raiz
# del tunel devuelve una redireccion ABSOLUTA a GF_SERVER_ROOT_URL —hoy
# `http://localhost/grafana/`, es decir el Ingress— y no al tunel. Por eso este
# script imprime la URL completa y no solo el puerto.
set -euo pipefail
PUERTO="${1:-13000}"

if [ -z "${KUBECONFIG:-}" ] && [ -r /etc/rancher/k3s/k3s.yaml ]; then
    export KUBECONFIG=/etc/rancher/k3s/k3s.yaml
fi

if ss -ltn 2>/dev/null | grep -q ":${PUERTO} "; then
    echo "El puerto ${PUERTO} ya esta ocupado. Prueba:  $0 $((PUERTO + 1))" >&2
    exit 1
fi

cat <<TXT

  Panel:    http://localhost:${PUERTO}/grafana/
  Directo:  http://localhost:${PUERTO}/grafana/d/banco-6-1-vista-general
  Acceso:   admin / admin

  Ctrl-C para cerrar el tunel.

TXT
exec kubectl port-forward -n banco-base svc/monitoring-grafana "${PUERTO}:3000"
