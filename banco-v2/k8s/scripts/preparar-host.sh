#!/usr/bin/env bash
# Ajustes del HOST que k3s necesita y que no vienen por defecto. Requiere root.
#
#   sudo k8s/scripts/preparar-host.sh
#
# Idempotente: reejecutarlo no cambia nada si ya esta puesto.
#
# E-7 — fs.inotify.max_user_instances = 128 (valor por defecto del kernel).
# Cada Fluent Bit abre instancias de inotify para seguir el access.log de su
# Envoy. Durante un rollout coexisten el pod viejo y el nuevo, asi que el
# consumo se DUPLICA justo en el peor momento, y Fluent Bit entra en bucle de
# reinicio con "Too many open files". Con 2 arquitecturas molesta —los sidecars
# acumulan 1-3 reinicios—; con 4 es bloqueante.
#
# Por que importa mas aqui que en un cluster normal: un sidecar que se reinicia
# a media captura produce un HUECO en las trazas, y ese hueco es indistinguible
# de una caida del servicio. Seria el orquestador inyectando en el corpus un
# fallo que nadie declaro — la misma clase de contaminacion que llevo a sacar
# las sondas del motor de comportamiento.
set -euo pipefail

if [ "$(id -u)" -ne 0 ]; then
    echo "Necesita root (escribe en /etc/sysctl.d y aplica sysctl)." >&2
    echo "Ejecuta:  sudo $0" >&2
    exit 1
fi

DESTINO=/etc/sysctl.d/99-banco-k3s.conf
cat > "$DESTINO" <<'SYSCTL'
# Banco experimental Distributed-Monitoring — ver k8s/scripts/preparar-host.sh
# Un Fluent Bit por pod de la malla, y el doble durante cada rollout.
fs.inotify.max_user_instances = 1024
fs.inotify.max_user_watches   = 524288
SYSCTL

sysctl -p "$DESTINO"

echo
echo "Valores efectivos:"
for c in max_user_instances max_user_watches; do
    printf "  fs.inotify.%-20s %s\n" "$c" "$(cat /proc/sys/fs/inotify/$c)"
done
echo
echo "Persistente: $DESTINO se aplica en cada arranque."
