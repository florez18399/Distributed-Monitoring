#!/bin/bash
# Entrypoint: inicia cron en foreground y muestra logs
echo "=== HDFS Compactor Cron Service ==="
echo "Compaction scheduled every 3 hours (last 3h, excluding current)"
echo "Logs: /var/log/compactor.log"
echo "==================================="

# Crear log file
touch /var/log/compactor.log

# --- Apagado ordenado ---
# Este script es PID 1: sin trap explícito, SIGTERM se descarta (el kernel no
# aplica la acción por defecto a PID 1) y el contenedor muere por SIGKILL.
al_terminar() {
    echo "SIGTERM recibido: deteniendo cron y saliendo."
    pkill cron 2>/dev/null
    [ -n "$TAIL_PID" ] && kill "$TAIL_PID" 2>/dev/null
    exit 0
}
trap al_terminar TERM INT

# Iniciar cron en background
cron

# Seguir los logs en foreground para que Docker no mate el container.
# `wait` (a diferencia de un `tail -f` en primer plano) es interrumpible por el trap.
tail -f /var/log/compactor.log &
TAIL_PID=$!
wait "$TAIL_PID"
