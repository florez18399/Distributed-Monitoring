#!/usr/bin/env bash
# Importa al almacen containerd de k3s las imagenes que ya existen en Docker,
# SIN reconstruirlas (tarea T-009 de Fase 3 §3.0).
#
# k3s usa su propio containerd, con un almacen separado del de Docker: una
# imagen visible en `docker images` no existe para el kubelet. Por eso los
# manifiestos usan imagePullPolicy: IfNotPresent y estas imagenes deben
# importarse explicitamente una sola vez.
#
# Requiere root: /run/k3s/containerd/containerd.sock es rw solo para root.
#   sudo k8s/scripts/importar-imagenes.sh                     # todas las del catalogo,
#                                                             # omitiendo las ya presentes
#   sudo k8s/scripts/importar-imagenes.sh generic-app:2.0     # solo esas, FORZANDO
#
# La segunda forma existe porque las imagenes propias del banco se reconstruyen
# conservando la etiqueta (`generic-app:2.0`): sin forzar, la comprobacion de
# "ya presente" dejaria en containerd la version vieja y el cambio de codigo no
# llegaria nunca al cluster. Tras reimportar hace falta reiniciar los pods:
#   kubectl rollout restart deployment -n arq-a

set -uo pipefail

if [ "$(id -u)" -ne 0 ]; then
    echo "Este script necesita root (acceso al socket de containerd de k3s)." >&2
    echo "Ejecuta:  sudo $0" >&2
    exit 1
fi

# ACTUALIZADO 2026-08-26 (T-CD8). Se van cuatro imagenes con la capa de datos
# antigua, y con ellas 12,6 GB de disco:
#   apache/hive:4.1.0      4,01 GB
#   spark-processor:2.0    3,67 GB  (habia ademas 3 copias zoneN-spark-*: 11 GB mas)
#   trinodb/trino:448      2,44 GB
#   hadoop-base:3.2.1      1,81 GB
#   postgres:14            628 MB
# Entra una: clickhouse/clickhouse-server:25.8 (1,05 GB).
#
# NOTA (2026-08-26): este paso ya no es estrictamente necesario. Se comprobo
# que el host Y los pods tienen salida a internet, asi que k3s puede descargar
# las imagenes por su cuenta. Se conserva porque importar desde el almacen
# local es reproducible y no depende de la red durante un experimento.
IMAGENES=(
    "clickhouse/clickhouse-server:25.8"
    "grafana/grafana-oss:13.0.2"
    "redis:7.4.11-alpine"
    "nginx:1.31.4-alpine"
    "apache/kafka:4.3.1"
    "mock-traffic-generator:2.1"
    "generic-app:2.2"
    "envoyproxy/envoy:v1.35.3"
    "fluent/fluent-bit:2.2"
)

# Con argumentos: solo esas imagenes, y sin omitir las presentes.
forzar=0
if [ "$#" -gt 0 ]; then
    IMAGENES=("$@")
    forzar=1
fi

ok=0; fallo=0; ya=0
existentes="$(k3s ctr images ls -q 2>/dev/null)"

for img in "${IMAGENES[@]}"; do
    if [ "$forzar" -eq 0 ] && { grep -qx "docker.io/library/${img}" <<<"$existentes" 2>/dev/null \
       || grep -qx "docker.io/${img}" <<<"$existentes" 2>/dev/null; }; then
        echo "== $img : ya presente, se omite"
        ya=$((ya+1)); continue
    fi
    printf '== %-38s ' "$img"
    if docker save "$img" | k3s ctr images import --digests=false - >/dev/null 2>&1; then
        echo "importada"; ok=$((ok+1))
    else
        echo "FALLO"; fallo=$((fallo+1))
    fi
done

echo
echo "importadas=$ok  ya_presentes=$ya  fallidas=$fallo"
echo "total en containerd de k3s: $(k3s ctr images ls -q 2>/dev/null | wc -l)"
[ "$fallo" -eq 0 ]
