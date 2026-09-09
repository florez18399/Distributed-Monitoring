#!/usr/bin/env bash
# Devuelve el RSS del contenedor en Mi (docker stats, sin streaming).
docker stats --no-stream --format '{{.MemUsage}}' "$1" 2>/dev/null | awk '{print $1}'
