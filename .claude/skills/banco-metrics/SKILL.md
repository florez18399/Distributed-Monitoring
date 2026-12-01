---
name: banco-metrics
description: Mide CPU, memoria, almacenamiento, PSI (y GPU cuando exista) del host y los correlaciona con el estado real del banco experimental — pods de k3s por arquitectura (arq-*, banco-base, chaos-mesh) con consumo contra su límite, reinicios y OOM recientes, y procesos del host fuera del banco (coinquilinos como llama-server). Úsalo antes, durante y después de cualquier campaña de fallos o despliegue, para saber si lo observado en las trazas viene del fallo inyectado o de la saturación del host. En el banco v1 (Docker) usa `--modo docker`.
---

# banco-metrics — validación de recursos del host vs. estado del banco

Herramienta: `banco-v2/tools/banco-metrics/banco_metrics.py` (Python 3 stdlib, sin dependencias).

> **2026-09-15 (E-30):** `--modo auto` (por defecto) lee k3s con `kubectl` cuando existen namespaces `arq-*`; antes solo leía Docker y daba falsos `CRIT` por los contenedores del v1 parados. `--deep` (HDFS, Redis streams, Kafka por zona) solo aplica al v1.
Documentación de umbrales y fuentes: `tools/banco-metrics/README.md`.

## Cuándo usarla

| Situación | Comando |
|---|---|
| Antes de iniciar un experimento o campaña de fallos | `snapshot --deep` — si sale `[CRIT]`, el experimento arranca contaminado |
| Durante un experimento | `watch` en background, con `--label` igual al nombre del experimento |
| Después, para el reporte | `report <jsonl> --md <salida.md>` |
| Antes de desplegar una zona más, o al planear el clúster K8s | `budget` |
| Al investigar un hueco/anomalía en las trazas | `report` de la ventana + buscar `oom-kill`, `swap-activo`, `contenedor-caido` |

## Comandos

```bash
cd tools/banco-metrics

python3 banco_metrics.py snapshot [--deep] [--json] [--out F] [--label X]
python3 banco_metrics.py watch --duration S --interval S --out F.jsonl [--deep] [--label X]
python3 banco_metrics.py report F.jsonl [--md salida.md] [--json]
python3 banco_metrics.py budget [--json]
```

`watch` de más de ~100 s debe lanzarse en **background** (`run_in_background: true`), no en primer plano.
`snapshot` devuelve código de salida `2` si hay algún `[CRIT]` — útil como gate en scripts.

## Cómo leer la salida (lo que importa de verdad)

1. **`swap-activo` es el veredicto más grave para la validez de los datos.** Significa que hubo paginado *durante* la muestra: cualquier latencia que el banco haya registrado en esa ventana está contaminada por el host y no es atribuible al escenario simulado. La ventana se descarta o el experimento se repite. `swap-ocupado` sin `swap-activo` es mucho menos grave (swap con datos viejos, sin paginado en curso).

2. **`contenedor-mem` mira el límite propio, no el del host.** `docker stats` reporta `MemPerc` contra la RAM total del host, lo que hace que un contenedor con límite de 768 MiB al 99% de *su* límite parezca un inofensivo 5% del host. Este veredicto usa `HostConfig.Memory`. Un contenedor al 95%+ de su límite es el próximo OOM kill, y si es un `spark-processor` se corta la ingesta de toda su zona.

3. **PSI antes que CPU%/RAM%.** `/proc/pressure/*` detecta contención antes de que los porcentajes clásicos se vean mal. `full` es mucho más grave que `some`: `full` significa que *todo* el host estuvo detenido esperando ese recurso.

4. **La capacidad de HDFS es ficticia.** `dfsadmin -report` suma los 3 DataNodes, pero los 3 viven sobre el mismo disco físico del host. La capacidad real es el disco del host dividido entre el factor de replicación (3). Para proyectar cuánto se puede capturar, usar `report` → `crecimiento_almacenamiento`, no el `DFS Remaining` de HDFS.

5. **`budget` → migración a Kubernetes.** Reporta cuántos contenedores no tienen límite declarado. Kubernetes exige `requests`/`limits` por pod; esos valores deben derivarse del consumo *medido* (usar `report` sobre una corrida representativa: `top_mem` da el pico por contenedor), no inventarse.

## Al reportar resultados

- Distingue siempre **presión del host** de **comportamiento del banco**. Si ambos coinciden en el tiempo, dilo explícitamente: es la diferencia entre un hallazgo del experimento y un artefacto de infraestructura.
- Cita cifras concretas (`p95`, pico, `% del límite propio`), no adjetivos.
- Guarda el `.jsonl` de las corridas relevantes: es la evidencia reproducible del reporte.

## Mantenimiento

- Umbrales: diccionario `THRESHOLDS` al inicio de `banco_metrics.py`.
- Clasificación de contenedores: `ROLE_PATTERNS` y `ZONE_RE`. Si cambia el esquema de nombres (p. ej. tras migrar a Kubernetes, donde los nombres llevan sufijo de ReplicaSet), hay que actualizarlos o los agregados por rol/zona quedan vacíos.
- El bloque de GPU ya está implementado y hoy reporta ausencia (`nvidia-smi` no existe en el host). Cuando la GPU se conecte, empieza a reportar sola, sin cambios de código.
