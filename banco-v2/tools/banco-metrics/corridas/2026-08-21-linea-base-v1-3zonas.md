# Reporte de recursos — linea-base-fase2-banco-v1-3zonas-trafico-nominal

**Muestras:** 19 · **Ventana:** 2026-08-21T05:54:45+00:00 → 2026-08-21T06:01:41+00:00

## Host

| Métrica | min | p50 | p95 | max |
|---|---|---|---|---|
| `cpu_pct` | 2.83 | 4.1 | 11.39 | 12.54 |
| `ram_disponible_pct` | 17.98 | 19.29 | 20.4 | 20.58 |
| `swap_usado_pct` | 46.75 | 46.8 | 49.44 | 49.72 |
| `load_por_cpu` | 0.04 | 0.05 | 0.09 | 0.1 |
| `psi_cpu_some_avg10` | 0.06 | 0.15 | 0.42 | 0.83 |
| `psi_mem_some_avg10` | 0.0 | 0.0 | 0.17 | 1.26 |
| `psi_io_some_avg10` | 0.0 | 0.0 | 0.37 | 3.26 |
| `contenedores_corriendo` | 62.0 | 62.0 | 62.0 | 62.0 |

## Top consumidores

| Contenedor | Rol | CPU medio | CPU pico |
|---|---|---|---|
| `zone2-spark-processor` | spark-streaming | 5.21% | 28.8% |
| `trino` | trino | 3.27% | 27.58% |
| `zone1-spark-processor` | spark-streaming | 2.89% | 18.36% |
| `zone3-spark-processor` | spark-streaming | 2.32% | 21.07% |
| `trino-worker-1` | trino | 1.53% | 4.28% |
| `trino-worker-2` | trino | 1.36% | 4.06% |
| `zone2-broker` | kafka-broker | 1.16% | 2.0% |
| `zone3-broker` | kafka-broker | 1.09% | 1.59% |
| `zone1-broker` | kafka-broker | 1.05% | 1.37% |
| `global-redis` | redis | 0.67% | 2.19% |

| Contenedor | Rol | RAM pico |
|---|---|---|
| `trino` | trino | 940.9MiB |
| `trino-worker-1` | trino | 777.6MiB |
| `trino-worker-2` | trino | 772.4MiB |
| `zone2-spark-processor` | spark-streaming | 767.5MiB |
| `zone1-spark-processor` | spark-streaming | 767.3MiB |
| `zone3-spark-processor` | spark-streaming | 766.9MiB |
| `zone3-broker` | kafka-broker | 590.5MiB |
| `zone2-broker` | kafka-broker | 588.6MiB |
| `zone1-broker` | kafka-broker | 581.2MiB |
| `namenode` | hdfs-namenode | 450.2MiB |

### Contenedores cerca de su propio límite

| Contenedor | % de su límite (pico) |
|---|---|
| `zone2-spark-processor` | 99.93% |
| `zone1-spark-processor` | 99.91% |
| `zone3-spark-processor` | 99.86% |
| `zone3-broker` | 76.89% |
| `zone2-broker` | 76.64% |
| `zone1-broker` | 75.68% |
| `trino` | 73.51% |
| `trino-worker-1` | 50.62% |
| `trino-worker-2` | 50.29% |
| `zone1-consumer-test` | 40.78% |

## Eventos críticos

- **`swap-ocupado`** ×19 (2026-08-21T05:54:45+00:00 → 2026-08-21T06:01:41+00:00): Swap al 47.31%: el conjunto de trabajo del banco no cabe en RAM
- **`contenedor-mem`** ×24 (2026-08-21T05:54:45+00:00 → 2026-08-21T06:01:41+00:00): zone3-spark-processor al 99.38% de SU limite (768.0MiB): candidato a OOM kill; si muere, se corta la ingesta de su zona

## Avisos

- **`mem-host`** ×14 (2026-08-21T05:54:45+00:00 → 2026-08-21T06:01:41+00:00): RAM disponible 17.98%: sin margen para una zona mas ni para picos del generador de trafico
- **`swap-activo`** ×9 (2026-08-21T05:54:45+00:00 → 2026-08-21T06:01:41+00:00): Paginado activo leve: 9 paginas en 0.4s (22/s, ~90.0KiB/s). No es thrashing, pero confirma que el conjunto de trabajo excede la RAM y hay fallos de pagina mayores durante la operacion normal
- **`hdfs-replicacion`** ×2 (2026-08-21T05:54:45+00:00 → 2026-08-21T06:01:41+00:00): HDFS: 253 bloques de baja redundancia pendientes de recuperar (replicacion 3 sobre un unico disco fisico)
- **`contenedor-mem`** ×24 (2026-08-21T05:56:43+00:00 → 2026-08-21T06:01:41+00:00): zone2-spark-processor al 85.56% de su limite (768.0MiB)

## Almacenamiento

- HDFS creció 1.5MiB en 416s → **308.4MiB/día**
- Días hasta llenar el disco a ese ritmo: **186.1**

---
*Generado por `tools/banco-metrics` desde `corridas/2026-08-21-linea-base-v1-3zonas.jsonl`*