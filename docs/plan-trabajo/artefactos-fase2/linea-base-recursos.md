# Línea base de recursos del host — banco v1, 3 zonas, tráfico nominal

**Versión del plan:** 0.8.0 · **Medido:** 2026-08-21 · **Fase:** 2 §2.0
**Herramienta:** `tools/banco-metrics/` · **Corrida cruda:** `tools/banco-metrics/corridas/2026-08-21-linea-base-v1-3zonas.jsonl` (19 muestras, 7 min) · **Reporte generado:** `.../2026-08-21-linea-base-v1-3zonas.md`

Este documento es la **referencia de comparación** para toda medición posterior de las Fases 2-7. Cuando un experimento futuro muestre cifras peores que estas, la diferencia es atribuible al experimento; cuando muestre estas mismas cifras, es el estado de reposo del instrumento.

## 1. Condiciones de la medición

| Parámetro | Valor |
|---|---|
| Host | 8 vCPU, 15.1 GiB RAM, swap 4.0 GiB, disco 97.9 GiB (`/` y root de Docker en el mismo volumen) |
| GPU | **Ausente** — `nvidia-smi` no existe en el host; la RTX 3060 aún no está conectada |
| Banco | banco v1 (Docker Compose), 62 contenedores: 11 de infraestructura base + 17 × 3 zonas |
| Carga | `mock-traffic-generator` con `MODES=personas,temporal` (nominal, sin perfiles de `AnomalyEngine`) |
| Ventana | 2026-08-21 05:54:45 → 06:01:41 (~7 min), muestreo cada 20 s |

## 2. Host — resumen estadístico

| Métrica | min | p50 | p95 | max |
|---|---|---|---|---|
| CPU del host (%) | 2.83 | 4.10 | 11.39 | 12.54 |
| RAM disponible (%) | 17.98 | 19.29 | 20.40 | 20.58 |
| Swap usado (%) | 46.75 | 46.80 | 49.44 | 49.72 |
| Load average / vCPU | 0.04 | 0.05 | 0.09 | 0.10 |
| PSI CPU `some` avg10 | 0.06 | 0.15 | 0.42 | 0.83 |
| PSI memoria `some` avg10 | 0.00 | 0.00 | 0.17 | 1.26 |
| PSI E/S `some` avg10 | 0.00 | 0.00 | 0.37 | 3.26 |
| Contenedores corriendo | 62 | 62 | 62 | 62 |

**Lectura:** la CPU **no** es el cuello de botella (p50 del 4%, load de 0.05 por vCPU — el host está prácticamente ocioso en cómputo). El recurso escaso es la **memoria**: RAM disponible estable en ~19% y swap ocupado en ~47%, con presión de E/S puntual (PSI E/S llega a 3.26) coincidente con los ciclos de escritura de Spark a HDFS.

## 3. Distribución del consumo

### Por grupo

| Grupo | Contenedores | CPU % (suma) | RAM |
|---|---|---|---|
| infra-base | 11 | 6.9 | 3.5 GiB |
| zone1 | 17 | 8.5 | 1.9 GiB |
| zone2 | 17 | 3.8 | 2.0 GiB |
| zone3 | 17 | 4.3 | 2.0 GiB |
| **TOTAL** | **62** | **23.5** | **9.3 GiB** |

### Por rol (RAM descendente)

| Rol | n | CPU % | RAM |
|---|---|---|---|
| trino | 3 | 2.7 | 2.4 GiB |
| spark-streaming | 3 | 5.0 | 2.2 GiB |
| kafka-broker | 3 | 3.0 | 1.7 GiB |
| hdfs-datanode | 3 | 1.2 | 906.6 MiB |
| hive | 3 | 0.5 | 477.8 MiB |
| hdfs-namenode | 1 | 0.5 | 449.7 MiB |
| app-core | 12 | 1.1 | 411.9 MiB |
| kafka-consumer | 3 | 0.5 | 304.5 MiB |
| envoy-sidecar | 12 | 4.1 | 227.2 MiB |
| observabilidad | 1 | 0.5 | 133.1 MiB |
| fluent-bit | 12 | 1.4 | 50.0 MiB |
| generador-tráfico | 1 | 0.4 | 25.5 MiB |
| nginx-gateway | 4 | 0.4 | 13.5 MiB |
| redis | 1 | 2.2 | 6.1 MiB |

**Lectura:** el peso del banco está en la capa de datos (Trino + Spark + Kafka + HDFS ≈ **7.2 GiB de 9.3 GiB, el 77%**), no en la capa que la tesis está estudiando. Las 12 aplicaciones y sus 12 sidecars Envoy juntos consumen 639 MiB — el 6.9%. Consecuencia práctica: **añadir servicios a una topología es barato; añadir zonas es caro**, porque cada zona replica toda la capa de datos (broker + spark + datanode ≈ 1.5 GiB de los 1.9 GiB de una zona).

Esto es un insumo de diseño para Fase 3: si las 3 arquitecturas piloto necesitan correr simultáneamente, conviene evaluar si pueden **compartir** la capa de datos en vez de replicarla por arquitectura como hace hoy el esquema por zona.

## 4. Contenedores cerca de su propio límite (pico durante la ventana)

| Contenedor | % de su límite | Límite |
|---|---|---|
| `zone2-spark-processor` | **99.9%** | 768 MiB |
| `zone1-spark-processor` | **99.9%** | 768 MiB |
| `zone3-spark-processor` | **99.9%** | 768 MiB |
| `zone3-broker` | 76.9% | 768 MiB |
| `zone2-broker` | 76.6% | 768 MiB |
| `zone1-broker` | 75.7% | 768 MiB |
| `trino` | 73.5% | 1.25 GiB |
| `trino-worker-1` | 50.6% | 1.5 GiB |
| `trino-worker-2` | 50.3% | 1.5 GiB |
| `zone1-consumer-test` | 40.8% | 256 MiB |

Esta tabla no es visible con `docker stats`: su columna `MemPerc` se calcula contra la RAM del host, así que un `spark-processor` al 99.9% de su límite aparece como un 4.9% inofensivo.

## 5. Almacenamiento

| Métrica | Valor |
|---|---|
| Disco del host | 36.8 GiB usados de 97.9 GiB (37.6%), 56.1 GiB libres |
| Docker | imágenes 14.5 GiB · volúmenes 3.4 GiB · caché de build 6.8 GiB (1.5 GiB recuperables) |
| HDFS `/data/trazas_v5` | 961.6 KiB lógicos (2.8 MiB con replicación 3) |
| HDFS `/checkpoints` | 239.1 KiB lógicos (717.2 KiB con replicación) |
| **Crecimiento medido** | **308.4 MiB/día lógicos** (~925 MiB/día en disco con replicación 3) |
| Proyección | ~186 días hasta llenar el disco al ritmo actual |
| Bloques de baja redundancia | 253 pendientes de recuperar |

**La capacidad que reporta `hdfs dfsadmin -report` (293.6 GB) es ficticia.** Suma los 3 DataNodes, pero los 3 viven sobre el mismo disco físico de 97.9 GiB. El techo real de captura es el disco libre dividido entre el factor de replicación, y la replicación 3 **no aporta tolerancia a fallo de disco** aquí: un único disco es un único punto de fallo. Cuesta 3× en espacio a cambio de tolerancia a la caída de un *contenedor* DataNode, no de un disco.

## 6. Volumen de captura (insumo para Fase 7 §3.4)

Medido en Trino sobre `trazas_logs_v5` en una ventana de 73.7 min con las 3 zonas activas:

| Métrica | Valor |
|---|---|
| Filas totales | 14 028 |
| Filas únicas por `id_transaccion` | 8 635 |
| Tasa bruta | ~3.2 filas/s → **~274 000 filas/día** |
| Tasa deduplicada | ~2.0 filas/s → **~169 000 filas/día** |
| Duplicación | **38.4%** — consistente con el 30-40% medido en Fase 1 §2.1 |

Estas son las cifras que el plan gateaba en `08-fase7...§3.4` ("los 3 niveles de horizonte de entrenamiento se definen cuando Fase 1 entregue el volumen real de captura"). Con ~169 k filas útiles/día por 3 zonas y 12 servicios, un horizonte de entrenamiento se expresa mejor en días de captura que en número de filas — pero la definición numérica concreta corresponde a Fase 5/7, no a este documento, y debe hacerse **sobre el volumen deduplicado**, no el bruto.

## 7. Presupuesto y margen

| Concepto | Valor medido |
|---|---|
| Costo de la infraestructura base | 11 contenedores, ~3.5 GiB RAM, ~5% CPU |
| Costo medio de **una** zona | 17 contenedores, ~1.9 GiB RAM, ~4.1% CPU |
| RAM disponible | ~2.7 GiB (18%) |
| Zonas adicionales que caben | **1** |
| CPU total consumida | 17-24% de 800% disponibles |
| Contenedores con límite de memoria declarado | **12 de 62** (suma 9.5 GiB) |
| Contenedores **sin** límite declarado | **50** |

## 8. Hallazgos

### 8.1 Los 3 `spark-processor` corren al ~99.9% de su límite de forma sostenida *(el más accionable)*

No es un pico: es su estado permanente durante los 7 minutos, en las 3 zonas. Son los siguientes candidatos a OOM kill y, si uno muere, se corta la ingesta completa de su zona.

**Hipótesis que esto abre, y que conecta con el hallazgo crítico de Fase 1.** `reporte-garantias-banco-v1.md §2.1` documentó que la duplicación de ~38% de filas se produce cuando el bucle de auto-reparación de `stream-writer.py` reinicia el stream de HDFS tras un fallo transitorio de commit, reprocesando el mismo micro-batch. Lo que no se sabía era **por qué fallaba el commit**. Un ejecutor de Spark operando de forma permanente al 99.9% de su límite de memoria es una causa plausible y verificable de esos fallos transitorios.

Si la hipótesis se confirma, **la duplicación no es un bug de lógica de Spark sino un síntoma de infraestructura mal dimensionada**, y "arreglarla" añadiendo deduplicación en el ETL de Fase 5 trataría el síntoma dejando la causa. Prueba propuesta: subir el límite del `spark-processor` y observar si desaparecen los reinicios del stream (`[*] HDFS stream reiniciado`) y con ellos la duplicación. Queda pospuesta hasta después de la migración a Kubernetes, por decisión del usuario — pero es un argumento adicional a favor de no corregir la duplicación a ciegas antes de migrar.

### 8.2 Hay paginado activo incluso con tráfico nominal

En **9 de las 19 muestras** hubo `pswpin > 0` (3-38 páginas por ventana de 0.4 s, ~12-95 páginas/s ≈ 48-380 KiB/s), sin ningún `pswpout`. Interpretación: no es thrashing — es swap-in de páginas expulsadas previamente, que el conjunto de trabajo vuelve a tocar. Magnitud baja, pero el hecho relevante es que **ocurre en reposo**: el host ya genera fallos de página mayores durante la operación normal del banco, antes de que Fase 2 añada un solo mecanismo.

Esto calibró el umbral de la herramienta: `swap-activo` a esta magnitud es `[WARN]`, y solo por encima de 500 páginas/s se eleva a `[CRIT] swap-thrashing` (ventana no utilizable). Sin esa distinción, toda ventana de todo experimento se marcaría como contaminada y el veredicto no discriminaría nada.

### 8.3 50 de 62 contenedores no declaran límite de memoria

Solo lo hacen Trino (×3), los brokers (×3), los `spark-processor` (×3) y los `consumer-test` (×3). Kubernetes exige `requests`/`limits` por pod, y ponerlos a ojo produce o pods desalojados o un clúster que no cabe. Los 50 valores faltantes deben derivarse del consumo **medido** — `banco-metrics report` sobre una corrida bajo carga representativa da el pico por contenedor. Es tarea de entrada de H2a (Fase 3 §3.0), no un ajuste posterior.

### 8.4 El cuello de botella es RAM, no CPU

Con el host al 4% de CPU y load de 0.05 por vCPU, hay margen de cómputo de sobra; lo que no hay es memoria. Esto reordena una prioridad implícita del plan: `09-cronograma...§4` señalaba la GPU como "el recurso más escaso de todo el plan". Para las Fases 2-3 **el recurso escaso inmediato es la RAM del host**, y el clúster de Kubernetes va a sumar su propio overhead (control plane, kubelet, CNI, Chaos Mesh) sobre ese margen ya inexistente. Planificar H2a asumiendo que el banco v1 se apaga mientras se prueba el v2.

### 8.5 La GPU no está conectada

`nvidia-smi` no existe en el host. Todas las estimaciones de tiempo de entrenamiento y de VRAM de `08-fase7...` son supuestos declarados, no hechos verificados. El bloque de medición de GPU ya está implementado en la herramienta y reportará automáticamente en cuanto el driver esté presente.

## 9. Regla de validez derivada de esta línea base

Toda medición de experimento de las Fases 2-7 debe ir acompañada de su corrida de `banco-metrics watch`. Una ventana con veredicto `swap-thrashing`, `oom-kill` o `contenedor-caido` **se descarta o se repite**: las latencias y errores registrados en ella no son atribuibles al escenario simulado. Los veredictos `swap-activo` (leve) y `contenedor-mem` se registran junto al resultado como condición de contorno, sin invalidarlo.

Esta regla debe incorporarse al protocolo experimental de Fase 7 (`08-fase7...§2`) cuando se redacte.

---
*Medido 2026-08-21 con `tools/banco-metrics` · Versión del plan: 0.8.0*
