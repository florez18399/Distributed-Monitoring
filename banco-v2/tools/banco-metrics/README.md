# banco-metrics

Instrumentación de recursos del **host** (CPU / memoria / almacenamiento / GPU) correlacionada con el **estado real del banco experimental**.

Sin dependencias: solo Python 3 de la stdlib + los binarios `docker` y acceso a `/proc`. No requiere `psutil`, `prometheus`, ni agentes dentro de los contenedores.

## Por qué existe

El banco mide latencias y errores **simulados** para producir trazas de ground truth. Si el host está saturado, esas mismas latencias y errores aparecen sin que ningún escenario los haya inyectado — y el dataset queda contaminado sin que nada en las trazas lo delate. Esta herramienta responde tres preguntas con evidencia:

1. **¿El host está condicionando lo que mide el banco?** (¿esa latencia es del escenario o del swap?)
2. **¿Cuánto cuesta en recursos una zona?** → cuántas zonas caben, insumo directo para dimensionar el clúster de Kubernetes (Fase 3 §3.0).
3. **¿Cuánto almacenamiento consume el banco por día?** → cuánto tiempo de captura continua es viable (Fase 5 / Fase 7 §3.4).

## Uso

```bash
cd tools/banco-metrics

# Foto instantánea del host + los 62 contenedores, con veredictos
python3 banco_metrics.py snapshot

# Igual, más sondas de HDFS / Kafka / Redis / disco de Docker
python3 banco_metrics.py snapshot --deep

# Presupuesto de recursos: costo por zona, margen restante, límites declarados
python3 banco_metrics.py budget

# Medición durante un experimento (muestrea a JSONL; --deep sondea al inicio y al final)
python3 banco_metrics.py watch --duration 600 --interval 15 --deep \
    --label "campana-cascada-zone1" --out corridas/cascada.jsonl

# Agregar la corrida y exportar Markdown
python3 banco_metrics.py report corridas/cascada.jsonl --md corridas/cascada.md
```

Código de salida de `snapshot`: `0` si nada superó un umbral crítico, `2` si hubo al menos un `[CRIT]` — usable como *gate* en un script de despliegue o antes de iniciar una campaña.

## Herramienta acompañante: `derivar_recursos.py`

Convierte una corrida de `watch` en los `requests`/`limits` de Kubernetes de cada plantilla de pod, para no escribir los manifiestos con cifras estimadas.

```bash
python3 derivar_recursos.py corridas/2026-08-21-linea-base-v1-3zonas.jsonl        # tabla en texto
python3 derivar_recursos.py corridas/2026-08-21-linea-base-v1-3zonas.jsonl --md   # tabla Markdown
```

Política: `requests.memory` = p95 × 1,10 · `limits.memory` = máximo × 1,50 · `requests.cpu` = media en milicores · **`limits.cpu` no se emite** (la cuota CFS frena el contenedor y añade latencia de cola indistinguible de una latencia inyectada). Marca con `<- saturado` las plantillas cuyo máximo toca su propio límite, donde la cifra es un suelo y no la necesidad real.

Resultado aplicado y comentado en `docs/plan-trabajo/artefactos-fase3/dimensionamiento-recursos.md`. Conviene re-ejecutarlo tras una corrida bajo carga de experimento, no solo con tráfico nominal.

## Qué mide y por qué esa métrica

| Fuente | Métrica | Por qué |
|---|---|---|
| `/proc/stat` (delta) | CPU % real, por núcleo | `loadavg` no distingue CPU de espera de E/S; el delta de jiffies sí |
| `/proc/loadavg` | load / nCPU | Cola de ejecución sostenida |
| `/proc/meminfo` | `MemAvailable` | `free` engaña: el page cache es reclamable. `MemAvailable` es lo que realmente queda |
| `/proc/vmstat` (delta) | `pswpin`/`pswpout`/`pgmajfault` | Distingue **swap ocupado** (histórico, inocuo) de **swap activo** (thrashing → contamina toda latencia medida) |
| `/proc/pressure/*` | PSI `some`/`full` avg10/60/300 | Señal temprana: detecta contención *antes* de que CPU% o RAM% se vean mal |
| `statvfs` | Uso de `/` y del root de Docker | Almacenamiento del host |
| `docker stats` | CPU/RAM/red/bloque por contenedor | Atribución del consumo a zona y rol |
| `docker inspect` | `RestartCount`, `OOMKilled`, límites | Correlación causal: un hueco en las trazas ↔ un OOM kill |
| `hdfs dfsadmin -report` | Capacidad, bloques faltantes/corruptos/sub-replicados | Integridad del sink e insumo de proyección de crecimiento |
| `nvidia-smi` | Utilización y VRAM | **Hoy reporta ausencia**; el bloque ya está implementado para cuando la GPU se conecte (Fase 7) |

## Interpretación de los veredictos

Los umbrales viven en el diccionario `THRESHOLDS`, al inicio de `banco_metrics.py`, para recalibrarlos en un solo sitio cuando el banco cambie de tamaño.

| Código | Significado y qué hacer |
|---|---|
| `swap-activo` | **Lo más grave para la tesis.** Hubo paginado durante la muestra: las latencias medidas en esa ventana no son atribuibles al escenario. Descartar la ventana o repetir el experimento |
| `swap-ocupado` | Swap con datos, pero sin paginado activo. Indica que el conjunto de trabajo ya no cupo en RAM en algún momento |
| `contenedor-mem` | Un contenedor está cerca de **su propio** límite (no del host). Es el que muere primero. `docker stats` reporta `MemPerc` contra la RAM del host, lo que oculta esto — aquí se calcula contra `HostConfig.Memory` |
| `oom-kill` / `reinicios` | Correlación causal directa entre un hueco en las trazas y un evento del host |
| `psi-*` | Contención real de CPU/memoria/E-S. `full` ≫ `some` en gravedad: `full` = el host entero detenido |
| `hdfs-replicacion` | Bloques de baja redundancia. En este banco los 3 DataNodes viven sobre **el mismo disco físico**, así que la replicación 3 cuesta 3× en disco sin dar tolerancia real a fallo de disco |

## Convenciones

- **Grupo** de un contenedor: `zoneN` si el nombre empieza por `zoneN-`, si no `infra-base`.
- **Rol**: derivado del sufijo (`-envoy`, `-core`, `-fluentd`, `-broker`, `-spark-processor`, `-datanode`, `-api-gateway`, `-consumer-test`) o del nombre para la infraestructura base. Si cambia el esquema de nombres (p. ej. tras la migración a Kubernetes), actualizar `ROLE_PATTERNS`.
- Las corridas se guardan en `corridas/` (ignorado por git salvo los `.md` de reporte).

## Uso desde Claude Code

Existe el skill `banco-metrics` (`.claude/skills/banco-metrics/SKILL.md`) que documenta cuándo invocar cada subcomando y cómo leer la salida.

## Herramienta acompañante: `capacidad.py`

Modelo de capacidad del banco. Responde **"¿cuántas arquitecturas de qué tamaño caben?"**, que es la pregunta correcta una vez la topología es una variable experimental y no una constante (Fase 3 §3.4).

Descompone el costo en dos términos:

```
COSTO_TOTAL = PISO_INFRA + Σ COSTO_ARQUITECTURA(i)
```

- **`PISO_INFRA`**: lo mínimo requerido aunque no haya ninguna arquitectura desplegada — nodos Kafka, nodos Spark, pipeline de ingesta, HDFS, Hive, Trino, Redis, observabilidad. No depende de la topología.
- **`COSTO_ARQUITECTURA(i)`**: la malla de aplicaciones declarada en un manifiesto. Es lo único que la tesis hace variar.

Los costos unitarios salen de la derivación por medición de `derivar_recursos.py`, no de estimaciones. Los `kind` de nodo aún no medidos (`stateful-service`, `cache`, `queue`) se marcan explícitamente como proyección en la salida.

```bash
./capacidad.py                                        # solo el piso y el presupuesto
./capacidad.py ../../k8s/arquitecturas/arq-*.json     # piso + esas arquitecturas
./capacidad.py --perfil B+D --cabe-cuanto arch/*.json # con un recorte de infra aplicado
```

Además del costo emite, por arquitectura, el **vector de complejidad de Fase 3 §3.1** — `|V|`, `|E|`, fan-in/fan-out máximo, profundidad, ciclicidad, tipos de nodo y arista, proporción stateful — que es el insumo de Fase 7 para tratar la complejidad como variable medible.

**Validación:** sobre los 3 manifiestos del banco v1 reproduce exactamente el total derivado por medición (11 856 Mi de `requests`, 790m de CPU).

**Mantenimiento:** las constantes `PISO`, `NODO`, `OVERHEAD_K3S_MI` y `CHAOS_MESH_MI` deben actualizarse **solo con cifras medidas**. Las dos últimas son hoy supuestos declarados; las sustituyen las tareas T-010 y T-011 de Fase 3.
