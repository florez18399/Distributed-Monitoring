# Qué garantiza el banco hoy vs. qué no garantiza — "banco v1"

**Fecha de auditoría:** 2026-08-21 · **Método:** ejecución end-to-end real (no solo lectura de código) — infraestructura base + 3 zonas (61 contenedores) + generador de tráfico (`personas,temporal`) + 1 perfil `AnomalyEngine` (`cascade_failure`) + `recover.sh` sobre un `docker kill namenode` simulado, en un host de 8 vCPU / 15GB RAM.
**Propósito:** este es el entregable que justifica ante un comité/asesor por qué las fases 2-4 son necesarias, y deja evidencia empírica (no solo teórica) de los límites del instrumento.

## 1. Qué SÍ garantiza (verificado, no solo leído)

1. **El pipeline completo funciona de punta a punta** sin intervención manual más allá de los pasos ya documentados: tráfico → Envoy → Fluent Bit → Kafka → Spark → HDFS + Redis → Trino/Grafana, confirmado con datos reales en las 3 zonas simultáneamente.
2. **Auto-sanación de Spark ante fallos transitorios de HDFS funciona como está documentada en `lastsession.md`**: un fallo real de commit (`Failed to rename ... replication=3`) ocurrió orgánicamente en las 3 zonas durante esta sesión, y el bucle `while True` de `stream-writer.py` lo detectó y reinició el stream en 15s sin intervención, sin tumbar el contenedor.
3. **`recover.sh` es válido contra el código actual**: las 8 fases descritas en el `README.md` del proyecto se ejecutaron sin modificación tras un `docker kill namenode`, y el sistema quedó operativo (3/3 DataNodes, Trino respondiendo, nginx recargado) en ~1 minuto.
4. **El aislamiento por zona funciona**: 3 zonas con manifiestos y escenarios distintos corrieron simultáneamente sin colisión de puertos/redes, cada una con su propio Kafka/DataNode/Spark.
5. **El esquema de trazas (`sql/create-tables.sql`) coincide con lo producido realmente por Spark** — 21 columnas confirmadas por consulta directa, incluyendo los 3 campos derivados (`consumer_type`, `source_zone`, `source_service`).
6. **`Arch_Diagram.md` está razonablemente al día** (nombres `catalog-api`/`orders-api`/etc. coinciden con el código actual) — a diferencia de `lastsession.md`, que describe una topología obsoleta de 2 apps por zona (`app1`/`app2`) y solo 2 zonas.
7. **Envoy v1.35.3 está desplegado y soporta nativamente `envoy.filters.http.fault`** (delay/abort) — no explotado hoy, pero confirmado disponible como mecanismo directo para Fase 4, sin necesitar un sidecar adicional.

## 2. Qué NO garantiza (hallazgos nuevos de esta auditoría, no solo lo ya diagnosticado en `historico/README-plan-v0.11-diagnostico-y-rondas-de-decision.md §1` del plan)

### 2.1 — Duplicación de datos en HDFS/Trino tras un reinicio del stream (hallazgo crítico, nuevo)

Verificado cuantitativamente: tras el único evento de reintento de commit HDFS observado por zona, **el mismo micro-batch se reprocesó y se re-escribió con `.mode("append")`**, sin deduplicación:

| Zona | Filas totales | `id_transaccion` distintos | Duplicación |
|---|---|---|---|
| zone1 | 5405 | 3367 | ~38% |
| zone2 | 78 | 47 | ~40% |
| zone3 | 61 | 42 | ~31% |

**Causa raíz observada:** `process_batch_hdfs()` en `stream-writer.py` escribe con `batch_df.coalesce(1).write.mode("append")` dentro de `foreachBatch`, y el bucle de reintento (línea ~239-246) crea una nueva query de `writeStream` reutilizando el mismo `checkpointLocation`. En los logs se ve explícitamente el mismo `batch_id` procesado dos veces (`--- [HDFS] Batch 3 | Rows: 28 ---` repetido en zone2, `Batch 1 | Rows: 11` repetido en zone3), inmediatamente después de `"[*] HDFS stream reiniciado (intento 1)"` — es decir, el checkpoint no está protegiendo contra el reprocesamiento del batch que falló a mitad de commit.

**Impacto directo en Fases 5-7:** cualquier pipeline de generación de series temporales que cuente eventos, calcule tasas o entrene un modelo sobre `trazas_logs_v5` **sin deduplicar por `id_transaccion`** va a sobre-contar sistemáticamente los eventos que coincidan con un batch reintentado — un sesgo silencioso que no se manifiesta como error, solo como series con picos de volumen espurios. Fase 5 debe tratar esto como un requisito de ETL explícito (deduplicar por `id_transaccion` antes de cualquier agregación), no como un "nice to have".

### 2.2 — El README documenta un mecanismo de `MODES`/`ANOMALY_PROFILES` que no funciona tal como está escrito

`tests/mock-client/docker-compose.yml` tiene `MODES=personas,temporal` y `ANOMALY_PROFILES=[]` **hardcodeados como valores literales** en el bloque `environment:`, no como `${MODES}` interpolado. El `README.md` documenta activar el modo `anomaly` así:
```bash
ANOMALY_PROFILES='[...]' MODES=personas,temporal,anomaly docker compose up -d --build
```
Esto **no tiene efecto** — se verificó que con ese comando el log de arranque sigue mostrando `Active modes: personas, temporal` (sin `anomaly`). Se pudo ejercitar `AnomalyEngine` únicamente mediante un `docker-compose.override.yml` temporal (no commiteado). Cualquier operador que siga el README literalmente concluirá, incorrectamente, que el `AnomalyEngine` no existe o está roto.

### 2.3 — No hay propagación de fallos entre servicios, confirmado a nivel de código, no solo de comportamiento

`callDownstream()` en `generic-app/index.js` registra el resultado de cada llamada downstream (incluyendo errores) **dentro del cuerpo de la respuesta** (`downstream_calls: [...]`), pero el `status_response` HTTP que el propio servicio devuelve **nunca depende de si sus llamadas downstream fallaron**. Es decir: no solo falta un mecanismo de "salud del vecino" (ya diagnosticado en el plan) — ni siquiera existe *propagación pasiva* del fallo aguas arriba. Un cliente que solo mira `status_response` nunca puede inferir, desde `catalog-api`, que `payments-api` (aguas abajo) está en `CHAOS`. Esto refuerza con más precisión la brecha que Fase 2 debe cerrar: no es solo "agregar cascada", es que hoy el HTTP status code miente sistemáticamente sobre la salud de la cadena completa.

### 2.4 — Orden de arranque de infraestructura base no es el documentado

Ver inventario §1: `main-api-gateway` falla en frío si `monitoring` (Grafana) no existe todavía, porque su config de nginx resuelve el upstream `monitoring-grafana` de forma estática al boot. El `README.md` del proyecto documenta el orden opuesto. Bajo el orden documentado, el primer arranque de un entorno limpio requiere un reinicio manual de `main-api-gateway` no mencionado en ningún lado.

### 2.5 — Prerrequisitos de datos no documentados (ver inventario §5-6)

`.env` vacío requerido por `deploy-zone.sh` y creación manual de `hive.default.trazas_logs_v5` vía `create-tables.sql` — ninguno de los dos aparece en "Prerrequisitos"/"Como Empezar" del `README.md` del proyecto. Un despliegue desde cero, siguiendo solo esa documentación, se atasca dos veces antes de ver el primer dato en Trino.

### 2.6 — `recover.sh` tiene un bug cosmético (bajo impacto, documentado por transparencia)

El paso de sincronización de particiones de `recover.sh` (línea 216) invoca `trino --execute "CALL system.sync_partition_metadata(...)"` sin `--catalog hive --schema default`, y falla siempre con el mismo error de contexto de catálogo que el propio `create-tables.sql` documenta incorrectamente (ver inventario §6). El mensaje de warning (`"tabla puede no existir aun"`) es engañoso — la tabla sí existe; es un bug de invocación, no de datos. Impacto real bajo: `hive-sync-service` (cron independiente, cada 60s) sí sincroniza correctamente y ya cubre esta necesidad, confirmado por sus propios logs (`"Sincronización finalizada con éxito"`).

### 2.7 — Recurso del host, no solo del contenedor

Con las 3 zonas + tráfico base corriendo (sin ninguna carga de Fase 4/7 todavía), el host de 15GB de RAM llegó a **335MB libres y ~500MB de swap en uso**. El `README.md` recomienda "+8GB de RAM" — en la práctica, el banco de 3 zonas por sí solo consume ~11-12GB, dejando un margen delgado. Esto es información directa para Fase 3 §3.0 (dimensionamiento del clúster `kind`/`k3d`/`minikube` local) y para el riesgo ya identificado en `09-cronograma...§4` sobre escasez de cómputo — el cuello de botella no es solo la GPU de Fase 7, también es la RAM del host para sostener el banco mismo mientras corre.

## 3. Priorización para fases siguientes (no exhaustiva, orientativa)

| Hallazgo | Fase que lo debe absorber | Urgencia |
|---|---|---|
| 2.1 Duplicación HDFS | Fase 5 (ETL debe deduplicar por `id_transaccion`) | Alta — sesga cualquier serie temporal si no se corrige antes de entrenar |
| 2.3 No hay propagación de fallo | Fase 2 (ya es su objetivo central; este hallazgo lo precisa) | N/A — no es un bug, es la brecha que Fase 2 existe para cerrar |
| 2.2, 2.4, 2.5, 2.6 | Corrección de documentación/scripts — no bloquea ninguna fase, pero debe corregirse antes de que un tercero (comité, ejecutor futuro) intente reproducir el banco desde cero | Media |
| 2.7 Presión de RAM del host | Fase 3 §3.0 (dimensionamiento del clúster K8s local) | Media-alta |

---
*Generado durante la ejecución de Fase 1, 2026-08-21. Verificado por ejecución real, no solo por lectura de código.*
