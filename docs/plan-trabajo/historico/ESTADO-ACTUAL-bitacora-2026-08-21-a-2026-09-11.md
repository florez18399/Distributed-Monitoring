> **HISTÓRICO — NO USAR COMO ESTADO ACTUAL.** Copia textual archivada el 2026-09-15 (plan v0.18.0).
> Contiene afirmaciones superadas (Trino/HDFS/Spark, escenarios, TIME_ACCELERATION 300, cifras de volumen
> y de fases desfasadas). Se conserva solo como registro de decisiones y hallazgos. El estado vigente está en
> `../ESTADO-ACTUAL.md`; los errores y decisiones abiertos, en `../15-registro-abierto.md`.

# ESTADO ACTUAL — punto de ejecución del plan de trabajo

**Actualizado:** 2026-09-05 · **Versión del plan:** 0.17.0

> Este archivo existe para que **cualquier agente pueda retomar el trabajo sin contexto previo**. Dice exactamente dónde estamos, qué está bloqueado, y cuál es el siguiente comando a ejecutar. Debe actualizarse al cerrar cada tarea. Los identificadores `T-xxx` son estables y viven en los checklists de cada fase.

---

## 1. Punto exacto en ejecución

> # 🟢 BANCO v3 — la capa de datos es ClickHouse (2026-08-26)
>
> Trino, HDFS, Hive Metastore, PostgreSQL, `hive-sync-service` y Spark Structured Streaming
> **retirados**. La cadena es ahora:
>
> `Envoy → Fluent Bit → Kafka → ClickHouse (vista materializada) → Grafana`
>
> **Verificado de punta a punta: `k8s/scripts/verificar-e2e.sh` → 32 comprobaciones, 0 fallos.**
> Ver §14, §15 y §16. Informe de la evaluación: `artefactos-capa-datos/comparativa-motores.md`.

> # 🟢 H2a CERRADO — y **dos arquitecturas corriendo a la vez** (2026-08-31)
>
> **T-011 cerrada**: Chaos Mesh 2.8.4 instalado y medido (**75 Mi**, no los 500 supuestos).
> Era la última condición de H2a. **La Fase 4 ya no está bloqueada.**
>
> **T-029 y T-023 cerradas**: la **Arquitectura B** (DAG con fan-out/fan-in y estado
> compartido) está desplegada junto a la A, con su propio broker, su propio nodo
> `cache` y su propia partición física en ClickHouse. Ver §16.

**Fase 3 §3.0 — hito H2a.** ✅ **Banco v2 desplegado y verificado extremo a extremo sobre k3s (2026-08-23).**
20 pods listos: 12 en `banco-base` (piso global) + 8 en `arq-a` (una arquitectura).
Revalidado tras reinicio del host el **2026-08-25** (ver §11).

> ### ⚠️ Decisión estructural del **2026-08-26** — la capa de datos entra en evaluación
>
> El usuario determinó que la complejidad de la capa de almacenamiento actual **no es necesaria para el objetivo de la tesis**: HDFS/Hive/Trino/Spark fue un laboratorio de sistemas distribuidos, y Trino añade una capa de consumo alto que no sirve a la pregunta de investigación. Se evaluarán motores especializados en datos de logs y observabilidad (Elasticsearch/OpenSearch, entre otros) y se validará la pertinencia de las TSDB (InfluxDB, TimescaleDB, QuestDB).
>
> **Documento nuevo: `11-capa-datos-evaluacion-motores.md`** — diagnóstico medido, análisis de pertinencia por capa, candidatos, protocolo de decisión y bloque de tareas `T-CD1`…`T-CD9`.
>
> Los tres números que sostienen la decisión, medidos el 2026-08-26:
> - El histórico completo son **29,8 MB** en 1 516 ficheros. La capa que lo gestiona pesa **3 910 Mi**: una razón de **134 : 1**.
> - La malla de aplicaciones — **el objeto de estudio** — consume **241 Mi**. Su tubería de almacenamiento pesa **16 veces más**.
> - `spark-processor` (975 Mi **por arquitectura**) ejecuta exclusivamente transformaciones fila a fila sin estado.

**Siguiente:** D-2.3 está implementado y verificado (§20). Los escenarios ya no existen y el
banco produce error como *consecuencia*, no como constante. Lo que queda, por orden:

1. **T-038 + resto de T-214 — la misma calibración.** La banda de error de línea base 0,5–2 % en el
   pico **no se alcanza a la tasa actual**: solo `pricing-api` está cerca del codo (ρ ≈ 0,59) y los
   otros siete por debajo de 0,2. Subir la tasa resuelve a la vez el error de línea base y las
   muestras por ventana que pide Fase 5. Y hay que barrer los 7 nodos que no se midieron.
2. **T-213 — el ciclo semanal y la base de tiempo.** `TIME_ACCELERATION` volvió a 300 pero la cifra
   definitiva sigue sin decidir, y sin ciclo semanal las escalas «jornada» y «semana» de T-041 no
   existen en los datos.
3. **A1 en código** — propagar `id_correlation` y el `id_recurso` del consumidor. Es cambio de
   esquema: gratis antes de repoblar, caro después.
4. **B1 — aislamiento**: presupuesto total por arquitectura y `NetworkPolicy` (T-019).
5. Después: **T-024/T-040** (arquitecturas C y D), y **T-215/T-216** (Chaos Mesh y L3).

**Antes de la captura definitiva** hay que cerrar 1, 2 y 3: las tres cambian la forma de lo que se
captura.

1. **A1 en código** — propagar `id_correlation` consumidor → servicio y llevar el `id_recurso`
   del consumidor en la llamada. ~~Es lo único que bloquea el ventaneo de Fase 5 con
   granularidad C.~~ **Corregido 2026-09-09 por medición: la granularidad C no está
   bloqueada.** Las cuatro aristas internas de B son recuperables hoy de
   `(id_consumer, id_recurso)` — `b/edge-api-1 → pricing-api-1`, 446 951 filas, y las otras
   tres. Lo que A1 añade es la arista **externa→entrada**, no las internas. Ver
   `14-evaluacion-por-fase.md` §3.3d.
2. **T-038** — subir la tasa hasta p05 ≥ 20 filas/ventana en el servicio más pobre, **antes** de
   generar ningún dataset: hoy `a/auth-api` está en p05 = 1 con W=30 s (§17.4).
3. **B1 (aislamiento)** + **T-027** con su protocolo nuevo (§17.3) — límites de CPU y memoria por
   arquitectura, derivados del pico bajo carga, no del reposo.
4. **T-035 / T-018 / T-037** — el vector declarado con `saltos_esperados`, extraído a su propio
   módulo y persistido en `banco.arquitecturas`.
5. **C1 está respondida** (subconjunto por firma en la serie, con cobertura de las 3 capas): Fase 4
   puede empezar a elegir sus 6–8 fallos. Y **E1 es sí**: Prometheus entra.

(Cerradas: **T-011**, **T-029**, **T-023**, **T-016** — §16. **T-CD6** el 2026-08-27 — §15.1.
**T-036** — §15.3. **T-CD10** retirada del plan.)

### Verificación extremo a extremo realizada

| eslabón | evidencia |
|---|---|
| HTTP por el gateway | `/catalog-api/products`, `/orders-api/checkout`, `/auth-api/validate` → **200** |
| Envoy → `access.log` | JSON con los **12 campos** del esquema v1; `ip_transaccion: 127.0.0.1:8081` |
| Fluent Bit → Kafka | *topic* `envoy-logs` recibiendo mensajes |
| `consumer-test` | lee del *topic* — la verificación externa del recorte D funciona |
| Generador de tráfico | descubre `zone1`, **28 req/30 s**, 92,9 % 2xx / 7,1 % 5xx (coherente con `CHAOS`/`DEGRADED`) |
| Spark → HDFS | Parquet en `/data/trazas_v5/zona=a/year=2026/month=8/day=23/hour=5/` |
| Spark → Redis | *stream* `trazas:stream:a` |
| Trino | 3 nodos activos; `SELECT ... FROM trazas_logs_v5` → **21 filas, 15 transacciones, 1 243,6 ms, 2 err 5xx** |

### Consumo real medido vs. reservado

| | modelo (`requests`) | real |
|---|--:|--:|
| memoria | 6 672 Mi | **5 272 Mi** |
| host disponible | — | **7 079 Mi** |
| swap | — | 871 Mi (vs. 770 en reposo) |

El modelo reserva ~1 400 Mi por encima del uso real, que es el comportamiento correcto (`requests` = p95 × 1,10 con suelos de redondeo). La CPU real arrancó en 2 742m por el calentamiento de las JVM, muy por encima de los 370m reservados — a re-medir en régimen estable (**T-014**).

---

## 2. Defectos encontrados y corregidos durante el despliegue

Cuatro, todos de traducción Compose → Kubernetes. Ninguno era conocido antes:

| # | defecto | causa | corrección |
|---|---|---|---|
| 1 | Envoy no arrancaba: `cannot bind 0.0.0.0:8080` | En un pod los contenedores **comparten *network namespace***; en Compose cada uno tenía su IP y ambos usaban 8080 | El core pasa a **8081**; Envoy conserva 8080 como puerto público. `simple_server_cluster` → `127.0.0.1:8081` |
| 2 | Kafka en bucle: `UnknownHostException: broker-0.broker` | Bloqueo circular: el DNS por pod de un `StatefulSet` no se publica hasta que el pod está *Ready*, pero Kafka necesita resolverse para formar el quórum KRaft **y solo entonces** pasa a *Ready* | `publishNotReadyAddresses: true` en el *Service* headless |
| 3 | Spark: `UnknownHostException: namenode` y `global-redis` | `stream-writer.py` tiene los nombres cortos escritos a mano (líneas 17-19); los *Service* viven en otro namespace | *Services* `ExternalName` que publican `namenode` y `global-redis` como alias dentro de `arq-a`. **Deuda: T-028** |
| 4 | Generador de tráfico: `No zones found` | `_discover_zones_from_confs()` exige que el conf case con `^zone\d+` | El conf del gateway se llama `zone1.conf`. **Deuda: T-029** — esa convención choca con la topología arbitraria que la tesis necesita |

También hubo un falso positivo: el DataNode no registraba por caché DNS de Java tras recrearse el NameNode; se resolvió reiniciándolo.

---

## 3. Qué queda inmediatamente ~~(2026-08-26)~~ — **SECCIÓN HISTÓRICA**

> ⚠️ **Esta tabla quedó rancia el 2026-08-26** y se conserva como registro. Lista tareas de
> Trino, HDFS y `stream-writer.py`, retirados ese mismo día, y contradice al §1 de este
> fichero. **Lo que queda inmediatamente está en `14-evaluacion-por-fase.md` §4.**


| id | tarea | nota |
|---|---|---|
| ~~T-DUP1~~ | ✅ **2026-08-25 — no había duplicación** | 0 duplicados sobre (`id_transaccion`,`id_recurso`). Ver §12 |
| ~~T-DUP2~~ | ⛔ **premisa anulada** | Sin duplicados no hay serie que correlacionar |
| T-011 | Instalar Chaos Mesh y medir su consumo | Sustituye los 500 Mi supuestos |
| T-014 | Re-medir en régimen estable | La CPU de arranque no es representativa |
| ~~T-B1 / T-S1~~ | 🔄 **absorbidas por T-CD3/T-CD4** | Dimensionar componentes que probablemente se retiran no vale el esfuerzo |
| T-028 | Quitar los nombres cortos escritos a mano de `stream-writer.py` | Hoy compensado con alias DNS |
| T-029 | Liberar al generador de tráfico de la convención `zoneN` | Bloquea nombrar arquitecturas libremente |
| ~~T-031~~ | ✅ **2026-08-25 — Grafana arreglado** | CPU 2 219m → **6m**. Ver §12 |
| ~~T-034~~ | ✅ **2026-08-26 — Grafana con *datasources*** | Trino y Redis responden `Data source is working`. **Fase 6 desbloqueada.** Ver §13 |
| **T-CD1…T-CD9** | **Evaluación de la capa de datos** | Bloque nuevo. Ver `11-capa-datos-evaluacion-motores.md` |
| T-032 | DataNode que sobreviva al reinicio del NameNode | ⏸️ **degradada a paliativo.** Su causa raíz es el `OOMKilled` del `namenode` (3ª ocurrencia el 2026-08-26), y desaparece con HDFS. No invertir en la solución definitiva hasta T-CD5 |
| **T-033** | Re-medir `limits` bajo carga real | La malla usa el 36 % de lo reservado. Ver §11.2 |

---

## 4. Cómo reproducir el despliegue

```
sudo k8s/scripts/importar-imagenes.sh    # solo la primera vez
k8s/scripts/desplegar.sh                 # piso global + arquitectura A
k8s/scripts/destruir.sh                  # conserva los PVC
export KUBECONFIG=/etc/rancher/k3s/k3s.yaml   # requerido por helm
```

La tabla de Hive se crea una vez con `sql/create-tables.sql` seguido de
`CALL system.sync_partition_metadata('default','trazas_logs_v5','FULL')`
(con `--catalog hive --schema default`). Sigue siendo un paso manual: es el
prerrequisito no documentado que ya señaló Fase 1.

## 5. Decisiones tomadas que condicionan lo siguiente

| decisión | fecha | contenido |
|---|---|---|
| D-2.2 | 2026-08-21 | Fase 2 §2.1-§2.4 se posponen hasta después de H2a |
| D-3.1 | 2026-08-21 | Kubernetes + **Helm** como mecanismo de plantillas |
| D-4.1 | — | Chaos Mesh es la implementación de los fallos L1/L2 → obligatorio en el presupuesto |
| runtime | 2026-08-22 | **k3s nativo** (no kind/k3d/minikube) |
| corrección de encuadre | **2026-08-23** | La topología **no** es 3 zonas × 4 apps; eso fue **arbitrario**. La tesis compara **arquitecturas diversas declaradas de forma escalable**. Ver Fase 3 §3.4 |
| recorte D | **2026-08-23** | Se **eliminan** los 3 `consumer-test`. Costo asumido: se pierde la validación externa de trazas contra Kafka; queda T-D1 para definir un sustituto |
| recorte B | **2026-08-23** | **NO** se recorta Trino a un nodo sin medir antes (T-B1). Riesgo de degradar lectura/escritura |
| arranque con **una** arquitectura | **2026-08-23** | Para desbloquear H2a se despliega una sola arquitectura, no las 3 zonas de la v1. La escasez de RAM se traslada como problema abierto a **Fase 7 §3.5 (T-708)** |
| `consumer-test` | **2026-08-23** | Se conserva **uno solo** en todo el banco, no cero ni uno por zona |
| `dfs.replication` | **2026-08-23** | Baja de 3 a **1** en el banco v2: con un solo DataNode, la política `replace-datanode-on-failure=ALWAYS` de la v1 haría fallar las escrituras. Documentado como desviación; se revierte junto con T-K1 si Fase 4 necesita observar la caída de un DataNode |
| duplicación | 2026-08-21 | Se corrige **después** de la migración, no antes. Bloque T-DUP1…T-DUP6 en Fase 2 §2.0b |
| **motor de datos** | **2026-08-26** | **ClickHouse 25.8** es la capa de datos del banco v3 (T-CD5). Elegido por medición sobre un corpus congelado de 497 813 filas y ocho consultas doradas fijadas de antemano: gana en memoria, disco, latencia y exactitud a la vez. Segundo: TimescaleDB (único con SQL portable). Descartados: QuestDB (781 MB de disco y `WHERE` sobre agregado devuelve resultados **silenciosamente falsos**) y OpenSearch (agregaciones aproximadas y **truncadas sin aviso**: 2/8 doradas) |
| retirada de Spark | **2026-08-26** | `spark-processor` **eliminado**. No ejecutaba ninguna operación con estado; su trabajo lo hace una vista materializada de ClickHouse, a coste 0 por arquitectura (T-CD4) |
| ~~capa de datos~~ | ~~2026-08-26~~ | ~~**HDFS/Hive/Trino/Spark entran en evaluación de sustitución.**~~ Motivo: 3 910 Mi de infraestructura para gestionar 29,8 MB de datos, mientras el objeto de estudio consume 241 Mi. Se evalúan motores de logs/observabilidad y se valida la pertinencia de las TSDB. Documento 11, bloque T-CD1…T-CD9. **Nada se retira hasta que T-CD9 demuestre comparabilidad** |

---

## 6. Estado por fase

> Recalculado el **2026-09-09** contra el banco en ejecución (corpus de 2 565 153 filas, tres
> días continuos). La tabla anterior era de antes de Chaos Mesh y de la segunda arquitectura.
> Detalle y justificación de cada cifra en **`14-evaluacion-por-fase.md`**.

| fase | avance | situación |
|---|---|---|
| 1 — Comprensión arquitectónica | **18/18** | ✅ **cerrada** (H1, 2026-08-21). El banco que audita es hoy `banco-v1/`, congelado |
| 2 — Comportamientos dinámicos | **~36 %** | ▶️ el motor existe (**T-208** ✅); T-211 y T-214 a medias. Falta la mitad **declarativa**: sin campañas (T-210) no hay *ground truth* |
| 3 — Arquitecturas declarativas | **~58 %** | ▶️ el mecanismo declarativo funciona y está probado dos veces. **2 arquitecturas de 4** |
| 4 — Taxonomía de fallos | **~20 %** | ▶️ **desbloqueada** (T-011 ✅). Seis mecanismos vivos, pero son el **régimen normal**: ningún CRD de Chaos Mesh aplicado todavía |
| 5 — Series temporales | **~23 %** | ⬜ decisiones cerradas y destino creado (`banco.series`), **cero código**. Arrastra 4 inconsistencias con el banco actual |
| 6 — Dashboards | **~10 %** | 🟢 desbloqueada (T-034 ✅), sin empezar. Un solo *datasource* basta para 6.1–6.3 |
| 7 — Metodología experimental | **0/11** | ⛔ GPU sin conectar, y sus cifras de volumen están **desfasadas ×3** (§14 §3.1) |
| 8 — Interfaz de control | **0/7** | ⬜ al final del orden. Su §8.2 y T-216 son el mismo mecanismo |
| Capa de datos (T-CD1…9) | **9/9** | ✅ **cerrada**. ClickHouse elegido por medición sobre corpus congelado |

**Volumen real de captura, medido sobre tres días completos: ~810 000 filas/día** y ~284 000
transacciones/día. El plan asume ~274 000 en Fase 7 §3.4: los horizontes de entrenamiento hay
que recalcularlos.

---

## 7. Hechos del entorno (verificados 2026-08-23)

| recurso | valor | nota |
|---|---|---|
| CPU | 8 vCPU | sobra por factor ~9: el banco entero pide 790m |
| RAM | 15 GiB totales, **13 GiB disponibles** | **el recurso escaso del proyecto** |
| Swap | 4 GiB, 780 Mi en uso | páginas rancias de la v1 |
| Disco | **638 GB, 516 GB libres** | ⬆️ ampliado de nuevo (342 → 638); ya **no** es restricción. HDFS reporta 637,26 GB con 1 DataNode: cifra **honesta**, sin el triple conteo ficticio de la v1 |
| GPU | **ausente** | RTX 3060 aún no conectada; estimaciones de Fase 7 sin validar |
| k3s | v1.36.2 | ⚠️ **`k3s-agent.service` está habilitado y arranca en cada boot**: ocupa `127.0.0.1:6444` e impide que arranque `k3s.service` (el servidor). Ver §10 |
| Helm | **v3.21.4** instalado | ✅ 2026-08-23 |
| Banco v1 | apagado, no destruido | 62 contenedores `Exited`, 40 volúmenes y HDFS preservados |
| Imágenes | 17 distintas (antes 28) | las 12 `zoneN-*-app` se unifican en `generic-app:2.0` |

**Presupuesto de RAM** (`tools/banco-metrics/capacidad.py`): piso de infraestructura **10 224 Mi (86 %)**, malla de 3 zonas **1 632 Mi (14 %)**.

| escenario | margen tras Chaos Mesh |
|---|---:|
| sin recortes, 3 zonas | **−51 Mi → NO CABE** |
| solo recorte D (aprobado), 3 zonas | **333 Mi** — al límite, sin sitio para una 4.ª arquitectura |
| B+D, 3 zonas | 2 061 Mi (≈16 nodos más) |
| B+D, sin arquitecturas | 3 693 Mi (≈28 nodos, ~7 arquitecturas de 4) |

**Consecuencia: T-B1 (medir Trino) es load-bearing, no opcional.** Con solo el recorte aprobado el banco cabe por 333 Mi y no queda sitio para desplegar una segunda o tercera arquitectura — es decir, **H6 no se alcanza sin recortar el piso más allá de D**. Si T-B1 concluye que Trino necesita sus 2 *workers*, hay que buscar el margen en T-K1 (Kafka/HDFS) o aceptar desplegar las arquitecturas de a una.

---

## 8. Deuda registrada, no olvidada

- **T-DUP1…T-DUP6** — 38,4 % de filas duplicadas (Fase 1 §2.1). Contamina cualquier estadístico de ventana de Fase 5 y la definición de horizontes de Fase 7.
- **T-S1 / T-B1 / T-K1** — los tamaños de Spark, Trino, Kafka y HDFS fueron **definidos arbitrariamente**. Cada uno con protocolo de medida en `dimensionamiento-recursos.md` §8.
- **T-D1** — sustituto de la verificación externa de trazas que se pierde con `consumer-test`.
- **T-014** — re-derivar `requests`/`limits` bajo carga de experimento, no nominal.
- **T-027** — medir el costo real de `stateful-service`, `cache` y `queue`; hoy son proyecciones.
- Las 12 imágenes `zoneN-*-app:latest` de la v1 conservan el defecto de SIGTERM. Irrelevante para la v2; hay que reconstruirlas si se reanuda la v1.
- 1 cita pendiente de reemplazo: `[NHPP-Reliability]` (Fase 1 §1.4).
- La proyección de *"~186 días hasta llenar el disco"* quedó obsoleta con el disco de 342 GiB → ~320 días.

---

## 9. Restricción de proceso permanente

**No se hace `git commit` salvo petición explícita del usuario.** Nada de este trabajo ha sido commiteado.

## 10. Bloqueo recurrente de k3s: `k3s-agent.service` (diagnóstico definitivo, 2026-08-25)

**Síntoma:** tras cada reinicio del host, `kubectl` responde
`dial tcp 127.0.0.1:6443: connect: connection refused` y `k3s.service` queda en
`activating (auto-restart)` para siempre. En el journal:

```
Error: failed to create listener: failed to listen on 127.0.0.1:6444:
       listen tcp 127.0.0.1:6444: bind: address already in use
```

**Causa real.** En la máquina hay **dos unidades systemd de k3s habilitadas a la vez**:

| unidad | estado | efecto |
|---|---|---|
| `k3s-agent.service` | `enabled`, arranca en el boot | ocupa `127.0.0.1:6444` |
| `k3s.service` (servidor) | `enabled` | **no puede arrancar**: su kube-apiserver necesita ese mismo puerto |

El 2026-08-23 esto se diagnosticó como un *proceso huérfano* y se resolvió matándolo.
Era una lectura incompleta: **no es un huérfano, es una unidad habilitada**, así que
vuelve en cada arranque. Matar el proceso lo arregla hasta el siguiente reinicio; la
corrección permanente es deshabilitar la unidad.

**Corrección permanente** (requiere `sudo`, una sola vez):

```
sudo systemctl disable --now k3s-agent.service
sudo systemctl restart k3s.service
```

El nodo del clúster lo aporta el **agente embebido dentro de `k3s server`**, no esta
unidad: `k3s-agent.service` sobra en una instalación de nodo único y solo estorba.
Los datos no corren riesgo — los PVC son `local-path` en disco y sobreviven.

## 11. Reverificación tras reinicio del host (2026-08-25)

Se levantó el clúster después de deshabilitar `k3s-agent.service` (§10) y se repitió
la verificación extremo a extremo. **La cadena completa funciona.**

| eslabón | resultado |
|---|---|
| HTTP por el gateway | `/catalog-api/products`, `/orders-api/checkout`, `/auth-api/validate` → **200** |
| Envoy → `access.log` | JSON con los 12 campos; `ip_transaccion: 127.0.0.1:8081` |
| Fluent Bit → Kafka | `envoy-logs:0:224692` |
| `consumer-test` | leyendo del *topic* |
| Spark → HDFS | Parquet nuevo en `zona=a/year=2026/month=8/day=25/hour=2/` |
| Spark → Redis | `XLEN trazas:stream:a` = 282 |
| HDFS | `Live datanodes (1)`, 637,26 GB, *safe mode* OFF, 13,6 M de datos previos **conservados** |
| Trino | 3 nodos activos; **224 825 filas / 139 608 transacciones**, 1 674,3 ms, 22 835 err 5xx |

Los 20 pods volvieron solos, con **exactamente 1 reinicio** cada uno (el del host).
La única excepción es Grafana, con **50** — ver abajo.

### 11.1 Recurrencias y defectos nuevos

| # | hallazgo | estado |
|---|---|---|
| 1 | **El DataNode no se registró tras el reinicio**: `Problem connecting to server: namenode:9000` en bucle, HDFS con `Configured Capacity: 0`. Caché DNS de la JVM contra la IP anterior del pod del NameNode. Se desbloqueó reiniciando el pod | **Segunda ocurrencia ⇒ es sistemático, no un incidente.** Nueva tarea **T-032** |
| 2 | **`Wrong FS: hdfs://namenode:9000/data/trazas_v5/_temporary, expected: hdfs://namenode.banco-base.svc.cluster.local:9000`** — el alias `ExternalName` resuelve por CNAME al FQDN, y Hadoop compara el URI canónico contra el literal escrito a mano. Rompe la limpieza inicial de Spark (el *stream* sí arranca) | **Defecto nuevo**, colateral del apaño de T-028. **Sube la prioridad de T-028**: ya no es solo deuda estética |
| 3 | **Grafana: 50 reinicios** (`exit 1`, uno cada ~55 min), rehaciendo ~789 migraciones de BD en cada arranque, y **quemando 1,7–2,2 núcleos de forma continua** — es el proceso que más CPU consume del host (171 %). Memoria en 195 Mi contra un `limit` de 224 Mi (87 %). Imagen `grafana/grafana-oss:latest`, **sin fijar** | Nueva tarea **T-031** |

El punto 3 toca directamente la validez del experimento: **el propio observador está
inyectando carga de CPU indistinguible de la que el experimento simula.** Es el mismo
principio que ya obligó a omitir `limits.cpu` en los contenedores medidos.

### 11.2 RAM: modelo vs. realidad

Medido con `metrics-server` en régimen nocturno del generador (multiplicador 0,10):

| término | modelo (`requests`) | real | uso |
|---|--:|--:|--:|
| piso global | 4 080 Mi | 3 604 Mi | 88 % |
| infra de ingesta (1 arq.) | 2 048 Mi | 1 849 Mi | 90 % |
| **malla de aplicaciones** | **544 Mi** | **198 Mi** | **36 %** |
| **total banco** | **6 672 Mi** | **5 651 Mi** | **85 %** |

Host: 16 690 Mi totales, **8 460 Mi disponibles**, nodo al 56 %.
**Swap en 1 835 Mi** (era 871 Mi el 08-23): la presión de memoria subió.

**El hallazgo que importa: la malla usa el 36 % de lo reservado.** Los nodos
`stateless-service` reales pesan 43–61 Mi (pod de 3 contenedores: core + Envoy +
Fluent Bit) frente a los **128 Mi** del modelo, y el `gateway` 4 Mi frente a 32 Mi.
La malla es justo el término que la tesis hace variar, así que sobredimensionarlo
×3 es lo que hace creer que solo cabe **1 arquitectura más** cuando probablemente
caben varias.

**Salvedad que impide corregir el modelo todavía:** esta medida se tomó con el
generador en horario nocturno simulado (multiplicador 0,10, *pool* de 1 usuario),
mientras que los `requests` se derivaron del p95 de la v1 bajo carga. No son
comparables. **Re-medir bajo carga de experimento antes de tocar `capacidad.py`**
— es exactamente T-014, ahora con evidencia de que el sesgo es grande y va en la
dirección de la sobrerreserva. Registrado también como **T-033**.

## 12. T-031 y T-DUP1 — cerradas el 2026-08-25

### 12.1 T-031 · Grafana quemaba 2 núcleos por un `limit` de memoria demasiado bajo

Experimento controlado, una sola variable (`limits.memory`):

| | `limit` = 224 Mi | `limit` = 512 Mi |
|---|--:|--:|
| CPU | 1 713 – 2 219 m | **5 – 7 m** |
| memoria | 195 Mi (87 % del *limit*) | **374 Mi** |
| reinicios | 50 (`exit 1`, ~1 cada 55 min) | **0** |

El conjunto de trabajo real de Grafana 13.0.2 es de **374 Mi**: un **167 %** del límite
que tenía asignado. El runtime de Go, incapaz de bajar del límite del cgroup, entraba en
**recolección de basura continua** — ~1,7 núcleos, sin una sola línea de log — hasta
morir con `exit 1`.

> **Lección que vale para todo el banco, y es un resultado de la tesis, no una anécdota:**
> un `limits.memory` demasiado ajustado **no** se manifiesta como `OOMKilled`, sino como
> **quema sostenida de CPU**. En las trazas eso es indistinguible de un fallo de
> agotamiento de CPU inyectado a propósito. Es exactamente la clase de artefacto que el
> plan viene persiguiendo desde que se decidió omitir `limits.cpu`.

Correcciones aplicadas a `k8s/base/40-gateway-observabilidad.yaml`:

| cambio | motivo |
|---|---|
| `requests` 416 Mi / `limits` 576 Mi | Derivado por la política de §5 sobre los 374 Mi medidos |
| imagen fijada a `grafana/grafana-oss:13.0.2` | Con `:latest` el banco **no es reproducible**. La v1 también usaba `:latest` |
| `/var/lib/grafana` pasa de `emptyDir` a **PVC** | Antes la BD SQLite se perdía en cada reinicio y Grafana reejecutaba ~789 migraciones al arrancar. Sin persistencia tampoco hay dónde guardar los dashboards de Fase 6 |
| `GF_INSTALL_PLUGINS` **eliminado** | Descargaba los plugins de `grafana.com` en cada arranque y **esta máquina no tiene salida a internet** |
| `GF_ANALYTICS_*` a `false` | Comprobaciones periódicas que sin internet solo generan reintentos |

**Hallazgo colateral, y grave: `/var/lib/grafana/plugins` estaba VACÍO.** Los
*datasources* de Trino y Redis **nunca llegaron a instalarse**, ni en la v1 ni en la v2,
porque la máquina no tiene internet. Grafana lleva todo el proyecto sin poder consultar
ninguna fuente de datos. **Bloquea la Fase 6 entera** → nueva tarea **T-034**.

Estado final verificado: imagen `13.0.2`, **0 reinicios**, PVC `grafana-data` enlazado,
**6m de CPU / 342 Mi**, `/api/health` respondiendo.

Efecto en el presupuesto: el piso global sube de 4 080 a **4 336 Mi**; el margen baja de
4 912 a **4 656 Mi**. `capacidad.py` actualizado.

### 12.2 T-DUP1 · No había duplicación

**El 38,4 % de Fase 1 §2.1 era un artefacto de medición.** Se contó `id_transaccion` como
clave primaria de la tabla, cuando identifica una **traza**: una transacción genera **una
fila por cada servicio que atraviesa**. Sobre la clave real por salto —
(`id_transaccion`, `id_recurso`) — hay **0 duplicados en 225 830 filas**.

Cuatro evidencias independientes, en `artefactos-fase2/duplicacion-analisis.md`:

1. La métrica de Fase 1 se **reproduce** en el banco v2: 37,9 %.
2. Sobre (`id_transaccion`, `id_recurso`): 225 830 saltos / 225 830 filas, **0 sobrantes**.
   Por deducción, tampoco hay duplicados exactos byte a byte: no puede haberlos sobre una
   clave más gruesa.
3. La distribución de saltos por transacción es 1/2/3/4 con **máximo exactamente 4**, que
   es el número de servicios de la malla. Una transacción de 4 saltos muestra cuatro
   servicios, *endpoints*, latencias y `source_service` **distintos**, encadenados
   causalmente.
4. La tasa es **estable: 36,2 – 39,5 % en 25 horas**, y a través de dos regímenes de carga
   que difieren ×6 (17 600 vs. 2 750 filas/hora). Un defecto de escritura sería episódico.

**Corrección que hubo que propagar (Fase 2 §2.0 punto 7 y Fase 7 §3.4):** el volumen de
captura es de **~274 000 filas/día y no debe deduplicarse**. La instrucción anterior
—"contar sobre el volumen deduplicado o los niveles quedarán inflados en ~38 %"— era
**exactamente al revés**: aplicarla habría **subestimado** los horizontes de entrenamiento
en ~38 %.

**Nota metodológica.** La primera consulta por hora devolvía `40.00 %` en las 25 horas.
Esa uniformidad perfecta era un artefacto de la **propia consulta**: `count(...)*1.0/count(*)`
produce en Trino un `DECIMAL` de escala 1 que trunca el cociente antes de restar. Con
`CAST(... AS DOUBLE)` aparece la dispersión real. Se deja registrado porque el error
estuvo a punto de convertirse en la evidencia principal.

**Queda abierto — T-DUP7:** la relación **filas/transacción (1,61)** no es un defecto,
pero **sí es una variable del experimento**: depende del número de servicios y de la
topología. *Saltos por transacción* debe entrar en el vector de complejidad de Fase 3
§3.4, y Fase 5 debe fijar si su unidad de análisis es la transacción o el salto.

### 12.3 Hallazgo nuevo durante el análisis: los *workers* de Trino mueren OOMKilled

Una consulta de agrupación por las 17 columnas de la tabla mató **los dos *workers***
(`lastState.terminated.reason: OOMKilled`, `limits.memory: 1184 Mi`). No es una consulta
exótica: es el tipo de agregación que Fase 5 y Fase 6 van a ejecutar de forma rutinaria.

**Refuerza T-B1 y le cambia el signo:** la pregunta ya no es solo "¿se puede recortar
Trino a 1 *worker* para ahorrar RAM?", sino "¿los *workers* actuales aguantan siquiera la
carga analítica prevista?". Medir **antes** de recortar deja de ser prudencia y pasa a ser
obligatorio.

---

## 13. Cierre de T-034 y corrección de la premisa «sin internet» (2026-08-26)

### 13.1 La premisa era falsa

T-031 registró que `/var/lib/grafana/plugins` estaba vacío y lo atribuyó a que **la máquina
no tiene salida a internet**, apoyándose en un `wget https://grafana.com` fallido. Esa
premisa **es falsa**. Comprobado el 2026-08-26:

| origen | destino | resultado |
|---|---|---|
| host | `grafana.com` | **200** |
| host | `github.com` | **200** |
| host | `registry-1.docker.io/v2/` | **401** (desafío de autenticación normal: la conexión funciona) |
| **pod de Grafana** | `grafana.com` | **alcanzable** |

O el diagnóstico original fue un falso negativo, o la red cambió desde entonces. En
cualquiera de los dos casos, la conclusión que se derivó de él —«los *datasources* no se
pueden instalar»— no se sostiene.

### 13.2 La causa real era otra, y estaba en Kubernetes

`grafana cli plugins install trino-datasource` y `redis-datasource` completaron **a la
primera**, sin incidencias. El defecto verdadero era **adicional y nunca se había
detectado**: `monitoring/grafana/provisioning/datasources/datasources.yaml` existe desde
el banco v1, pero **ningún manifiesto de Kubernetes lo montaba**. Se quedó atrás en la
migración de Compose: aunque los plugins hubieran estado instalados, Grafana no habría
tenido ninguna fuente de datos configurada.

### 13.3 Correcciones aplicadas

| cambio | fichero |
|---|---|
| Plugins `trino-datasource` v1.1.1 y `redis-datasource` instalados **dentro del PVC** — una sola vez, no en cada arranque | PVC `grafana-data` |
| `ConfigMap` `grafana-datasources` con la provisión declarativa de ambas fuentes | `k8s/base/40-gateway-observabilidad.yaml` |
| Montaje en `/etc/grafana/provisioning/datasources` | ídem |
| Comentario que afirmaba la falta de internet, corregido: `GF_INSTALL_PLUGINS` se sigue omitiendo, pero **por reproducibilidad**, no por falta de red | ídem |

**Verificación:**

```
/api/datasources/uid/trino-hdfs-uid/health -> {"message":"Data source is working","status":"OK"}
/api/datasources/uid/redis-uid/health      -> {"message":"Data Source is working as expected.","status":"OK"}
```

**Fase 6 queda desbloqueada.** El motor que haya detrás del *datasource* de Trino puede
cambiar con T-CD5, pero el mecanismo de provisión ya es correcto y sobrevive al cambio.

### 13.4 Tercer OOMKilled de la capa analítica

`namenode-0` murió por `OOMKilled` (código 137, `limits.memory: 704 Mi`) el 2026-08-26 a
las 03:43 — **cuarta reinicialización, tercera muerte por memoria**. Con los dos *workers*
de Trino, son **tres de los ocho componentes de la capa analítica** los que han muerto por
memoria, mientras que la malla de aplicaciones no ha fallado ni una vez.

Además, esto identifica la **causa raíz de T-032**: al morir el `namenode` cambia de IP de
pod, y la caché DNS de Java del `datanode` retiene la anterior. T-032 y los reinicios del
NameNode son **un solo incidente encadenado**, no dos defectos independientes.

---

## 14. Migración de la capa de datos a ClickHouse (2026-08-26)

### 14.1 Qué se hizo

Evaluación medida de cuatro motores sobre un corpus congelado, decisión, migración y
verificación extremo a extremo — todo el mismo día. El criterio de aceptación (ocho
*consultas doradas* con su resultado exacto) se fijó **antes** de medir a nadie.

### 14.2 Resultado de la evaluación

| motor | RSS reposo | pico G7 | disco | doradas | veredicto |
|---|--:|--:|--:|:-:|---|
| **ClickHouse 24.8** | **336 MiB** | 580 MiB | **29,9 MiB** | **8/8** | **elegido** |
| TimescaleDB 2.17 | 392 MiB | 362 MiB | 30 MB | **8/8** | segundo; único con SQL portable |
| QuestDB 8.1.1 | 907 MiB | 885 MiB | 781 MB | 7/8 | descartado |
| OpenSearch 2.17 | 971 MiB | — | 88,3 MB | **2/8** | descartado |
| *Trino+Hive+HDFS* | *3 910 MiB* | *`OOMKilled`* | *34 MB* | — | *retirado* |

**Los dos descartes merecen quedar por escrito, porque no son por rendimiento:**

- **QuestDB devuelve resultados silenciosamente falsos.** `SELECT count() FROM (SELECT id_transaccion, count() AS n FROM trazas) WHERE n=4` devuelve **0**; el valor correcto es 20 458. Verificado para `n=1,2,3,4`: los cuatro dan 0, cuando su suma tiene que ser el total. `WHERE n>0` devuelve **1** en vez de 309 570. `HAVING` no está soportado. Hay rodeos que funcionan, pero el motor no avisa cuando da la respuesta mala.
- **OpenSearch aproxima y trunca sin avisar.** G7 devuelve **1 000** donde la respuesta es 497 813 — un número plausible y falso. `search.max_buckets = 65535`, muy por debajo de las 309 570 transacciones. `count(DISTINCT)` con HyperLogLog (−0,18 % a −0,76 %) y percentiles t-digest (p50 de `payments-api`: 37 ms frente a 50, un **26 %** de error).

Este proyecto ya perdió tiempo una vez persiguiendo un número plausible y falso — el 38,4 %
de duplicación fantasma de T-DUP1. Ésa es la razón por la que ambos quedan fuera.

### 14.3 Lo que se retiró

`trino` · `trino-worker-0` · `trino-worker-1` · `namenode` · `datanode` · `hive-metastore` ·
`metastore-db` · `hive-sync-service` · `spark-processor` — **nueve procesos sustituidos por uno.**

Con `hive-sync-service` desaparece además el «paso manual no documentado» que Fase 1 había
señalado: ya no hay que ejecutar `sync_partition_metadata` a mano tras crear la tabla.

### 14.4 Efecto medido

| | antes | ahora |
|---|--:|--:|
| Piso global (medido) | 4 272 Mi | **1 015 Mi** |
| Arquitectura `arq-a` (medido) | 1 973 Mi | **980 Mi** |
| Total de pods | 6 245 Mi | **2 117 Mi** |
| Piso global (modelo) | 4 336 Mi | **896 Mi** |
| Ingesta por arquitectura (modelo) | 2 048 Mi | **784 Mi** |
| Arquitecturas que caben | 2 | **8** |
| Agregación por 17 columnas | mataba 2 *workers* | **280 ms** |
| Disco de 509 806 filas | 34 MB en 1 527 ficheros | **30,6 MiB** |

**H6 (las 3 arquitecturas piloto simultáneas) pasa de inalcanzable a holgado.** Era el
bloqueo que `dimensionamiento-recursos.md §7` calificaba de ruta crítica.

### 14.5 Defectos encontrados durante la migración

| # | defecto | causa | corrección |
|---|---|---|---|
| 1 | ClickHouse no consumía: `Can't get assignment` | Kafka anunciaba `broker:29092`, un nombre corto que solo resuelve dentro de `arq-a`; ClickHouse vive en `banco-base` | `KAFKA_ADVERTISED_LISTENERS` pasa a FQDN. **Es la misma clase de defecto que T-028**, en el lado de Kafka |
| 2 | `Local: Required feature not supported by broker` | El broker es **Kafka 4.3.1** y la `librdkafka` de ClickHouse 24.8 no habla ese protocolo | ClickHouse **25.8**. Nota: `apache/kafka:latest` sigue **sin fijar** — mismo defecto de reproducibilidad que T-031 señaló en Grafana. Deuda: **T-036** |
| 3 | `id_consumer` no-nullable convertía 123 `NULL` en cadena vacía | Traducción de esquema descuidada | `Nullable(String)`. **Lo detectó la consulta dorada G6** |
| 4 | `global-redis` se borró al retirar Trino | Estaba definido **dentro** de `30-trino.yaml` por acoplamiento accidental | Restaurado en `k8s/base/20-redis.yaml`, su sitio propio |
| 5 | Redis creía tener 512 MB con un cgroup de 64 Mi | `--maxmemory 512mb` frente a `limits.memory: 64Mi` | `--maxmemory 48mb`: el techo interno queda **por debajo** del externo. Nunca llegó a estallar porque el uso real es de 14 Mi — era una bomba sin cebar |

El patrón del #5 y del límite interno de ClickHouse (943 MiB internos contra 1 056 Mi de
cgroup) es la **lección de T-031 llevada a la práctica**: si el motor toca su propio techo
devuelve un error legible; si toca el del cgroup, el kernel lo mata sin dejar rastro.

### 14.6 Verificación

`k8s/scripts/verificar-e2e.sh` — **15 comprobaciones, 0 fallos**. Recorre HTTP → Envoy →
Fluent Bit → Kafka → ClickHouse → Grafana, e incluye las invariantes de las consultas
doradas sobre el dato **nuevo**:

- **0** duplicados sobre (`id_transaccion`, `id_recurso`)
- máximo **4** saltos por transacción
- **38,19 %** de transacciones multi-salto (banda histórica: 36,2–39,5 %)
- **20 951** trazas de 4 saltos con cadena causal completa
- **0** filas con columnas derivadas inválidas

Una traza real, extremo a extremo: `user-window-1b45eeca → catalog-api → orders-api →
payments-api → auth-api`.

### 14.7 Qué quedaba — **todo cerrado el 2026-08-27**, ver §15

- ~~**T-CD6**~~ ✅ resuelta: la capa B **sí** lleva base de datos (§15.1).
- ~~**T-CD10**~~ ⛔ **retirada del plan** por decisión del usuario: `tracer_api/` es del banco v1 y no se migra ni se documenta (§15.4).
- ~~**T-036**~~ ✅ cerrada, y extendida a todas las etiquetas flotantes (§15.3).
- ~~**Disco recuperable**~~ ✅ liberado: 12,3 GB (§15.5).

---

## 15. Aislamiento por zona, capa B y reproducibilidad (2026-08-27)

Cuatro decisiones del usuario y un cambio de diseño que salió de la pregunta
«¿cómo quedan las zonas aisladas?».

### 15.1 T-CD6 — la capa B lleva base de datos, y es la misma

**Decisión del usuario: base de datos.** Se implementa **sin componentes nuevos**:
dos tablas más en el ClickHouse que ya corre en el piso global.
`INFRA_POR_ZONA` no se mueve, `PISO_GLOBAL` tampoco.

| tabla | qué guarda |
|---|---|
| `banco.series` | la salida del ventaneo de Fase 5, en formato **largo** |
| `banco.datasets` | el catálogo de datasets con sus metadatos de reproducibilidad |

**Formato largo, no ancho** — es la decisión de diseño que importa. Una fila es
`(dataset_id, zona, granularidad, entidad, ventana_ini, estadistico, valor)`.
El motivo: el catálogo de estadísticos del Eje 2 y la granularidad del Eje 1
(A/B/C) **son variables experimentales de la tesis**. Un esquema ancho —una
columna por `servicio×estadístico`— obligaría a un `ALTER TABLE` cada vez que se
añade un estadístico, y a una tabla distinta por granularidad. En formato largo,
añadir un estadístico no toca el esquema. La matriz plana (Estructura 1) se
reconstruye con un pivote en la consulta; el tensor 3D (Estructura 2) se exporta
desde ahí.

`ReplacingMergeTree`: reejecutar la ETL sobre un `dataset_id` existente es
**idempotente** en vez de duplicar. Importa porque el ventaneo se va a repetir
muchas veces mientras se afina el catálogo, y porque el banco ya perdió tiempo
una vez persiguiendo duplicados que no existían (T-DUP1).

**Lo que esto NO cambia:** Fase 7 sigue leyendo tensores desde ficheros
(`.npy`/Parquet). La base de datos es el **registro canónico** y la fuente del
panel 6.3; el fichero es una materialización exportada desde ella. Son las dos
cosas, no una en lugar de la otra.

`banco.datasets` convierte en **consulta** lo que el checklist de Fase 5 pedía
como convención de nombres de fichero: ventana, stride, granularidad,
estadísticos, rango, campaña de origen, partición train/test.

### 15.2 Qué significa hoy «zonas aisladas» — y el hueco que tenía

Una arquitectura del banco está aislada en **cuatro planos**. Tres ya lo estaban;
el cuarto no.

| plano | mecanismo | estado |
|---|---|---|
| Cómputo y red | un **namespace** `arq-<id>` por arquitectura: malla, gateway y DNS propios | ya estaba |
| Transporte | un **broker Kafka propio** por arquitectura, con su `StatefulSet` y su PVC | ya estaba |
| Escritura | una tabla Kafka + una vista materializada **por arquitectura** (`kafka_a`, `mv_a`), que inyecta la constante `zona` | ya estaba |
| **Almacenamiento** | **una sola tabla `banco.trazas` compartida** | **era el hueco** |

El hueco: con `PARTITION BY toYYYYMMDD(event_timestamp)`, una arquitectura era un
**valor de columna**. Las filas de `a` y las de `b` acababan en la misma parte
física. Consecuencia práctica: **no se podía repetir una campaña de Fase 4 sobre
una sola arquitectura sin tocar las demás** — borrar los datos de `b` exigía un
`DELETE` lógico (una mutación, cara y asíncrona) en vez de tirar un directorio.

Corregido el 2026-08-27:

```sql
PARTITION BY (zona, toYYYYMMDD(event_timestamp))   -- antes: toYYYYMMDD(...)
```

La zona pasa a encabezar la **clave de partición**, no solo la de orden. Ahora:

```sql
ALTER TABLE banco.trazas DROP PARTITION ('b', 20260826);   -- instantáneo
```

**Coste:** el número de partes pasa de `días` a `zonas × días` — con 8
arquitecturas y 30 días son 240, muy por debajo del millar que ClickHouse
recomienda como techo. **Beneficio:** la zona deja de ser una etiqueta y pasa a
ser una frontera física, que es lo que el diseño experimental necesita cuando el
eje de comparación *es* la arquitectura.

**Migración ejecutada sobre el dato vivo**, sin pérdida:

| paso | resultado |
|---|---|
| `RENAME trazas → trazas_old`, tabla nueva, `INSERT … SELECT` | **530 935 → 530 935** filas |
| `SELECT * FROM trazas_old EXCEPT SELECT * FROM trazas` | **0** filas discrepantes |
| G2 tras reanudar la ingesta | **0** sobrantes (sin duplicación por redelivery) |
| saltos por transacción | **1,608** — la invariante histórica, intacta |
| particiones | `('a',20260823)` … `('a',20260826)` |

La ingesta se detuvo el tiempo del cambio; Kafka retiene 2 h y el grupo de
consumo `clickhouse-a` reanudó desde su *offset* confirmado, así que no hubo
hueco en el histórico.

**Lo que sigue compartido a propósito:** el piso global (`banco-base`) —
ClickHouse, Grafana, Redis, gateway principal, generador de tráfico. Es el
término `PISO_GLOBAL` del modelo de capacidad y **no debe** replicarse por zona:
es justo lo que hacía que solo cupieran 2 arquitecturas.

### 15.3 T-036 — versiones fijadas, y no solo la de Kafka

`apache/kafka:latest` → **`apache/kafka:4.3.1`**. Verificado: el broker arrancó
con la etiqueta fija y k3s la descargó en 790 ms.

La revisión encontró que el mismo defecto estaba en otras dos imágenes del banco,
así que se cerró la clase entera:

| imagen | antes | ahora |
|---|---|---|
| Kafka | `apache/kafka:latest` | `apache/kafka:4.3.1` |
| Redis | `redis:7-alpine` | `redis:7.4.11-alpine` |
| nginx | `nginx:alpine` | `nginx:1.31.4-alpine` |

Las tres etiquetas nuevas se comprobaron contra Docker Hub antes de fijarlas, y
las tres imágenes están corriendo. **Ninguna imagen desplegada tiene ya etiqueta
flotante** — y hay una comprobación en `verificar-e2e.sh` que lo vigila, para que
no vuelva a colarse.

### 15.4 T-CD10 — retirada del plan

Decisión del usuario: `tracer_api/` es código del banco **v1**, no se despliega en
v3 y **no se documenta**. La tarea se elimina de todos los documentos del plan en
vez de quedarse como deuda abierta. El código sigue en el repositorio, sin
mantenimiento.

### 15.5 Disco liberado

Autorizado por el usuario. Borradas las imágenes de la capa de datos retirada y
los contenedores parados del banco v1 que las retenían (**sin `-v`**: los
volúmenes se conservan):

`apache/hive:4.1.0`, `hadoop-base:3.2.1`, `trinodb/trino:448`, `postgres:14`,
`spark-processor:2.0` y las tres `zone{1,2,3}-spark-spark-processor`.

**29,73 GB → 17,41 GB: 12,32 GB liberados.** La estimación previa de ~23 GB sumaba
los tamaños nominales; el real es menor porque las cuatro imágenes de Spark
compartían capas.

No se borró, y sigue disponible si hace falta:

- **6,84 GB de caché de compilación** de Docker (`docker builder prune`) — casi
  todo de Hadoop/Spark.
- Las imágenes de la comparativa (`opensearch` 2,33 GB, `timescaledb` 2,71 GB,
  `questdb` 227 MB, `clickhouse:24.8` 807 MB): son la **evidencia reproducible**
  del bake-off de §14.2. Borrarlas obligaría a rebajarlo si alguien lo cuestiona.
- Las 12 imágenes `zone{1,2,3}-*-app` del banco v1 (~2,3 GB nominales, casi todo
  capas compartidas con `generic-app:2.0`).
- El almacén de containerd de k3s, que tiene sus propias copias. Vaciarlo
  requiere `sudo` y no se hizo.

### 15.6 Verificación

`k8s/scripts/verificar-e2e.sh` — **22 comprobaciones, 0 fallos** (eran 17;
la sección 9 añade 5). Las nuevas:

- la zona encabeza la clave de partición
- **0** partes que mezclen zonas (si una sola lo hiciera, `DROP PARTITION` por
  arquitectura dejaría de ser seguro y el aislamiento sería ficticio)
- un broker por arquitectura desplegada
- las dos tablas de la capa B existen
- **0** imágenes con etiqueta flotante

**Nota de entorno:** el host se reinició solo a las 00:04 UTC del 2026-08-27
(`Node wandalabs has been rebooted`). Los 12 contenedores de la malla salieron
con código 255 a la vez. **El banco se recuperó entero sin intervención** y las
22 comprobaciones pasan después. Es el segundo reinicio que sobrevive (ver §11);
esta vez sin ningún arreglo manual, porque ya no hay HDFS que reparar.

Un detalle que puede confundir al leer los logos: tras el reinicio el generador
de tráfico reanuda su **reloj simulado** en `night · Multiplier 0.10 · Pool 1`,
así que el ritmo baja a ~10 req/min durante un rato. Es el escenario, no una
avería.

---

## 16. H2a cerrado y segunda arquitectura desplegada (2026-08-31)

### 16.1 T-011 — Chaos Mesh: 75 Mi, no 500

Chaos Mesh **2.8.4** sobre el k3s del banco, con `chaosDaemon.runtime=containerd` y el
socket de k3s (`/run/k3s/containerd/containerd.sock`), y una sola réplica del controlador
—tres en un nodo único es reservar por triplicado—.

| componente | memoria |
|---|--:|
| `chaos-dashboard` | 28 Mi |
| `chaos-controller-manager` | 24 Mi |
| `chaos-dns-server` | 11 Mi |
| `chaos-daemon` | 9 Mi |
| **total** | **72–75 Mi** (8 muestras a 25 s), 5–7m de CPU |

**Se estaba reservando 6,7 veces lo que consume.** La reserva de `capacidad.py` queda en
**128 Mi**, no en 75: la medida es **en reposo**, y durante una inyección activa el
`chaos-daemon` hace trabajo real. Poner 75 sería vender como medido algo que no lo está;
la cifra bajo carga de campaña pertenece a **T-014**.

Las cuatro imágenes vienen con etiqueta fija (`v2.8.4`, `chaos-coredns:v0.2.8`), así que la
comprobación de etiquetas flotantes de §15.3 sigue en 0.

**Con esto se cierra H2a**, que era el único hito en la ruta crítica de todo lo pendiente.

### 16.2 T-029 — el generador de tráfico era peor de lo que decía la deuda

La deuda registrada era el `^zone\d+` del nombre del conf. Al abrirla apareció la otra
mitad, que nadie había anotado:

```python
STATE_ENDPOINTS = {
    State.BROWSING: ("catalog-api", "/products"),   # los nombres de A, a mano
    State.CHECKOUT: ("orders-api",  "/checkout"),
}
```

El generador no estaba atado a la **convención** de la v1: estaba atado a su **topología**.
Una arquitectura sin un `catalog-api` no recibía tráfico, se llamara como se llamara — lo
que hacía imposible §3.4, donde la topología es una variable del experimento.

Las dos mitades, cerradas:

| antes | ahora |
|---|---|
| el nombre del fichero decide qué es una arquitectura | lo decide un **marcador declarativo** `# arquitectura: <ruta>` dentro del conf. Por eso `grafana.conf` convive sin recibir personas. Con `ARQUITECTURAS=a,b` como anulación explícita y el patrón `zoneN` como respaldo v1 |
| un mapa global de endpoints con los nombres de A | cada manifiesto declara su bloque `trafico` (estado de persona → nodo, path). A conserva su reparto histórico; B dirige todo a `edge-api` |

`/zone1/` pasa a `/arq-a/`. **No fractura el histórico**: se comprobó sobre `banco.trazas`
que el prefijo nunca llega a las trazas — el `rewrite` del gateway lo quita antes, y lo que
Envoy registra es `/catalog-api/products`.

### 16.3 T-023 — Arquitectura B, y qué hubo que construir para que fuera B

```
                   +-> inventory-api -+
  gw -> edge-api --+                  +-> ledger-api
                   +-> pricing-api  --+
                          |      |
                          +------+--> catalogo-cache   (shared-state)
```

| | A (cadena) | B (DAG) |
|---|---|---|
| \|V\| / \|E\| | 5 / 3 | 6 / 6 |
| profundidad | 4 | 3 |
| fan-out máx | 1 | **2** |
| fan-in máx | 1 | **2** |
| tipos de arista | `sync-http` | `sync-http`, **`shared-state`** |
| prop. stateful | 0,00 | **0,17** |
| saltos/transacción medidos | **1,609** | **4,03** |

Tres cosas no existían y hubo que construirlas:

1. **Fan-out paralelo con join.** `callDownstream` de `generic-app` era un `for … await`:
   secuencial. Con `DOWNSTREAM_MODE=paralelo` las ramas salen a la vez y el nodo no
   responde hasta la última — la latencia pasa de `sum(hijos)` a `max(hijos)`, y eso se ve
   en la traza sin instrumentar nada. El sorteo de probabilidad se hace **antes** de elegir
   el modo, para que la única variable entre A y B sea la concurrencia.
2. **Arista `shared-state`.** Cliente RESP mínimo sobre `net` en vez del paquete `redis`:
   las únicas operaciones necesarias son GET/SET/INCR, y meter una dependencia npm justo en
   el objeto donde se van a inyectar fallos es código que no controlamos. El acceso **no es
   un salto HTTP y no aparece en el access.log** — a propósito: es un acoplamiento invisible
   en la traza cuyo efecto (contención) sí se ve, que es la forma exacta del *noisy
   neighbor* de Fase 4 y del *gray failure* de `[Huang-2017]`.
3. **Nodo `kind: cache`.** Un Redis por arquitectura, sin persistencia. **No** se comparte el
   `global-redis`: en Fase 4 el cache es blanco de inyección, y compartirlo haría que un
   fallo en B se manifestara en A — el mismo argumento del broker (T-708). Con esto,
   `capacidad.py` deja de ser el único sitio donde el coste de un `cache` es una proyección:
   hay uno real que medir (**T-027**).

**Prueba de regresión de A:** se reescribió también A en el formato de §3.2
(`k8s/arquitecturas/arq-a.json`) y el `values-a.yaml` que genera es **idéntico byte a byte**
al que salía del `zone1.json` de la v1. A no cambió: sigue en **1,609 saltos/transacción**
tras el redespliegue, contra la invariante histórica de 1,608.

**T-016 queda cerrada de paso**: el chart base con sus `values.yaml` por arquitectura ya
existía y funcionaba; solo faltaba marcarlo. `desplegar.sh` y `destruir.sh` pasan a aceptar
N arquitecturas y a descubrirlas por namespace en vez de tenerlas escritas a mano.

### 16.4 Dos invariantes del banco eran invariantes **de la arquitectura A**

Al desplegar B, la verificación falló en dos comprobaciones que llevaban meses en verde.
Ninguna era un defecto del banco: eran **supuestos de topología disfrazados de invariantes**.

| comprobación | qué asumía | por qué se rompió |
|---|---|---|
| **G2** — 0 duplicados sobre (`id_transaccion`, `id_recurso`) | que un servicio aparece como mucho una vez por transacción | Es cierto **solo en un árbol**. En B, `ledger-api` es llamado por `inventory-api` **y** por `pricing-api` en la misma transacción: dos filas con la misma clave que **no son un duplicado**, son dos saltos distintos al mismo destino |
| **G3** — máximo 4 saltos | que 4 = \|V\| de la cadena de A | En B el máximo es 5 |

Esto **corrige la conclusión de T-DUP1**, no la contradice: la identidad de fila que
estableció era correcta para las topologías que existían entonces. La identidad correcta
para una topología arbitraria es **(`id_transaccion`, `id_recurso`, `id_consumer`)** — con
el llamador dentro. Verificado: **0 duplicados en ambas zonas** con esa clave.

Las dos comprobaciones se rehicieron:

- G2 usa la clave con llamador, y la clave vieja se conserva como **invariante de la
  arquitectura A** (prueba de regresión contra el banco v1).
- G3 deja de ser la constante 4 y se **deriva del manifiesto**: el tope es
  `1 + |aristas sync-http|` — 4 para A, 5 para B, calculado en la propia comprobación.

Es material directo para la pregunta **A1** de `12-preguntas-de-orientacion.md`: la unidad
de análisis de Fase 5 no puede definirse sin decidir esto.

### 16.5 ClickHouse tocó su techo — y el diseño funcionó

Con el corpus triplicado (497 813 → **1 506 500** filas) y **dos** vistas materializadas
escribiendo, las consultas doradas empezaron a fallar de forma intermitente:

```
Code: 241. DB::Exception: (total) memory limit exceeded:
would use 487.66 MiB, current RSS: 899.28 MiB, maximum: 900.00 MiB
```

**Esto es el resultado correcto, no una avería.** El techo interno de ClickHouse (900 Mi)
está deliberadamente por debajo del del cgroup (1 056 Mi) precisamente para que el motor
devuelva un error legible con el número exacto en vez de que el kernel lo mate sin dejar
rastro. Es la lección de T-031 aplicada, y es la primera vez que se dispara de verdad: el
banco **detectó su propia falta de holgura** y dijo por qué.

Ampliado a **1 400 Mi internos / 1 792 Mi de cgroup**, y `max_memory_usage` por consulta de
600 a 900 Mi. `requests` **no se toca**: el reposo no ha cambiado (es lo que entra en el
modelo de capacidad); lo que ha crecido es el pico, que es lo que gobierna `limits`. El
número es **provisional**: el pico real seguía recortado por el límite viejo, así que no se
puede derivar todavía por la política de `dimensionamiento-recursos.md` §5. Queda para
**T-033**. Con el techo nuevo, el pico medido por consulta es de 400,65 MiB y el RSS del pod
de 748 Mi durante la verificación completa.

**Defecto colateral, corregido:** el ayudante `CH()` de `verificar-e2e.sh` llevaba
`2>/dev/null`, así que un error del motor se convertía en cadena vacía y la comprobación
fallaba con un `?` sin decir por qué. Justo el modo de fallo silencioso que el banco existe
para evitar. Ahora un error se reporta **como error**, distinto de una aserción incumplida.

### 16.6 Estado medido

`k8s/scripts/verificar-e2e.sh` — **32 comprobaciones, 0 fallos**, tres ejecuciones seguidas.

| | |
|---|--:|
| pods | 8 `arq-a` + 8 `arq-b` + 5 `banco-base` + 4 `chaos-mesh` + 7 sistema |
| memoria: malla A / malla B | 955 Mi / 897 Mi |
| memoria: piso global / Chaos Mesh | 1 227 Mi / 78 Mi |
| nodo | 10 977 Mi (65 %), 1 544m de CPU (19 %) |
| `banco.trazas` | **1 506 468** filas en `a` (936 319 tx, **1,609** saltos/tx) · **125** en `b` (31 tx, **4,032**) |
| disco | 90,49 MiB |
| particiones | 9 de `a` + 1 de `b`, **0 partes que mezclen zonas** |
| margen de presupuesto con A y B | **8 500 Mi** |


---

## 17. Las 12 preguntas están respondidas — y cinco tenían un marco detrás (2026-09-05)

El usuario respondió `12-preguntas-de-orientacion.md` y marcó cinco (**A2, B2, B3, D1, D2**) como
«requieren profundización y un marco conceptual». Ese marco es
**`13-marco-conceptual-complejidad-y-ventaneo.md`** (página:
https://claude.ai/code/artifact/cb9f055d-1d22-43c8-ba8f-ff47b1b277aa), construido sobre medición,
no sobre teoría: 3 221 118 filas y 461 h de corpus con A y B desplegadas.

### 17.1 `saltos_esperados` es declarable, con 0,05 % de error

La fórmula ingenua daba 1,76 contra 1,608 medidos y por eso la métrica parecía «solo medible». El
desfase entero se explica con dos cosas que **también están declaradas**: la mezcla de entrada del
bloque `trafico` (en A solo el 91,5 % entra por `catalog-api`) y el **factor de supervivencia** —un
nodo que responde 5xx nunca llama aguas abajo, y su tasa de error es función del `scenario`: 0,95
para NORMAL/DEGRADED/BURSTY, **0,50 para CHAOS**. Con `filas(v) = 1 + Σ s(v)·p(v→w)·filas(w)`:

| | predicho del manifiesto | medido | error |
|---|---|---|---|
| arq-a | **1,609** | 1,608 | 0,06 % |
| arq-b | **3,803** | 3,801 | 0,04 % |

Las 7 aristas coinciden dentro del 0,4 %. La más nítida: `payments → auth`, declarada 0,80,
predicha 0,4000 por ser CHAOS, realizada **0,4005**.

**Consecuencia:** T-035 se parte en dos —`saltos_esperados` en el vector declarado y
`brecha_saltos` como estadístico del Eje 2— y la brecha adquiere un cero significativo: pasa de ser
el error del modelo a ser *todo lo que ocurre y no está declarado*.

### 17.2 `capacidad.py` son dos máquinas, y hay que separarlas

Presupuesto (¿cabe?) y vector de complejidad (¿cuán compleja?) solo comparten el manifiesto de
entrada. T-018 empieza por extraer la segunda a su propio módulo. De paso, el modelo hace visible
que **el broker de una arquitectura (656 Mi) cuesta más que la arquitectura entera (576 Mi)**.

### 17.3 Un costo unitario no es un RSS en reposo

`stateless-service` 50–63 Mi medidos contra 128 declarados; `gateway` 2–3 contra 32; `cache` 4
contra 32. **Actuar sobre eso sería reescribir T-031 a propósito** (Grafana con el límite corto no
murió: quemó 2 219m de CPU en GC continuo). El `cache` es el caso claro: hoy guarda **1 clave** y
1,04 MB, pero su `maxmemory` es 24 MB y cuando Fase 4 lo use como blanco de *noisy neighbor* los
32 Mi proyectados pueden quedarse **cortos**. T-027 lleva ahora protocolo explícito.

### 17.4 La ventana está apretada por los dos lados, y la cota inferior depende de la topología

Con W=30 s, `a/auth-api` **no tiene ninguna fila en el 38 % de las ventanas** y su p05 es 1 —
mientras el banco no para nunca (las 2 881 ventanas del periodo tienen tráfico). En B, el fan-out
con p=1,00 deja los cuatro servicios entre 88 % y 90 % de cobertura. **La misma ventana es holgada
para B y está rota para A**, lo que confunde el eje de complejidad con la adecuación de muestreo.
Por arriba, W=300 s impone ~225 s de retardo de detección a cualquier modelo. Abre T-038.

### 17.5 La partición es de tres vías, no de dos

Como el entrenamiento es no supervisado sobre `NORMAL`, ningún fallo puede filtrarse a train — el
riesgo que vigilaba la recomendación original no existe aquí. Los reales son el **solapamiento en
el corte** (purga de ancho W, no s), el **régimen de tasa** y la **calibración del umbral**.
`banco.datasets.particion` necesita el valor `calibracion`. Abre T-039.

### 17.6 Dos confirmaciones incidentales

- **El *join* paralelo de B es real y visible sin instrumentar nada:** `edge-api` mide 3 232 ms
  ≈ max(309, 3 196) + 36 ms propios, no la suma 3 505 ms. Sobre 317 491 peticiones.
- **La arista `shared-state` sigue invisible en trazas con efecto visible:** su contador va por
  287 336 y nunca aparece en el `access.log`. Es el sustrato del *noisy neighbor* de Fase 4.

### 17.7 Qué queda pendiente de las respuestas ya dadas

- **A1** — el usuario pidió verificar que el `id_recurso` del consumidor viaje en las llamadas y
  **añadir un `id_correlation` propagado** consumidor → servicio. Es trabajo de código, no resuelto
  aquí.
- **B1** — 3 pilotos, pero con un requisito nuevo: **aislamiento de recursos entre arquitecturas**,
  con límites de CPU y memoria que impidan que la saturación de una contamine a las demás. Es la
  misma preocupación que §17.3: un límite mal puesto degrada, y una degradación es indistinguible
  de un fallo inyectado.
- **E1** — sí a Prometheus, con la idea de enriquecer después las trazas con saturación por pod.
- **C3** — sin `consumer-test` por arquitectura: verificar que las trazas emitidas por los clientes
  simulados igualan a las almacenadas.


---

## 18. Cuatro precisiones del usuario (2026-09-05) — dos son de diseño, no de preferencia

### 18.1 El corpus actual se descarta; se repuebla desde cero

Las 3 221 118 filas capturadas **no se usarán**. No hay ninguna tarea que se deshaga por esto
—ninguna era «capturar datos»— pero sí caducan tres cosas: la invariante de regresión de
**1,608 saltos/tx** de T-022, las tasas de error medidas (5 % / 50 %) y las cifras de cobertura por
ventana del doc 13 §II.2. **El método del doc 13 sobrevive entero; los números pasan a ser
histórico.** Consecuencia de secuenciación: se repuebla **una sola vez**, después de T-038 (tasa),
de §18.2 (escenarios fuera) y de §18.3 (ciclos), no antes.

### 18.2 Un componente NO tendrá estado uniforme — los escenarios salen del manifiesto

Precisión del requisito no negociable de Fase 4 §0 (*«las fallas … se generen a partir de
comportamientos parametrizables de CPU, memoria, I/O y red»*): **un componente individual no se
define con un estado uniforme** (`NORMAL`, `DEGRADED`, `BURSTY`, `CHAOS`). Eso retira del diseño:

- el campo `scenario` de cada nodo en `arq-a.json` / `arq-b.json` y en el chart;
- `behaviorMiddleware` de `generic-app` (`setTimeout` + `Math.random() < ERROR_RATE`) como
  mecanismo de referencia — sobrevive solo como *fallback* de desarrollo, como ya decía Fase 4 §0;
- las constantes `ERROR_RATE = 0.05` y el override `CHAOS = 0.5`.

Lo sustituye un **perfil de trabajo por recurso** declarado por nodo (cuánto CPU/memoria/I-O/red
consume realmente una petición) más las campañas de Chaos Mesh de Fase 4 (L1/L2) y la lógica de
estado de L3.

> **Efecto sobre el doc 13 §I.4, que hay que corregir explícitamente.** El factor de supervivencia
> `s(v)` del modelo de `saltos_esperados` se derivaba del `scenario`. Sin escenarios, `s(v) = 1` en
> ausencia de fallo inyectado y el modelo **se simplifica**: `arq-a` pasa de 1,609 a **1,736** y
> `arq-b` de 3,803 a **4,000**, puramente topológicos. La estructura de la fórmula y su validación
> empírica (0,05 % de error sobre 3,2 M de filas) siguen en pie: lo que cambia es de dónde sale un
> término. **El instrumento mejora**: con la línea base en `s = 1`, el 100 % de `brecha_saltos`
> queda atribuible a los comportamientos de recurso inyectados, en vez de mezclarse con un ruido de
> fábrica del 5 %.

**Coste real que hay que decir:** hoy toda la señal de latencia del banco viene de los escenarios
(`pricing-api` mide 3 196 ms *porque* está marcado `DEGRADED`). Al retirarlos, la latencia tiene que
emerger de trabajo real. Es la pieza de ingeniería más grande que queda abierta en Fase 2.

### 18.3 Ventanas a escala de sistema IT real: hora, jornada, día, semana

El barrido de 30 s / 60 s / 300 s del doc 13 §II.2 es correcto **para la comparativa entre
modelos**, pero insuficiente como banco: un sistema real lleva **tendencias y ciclos** y los modelos
deben detectar la salida del comportamiento normal, no solo un pico.

**Lo que ya existe y estaba sin documentar aquí:** el generador corre con `MODES=personas,temporal`
y un `TemporalEngine` con `DAILY_CURVE` de 8 puntos (noche 0,1 → pico de mediodía 1,0 → declive
0,3) y `TIME_ACCELERATION=300` — **300 s reales por hora simulada**, o sea *un día simulado cada
2 h de reloj*. El ciclo diario ya está vivo en el tráfico.

**Lo que falta:** (a) no hay **ciclo semanal** (la curva es `% 24`); (b) no está decidida la **base
de tiempo de las ventanas** — con aceleración 300, una ventana de «1 hora real» son 12 horas
simuladas. Lo que importa no es la unidad absoluta sino **la razón ventana/periodo del ciclo**, y
esa razón hay que fijarla explícitamente. A favor de mantener la aceleración: una semana completa
de ciclos cabe en **14 h de reloj** en vez de 7 días.

### 18.4 Una cuarta arquitectura, más compleja que las tres

**Arquitectura D**, por encima de A/B/C en el vector. Cabe: el modelo da margen para **7
arquitecturas más** de 4 nodos con el presupuesto actual. Se suma el requisito de B1 —aislamiento
de recursos por arquitectura, con límites que impidan que la saturación de una contamine a las
demás—, que con cuatro topologías deja de ser opcional.


---

## 19. D-2.3 — El motor de comportamiento que sustituye a los escenarios (2026-09-05)

Cierra la pieza que §18.2 dejaba abierta. **Decidido con el usuario en esta sesión.**

### 19.1 Lo acordado

| | Decisión |
|---|---|
| **Motor** | **M1 — trabajo real.** La app ejecuta carga real; la latencia es consecuencia, no configuración. Chaos Mesh actúa reduciendo capacidad efectiva hasta que el pod satura y encola. `M2` (modelo de cola) queda como *fallback* de desarrollo |
| **Declaración** | **Opción (b): peso adimensional por nodo.** El manifiesto **no** declara uso de CPU. Cada nodo declara **su umbral** y **la media de su distribución de uso**. La carga por petición se sortea de una **normal** |
| **Umbrales** | **Los dos**: el `limits.cpu` del cgroup (capacidad física) **y** un límite interno de peticiones en vuelo (política de protección). Ver §19.2 |
| **Recursos** | CPU + memoria + **red, también con distribución normal**. I/O aplazada (declarada en el esquema, sin implementar) |
| **Métricas** | **Prometheus con configuración dinámica**, no sondeo de `metrics-server`. Las etiquetas `arquitectura` / `nodo` / `kind` ya existen en todos los pods: `kubernetes_sd_configs` + relabeling descubre solo las arquitecturas que se comparan y los pods que se agregan o eliminan |
| **Cruce métricas × trazas** | **No viaja dentro de la traza.** Se ingesta como flujo aparte etiquetado con `id_recurso`. La pertinencia de cruzarlo por intervalos se revisa **cuando el banco esté funcionando**, no ahora |
| **Presupuesto** | **Cada arquitectura con un presupuesto total** cuya suma no pueda saturar el nodo. Resuelve la tensión entre el aislamiento que pide B1 y la contención que necesita Fase 4, sin fijación de CPU |
| **Sesgo** | Se **mide** la asimetría de la latencia en el valle y en el pico del ciclo diario. Si en el valle sale ~0, es un hallazgo que se reporta |

### 19.2 Los dos umbrales no son alternativas: lo que importa es su posición relativa

- **cgroup (`limits.cpu`)** — capacidad física. El kernel estrangula, no rechaza; la latencia sube de forma continua. Es lo que hace que `StressChaos` funcione de verdad.
- **`max_en_vuelo`** — política de protección. Rechaza rápido con 503 (*load shedding*).

Tres regímenes según dónde quede uno respecto al otro:

| Régimen | Qué ocurre | Firma en la serie |
|---|---|---|
| Interno **antes** del cgroup | Rechaza con CPU de sobra | error ↑, **latencia plana o a la baja** (los rechazos son rápidos), p95 no se mueve |
| cgroup **muy antes** del interno | Cola sin límite, sin contrapresión | latencia ↑↑, y el error aparece **en el llamador**, no en el pod. El pod se ve sano en su propia tasa de error → ***gray failure*** `[Huang-2017]` |
| Interno **justo por encima del codo** | Absorbe ráfagas, rechaza solo cuando esperar deja de servir | **línea base sana** |

**Consecuencia de diseño:** el tercero es la línea base y **los otros dos se convierten en dos fallos inyectables que no necesitan mecanismo nuevo** — basta mover un umbral, y cada uno deja una firma distinta. Tener ambos umbrales no es redundancia: es un generador de fallos.

`max_en_vuelo` **no se calcula con una fórmula, se calibra**: barrer la tasa, localizar el codo (donde el p95 empieza a subir de forma superlineal) y fijarlo justo por encima. Misma disciplina que T-027.

### 19.3 Una tasa de error de línea base **cero rompe el experimento**

Si en `NORMAL` la tasa de error es exactamente 0, cualquier fallo la sube de 0 a >0 y **un solo umbral sobre una sola columna detecta todo**: los cuatro modelos puntúan igual y la comparación pierde poder discriminante. Es la misma clase de problema que `[Wu-2021-Benchmark]` advierte para *ground truth* sintético. **Una línea base con error no nulo y fluctuante es un requisito, no un defecto.**

De dónde sale sin declarar una constante: **de la cola de la normal contra el umbral**. Con σ > 0 y `max_en_vuelo` justo sobre el codo, alguna ráfaga lo cruza. La tasa resultante es función de ρ y σ, así que **es casi cero de noche y de un pequeño porcentaje en el pico** — varía con el ciclo diario, que es justo el comportamiento cíclico que los modelos deben aprender.

Calibración: fijar `max_en_vuelo` para que la tasa de error de línea base **en el pico** caiga en una banda objetivo (propuesta: 0,5–2 %), medida y registrada, nunca declarada como probabilidad.

### 19.5 Inventario de los siete mecanismos de error

**Página:** https://claude.ai/code/artifact/e8a65c53-1e15-4f7f-863c-8e7a3eba9463
(fuente en `artefactos-fase3/mecanismos-de-error.html`)

| | Mecanismo | Estado real en el código |
|---|---|---|
| **A** | Shedding por saturación | **ausente** — no hay ningún límite de concurrencia |
| **B** | Timeout del llamador | **parcial** — `index.js:82` tiene `AbortSignal.timeout(5000)`, pero fijo en código y sin consecuencia |
| **C** | Deadline propio | **ausente** |
| **D** | Propagación de dependencia | **ausente — se había dado por implementado** |
| **E** | OOM contra `limits.memory` | **media hecha** — el límite existe (`values.yaml:56`, 96 Mi), nada consume memoria |
| **F** | Chaos Mesh | **instalado desde el 2026-08-31, cero experimentos ejecutados** |
| **G** | Estado de aplicación (L3) | **vestigial** — solo `/api/error`, que el generador nunca llama |
| **4xx** | Peticiones malformadas del cliente | **ausente** — `pct_4xx` = 0,00 en los ocho servicios |

> **Corrección: D no está implementado, y su ausencia explica una anomalía del corpus.**
> `unaLlamada()` captura el fallo del hijo, pero la ruta hace `res.json({...})` sin mirarlo
> (`index.js:231`): el servicio responde **200 OK con el fallo enterrado en el cuerpo**. Prueba
> medida sobre 2 014 129 filas: las tasas de 5xx de la arquitectura A son **planas** —
> catalog 5,00 %, orders 4,97 %— cuando `orders-api` llama a un `payments-api` que falla el
> **49,94 %**. No hereda nada.
>
> Consecuencia doble: (1) ***cascading propagation*** —Prioridad 1 y eje de la hipótesis de GDN—
> **no tiene mecanismo**; (2) el banco lleva meses produciendo ***gray failure* por accidente**, y
> eso contaminaría el ground truth de cualquier campaña.

**Dos hallazgos del inventario:**

- **`HTTPChaos` cierra R-1.** Entre los 23 CRDs registrados hay uno que aborta o retrasa **por
  path**, así que *partial failure por endpoint* se inyecta sin necesidad de declarar coste por
  endpoint en la app. El riesgo R-1 tiene salida. También hay `TimeChaos` (clock skew), un fallo
  que ni siquiera está en la taxonomía de Fase 4 §3.
- **La política de propagación es la variable interesante**, no el hecho de propagar. `estricta` /
  `parcial` / `tolerante` por nodo. La `parcial` produce un *gray failure* **declarado**: el
  `status_response` dice 200 y el `resp_body_size` cae — un modelo que solo mire la tasa de error
  no lo ve y uno que mire el tamaño de respuesta sí. Eso discrimina entre modelos.

**Orden acordado (1–6 antes de repoblar, 7–8 ya son campaña):** D → A + núcleo de carga +
`limits.cpu` → C y B por arista → 4xx del generador → residente de memoria → calibración
(codo, banda 0,5–2 %, sesgo en valle y pico) → descriptor de campaña T-210 → Byzantine y drift.

### 19.4 Riesgos abiertos que se registran, no se resuelven ahora

- **R-1 · Diferenciación por endpoint.** Sin coste por endpoint, todos los endpoints de un servicio sacan de la misma distribución y solo se diferencian por sus llamadas aguas abajo. Deja sin mecanismo natural el *partial failure por endpoint* (Prioridad 2) y vuelve casi degenerada la **Granularidad B** de Fase 5. Decisión del usuario: **evaluarlo y tenerlo como riesgo a resolver**, no cerrarlo ahora.
- **R-2 · El desfase entre pods de las métricas.** `metrics-server` da ~15 s sin alinear entre pods (medido: 9 s de desfase entre tres pods del mismo namespace). Prometheus con scrape alineado lo reduce, no lo elimina. Afecta a GDN, que quiere rasgos por nodo correlacionados.
- **R-3 · `id_recurso` no coincide con la etiqueta `nodo`.** La traza dice `pricing-api-1`; la etiqueta del pod dice `pricing-api`. Si no se reconcilia al montar la ingesta, el cruce métricas × trazas falla en silencio más adelante.
- **R-4 · La atribución del error se desplaza.** Con el cgroup como único mecanismo, un pod saturado no devuelve error: se pone lento y el error aparece como *timeout* en el llamador. Cambia dónde se registra el 5xx respecto al banco actual.


---

## 20. D-2.3 implementado: los escenarios ya no existen (2026-09-05)

Ejecutados los **pasos 1–6** del orden acordado en §19.5. Los pasos 7 y 8 quedan anotados como
**T-215** y **T-216** en el checklist de Fase 4.

### 20.1 Qué cambió en el código

| fichero | cambio |
|---|---|
| `generic-app/index.js` | reescrito (210 → 445 líneas). Fuera `SCENARIO`, `ERROR_RATE`, `LATENCY_*` y `behaviorMiddleware`. Dentro los mecanismos **A** (shedding con cabecera `X-Shed`), **B** (timeout por arista), **C** (deadline propio), **D** (política de propagación) y **E** (residente). Más `/api/estado` para la calibración |
| `10-malla.yaml` | 12 variables de entorno nuevas; **`limits.cpu` deja de omitirse** |
| `values.yaml` | bloque `motor:` con los defectos del banco; `limCpu: 200m` |
| `manifiesto-a-values.py` | traduce `carga`/`umbral`/`memoria`/`red` y `timeout_ms` por arista; **rechaza `scenario` con un error explícito** que dice qué poner en su lugar |
| `arq-a.json`, `arq-b.json` | perfil de recurso por nodo; `edge-api` con política `parcial` |
| `traffic_generator.py` | `TASA_MALFORMADAS` (mecanismo 4xx) |
| `verificar-e2e.sh` | 32 → **39 comprobaciones**, sección 11 nueva |

**La pieza que hace que funcione:** el trabajo se parte en rebanadas de 2 ms cediendo el bucle de
eventos entre ellas. Sin eso una petición CPU-bound bloquea el proceso entero, `enVuelo` no cuenta
y las sondas no responden. Verificado en local: **4 peticiones concurrentes de 20 ms tardan 80 ms**
— compiten de verdad por el único hilo de Node.

### 20.2 Los mecanismos, verificados sobre el clúster

**D — propagación.** Con `ledger-api` a 0 réplicas: `inventory-api` (política `estricta`) devolvió
503 en **16 de 25** peticiones — la arista tiene probabilidad 0,6, así que propaga *solo* cuando
hubo llamada fallida. `edge-api` (política `parcial`) devolvió **`200 · 372 B`** sano y
**`200 · 30 B` con `X-Degradado: 1`** degradado: el código de estado miente y `resp_body_size` no.
Gray failure declarado, funcionando.

**A — shedding.** Ráfaga de 150 concurrentes contra `pricing-api`: 122 × `503 X-Shed:1`,
27 × `503` por deadline, 1 × 200. Las tres causas de 503 quedan distinguibles en la traza.

**El motor entero.** La latencia sigue a *trabajo declarado / capacidad declarada*, sin ninguna
etiqueta: `pricing-api` (carga 2,5 · 150m) mide 332 ms contra los 46 ms de `inventory-api`
(0,8 · 200m) — factor 7 que sale de 3,1× más trabajo contra 0,75× de capacidad. Y
`resp_body_size` pasa de casi constante a **423 valores distintos**.

### 20.3 El modelo de saltos sobrevive a la retirada de los escenarios

Predicho en §18.2 al quitar el factor de supervivencia, medido con el motor nuevo:

| | predicho (s = 1) | medido | error |
|---|---|---|---|
| arq-a | 1,736 | **1,72** | −0,9 % |
| arq-b | 4,000 | **3,97** | −0,75 % |

### 20.4 T-214 (calibración): el banco estaba en el régimen enfermo

El barrido de concurrencia contra `pricing-api` con `MAX_EN_VUELO = 28`:

| concurrencia | p50 | p95 | 2xx | shed | deadline |
|---|---|---|---|---|---|
| 1 | 397 | 588 | 4 | 0 | 0 |
| 4 | 1 688 | 2 969 | 16 | 0 | 0 |
| 8 | 3 206 | 3 975 | 22 | 0 | **10** |
| 24 | 3 881 | 4 488 | 1 | 2 | **93** |

**El codo está en concurrencia ~4 y el límite estaba en 28**: el deadline vencía mucho antes de
que el shedding actuara. Es el **régimen 2 de §19.2** —cola sin límite, sin contrapresión—, y el
banco llevaba así desde el despliegue.

Recalibrado con `en_vuelo = 0,43 · deadline / tiempo_de_servicio` (el factor sale de la medida;
el tiempo de servicio, del manifiesto: `carga · unidad / limits.cpu`):

| nodo | servicio | en_vuelo |
|---|---|---|
| catalog-api | 60 ms | 32 → 29 |
| orders-api | 105 ms | 32 → 16 |
| **payments-api** | 275 ms | 24 → **5** |
| auth-api | 52 ms | 32 → 33 |
| edge-api | 68 ms | 32 → 25 |
| inventory-api | 60 ms | 32 → 29 |
| **pricing-api** | 250 ms | 28 → **6** |
| ledger-api | 45 ms | 32 → 38 |

Tras recalibrar, el mismo barrido: **cero deadlines a cualquier concurrencia** y el p95 acotado en
~1 500 ms en vez de 4 488. Fallan las mismas peticiones, pero **fallan rápido, con la latencia
acotada y la causa bien atribuida**. El p50 cae a ~100 ms: la **latencia bimodal** que es la firma
del shedding.

> **Provisional, y hay que decirlo:** el factor 0,43 sale de **una** medición extrapolada a ocho
> nodos. Barrer cada nodo es el resto de T-214.

**Lo que la calibración NO pudo cerrar:** la banda objetivo de 0,5–2 % de error de línea base en el
pico. La utilización medida en el pico es `pricing-api` **ρ ≈ 0,59** (concurrencia media 3,55 sobre
un límite de 6) y **los otros siete por debajo de 0,2**. Solo el cuello de botella producirá
shedding; el resto nunca. Para que la banda se alcance hace falta **subir la tasa (T-038)** — que
es la misma tarea que Fase 5 ya pedía por número de muestras por ventana. **T-214 y T-038 son la
misma calibración vista desde dos lados.**

### 20.5 Verificación de punta a punta

**39 comprobaciones, 0 fallos** sobre corpus vaciado y repoblado con el motor nuevo y los umbrales
calibrados (sim 07:06, ciclo en rampa, multiplicador 0,52):

| | arq-a | arq-b |
|---|---|---|
| filas / transacciones | 963 / 573 | 1 716 / 437 |
| **saltos/transacción medido** | **1,681** | **3,927** |
| predicho del manifiesto (`s = 1`, mezcla de entrada real 0,892/0,056/0,052) | 1,728 | 4,000 |
| desvío | −2,7 % (≈1,1 σ con n=573) | −1,8 % (≈1,5 σ con n=437) |
| 5xx | 0 % | 0 % |
| **4xx** | **0,73 %** | **0,12 %** |
| transacciones de b con las dos ramas | — | **99–100 %** |
| valores distintos de `resp_body_size` | — | **328** |

Los dos desvíos de saltos caen dentro del error de muestreo. La tasa de 5xx en 0 es **lo esperado
antes de T-038**: ningún nodo salvo `pricing-api` se acerca al codo a la tasa actual.

> **Corrección al propio `verificar-e2e.sh`.** La comprobación de 4xx miraba una ventana de 30
> minutos y **falló una vez por falta de datos, no por defecto**: en el valle del ciclo, al 1 % de
> malformadas sobre ~130 entradas, sacar cero tiene un 27 % de probabilidad. Pasa a mirar el corpus
> completo — su propósito es confirmar que el mecanismo está vivo, no medir su tasa. Un fallo por
> escasez de datos indistinguible de un fallo real es exactamente la clase de silencio que este
> banco existe para evitar.

**Hallazgo que refuerza T-038:** en el valle del ciclo el banco **no produce ni volumen para
verificarse a sí mismo** — 232 filas en once minutos. Es la misma escasez que el doc 13 §II.2 ya
había medido por otro camino.

### 20.5 Dos límites del host que aparecieron

- **`fs.inotify.max_user_instances = 128`** (el defecto). Durante el rollout, Fluent Bit reinició
  3 veces por pod con `Too many open files`: los pods viejos y los nuevos coexisten y duplican las
  instancias. Se recuperó solo, pero con una tercera y cuarta arquitectura va a doler. Subirlo
  requiere root.
- **`main-api-gateway` murió por OOM** al lanzar 120 `curl` desde dentro (`limMem: 64Mi`). No es un
  defecto —ese pod no está para generar carga— pero descarta usarlo como punto de prueba, y es un
  dato para T-014.

### 20.6 Estado del reloj y del corpus

`TIME_ACCELERATION` se bajó a 60 durante la verificación y **se restauró a 300**: a 300 hay 20
muestras de `metrics-server` por hora simulada y a 60 solo 4. La cifra definitiva es **T-213**.
El corpus se vació con `TRUNCATE` (§18.1) y vuelve a acumular con el motor nuevo y los umbrales
calibrados.


---

*Actualizar este archivo al cerrar cada tarea · Versión del plan: 0.14.0*

---

## 21. El repositorio se parte en dos bancos (2026-09-09)

**Todas las rutas de este fichero y de los artefactos anteriores al 2026-09-09 hay que leerlas
con prefijo.** `zona-deploy/…`, `trino-sql/…`, `tests/mock-client/…`, `monitoring/…` viven bajo
**`banco-v1/`**. `k8s/…`, `tools/…`, `capa-datos/…` viven bajo **`banco-v2/`**.

Dos ficheros se movieron además de directorio, porque estaban en el árbol equivocado:

| antes | ahora | por qué |
|---|---|---|
| `zona-deploy/server-mesh/apps/generic-app/` | `banco-v2/apps/generic-app/` | El motor del banco v2 vivía dentro de la infraestructura Compose del v1 |
| `tests/mock-client/` | `banco-v2/trafico/` | No es una prueba: es un componente del banco |

Los comandos de §4 pasan a llevar el prefijo `banco-v2/`:

```
sudo banco-v2/k8s/scripts/importar-imagenes.sh
banco-v2/k8s/scripts/desplegar.sh a b
banco-v2/k8s/scripts/verificar-e2e.sh
```

**Un defecto que la mudanza sacó a la luz.** `40-gateway-observabilidad.yaml` monta los
manifiestos de arquitectura con un `hostPath` **absoluto**. Mover `k8s/` lo rompía: el pod
seguía vivo por el inodo, pero cualquier reinicio habría fallado. Corregido y verificado
reiniciando el generador, que volvió a descubrir las dos arquitecturas. Queda como **E-6** en
`15-registro-abierto.md`: mientras la ruta sea absoluta, el repositorio no puede moverse de
sitio ni desplegarse en otra máquina.

**Verificación tras la mudanza: `verificar-e2e.sh` → 39 comprobaciones, 0 fallos.**

El corpus **no se tocó**: 2 565 153 filas, tres días continuos, el banco corriendo durante toda
la reestructuración.

Ver `14-evaluacion-por-fase.md` (avance por fase y relectura del plan) y
`15-registro-abierto.md` (decisiones, errores, mejoras).

---

## 22. Sesión de corrección: ocho defectos cerrados, Fase 5 arranca y Fase 6 tiene su primer panel (2026-09-09)

Prioridades fijadas por el usuario para esta sesión: **(1)** corregir los errores del banco,
**(2)** acelerar Fase 6 con al menos un panel de vista general por arquitectura, **(3)** acelerar
Fase 5 para verificar cómo se generan las series. Las tres, hechas.

### 22.1 Los defectos corregidos, y lo que enseñó cada uno

| # | qué era | causa raíz | estado |
|---|---|---|---|
| **E-1** | `endpoint` con 9 212 valores, 9 196 basura | un `uuid4()` por petición malformada | ✅ conjunto fijo de 4 rutas |
| **E-2** | los tres `503` indistinguibles en la traza | no había columna que los separara | ✅ `causa_error`, 19ª columna |
| **E-3** | el catálogo de Fase 5 no veía la falla gris | definía error como `≥ 500`; el mecanismo D responde 200 | ✅ `tasa_degradado` + `resp_bytes_cv` |
| **E-4** | `tipo_operacion` constante, `query_params` 100 % NULL | el generador solo emitía `GET` sin parámetros | ✅ `POST /checkout` con cuerpo + *query string* |
| **E-5** | `broker-0` al 93 % del límite, 25 OOMKill | **`-Xmx1G -Xms1G` dentro de un cgroup de 656 Mi** | ✅ `-Xmx320m`; medido después: 506 Mi (77 %) |
| **E-6** | `hostPath` con la ruta absoluta del repositorio | el clúster sabía dónde vivía el repo | ✅ ConfigMap generado en el despliegue |
| **E-10** | saltos/transacción sobre 15 min, número no citable | ventana corta sobre una propiedad de la topología | ✅ 24 h + el n que lo sostiene |
| **E-7** | `fs.inotify.max_user_instances = 128` | valor por defecto del kernel | ⏳ `preparar-host.sh` escrito, requiere `sudo` |

**E-5 es el hallazgo de la sesión.** El defecto no era el límite del contenedor: era que
`kafka-server-start.sh:29` arranca la JVM con `-Xmx1G -Xms1G` cuando `KAFKA_HEAP_OPTS` no está
puesta. El heap **declarado** era 1,56× el límite del cgroup, así que la JVM no tenía ninguna
razón para recolectar antes de los 1 024 Mi y chocaba con el kernel primero. Subir el límite
habría escondido el defecto, no arreglado: la política correcta es la que ya aplica ClickHouse
en `limites.xml` — **un techo interno por debajo del externo**, para que el motor gestione su
propia presión en vez de que el kernel lo mate sin dejar rastro. Es T-031 por tercera vez.

**Un defecto colateral, encontrado al desplegar:** `helm` no hereda el kubeconfig de k3s como sí
hace `kubectl`, y fallaba con «Kubernetes cluster unreachable» **después** de haber aplicado ya
el piso global — un despliegue a medias. `desplegar.sh` fija `KUBECONFIG` si no viene puesta.

### 22.2 Fase 6 — panel 6.1, provisionado y verificado contra el datasource

`tools/paneles/generar-paneles.py` → `k8s/paneles/*.json` → ConfigMap → Grafana en **solo
lectura** (`allowUiUpdates: false`). El JSON se escribe, no se exporta de la UI: un dashboard
editado a mano vive en el PVC y no es reproducible.

Trece paneles: los cuatro *golden signals* de `[Beyer-2016-SRE]` con percentiles (p50/p95/p99) y
5xx/4xx separados —las dos casillas que el checklist de Fase 6 pedía—, más dos que este banco
necesita y un dashboard operativo corriente no tiene: **la causa del error** apilada por
mecanismo (posible solo desde E-2) y **la falla gris** vista como caída del p05 del tamaño de
respuesta. Cierra con la tabla de **aristas**, que es la granularidad C dibujada en vivo.

El selector de arquitectura se puebla de `SELECT DISTINCT zona FROM banco.trazas`: desplegar una
arquitectura nueva la hace aparecer sola. Las seis consultas se verificaron **por la API de
Grafana**, no por inspección: `/api/ds/query` devuelve 57 puntos de serie y las tablas resuelven.

### 22.3 Fase 5 — el job de ventaneo existe, y lo primero que midió refuta a T-038

`tools/ventaneo/` — `catalogo.py` (19 estadísticos, cada uno con el mecanismo de Fase 4 que lo
justifica; sin ese campo un estadístico no entra) y `ventanear.py`, parametrizado en los tres
ejes. Ventanas solapadas **sin autojoin**: con `W = k·s` cada fila pertenece a exactamente `k`
ventanas, y se replica con `ARRAY JOIN range(k)` en un solo barrido.

Ocho datasets generados, catalogados en `banco.datasets`, 124 716 filas en `banco.series`.
Granularidad A y C funcionan. La C reproduce **exactamente las 11 aristas de los manifiestos** —
pero solo tras normalizar el exterior: `source_service` lleva el id de sesión y tiene **215 955
valores distintos de 215 961** (E-16, la misma patología que E-1 en otra columna).

**Lo que midió, y cambia una tarea del plan.** T-038 exige subir la tasa de tráfico antes de
generar ningún dataset, con «p05 ≥ 20 filas por ventana». Medido: el criterio global falla en 5
de 6 casos del barrido — pero **condicionado a la fase del ciclo**, se cumple en la fase activa
en 5 de 6 (arq-a a W=300 s da p05 = 39; arq-b a W=60 s da 76). Lo que falla es el valle, por
diseño. **Subir la tasa no hace falta y sería contraproducente:** el valle es donde los
detectores producen falsos positivos. T-038 hay que reescribirla como criterio condicionado, que
es la respuesta que el usuario dio a D-B. Detalle en `15-registro-abierto.md §4.1`.

### 22.4 La frontera del corpus (E-17)

Cinco columnas cambian de régimen hoy: `endpoint`, `tipo_operacion`, `query_params`,
`causa_error` y la base de tiempo. **Las 2,6 M de filas anteriores no son homogéneas con las
posteriores.** Ningún dataset de Fase 5 debe cruzar el 2026-09-09; los ocho de hoy son
exploratorios y están anotados como tales.

### 22.5 Verificación final: 49 comprobaciones, 0 fallos

El usuario ejecutó los tres pasos de root a las 05:57. `inotify` a 1 024 (E-7 cerrada), imágenes
importadas, malla reiniciada. **`verificar-e2e.sh`: 49 OK, 0 fallos.**

Medido sobre 14 042 filas posteriores al reinicio:

| | antes | después |
|---|---|---|
| `endpoint` distintos | 9 212 (9 196 basura) | **18**, y las 4 rutas malformadas se repiten y agregan |
| `causa_error` | no existía | `shed` (25 × 503) · `degradado` (30 × **200**) |
| `tipo_operacion` | 1 valor | 2 |
| `query_params` | 100 % `NULL` | 2 263 filas con parámetros |
| `broker-0` | 612 Mi / 656 (93 %), 25 OOMKill | **445 Mi (68 %), 0 reinicios** |

**Un susto que no lo era, y conviene dejarlo escrito.** Al reiniciar, el tráfico cayó de 1 827 a
16 filas por 2 minutos — un factor de 100. No era una avería: el generador reinicia su reloj
simulado y arranca en **lunes 00:00**, el fondo del valle, con multiplicador 0,11 y pool de una
persona. La rampa se observó completa (0,11 → 0,69 → pico) y el volumen la siguió (28 → 1 273
filas/2 min). Es el mismo modo de confusión que registra §22.3 sobre T-038: **con
`TIME_ACCELERATION = 150` cualquier medición de menos de una hora de reloj está tomada en un
punto concreto del ciclo, no en «el banco»**, y hay que decir en cuál.

### 22.6 Los dos mecanismos, separados por primera vez en la serie

Ventaneo sobre corpus **posterior a la frontera** (`b-A-W60-postfrontera`, W=60 s, fase activa):

| entidad | `tasa_shed` máx | `tasa_degradado` máx | p95 |
|---|---|---|---|
| `pricing-api` | **5,65 %** | 0 % | 908 ms |
| `edge-api` | 0 % | **5,28 %** | 964 ms |
| `inventory-api` | 0 % | 0 % | 92 ms |
| `ledger-api` | 0 % | 0 % | 24 ms |

Ahí está el mecanismo D entero, en dos filas y dos series distintas: `pricing` satura y rechaza
con 503; `edge`, con política `parcial`, absorbe ese rechazo y responde **200** con el cuerpo
recortado. Hasta hoy lo primero era una `tasa_error` indiferenciada y lo segundo **no aparecía en
ninguna columna**.

Y T-038 queda confirmada por el otro lado: en la fase activa, a W=60 s —la ventana más corta del
barrido, la que fallaba con p05 = 2 en el valle— los cuatro servicios dan **p05 entre 34 y 36**,
con el 0–3 % de ventanas por debajo de 20. El criterio se cumple donde tiene sentido exigirlo.

---

## 23. Verificación a 42 horas: el ciclo semanal está en el corpus (2026-09-11)

Primera observación larga tras las correcciones del 09. **Cero reinicios en toda la malla en
42 h** — los 16 pods de arq-a y arq-b llevan 42 h con `RESTARTS = 0`. El broker, que era el
defecto vivo más serio, está **plano en 451–453 Mi de 656** en las dos arquitecturas; antes
derivaba hasta 612 y moría cada pocas horas. La causa raíz era la correcta.

### 23.1 El ciclo semanal, medido en el dato

Seis semanas simuladas después (1 semana = 7 h de reloj), el patrón está en `banco.trazas`:

| día simulado | filas/día | `tasa_shed` |
|---|---|---|
| lun | 31 037 * | **0,368 %** |
| mar | 33 748 | 0,224 % |
| mié | 33 855 | 0,213 % |
| jue | 33 950 | 0,198 % |
| vie | 29 807 | 0,093 % |
| **sáb** | **15 681** | **0 %** |
| **dom** | **12 281** | **0 %** |

\* el lunes incluye el día en curso, parcial.

El fin de semana está a **menos de la mitad** de un día laborable y el viernes decae antes,
como declara `FACTOR_DIA`. Pero lo que no estaba previsto es la última columna: **la tasa de
error cae a cero exacto el fin de semana**, y decrece de forma monótona de lunes a viernes. No
está declarada en ninguna parte — el error es la cola de la distribución de carga chocando
contra el umbral, así que el tráfico de fin de semana sencillamente **nunca llega a saturar**.

Dos consecuencias, y la segunda es un riesgo:

1. **A favor:** un detector entrenado solo sobre días laborables debe marcar el sábado como
   anómalo por partida doble —volumen y tasa de error—, sin que haya ningún fallo. Es
   exactamente el falso positivo estacional que la tesis quiere poder distinguir.
2. **En contra:** durante **2 de cada 7 días simulados la variable dependiente es
   idénticamente cero**. Si una campaña de Fase 4 cae en fin de semana, su contraste contra la
   línea base no es comparable con el de una campaña entre semana. **La fase del ciclo semanal
   pasa a ser una covariable de diseño de campaña**, no un detalle de calendario.

### 23.2 El volumen bajó, y era de esperar

645 158 filas el 2026-09-10 (único día completo), frente a las ~810 000/día de antes. No es una
regresión: es el peso del fin de semana en la media semanal. El ritmo laborable sostenido está
en ~33 900 filas por día simulado × 24 días simulados/día de reloj.

### 23.3 Dos `503` que el motor no produjo

En 1 173 160 filas hay **dos** con `status_response = 503` y `causa_error = ''`. No son un
escape de la atribución de E-2: el `503` del motor tiene un cuerpo de **43 bytes** constante y
estos dos tienen **95** — es el *local reply* que **Envoy genera por su cuenta** cuando el
upstream no contesta. La aplicación nunca respondió, así que no había `X-Causa` que registrar.

Es un séptimo caso, distinguible y hoy sin etiqueta. **Mejora propuesta:** añadir
`%RESPONSE_FLAGS%` al log de acceso de Envoy, que marca precisamente esto (`UC`, `UF`, `UT`…).
Coste cero en ejecución, pero es **cambio de esquema**: hay que hacerlo junto al siguiente
reinicio planificado, no ahora, para no abrir una segunda frontera en el corpus (E-17).

### 23.4 Un defecto en las comprobaciones que escribí yo — el mismo, por cuarta vez

`verificar-e2e.sh` daba **47 OK, 2 fallos**, y ninguno era del banco: E-2 y E-3 medían sobre 20
minutos y 1 hora un fenómeno que **solo existe en la fase activa del ciclo**. En el valle no hay
saturación, luego no hay `shed` ni `degradado`, luego fallaban. Sobre 42 h hay 2 256 y 2 258.

Es la **cuarta** vez que este proyecto tropieza con lo mismo, y la tercera la cometí al arreglar
la segunda. Ya no se parchea caso por caso: el script declara `VENTANA_CICLO = 24 HOUR` arriba,
con la regla escrita —*toda comprobación sobre una magnitud dependiente del ciclo va sobre
`VENTANA_CICLO`; solo las pruebas de vida usan ventana corta*— y se aplicó a **once**
comprobaciones. Con `TIME_ACCELERATION = 150`, 24 h de reloj son ~3,4 semanas simuladas.

Resultado tras la corrección: **49 comprobaciones OK, 0 fallos**, y los números impresos son
citables en vez de ser un accidente del minuto en que se corrió.

### 23.5 Grafana pasa a tener URL fija, y el banco a tener una sola puerta

Hasta hoy nada del piso global salía del clúster: los cuatro servicios son `ClusterIP` y no
había ni un Ingress declarado, así que Grafana solo se alcanzaba por `kubectl port-forward`.
Traefik llevaba 18 días corriendo, publicando los puertos 80 y 443 del host vía `svclb`, y
devolviendo 404 a todo por no tener ninguna regla.

**`k8s/base/45-ingress.yaml`** declara la regla que faltaba:

    http://localhost/grafana/            desde esta máquina
    http://192.168.40.100/grafana/       desde la red local

`GF_SERVER_ROOT_URL` se corrige de `http://localhost:81/grafana/` —el gateway principal *dentro*
del clúster, donde en el host no escucha nadie— a `http://localhost/grafana/`. Era la causa del
`301` a un puerto muerto que hacía parecer que Grafana estaba caído.

**La decisión que importa: se publica Grafana y nada más.** Lo natural habría sido publicar
`main-api-gateway`, que ya resuelve `location /grafana/`. Habría sido un error: ese mismo gateway
enruta `/arq-a/` y `/arq-b/` hacia las mallas, y **cualquier petición que llegue a un Envoy
escribe una fila en `banco.trazas`**. Publicarlo no habría sido un problema de seguridad sino de
**integridad del corpus**: un escáner de red, un navegador despistado o una pestaña olvidada
podrían inyectar filas en el objeto de estudio de la tesis sin dejar constancia de haberlo hecho.
El generador tiene que seguir siendo la única fuente de trazas. Grafana no toca la cadena de
captura: solo lee de ClickHouse.

Tres comprobaciones nuevas en `verificar-e2e.sh` (§9), y son simétricas a propósito: que Grafana
**sí** responda, que las arquitecturas **no**, y que el backend del Ingress siga siendo
`monitoring-grafana`. **52 comprobaciones OK, 0 fallos.**

Contrapartida que hay que conocer: Grafana, con `admin/admin`, queda al alcance de toda la red
local. En una red de laboratorio es aceptable; en una compartida hay que cambiar la contraseña o
añadir un `Middleware` de Traefik con `ipAllowList`.

`abrir-grafana.sh` se conserva como **plan B**: un túnel no depende de Traefik ni del Ingress, así
que es la vía que no puede fallar por configuración.

---

## 24. La puerta de lo irreversible se cierra: T-210, el panel 6.3 y el punto de operación de `arq-a` (2026-09-11, segunda sesión)

`14-evaluacion-por-fase §4` ordenaba el trabajo **por irreversibilidad**: primero lo que
cambia la forma del dato, porque cambiarlo después obliga a tirar el corpus. Esa puerta
queda **cerrada**. Lo que sigue es lo que faltaba de ella, más las dos tareas que ya no
dependían de nada.

### 24.1 `arq-a` no producía variable dependiente — y era la topología, no la configuración

El hallazgo de la sesión, y no lo buscábamos: se cayó de la validación del plan.

```
  zona  recurso          filas    5xx    shed  degradado   (42 h de corpus limpio)
  a     catalog-api    192 698      0       0          0
  a     orders-api      85 793      0       0          0
  a     payments-api    43 090      0       0          0
  a     auth-api        42 892      0       0          0
  b     pricing-api    210 005  1,136%  1,135%         0
  b     edge-api       212 249      0       0      1,124%
```

Cero exacto en las cuatro columnas de A. **La variable dependiente del experimento no
existía en la mitad del banco**, y comparar detectores entre A y B era comparar «detectar
algo» contra «detectar nada» — sobre el eje principal de la tesis.

Y `payments-api` **no estaba mal configurado**. Está declarado como gemelo deliberado de
`pricing-api`: carga 2,2 vs 2,5 · `en_vuelo` 5 vs 6 · cpu 120m vs 150m. La descripción del
propio manifiesto lo dice desde el 2026-09-05: *«es el nodo con más carga por petición y el
techo de CPU más bajo, así que es el primero en acercarse al codo»*. La intención estaba
escrita; lo que no estaba era que se cumpliera.

**La causa es la topología.** La cadena lineal de A tiene atrición —
`gw → catalog(192k) -0,4→ orders(86k) -0,5→ payments(43k)` — mientras el fan-out de B llama
a `pricing` con probabilidad 1,0. Mismo punto de operación declarado, **4,9× menos tráfico
entregado**.

Medido con Little (`concurrencia = tasa × latencia`, ventanas de 60 s):

```
  recurso          conc_pico  conc_p95  umbral.en_vuelo   cociente   shedding
  pricing-api-1         3,77      2,58                6      0,63     1,135%
  payments-api-1        0,36      0,20                5     0,072         0%
```

El cociente `concurrencia_pico / en_vuelo` es la magnitud adimensional que gobierna el codo.
`pricing` vale 0,63 y cae dentro de la banda 0,5–2 % que T-214 fija. `payments` estaba al
**7 %** de su umbral.

**Bajar `en_vuelo` no podía arreglarlo**: igualar el cociente exigía `en_vuelo = 0,57`, que no
es un entero positivo. La única salida es subir la **concurrencia**, y eso pasa por la
latencia (Little otra vez), y la latencia por la carga. `carga.media` 2,2 → **6,0**, `sigma`
0,55 → 1,5 para conservar CV = 0,25, y `en_vuelo` 5 → 3 para recoger la cola.

Con 6,0 la demanda de CPU en el pico es `1,32 req/s × 6,0 ≈ 103m` de los **120m** declarados
(86 %): el nodo entra en su propio codo **por trabajo real**, que es el requisito no
negociable de Fase 4 §0 — inyectar la causa, no el síntoma.

**Por qué `payments` y no otro nodo.** Cuando `payments` rechaza, `orders-api` ve un fallo de
**dependencia real** y lo propaga a `catalog-api`. Un solo cambio enciende tres de las cuatro
columnas **por el camino causal**, no por declaración — igual que el mecanismo D en B.

**Primera pasada, y lo que enseñó al fallar.** Con `en_vuelo = 3` la cascada apareció
inmediatamente — ese era el objetivo y funcionó:

```
  a  payments-api-1    558 filas   shed = 4,839 %   p50  877 ms
  a  orders-api-1    1 149 filas   dep  = 2,611 %   p50  111 ms
  a  catalog-api-1   2 553 filas   dep  = 1,058 %   p50   27 ms
  b  pricing-api-1   2 329 filas   shed = 1,030 %   p50  456 ms   (referencia)
```

Tres de las cuatro columnas encendidas, las dos de arriba **por el camino causal**. Pero
4,839 % es **2,4× la banda de T-214**, y el exceso reveló que el modelo con que dimensioné
el cambio **es incompleto**:

```
  recurso         rps    p50    conc   en_vuelo   cociente   shedding
  pricing-api    3,23  456 ms   1,48          6      0,25      1,03 %
  payments-api   0,78  877 ms   0,68          3      0,23      4,84 %
```

**Mismo cociente, 4,7× el shedding.** El cociente adimensional es *necesario pero no
suficiente*: el shedding se dispara con la **cola** de la concurrencia, no con su media, y
las dos colas no se parecen. El tráfico de `payments` atraviesa **dos puertas de
probabilidad** (0,4 × 0,5) antes de llegar; el de `pricing` sale de un fan-out determinista
de probabilidad 1,0. **La atrición no solo entrega menos tráfico: entrega tráfico con más
varianza.** La topología gobierna los dos momentos de la distribución, y tanto el plan como
mi corrección contaban solo el primero.

Es un hallazgo que vale más allá de esta calibración: si la topología determina la varianza
del proceso de llegadas, entonces **dos arquitecturas con la misma carga nominal presentan
regímenes de saturación distintos**, y eso es señal para los detectores de Fase 7, no ruido.

**Segunda pasada: `en_vuelo` 3 → 5, y la carga se queda en 6,0.** Se corrige con el umbral y
no con la carga a propósito — `en_vuelo` es el control de admisión, mueve **dónde** se corta
sin tocar la latencia de las peticiones sanas, mientras que bajar la carga deshace justo la
propiedad que se buscaba: que `payments` sea el cuello **por trabajo real** (p50 877 ms
contra los 27 ms de `catalog`). De paso deja los dos nodos saturantes del banco configurados
de forma comparable — `payments` 5, `pricing` 6.

> **Pendiente de medición limpia.** El pod nuevo arrancó a las 01:34:34, ya en el declive del
> ciclo, donde `pricing` —la referencia— también da 0 %. El número del pico con `en_vuelo = 5`
> se mide en el ciclo siguiente. Queda anotado como pendiente y **no** como resultado.

**El bucle completo, y una comprobación que sale gratis.** Se ventaneó el tramo de pico
(`a-A-W60-primer-pico-con-senal`, W=60 s, s=30 s, 27 ventanas): es el **primer dataset de
Fase 5 en el que `arq-a` tiene variable dependiente distinta de cero**. Tres de las cuatro
entidades la tienen ahora, y la adecuación de muestreo de T-038 se cumple en las cuatro —
p05 de **29, 31, 61 y 150**, con **cero** ventanas pobres, en la arquitectura más pobre del
banco y en la ventana más estrecha en uso.

Y al mirar las magnitudes apareció algo que no se buscaba:

```
  entidad         estadistico         media     predicho por el manifiesto      error
  payments-api-1  tasa_shed          0,0418     —  (es la fuente)                  —
  orders-api-1    tasa_dependencia   0,0222     0,0418 × p(orders→payments)=0,5   +6,2 %
  catalog-api-1   tasa_dependencia   0,0090     0,0222 × p(catalog→orders)=0,4    +1,4 %
```

**La cascada decae exactamente por las probabilidades de arista declaradas.** No es una
comprobación que hubiéramos diseñado: la propagación es causal —`orders` falla porque
`payments` de verdad rechazó— y la topología desplegada es la del manifiesto. Las dos cosas
se venían afirmando; ahora están medidas, y con el mismo argumento que el modelo de saltos
por transacción (a = 1,73 predicho 1,736 · b = 3,96 predicho 4,000).

### 24.2 `flags_envoy`: el 503 queda particionado

La 20ª columna, y la mitad que faltaba de E-2. `causa_error` sale de una cabecera que **emite
la app**; si la app nunca respondió —upstream caído, timeout de Envoy, circuito abierto— no
hay cabecera que copiar. Eran 2 filas en 42 h, distinguibles solo por el cuerpo: 95 B de la
respuesta local de Envoy contra los 43 B constantes del motor.

`%RESPONSE_FLAGS%` cubre exactamente ese hueco. **Las dos columnas juntas particionan el
503**: o lo explica el motor, o lo explica Envoy. Y un 503 sin ninguna de las dos pasa a ser
**un defecto detectable del instrumento**, comprobado en `verificar-e2e.sh §10`.

### 24.3 T-210 — el descriptor de campaña, y por qué el boceto no servía

Cierra el cuello de botella declarado de Fase 2. El descriptor de `03-fase2 §2.4` hablaba el
vocabulario del v1 (`zone`, `service`, `fault`) y **ninguno de esos tres términos existe
hoy**. El vigente está en `banco-v2/tools/campanas/`, y cinco decisiones lo separan del
boceto — ver `03-fase2 §2.4b`. Las dos que más cambian el resultado:

**`base_tiempo` es obligatorio.** Un `start_s: 300` significa 5 minutos de reloj o 2 horas
simuladas según cómo se lea. *Y el validador cayó en esa trampa la primera vez que corrió*:
trató `TIME_ACCELERATION` como cociente adimensional cuando `traffic_generator.py:504` la
define como **«segundos de reloj por hora simulada»** — factor 6,25 de error. Queda escrito
en el código, porque el instrumento que iba a impedir la ambigüedad cayó en ella.

**El solape no es un error; la ambigüedad de etiqueta sí.** §2.4 se titula «escenarios mixtos
*simultáneos*»: superponer mecanismos es el objetivo. Lo que no puede pasar es que **dos
etiquetas distintas** cubran el mismo objetivo al mismo tiempo, porque entonces la ventana
común no tiene *ground truth* y Fase 7 no puede puntuar nada sobre ella. Esa es la única
exclusión, y esa es la razón.

Autotest: **10 casos, 7 negativos, 0 fallos.** Los negativos son la mitad que importa — lo
difícil no es aceptar lo correcto, es rechazar lo que parece correcto.

**El cuello de botella se desplazó, y ahora está solo: T-216, el actuador.** Existe el
lenguaje para declarar una campaña y no hay quien la ejecute. El validador lo dice en cada
corrida: *«actuador `endpoint-admin` — T-216, sin construir»*.

### 24.4 Panel 6.3 — un inspector de dataset, no un dashboard operativo

16 paneles, las 18 consultas verificadas contra ClickHouse **antes** de desplegar y las 16 de
panel comprobadas después por `/api/ds/query` — 16/16 devuelven datos.

6.1 mira el banco **en vivo**; 6.3 mira `banco.series`, que es lo que **consumirán los
modelos de Fase 7**. Se confunden con facilidad y la distinción importa: una serie de aspecto
sano en 6.1 no dice nada sobre si el dataset derivado es utilizable.

De ahí una consecuencia de diseño: **las consultas no llevan `$__timeFilter`**. Un dataset es
una ventana histórica fija y filtrarlo por el rango del navegador lo vaciaría.

El panel más informativo es el que ningún dashboard operativo tendría — **cobertura de NaN**.
Medido nada más desplegarlo:

```
  estadistico      ventanas   NaN    %      (dataset barrido-a-A-W60)
  lat_asimetria        2082   217  10,4
  lat_curtosis         2082   217  10,4
  el resto             2082     0   0,0
```

Los momentos de orden alto son los primeros en caer cuando la ventana tiene pocas muestras.
Un modelo alimentado con esa columna recibe huecos, y conviene saberlo **antes** de entrenar.

### 24.5 Tres defectos del instrumento, encontrados al desplegar

Los tres del mismo tipo: el despliegue decía que había funcionado.

**E-18 — `desplegar.sh` sin argumentos desplegaba solo `arq-a`.** El defecto era literalmente
`arqs=(a)`. El cambio de esquema se aplicó a `arq-a` y `arq-b` se quedó en la revisión
anterior, sin un solo mensaje. Dos arquitecturas en revisiones distintas del mismo chart son
**dos instrumentos distintos midiendo el mismo experimento** — misma clase que E-17, pero en
la variable independiente de la tesis.

**E-19 — un cambio del ConfigMap de Envoy no reiniciaba los pods.** kubelet actualiza el
fichero; Envoy solo lee su configuración al arrancar. El síntoma es el peor posible: el
despliegue dice `unchanged`, el ConfigMap del clúster **sí** tiene el campo nuevo, y las
trazas siguen sin él. Sin error en ningún sitio. Es T-031 otra vez con otra cara. Resuelto con
una anotación `checksum/envoy` sobre el *pod template*, que convierte un cambio de config en
un cambio del **pod** — lo único que Kubernetes sabe propagar.

**E-20 — y la comprobación que escribí para cazar E-18 estaba mal.** Comparaba el
`checksum/envoy` de las dos arquitecturas, pero el ConfigMap se renderiza **por arquitectura**
(lleva su id, sus rutas, sus clusters): su hash difiere por construcción. Daba un fallo
permanente que no significaba nada. Sustituida por la invariante real — que las dos escriban
**el mismo esquema de traza**, comparando los nombres de campo del `json_format`.

### 24.6 Verificación

`verificar-e2e.sh`: 52 → **63 comprobaciones**. La sección 10 incluye la que habría cazado el
hallazgo de §24.1 el primer día: *cada arquitectura produce variable dependiente*.
