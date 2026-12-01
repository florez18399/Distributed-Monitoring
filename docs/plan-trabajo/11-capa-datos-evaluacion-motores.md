# Evaluación de la Capa de Datos — Motor de Almacenamiento y Consulta

**Versión del plan:** 0.20.0 · **Última edición:** 2026-09-15 · **Creado:** 2026-08-26 · **Ejecutado:** 2026-08-26 · **Cerrado:** 2026-08-27
**Naturaleza:** documento transversal, no una fase. Condiciona Fase 5, Fase 6 y Fase 7, y modifica el presupuesto de recursos sobre el que se apoya Fase 3.
**Bloque de tareas:** `T-CD1`…`T-CD9` — **todas cerradas.** (`T-CD10` se abrió y se retiró del plan por decisión del usuario: `tracer_api/` es código del banco v1 y no se migra ni se documenta.)

> ## ✅ RESUELTO EL MISMO DÍA — el motor es **ClickHouse**, y el banco ya corre sobre él
>
> El usuario resolvió las dos preguntas que este documento dejaba abiertas: **(1)** no hace
> falta respaldo del histórico, **(2)** Trino y HDFS se retiran. Con eso, la evaluación se
> ejecutó y la migración se completó y se verificó de punta a punta el **2026-08-26**.
>
> | | antes | ahora |
> |---|--:|--:|
> | Componentes de la capa de datos | 9 | **1** |
> | Piso global (medido) | 4 272 Mi | **1 015 Mi** |
> | Ingesta **por arquitectura** (modelo) | 2 048 Mi | **784 Mi** |
> | Arquitecturas que caben | 2 | **8** |
> | Consumo total de pods | 6 245 Mi | **2 117 Mi** |
> | Agregación por 17 columnas | mataba 2 *workers* | **280 ms** |
>
> Verificación: `k8s/scripts/verificar-e2e.sh` → **22 comprobaciones, 0 fallos** (eran 15 el 2026-08-26; la sección 9, del 2026-08-27, añade aislamiento por zona, capa B y etiquetas fijadas).
> Informe: `artefactos-capa-datos/comparativa-motores.md`.
>
> Lo que sigue vigente de este documento es el **método** (§6) y el análisis por capas (§4),
> que es lo que hizo decidible la pregunta. El diagnóstico de §2 queda como registro de por
> qué se hizo.

---

## 1. Origen

Decisión del usuario, **2026-08-26**:

> *"La complejidad de la base de datos actual no es necesaria para el objetivo último de esta tesis, fue un laboratorio de sistemas distribuidos y de uso de Hadoop. Trino está agregando otra capa de complejidad de consumo alto de recursos. En esta nueva versión evaluaremos otros motores de bases de datos especializados para datos de logs, monitoreo y observabilidad, como Elasticsearch/OpenSearch, entre otros, y validar la pertinencia del uso de bases de datos time-series como InfluxDB, TimescaleDB, QuestDB, entre otros, para el objetivo de este trabajo y su diseño experimental."*

Este documento no ejecuta esa sustitución: **define el criterio con el que se decide**, con las mismas reglas que el resto del plan — se mide, no se estima, y lo no medido se marca como tal.

---

## 2. Diagnóstico medido (2026-08-26)

### 2.1 La desproporción

| magnitud | valor medido |
|---|--:|
| Histórico completo de trazas en HDFS | **29,8 MB** |
| Ficheros que lo contienen | 1 516 en 58 directorios (**~20 KB/fichero**) |
| Filas | 491 317 (2026-08-23 05:21 → 2026-08-26 04:59) |
| Ritmo con **una** arquitectura desplegada | ~166 000 filas/día |
| Memoria residente de la capa analítica | **3 910 Mi** |
| Memoria residente de la malla de aplicaciones *(el objeto de estudio)* | **241 Mi** |

Desglose de esos 3 910 Mi (`kubectl top`, régimen estable, sin consultas en curso):

| componente | memoria | papel |
|---|--:|---|
| `trino-worker-0` | 905 Mi | ejecución de consultas |
| `trino-worker-1` | 892 Mi | ejecución de consultas |
| `trino` (coordinador) | 891 Mi | planificación |
| `namenode-0` | 468 Mi | metadatos de fichero |
| `hive-metastore` | 423 Mi | metadatos de tabla |
| `datanode-0` | 245 Mi | bloques |
| `metastore-db-0` | 81 Mi | PostgreSQL bajo el metastore |
| `hive-sync-service` | 5 Mi | `sync_partition_metadata` |

Tres lecturas de esas cifras, todas verificables:

1. **La capa que gestiona el dato pesa 134 veces lo que el dato.** 3 910 Mi de RAM para 29,8 MB de Parquet.
2. **El instrumento de observación pesa 16 veces lo observado.** La malla de 4 microservicios que la tesis hace variar consume 241 Mi; su tubería de almacenamiento y consulta, 3 910 Mi. Con Kafka y Spark incluidos (1 613 Mi más, por arquitectura) la razón sube a **23:1**.
3. **HDFS está operando muy por debajo de su unidad de diseño.** El bloque HDFS es de 128 MB; el histórico entero ocupa el 23 % de **un** bloque, repartido en 1 516 ficheros de ~20 KB. Es el problema clásico de *small files*, y explica por qué el `namenode` — que solo mantiene metadatos — pesa 468 Mi.

Proyección al horizonte más exigente de Fase 7: a 60,6 bytes/fila medidos, un año continuo de captura son ~60,6 M filas ≈ **3,7 GB**. El corpus completo de la tesis cabe en un fichero. Ningún candidato de §5 se elegirá por capacidad: **la escala no es el problema, el costo fijo del motor sí**.

### 2.2 La capa analítica es la que se está rompiendo

Tres de sus componentes han muerto por `OOMKilled` mientras el resto del banco no ha fallado ni una vez:

| componente | `limits.memory` | ocurrencias | disparador |
|---|--:|--:|---|
| `trino-worker-0` | 1 184 Mi | 2 | una agregación por las 17 columnas de la tabla (T-DUP1) |
| `trino-worker-1` | 1 184 Mi | 2 | la misma consulta |
| `namenode-0` | 704 Mi | **3** (la última, 2026-08-26 03:43) | sin consulta en curso |

Esto cambia el signo de **T-B1**: la pregunta ya no es si Trino se puede recortar, sino si está infradimensionado — y ahora se extiende a HDFS. Además, la muerte del `namenode` es probablemente el **origen** de T-032: al reiniciarse cambia de IP de pod, y la caché DNS de Java del `datanode` retiene la anterior. Son un solo incidente encadenado, no dos defectos.

### 2.3 Spark no está haciendo trabajo de Spark

`zona-deploy/spark-streaming-app/stream-writer.py` aplica exclusivamente transformaciones **fila a fila y sin estado**: parseo del JSON anidado, división de `endpoint`/`query_params` por `?`, conversión de `date_transaction` a `timestamp`, derivación de las columnas de partición y de `consumer_type`/`source_zone`/`source_service`. No hay agregación, ni ventana, ni *watermark*, ni *join*, ni estado alguno.

**Un motor de streaming distribuido de 975 Mi está ejecutando lo que hace un filtro Lua de Fluent Bit.** Y es el término que importa: `spark-processor` pertenece a `INFRA_POR_ZONA`, no al piso global — se paga **una vez por cada arquitectura desplegada**, que es exactamente el eje que la tesis hace variar (H6, T-708). Con 3 arquitecturas son 2 925 Mi solo de Spark.

### 2.4 Dos premisas anteriores que resultaron falsas

| premisa registrada | estado real (2026-08-26) |
|---|---|
| *"Esta máquina no tiene salida a internet"* (T-031/T-034) | **Falsa.** El host y **los pods** alcanzan `grafana.com` (200), `github.com` (200) y `registry-1.docker.io`. La comprobación original dio un falso negativo o la red cambió desde entonces |
| *"Los datasources de Grafana no existen porque los plugins no se pudieron descargar"* | **Parcialmente falsa.** Los plugins se instalaron sin incidentes en un solo comando. La causa real y adicional era otra: `monitoring/grafana/provisioning/datasources/datasources.yaml` **nunca se migró a Kubernetes** — vivía como herencia de Docker Compose y ningún manifiesto lo montaba |

Consecuencia práctica: **T-034 queda cerrado** (§7) y la evaluación de motores **no está limitada por la disponibilidad de imágenes o plugins**. Cualquier candidato de §5 se puede descargar y probar.

---

## 3. Qué es portante para la tesis y qué es laboratorio

La distinción que pide la decisión del usuario, hecha explícita para que la sustitución no arrastre por accidente algo que sí se necesita:

| elemento | ¿portante? | razón |
|---|---|---|
| Esquema de 17 columnas de la traza | **Sí** | Es el contrato con Fase 5. Cualquier motor debe preservarlo campo por campo |
| Clave de salto (`id_transaccion`, `id_recurso`) | **Sí** | Es la identidad de fila establecida por T-DUP1. Perderla reintroduce el error de duplicación fantasma |
| Encadenamiento causal de la traza (`source_service` → `id_recurso`) | **Sí** | Sin él no hay cascada (Fase 2 §2.1) ni granularidad C por arista (Fase 5), y GDN pierde su hipótesis |
| Particionado por tiempo | **Sí** | Fase 7 §3.4 corta el histórico por horizontes de entrenamiento |
| Kafka como transporte | **Sí** | Desacopla captura de escritura y es un objetivo de fallo legítimo para Fase 4 |
| Envoy + Fluent Bit como captura | **Sí** | Es el punto de instrumentación; nada de esto lo toca |
| **HDFS** | **No** | Se eligió para un corpus de 29,8 MB. Aporta replicación y *sharding* que a esta escala no tienen función |
| **Hive Metastore + PostgreSQL** | **No** | Existen únicamente para que Trino vea ficheros como tablas. Son metadatos de metadatos |
| **Trino (coordinador + 2 workers)** | **No** | Es un motor de consulta federada y distribuida sobre un único origen de 29,8 MB en un único nodo |
| **Spark Structured Streaming** | **No** | §2.3: no ejecuta ninguna operación con estado |
| **`hive-sync-service`** | **No** | Existe solo para paliar que el metastore no ve las particiones nuevas |
| `query_params` | **No** | **Medido: NULL en 491 317 de 491 317 filas (100 %)** — el generador de tráfico nunca emite *query string*. La primera casilla del checklist de Fase 5 queda respondida: no hay nada que parsear |

De los cinco componentes marcados «No», ninguno se eligió mal en su momento: se eligieron para una pregunta distinta — *"¿se puede construir una tubería de observabilidad distribuida completa?"* — y la respondieron. La pregunta de esta tesis es otra.

---

## 4. La pregunta de las TSDB, respondida con los datos del banco

El banco produce **dos conjuntos de datos de forma distinta**, y el diseño actual fuerza a los dos por el mismo motor. Separarlos es lo que hace decidible la pregunta.

### Capa A — trazas crudas

Una fila por salto HTTP. Cardinalidad medida sobre las 491 317 filas:

| columna | valores distintos | naturaleza |
|---|--:|---|
| `id_transaccion` | **301 724** | identificador, **sin cota superior** |
| `id_consumer` | 71 880 | identificador |
| `source_service` | 70 983 | identificador compuesto |
| `ip_consumer` | 28 564 | identificador |
| `id_recurso` | **4** | dimensión |
| `endpoint` | **4** | dimensión |
| `status_response` | ~5 | dimensión |

Esto **no es una serie temporal**: es un registro de *eventos anchos* con dimensiones de identificación de cardinalidad ilimitada. Y de ahí sale el veredicto que la decisión pedía:

> **Una TSDB de índice por etiquetas (InfluxDB, y por extensión Prometheus) es el motor equivocado para la capa A, y no por opinión.** En ese modelo la cardinalidad de series es el producto de las cardinalidades de las etiquetas. Si `id_transaccion` se declara etiqueta, hay una serie por traza — 301 724 hoy, sin cota, y ése es el modo de fallo documentado de esas bases. Si **no** se declara etiqueta, deja de ser consultable, y con ella se pierde el encadenamiento causal del que dependen la cascada de Fase 2, la granularidad C de Fase 5 y la hipótesis entera de GDN. No hay una tercera opción.

La familia adecuada para la capa A no es «time-series» sino **almacén columnar de eventos de alta cardinalidad** (ClickHouse, QuestDB) o **motor documental de búsqueda** (OpenSearch/Elasticsearch, que es la base sobre la que se apoyan Jaeger y los backends de OpenTelemetry, precisamente por este problema).

### Capa B — series de Fase 5

La salida del ventaneo: ~4 servicios × ~10 estadísticos ≈ **40 series regulares y equiespaciadas**. Ésta sí es exactamente la forma para la que existen las TSDB. Pero:

- A 40 series con paso de minutos, un año son ~21 M puntos. **Ninguna base de datos se justifica aquí por rendimiento.**
- Su consumidor real, Fase 7, lee tensores desde ficheros (`.npy`/Parquet) para alimentar PyTorch — **no consulta SQL**.
- El único consumidor que realmente necesita una base de datos para la capa B es **Fase 6 §6.3**, el panel de inspección de *features*.

> **Veredicto sobre la pertinencia de una TSDB en este trabajo: es real pero marginal, y está en la capa contraria a donde la intuición la busca.** Adoptar una TSDB *además* del motor de la capa A añadiría un cuarto componente para servir 40 series a un solo panel. La decisión sensata es que el motor de la capa A sirva también la capa B, y que la elección se juzgue por su aptitud para **eventos de alta cardinalidad**, no por su etiqueta de producto.

---

## 5. Candidatos y requisitos

Requisitos derivados de §3 y §4. `R5` es el que motiva todo el ejercicio.

| id | requisito |
|---|---|
| R1 | Ingesta continua desde Kafka **o** directamente desde Fluent Bit, **sin un motor de streaming aparte** (§2.3) |
| R2 | Agregación analítica por ventana temporal: percentiles p50/p95/p99, desviación, asimetría, curtosis (catálogo de Fase 5 §Eje 2) |
| R3 | Datasource de Grafana para Fase 6 |
| R4 | Consultas por columnas de cardinalidad ilimitada sin degradación (§4, capa A) |
| R5 | Huella de memoria en régimen estable **≤ ~1 GB**, frente a los 3 910 Mi actuales |
| R6 | **Un solo proceso**: sin metastore externo, sin coordinador/worker separados. Cada componente extra es otro `limits.memory` capaz de entrar en el modo de fallo silencioso de T-031 |
| R7 | Retención y particionado por tiempo, para los cortes por horizonte de Fase 7 §3.4 |
| R8 | Imagen fijable por versión y esquema declarado en el repositorio |

| motor | familia | R1 | R2 | R3 | R4 | R6 | nota |
|---|---|---|---|---|---|---|---|
| **Trino + Hive + HDFS** *(actual)* | SQL federado sobre ficheros | vía Spark | ✅ | plugin | ✅ | ❌ 5 procesos | **R5 medido: 3 910 Mi**. Referencia a batir |
| **ClickHouse** | columnar OLAP de eventos | ✅ nativo (*Kafka table engine* + vista materializada) | ✅ fuerte en cuantiles | plugin | ✅ | ✅ | Candidato más completo: la vista materializada absorbe el trabajo de `stream-writer.py` |
| **QuestDB** | columnar con SQL, orientada a tiempo | ILP / Kafka Connect | ✅ | ✅ **núcleo** (habla protocolo PostgreSQL) | ✅ no indexa por etiquetas | ✅ | Sin plugin de Grafana: elimina la clase entera de problema de T-034 |
| **OpenSearch / Elasticsearch** | motor documental de búsqueda | ✅ salida nativa de Fluent Bit | ⚠️ agregaciones sí; percentiles **aproximados** (t-digest) | ES ✅ núcleo · OpenSearch plugin | ✅ es su caso de diseño | ✅ | **JVM**: es el candidato con más riesgo en R5. Debe medirse, no suponerse |
| **TimescaleDB** | PostgreSQL + *hypertables* | inserción SQL / Kafka Connect | ✅ | ✅ **núcleo** | ⚠️ los índices B-tree sobre `id_transaccion` crecen con el corpus | ✅ | El más conocido y el más fácil de operar |
| **InfluxDB** | TSDB de índice por etiquetas | *line protocol* | ✅ | ✅ **núcleo** | ❌ **§4** | ✅ | Descartable para la capa A por análisis, sin necesidad de medirlo |
| **DuckDB + Parquet** | OLAP embebido | ❌ no es servidor | ✅ excelente | ❌ | ✅ | n/a | No sirve como capa A en vivo, pero **es el motor natural del ETL por lotes de Fase 5** y cuesta ~0 en reposo |

Dos observaciones de §2.4 que cambian el peso de R3: **Elasticsearch, InfluxDB y PostgreSQL —y por tanto TimescaleDB y QuestDB— son datasources del núcleo de Grafana**, sin plugin de terceros. Trino es de los pocos candidatos que exige uno.

---

## 6. Protocolo de decisión

La decisión **no** se toma por comparación de documentación. Se toma con el mismo método que produjo T-031 y T-DUP1: un banco de pruebas con una sola variable y un criterio de aceptación fijado **antes** de medir.

1. **Criterio de aceptación primero (T-CD1).** Se congela un conjunto de *consultas doradas* con su resultado numérico exacto sobre el corpus actual: las métricas de línea base de Fase 1, las cuatro evidencias de T-DUP1 (0 duplicados sobre la clave de salto, distribución de saltos con máximo 4, tasa horaria en 36,2–39,5 %, 37,9 % global) y una agregación por las 17 columnas — la que mató a los dos *workers* de Trino, que pasa a ser **prueba de esfuerzo, no accidente**. Un motor que no las reproduzca queda descartado, por barato que sea.
2. **Corpus congelado (T-CD2).** Exportación del histórico a un único fichero Parquet versionado, fuera de HDFS. Es el insumo idéntico para todos los candidatos — y, de paso, **el primer respaldo que ha tenido este banco**: hoy las 491 317 filas viven en un solo `datanode` con `dfs.replication=1`, colgando de un `namenode` que ya ha muerto tres veces por OOM.
3. **Medición por candidato (T-CD3), variable única, mismo corpus, mismas consultas.** Se registran: memoria en reposo, memoria durante consulta, memoria durante ingesta, latencia por consulta dorada, tiempo de carga del corpus, tamaño en disco, y si sobrevive la prueba de esfuerzo.
4. **La ruta de ingesta se mide aparte (T-CD4)**, porque su premio es distinto: elimina un término que se multiplica por arquitectura (§2.3).
5. **Los `limits` del motor elegido se derivan por la política de `dimensionamiento-recursos.md §5`** — nunca a ojo. T-031 documentó qué pasa cuando se ajustan por intuición: no hay `OOMKilled`, hay quema silenciosa de CPU indistinguible de un fallo inyectado.
6. **El banco actual sigue en pie durante todo el ejercicio.** El desmontaje (T-CD8) es el último paso, después de que T-CD9 demuestre comparabilidad.

---

## 7. Efecto sobre las tareas abiertas

| tarea | efecto |
|---|---|
| **T-034** (Grafana sin datasources) | ✅ **Cerrada 2026-08-26.** Plugins `trino-datasource` y `redis-datasource` instalados en el PVC; `ConfigMap` de provisión creado y montado en `/etc/grafana/provisioning/datasources`. Ambos responden `Data source is working`. **Fase 6 queda desbloqueada.** La premisa «sin internet» era falsa (§2.4) |
| **T-B1** (dimensionar Trino) | Se subsume en T-CD3: dimensionar un motor que probablemente se retira no vale el esfuerzo. La evidencia que lo motivaba (3 `OOMKilled`) pasa a §2.2 como argumento de sustitución |
| **T-032** (DataNode tras reinicio del NameNode) | Degradada a paliativo. Su causa raíz es el `OOMKilled` del `namenode` (§2.2), y desaparece con HDFS. **No invertir en la solución definitiva hasta que T-CD5 decida** |
| **T-K1** (dimensionar Kafka/HDFS) | Se parte: Kafka sigue siendo portante (§3) y hay que dimensionarlo; HDFS entra en la evaluación |
| **T-S1** (barrido de límites de Spark) | ⛔ En pausa. Barrer los límites de un componente que §2.3 muestra innecesario es esfuerzo perdido. Se reactiva solo si T-CD4 concluye que Spark se queda |
| **T-708** (restricción de RAM del host en Fase 7) | Es el principal beneficiario. Si la capa A baja de 3 910 Mi a ~1 GB y la ingesta pierde Spark, se liberan ~2,9 GB fijos más ~1 GB por arquitectura — el margen que hoy impide desplegar varias arquitecturas a la vez y que bloquea H6 |
| **Fase 5** | Primera casilla del checklist respondida sin trabajo: `query_params` es NULL en el 100 % de las filas (§3). Y §4 añadió una decisión que no estaba planteada — si la capa B necesita base de datos (**T-CD6**) — **resuelta el 2026-08-27: sí, y es el mismo ClickHouse** (§9) |
| **Fase 6** | El diagnóstico de §Diagnóstico actual («los datasources Redis y Trino bastan») queda condicionado a T-CD5 |
| **Fase 7 §3.4** | El ritmo de captura se actualiza: **~166 000 filas/día con una arquitectura** (medido 2026-08-26), frente a las ~274 000/día del banco v1 con tres zonas |

---

## 8. Ventana temporal de esta decisión

Este es el argumento de secuenciación, y conviene que quede escrito:

**El momento de cambiar de motor es antes de la campaña de captura larga de Fase 7, no después.** El nivel «largo» del horizonte de entrenamiento (§3.4 de Fase 7) exige capturar de forma continua durante un tramo prolongado. Migrar el motor a mitad de esa captura fracturaría el corpus justo en la variable que OE 1.2.3 mide. La ventana para decidir está abierta ahora y se cierra en cuanto empiece la captura larga.

Al mismo tiempo: **Fase 4 no depende del motor.** Chaos Mesh, la taxonomía de fallos y su calibración operan sobre la malla y el *runtime*, no sobre el almacenamiento. Pueden avanzar en paralelo, y son lo que produce el resultado científico. Esta evaluación no debe convertirse en el trabajo principal — de ahí que T-CD1 y T-CD2 se diseñen para **valer por sí solos aunque la decisión final sea no cambiar nada**.

---

## 9. Checklist

- [x] **T-CD1** ✅ — Ocho consultas doradas congeladas con su resultado exacto, calculado por **DuckDB** como árbitro neutral (no es candidato: no es servidor, no puede favorecerse). `artefactos-capa-datos/consultas-doradas.sql` + `referencia.json`. **Se ganaron su coste en el primer candidato**: G6 detectó que declarar `id_consumer` no-nullable convertía en cadena vacía las 123 filas que lo tienen `NULL`.
- [x] **T-CD2** ✅ — Corpus congelado: 497 813 filas. Los **1 527 ficheros y 34 MB** de HDFS colapsan en **un Parquet de 12,9 MB** — 2,6× de sobrecoste solo por la disposición en ficheros pequeños. El propósito de respaldo se retira por decisión del usuario; se conserva como corpus del banco de pruebas.
- [x] **T-CD3** ✅ — Cuatro motores medidos sobre el mismo corpus y las mismas consultas. Informe: `artefactos-capa-datos/comparativa-motores.md`.
- [x] **T-CD4** ✅ — Ingesta sin Spark verificada: tabla `Kafka` + vista materializada en ClickHouse. Las tres columnas derivadas se reproducen **caso por caso** contra los cinco patrones reales de `id_consumer`. Coste por arquitectura: **0 Mi** (vive dentro del ClickHouse del piso global).
- [x] **T-CD5** ✅ — **ClickHouse 25.8.** Registrada en `BITÁCORA §5`.
- [x] **T-CD6** ✅ *(2026-08-27)* — **La capa B sí lleva base de datos, y es la misma.** Decisión del usuario. Se implementa con **cero componentes nuevos**: dos tablas más en el ClickHouse del piso global — `banco.series` (formato **largo**, no ancho, porque el catálogo de estadísticos y la granularidad A/B/C son variables experimentales y un esquema ancho exigiría un `ALTER TABLE` por cada estadístico nuevo) y `banco.datasets` (catálogo con los metadatos de reproducibilidad que el checklist de Fase 5 pedía como convención de nombres de fichero). `ReplacingMergeTree` en ambas: reejecutar la ETL sobre un `dataset_id` existente es idempotente. **Fase 7 sigue leyendo tensores desde ficheros** — la base de datos es el registro canónico y la fuente del panel 6.3; el fichero es una exportación desde ella. Detalle en `BITÁCORA §15.1`.
- [x] **T-CD7** ✅ — `queries.txt` reescrito para ClickHouse (las de Trino quedan en `trino-sql/queries-trino-v1.txt`); `sql/create-tables.sql` anotado como obsoleto; *datasource* de Grafana migrado y verificado.
- [x] **T-CD8** ✅ — Nueve componentes retirados. `capacidad.py` actualizado con costes medidos. Los manifiestos viejos se archivan en `k8s/base/retirados/` con su coste documentado, no se borran: son la descripción exacta del banco con el que se produjo la línea base.
- [x] **T-CD9** ✅ — Comparabilidad demostrada. Las invariantes estructurales se reproducen sobre el dato nuevo: **0 duplicados** sobre (`id_transaccion`,`id_recurso`), **máximo 4 saltos**, **38,19 %** de transacciones multi-salto (banda histórica 36,2–39,5 %), y **20 951** trazas de 4 saltos con cadena causal completa.

---

## 10. Riesgos

| riesgo | impacto | mitigación |
|---|---|---|
| La migración consume el tiempo que le corresponde al aporte científico (Fases 4-7) | Alto — es el riesgo principal | Caja de tiempo explícita; T-CD1/T-CD2 valen por sí solos; Fase 4 avanza en paralelo (§8) |
| Se pierde comparabilidad con la línea base de Fase 1 / banco v1 | Invalida las conclusiones ya cerradas | T-CD9 como condición de cierre, y T-CD1 fijando el criterio **antes** de medir |
| Se sustituye un motor conocido por uno desconocido, con defectos aún no descubiertos | Medio | El banco actual permanece en pie hasta T-CD9; el desmontaje es el último paso |
| Se reintroduce el modo de fallo de T-031 en el motor nuevo (`limits` ajustados a ojo → GC silencioso, no `OOMKilled`) | Alto: contamina las trazas de forma indistinguible de un fallo inyectado | Derivar `limits` por `dimensionamiento-recursos.md §5` sobre medición propia del motor elegido |
| OpenSearch/Elasticsearch, siendo JVM, no mejora R5 tanto como se espera | Medio | Es una hipótesis a medir en T-CD3, no un supuesto. Si no mejora, se descarta con datos |
| El motor elegido no reproduce el encadenamiento causal de la traza | Rompe Fase 2 §2.1, Fase 5 granularidad C y la hipótesis de GDN | Está en las consultas doradas de T-CD1 como criterio de descarte |

---

## 11. Definition of Done

- Existe una decisión registrada sobre el motor de la capa A, respaldada por mediciones propias sobre el mismo corpus y las mismas consultas, no por comparación de documentación.
- La pertinencia de una TSDB está resuelta explícitamente para **cada capa** (A y B) y consta por escrito, con su justificación.
- Las consultas doradas dan el mismo resultado antes y después de la migración (T-CD9).
- El piso global de `capacidad.py` refleja costos **medidos** del stack resultante.

---
*Creado: 2026-08-26 · Versión del plan: 0.9.0*
