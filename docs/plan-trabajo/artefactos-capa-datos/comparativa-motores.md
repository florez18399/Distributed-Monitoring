# Comparativa de motores de la capa de datos — informe de T-CD3/T-CD4

**Fecha:** 2026-08-26 · **Corpus:** 497 813 filas · **Arbitro neutral:** DuckDB sobre Parquet
**Decisión resultante:** **ClickHouse** (registrada como T-CD5)

---

## 1. Cómo se decidió

El criterio de aceptación se fijó **antes** de medir ningún motor: ocho *consultas doradas*
(`consultas-doradas.sql`) con su resultado numérico exacto, calculado por DuckDB sobre el
corpus congelado. DuckDB arbitra precisamente porque **no es candidato** — no es un servidor,
así que no puede favorecerse a sí mismo.

Un motor que no reproduzca los ocho resultados queda descartado por barato que sea. Esa
regla se escribió antes de saber quién iba a ganar, y se aplicó sin excepción.

Las ocho consultas no son sintéticas: **G5** es literalmente el panel 6.1 de Fase 6,
**G8** es la cadena causal de la que dependen Fase 2 §2.1, la granularidad C de Fase 5 y la
hipótesis de GDN, y **G7** es la agregación por 17 columnas que mató a los dos *workers* de
Trino — convertida aquí de accidente en **prueba de esfuerzo**.

## 2. Resultado

| motor | RSS en reposo | pico en G7 | disco | ingesta | doradas | latencia total |
|---|--:|--:|--:|--:|:-:|--:|
| **ClickHouse 24.8** | **336 MiB** | 580 MiB | **29,9 MiB** | **0,63 s** | **8/8** | **1 399 ms** |
| TimescaleDB 2.17 | 392 MiB | 362 MiB | 30 MB *(comprimido)* | 1,95 s | **8/8** | 7 049 ms |
| QuestDB 8.1.1 | 907 MiB | 885 MiB | 781 MB | 3,96 s | 7/8 | 1 821 ms |
| OpenSearch 2.17 | 971 MiB | — | 88,3 MB | 18,5 s | **2/8** | — |
| *Trino + Hive + HDFS* | *3 910 MiB* | *`OOMKilled`* | *34 MB en 1 527 ficheros* | — | — | — |

## 3. Motor por motor

### ClickHouse — elegido

Gana en las cuatro dimensiones a la vez: menos memoria, menos disco, más rápido, y las ocho
consultas exactas. La agregación por 17 columnas, que con Trino provocaba dos `OOMKilled`,
aquí termina en **280 ms** con un pico de 580 MiB.

Encontró además un defecto **en nuestro esquema, no en el motor**: declarar `id_consumer`
como `String` no-nullable convertía silenciosamente en cadena vacía las **123 filas** que lo
tienen `NULL`. G6 lo detectó al primer intento. Es la primera vez que las consultas doradas
pagan su coste, y fue en el primer candidato.

Lo que cuesta: el *datasource* de Grafana requiere plugin (`grafana-clickhouse-datasource`),
a diferencia de TimescaleDB o QuestDB. Ya no es un obstáculo — T-034 demostró que los
plugins se instalan sin problema.

### TimescaleDB — segundo, y el que hay que recordar

**El único candidato que responde las ocho con SQL estándar, sin dialecto ni rodeos.** Su
compresión columnar lleva 147 MB a 30 MB, a la par de ClickHouse, y su *datasource* de
Grafana es el de PostgreSQL, que viene en el núcleo.

Pierde por velocidad: **5× más lento** en el total, y G6 (cardinalidad) tarda 2,5 s frente a
los 180 ms de ClickHouse. Con el corpus actual da igual; con el horizonte largo de Fase 7 no.

Es el sustituto natural si ClickHouse diera un problema serio, y esa portabilidad tiene
valor: las consultas escritas para él funcionarían en cualquier PostgreSQL.

### QuestDB — descartado, con un aviso que conviene leer

Pierde por consumo: **907 MiB de RAM y 781 MB de disco** — 26 veces el disco de ClickHouse
para el mismo dato, incluso usando `VARCHAR` en vez de `STRING`. Y ~400 MB adicionales en
tablas de sistema (`telemetry_config` 50 MB, `sys.text_import_log` 65 MB).

Pero lo que lo descarta de verdad es otra cosa. **Filtrar por el alias de un agregado
devuelve un resultado silenciosamente falso en vez de un error:**

```sql
SELECT count() FROM (SELECT id_transaccion, count() AS n FROM trazas) WHERE n = 4
-- QuestDB 8.1.1 devuelve 0.  El valor correcto es 20 458.
```

Verificado para `n=1,2,3,4`: los cuatro devuelven **0**, cuando la suma de los cuatro tiene
que ser el total de transacciones. `WHERE n > 0` devuelve **1** en vez de 309 570. `HAVING`
no está soportado — error de sintaxis. Hay dos rodeos que sí funcionan (envolver en
`SELECT * FROM (...)`, o `sum(case when ...)`), así que el motor *puede* dar la respuesta
correcta; lo que no hace es avisar cuando da la incorrecta.

Para este trabajo eso pesa más que los 907 MiB. Este proyecto ya perdió tiempo una vez
persiguiendo un número plausible y falso — el 38,4 % de duplicación fantasma de T-DUP1 — y
la lección fue precisamente esa.

### OpenSearch — descartado por diseño, no por rendimiento

Es el candidato que el encargo nombraba explícitamente, y falla **6 de 8** consultas. No por
lentitud: **por aproximación silenciosa**.

| consulta | OpenSearch | correcto |
|---|--:|--:|
| G7 (agregación por 17 columnas) | **1 000** | 497 813 |
| G2 (grupos por clave de salto) | **1 000** *(truncado)* | 497 813 |
| G3 (transacciones) | **1 000** *(truncado)* | 309 570 |
| G6 `count(DISTINCT id_transaccion)` | 309 008 | 309 570 |
| G6 `count(DISTINCT id_consumer)` | 74 450 | 74 879 |
| G5 p50 de `payments-api` | **37 ms** | 50 ms |

`search.max_buckets = 65535`, muy por debajo de las 309 570 transacciones. Los
`count(DISTINCT)` usan HyperLogLog y los percentiles t-digest: errores del 0,2 % al 0,8 % en
cardinalidad y del **26 %** en un percentil concreto.

Nada de esto es un defecto de OpenSearch. Es la elección de diseño correcta **para un motor
de búsqueda**: responder rápido y aproximado sobre volúmenes enormes. El problema es el
encaje. Este banco existe para producir *ground truth* verificable con el que entrenar
detectores de anomalías; un motor que devuelve `1000` donde la respuesta es `497813`, sin
error ni aviso, es exactamente el tipo de instrumento que esta tesis no puede usar.

Sigue siendo el motor adecuado para *"encuéntrame las trazas que cumplen X"*. Esa no es
ninguna de las preguntas de las Fases 5, 6 y 7.

## 4. La pregunta de las TSDB, cerrada

`11-capa-datos-evaluacion-motores.md` §4 predijo, antes de medir, que la familia adecuada
para la capa A no era «time-series» sino «eventos anchos de alta cardinalidad». Las
mediciones lo confirman, y añaden un matiz que el análisis no anticipaba:

- **InfluxDB** se descartó por análisis, sin medirlo: `id_transaccion` como etiqueta produce
  una serie por traza (309 570 y sin cota).
- **QuestDB**, que sí es una base de datos orientada a tiempo, no falló por cardinalidad
  —la maneja bien, no indexa por etiquetas— sino por consumo y por el fallo silencioso.
- **TimescaleDB**, PostgreSQL con *hypertables*, resultó ser el **segundo mejor candidato**,
  y su punto débil (`count(DISTINCT`) de alta cardinalidad, 2,5 s) es justo el que el
  análisis predijo para los índices B-tree.

**Veredicto:** ninguna base de datos de series temporales gana la capa A, y la capa B —las
~40 series que produce Fase 5— es demasiado pequeña para justificar un motor propio. La
decisión sobre si la capa B necesita base de datos se tomó el **2026-08-27 (T-CD6): sí la lleva, y es este mismo motor** — dos tablas más (`banco.series`, `banco.datasets`), cero componentes nuevos. Ver `ESTADO-ACTUAL.md §15.1`.

## 5. Lo que la migración eliminó

Además del cambio de motor, la medición de T-CD4 mostró que `stream-writer.py` no ejecutaba
ninguna operación con estado — solo `withColumn` fila a fila. Ese trabajo pasó a una vista
materializada dentro de ClickHouse, verificada caso por caso contra los cinco patrones
reales de `id_consumer`.

| término del modelo de capacidad | antes | ahora |
|---|--:|--:|
| Piso global | 4 336 Mi | **896 Mi** |
| Infra de ingesta **por arquitectura** | 2 048 Mi | **784 Mi** |
| Arquitecturas que caben | 2 | **8** |

Componentes retirados: `trino` (coordinador), `trino-worker-0`, `trino-worker-1`,
`namenode`, `datanode`, `hive-metastore`, `metastore-db`, `hive-sync-service`,
`spark-processor`. Nueve procesos sustituidos por uno.

---
*T-CD3 y T-CD4, cerradas 2026-08-26*
