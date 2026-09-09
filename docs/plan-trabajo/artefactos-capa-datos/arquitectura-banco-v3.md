# Arquitectura del banco v3 — la cadena y los cuatro planos de aislamiento

**Versión del plan:** 0.11.0 · **Creado:** 2026-08-27
**Estado:** desplegado y verificado (`k8s/scripts/verificar-e2e.sh` → 22/22)
**Versión visual:** https://claude.ai/code/artifact/7e5729f2-6329-4b9d-bedc-7fc3ad079b62 *(privada; compartible desde el menú de la página)*

---

## 1. La cadena completa

```
                        ┌──────────────────────────────────────────┐
                        │  namespace  arq-a   (una arquitectura)   │
                        │                                          │
   mock-traffic  ─HTTP─▶│  api-gateway ──▶ catalog ──▶ orders ──▶ … │
   -generator           │                    │          │           │
        │               │                 ┌──┴──────────┴───┐       │
        │               │                 │ pod de servicio │       │
        │               │                 │  core  (app)    │       │
        │               │                 │  envoy (sidecar)│       │
        │               │                 │  fluent-bit     │       │
        │               │                 └────────┬────────┘       │
        │               │                          │ access.log      │
        │               │                          ▼  (12 campos)    │
        │               │                   ┌─────────────┐          │
        │               │                   │  broker-0   │  Kafka   │
        │               │                   │  4.3.1      │  4.3.1   │
        │               │                   └──────┬──────┘          │
        └───────────────┴──────────────────────────┼─────────────────┘
                                                   │ topic envoy-logs
   ┌───────────────────────────────────────────────┼───────────────────────┐
   │  namespace  banco-base   (PISO GLOBAL, uno solo para todo el banco)   │
   │                                               ▼                       │
   │   ┌───────────────────────────────────────────────────────────────┐   │
   │   │  ClickHouse 25.8                                              │   │
   │   │                                                               │   │
   │   │   banco.kafka_a  (ENGINE = Kafka, JSONAsString)               │   │
   │   │          │                                                    │   │
   │   │          ▼  banco.mv_a  — vista materializada                 │   │
   │   │             parsea el JSON anidado y deriva                   │   │
   │   │             consumer_type · source_zone · source_service      │   │
   │   │             e inyecta la constante  zona = 'a'                │   │
   │   │          │                                                    │   │
   │   │          ▼                                                    │   │
   │   │   ══ CAPA A ══  banco.trazas          (18 columnas)           │   │
   │   │      PARTITION BY (zona, toYYYYMMDD(event_timestamp))         │   │
   │   │          │                                                    │   │
   │   │          │  Fase 5 · ventaneo y estadísticos, en SQL          │   │
   │   │          ▼                                                    │   │
   │   │   ══ CAPA B ══  banco.series  +  banco.datasets               │   │
   │   │                 (formato largo)   (catálogo)                  │   │
   │   └───────────────────────────────────────────────────────────────┘   │
   │            │                        │                    │            │
   │            ▼                        ▼                    ▼            │
   │        Grafana                exportación           global-redis      │
   │   6.1 operativo               .npy / Parquet        (kind: cache,     │
   │   6.2 ground truth                  │               fuera de la ruta  │
   │   6.3 features ◀────────────────────┘                de trazas)       │
   │   6.4 comparativo                   ▼                                 │
   │                                  Fase 7                               │
   │                          USAD · OmniAnomaly · GDN · TranAD            │
   └───────────────────────────────────────────────────────────────────────┘
```

Nueve componentes hacían antes el trabajo del recuadro de ClickHouse: `trino`,
`trino-worker-0`, `trino-worker-1`, `namenode`, `datanode`, `hive-metastore`,
`metastore-db`, `hive-sync-service` y `spark-processor`.

## 2. Los cuatro planos de aislamiento

Una arquitectura del banco está aislada en cuatro planos independientes. Los tres
primeros ya lo estaban antes de la migración; el cuarto se cerró el 2026-08-27.

| # | plano | mecanismo | qué garantiza |
|---|---|---|---|
| 1 | **Cómputo y red** | un **namespace** `arq-<id>` propio: malla, gateway, DNS y cuotas | un fallo inyectado en `arq-b` no alcanza a `arq-a`; los nombres cortos (`catalog-api`) solo resuelven dentro de su zona |
| 2 | **Transporte** | un **broker Kafka propio** por arquitectura, con su `StatefulSet` y su PVC de 10 Gi | saturar o matar el broker de una zona —un fallo de Fase 4— no toca el de las demás |
| 3 | **Escritura** | una tabla `Kafka` y una vista materializada **por arquitectura** (`kafka_<id>`, `mv_<id>`), cada una con su `kafka_group_name` | *offsets* independientes: reiniciar la ingesta de una zona no reprocesa las otras |
| 4 | **Almacenamiento** | **`PARTITION BY (zona, toYYYYMMDD(event_timestamp))`** | las filas de cada arquitectura viven en partes físicas propias y se pueden borrar sin tocar a las demás |

### El plano 4 era el hueco

Hasta el 2026-08-27 la clave de partición era solo `toYYYYMMDD(event_timestamp)`.
Una arquitectura era, en el almacenamiento, **un valor de columna**: las filas de
`a` y las de `b` acababan en la misma parte física.

La consecuencia no era de rendimiento sino de método experimental: **repetir una
campaña de Fase 4 sobre una sola arquitectura exigía un `DELETE` lógico** —en
ClickHouse una mutación, cara y asíncrona— en vez de tirar un directorio. Con la
zona al frente de la clave de partición:

```sql
ALTER TABLE banco.trazas DROP PARTITION ('b', 20260826);   -- instantáneo
```

**Coste:** el número de partes pasa de `días` a `zonas × días`. Con 8
arquitecturas y 30 días son 240, muy por debajo del millar que ClickHouse
recomienda como techo.

**Verificado en `verificar-e2e.sh` §9:** la zona encabeza la clave de partición, y
**cero** partes mezclan zonas. Esa segunda comprobación es la que importa — si una
sola parte mezclara dos zonas, `DROP PARTITION` por arquitectura dejaría de ser
seguro y el aislamiento sería ficticio.

## 3. Lo que se comparte, y por qué debe compartirse

El **piso global** (`banco-base`) es deliberadamente único: ClickHouse, Grafana,
Redis, el gateway principal y el generador de tráfico. Es el término
`PISO_GLOBAL` del modelo de capacidad de `dimensionamiento-recursos.md §5`, y
replicarlo por zona es justo lo que hacía que solo cupieran dos arquitecturas.

```
COSTO = PISO_GLOBAL + Σᵢ ( INFRA_POR_ZONA + COSTO_ARQUITECTURA(i) )
          896 Mi              784 Mi              544 Mi   (malla de 4 nodos)
```

Medido el 2026-08-27 con `tools/banco-metrics/capacidad.py`:

| término | valor | se replica por zona |
|---|--:|:-:|
| Piso global | 896 Mi | no |
| Infra de ingesta (Kafka + consumer-test) | 784 Mi | **sí** |
| Malla de aplicaciones (4 nodos) | 544 Mi | **sí** |
| **Margen con una arquitectura desplegada** | **9 360 Mi** | |
| **Arquitecturas que caben** | **8** | |

**La compartición de datos no rompe el aislamiento porque el aislamiento es la
clave de partición.** Compartir el *broker* sí lo rompería: cabrían 17
arquitecturas en vez de 8, pero un fallo de Kafka inyectado en una zona afectaría
a todas, y Kafka **es un objetivo de fallo de Fase 4**. Ese es el contenido real
de **T-708**, y con 8 arquitecturas cabiendo ya no hace falta tomar ese atajo:
H6 pide tres pilotos simultáneas.

## 4. Reproducibilidad

Ninguna imagen desplegada tiene etiqueta flotante (**T-036**, cerrada 2026-08-27):

| componente | imagen |
|---|---|
| Motor de datos | `clickhouse/clickhouse-server:25.8` |
| Cola | `apache/kafka:4.3.1` |
| Proxy de servicio | `envoyproxy/envoy:v1.35.3` |
| Recolector de logs | `fluent/fluent-bit:2.2` |
| Dashboards | `grafana/grafana-oss:13.0.2` |
| Caché | `redis:7.4.11-alpine` |
| Gateway principal | `nginx:1.31.4-alpine` |
| Aplicación | `generic-app:2.0` |
| Generador de tráfico | `mock-traffic-generator:2.0` |

`verificar-e2e.sh` §9 falla si alguna vuelve a `:latest`, `:alpine` o `:stable`.

---

*Ver también: `comparativa-motores.md` (por qué ClickHouse), `ESTADO-ACTUAL.md §14`
(la migración) y `§15` (aislamiento, capa B y reproducibilidad).*
