# Inventario de series temporales del banco y cómo se obtienen

**Versión del plan:** 0.18.0 · **Fecha:** 2026-09-15 · **Estado verificado contra:** banco en ejecución
(ClickHouse 25.8.32, Grafana 13.0.2, plugin ClickHouse 4.20.0), no contra el plan.

> **Lo primero que hay que saber:** hoy **no se genera ninguna serie temporal de forma continua.**
> El banco captura **trazas** (una fila por salto) de forma continua. Las series existen de dos
> maneras, y ninguna es un proceso permanente:
>
> 1. **En vivo, calculadas al leer** — Grafana agrega `banco.trazas` en cada consulta (paneles 6.1 y
>    6.5). No se guardan.
> 2. **Materializadas bajo demanda** — `tools/ventaneo/ventanear.py` escribe un *dataset* en
>    `banco.series`. **Los 12 que existían se purgan junto con el corpus del que derivaban
>    (2026-09-26): `banco.series` y `banco.datasets` quedan vacías.** Regenerar uno cuesta 1–2 s;
>    el primero que valga como insumo de Fase 7 será el que se construya sobre una campaña
>    etiquetada.

---

## 1. De la petición a la fila de traza

```
generador ─► main-api-gateway (nginx) ─► api-gateway de la arq. ─► Envoy (sidecar) ─► generic-app
                                                                      │
                                           access.log JSON (1 línea por petición recibida)
                                                                      ▼
                             Fluent Bit ─► Kafka `envoy-logs` (broker propio de cada arquitectura)
                                                                      ▼
                  ClickHouse: banco.kafka_<id> (motor Kafka) ─► banco.mv_<id> ─► banco.trazas
```

Cada Envoy registra **la petición que recibe su servicio**: una transacción que atraviesa 4
servicios deja 4 filas con el mismo `id_transaccion`. La vista materializada añade la constante
`zona` y deriva cuatro columnas; nada más transforma el dato.

### 1.1 Las 20 columnas de `banco.trazas`

| columna | tipo | origen | notas medidas |
|---|---|---|---|
| `date_transaction` | String | Envoy `%START_TIME%` | ISO-8601, **resolución 1 s** |
| `event_timestamp` | DateTime64(3) | MV: `parseDateTimeBestEffort(date_transaction)` | inicio de la petición; siempre `.000` |
| `id_transaccion` | String | Envoy `%REQ(X-REQUEST-ID)%` | identifica la **traza**, no la fila |
| `id_recurso` | LowCardinality | Envoy `%REQ(x-resource-id)%` | `pricing-api-1`; ≠ etiqueta de pod `pricing-api` (R-3) |
| `id_consumer` | Nullable(String) | Envoy `%REQ(X-CONSUMER-ID)%` | `external/user-<persona>-<sesión>` o `<arq>/<servicio>-1` |
| `ip_consumer` / `ip_transaccion` | String | Envoy `%DOWNSTREAM_REMOTE_ADDRESS%` / `%UPSTREAM_HOST%` | `ip_transaccion` = `127.0.0.1:8081` (el core detrás del sidecar) |
| `endpoint` | LowCardinality | Envoy `%REQ(:PATH)%`; MV quita la *query string* | 4 rutas reales en arq-a, 6 en arq-b, + 4 malformadas por servicio de entrada |
| `query_params` | Nullable(String) | MV: lo que sigue a `?` | solo en `BROWSING`/`SELECTING` |
| `tipo_operacion` | LowCardinality | Envoy `%REQ(:METHOD)%` | `GET`; `POST` solo en `CHECKOUT` externo |
| `req_body_size` / `resp_body_size` | Int64 | Envoy `%BYTES_RECEIVED%` / `%BYTES_SENT%` | `resp` lo sortea el motor (`red.resp_bytes_*` del manifiesto) |
| `status_response` | Int32 | Envoy `%RESPONSE_CODE%` | **0 = el llamador cortó** (E-21) |
| `time_transaction` | Int64 (ms) | Envoy `%DURATION%` | acotado por `timeout_ms` de la arista entrante |
| `consumer_type` | LowCardinality | MV: `external` si `id_consumer` empieza por `external/` o es nulo | |
| `source_zone` / `source_service` | LowCardinality / String | MV: partes de `id_consumer` | `source_service` externo lleva la sesión: cardinalidad no acotada (E-16) |
| `zona` | LowCardinality | MV: constante por arquitectura | encabeza la clave de partición |
| `causa_error` | LowCardinality | Envoy `%RESP(X-CAUSA)%`, cabecera que emite el motor | `shed` · `deadline` · `dependencia` · `degradado` · `interno` · `''` |
| `flags_envoy` | LowCardinality | Envoy `%RESPONSE_FLAGS%` | `DC`, `UC`, `UF`, `UT`… · `''` |

**Fronteras del corpus** — ningún dataset debe cruzarlas:

| desde | qué cambió |
|---|---|
| 2026-09-09 05:57 | E-17: `endpoint` acotado, `POST`, `query_params`, `causa_error`, reloj semanal (150 s/h sim) |
| 2026-09-11 01:26 / 01:35 | `flags_envoy` (20ª columna) · `payments-api` con carga 6,0 y `en_vuelo = 5` — **arq-a tiene variable dependiente desde aquí** |

---

## 2. Del salto a la serie: el ventaneo

### 2.1 Los tres ejes (Fase 5)

| eje | variable | valores implementados |
|---|---|---|
| 1 · granularidad (qué es una columna) | `--granularidad` | **A** servicio · **B** servicio × endpoint · **C** arista origen → destino |
| 2 · estadístico (qué resume la ventana) | `--estadisticos` | 20 del catálogo (§3) |
| 3 · estructura (forma de la entrada al modelo) | fuera del job | solo **formato largo** en `banco.series`; Estructura 1 por pivote (§4.2); 2 y 3 **sin implementar** |

Más dos parámetros de ventana: ancho `W` y salto `s` (`W` múltiplo de `s`).

### 2.2 El algoritmo (`ventanear.py`)

1. Filtra `banco.trazas` por `[desde, hasta)` y `zona`.
2. **Ventanas solapadas sin autojoin:** con `W = k·s`, cada fila pertenece a exactamente `k`
   ventanas. Se replica con `ARRAY JOIN range(k) AS d` y se asigna
   `ventana_ini = toStartOfInterval(event_timestamp, s) − d·s`.
3. `GROUP BY zona, entidad, ventana_ini` y calcula en una pasada todos los estadísticos como un
   array de pares `(nombre, valor)`, que un segundo `ARRAY JOIN` convierte en filas.
4. Descarta las `k−1` ventanas truncadas en cada borde del rango.
5. `ALTER … DELETE` del `dataset_id` y `INSERT` en `banco.series` (`ReplacingMergeTree`: idempotente).
6. Registra los ejes, el rango, la campaña y la partición en `banco.datasets`.
7. Imprime la **adecuación de muestreo**: p05 de `n_filas` por entidad (criterio T-038: ≥ 20 en la
   fase activa del ciclo).

Todos los estadísticos son **exactos** (`quantileExact`, `stddevPop`, `skewPop`, `kurtPop`), no
aproximados: fue el criterio que descartó a OpenSearch y QuestDB.

**Una fila de `banco.series`:** `(dataset_id, zona, granularidad, entidad, ventana_ini, estadistico, valor)`.
El instante es el **inicio** de la ventana en `banco.series`; el explorador 6.5 lo dibuja al **final**.

### 2.3 Dimensión resultante (tramo limpio)

| granularidad | arq-a | arq-b | columnas con 20 estadísticos | observación |
|---|--:|--:|--:|---|
| A · servicio | 4 | 4 | **160** | la que usan USAD, OmniAnomaly y TranAD |
| B · endpoint | 16 (4 reales) | 10 (6 reales) | 520 (200 reales) | en arq-a **B = A** + rutas 404: sin diferenciación por endpoint (R-1) |
| C · arista | 6 | 5 | **220** | reproduce las 11 aristas de los manifiestos; insumo de GDN |

---

## 3. Catálogo de estadísticos (Eje 2)

Fuente única: `banco-v2/tools/ventaneo/catalogo.py`. Regla de admisión: cada estadístico se traza a
un mecanismo que lo vuelve observable; si no, no entra. Mecanismos del motor: **A** shedding ·
**B** timeout de arista · **C** deadline propio · **D** propagación (estricta → 503, parcial → 200
degradado) · **E** presión de memoria.

| familia | estadístico | SQL por ventana | mecanismo | comportamiento medido y advertencias |
|---|---|---|---|---|
| muestreo | `n_filas` | `count()` | — | denominador de todo; ventanas con 0 filas **no se emiten** (E-26) |
| nivel | `tasa_req` | `count() / W` | ciclo | sigue la curva ≈ m² (E-23); en arq-a de noche puede ser 0 durante minutos (E-22) |
| nivel | `lat_media` | `avg(time_transaction)` | A, C, E | |
| nivel | `lat_p50` | `quantileExact(0.5)` | A, C, E | |
| dispersión | `lat_desv` | `stddevPop` | A, B, E | |
| dispersión | `lat_iqr` | `p75 − p25` | A, B, E | robusto a la cola |
| dispersión | `lat_cv` | `desv / media` | A, B, E | 0 si la media es 0 |
| forma | `lat_p95` | `quantileExact(0.95)` | A, B, C | |
| forma | `lat_p99` | `quantileExact(0.99)` | A, B, C | en `payments-api` = **timeout de la arista** (2 499 ms), no del nodo |
| forma | `lat_asimetria` | `skewPop` | shapelet / cola | **NaN en ~10 % de ventanas** con W = 60 s (muestras pequeñas) |
| forma | `lat_curtosis` | `kurtPop` | shapelet / cola | ídem |
| calidad | `tasa_error` | `status ≥ 500 / count` | A, B, C, D-estricta | **no incluye status 0** |
| calidad | `tasa_4xx` | `400 ≤ status < 500 / count` | 4xx cliente | la fija el generador (`TASA_MALFORMADAS = 1 %`): **no informa del sistema**; sirve de control de independencia |
| calidad | `tasa_shed` | `causa = shed` | A | solo `pricing-api` y `payments-api` |
| calidad | `tasa_deadline` | `causa = deadline` | C | **0 en todo el corpus limpio** |
| calidad | `tasa_dependencia` | `causa = dependencia` | D-estricta | `orders-api`, `catalog-api`; decae por las probabilidades de arista |
| calidad | `tasa_abortada` *(nuevo)* | `status = 0 / count` | B (lado llamado) | E-21: 1,94 % en `payments-api` |
| calidad | `tasa_degradado` | `causa = degradado` | D-parcial (gray) | solo `edge-api`; responde 200 |
| calidad | `resp_bytes_media` | `avg(resp_body_size)` | D-parcial, E | |
| calidad | `resp_bytes_cv` | `desv / media` de bytes | D-parcial sin cabecera | detecta la degradación aunque no exista `causa_error` |

**Columnas con variable dependiente idénticamente nula en el tramo limpio:** todas las `tasa_*` de
error de `auth-api`, `inventory-api` y `ledger-api`, y `tasa_deadline` en todos. Un modelo recibe
constantes en esas columnas (ver revalidación §3.2).

---

## 4. Series materializadas hoy

### 4.1 `banco.datasets`

**Vacía desde la purga del 2026-09-26.** Los 12 datasets anteriores (`barrido-*`, `a-A-W60s30-*`,
`b-C-W300`, `b-A-W60-postfrontera`, `a-A-W60-primer-pico-con-senal`, `verif-20260915-*`) se
construyeron sobre corpus que ya no existe: mantenerlos habría sido ruido irreproducible. Lo que
demostraron sigue en pie y está documentado aquí: el job funciona en las tres granularidades, tarda
1–2 s por semana simulada, y la adecuación de muestreo (T-038) se cumple en la fase activa laborable.

Un dataset nuevo se genera con el corpus vigente:

```bash
banco-v2/tools/ventaneo/ventanear.py --zona a --granularidad A --ventana 300 --stride 150 \
    --desde '2026-09-26 03:05:00' --hasta '<fin>' --particion train
```

### 4.2 Obtener la matriz plana (Estructura 1) desde `banco.series`

```sql
SELECT ventana_ini,
       groupArray((entidad || '_' || estadistico, valor)) AS fila   -- mapa columna -> valor
FROM banco.series FINAL
WHERE dataset_id = '<id>'
GROUP BY ventana_ini ORDER BY ventana_ini;
```

El docstring de `ventanear.py` remite a un `exportar.py` para las Estructuras 1 y 2 que **no existe**
(E-28). Hasta que exista, el pivote se hace así o en pandas.

---

## 5. Formas de consulta dinámica — evaluación y lo que se construyó

Requisito: en Grafana, **ver el gráfico de cada estadístico y mover la ventana**.

| # | forma | ventana controlada | coste | exactitud | veredicto |
|---|---|---|---|---|---|
| 1 | Agregar por `$__timeInterval` (lo que hace 6.1) | **no** — la decide Grafana según el zoom: un p95 «de 30 s» y uno «de 10 min» no son el mismo estadístico | bajo | exacta | sirve para operar, **no para estudiar estadísticos** |
| 2 | **Ventana deslizante explícita sobre `banco.trazas`** con W y solape como variables | **sí** | 0,05–0,2 s por consulta sobre 7 h–24 h | exacta, **misma expresión que el catálogo** | **implementada: tablero 6.5** |
| 3 | Leer `banco.series` (6.3) | fija al materializar | mínimo | exacta | para inspeccionar **datasets**, no para explorar |
| 4 | Materialización continua con `AggregatingMergeTree` a stride base (p. ej. 10 s) y combinar estados en W | sí, múltiplos del stride base | muy bajo en lectura | exacta para conteos/medias/varianza; **cuantiles aproximados** salvo `quantileExact` (que no ahorra nada) | candidata cuando el corpus crezca ×10; choca con el criterio de exactitud de T-CD5 |
| 5 | Transformaciones de Grafana (*window functions* sobre series ya devueltas) | sí | bajo | solo media/desviación/varianza móviles, **sin cuantiles**, sobre datos ya agregados | insuficiente |

### 5.1 Tablero 6.5 · Explorador de estadísticos

`http://localhost/grafana/d/banco-6-5-explorador` (carpeta *Banco*). Generado por
`tools/paneles/generar-paneles.py`, provisionado en solo lectura.

| variable | valores | efecto |
|---|---|---|
| Arquitectura | multi, del dato | |
| Granularidad | A · servicio / B · endpoint / C · arista | cambia qué es una serie |
| Entidad | multi, del dato (último día) | |
| Estadístico | **multi**, los 19 del catálogo (sin `n_filas`, que tiene panel fijo) | **un gráfico por estadístico elegido** (panel repetido) |
| Ventana W | 30 s · 60 s · 300 s · 900 s · 1 h · 6 h, con su equivalente simulado | ancho del estadístico; **no cambia con el zoom** |
| Solape | sin solape · 50 % · 75 % | stride `s = W/K` |
| Comparar con | nada · día simulado anterior · semana simulada anterior | superpone en discontinua la misma serie desplazada 1 h o 7 h de reloj |

**Cómo mover la ventana:** el selector de tiempo decide qué tramo se mira; arrastrar sobre un gráfico
hace zoom, `Ctrl+Z` lo deshace y las flechas `<` `>` del selector desplazan el rango. Cada punto en
`t` resume `[t − W, t)`. Si el rango no cabe en 1 500 ventanas, el stride crece en múltiplos de W
(ventanas sin solape con huecos entre ellas) y el panel *stride efectivo* lo muestra.

**La comparación con el periodo anterior es la vista más útil para su pregunta de uniformidad:** en
la línea base actual la serie y su semana anterior se superponen casi exactamente; lo que se separe
de su propio pasado es lo que un detector estacional debe marcar.

**Verificado por `/api/ds/query`** (2026-09-15): los 20 estadísticos, consulta actual y de
comparación semanal, 8 series por entidad, 168 ventanas en 7 h con W = 300 s y 50 %, 0 errores; la
granularidad C devuelve las aristas pedidas; ~0,06 s por consulta. **No verificado en navegador:** el
render del panel repetido y el parseo de las variables *custom* (comprobado contra la regla de
parseo de Grafana en el generador, no en pantalla).

### 5.2 Limitaciones conocidas del explorador

- Ventanas sin filas no se dibujan (E-26): en el valle nocturno aparecen huecos, no ceros.
- La granularidad C usa una expresión equivalente a `GRANULARIDADES["C"]` reescrita sin comas (las
  variables *custom* de Grafana separan por comas).
- La fase del ciclo simulado no está en la traza (E-25), así que el eje X es tiempo de reloj.
