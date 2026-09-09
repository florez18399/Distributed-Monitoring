# Fase 5 — Creación de Series Temporales a partir de las Trazas Almacenadas

**Versión del plan:** 0.14.0 · **Última edición:** 2026-08-27
**Corresponde a:** `PlanTrabajo.txt` punto 5

## Objetivo

Diseñar y construir el pipeline de transformación **traza → serie temporal multivariada**, resolviendo explícitamente las 3 decisiones de diseño (granularidad, estadísticos, estructura de salida) que determinan qué modelos pueden consumir el dataset resultante, y produciendo esa transformación como un artefacto versionado y reproducible — no como una consulta ad hoc.

## Diagnóstico actual

El esquema de `trazas_logs_v5` (`sql/create-tables.sql`, confirmado contra el envoy access log template) ya contiene los 12 campos de `PlanTrabajo.txt` punto 5, más 3 derivados (`consumer_type`, `source_zone`, `source_service` — calculados por el compactador para backfill) y 5 columnas de partición (`zona`, `year`, `month`, `day`, `hour`). Un detalle a resolver temprano: `query_params` se persiste como `varchar` (string), no como `Map<String,String>` — si algún estadístico de Fase 5 necesita inspeccionar parámetros individuales, hay que decidir si se parsea en la ETL de esta fase o se reserta el esquema de captura (impacto en Fase 1/Fase 4, no solo aquí).

Hoy no existe ningún job de transformación traza→serie: el consumo actual (`queries.txt`, Grafana) opera directamente sobre filas de traza o agregados puntuales de dashboard, no sobre matrices de ventana temporal. **Desde el 2026-08-27 sí existe el destino**: `banco.series` y `banco.datasets` (T-CD6, ver checklist).

## Marco conceptual aplicable

`[Nedelkoski-2019]` (granularidad por endpoint), `[Zhang-2019-MSCRED]` (granularidad por arista + matrices de correlación cruzada), `[Christ-2018-tsfresh]` (catálogo de estadísticos), `[Lavin-2015-NAB]` (convenciones de formato/metadatos de benchmark), y los 4 papers de modelo (`[Audibert-2020-USAD]`, `[Su-2019-OmniAnomaly]`, `[Deng-2021-GDN]`, `[Tuli-2022-TranAD]`) en tanto cada uno impone requisitos de forma de entrada distintos.

## Eje 1 — Granularidad de columna: decisión propuesta por modelo, no una única elección global

| Opción | Descripción | Modelos que la requieren/favorecen |
|---|---|---|
| A — Por servicio (`id_recurso`) | 1 columna = 1 estadístico de 1 servicio | USAD, OmniAnomaly, TranAD (multivariado estándar, no requieren estructura de grafo explícita) |
| B — Por endpoint (`id_recurso` + `endpoint`) | 1 columna = 1 estadístico de 1 endpoint específico (`[Nedelkoski-2019]`) | Útil para capturar *partial failure por endpoint* (Fase 4) — sin esta granularidad, ese tipo de fallo es invisible en la serie resultante |
| C — Por arista origen-destino (`id_consumer` + `id_recurso`) | 1 columna = 1 estadístico de una relación de llamada | GDN, MSCRED-style (`[Zhang-2019-MSCRED]`) — GDN en particular necesita el grafo de Fase 3 como estructura, y esta granularidad es la que puebla los pesos de las aristas de ese grafo |

**Recomendación:** implementar A primero (habilita 3 de los 4 modelos con el menor esfuerzo), luego C (habilita GDN, y usa el grafo ya producido por Fase 3 §3.2 como esqueleto), y B como refinamiento opcional cuando se necesite evaluar específicamente *partial failure por endpoint* (Fase 4).

## Eje 2 — Estadísticos por ventana temporal

Organizar el catálogo en las 4 familias mencionadas por `PlanTrabajo.txt`, con ejemplos concretos calculables directamente sobre los campos existentes:

| Familia | Estadísticos propuestos | Campo(s) fuente |
|---|---|---|
| Nivel (valor central) | media, mediana de `time_transaction`; tasa de requests por ventana | `time_transaction`, conteo de filas |
| Dispersión (variabilidad) | desviación estándar, IQR, coeficiente de variación de `time_transaction` | `time_transaction` |
| Forma (distribución) | skewness, kurtosis, percentiles p50/p95/p99 de `time_transaction` (crítico para heavy-tail y shapelet de Fase 4) | `time_transaction` |
| Calidad | tasa de error (`status_response >= 500`), tasa de 4xx, tasa de timeout/omission (ausencia de respuesta, requiere joinear con requests emitidos si Fase 4 implementa omission), tamaño promedio de respuesta | `status_response`, `resp_body_size`, `req_body_size` |

`[Christ-2018-tsfresh]` se usa como catálogo de referencia/librería candidata para no reinventar los cálculos de forma, pero el conjunto final de estadísticos debe mantenerse acotado y justificado por qué tipo de fallo de Fase 4 lo necesita (evitar explosión combinatoria de columnas sin justificación — cada estadístico agregado debe trazarse a al menos un tipo de fallo que lo vuelve observable).

## Eje 3 — Estructura de la matriz resultante: las 3 opciones no son excluyentes

| Estructura | Forma | Modelos objetivo | Nota de implementación |
|---|---|---|---|
| 1 — Matriz plana (STM) | `(T, servicio×estadístico)` | USAD, TranAD, y como entrada base también OmniAnomaly | Formato de salida más simple; se implementa primero |
| 2 — Tensor 3D | `(T, N, F)` — N=servicios, F=features | GDN (y variantes tipo MTAD-GAT si se agregan a futuro) | Requiere el grafo de Fase 3 como índice de N; F se construye con el Eje 2 |
| 3 — Matrices de correlación cruzada multi-escala | Correlación entre pares de series a distintas ventanas (`[Zhang-2019-MSCRED]`) | Alternativa/complemento para GDN, y diagnóstico exploratorio de cascada (Fase 2 §2.1) | La más costosa computacionalmente; se recomienda implementarla al final, y solo si el análisis exploratorio de cascada la justifica |

**Recomendación de secuencia de implementación:** Estructura 1 primero (desbloquea USAD/TranAD/OmniAnomaly de inmediato), Estructura 2 en paralelo a que Fase 3 entregue las 3 arquitecturas piloto con su grafo (desbloquea GDN), Estructura 3 como entregable opcional de análisis, no como bloqueo de ningún modelo.

## Checklist

- [x] ~~Decidir el tratamiento de `query_params`~~ — **respondido por medición 2026-08-26: no hay nada que parsear.** `query_params` es `NULL` en **491 317 de 491 317 filas (100 %)**: el generador de tráfico nunca emite *query string*. La columna se conserva por contrato de esquema, pero ningún estadístico de esta fase puede apoyarse en ella. Ver `11-capa-datos-evaluacion-motores.md` §3.
- [x] ~~**T-CD6**~~ ✅ **resuelta 2026-08-27: la capa B lleva base de datos, y es el mismo ClickHouse.** Componentes nuevos: **cero**. La salida de esta fase se escribe en dos tablas que ya existen:

  | tabla | contenido | motor |
  |---|---|---|
  | `banco.series` | una fila por `(dataset_id, zona, granularidad, entidad, ventana_ini, estadistico, valor)` | `ReplacingMergeTree` |
  | `banco.datasets` | catálogo: ventana, stride, granularidad, estructura, estadísticos, rango, campaña, partición train/test | `ReplacingMergeTree(creado)` |

  **Por qué formato largo y no ancho.** El catálogo de estadísticos (Eje 2) y la granularidad (Eje 1: A/B/C) **son variables experimentales de esta tesis**, no constantes. Una tabla ancha —una columna por `servicio×estadístico`— obligaría a un `ALTER TABLE` por cada estadístico añadido y a una tabla distinta por granularidad. En formato largo, ampliar el catálogo no toca el esquema. La **Estructura 1** (matriz plana) se reconstruye con un pivote en la consulta; la **Estructura 2** (tensor 3D) se exporta desde ahí.

  **Por qué `ReplacingMergeTree`.** El ventaneo se va a reejecutar muchas veces mientras se afina el catálogo. Con `ORDER BY` como clave de reemplazo, repetir la ETL sobre un `dataset_id` existente es **idempotente** en vez de duplicar — y este banco ya perdió tiempo una vez persiguiendo duplicados inexistentes (T-DUP1).

  **Lo que no cambia:** Fase 7 sigue leyendo tensores desde ficheros (`.npy`/Parquet). La base de datos es el **registro canónico** y la fuente del panel 6.3; el fichero es una materialización exportada desde ella. Son las dos cosas.

  Efecto sobre el checklist: la casilla «versionar cada dataset generado con metadatos» deja de ser una convención de nombres de fichero y pasa a ser un `INSERT` en `banco.datasets`.
- [ ] **T-038 — subir la tasa de tráfico ANTES de generar ningún dataset.** *(nueva 2026-09-05, doc 13 §II.2)*
  La ventana no es un hiperparámetro libre: tiene cota inferior estadística. Medido sobre 24 h, con
  W=30 s el servicio más pobre (`a/auth-api`) **no tiene ninguna fila en el 38 % de las ventanas** y
  su p05 es **1**; un p95 sobre una muestra es esa muestra y una curtosis no existe. Objetivo:
  **p05 ≥ 20 filas por ventana en el servicio más pobre**, para la ventana más corta del barrido —
  el criterio va sobre el **p05**, no sobre la media, porque las personas llegan a ráfagas.
  *Hallazgo asociado:* la cota inferior **depende de la topología** (30 s es holgada para B, con
  fan-out p=1,00 y cobertura 88–90 %, y está rota para A, que adelgaza el tráfico en cada salto).
  Mientras el piso no se alcance, **la adecuación de muestreo es una covariable del eje de
  complejidad** y hay que reportarla en toda comparación A contra B.
- [ ] **T-041 — barrido de ventanas a escala de sistema IT, no solo de comparativa.** *(nueva 2026-09-05, ESTADO-ACTUAL §18.3)* Las tres ventanas del doc 13 (30 s / 60 s / 300 s) sirven para comparar modelos entre sí, pero un sistema real lleva **tendencias y ciclos** y el objetivo es que el modelo detecte la salida del comportamiento normal. Añadir las escalas **hora, jornada, día y semana**. Dos precondiciones: el ciclo semanal no existe todavía (T-213) y hay que fijar la **razón ventana/periodo del ciclo**, porque con `TIME_ACCELERATION=300` un día simulado dura 2 h de reloj — lo que importa no es la unidad absoluta.
- [ ] **T-039 — purga de ancho W en cada corte, y partición de tres vías.** *(nueva 2026-09-05, doc 13 §II.4)*
  Con `s = W/2` el corte no cae entre dos ventanas: cae **dentro** de una (`W/s − 1` ventanas
  cruzan). Y como el entrenamiento es no supervisado sobre `NORMAL`, un fallo no puede filtrarse:
  las fugas reales son el **solapamiento**, el **régimen de tasa** y la **calibración del umbral**.
  `banco.datasets.particion` necesita el valor **`calibracion`** además de `train`/`test`/`mixto`.
- [ ] Implementar el job de ventaneo (tamaño de ventana y stride configurables — el tamaño de ventana es además una variable experimental de Fase 7, no un valor fijo de una sola vez).
- [ ] Implementar Estructura 1 (matriz plana) con granularidad A (por servicio) — primer dataset utilizable end-to-end.
- [ ] Validar el dataset generado contra al menos una campaña de fallos conocida de Fase 4 (confirmar visualmente/estadísticamente que el fallo inyectado se refleja en las columnas esperadas).
- [ ] Implementar Estructura 2 (tensor 3D) usando el grafo de Fase 3 como esqueleto de nodos.
- [ ] Implementar granularidad C (por arista) para poblar los pesos de arista del tensor/grafo.
- [ ] (Opcional) Implementar Estructura 3 (matrices de correlación multi-escala) si el análisis de cascada lo justifica.
- [ ] Versionar cada dataset generado con metadatos: ventana, stride, granularidad, estadísticos incluidos, arquitectura de origen (Fase 3), campaña de fallos de origen (Fase 2/4) — convención inspirada en `[Lavin-2015-NAB]`.
- [x] ~~Definir el particionamiento train/test~~ — **resuelto 2026-09-05 (doc 13 §II.4), y es de tres vías:** `entrenamiento` (NORMAL largo, cubriendo el rango completo de tasas del controlador) · `calibración` (NORMAL posterior y disjunto, separado por una purga de ancho W, del que sale el umbral) · `evaluación` (las campañas íntegras, nunca tocadas antes de reportar). «Por campaña» sigue vivo pero como **ablación dentro de la evaluación** —reservar tipos de fallo para responder «¿generaliza a uno que no vio?»—, no como la partición. Implementación en T-039.
- [ ] Generar, además del ventaneo de inferencia, **cortes del histórico de entrenamiento por horizonte** (corto/medio/largo, definidos junto con Fase 7 §3.4) — es una variable experimental nueva (`TESIS.md` OE 1.2.3), distinta del tamaño de ventana de entrada: aquí se trata de cuánta historia `NORMAL` se le da al modelo para entrenar, no de cuántos pasos ve por inferencia.

## Entregables

1. Job de transformación traza→serie (batch) parametrizable en los 3 ejes. **Resuelto 2026-08-26 (T-CD5): la fuente es `banco.trazas` en ClickHouse.** El ventaneo y los estadísticos del Eje 2 se calculan en SQL sobre el motor (`quantileExact`, `stddevPop`, `skewPop`, `kurtPop` son nativos) en vez de traerse las filas a Python. La agregación por 17 columnas sobre 500 000 filas tarda 280 ms, así que el ETL de esta fase deja de ser un problema de ingeniería.
2. Catálogo de estadísticos documentado, cada uno trazado a los tipos de fallo de Fase 4 que lo justifican.
3. Datasets versionados (Estructura 1 mínimo, 2 y 3 según prioridad) con metadatos de reproducibilidad.
4. Reporte de validación: al menos un caso donde se confirme visualmente que un fallo inyectado conocido se refleja en la serie generada.

## Herramientas

- **SQL sobre ClickHouse** para el ventaneo y los estadísticos del Eje 2 (`quantileExact`, `stddevPop`, `skewPop`, `kurtPop` son nativos y exactos), con `pandas`/`polars` solo para dar forma al tensor de la Estructura 2. Spark **ya no existe en el banco** — retirado el 2026-08-26 (T-CD4).
- `tsfresh` (candidato para el Eje 2) o cálculo manual con `numpy`/`scipy.stats` si se prefiere control fino sobre qué estadísticos se calculan (recomendado, para mantener el catálogo acotado y justificado).
- `networkx` (ya introducido en Fase 3) para construir el índice de nodos de la Estructura 2.
- Formato de **exportación** de datasets: Parquet, o `.npz`/`.npy` para los tensores densos de la Estructura 2. El **registro canónico** es `banco.series` (T-CD6); el fichero se exporta desde ahí para alimentar a Fase 7.

## Riesgos y bloqueos potenciales

| Riesgo | Impacto | Mitigación |
|---|---|---|
| El tamaño de ventana óptimo no se conoce a priori (es a la vez una decisión de diseño y una variable experimental de Fase 7) | Puede llevar a regenerar el dataset varias veces | Diseñar el job de ventaneo parametrizado desde el inicio (no hardcodear); tratar la primera versión como exploratoria |
| Granularidad C y Estructura 2/3 dependen de que Fase 3 entregue arquitecturas con más de un patrón de llamada (la cadena lineal actual apenas ejercita el concepto de "arista") | Bloqueo cruzado de fases | Empezar Estructura 1/Granularidad A con los datos ya disponibles de la Fase 1, no esperar a que Fase 3/4 terminen por completo |
| Volumen de datos insuficiente para el mínimo que cada modelo recomienda en su paper original | Entrenamiento en Fase 7 no es representativo | Verificar explícitamente contra la literatura de cada modelo (`[Su-2019-OmniAnomaly]`, `[Tuli-2022-TranAD]`, etc.) qué volumen mínimo de ventanas `NORMAL` se requiere; el volumen ya no es solo un mínimo a satisfacer sino una variable experimental (pregunta abierta #4, resuelta 2026-08-21 — ver Fase 7 §3.4), por lo que la duración total de captura debe cubrir el horizonte "largo" más exigente |

## Dependencias

- Depende de Fase 1 (esquema de trazas confirmado), Fase 3 (grafo de topología para Estructura 2/Granularidad C), Fase 4 (ground truth de fallos para validar el dataset).
- Es prerrequisito directo de Fase 6 (los paneles de features visualizan esta capa) y Fase 7 (el dataset es el insumo de entrenamiento).

## Definition of Done

- Existe al menos un dataset en Estructura 1/Granularidad A, versionado con metadatos completos, validado contra una campaña de fallos conocida.
- El job de transformación es parametrizable (no hay valores de ventana/estadístico hardcodeados sin justificación documentada).

---
*Última edición: 2026-09-05 · Versión del plan: 0.14.0*
