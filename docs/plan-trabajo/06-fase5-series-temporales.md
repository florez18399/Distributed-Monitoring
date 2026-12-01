# Fase 5 — Creación de Series Temporales a partir de las Trazas Almacenadas

**Versión del plan:** 0.42.0 · **Última edición:** 2026-11-10
**Corresponde a:** `PlanTrabajo.txt` punto 5

## Objetivo

Diseñar y construir el pipeline de transformación **traza → serie temporal multivariada**, resolviendo explícitamente las 3 decisiones de diseño (granularidad, estadísticos, estructura de salida) que determinan qué modelos pueden consumir el dataset resultante, y produciendo esa transformación como un artefacto versionado y reproducible — no como una consulta ad hoc.

## Diagnóstico actual

> ⚠️ **El primer párrafo describe el banco v1** (`trazas_logs_v5`, particiones de Hive) y se conserva
> como histórico; el esquema vivo es `banco.trazas`, **20 columnas**. Lo vigente, y lo que hay que
> leer, está en el párrafo siguiente y en
> `artefactos-fase5/inventario-series-temporales.md` (2026-09-15).
>
> **Dato de operación que condiciona todo dataset nuevo** *(2026-10-24)*: hay un **hueco de ingesta
> de 7 d 19 h**, del `2026-10-16 08:31:47` al `2026-10-24 03:15:50`, que debe declararse ventana
> excluida — es exactamente lo que T-205 instrumentó y `ventanear.py` todavía no aplica. Corpus
> actual: 19 470 196 filas, 1 147 MiB.

El esquema de `trazas_logs_v5` (`sql/create-tables.sql`, confirmado contra el envoy access log template) ya contiene los 12 campos de `PlanTrabajo.txt` punto 5, más 3 derivados (`consumer_type`, `source_zone`, `source_service` — calculados por el compactador para backfill) y 5 columnas de partición (`zona`, `year`, `month`, `day`, `hour`). Un detalle a resolver temprano: `query_params` se persiste como `varchar` (string), no como `Map<String,String>` — si algún estadístico de Fase 5 necesita inspeccionar parámetros individuales, hay que decidir si se parsea en la ETL de esta fase o se reserta el esquema de captura (impacto en Fase 1/Fase 4, no solo aquí).

~~Hoy no existe ningún job de transformación traza→serie~~ — **desde el 2026-09-09 sí existe**: `banco-v2/tools/ventaneo/`, con el catálogo del Eje 2 en un fichero propio y el ventaneo parametrizado en los tres ejes. El destino existía desde el 2026-08-27 (`banco.series`, `banco.datasets`, T-CD6). El párrafo de arriba describe el esquema del banco **v1** (`trazas_logs_v5`, particiones de Hive) y se conserva como histórico: el esquema vivo es `banco.trazas`, **20 columnas** (`causa_error` desde el 2026-09-09, `flags_envoy` desde el 2026-09-11). **Inventario vigente de columnas, estadísticos, datasets y formas de consulta: `artefactos-fase5/inventario-series-temporales.md` (2026-09-15).**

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

- [x] ~~Decidir el tratamiento de `query_params`~~ — **la respuesta de 2026-08-26 ya no vale, porque la premisa cambió.** Entonces se midió `NULL` en 491 317 de 491 317 filas (100 %) y se concluyó que no había nada que parsear. Era cierto: el generador nunca emitía *query string*. **Desde el 2026-09-09 sí lo emite** (E-4: la columna llevaba 2,5 M de filas muerta, y un estadístico no se puede construir sobre una constante). El conjunto es fijo y pequeño —cuatro valores en `BROWSING`, tres en `SELECTING`— y la vista materializada ya lo separa del path, así que **no ensucia `endpoint`**. Sigue sin hacer falta parsearlo a `Map`: como cadena basta para segmentar por categoría si algún estadístico lo pide.
- [x] ~~**T-CD6**~~ ✅ **resuelta 2026-08-27: la capa B lleva base de datos, y es el mismo ClickHouse.** Componentes nuevos: **cero**. La salida de esta fase se escribe en dos tablas que ya existen:

  | tabla | contenido | motor |
  |---|---|---|
  | `banco.series` | una fila por `(dataset_id, zona, granularidad, entidad, ventana_ini, estadistico, valor)` | `ReplacingMergeTree` |
  | `banco.datasets` | catálogo: ventana, stride, granularidad, estructura, estadísticos, rango, campaña, partición train/test | `ReplacingMergeTree(creado)` |

  **Por qué formato largo y no ancho.** El catálogo de estadísticos (Eje 2) y la granularidad (Eje 1: A/B/C) **son variables experimentales de esta tesis**, no constantes. Una tabla ancha —una columna por `servicio×estadístico`— obligaría a un `ALTER TABLE` por cada estadístico añadido y a una tabla distinta por granularidad. En formato largo, ampliar el catálogo no toca el esquema. La **Estructura 1** (matriz plana) se reconstruye con un pivote en la consulta; la **Estructura 2** (tensor 3D) se exporta desde ahí.

  **Por qué `ReplacingMergeTree`.** El ventaneo se va a reejecutar muchas veces mientras se afina el catálogo. Con `ORDER BY` como clave de reemplazo, repetir la ETL sobre un `dataset_id` existente es **idempotente** en vez de duplicar — y este banco ya perdió tiempo una vez persiguiendo duplicados inexistentes (T-DUP1).

  **Lo que no cambia:** Fase 7 sigue leyendo tensores desde ficheros (`.npy`/Parquet). La base de datos es el **registro canónico** y la fuente del panel 6.3; el fichero es una materialización exportada desde ella. Son las dos cosas.

  Efecto sobre el checklist: la casilla «versionar cada dataset generado con metadatos» deja de ser una convención de nombres de fichero y pasa a ser un `INSERT` en `banco.datasets`.
- [~] **T-038** — *(Los datasets que respaldan esta medición se purgaron con el corpus viejo el 2026-09-26; el criterio y el método siguen vigentes.)* *Verificado 2026-09-15 sobre corpus limpio (W = 300 s, una semana simulada): fase activa laborable p05 69–415 ✓; fase activa de fin de semana `auth-api` 18 y `payments-api` 20 (límite); valle 2–12 ✗ por diseño. Ver `14-evaluacion-por-fase.md §2`.* **REESCRIBIR: el criterio va condicionado a la fase del ciclo, y la tasa no hay que subirla.** *(medido 2026-09-09 con el job ya construido — ver `15-registro-abierto.md §4.1`)* Global, «p05 ≥ 20» falla en 5 de 6 casos del barrido; **condicionado a la fase activa se cumple en 5 de 6** (arq-a W=300 s: p05 = 39 · arq-b W=60 s: 76). Lo que falla es el valle, **por diseño**, y aplanarlo le quitaría al experimento su parte más informativa: es donde los detectores producen falsos positivos. Lo que sí queda confirmado es que **la cota depende de la topología** (3–5× entre B y A a igual ventana) y que hay que reportarla como covariable. 

  **Segunda mitad de T-038, resuelta el 2026-09-11: «repartir la presión».** Era la
  parte que quedaba, y medida resultó ser peor de lo que el plan la describía. No es
  que *un servicio* concentrara la señal: es que **la arquitectura A entera producía
  variable dependiente exactamente cero** — sus cuatro columnas daban `shed`,
  `deadline`, `dependencia` y `degradado` en 0 durante 42 h de corpus limpio.
  Comparar detectores entre A y B era comparar *«detectar algo»* contra *«detectar
  nada»*, y el eje principal de la tesis tenía un punto usable, no dos.

  La causa no era la configuración del nodo sino **la topología**. `payments-api`
  está declarado como gemelo de `pricing-api` (carga 2,2 vs 2,5 · `en_vuelo` 5 vs 6 ·
  cpu 120m vs 150m), pero la cadena lineal de A tiene atrición —
  `gw → catalog(192k) -0,4→ orders(86k) -0,5→ payments(43k)` — mientras el fan-out
  de B llama a `pricing` con probabilidad 1,0 y le entrega 210k. **Mismo punto de
  operación declarado, 4,9× menos tráfico.**

  El cociente que gobierna el codo es adimensional — `concurrencia_pico / en_vuelo`:

  | recurso | conc. pico | `en_vuelo` | cociente | shedding |
  |---|--:|--:|--:|--:|
  | `pricing-api-1` | 3,77 | 6 | **0,63** | 1,135 % |
  | `payments-api-1` | 0,36 | 5 | **0,072** | 0 % |

  Bajar `en_vuelo` no podía arreglarlo: igualar el cociente exigía `en_vuelo = 0,57`,
  que no es un entero positivo. Por eso **sube la carga** (2,2 → 6,0) en vez de bajar
  el techo — el nodo entra en su propio codo **por trabajo real**, que es el requisito
  no negociable de Fase 4 §0: inyectar la causa, no el síntoma.

  Consecuencia buscada, y la razón de tocar `payments` y no otro nodo: cuando
  `payments` rechaza, `orders-api` ve un fallo de **dependencia real** y lo propaga a
  `catalog-api`. Un solo cambio enciende tres de las cuatro columnas **por el camino
  causal**, no por declaración — igual que el mecanismo D en B.

  Texto original: *(nueva 2026-09-05, doc 13 §II.2)*
  La ventana no es un hiperparámetro libre: tiene cota inferior estadística. Medido sobre 24 h, con
  W=30 s el servicio más pobre (`a/auth-api`) **no tiene ninguna fila en el 38 % de las ventanas** y
  su p05 es **1**; un p95 sobre una muestra es esa muestra y una curtosis no existe. Objetivo:
  **p05 ≥ 20 filas por ventana en el servicio más pobre**, para la ventana más corta del barrido —
  el criterio va sobre el **p05**, no sobre la media, porque las personas llegan a ráfagas.
  *Hallazgo asociado:* la cota inferior **depende de la topología** (30 s es holgada para B, con
  fan-out p=1,00 y cobertura 88–90 %, y está rota para A, que adelgaza el tráfico en cada salto).
  Mientras el piso no se alcance, **la adecuación de muestreo es una covariable del eje de
  complejidad** y hay que reportarla en toda comparación A contra B.
- [ ] **T-041 — barrido de ventanas a escala de sistema IT, no solo de comparativa.** *(nueva 2026-09-05, BITÁCORA §18.3)* Las tres ventanas del doc 13 (30 s / 60 s / 300 s) sirven para comparar modelos entre sí, pero un sistema real lleva **tendencias y ciclos** y el objetivo es que el modelo detecte la salida del comportamiento normal. Añadir las escalas **hora, jornada, día y semana**. Dos precondiciones: el ciclo semanal no existe todavía (T-213) y hay que fijar la **razón ventana/periodo del ciclo**, porque con `TIME_ACCELERATION=300` un día simulado dura 2 h de reloj — lo que importa no es la unidad absoluta. *(Nota 2026-09-15: desde el 2026-09-09 la aceleración es **150** — 1 día simulado = 1 h, 1 semana = 7 h — y el ciclo semanal existe (T-213 ✅). La primera precondición está cumplida.)* *(Nota 2026-11-10: el ciclo semanal **se eliminó** por D-2.9 —`CICLO_SEMANAL=0`—, así que la escala «semana» vuelve a no tener periodo propio: son siete repeticiones idénticas del día. T-041 puede barrerla igual, pero su resultado se lee como «¿estorba una ventana 7× más larga de lo necesario?», no como «¿necesita el modelo contexto semanal?». Riesgo anotado en Fase 2 §«Riesgos y bloqueos potenciales»; la vuelta atrás es el interruptor.)* *(Nota 2026-11-10, **D-2.11**: el reencuadre cambia lo que T-041 mide. La periodicidad es un **parámetro declarado del motor de tráfico** —T-231 la vuelve una lista de ciclos por arquitectura—, así que la pregunta de T-041 deja de ser «¿qué ventana necesita el modelo?» en abstracto y pasa a ser **«¿encuentra el modelo los ciclos que su arquitectura declara?»**, que es falsable. El límite es de captura, no de concepto: aprender un ciclo pide 3–5 periodos, o sea 3–5 h de reloj para el diario, 21–35 h para el semanal y ≈ 90 h para el mensual. T-041 debe declarar, por ciclo barrido, cuántos periodos contiene el corpus.)*
- [ ] **T-039 — purga de ancho W en cada corte, y partición de tres vías.** *(nueva 2026-09-05, doc 13 §II.4)*
  Con `s = W/2` el corte no cae entre dos ventanas: cae **dentro** de una (`W/s − 1` ventanas
  cruzan). Y como el entrenamiento es no supervisado sobre `NORMAL`, un fallo no puede filtrarse:
  las fugas reales son el **solapamiento**, el **régimen de tasa** y la **calibración del umbral**.
  `banco.datasets.particion` necesita el valor **`calibracion`** además de `train`/`test`/`mixto`.
- [x] ~~Implementar el job de ventaneo~~ ✅ **2026-09-09: `banco-v2/tools/ventaneo/`.** `catalogo.py` (19 estadísticos, **cada uno con el mecanismo de Fase 4 que lo justifica** — sin ese campo un estadístico no entra, que es la barrera contra la explosión combinatoria que este mismo eje pedía) y `ventanear.py`, parametrizado en los tres ejes: `--granularidad`, `--estadisticos`, `--ventana/--stride`. Ventanas **solapadas sin autojoin**: con `W = k·s` cada fila pertenece a exactamente `k` ventanas y se replica con `ARRAY JOIN range(k)` en un solo barrido. Idempotente por `dataset_id`.
- [x] ~~Implementar Estructura 1 (matriz plana) con granularidad A~~ ✅ **2026-09-09.** Ocho datasets catalogados en `banco.datasets`, **124 716 filas** en `banco.series`. ⚠️ Son **exploratorios**: se construyeron sobre el corpus anterior a la discontinuidad del 2026-09-09 (E-17) para validar el job. El primer dataset utilizable por Fase 7 hay que generarlo sobre corpus posterior a esa frontera.
- [ ] Validar el dataset generado contra al menos una campaña de fallos conocida de Fase 4 (confirmar visualmente/estadísticamente que el fallo inyectado se refleja en las columnas esperadas).
- [ ] Implementar Estructura 2 (tensor 3D) usando el grafo de Fase 3 como esqueleto de nodos.
- [x] ~~Implementar granularidad C (por arista)~~ ✅ **2026-09-09, y NO estaba bloqueada por A1.** Reproduce exactamente las **11 aristas de los manifiestos** (6 en arq-a, 5 en arq-b). Con una condición no negociable: **normalizar el exterior**. `source_service` lleva el id de sesión de la persona y tiene **215 955 valores distintos de 215 961** (E-16); usarlo tal cual da un dataset de 215 961 «aristas» de una observación cada una. El exterior es **un** nodo del grafo, no doscientos mil.
- [ ] (Opcional) Implementar Estructura 3 (matrices de correlación multi-escala) si el análisis de cascada lo justifica.
- [x] ✅ **Verificado 2026-09-15:** lo cubre `banco.datasets` (ventana, stride, granularidad, estadísticos, rango, campaña, partición, notas). Versionar cada dataset generado con metadatos: ventana, stride, granularidad, estadísticos incluidos, arquitectura de origen (Fase 3), campaña de fallos de origen (Fase 2/4) — convención inspirada en `[Lavin-2015-NAB]`.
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
*Última edición: 2026-09-09 · Versión del plan: 0.16.0*
