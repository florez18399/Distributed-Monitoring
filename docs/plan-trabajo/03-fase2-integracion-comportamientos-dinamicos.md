# Fase 2 — Integración de Comportamientos Dinámicos al Banco Experimental

**Versión del plan:** 0.50.0 · **Última edición:** 2026-12-01
**Corresponde a:** `PlanTrabajo.txt` punto 2

> ## Estado: FASE 2 EN EJECUCIÓN — 53 % · los cuatro mecanismos existen; falta calibrar la línea base
>
> **Aviso de lectura (2026-11-14).** Este encabezado decía «NO COMPLETADA, en pausa» con los cuatro
> mecanismos «no iniciados», y eso dejó de describir el banco hace meses: contradecía el cuerpo del
> propio documento. El estado vigente y verificado está en **`ESTADO-ACTUAL.md`**; el avance sale de
> `./contar-avance.py`, no de esta tabla.
>
> | mecanismo *(numeración de `PlanTrabajo.txt`, no secciones de este fichero)* | estado |
> |---|---|
> | **M-2.0** Instrumentación de recursos del host | ✅ 2026-08-21 — `tools/banco-metrics/`, `artefactos-fase2/linea-base-recursos.md` |
> | **M-2.1** Propagación en cascada | ✅ **real, no simulada** — por el mecanismo D y `politica_dependencia` (D-A); medida de paso en E-60 |
> | **M-2.2** Degradación gradual `I(t)` | ✅ implementada — rampa por actuador (D-H, *fail-slow* de trabajo propio) |
> | **M-2.3** Carga horaria λ(t) | ✅ implementada — `TemporalEngine` + reloj simulado (T-213, T-217, T-218). **Falta solo formalizarla como NHPP** (T-209) |
> | **M-2.4** Escenarios mixtos | 🟡 descriptor y 68 campañas escritas y validadas (T-210, T-216, T-222); **falta la prueba de integración** (T-212) |
>
> **Lo que de verdad falta para cerrar la fase no son los mecanismos: es la línea base.** El error de
> línea base sigue en 0 y hay que llevarlo a la banda 0,5–2 % por transacción (D-2.3) antes de que
> las 67 campañas restantes etiqueten algo con sentido — el camino crítico `T-225 → T-214a–d → T-226`.
> La Definition of Done no está cumplida y no debe darse por cumplida hasta eso.
>
> *(La pausa original —«hasta que H2a esté completo», D-2.2, 2026-08-21— caducó: la migración a
> Kubernetes está cerrada y los mecanismos se construyeron sobre el banco v2, que es lo que D-2.2
> decidía.)*

## Objetivo

Diseñar (no solo enumerar) los cuatro mecanismos que convierten el generador de comportamiento de un modelo Bernoulli estático a un modelo con **memoria temporal, relación causal y variabilidad de carga**: propagación en cascada, degradación gradual con perfil temporal, carga horaria variable (Poisson λ(t)), y escenarios mixtos simultáneos.

> **Nota de alcance:** esta fase define el **diseño conceptual y la interfaz** de estos cuatro mecanismos. Su implementación concreta a nivel de recurso (CPU/memoria/I-O/red) se especifica en la Fase 4, que comparte con esta fase un mismo componente de ingeniería (ver `README.md §3`, nota de fusión Fase 2/Fase 4). Aquí se resuelve el **cuándo y con quién**; en Fase 4 se resuelve el **cómo, a qué nivel de recurso**.

## Diagnóstico de partida y diseño original

> Archivados en `historico/fase2-diseno-original-2026-08-15.md`: describían el banco **v1** y un
> diseño que el v2 no implementó así (`h_i(t)` por Redis, `I(t)` sobre `LATENCY_BASE`/`ERROR_RATE`,
> descriptor con `zone`/`service`/`fault`). Ninguno de esos términos existe hoy. El estado vigente
> es §2.5; el reparto de trabajo, §2.6.

## Marco conceptual aplicable

- **Función de servicio y aislamiento por nodo:** `[Detti-2023-uBench]` — manifiesto + grafo de
  llamadas con medidas de estrés declaradas por nodo, el patrón que este banco sigue.
- **Colas y pérdidas:** `[Kleinrock-1975]` — Little, `M/G/∞`, Erlang-B. Es el aparato de
  `16-manual-de-formulas.md` N8–N9.
- **Cascada:** `[Sigelman-2010-Dapper]`, `[Janssens-2026-TNSM]` — propagación sobre el grafo de
  dependencias explícito del manifiesto, que es lo que acota el radio de explosión.
- **Degradación gradual:** `[Gunawi-2018]` (fail-slow con rampas, no saltos — y el ahogo de cuota
  del cgroup es exactamente ese régimen), `[Blazquez-2021]` (rampa vs. escalón vs. pico).
- **Carga λ(t):** `[NHPP-Reliability]`, `[Arlitt-1997]`, `[Kingman-1961]`.
- **Campañas compuestas:** `[Basiri-2016-ChaosEngineering]` — fallo controlado y dirigido, no ruido.

## Instrumentación de recursos *(§2.0, cerrada 2026-08-21)*

`tools/banco-metrics/` mide host y pods sin dependencias externas: swap **activo** frente a swap
ocupado (`/proc/vmstat`), PSI (`/proc/pressure/*`), consumo de cada pod contra **su propio** límite,
reinicios y OOM, y GPU cuando el driver responde. Emite veredictos (`swap-thrashing`, `oom-kill`,
`contenedor-caido`, `swap-activo`, `contenedor-mem`) y desde el 2026-10-05 los **persiste** en
`banco.salud`, incluido el caso sano —porque la ausencia de fila no se distingue de «nadie midió».

Es prerrequisito de toda medición de esta fase: una ventana capturada mientras el host se asfixiaba
no es una observación del fenómeno, es una observación del host, y es indistinguible de un fallo
inyectado. Esa es la regla T-205. Línea base histórica del v1:
`artefactos-fase2/linea-base-recursos.md`.

**GPU:** la RTX 3060 de 12 GB está conectada; `nvidia-smi` falla por desajuste entre el módulo
595.84 y las librerías 595.91 (se corrige reiniciando el host, `ESTADO-ACTUAL.md §5`). Hasta
entonces ninguna estimación de tiempo de entrenamiento de Fase 7 está validada empíricamente.

### La regla de validez de ventanas (T-205)

Una ventana con veredicto `swap-thrashing`, `oom-kill` o `contenedor-caido` **se descarta o se
repite**; `swap-activo` y `contenedor-mem` se registran como condición, no invalidan. La consulta
que la aplica sobre un dataset ya ventaneado:

```sql
SELECT v.ventana_ini, v.entidad,
       maxIf(s.veredicto, s.severidad = 'CRIT')          AS descartar,
       groupUniqArrayIf(s.veredicto, s.severidad='WARN') AS condiciones
FROM banco.series AS v
LEFT JOIN banco.salud AS s
  ON s.ts BETWEEN v.ventana_ini AND v.ventana_ini + INTERVAL <W> SECOND
GROUP BY v.ventana_ini, v.entidad
HAVING descartar = ''
```

**Pendiente (T-205):** que `ventanear.py` emita la columna del veredicto junto a cada ventana en vez
de exigir el *join* a posteriori, lo que requiere muestrear `salud` periódicamente durante la
captura — hoy solo se registra cuando alguien lo invoca a mano.

### 2.0b Duplicación de filas — **cerrada corrigiendo su interpretación**

Las seis tareas T-DUP1–T-DUP6 están cerradas: cuatro con la **premisa anulada** (no había
duplicación: los 225 830 «duplicados» eran la relación filas/transacción de 1,61, consecuencia de la
topología), una absorbida y una hecha. Detalle: `artefactos-fase2/duplicacion-analisis.md` e
`historico/fase2-duplicacion-2026-08-25.md`.

| id | actividad | estado |
|---|---|---|
| T-DUP1 | Cuantificar el alcance de la duplicación | ✅ **2026-08-25** — medido: **0 duplicados reales** sobre 225 830 filas; los «duplicados» eran la relación filas/transacción de 1,61 |
| ~~T-DUP2~~ | Correlacionar con los reinicios de `spark-processor` | ⛔ **premisa anulada** |
| T-DUP3 | Barrido de `limits` de Spark | 🔄 **absorbida por T-S1** (Fase 3) |
| ~~T-DUP4~~ | Fijar el límite y verificar duplicación ≈ 0 | ⛔ **premisa anulada** — ya es 0 sin intervención |
| ~~T-DUP5~~ | Investigar la semántica de entrega del pipeline | ⛔ **premisa anulada** |
| T-DUP6 | Documentar el resultado como cierre del hallazgo de Fase 1 §2.1 | ✅ **2026-08-25** |

Lo único que sigue vivo de aquel análisis —**T-DUP7**— es que *saltos por transacción* es una
variable del experimento, no un defecto: entra en el vector de complejidad (Fase 3 §3.4, T-035) y
obliga a Fase 5 a fijar su unidad de análisis, transacción o salto, porque difieren en ese factor.

## Estado de los mecanismos (§2.1–§2.4)

**El reparto de tareas de esta fase está en §2.6**, reescrito el 2026-10-25 contra el banco que hay.
Lo que queda aquí es el estado de los mecanismos de §2.1–§2.4, que ya no son diseño:

- **§2.1 cascada** — implementada como mecanismo D (`politica_dependencia`: estricta · parcial ·
  tolerante). No se implementó `h_i(t)`: la cascada es real, no simulada (D-A, T-206/T-207
  retiradas).
- **§2.2 degradación gradual** — implementada como perfil temporal de la campaña
  (`subida_s` / `meseta_s` / `bajada_s`) sobre las perillas del nodo, no como estado del nodo.
- **§2.3 carga λ(t)** — implementada y verificada: ciclo diario (R² 0,96–0,97), semanal, estacional
  y días atípicos, deterministas por `SEMILLA` (T-213, T-217, T-218). Falta solo formalizarla como
  NHPP explícito en el documento (T-209).
- **§2.4 escenarios mixtos** — el descriptor existe y está validado (§2.4b, T-210); la prueba de
  integración de los tres mecanismos a la vez sigue pendiente (T-212) y **depende de T-214a**,
  porque hoy ninguno dispara.

### 2.4b El descriptor de campaña — **implementado, ya no es diseño**

El diseño de 2026-09-11 se cumplió y está en el repositorio, así que deja de vivir aquí:

- **Esquema**: `banco-v2/tools/campanas/esquema-campana.json` (JSON Schema draft 2020-12),
  validador `validar-campana.py` con 10 casos, 7 negativos. Vocabulario **cerrado**, el mismo que
  acepta el actuador del motor.
- **Conjunto vigente**: 68 campañas, 17 mecanismos × 4 arquitecturas, generadas por
  `generar-campanas.py`. **Configuración y propósito descritos en Fase 4 §4.4.**
- Diseño original y su razonamiento: `historico/fase2-descriptor-campana-2026-09-11.md`.

## 2.5 El motor hoy, y por qué la línea base de error sigue en 0 *(medido 2026-10-24/25)*

### El motor

`banco-v2/apps/generic-app/index.js` (649 líneas, imagen `generic-app:2.2`, los 25 pods de
servicio). Por petición, en este orden: **trabajo real de CPU** en rodajas de 2 ms por
`normal(CARGA_MEDIA, CARGA_SIGMA) × UNIDAD_TRABAJO_MS` → **toque de memoria** → **estado
compartido** (Redis, si el nodo declara `shared-state`) → **llamadas aguas abajo** → **política de
dependencia**. No hay `scenario`, no hay `Math.random() < ERROR_RATE`: la latencia y el error son
consecuencia del trabajo contra los umbrales (D-2.3).

Seis mecanismos, y **solo tres pueden producir un 5xx**:

| | mecanismo | dispara cuando | respuesta | `causa_error` |
|---|---|---|---|---|
| **A** | *shedding* por admisión | `enVuelo ≥ umbral.en_vuelo` | 503 | `shed` |
| B | *timeout* de arista | la llamada aguas abajo excede `arista.timeout_ms` | — (la ve el llamador) | — |
| **C** | plazo propio | `AbortController` vence a `umbral.deadline_ms` | 503 | `deadline` |
| **D** | propagación | una dependencia devuelve ≥ 500 | 503 si `estricta` · 200 recortado si `parcial` | `dependencia` · `degradado` |
| E | memoria residente | `memoria.residente_mb` contra el cgroup | — | — |
| G | bizantino | `bizantino.pct` | **200 con cuerpo corrupto** | — (invisible en la traza) |

Toda respuesta no-normal lleva `X-Causa`, que Envoy escribe en la columna `causa_error`. Es lo que
hace separable el *ground truth* (E-2).

### La medición

Contadores del propio motor, los 25 nodos, desde el arranque tras el reinicio del host:

| | |
|---|--:|
| peticiones atendidas | **1 158 329** |
| **A** — *shedding* | **0** |
| **C** — plazo propio | **0** |
| **D** — dependencia | 8 |
| G — bizantino | 0 *(perilla en 0)* |

24 h de trazas: 1 160 667 filas, **4 con 5xx** y 2 523 con 4xx. Los 4xx son **todos** 404 de las
rutas malformadas que el generador manda a propósito: los escribe el *gateway*, no el motor, y
llegan con `causa_error` vacío. **La línea base de error del lado servidor es 0.**

### Por qué

La magnitud que gobierna el mecanismo A es el número de peticiones **simultáneamente en vuelo**.
En un servicio no saturado esa cuenta es Poisson de media `L = λ · E[S]` (ocupación M/G/∞), y es
**insensible a la forma del tiempo de servicio** — de modo que `carga.sigma` no mueve nada aquí.
Medido sobre 24 h:

| arq | nodo | λ (req/s) | E[S] | **L** | `en_vuelo` | `m`/`L` | **P(*shed*)** |
|---|---|--:|--:|--:|--:|--:|--:|
| a | `catalog-api` | 0,8427 | 63,2 ms | 0,0533 | 29 | 545× | 10⁻⁶⁸ |
| a | `orders-api` | 0,3725 | 120,1 ms | 0,0447 | 16 | 358× | 10⁻³⁵ |
| a | `payments-api` | 0,1852 | 153,0 ms | 0,0283 | 5 | 176× | 1,5·10⁻¹⁰ |
| b | `pricing-api` | 0,9033 | 67,5 ms | 0,0610 | 6 | 98× | 6,7·10⁻¹¹ |
| c | `price-c` | 0,4257 | 162,3 ms | 0,0691 | 6 | 87× | 1,4·10⁻¹⁰ |
| c | `front-c` | 0,8589 | 155,7 ms | 0,1337 | 28 | 209× | 10⁻⁵⁴ |
| d | `payment-d` | 0,4989 | 170,3 ms | 0,0850 | 6 | 71× | 4,8·10⁻¹⁰ |
| d | `edge-d` | 0,8388 | 188,6 ms | 0,1582 | 26 | 164× | 10⁻⁴⁸ |

El umbral está entre **71× y 545×** por encima de la concurrencia media. El cero no es un defecto
de muestreo: es la respuesta correcta.

El mecanismo C tampoco puede dispararse, y **por construcción**: la regla
`deadline ≈ 3–5 × servicio` existe justamente para garantizarlo. El margen más estrecho del banco
es `pricing-api`, con 380 ms de máximo observado contra 650 ms de plazo (1,7×).

Debajo de las dos cosas hay un hecho más simple, medido con `kubectl top` contra el techo
declarado de cada nodo:

> **Ningún nodo del banco pasa del 2,5 % de su `umbral.cpu`.** `catalog-api` 3m de 200m,
> `pricing-api` 7m de 350m, `price-c` 8m de 350m, `edge-d` 3m de 200m.

No hay saturación **sostenida** en ninguna parte, así que ningún umbral de admisión puede
acercarse. Pero la media esconde el mecanismo, y aquí hay que corregir lo que esta sección decía
(E-45): una petición quema un núcleo entero mientras dura, y choca contra la **cuota por periodo**
del cgroup, no contra la media. `umbral.cpu` se traduce en `q = cpu ÷ 10` ms de CPU por cada periodo
de 100 ms, y cada frontera de periodo que el trabajo cruza cuesta `100 − q` ms de reloj sin consumir
CPU:

> con `k = ⌈W/q⌉` y `w = W − (k−1)q`:
> `T(W) = W + (100 − q) · [ (k − 2) + (100 − q + 2w) / 200 ]`  si `W > q`; `T(W) = W` si no.

Esa es la esperanza sobre la fase de llegada dentro del periodo, no la forma alineada al borde
`W + (100−q)(k−1)`, que es el **peor caso** —la petición que llega justo al inicio del periodo— y
sobreestima hasta **+134 %** en los nodos cuyo trabajo apenas cruza la cuota, que son la mayoría del
banco. Derivación, términos y límites de validez: **`16-manual-de-formulas.md` N3**.

Medido el 2026-10-25 en `/sys/fs/cgroup/cpu.stat`, **el *throttling* no desapareció**: `price-c`
agota la cuota en el **25,1 %** de sus periodos y `payments-api` en el **19,9 %**, con **0,98** y
**0,81** ms de espera por cada ms de CPU consumido. Con ese término, más el sobrecoste de rebanado
(N4: el motor cede el bucle de eventos cada 2 ms, a 0,40 ms por ida y vuelta), la función de
servicio reproduce los **25 nodos** con un error absoluto medio del **7,5 %** y **≤ 2 %** en los
cuatro cuellos — `payments-api` 145,0 contra 144,1; `price-c` 144,1 contra 145,6; `pricing-api`
62,6 contra 63,2; `payment-d` 145,0 contra 147,5. Tablas completas:
`artefactos-fase2/validacion-modelo-2026-10-25.md`.
En los cuellos, **casi la mitad del tiempo de servicio es espera de cuota**; en las entradas manda el
subárbol. *Corolario de método:* `time_transaction` de un nodo no-hoja **contiene el subárbol**, así
que no sirve para estimar uso de CPU — sí sirve para `L`, porque `enVuelo` también cuenta la espera
aguas abajo.

### Y antes funcionaba: las tres causas del cero

La prosa del propio `arq-a.json` registra la calibración: el 2026-09-11 `payments-api` corría a
λ = 0,78 req/s con p50 = 877 ms y hacía *shedding* al **1,03 %** — dentro de banda. Hoy el mismo nodo
corre a λ = 0,154 y E[S] = 153 ms. `L` cayó de 0,68 a 0,024, **29×**. Tres cambios se compusieron:

1. **`umbral.cpu` del cuello pasó de 120m a 400m.** Los 877 ms eran *CFS throttling*: el trabajo
   nominal era 6,0 × 15 ms = 90 ms, o sea el nodo iba **9,7× más lento que su propio trabajo**.
   Subir el techo 3,3× **redujo** el ahogo a 1,9× —no lo quitó (E-45)—, y con él la latencia, la
   concurrencia y el *shedding*.
2. **`carga.media` desplegada es 5,0 y la prosa del manifiesto declara 6,0** («la carga se QUEDA en
   6,0» — no se quedó).
3. **El *pool* de personas se reparte entre las arquitecturas desplegadas.**
   `traffic_generator.py:413`, `base_por_zona = PERSONA_POOL_SIZE / max(1, len(self.zones))` con
   `PERSONA_POOL_SIZE = 10`: 5 personas por arquitectura con dos desplegadas, 3 con cuatro. Desplegar
   `arq-c` y `arq-d` el 2026-10-05 **bajó la tasa de llegadas de todas las arquitecturas ~0,6×
   sin que nadie tocara un solo parámetro de arquitectura.**

Como `P(shed) ≈ Lᵐ/m!` para `L` pequeño, una caída de 29× en `L` con `m = 5` es un factor ≈ 2·10⁷ en
la tasa de error. De 1 % a 10⁻⁹. Ese es el cero medido.

### Lo que hace falta: la ventana de operación

Para un umbral entero `m`, la banda 0,5–2 % exige que `L` caiga en:

| `m` | `L` mínimo | `L` máximo | razón |
|---|--:|--:|--:|
| 1 | 0,0050 | 0,0202 | 4,03× |
| 2 | 0,1035 | 0,2234 | **2,16×** |
| 3 | 0,3487 | 0,6019 | 1,73× |

Pero `L` oscila a lo largo del ciclo diario con un factor de pico `ρ` **medido entre 1,51 y 1,61 en
los 25 nodos**. Ningún `m` entero fijo mantiene la banda en todo el ciclo, así que la banda se
declara **en una fase de referencia** —el pico— que es lo que D-2.3 ya decía. La segunda
restricción es el plazo anidado, `E[S] ≤ deadline/3` (N10). Con las dos juntas, y calibrando el
**cuello declarado** de cada arquitectura (N11, el mismo nodo que el rol `cuello` de las campañas):

> ⚠️ **Esta tabla está SUPERADA y se conserva como el razonamiento del 2026-10-25, no como punto de
> operación** (revisado contra el banco el 2026-11-30). **T-214a no puede tomar valores de aquí**;
> los toma de T-225. Tres razones, cada una suficiente:
>
> 1. **Está en la unidad vieja de 15 ms.** T-228 (2026-11-10) reescaló todas las `carga` ×1,5, así
>    que la columna «`carga` hoy» vale hoy **1,2 / 3,75 / 6,75 / 7,5**, no 0,8 / 2,5 / 4,5 / 5,0, y
>    las ventanas de `carga` también están expresadas en unidades de 15 ms.
> 2. **El cuello de `arq-a` ya no es `catalog-api`, es `payments-api`** (T-222, **E-57**: el cuello se
>    elige por holgura mínima `k`, no por demanda N11). La fila `a` calibra el nodo que no es, y la
>    conclusión de «Lo que esto retira», más abajo, **queda reabierta**: si `payments-api` tiene
>    ventana es pregunta de T-225.
> 3. **La perilla ya no es `m`.** La tabla busca la banda bajando `en_vuelo` hacia `m = 2` (Erlang-B);
>    desde **D-2.7** la cuota es la restricción activa, `en_vuelo` es raíl y no se baja (T-214a), y lo
>    que se mueve es el **plazo**, con **B17** (D-2.10).

| arq | cuello declarado | `m` hoy | `carga` hoy | **`m`** | **ventana de `carga`** | `E[S]` | CPU en el pico |
|---|---|--:|--:|--:|---|--:|--:|
| a | `catalog-api` | 29 | 0,8 | **2** | **1,24 – 2,69** | 85–181 ms | 37m de 200m |
| b | `pricing-api` | 6 | 2,5 | **2** | **2,81 – 4,87** | 78–165 ms | 77m de 350m |
| c | `price-c` | 6 | 4,5 | **2** | **4,74 – 8,93** | 171–363 ms | 63m de 350m |
| d | `payment-d` | 6 | 5,0 | **2** | **4,50 – 8,52** | 146–310 ms | 70m de 400m |

**Las cuatro entran con `m = 2`**, que es además el `m` de razón más ancha. `payment-d` ya está
dentro de su ventana con la carga desplegada: le basta bajar `en_vuelo`. El coste en el host de las
cuatro subidas de carga suma ≈ 0,25 núcleos de 8.

**`m = 1` y `m = 3` quedan descartados**, y por razones distintas: `m = 1` serializa el nodo, con lo
que `L ≪ m` deja de valer y Erlang-B con él; `m = 3` exige `E[S]` de 480–980 ms, que en `b`, `c` y
`d` rompe el plazo anidado.

**Lo que esto retira.** La versión anterior de esta sección concluía que `arq-a` no podía entrar en
banda sin subir `arista.probability` hacia `payments-api`, y que eso movía `saltos_esperados` y con
él el vector de complejidad (Fase 3 §3.4) — «una decisión de diseño, no de calibración». Esa
conclusión **se cae**: venía de calibrar el nodo profundo, y el cuello que la fórmula declarada
(N11) nombra en `arq-a` es `catalog-api`, que sí tiene ventana. **No hay cambio de topología
pendiente, y la regla queda uniforme en las cuatro arquitecturas: se calibra el cuello declarado.**

### Tres cosas que este análisis cambia de método

1. **Calibrar por `carga.media`, contando la cuota — y promediando sobre la distribución.** Los 877
   ms de septiembre eran consecuencia del cgroup, no del trabajo declarado. El techo holgado reduce
   esa dependencia pero no la elimina (E-45), y el término de cuota es **discontinuo**: `E[S]` salta
   ≈ `100 − q` ms cada vez que `W` cruza un múltiplo de `q`, así que **no crece proporcional a
   `carga.media`** y ninguna aritmética lineal sobre la carga es válida. Además `E[T(W)] ≠ T(E[W])`:
   en los cuellos la esperanza sobre la distribución de `W` está 15–20 ms por encima de `T` evaluada
   en la media, porque la cola alta de `carga` cruza un múltiplo más de cuota. Calibrar con la media
   subestimaría el cuello un 12 %.
2. **El punto de operación es un punto fijo, y el neto de la realimentación empuja por debajo de la
   banda, no por encima** *(revisado 2026-10-27 con **E-48**)*. Hay tres términos y no apuntan al
   mismo lado. Uno sube la tasa: subir la carga sube `E[S]`, que sube `L`, que aumenta el
   solapamiento, que hace que dos peticiones compartan la cuota y suba `E[S]` otra vez — N3 supone
   cuota entera (`L ≪ 1`) y por ahí subestima `E[S]`. Dos la bajan, y pesan más: el generador es de
   **bucle cerrado**, así que `λ` cae cuando `E[S]` sube (E-48), y en cuanto `P(shed) > 0` el `E[S]`
   medido mezcla rechazos rápidos con servicios lentos. El tercero —la discontinuidad de la cuota—
   solo actúa donde `W` cruza un múltiplo de `q` y es de signo variable. Por eso la propuesta apunta
   al **centro** de cada ventana y la primera pasada se lee como **medición**, no como resultado
   (T-214c). *(Esta sección afirmaba antes lo contrario, en los dos sentidos: primero «quedará
   corta», luego «se pasará». La dirección vigente es la de arriba.)*
3. **Los tres mecanismos de 5xx compiten por el mismo punto, y con la línea base repartida la mezcla
   deja de ser deducible a mano.** El umbral que ate primero suprime a los otros: si A recorta la
   concurrencia en 2, C no puede vencer nunca. Con un solo nodo calibrado eso daba una sola
   `causa_error` —`shed`—, declarable de antemano. Con la línea base **repartida entre los 25 nodos**
   (D-2.8) cada nodo ata por donde le toque y la propagación por dependencia añade una causa que
   ningún nodo declara, así que la mezcla se **mide y se registra** como metadato del *ground truth*
   (T-214d, D-2.5 replanteada), exigiéndole solo **estabilidad** entre ciclos.

## 2.6 Backlog redefinido *(2026-10-25)*

> Sustituye al reparto de tareas anterior, que presuponía que la calibración era un barrido a
> ciegas. Con la función de servicio validada (N1–N12), T-214 deja de ser exploración y pasa a ser
> aplicar un punto de operación calculado y verificar la predicción.

### Bloque 1 — calibrar la línea base de error *(crítico: bloquea Fase 4 y Fase 5)*

> **Reencuadrado el 2026-11-07 por D-2.7 y D-2.10.** Dos cambios de fondo: el punto de operación se
> expresa en **unidades de cómputo** (límite y función de servicio en la misma unidad) y el reparto
> deja de declararse nodo a nodo para salir de una **regla única relativa al grafo**. Cae de aquí la
> propuesta de bajar `en_vuelo` a 1–4: pasa a ser raíl, no perilla.

| id | actividad | estado | checkpoint |
|---|---|---|---|
| **T-228** | **Adoptar la unidad de cómputo** (D-2.7): `UNIDAD_TRABAJO_MS` de 15 a **10 ms**, reescalar los 25 `carga.media` **y sus `sigma`** por ×1,5, documentar `límite(u/periodo) = umbral.cpu ÷ 100` y propagar la unidad a `modelo-servicio.py` y al manual de fórmulas | ✅ | **APLICADO Y EN VUELO el 2026-11-10.** Hecho: `unidadMs` 10 en el chart (`values.yaml:121`), los 25 `carga.media`/`sigma` ×1,5 en los cuatro manifiestos con el trabajo absoluto conservado por aserción, `UNIDAD = 10` en `modelo-servicio.py`, **N2b** nueva en el manual —con la holgura `k` en la tabla de símbolos y el `k` de N3 renombrado a `j` para deshacer la colisión—, nota de unidad en los cuatro manifiestos, y `/api/estado` publicando `periodo_ms`, `cuota_ms`, `limite_u_periodo`, `funcion_servicio_u` y `holgura_k` **leídos del cgroup**. `helm upgrade` en las cuatro (revisiones 21/10/3/4) con `UNIDAD_TRABAJO_MS=10` verificado en los 25 pods. **Verificado en vivo que `limits.cpu` ES la cuota CFS**: `cpu.max` de un nodo de 200m da `20000 100000`. **CHECKPOINT CON VEREDICTO (2026-11-14), y el veredicto es que el sesgo no existe.** Repetido `tools/fase2/verificar-unidad.py --atras 72 --min-n 500` sobre los **~92 días simulados** que el banco acumuló sin que nadie lo tocara: **12 de 25 desvíos positivos, prueba de signos p = 1,00**. El ~+5 % que se midió a los 5 min del despliegue (p = 0,019) era **calentamiento del JIT**, como decía la hipótesis (1) de E-52. Queda **dispersión por nodo**, no sesgo: 18 de 25 dentro de ±5 %, 7 fuera **en las dos direcciones** (de −13,7 % en `payments-api` a +9,7 % en `search-c`). **Sigue 🟡 por una razón de registro, no de medida:** el mismo redespliegue cambió la unidad **y** los `cpu_requests` de los 25 nodos (T-227), así que los dos efectos no son separables en este corpus — **E-62**, que plantea las dos salidas y pide decisión. **T-225 ya puede calibrar**: lo hace sobre `E[S]` *medido* (T-214c), que es exactamente el riesgo que D-2.8 cubre, y no hay sesgo global que arrastrar. · **CERRADA el 2026-11-17 por el A/B de E-62, y con el checkpoint DECLARADO INVALIDO.** El A/B de un solo nodo —`payments-api` a 15 ms con `carga.media` 5,0, trabajo absoluto idéntico a 75 ms— da **+15,1 %** sin decaer (+14,3 % en el minuto 0, +20,8 % en el minuto 70) con el control de al lado plano en cero: **la unidad no es neutra**. Así que el checkpoint tal como está escrito —«`E[S]` por nodo dentro del ±5 %, que es la prueba de que solo cambió la unidad»— **no está sin cumplir, es inválido**: pide invariancia a un cambio que demostrablemente no la tiene, porque entre `media × unidad` y `E[S]` hay el término de cuota **discontinuo** de **E-45**. Medido el mecanismo: con la unidad gruesa el nodo se ahoga **menos** (20,9 % de periodos frente a 25,9 %) y cada ahogo cuesta **más** (50,7 ms frente a 38,0), porque `q` = 40 ms es múltiplo exacto de 10 y no de 15 — la cuota corta **dentro** de un trozo en vez de en su frontera. **Checkpoint sustituido:** la unidad es **uniforme en los 25 nodos** y `E[S]` se usa **medido**, que es lo que D-2.8 cubre; para comparar arquitecturas entre sí hace falta uniformidad, no neutralidad. La dispersión por nodo de E-52 deja de ser «deriva declarada» y pasa a tener causa. Artefacto: `artefactos-fase2/veredicto-ab-unidad-2026-11-17.md`.
| **T-229** | **Verificar el modelo de unidades contra el cgroup y fijar el régimen** | ✅ **2026-11-10** — `artefactos-fase2/ahogo-y-regimen-2026-11-10.md`, con `tools/fase2/sondeo-ahogo.py` y `tools/fase2/suelo-cpu.py`. **(1) Régimen:** los dos de D-2.7 activos ya —7 nodos por `W > q` (12–34 % de periodos ahogados) y **15 con `W < q` que se ahogan igual** (0,3–16,5 %) por demanda agregada, que N3 no modela—; la holgura **`k` ordena el ahogo en las cuatro con Spearman −0,952** y **el codo está en `k ≈ 1`**. **(2) Suelo de `umbral.cpu`:** supervivencia ≈ **20m** (la sonda tarda 799 ms contra su `timeoutSeconds: 1`) y **medición ≈ 100m** (ahí la sonda ya tarda 99 ms contra un `E[S]` de 5 ms: medir por debajo es medir el instrumento). **(3) Codo del bucle de eventos: no existe** a esta carga — `en_vuelo` máximo observado **1** contra umbrales de 5–26, `rechazadas` y `deadlines` **0** en los cinco nodos más cargados. **(4) Presupuesto del host:** no hay que tocarlo. Las dos ramas caras de E-50 **mueren**: ni ×11 de demanda (E-53) ni techos de 21m (está un factor 5 bajo el suelo de medición) |
| **T-235** | **Paso 0 del camino crítico: saber si el kernel nuevo (E-66) movió `E[S]`** antes de calibrar sobre él. Requiere arreglar antes `verificar-unidad.py` (**E-65**) para que mida el **tiempo propio** de cada nodo, y descartar el calentamiento del reinicio (E-52). Añadida el 2026-11-30 | ✅ **2026-11-30** — `artefactos-fase2/kernel-y-reinicios-2026-11-30.md` | **En conjunto el kernel no movió `E[S]`**: el día posterior al calentamiento (30 min, medido) se desplaza +0,38 %, z +0,21 contra la dispersión entre días. **Nodo a nodo no se puede atribuir nada al kernel:** 8 nodos con \|z\| > 2, pero un reinicio con el mismo kernel (2026-11-09) desplaza 4 con las mismas magnitudes — cada reinicio sortea el nivel de cada nodo (**E-68**). El control negativo exigido en el checkpoint **tumbó la primera prueba**: el modo por filas daba «sesgo sistemático» sobre una frontera falsa, y se sustituyó por `--dias 48`. Consecuencia para T-225: `MEDIDO` sale de datos posteriores a 2026-11-30 20:30:56 |
| **T-236** | **El reinicio como perilla de la metodología experimental** (decisión del usuario, 2026-11-30). Reinicio **planificado** de pods como factor declarado, con su lotería de nivel (E-68) medida y no sufrida: reinicios placebo, anotación en `banco.campanas`/Grafana y un día simulado por brazo. Incluye el **ABAB de E-62** sobre `payments-api` y la predicción de T-232 en `pricing-api`/`price-c` (`q` = 35 ms), en un mismo montaje. Los reinicios **fortuitos** (host, OOM, desalojo) no son parte de esto: su hueco y sus 30 min de calentamiento salen del corpus y **no alimentan ningún modelo** (regla T-205) | ⬜ — **después de T-225/T-226**: no cambiar el banco mientras se calibra | Un protocolo escrito con brazos, placebos, ventanas y criterio (`--dias`, control negativo); E-62 cerrado como probado o descartado; la varianza de reinicio por nodo publicada como constante del instrumento |
| **T-225** | **Resolver la regla de B17** (D-2.10): buscar la **fracción del plazo propio** única y, si el eje A se cierra en A1, el escalar por arquitectura; emitir límite y función de servicio en unidades para los 25 nodos; **declarar la banda e2e con su margen antes de calibrar** (0,5–2 % si A1; ≈ 0,4–2,4 % si A4). Añadir el modo `--holgura` a `modelo-servicio.py`, con los puntos de operación **alcanzables** por nodo —el tiempo propio salta ~80 ms por periodo de cuota, así que un plazo corto tiene 2 o 3—. **Dos pasadas, por la vía de A1**: primero la **constante única** sobre las cuatro (eso es el hallazgo: la tasa e2e que produce el grafo por sí solo), y después el escalar por arquitectura que la mete en banda | 🟡 **2026-12-01: S1 por cuantil calculada, aceptada y APLICADA (T-214a)** — `--plazos`, `artefactos-fase2/plazos-s1-propuesta.json`; se cierra cuando T-214c confirme la banda en vivo | La herramienta imprime los 25 nodos con una sola regla declarada, la fracción de plazo que alcanza cada uno y la tasa e2e predicha de cada arquitectura dentro de la banda declarada, **y la tabla de las dos pasadas**: con constante única y con escalar **Avance 2026-11-30:** `modelo-servicio.py` ya elige el cuello por holgura mínima (`payments-api` en `arq-a`, como las campañas) y marca `--ventana` como superada. **Falta:** sustituir `MEDIDO` —tomada a 15 ms el 2026-10-25, y E-62 refutó que siguiera valiendo— con datos posteriores al reinicio del 2026-11-30 20:30:56 (E-68); escribir `--holgura`; modelar el trabajo en trozos de la unidad (E-62) · **Avance 2026-11-30 (tarde): `MEDIDO` sustituida y B17 puesta a prueba — y no pasa.** `modelo-servicio.py --medir` mide el banco a 10 ms (tiempo propio, histograma, λ por hora simulada, 5xx por causa) en `artefactos-fase2/medido-10ms.json`: dos días simulados después del reinicio y su calentamiento, **cero 5xx**. N3–N5 aciertan la media (11 %) y fallan la cola (p99 −41 %); una simulación CFS + bucle de eventos (`t225-prototipos/des.py`, λ efectiva × 0,6) la deja en +7 %. Con ella, **B17 degenera en B16 (E-69)**: las entradas no pasan del 5–10 % de su plazo sin saturar la cuota, porque N10 anida en su plazo el presupuesto entero de los hijos. Tres salidas medidas para el usuario en `artefactos-fase2/b17-alcanzabilidad-2026-11-30.md`. «Trabajo en trozos de la unidad» **se retira**: el motor quema `W` continua en rebanadas de 2 ms (`trabajar()`), no hay trozo de unidad que modelar · **Avance 2026-12-01: S1 elegida y resuelta por cuantil.** `modelo-servicio.py --plazos` calcula los plazos por cuantil del tiempo en el pico, con N10 como piso; las dos pasadas, los criterios C1–C3 declarados antes, el reparto del origen por papel y la validación fuera de muestra, **reproduciendo las transacciones reales** (S1 no toca carga ni cuota: no hace falta modelo). Pasada 2: e2e 1,22–1,27 %, error de origen en los cuatro papeles. C3 cumple; C1/C2 fallan solo por tres nodos protegidos por N10. Artefacto: `artefactos-fase2/plazos-s1-2026-12-01.md` |
| **T-214a** | Aplicar el punto de operación a **los 25 nodos**. *Con S1 (D-2.10, 2026-12-01) el punto de operación son los **plazos y timeouts**; `carga.media`, `umbral.cpu` y `en_vuelo` (raíl, 5–42) no se tocan* | ✅ **2026-12-01 02:23:01–02:25:53 UTC** — revisiones 26/13/7/9; `artefactos-fase2/t214a-registro.json` | Los cuatro manifiestos actualizados, el chart redesplegado y el estado vivo de cada nodo devolviendo los valores nuevos. **Hecho:** diff del chart renderizado antes/después = solo `DEADLINE_MS` y los `timeout_ms` de `DOWNSTREAM_CALLS` (un cambio por redespliegue, E-62); el validador de anidamiento sin avisos; `/perillas` de los **25/25** nodos igual al manifiesto (plazo, timeouts, carga, `en_vuelo`); infraestructura sin reiniciar. Ventanas fuera del corpus: rollout 02:23:01–02:25:53 y calentamiento hasta **02:55:53**. Primeros `deadline` de origen en hojas y entradas. La anotación en Grafana queda pendiente (**E-70**) |
| **T-214b** | Verificar la banda **por transacción** sobre un ciclo completo del reloj simulado | ⬜ | Tasa e2e medida en el pico dentro de 0,5–2 %, con la del valle registrada como sesgo declarado. **El ciclo entero cae a un lado de cualquier reinicio o cambio de kernel (E-66)**, y se descarta el calentamiento posterior a un reinicio |
| **T-214c** | Cerrar el punto fijo: segunda iteración con `λ` y `E[S]` **medidos**, no predichos, y medir el acoplamiento `∂λ/∂E[S]` del bucle cerrado (**E-48**) | ⬜ | Dos iteraciones consecutivas con la banda estable; el residuo del modelo anotado por nodo; el acoplamiento cuantificado y escrito en N7 como límite de validez. **Imprescindible desde E-68:** el despliegue de T-214a sortea de nuevo el `E[S]` de cada nodo, así que la primera iteración se calcula sobre un sorteo y se aplica sobre otro; y entre T-214c y las campañas no se redespliega sin volver a medir · **Cómo, con S1 (2026-12-01):** medir desde **2026-12-01 02:55:53** (fin del calentamiento de T-214a), ≥ 5 días simulados sin reinicios dentro; repetir con `modelo-servicio.py --plazos --desde '2026-12-01 02:55:53'` —ahora sobre datos que ya tienen los plazos nuevos— y comparar la e2e **medida** (5xx reales por transacción en el pico) con la predicha por la repetición. Si las hojas de 10–18 ms salen por debajo de su `p`, restar el salto de Envoy (riesgo declarado en `plazos-s1-2026-12-01.md` §7) |
| **T-214d** | **Medir y registrar la mezcla de `causa_error`** de la línea base, en vez de declarar una causa única. Con D-2.7 la dominante esperada pasa de `shed` a `deadline` | ⬜ | La proporción `shed`/`deadline`/`dependencia` por arquitectura está medida, escrita en el plan como metadato del *ground truth*, y es **estable** entre dos ciclos |
| **T-226** | **Verificar la estabilidad de la cascada** con los 25 nodos en su codo: que la propagación no se realimente | ⬜ | Un ciclo completo sin que la tasa e2e de ninguna arquitectura salga de banda por avalancha; el percentil 99 de `saltos_por_transaccion` estable |

### Bloque 2 — hacer observable lo que el modelo descubrió

| id | actividad | estado | checkpoint |
|---|---|---|---|
| **T-223** | Instrumentar el ahogo de cuota: `nr_throttled` y `throttled_usec` por nodo. **Decidido el 2026-11-17: opciones A + C** (`artefactos-fase2/decisiones-tomadas-2026-11-17.md`). El ahogo es **parte del instrumento**, no del fenómeno: se audita y se etiqueta, pero **no entra como canal en `banco.series`**, así que el grafo de GDN y la dimensión de entrada de Fase 7 no se tocan. **B queda como ablación posterior** («¿mejoran los cuatro detectores con el canal de ahogo?»). Se ejecuta en **T-232** (diagnóstico) y **T-233** (metadato) | ✅ **decidida 2026-11-17** (el trabajo es T-232/T-233) | Un ahogo del 25 % deja rastro en los datos, no solo en `cpu.stat`. Sin esto, una ventana con ahogo es indistinguible de un fallo inyectado (misma clase de error que T-205) |
| **T-232** | **Desplegar Prometheus y cerrar el cruce con las trazas** — es `D-F` y la opción A de T-223 a la vez, y conviene hacerlas una sola vez. Prometheus con `kubernetes_sd_configs`, cAdvisor y `kube-state-metrics`; vista de ahogo, CPU y memoria por nodo; el **panel 6.1**, que lleva desde agosto esperando esta fuente. **No entra en `banco.series`** | ⬜ | **La sonda ya existe:** comprobado el 2026-11-17 que el kubelet de k3s publica `container_cpu_cfs_throttled_periods_total` y `container_cpu_cfs_periods_total` por contenedor (`/api/v1/nodes/<nodo>/proxy/metrics/cadvisor`), con CPU y memoria al lado. El trabajo real es el ***join***, que es **R-3** y sigue abierta: la traza dice `payments-api-1` y la métrica dice `pod=payments-api-5cb676f569-8swkx`, `container=core`. Checkpoint: **una aserción que falle si el cruce no empareja**, no un `LEFT JOIN` que devuelva nulos en silencio. **Y desde el 2026-11-17 hereda una pregunta con predicción, que es la mejor razón que ha tenido para existir:** el A/B de E-62 mostró que la unidad mueve `E[S]` **+15,1 %** sin tocar el trabajo absoluto, y que el mecanismo **no** es más ahogo (20,9 % de periodos frente a 25,9 %) sino **más espera por ahogo** (50,7 ms frente a 38,0). Hipótesis: lo que manda es si `q` es **múltiplo** de la unidad (`q` = 40 ms lo es de 10 y no de 15). Predicción falsable: el efecto debe **aparecer** en `pricing-api` y `price-c`, cuya `q` = 35 ms no es múltiplo ni de 10 ni de 15. El estadístico que discrimina es la **espera por ahogo**, no el porcentaje de periodos — y **cAdvisor ya publica las dos** |
| **T-233** | **Ahogo como metadato de verdad-terreno por segmento de campaña**, igual que ya se hace con `fase_ciclo`/`fase_ciclo_fin`: porcentaje de periodos ahogados del objetivo al abrir y al cerrar cada segmento, en `banco.campanas` | ⬜ | Permite **excluir** o **estratificar** por ahogo al evaluar. Depende de T-232 solo para la fuente; con `sondeo-ahogo.py` ya se podría, pero duplicaría la sonda |
| **T-234** | **Barrer el eje de ventana** con los tres peldaños medidos — **150 / 300 / 600 s, salto 150 s** —, que es el barrido que D-2.12 decidió el 2026-11-17 | ⬜ | **Va después de T-226**: antes no hay línea base calibrada que ventanear. Rango medido en `artefactos-fase5/suelo-de-ventana-2026-11-17.md` (**E-64**): suelo de T-038 —**condicionado a la fase**— en 150 s por servicio y 600 s por arista o endpoint nominal; techo de ciclo en 900 s (3 % de amplitud perdida). **600 s es el único ancho que sirve para las tres granularidades a la vez.** Dos cosas que este barrido deja en manos de T-205: la ventana del **valle** se marca, no se tira; y hace falta declarar **qué fracción de solape** hace «anómala» a una ventana que cruza el borde de un segmento de campaña |
| **T-227** | Declarar `umbral.cpu_requests` en los 17 nodos de `arq-c` y `arq-d`, y escribir el tramo CFS de 100 ms en los metadatos del corpus **como la unidad del modelo** (D-2.7, E4 + E5 absorbida) | 🟡 | **Reserva: hecha (2026-11-10).** Los 25 nodos declaran ya `cpu_requests`, por **papel** del nodo y con el criterio de `a`/`b`: **entrada 80m, intermedio 70m, hoja 50m, pesado 110m**, idéntica en las cuatro — es la regla que quedó tras **E-58**: la primera versión (75/80/60m y pesado 140m/110m, sumas 320/360/675/725m) no cabía en la `ResourceQuota` de 1200m durante un despliegue rodante. **E-44 cerrado**; nada depende del valor por defecto del chart. La suma sale **310/310/590/660m** —verificada el 2026-11-30 en los manifiestos **y** en los 25 pods— y eso es correcto: es consecuencia de tener más nodos, o sea de la variable independiente. **Constantes de entorno: herramienta lista, sellado pendiente.** `tools/fase2/constantes-entorno.py` las lee **del banco vivo** —tramo CFS del cgroup, unidad, aceleración, origen del reloj, `CICLO_SEMANAL`, semilla, imágenes— y las emite en una línea para `banco.datasets.notas`. **Bloqueado ahí:** `banco.datasets` tiene **0 filas**, así que no hay dataset que sellar hasta que T-205/T-211 escriban el primero. Y queda **E-55** abierta: las reservas son 10–60× el consumo real medido (0,6–12,8 m por nodo, 122m los 25), sin tocar antes de T-226 porque `requests` fija el `cpu.weight` |
| **T-224** | **Declarar el caudal objetivo por arquitectura en req/s** y cerrar el lazo del generador: medir las req/s reales y ajustar el *pool*, en vez de repartir `PERSONA_POOL_SIZE` entre zonas | ⬜ | Las cuatro arquitecturas sostienen el mismo caudal declarado ±2 %, y desplegar una quinta **no** cambia el de las otras cuatro (**E-41**, **E-48**, D-2.6) |
| **T-222** | `generar-campanas.py:analizar()` deriva `entrada` del bloque `trafico`, no del grado de entrada | ✅ **2026-11-10** — y resultó ser **dos** correcciones, no una. **(1) Puertas:** salen del bloque `trafico`; `arq-a` declara tres y el criterio viejo veía una, porque solo `catalog-api` tiene grado de entrada 0. Se expone `puertas` completa y el rol `entrada` apunta a la **puerta principal** —la que nadie llama—. **(2) Cuello (E-57, no estaba en el enunciado):** el criterio era «mayor demanda» (N11) y en `arq-a` daba `catalog-api`, con `k` = 1,67 y **2,1 %** de ahogo, cuando el nodo que se satura es `payments-api`, con `k` = 0,53 y **25,9 %**. La demanda solo decide la saturación **cuando hay cola**, y medido no hay (concurrencia máxima **1**). Ahora el cuello es el de **menor holgura**, con la demanda como desempate: los cuatro cuellos pasan a `k` = 0,53 / 0,93 / 0,52 / 0,53 —dispersión 1,8× frente a 3,2×—, o sea el rol **significa lo mismo** en las cuatro. **Las 68 regeneradas:** 18 ficheros cambian —4 por el cuello de `arq-a`, 14 porque los `carga.media` se reescalaron ×1,5 en T-228 y los descriptores los derivan—; **68/68 validan APLICABLE** y `evaluar-alineacion.py` da **0 fallos de alineación, 0 avisos de intensidad**, dispersión ≤ 1,07×. Regenerarlas era obligatorio de todos modos: es **E-37** otra vez |
| T-205 | Aplicar la regla de validez de ventanas en `ventanear.py` | 🟡 regla instrumentada 2026-10-05, sin aplicar | La columna del veredicto sale junto a cada ventana, sin *join* a posteriori. **Desde 2026-11-30 (decisión del usuario):** todo reinicio **fortuito** —host, OOM, desalojo— es ventana excluida desde su caída hasta **30 min** después de volver (T-235); no alimenta ningún modelo. El reinicio **planificado** es otra cosa: perilla declarada (T-236) |
| T-204 | Consumo pico por pod **bajo carga de campaña**, no nominal | ⬜ | Depende de T-214a: con la carga de hoy no hay pico que medir. Alimenta T-014 de Fase 3 |
| **T-230** | **Eliminar el fin de semana y anotar el riesgo** (D-2.9, RTA del 2026-11-10). Hecho el interruptor (`CICLO_SEMANAL=0` en `traffic_generator.py:533` y declarado en `40-gateway-observabilidad.yaml:324`); queda **reconstruir la imagen** del generador (`mock-traffic-generator:2.2`) y redesplegar —la 2.1 no lee la variable, así que **el generador en vuelo sigue con fin de semana**—, **escribir el riesgo en §«Riesgos y bloqueos potenciales» y en el capítulo de validez** —el banco no contiene la clase del falso positivo estacional, luego la tasa de falsos positivos medida es cota optimista, y la escala «semana» de Fase 5 se queda sin periodo propio—, **comprobar en el corpus** que ningún día nuevo trae `curva = finde` y que la fecha de corte separa el tramo viejo, **hecho el registro de `fase_ciclo` en los dos extremos**: columna `fase_ciclo_fin` en la DDL y en la tabla viva (`ALTER TABLE banco.campanas`), captura al cerrar el segmento, y el lector extraído a `fase_simulada()` para que abrir y cerrar usen el mismo código. Verificado con un `--dry-run` de `c-100-a-saturacion` | ✅ **2026-11-14** | **Comprobado en el corpus, que era lo único que faltaba.** Imagen `mock-traffic-generator:2.2` en vuelo (verificada en el *deployment*), y sobre los **3 d 21 h** posteriores al redespliegue —≈13 semanas simuladas— `banco.reloj` da `curva = laboral` en **los siete** días simulados, el sábado y el domingo incluidos: la curva `finde` no vuelve a aparecer. `f_dia` promedia 1,00 en los siete (0,994–1,011) y su variación —mínimos de 0,90— es el ruido lognormal declarado de T-217, `exp(gauss(0, dia_sigma))`, que no depende del día de la semana. El volumen de trazas por día simulado va de 898 611 a 978 121, **±4,3 % alrededor de la media y sin valle en los días 5 y 6**, donde el `FACTOR_DIA` viejo habría dejado −15 % y −25 %. El atípico `festivo` tampoco puede salir: con `CICLO_SEMANAL=0` el sorteo de `VariabilidadLineaBase.dia()` solo emite `pico`. El riesgo —el corpus no contiene la clase del falso positivo estacional— está escrito en §«Riesgos y bloqueos potenciales» y en el capítulo de validez, y la fecha de corte del redespliegue separa el tramo viejo |
| **T-231** | **Motor de ciclos declarados** (D-2.11): sustituir la estructura fija —dos curvas llamadas `laboral`/`finde`, semana de 7 días, `FINDE = {5, 6}`— por una **lista de ciclos** `[{periodo_h, forma}]` en `perfil_temporal`, de modo que día, semana y estación sean entradas del mismo tipo; **declarar el perfil en los cuatro manifiestos** (cierra **D-B**, cableado desde el 2026-09-15 y sin usar: `traffic_generator.py:213-214`); y escribir en los metadatos del corpus qué ciclos declara cada arquitectura y cuántos periodos de cada uno contiene la captura | ⬜ | Una arquitectura puede declarar un ciclo que las otras no tienen —p. ej. lotes de 4 h— sin tocar el código; `banco.reloj` registra qué ciclo gobierna cada instante; y el corpus declara, por ciclo, cuántos periodos contiene, que es lo que decide si es **aprendible** (diario 3–5 h, semanal 21–35 h, mensual ≈ 90 h) |

### Bloque 3 — lo que sigue abierto de la fase original

| id | actividad | estado | checkpoint |
|---|---|---|---|
| T-209 | Formalizar `TemporalEngine` como NHPP explícito | ⬜ | Documentada la equivalencia con la implementación actual, que ya tiene ciclo diario, semanal y estacional (T-213, T-217) |
| T-212 | Prueba de integración: cascada + degradación gradual + carga λ(t) simultáneas | ⬜ | `banco.trazas` refleja la composición con `causa_error` distinguiendo los tres mecanismos. **Depende de T-214a**: hoy ninguno dispara |
| T-211 | Retirar el último resto de `scenario` del intérprete | 🟡 mitad hecha 2026-09-05 | El chart despliega sin `scenario` y las cuatro arquitecturas levantan |

### Cerradas o retiradas

| id | actividad | estado |
|---|---|---|
| T-201 | Medición de CPU/memoria/almacenamiento correlacionada con el estado del banco | ✅ 2026-08-21 — `tools/banco-metrics/`, sin dependencias |
| T-202 | Línea base de recursos | ✅ 2026-08-21 — `artefactos-fase2/linea-base-recursos.md` (banco v1) |
| T-203 | Bloque de GPU, listo para cuando el driver responda | ✅ 2026-08-21 |
| T-208 | Sustituir `behaviorMiddleware` por trabajo real por recurso | ✅ 2026-09-05 — adiós a `setTimeout` + `Math.random() < ERROR_RATE`: el nodo declara cuánto recurso consume una petición y la latencia es consecuencia |
| T-210 | Esquema JSON de campaña de fallos + validador | ✅ 2026-09-11 — draft 2020-12, 10 casos, 7 negativos (§2.4b) |
| T-213 | Ciclo semanal en `TemporalEngine` y base de tiempo de las ventanas | ✅ 2026-09-09 — `TIME_ACCELERATION = 150`, R² 0,96–0,97, picos a 12 h y 17–18 h simuladas |
| T-217 | Variabilidad declarada de la línea base | ✅ 2026-09-26 — ruido global y por zona, días atípicos, ciclo estacional, deterministas por `SEMILLA`. Es **normal declarado**, se registra como covariable |
| T-218 | Reloj simulado consultable y continuo | ✅ 2026-09-26 — `RELOJ_ORIGEN` fijo y tabla `banco.reloj`; correlación reloj ↔ llegadas 0,84 |
| **T-220** | **Función de servicio del banco, documentada y validada** | ✅ **2026-10-25** — `16-manual-de-formulas.md` (N1–N12), `artefactos-fase2/validacion-modelo-2026-10-25.md` y `tools/fase2/modelo-servicio.py`. 7,5 % de error absoluto medio en 25 nodos |
| T-206 | Modelo de estado de salud `h_i(t)` y su persistencia | ⛔ retirada (D-A) — la cascada es real por el mecanismo D, no un estado propagado |
| T-207 | Función de propagación de `h_i(t)` al llamador | ⛔ retirada (D-A) — dependía de T-206 |

Las seis `T-DUP` están en §2.0b: cuatro con la premisa anulada, una absorbida y una hecha.

**Avance de la fase: 57 %** (`./contar-avance.py`, ✅18 🟡4 ⬜13 de 35 vigentes, 2026-12-01). Sube
tres puntos con **T-214a** hecha: los plazos S1 por cuantil están en vivo en los 25 nodos. T-225
sigue 🟡 hasta que T-214c confirme la banda medida.
*(El recorrido de noviembre, tarea por tarea, está en el `CHANGELOG.md` 0.38.0–0.50.0:
aquí solo va la cifra vigente, por la regla 4.3 de higiene del plan.)*

## 2.7 Decisiones abiertas de esta fase

> **Ninguna abierta desde el 2026-11-17.** **D-2.12 cerrada**: el reloj se queda en 150 y el ancho de
> ventana pasa a ser un eje que se barre (T-234), con los suelos ya medidos (**E-64**). Con ella se
> cerró también **T-223** —el ahogo se audita y se etiqueta (A + C), no entra como canal del modelo— y
> se eligió la salida de **E-62**. Todo en `artefactos-fase2/decisiones-tomadas-2026-11-17.md`. **D-2.5 cerrada el 2026-11-10 en (a)**: la mezcla de `causa_error` se mide y se le
> exige estabilidad. **D-2.10 cerrada el 2026-11-10 en
> A1 · B17 · C5**, con la vía que mide A4 en la línea base. D-2.4, D-2.6, D-2.7, D-2.8 y D-2.9
> cerradas —D-2.9 **dos veces corregida el 2026-11-10**: el fin de semana se elimina, y después
> **reencuadrada por D-2.11**, que es la decisión nueva: la periodicidad no es un supuesto sobre los
> sistemas reales, es un **parámetro declarado del motor de tráfico**—. Todas se conservan aquí con su
> RTA, porque sus consecuencias gobiernan el backlog de §2.6.

### D-2.4 — ¿qué nodo lleva la línea base de error? — **CERRADA por consecuencia (2026-10-27)**
- **RTA del usuario a D-2.8:** la línea base se reparte entre **todos** los nodos. La pregunta «qué
  nodo» deja de tener objeto. Lo que sobrevive de ella —que la línea base tiene que ser comparable
  entre arquitecturas— se traslada a **D-2.10**, que es donde ahora se decide.

### D-2.5 — ¿qué `causa_error` es la línea base? — **CERRADA (2026-11-10): (a) medirla y registrarla**

> **RTA del usuario:** «vamos con opción A».
>
> **La mezcla se mide y se registra como metadato del *ground truth*, y lo exigible no es un valor
> sino la ESTABILIDAD entre ciclos** (T-214d). Si la proporción `shed`/`deadline`/`dependencia`
> cambia entre dos ciclos sin que nadie toque nada, la línea base no está calibrada. Con D-2.7 la
> dominante esperada pasa de `shed` a `deadline`, y eso **se comprueba, no se declara**.
>
> **(b) y (c) descartadas.** (b) —forzar el dominio de `shed` con `politica_dependencia: tolerante`
> en todos los nodos— apagaría la propagación en cascada, que es el mecanismo que la Fase 2 existe
> para tener, y dejaría a `arq-c`/`arq-d` sin la firma que las distingue de `arq-a`. (c) deja el
> *ground truth* definido a posteriori, que es lo que esta decisión existía para evitar.

- **Lo que la invalidó:** con los 25 nodos descartando y el mecanismo D activo, un `shed` aguas
  abajo llega aguas arriba como `dependencia`. La `causa_error` de la línea base es una **mezcla
  emergente** cuya composición depende de la topología. Declarar una causa única ya no es posible.
- **La pregunta ahora es otra:** ¿la mezcla se **mide y se registra**, o se **fuerza** a ser
  dominada por un mecanismo?
- **Opciones:** (a) medirla y registrarla como metadato del *ground truth*, exigiendo solo que sea
  **estable** entre ciclos (T-214d); (b) forzar el dominio de `shed` poniendo
  `politica_dependencia: tolerante` en todos los nodos, de modo que un fallo de hijo no se convierta
  en 5xx del padre; (c) dejarla sin declarar.
- **Propuesta: (a).** (b) apagaría la propagación en cascada, que es el mecanismo que la Fase 2
  existe para tener, y dejaría `arq-c`/`arq-d` sin la firma que las distingue de `arq-a`. (c) deja
  el *ground truth* definido *a posteriori*, que es lo que esta decisión existía para evitar. Con
  (a) lo exigible no es un valor, es la **estabilidad**: si la mezcla cambia entre dos ciclos sin
  que nadie toque nada, la línea base no está calibrada.

### D-2.6 — el caudal del generador no está declarado — **CERRADA (2026-10-27)**
- **RTA del usuario:** llevar el cambio al backlog. Hecho: **T-224**.
- **Con la forma corregida por E-48:** lo que se declara es un **caudal objetivo en req/s por
  arquitectura**, no un tamaño de *pool*. El *pool* no es portable entre arquitecturas de distinta
  profundidad porque el generador es de bucle cerrado: la misma población rinde 0,913 req/s en `a` y
  0,843 en `d`. Y alcanzar el caudal declarado exige un **controlador** que mida las req/s reales y
  ajuste la población, no una constante.
- **Consecuencia que queda abierta en Fase 7:** si el caudal se iguala en las cuatro, λ deja de ser
  un factor de molestia; si se declara distinto, pasa a ser una variable más fuera del vector de
  complejidad. Por defecto, **igual en las cuatro**.

### D-2.10 — ¿qué forma tiene el reparto del error? — **CERRADA (2026-11-10): A1 · B17 · C5**

> **EJE B = S1 POR CUANTIL (RTA del usuario, 2026-12-01: «Vamos con la S1»).** Plazo = cuantil
> (1 − p) del tiempo medido en el pico, misma `p` en todos los nodos, N10 como piso; `p` por
> arquitectura (A1). Es B17 en su intención —«todos igual de cerca de fallar»— medida en vez de
> supuesta, y da base empírica a los plazos. `artefactos-fase2/plazos-s1-2026-12-01.md`.
>
> *Antes:* **REABIERTA EN EL EJE B (2026-11-30, E-69).** Medido a 10 ms, B17 no alcanza la banda con los
> plazos declarados: degenera en B16, el mismo defecto que descartó B10. Tres salidas medidas
> (S1 plazos derivados de lo medido · S2 reescalar plazos · S3 aceptar la degeneración) en
> `artefactos-fase2/b17-alcanzabilidad-2026-11-30.md`. A1 y C5 no cambian.

> **RTA del usuario (2026-11-10):** «B-17 me parece correcto. Sobre A1 tengo dudas, detalla la
> opción A4 con sus riesgos, comparemos con A1.»
>
> **RTA del usuario, segunda parte:** «vamos con la recomendación A1, con una vía que no renuncia al
> hallazgo».
>
> **Las tres decidido.** **A1**: se iguala la tasa **por transacción** entre las cuatro, con un
> escalar por arquitectura. **B17**: la regla única es *la misma fracción del plazo propio de cada
> nodo*. **C5**: el error sale del encolamiento contra el plazo en unidades de cómputo. **Y la vía**:
> el hallazgo que A1 absorbería —que la misma regla local produce ≈ 4× más error e2e en la
> arquitectura profunda— **se mide y se publica en la línea base**, con la constante única, antes de
> aplicar el escalar por arquitectura. Dos corridas de línea base, no 68 campañas: A4 entra como
> **medición**, A1 gobierna las **campañas**.

- **Lo que la vía exige, en concreto** (entra en el checkpoint de T-225): una pasada con la
  **constante única** sobre las cuatro arquitecturas, registrando la tasa e2e y la de por nodo que
  produce, antes de la pasada con el escalar por arquitectura. Es el mismo trabajo de T-214b/c hecho
  dos veces, no un experimento nuevo, y da la tabla que el capítulo de resultados necesita: *«con la
  misma regla, `a` 0,50 % · `b` 1,14 % · `c` 1,69 % · `d` 1,99 %; con el escalar, 1,25 % en las
  cuatro»*. El primer renglón es el hallazgo; el segundo es la condición experimental.

- **Lo que decide el eje A, medido.** Con una regla única la tasa e2e de cada arquitectura es su
  tasa por nodo compuesta sobre los saltos esperados, así que la topología impone una dispersión de
  **3,99×** —y es **cota inferior**, porque bajo B17 un nodo profundo falla por su tiempo propio
  *más* el de sus hijos—. Consecuencia: **la banda 0,5–2 % admite A4 en una ventana de 0,0030 pp**
  (`p` entre 0,2877 % y 0,2907 %, que da `a` 0,50 % · `b` 1,14 % · `c` 1,69 % · `d` 1,99 %). Cabe,
  pero en el filo, y el error del modelo es hoy del 7,5 % (T-220). Para tolerar ±10 % habría que
  declarar la banda **0,45–2,19 %**; para ±20 %, **0,40–2,38 %**. Ensanchar la banda es legítimo
  —es una decisión declarada— **siempre que se haga en T-225, antes de calibrar**.
- **El riesgo que decide, y no es el estadístico.** El estadístico ya estaba anotado (una corrida
  por celda no permite separar el nivel de la complejidad; cerrarlo exige ≥ 2 niveles por
  arquitectura, o sea 136 campañas y ≈ 20,6 h, compitiendo con el ×3–4 de Fase 4 §4.4). El que
  decide es que **la hipótesis de TranAD es la única de las cuatro de `08-fase7 §1` que cruza el eje
  de complejidad** —transferencia *few-shot* A→B→C—: con A4, «necesita menos datos de la
  arquitectura destino» queda confundido con «la destino tiene otra tasa de base», y F1 sin
  *point-adjustment*, la métrica principal, es sensible a la prevalencia. GDN, USAD y OmniAnomaly no
  se ven afectadas: son intra-arquitectura.
- **Lo que A1 cuesta, dicho sin adornos.** El escalar por arquitectura **absorbe el efecto de la
  topología sobre la tasa de error** —que es un resultado medible— y lo convierte en constante de
  calibración. A1 protege una comparación sacrificando un hallazgo; A4 conserva el hallazgo
  sacrificando una comparación.
- **Elegida A1 con la vía (RTA del 2026-11-10).** Comparación completa, con riesgos uno a uno, en
  `artefactos-fase2/alternativas-decisiones-fase2-2026-10-27.md` §«Eje A *(continuación)*».

#### Lo que la RTA del 2026-11-07 dejó resuelto *(se conserva: es la justificación de B17)*

> **RTA del usuario:** «El hacer que sea por nodo hace que deje de ser comparable. Volvamos a que el
> error sea relativo al grafo, pero dejarlo sobre el cuello también representa un riesgo,
> verifiquemos más alternativas.»
>
> **Queda descartado todo el eje B que declara valores por nodo** —B2 (`p ∝ dem`), B3, B4, B5 y B8—,
> y queda descartada la vuelta a D-2.4 (todo el error en el cuello). Lo que se busca es una **regla
> local idéntica en los 25 nodos**, con la distribución del error como **respuesta del grafo**, no
> como declaración. Eso cambia la pregunta: ya no es «cuánto error pone cada nodo», es «qué regla se
> declara una sola vez para que el grafo decida dónde aparece».

- **Por qué la comparabilidad manda.** Si cada nodo lleva su propio `p`, dos nodos de arquitecturas
  distintas no son piezas equivalentes y ninguna serie por nodo es comparable; peor, los 25 valores
  son parámetros libres **fuera** del vector de complejidad, que es la variable explicativa de toda
  la tesis. Con una regla única, cualquier diferencia entre arquitecturas es atribuible **solo** al
  grafo, que es exactamente la afirmación que la tesis necesita poder hacer. **Y no es un criterio
  nuevo:** es la regla **R-5** de `ESTADO-ACTUAL.md` —«los mecanismos de Fase 2 y 4 se definen sobre
  el rol declarado del nodo, nunca sobre su nombre ni su posición, o dejan de ser comparables entre
  arquitecturas»—, que el reparto por nodo habría violado.
- **Por qué el cuello también es riesgo.** Concentrar el error en un nodo deja 24 columnas en cero:
  el mecanismo D (propagación) no se ejercita, la anomalía es univariante de hecho y un umbral sobre
  los 5xx de un único recurso iguala a cualquier detector multivariante. Es el vacío de C1 aplicado
  a la topología entera.
- **La incompatibilidad que sigue en pie:** `tasa_e2e = Σ λ_rel(n)·p_n`, y `Σ λ_rel(n)` son los
  **saltos esperados** — 1,74 en `a`, 3,97 en `b`, 5,90 en `c`, 6,94 en `d`. Igualar la tasa por
  transacción e igualar la tasa por nodo siguen siendo excluyentes. La regla única resuelve el eje B
  pero **no** decide el eje A: hay que elegir si se iguala la tasa e2e o se deja que el grafo la fije.
- **Medido (2026-11-07, sondeo en unidades de cómputo):** hoy **ningún nodo pasa del 15 % de su
  límite** —`arq-a` 1,4–7,4 %, `arq-b` 6,1–14,5 %, `arq-c` 1,9–11,9 %, `arq-d` 0,8–13,5 %—, con
  `pricing-api` como máximo absoluto. Ahí está la razón de fondo de que la línea base sea cero sin
  estrechar `en_vuelo` a mano: **no hay nada que se encole**. Cualquier regla de holgura relativa
  tiene que subir esa ocupación, y eso la ata al presupuesto de CPU del host (ver D-2.7).
- **Alternativas nuevas (B9–B16) y mecanismo nuevo (C5)**, todas con su vacío metodológico en
  `artefactos-fase2/alternativas-decisiones-fase2-2026-10-27.md`. Las que cumplen «regla única,
  relativa al grafo, distribuida»:
  - **B9 — misma holgura relativa en los 25 nodos.** El límite de cada nodo es el mismo múltiplo de
    su propia función de servicio. **Cero** parámetros por nodo, uno para todo el banco. El reparto
    del error lo decide el grafo: la atrición de `arq-a` y el *fan-out* determinista de `arq-b` ya
    están medidos entregando **la misma media con varianzas distintas** (`arq-a.json`, E-2), así que
    la misma holgura produce tasas distintas — que es el grafo hablando.
  - **B10 — misma holgura relativa + un escalar por arquitectura** para meter la tasa e2e en banda.
    Cuatro números en total, ninguno por nodo. Conserva la comparabilidad **dentro** de cada
    arquitectura, que es donde la tesis compara modelos.
  - **B12 — la regla sobre las aristas, no sobre los nodos.** El grafo *son* sus aristas: se declara
    el `timeout` de cada arista como el mismo múltiplo del `E[S]` del hijo. Lo más literalmente
    relativo al grafo que hay, y el mecanismo B ya existe.
  - **B16 — error declarado solo en las hojas, propagado hacia arriba** por el mecanismo D. La tasa
    e2e queda como función pura de la alcanzabilidad del grafo.
  - *(B11 por capa topológica, B13 sobre el camino crítico, B14 ∝ `llegada_relativa`, B15 ∝ fan-out:
    inventariadas, con sus vacíos; ninguna es regla única sin gradiente arbitrario.)*
- **Propuesta del 2026-11-07, superada el 2026-11-10: A1 · B10 · C5.** Al evaluarla con números, B10
  **degenera en B16**: con una sola holgura `k` el tiempo propio resulta idéntico en los 25 nodos
  —los periodos que tarda una petición son `1/k` y el tamaño del nodo se cancela—, así que el nodo
  que revienta primero es siempre **el de plazo más corto**, y esos son las hojas. Medido a
  `k = 0,33`: `audit-c` y `archive-d` al **127 %** de su plazo mientras la entrada va al 36 %. **B17
  es la corrección**: la regla única se hace relativa al **plazo propio** de cada nodo, que ya es
  propiedad declarada del grafo por el anidamiento de N10, y entonces todos quedan igual de cerca de
  fallar y el error se reparte. Su precio, medido: el tiempo propio **salta ~80 ms por periodo extra**
  de cuota, así que un nodo con plazo de 200 ms y techo de 200m solo tiene 61, 88 y 161 ms
  alcanzables — la fracción objetivo se aproxima, no se acierta. Su vacío: los plazos **no tienen base
  empírica**, se heredan de Fase 3. **B9 y B10** quedan anotadas como variantes más limpias si se
  acepta A4; **B12** como la alternativa si se objeta que la holgura por nodo sigue siendo propiedad
  del nodo.
- **Lo que queda por verificar antes de cerrar** (T-229): si la holgura necesaria para que el error
  aparezca cabe en el host. El sondeo (`tools/fase2/sondeo-unidades.py`) dice que llevar los 25
  nodos a ocupación 0,85 tiene **dos extremos y ninguno es gratis**: con los límites de hoy exige
  **×11 de demanda** y quema **4,84 de los 8 núcleos** solo para las arquitecturas, con ClickHouse,
  Grafana, los *sidecars* de Envoy y los coinquilinos compitiendo por el resto; con la demanda de hoy
  exige bajar los límites a **0,52 núcleos en total**, ~21m por nodo, por debajo de lo que sostiene
  un proceso Node con sondas HTTP. Luego la holgura única se fija en algún punto intermedio y el
  error viene del régimen `W > q` antes que de la contención (D-2.7).

### D-2.7 — ¿la cuota es una perilla declarada o una propiedad emergente? — **CERRADA (2026-11-07)**

> **Régimen ya medido (2026-11-10, T-229).** La pregunta que esta decisión dejaba abierta —si el
> error saldría de `W > q` o de contención real— tiene respuesta: **los dos están activos ya**, y la
> holgura `k` los ordena en las cuatro arquitecturas con **Spearman −0,952**, con el codo en
> `k ≈ 1`. Y una corrección a E-50 que cambia el objetivo de T-225: la cuota **ya es restricción
> activa en 22 de 25 nodos**; la línea base es cero porque el ahogo **no agota ningún plazo**, no
> porque no haya ahogo. Luego no hay que subir la ocupación a 0,85 y las dos ramas caras de E-50
> dejan de hacer falta (**E-53**, `artefactos-fase2/ahogo-y-regimen-2026-11-10.md`).

> **RTA del usuario:** «Dejemos esos 100 ms como *unidad de cómputo* que indique la función de
> servicio de cada nodo. Un nodo debe definir su límite, por ejemplo "5 unidades de cómputo", su
> función de servicio, por ejemplo 2 unidades, y cuando se encolen solicitudes es cuando se verán los
> fallos. De igual manera esto tenemos que seguirlo midiendo y verificar si Kubernetes nos permite
> eso, también cómo entraría a relacionarse con `umbral_en_vuelo`.»
>
> **Ni perilla declarada ni propiedad emergente: la cuota pasa a ser la UNIDAD del modelo.** El tramo
> CFS deja de ser un valor por defecto que estorba y se convierte en el patrón con que se miden las
> dos cosas que hoy están en unidades distintas — el límite del nodo y su función de servicio.

- **La unidad.** `1 unidad de cómputo = 10 ms de CPU dentro del periodo de 100 ms`, o sea **100
  miliCPU**. Con eso las dos magnitudes quedan en la misma unidad y la relación es aritmética:
  `límite en unidades por periodo = umbral.cpu ÷ 100` y `función de servicio = carga.media`. El
  ejemplo del usuario es exacto: un nodo a `500m` tiene **5 unidades** por periodo, y si su función
  de servicio son **2 unidades** caben 2,5 peticiones por periodo antes de que empiece la cola.
- **Qué permite Kubernetes, verificado.** El modelo **no pide nada nuevo**: `limits.cpu` *es* la
  cuota CFS, y «unidades por periodo» es la lectura literal de los miliCPU. Lo que Kubernetes **no**
  expone por pod es cambiar el tramo de 100 ms (`--cpu-cfs-quota-period` es una bandera del kubelet,
  de nodo), y **esta decisión lo vuelve irrelevante**: el tramo ya no es algo que haya que cambiar,
  es la unidad que se declara. Eso cierra el vacío de reproducibilidad por la vía de E5 —declararlo—
  en vez de la de E2 —perforar el aislamiento—, y sin el asterisco de E2.
- **Lo que ya existe y no hay que construir.** La unidad adimensional **ya está**:
  `UNIDAD_TRABAJO_MS` (`values.yaml:121`, hoy **10 ms** (T-228)) con `carga.media` como peso en unidades, y
  el manifiesto ya razona en ellas («1,32 req/s × 6,0 unidades ≈ 103m de los 120m declarados»,
  `arq-a.json`). Y **el encolamiento ya es real**: `trabajar()` parte el trabajo en rebanadas de 2 ms
  cediendo el bucle de eventos entre ellas (`generic-app/index.js:180-190`), precisamente para que
  las peticiones compitan de verdad por el único hilo de Node. Lo único que cambia es **el valor de
  la unidad**, de 15 a 10 ms, para que límite y función de servicio compartan patrón.
- **Coste del cambio de unidad:** reescala los 25 `carga.media` por ×1,5 (0,8 → 1,2; 5,0 → 7,5) para
  conservar el trabajo absoluto. **Es gratis ahora y caro después**, porque T-225 reescribe esos 25
  valores de todos modos; hecho más tarde, invalidaría la calibración ya aplicada.
- **Relación con `umbral.en_vuelo` — y es un cambio de papel.** Son dos límites distintos:
  `en_vuelo` es **admisión** (cuántas entran, mecanismo A → `shed`) y la unidad de cómputo es
  **servicio** (a qué ritmo se vacían, mecanismos C y el ahogo de cuota). Si `en_vuelo` queda por
  debajo del codo de encolamiento, el nodo **rechaza antes de llegar a encolar**: el error es todo
  `shed`, la latencia no crece y se cae justo en el vacío de C1 —solo se mueve el contador—. Para que
  el error venga de la cola, como pide la RTA, `en_vuelo` tiene que estar **por encima** del codo.
  Luego **`en_vuelo` deja de ser la perilla principal y pasa a ser un raíl de seguridad**, y la
  `causa_error` dominante de la línea base pasa de `shed` a `deadline`. Eso ya es compatible con el
  banco de hoy, donde `en_vuelo` vale 5–42: **cae la propuesta de bajarlo a 1–4** de T-214a.
- **Dos regímenes, y el presupuesto de CPU decide cuál.** (i) **`W > q`**: una sola petición cuyo
  trabajo excede la cuota del periodo se ahoga y cruza al siguiente — la latencia crece a saltos de
  periodo **sin necesidad de contención**, es el término N3 y es barato en CPU. (ii) **ocupación → 1**:
  cola de verdad entre peticiones concurrentes, caro en CPU. El sondeo del 2026-11-07 dice que hoy
  estamos en **1–15 % de ocupación**, y que llegar a 0,85 exige o **×11 de demanda** (4,84 núcleos
  quemados) o **límites de ~21m por nodo** (por debajo del suelo de un proceso Node con sondas). Las
  dos cotas están en **E-50**. **Elegir el régimen es T-229**, y la hipótesis de trabajo es (i) con
  ocupación moderada, no (ii) puro.
- **Lo que sigue en pie de la propuesta anterior:** **E4** (declarar `umbral.cpu_requests` en los 17
  nodos de `c` y `d`, que cierra **E-44**) y **E1** (seguir midiendo el ahogo, T-223 — la RTA lo pide
  explícitamente). **E5** queda **absorbida y reforzada**: el tramo no se registra como nota al pie,
  se declara como la unidad del modelo. **E2, E3, E6 y E7 descartadas.**
- **Vacío metodológico que queda.** La unidad es defendible y reproducible, pero sigue siendo **la de
  este kernel**: una réplica sobre un kubelet con `--cpu-cfs-quota-period` distinto tendría que
  reescalar `carga.media` y `umbral.cpu` a la vez para conservar el modelo. Eso es ahora una
  **instrucción de réplica comprobable**, no un agujero silencioso — que es toda la diferencia.

### D-2.8 — ¿cuántos nodos se calibran en banda: uno o todos? — **CERRADA (2026-10-27)**

> **RTA del usuario:** **todos.** «Prefiero repartir la línea de errores entre todos los nodos para
> simular más realismo. Podemos calibrar después esa línea base conjunta.» Se elige la opción (b).
> Consecuencias en D-2.5 (la `causa_error` pasa a ser una mezcla medida), en **D-2.10** (hay que
> declarar la forma del reparto) y en el Bloque 1 del backlog, que pasa de calibrar 4 cuellos a
> resolver 25 nodos (T-225, T-214a, T-226). La objeción de «punto fijo de 25 dimensiones» que se
> había anotado contra esta opción **era incorrecta**: declarada la forma, queda un escalar por
> arquitectura. Evidencia: `artefactos-fase2/linea-base-repartida-2026-10-27.md`.

*Registro previo a la decisión, conservado como contexto. La «Propuesta: (a)» de abajo quedó
superada por la RTA.*

- **En juego:** la propuesta de T-214a calibra **un** nodo por arquitectura, el cuello declarado. El
  resto se queda en `P(shed)` ≈ 10⁻¹⁰, o sea en cero. Pero los 25 nodos **tienen** ventana: lo
  comprobado es que a cada uno lo entra un `m` distinto, forzado por abajo por su subárbol y por
  arriba por su plazo — `m = 1` en las hojas de plazo corto (`audit-c`, `archive-d`, `auth-api`,
  `ledger-api`), `m = 2` en la mayoría, `m = 3` en las entradas con *fanout* paralelo y subárbol
  pesado (`front-c`, `edge-d`, `order-d`). Así que esto no es una limitación del banco: es una
  elección.
- **Opciones:** (a) **solo el cuello declarado**; (b) **los 25 nodos** en banda, cada uno con su `m`;
  (c) un subconjunto declarado —cuello + entrada— como configuración intermedia.
- **Propuesta: (a) para la línea base de Fase 2, y (b) como factor de estudio de Fase 7.** Con (b)
  el mecanismo D (propagación) entra en juego: un `shed` aguas abajo se convierte en `dependencia`
  aguas arriba, la `causa_error` de la línea base deja de ser única y D-2.5 se rompe. Eso **no** es
  un defecto —es más realista—, pero no puede ser la línea base contra la que se mide todo lo demás.
  En cambio «cuántos nodos operan cerca de su codo» es exactamente una dimensión parametrizable del
  vector de complejidad (Fase 3 §3.4), y mide algo que la tesis quiere medir: si los detectores
  distinguen una arquitectura con un punto caliente de una con el error repartido.

### D-2.9 — fase del ciclo durante las campañas — **CERRADA (2026-11-07) · CORREGIDA (2026-11-10): el fin de semana se elimina**

> **RTA del usuario (2026-11-10):** «Sobre el reloj la instrucción es eliminar fines de semana, en
> fases posteriores veremos si la agregamos de nuevo, por ahora anotada como riesgo.»
>
> **Invierte la RTA del 2026-11-07**, que pedía simularlos. El reloj sigue sin tocarse —
> `aceleracion = 150` se queda, no se frena (F1), no se congela (F3), no se aplana (F7) — y el
> confusor de fase sigue aceptado como riesgo. Lo que cambia es que **la semana deja de tener
> estructura**: los siete días simulados son laborables y del mismo nivel.
>
> **Reencuadrada el mismo día por D-2.11:** lo que sigue describe bien *qué* se cambió, pero el
> «riesgo diferencial a sistemas reales» de más abajo está escrito sobre una premisa que D-2.11
> corrige — el ciclo lo pone el generador, así que no es que al banco le falte estacionalidad, es que
> **su perfil declara el ciclo diario y no el semanal**. Leer D-2.11 antes de usar estos párrafos en
> el capítulo de validez.

- **Aplicado como interruptor, no como borrado**, porque la RTA dice «veremos si la agregamos de
  nuevo»: `CICLO_SEMANAL` en `traffic_generator.py:533` (por defecto `0`, declarado explícitamente en
  `k8s/base/40-gateway-observabilidad.yaml:324`). Con `0`: `FINDE = ∅`, `FACTOR_DIA = [1,0]×7` y el
  atípico `festivo` —que es un día con *forma* de fin de semana— no se sortea; `CURVA_FINDE` y
  `FACTOR_DIA_SEMANAL` siguen en el código sin usarse. Con `1` se recupera exactamente el
  comportamiento de **T-213/T-217**. Las dos ramas verificadas: con `0` los siete días dan el mismo
  multiplicador (0,100 / 0,775 / 1,000 / 0,467 a las 3, 9, 13 y 19 h) y `curva = "laboral"` siempre;
  con `1` vuelven lunes 1,05, viernes 0,92 y sábado-domingo con su forma propia.
- **Lo que se pierde, y es el motivo de D-C.** El ciclo semanal se añadió el 2026-09-09 justamente
  porque *«las escalas jornada y semana del barrido de ventanas de Fase 5 no tenían nada que medir»*.
  Al eliminarlo vuelven a no tenerlo: la escala «semana» pasa a ser **siete repeticiones idénticas
  del día**, no un periodo propio. Fase 5 puede seguir barriendo esa ventana, pero el resultado ya no
  se puede leer como «¿necesita el modelo contexto de una semana?», sino solo como «¿le estorba una
  ventana siete veces más larga de lo necesario?». Queda anotado como **riesgo abierto**, con la
  vuelta atrás a un interruptor de distancia.
- **Lo que se gana, que no es poco.** La normalidad pasa a estar cubierta por **un** día simulado
  (1 h de reloj) en vez de una semana (7 h): el corpus necesario para que el detector haya visto
  «toda» la normalidad se reduce ×7. Y la región normal que el modelo aprende es más estrecha, porque
  no incluye dos días de forma distinta vistos pocas veces — con lo que el fallo inyectado destaca
  por ser fallo, no por caer en un día raro.
- **El corpus queda partido por el redespliegue, no por esta fecha.** El interruptor está en el
  código y en el manifiesto, pero **la imagen `mock-traffic-generator:2.1` no lee la variable**: hasta
  que se reconstruya (2.2) y se redespliegue, el generador en vuelo sigue produciendo fin de semana.
  Desde ese redespliegue hacia atrás, las filas de `banco.reloj` y `banco.trazas` **sí** tienen fin de
  semana. No es un problema práctico
  —hoy la línea base de error es cero, así que ese corpus no sirve para entrenar y se recaptura
  después de T-214a—, pero cualquier análisis que mezcle los dos tramos tiene que filtrar por fecha.
  Comprobable: `curva` vale `finde` en las filas viejas y `laboral` en todas las nuevas.
- **Riesgo diferencial a sistemas reales, el que se anota.** Antes decía «el ciclo semanal del banco
  es sintético»; ahora es más fuerte: **no hay ciclo semanal**. Un sistema real lo tiene siempre, con
  calendario encima. Luego el banco **no contiene la clase del falso positivo estacional** y la tesis
  no puede afirmar nada sobre ella: la tasa de falsos positivos medida aquí es una **cota optimista**
  más holgada todavía que con fin de semana. La comparación **entre** detectores sigue siendo válida
  —todos ven el mismo corpus sin semana—, el **valor absoluto** no es transferible a producción. Lo
  que sigue abajo describe el riesgo tal como quedaría **si se reactiva el interruptor**, y se
  conserva por eso:
- *(vigente solo con `CICLO_SEMANAL=1`)* El ciclo semanal del banco sería
  **sintético, determinista y estacionario**: misma forma cada semana, mismos factores por día,
  reproducible desde `SEMILLA`. Un sistema real tiene calendario (festivos movibles, campañas
  comerciales, cierres de mes), deriva de tendencia y cambios de forma por despliegues. Un detector
  que aquí aprenda el ciclo semanal en dos semanas de corpus lo aprende **mejor de lo que podría
  aprenderlo en producción**, así que *la tasa de falsos positivos estacionales medida en este banco
  es una cota optimista*. Eso hay que decirlo al presentar los resultados: la comparación **entre**
  detectores sigue siendo válida —todos ven el mismo ciclo—, el **valor absoluto** de la métrica no
  es transferible a producción.
- **Lo que queda abierto por decisión, y conviene no disimularlo.** El confusor sigue ahí: una
  campaña de 2 040 s de reloj barre **13,6 h simuladas**, con el **control** en las horas simuladas
  **0–4,0** y la **meseta** en las **6,0–13,6**. Parte de la diferencia que el detector verá es la
  curva diaria, no el fallo. Se acepta como riesgo; **y F5 + F6 siguen disponibles sin tocar el
  banco**, porque son decisiones de *análisis*, no de ejecución: comparar la ventana de fallo contra
  las mismas horas simuladas de otros días (F5) y añadir control simétrico antes y después (F6) se
  hacen sobre el corpus ya capturado. *(Corregido el 2026-11-10: con el fin de semana eliminado, F5
  solo puede exigir fase homóloga en **hora simulada**. La versión anterior decía que el ciclo
  semanal «mejora F5» porque permitía exigirla también en día de la semana; con `CICLO_SEMANAL=0`
  todos los días son homólogos y eso deja de aportar.)*
- **Instrumento imprescindible en cualquier caso:** `fase_ciclo` se guarda hoy como un escalar en
  `ini_real` (`ejecutar-campana.py:462`), que no puede describir un barrido de 13,6 h. Debe
  registrarse **al inicio y al final de cada segmento**, o no hay forma de comprobar a posteriori si
  el confusor actuó, ni de aplicar F5/F6 después.
- **La unidad, que el plan tenía mal y se conserva aquí como corrección.** `TIME_ACCELERATION = 150`
  **no es un cociente adimensional**: son los *segundos de reloj que dura una hora simulada*
  (`traffic_generator.py:55`, y `validar-campana.py:seg_sim_por_seg_reloj` lo documenta porque el
  propio validador se equivocó aquí). Luego **1 s de reloj = 24 s simulados**, un día simulado cuesta
  **1 h de reloj** y una semana 7 h. Las versiones anteriores de esta decisión decían «9,6 min por día
  simulado» y «4–5 días simulados por campaña»: las dos trataban 150 como razón y erraban por un
  factor 6,25.
- **Dónde NO está el problema:** en la cuota de CPU. El reloj simulado es un escalar en `banco.reloj`
  que solo decide el multiplicador del *pool* de personas; el periodo CFS de 100 ms lo cuenta el
  kernel en tiempo real, y `deadline_ms`, `timeout_ms`, `E[S]` y `q` están todos en milisegundos de
  reloj. Las dos escalas no se tocan. Y una hora simulada son 150 s de reloj, unas **300 veces** el
  tiempo de relajación de la cola (≈ 3·`E[S]` ≈ 0,5 s), así que el régimen estacionario que N8 supone
  se alcanza de sobra **dentro** de cada fase: la aceleración no invalida Erlang-B. *(Esto sigue
  siendo cierto con la unidad de cómputo de D-2.7: la unidad son 10 ms de **reloj**, no de reloj
  simulado.)*
- **Inventario de las 9 alternativas y sus vacíos (F1–F9):
  `artefactos-fase2/alternativas-decisiones-fase2-2026-10-27.md`.** F1, F3 y F7 quedan **descartadas
  por la RTA**; su vacío además estaba identificado: aplanar el ciclo del corpus de campañas crea un
  desajuste entrenamiento/prueba contra el corpus de normalidad, que sí tiene ritmo.

### D-2.12 — ¿cuánto se puede acelerar el reloj? — **CERRADA (2026-11-17): el reloj se queda en 150**

> **RTA del usuario (2026-11-17):** «si las campañas no serán aceleradas entonces mantengamos por
> ahora el reloj como está. Sobre las ventanas podemos entonces probar con varias.»
>
> **Lo que queda decidido.** La aceleración sigue en **150** —un día simulado = 1 h de reloj, una
> semana = 7 h— porque el motivo que abrió la decisión no se sostenía: **acelerar el reloj no acorta
> las campañas**, una de 1 800 s sigue durando 1 800 s y las 68 seguirán costando 10,3 h. Lo único
> que acortaba era la **captura de ciclos**, y eso no compensa regenerar los 68 descriptores ni
> empeorar el confusor de fase de D-2.9 justo antes de calibrar. El **caudal** (T-224, λ ×2,5) **no
> se toca todavía**, por la misma razón de orden: mueve el punto de operación que T-225 va a
> calibrar.
>
> **El ancho de ventana pasa a ser un eje que se barre**, no un número fijo — y se midió cuál es su
> rango: **`artefactos-fase5/suelo-de-ventana-2026-11-17.md`** (**E-64**). Hay un **suelo** de
> muestreo —T-038, **condicionado a la fase del ciclo como quedó declarado el 2026-09-15**: 150 s por
> servicio, 600 s por endpoint nominal y 600 s por arista— y un **techo** de ciclo —600 s se come el
> 2 % de la amplitud del día, 900 s el 3 %, 1 800 s el 15 % y 3 600 s el 100 %—. **Los 300 s que el
> plan ya usaba quedan confirmados** para la granularidad A, con `p05` de 101 a 518. El barrido
> decidido es **150 / 300 / 600 s con salto de 150 s**, y es **T-234**.
>
> **Hay un aviso de método en ese mismo artefacto, y conviene leerlo:** medir T-038 sin condicionar a
> la fase —valle incluido— daba suelos de 900 y 1 800 s, o sea una conclusión alarmante y falsa. El
> número salía, la tabla se veía bien, y lo que estaba mal era qué población se había medido.
>
> **Corrección a la tabla de abajo.** La columna «puntos/día simulado» la calcula del **ancho** de la
> ventana, y está mal planteada: con ventanas solapadas **la resolución de la serie la da el salto
> (`--stride`), no el ancho**. Con salto de 150 s —una hora simulada exacta— salen 24 puntos por día
> simulado con cualquiera de los anchos. El ancho decide cuánta muestra hay **detrás de cada punto**;
> el salto, cuántos puntos hay. La tabla se conserva porque la aritmética de la aceleración sigue
> siendo correcta.

> **RTA del usuario:** «Déjalo como decisión abierta, permitirá acelerar los entrenamientos y la
> ejecución de las campañas.»
>
> **La aceleración y el caudal son UN SOLO par de perillas**, y la decisión es dónde ponerlas. Se
> deja abierta a propósito: el momento de decidirla es **antes de T-225**, porque cambia el punto de
> operación que esa tarea calibra.

- **Qué sería el cambio.** `TIME_ACCELERATION` son los segundos de reloj que dura una hora simulada.
  Hoy **150** → un día simulado = 1 h de reloj. **1 día en 24 minutos es `aceleracion = 60`.** Nada
  en el código lo impide, y ya es un parámetro **por campaña**: los 68 descriptores llevan
  `"aceleracion": 150` dentro.
- **Lo que NO se rompe: la estacionariedad.** Una hora simulada a 60 s sigue siendo **133 veces** el
  tiempo de relajación de la cola (≈ 3·`E[S]` ≈ 0,5 s), así que N8 y Erlang-B siguen válidos. Ni a
  30 se rompe. No es la restricción activa, y conviene decirlo porque parece que lo fuera.
- **Lo que sí cambia: la resolución.**

  | `accel` | 1 día | 1 semana | puntos/día simulado (W = 300 s) | puntos/día (W = 60 s) | h simuladas en una campaña de 1 800 s |
  |--:|---|---|--:|--:|--:|
  | 300 | 2,0 h | 14,0 h | 24,0 | 120 | 6,0 |
  | **150** *(hoy)* | 1,0 h | 7,0 h | 12,0 | 60 | 12,0 |
  | **60** | **24 min** | **2,8 h** | **4,8** | **24** | **30,0** |
  | 30 | 12 min | 1,4 h | 2,4 | 12 | 60,0 |

- **La razón de fondo, y es la que hay que no olvidar:** **acelerar el reloj no genera más datos.**
  El caudal del generador está en segundos **reales** (≈ 0,9 req/s por arquitectura), así que una
  ventana de 60 s contiene las mismas ≈ 54 transacciones sea cual sea la aceleración —el criterio
  `p05 ≥ 20` de T-038 **no se ve afectado**—. Lo único que cambia es **cuánto tiempo simulado cubre
  esa ventana**, o sea la **resolución** con que se describe el ciclo. Para un tiempo de reloj dado
  el total de puntos es fijo: acelerar solo los mueve de «resolución dentro del periodo» a «número de
  periodos». Es la disyuntiva que abre **D-2.11** — a `accel = 60` el ciclo semanal baja de 21–35 h a
  **8,4–14 h** de captura, pero con 4,8 puntos por día simulado si la ventana de referencia sigue en
  300 s, y con eso **la forma del día desaparece**. Las dos periodicidades compiten por los mismos
  puntos.
- **Dos efectos colaterales que hay que mirar antes de tocarlo.**
  1. **La campaña se desparrama.** A `accel = 60` una campaña de 1 800 s cubre **30 horas
     simuladas** —más de un día completo—, así que el control y la meseta caen en fases opuestas del
     ciclo y el confusor de fase que D-2.9 acepta como riesgo **empeora**.
  2. **Hay que regenerar los 68 descriptores**, porque cada uno lleva su `aceleracion` escrita. Ya
     pasó una vez: **E-37**, las campañas caducaron porque los manifiestos cambiaron 27 minutos
     después de generarlas.
- **La forma que tendría la decisión si se toma.** Acelerar **solo** no basta; lo que falta es
  caudal, y las dos palancas se complementan:
  - `accel = 60` **con la ventana de referencia en W = 60 s** → 24 puntos por día simulado, uno por
    hora simulada, que sí describe la forma; y una semana en 2,8 h de reloj.
  - **subir λ** (el *pool*, hoy 10) para recuperar densidad por ventana — y esto tiene un regalo:
    ×2,5 de caudal mueve la ocupación del **1–15 %** medido en **E-50** hacia el 25 %, **en la
    dirección en que el error aparece**. Cuesta CPU del host, que es la rama de los 4,84 núcleos.
  - Lo segundo **es T-224** (el caudal declarado por arquitectura), que ya está en el *backlog*.
- **Criterio que la decisión tendría que declarar** —y que hoy no existe—: **cuántos puntos por
  periodo se exigen** para cada ciclo declarado. Con eso, la aceleración deja de ser una preferencia
  y pasa a ser una consecuencia: `puntos por periodo = accel × periodo_h ÷ W`.
- **Por qué queda abierta y no cerrada.** Mueve el punto de operación, y T-225 está a punto de
  calibrarlo. El orden correcto es decidirla **antes** de T-225 o **después** de T-226, nunca en
  medio — si no, se calibra contra un caudal que luego cambia. La memoria del proyecto lo dice de
  otra forma: ante dudas de validez experimental, congelar y documentar antes que seguir tocando.

### D-2.11 — ¿de dónde sale la periodicidad del tráfico? — **REENCUADRE (2026-11-10)**

> **RTA del usuario:** «No podemos decir que todos los sistemas llevan las mismas tendencias, no
> todos funcionan por días laborales y picos de trabajo o fines de semana. En este caso es el
> generador de tráfico —la simulación de clientes— la que define el comportamiento. Pienso que debe
> haber un motor de tráfico que sea parametrizable con esos comportamientos, y los modelos encontrar
> esos patrones en su entrenamiento (si son diarios, semanales, etc.).»
>
> **Reencuadra D-2.9 y D-C.** La periodicidad **no es un supuesto sobre los sistemas reales**: es un
> **parámetro declarado del motor de tráfico**. El banco no afirma que los sistemas tengan jornada
> laboral; afirma que *esta* simulación de clientes declara *estos* ciclos. Y entonces «¿aprende el
> modelo el ciclo?» deja de ser un supuesto y pasa a ser **lo que se mide**.

- **Por qué el reencuadre es correcto y el anterior no.** El 2026-11-10 escribí el riesgo así: «el
  banco no contiene la clase del falso positivo estacional, luego la tasa medida es cota optimista».
  Eso trata el ciclo semanal como *propiedad del mundo* que al banco le falta. Pero el ciclo lo pone
  el generador, así que no falta nada: **está declarado o no está declarado**. El riesgo cambia de
  naturaleza — de «el banco es menos rico que la realidad» a «la tesis solo puede afirmar algo sobre
  las periodicidades que declaró» — y eso es un **alcance**, que se escribe, no un agujero.
- **Lo que el motor ya hace** *(verificado contra el banco vivo, 2026-11-10)*. Más de lo que el plan
  venía suponiendo:
  - **Perfil por arquitectura, ya cableado y sin usar.** `perfil_temporal` se lee del manifiesto de
    zona (`traffic_generator.py:213-214`), llega al `TemporalEngine` (`:1154`) y se aplica en
    `_base_multiplier` (`:709`), con `curva_laboral`, `curva_finde`, `factor_dia` y `escala` por
    arquitectura. **Ninguna de las cuatro lo declara**, así que las cuatro comparten el perfil común.
    Es exactamente lo que pedía **D-B** —«el perfil de tráfico debe llegar a ser propio de cada
    arquitectura, p. ej. una con cargas nocturnas»— y lleva desde el 2026-09-15 disponible.
  - **Varias escalas de periodicidad ya conviven**, todas declaradas y deterministas dada la
    `SEMILLA`: ruido suave sobre periodos **inconmensurables** (5,3 / 11,9 / 27,7 / 61,1 h global, más
    3,1 / 7,7 / 17,3 h por arquitectura), un factor log-normal **por día**, días **atípicos** con
    p = 0,07, y un **ciclo estacional de 8 semanas** con amplitud 0,04. El motor no es monociclo: es
    multiescala y parametrizable en `VARIABILIDAD`.
- **Lo que NO es parametrizable, y es el trabajo que queda (T-231).** Los **valores** se pueden
  cambiar; la **estructura** está fija en el código: existen exactamente dos curvas y se llaman
  `laboral` y `finde`, el día tiene 24 h, la semana tiene 7 días y el fin de semana es `{5, 6}`. No
  se puede declarar «este sistema tiene un ciclo de lotes de 4 h y ninguna estructura semanal», ni un
  cierre mensual, sin tocar el motor. La forma general es declarar una **lista de ciclos**
  —`[{periodo_h, forma}]`— de modo que el día, la semana y la estación sean **tres entradas del mismo
  tipo**. Con eso, «fin de semana» pasa a ser **una configuración** y no un concepto del código, y el
  `CICLO_SEMANAL` de D-2.9 queda como lo que es: una **forma transitoria** del mismo parámetro — el
  perfil por defecto declara solo el ciclo diario.
- **El límite que hay que escribir: declarable no es lo mismo que aprendible.** Con el reloj de hoy
  —1 día simulado = 1 h de reloj— un ciclo solo es aprendible si el corpus contiene **varios
  periodos**: diario, 3–5 periodos = **3–5 h** de captura; semanal, 3–5 periodos = **21–35 h**;
  mensual, 3 periodos ≈ **90 h**, casi cuatro días de captura continua. Luego lo declarable es
  ilimitado y lo **aprendible está acotado por el tiempo de captura**. Esa es la razón práctica —no
  una afirmación sobre el mundo— de que el perfil por defecto declare solo el ciclo diario, y es la
  frase que sustituye a «cota optimista».
- **La hipótesis que habilita, y su coste.** «Los modelos encuentran esos patrones en su
  entrenamiento» es **medible**: es la razón ventana/periodo de **T-041** (Fase 5) y toca directamente
  las hipótesis de OmniAnomaly (autocorrelación explícita) y TranAD. Pero si la periodicidad se
  convierte en **factor barrido**, multiplica las 68 campañas por el número de perfiles.
  **Recomendación: la misma forma que la vía de A1** — declarar el perfil por arquitectura (cierra
  D-B) y barrer la periodicidad **solo en el corpus de normalidad**, donde una corrida cuesta horas y
  no campañas. En las campañas, perfil **fijo** por arquitectura, que es la condición experimental.
- **Lo que esto no cambia.** El fin de semana sigue **fuera** del perfil por defecto (la RTA de
  D-2.9), el reloj sigue sin tocarse y la vuelta atrás sigue siendo un interruptor. Lo que cambia es
  **cómo se escribe** en el capítulo de validez: no «al banco le falta estacionalidad semanal», sino
  «el perfil declarado para estas campañas contiene el ciclo diario y no el semanal; el motor admite
  ambos y la elección es un parámetro del experimento».

## Entregables

0. ✅ `tools/banco-metrics/` + `artefactos-fase2/linea-base-recursos.md` — instrumentación de
   recursos del host y línea base de referencia *(2026-08-21)*.
1. ✅ **El motor de comportamiento** (`generic-app:2.2`): seis mecanismos, la latencia y el error
   como consecuencia de trabajo real contra umbrales declarados *(2026-09-05, §2.5)*.
2. ✅ JSON Schema del descriptor de campaña + validador con 10 casos *(2026-09-11, §2.4b)*.
3. ✅ **La función de servicio del banco, documentada y validada**: `16-manual-de-formulas.md`
   (N1–N12) y `artefactos-fase2/validacion-modelo-2026-10-25.md`, con
   `tools/fase2/modelo-servicio.py` para reproducirlo *(2026-10-25)*.
4. ⬜ **Línea base de error en banda 0,5–2 % en el pico**, con el punto de operación aplicado y
   verificado sobre un ciclo completo (T-214a–d).
5. ⬜ `TemporalEngine` documentado como NHPP con parámetros calibrables (T-209).
6. ⬜ Reporte de la prueba de integración de escenarios mixtos (T-212), con su corrida de
   `banco-metrics` como evidencia de que el host no la contaminó.

## Herramientas

- `tools/banco-metrics/` (§2.0) — recursos del host y pods, con veredictos persistidos en
  `banco.salud`. Obligatoria alrededor de toda medición de esta fase.
- **`tools/fase2/modelo-servicio.py`** (nueva, 2026-10-25) — las once fórmulas de
  `16-manual-de-formulas.md` aplicadas a los cuatro manifiestos: flujo (N7), servicio (N3–N6) y
  ventana de operación (N8–N12). `--cuellos` imprime la propuesta de T-214a; `--medir` relee `λ` y
  `E[S]` de ClickHouse.
- **`tools/fase2/sondeo-unidades.py`** (2026-11-07) — ocupación de los 25 nodos en unidades de
  cómputo y las dos cotas del presupuesto del host (**E-50**).
- **`tools/fase2/verificar-unidad.py`** (nueva, 2026-11-10) — checkpoint de **T-228**: compara el
  `E[S]` de cada nodo antes y después del cambio de unidad **emparejando por fase del ciclo**, que es
  lo que hace válida la comparación: dos ventanas de reloj consecutivas están en fases distintas y la
  diferencia que sale es del ciclo, no del cambio. Reconstruye la hora simulada del reloj
  determinista (validado contra `banco.reloj`: coincide a 0,004 h).
- **`tools/fase2/sondeo-ahogo.py`** (nueva, 2026-11-10) — el ahogo de cuota de los 25 nodos **por
  deltas** de `cpu.stat` (dos muestras: los acumulados desde el arranque del pod no son
  comparables entre pods de edades distintas). Da la tasa de ahogo, la espera media contra la cota
  `P − q`, la ocupación de la cuota sobre periodos activos y el régimen de cada nodo. Es la
  herramienta de T-229.
- `tools/campanas/` — esquema, validador, generador y actuador de campañas (§2.4b).
- `/sys/fs/cgroup/cpu.stat` de cada pod — la única fuente del ahogo de cuota mientras T-223 no
  exista (`nr_throttled`, `throttled_usec`).
- Python stdlib. **Sin `numpy`** en el host: el modelo resuelve el flujo por sustitución hacia
  delante sobre el DAG, que no necesita invertir `(I − Pᵗ)`.

## Riesgos y bloqueos potenciales

| Riesgo | Impacto | Mitigación |
|---|---|---|
| **El punto de operación es un punto fijo con realimentación, y el cálculo de una pasada omite tres términos** | La primera pasada no cae en banda, y si se corrige a ciegas se oscila. Los tres: **(1)** el generador es de bucle cerrado, así que al subir `E[S]` baja λ y `L` sube menos de lo predicho (**E-48**, empuja por debajo); **(2)** en cuanto `P(shed) > 0` el `E[S]` *medido* mezcla rechazos rápidos con servicios lentos, así que queda por debajo del `E[S]` de servicio que modela N5 (empuja por debajo); **(3)** el término de cuota es **discontinuo**, así que cerca de un cruce de `q` un error pequeño en `carga` da un error grande en `E[S]`, **en cualquier dirección** | Leer la primera pasada como **medición**, no como intento de acertar: fija `carga` en el centro de la ventana, mide `λ` y `E[S]` reales y resuelve la segunda (T-214c). El cruce de cuota está localizado: al extremo bajo de su ventana `pricing-api`, `price-c` y `payment-d` ya cruzan `q` (`k` = 2, 3 y 2), y `catalog-api` **no** (`W` = 18,6 ms contra `q` = 20), así que es el único que entra por la rama lineal y el único donde (1) y (2) mandan solos |
| **El ahogo de cuota no deja rastro en los datos** *(T-223 **decidida el 2026-11-17: A + C**, `artefactos-fase2/decisiones-tomadas-2026-11-17.md`; el trabajo es T-232 y T-233)* | Una ventana con 25 % de periodos ahogados es indistinguible de un fallo de latencia inyectado: contamina el *ground truth* de Fase 4 | T-223: `nr_throttled`/`throttled_usec` por nodo en una serie consultable. Misma clase de error que T-205 |
| **`a_n` depende de cuántas arquitecturas estén desplegadas** (E-41) | `λ`, `L` y la tasa de error de las cuatro cambian sin que nadie toque un manifiesto; ya ocurrió el 2026-10-05 | D-2.6: declarar el *pool* por arquitectura, o registrar el número de arquitecturas como covariable de bloque |
| El host satura y produce latencias que se confunden con las del escenario | Amenaza directa a la validez del *ground truth*, sin rastro en las trazas | `banco-metrics watch` alrededor de cada medición; descartar ventanas con `swap-thrashing` u `oom-kill` (T-205) |
| Subir la carga de los cuatro cuellos a la vez aumenta el consumo del host | Los escenarios mixtos podrían no caber | Medido: las cuatro subidas suman ≈ 0,25 núcleos de 8, y ningún cuello pasa de 77m de su techo. Margen amplio, pero hay que **remedirlo** bajo campaña (T-204) |
| **La propagación en cascada puede volverse inestable con los 25 nodos en su codo** | «Todo cae» y los escenarios pierden valor como *ground truth* diferenciado. Con D-2.8 = *repartir* este riesgo pasa de hipotético a **activo**: era la razón principal para calibrar un solo nodo | **No está medido.** T-226 lo verifica sobre un ciclo completo antes de lanzar campañas. Si se dispara, la salida es subir `en_vuelo` de los nodos aguas arriba, no bajar la banda |
| **La ocupación que el error necesita puede no caber en el host** | Hoy los 25 nodos están al **1–15 %** de su límite: no hay nada que se encole, y de ahí que la línea base sea cero. Subirlos a ocupación 0,85 tiene **dos extremos y ninguno es gratis**: con los límites de hoy exige **×11 de demanda** y quema **4,84 núcleos** solo de arquitectura, con ClickHouse, Grafana, los *sidecars* y los coinquilinos compitiendo por los 8; con la demanda de hoy exige bajar los límites a **0,52 núcleos en total**, ~21m por nodo, por debajo de lo que un proceso Node con sondas HTTP puede sostener | T-229 mide las dos cotas antes de calibrar, con `banco-metrics` y con el **suelo práctico de `umbral.cpu`**, que es el dato que falta. Salida prevista: el régimen **`W > q`** —ahogo de cuota de una sola petición, que produce latencia a saltos de periodo **sin necesidad de contención** y es barato en CPU— con ocupación moderada en algún punto intermedio. Reproducible con `tools/fase2/sondeo-unidades.py` |
| **Cada redespliegue inyecta una ráfaga de `dependencia` indistinguible de un fallo inyectado** | Con `maxSurge: 0` (E-59) el nodo desaparece unos segundos y sus llamadores escriben 5xx: medido **4,27 % en `arq-c` y 2,21 % en `arq-d`** durante el redespliegue, **0 % después**. Las dos tasas caen **dentro** de la banda 0,5–2 % de D-2.3, así que se podrían confundir con la línea base que el banco busca | **E-60.** La ventana de todo redespliegue sale del corpus, igual que el hueco de T-205 y que la del experimento de suelo de CPU. Mitigación ya disponible: `banco.anotar` la ventana al desplegar —como hace el ejecutor de campañas— y filtrar por ella al ventanear. No se revierte E-59: la alternativa era ensanchar la cuota, y entonces el presupuesto por arquitectura dejaría de significar nada |
| **El corpus solo contiene las periodicidades que su perfil declara** | Si se presenta como «el banco reproduce la normalidad de un sistema real», es falso: reproduce la del **perfil declarado**. Y el perfil por defecto trae solo el ciclo diario, así que ninguna conclusión sobre falsos positivos de escala semanal o mensual está respaldada | **Reencuadrado por D-2.11**: la periodicidad es parámetro del motor, no supuesto sobre el mundo. Se escribe como **alcance** en el capítulo de validez —qué ciclos declara cada arquitectura y cuántos periodos de cada uno contiene la captura— y la cota real no es conceptual sino de **tiempo de captura**: aprender un ciclo pide 3–5 periodos, o sea 3–5 h para el diario, 21–35 h para el semanal y ≈ 90 h para el mensual. T-231 lo hace declarable; la comparación **entre** detectores no queda afectada porque todos ven el mismo corpus |
| **El cambio de unidad reescala los 25 `carga.media`** | `UNIDAD_TRABAJO_MS` de 15 a 10 ms multiplica los pesos por 1,5. Hecho a destiempo invalidaría una calibración ya aplicada, y el trabajo absoluto cambiaría sin querer | T-228 va **antes** de T-225 y T-214a a propósito: ahora es gratis porque esos 25 valores se reescriben de todos modos. Su checkpoint exigía `E[S]` por nodo dentro del ±5 % del valor de hoy «como prueba de que solo cambió la unidad», y **eso resultó ser falso**: el A/B de E-62 (2026-11-17) mide **+15,1 %** conservando el trabajo absoluto exacto, porque el término de cuota de E-45 depende del **tamaño del trozo**, no solo del total. Checkpoint sustituido por **uniformidad** de la unidad en los 25 nodos y `E[S]` **medido** |

## Dependencias

- Depende de Fase 1 (contrato de interfaz actual documentado).
- Comparte implementación con Fase 4 (ver nota de fusión en `README.md §3`); debe coordinarse en paralelo, no en secuencia estricta.
- Es prerrequisito de Fase 5 (las series temporales deben capturar ventanas con comportamiento mixto para ser útiles) y de Fase 7 (las hipótesis de cada modelo se prueban contra estos escenarios).

## Decisiones

### D-2.1 — Instrumentación propia de recursos del host en vez de exportadores estándar
- **Fecha:** 2026-08-21
- **Contexto:** esta fase necesita distinguir una anomalía inyectada de una causada por saturación del host. El stack de observabilidad del banco (Grafana + ClickHouse) mide el *tráfico*, no el *host*. La ruta convencional sería `node-exporter` + `cAdvisor` + Prometheus.
- **Decisión:** construir `tools/banco-metrics/` (Python stdlib, sin dependencias) en vez de desplegar el stack Prometheus.
- **Alternativas consideradas:** (a) `node-exporter`+`cAdvisor`+Prometheus+Grafana; (b) `docker stats` a mano; (c) `psutil`/`glances`.
- **Consecuencias:** (a) habría añadido 3 contenedores más a un host que ya usa swap al 50% — el instrumento de medida habría empeorado lo que mide, y además duplicaría el problema al migrar a Kubernetes (donde el stack correcto es otro: `kube-state-metrics`, `metrics-server`). (b) no expone PSI, ni el límite propio de cada contenedor, ni el paginado activo — las tres señales que resultaron decisivas. (c) requiere instalar dependencias en un host donde `psutil` no está y Python es 3.14. La herramienta propia mide desde fuera, cuesta ~0 recursos, y su lógica de correlación (veredictos) es lo que realmente aporta valor y no existe en ningún exportador genérico. **Coste asumido:** no hay series históricas ni alertas; para eso, tras migrar a Kubernetes, se reevalúa un stack estándar (queda como pregunta abierta de Fase 3).

### D-2.2 — §2.1-§2.4 se implementan sobre el banco v2, no sobre el v1
- **Fecha:** 2026-08-21
- **Contexto:** con §2.0 cerrado, la opción inmediata era implementar los 4 mecanismos sobre el banco v1 (Docker Compose), que estaba desplegado y ya instrumentado. El cronograma lo permitía: Fase 2 no depende de Chaos Mesh, solo de Redis, así que podía correr en paralelo a H2a.
- **Decisión:** **no.** Los 4 mecanismos se posponen hasta que la migración a Kubernetes (Fase 3 §3.0, hito H2a) esté completa. El banco v1 se apaga; Fase 2 se reanuda sobre el v2.
- **Alternativas consideradas:** (a) implementar todo sobre v1 y migrarlo después; (b) implementar solo la parte portable (motor de comportamiento dentro de `generic-app` + Redis, que viaja como imagen sin cambios) y dejar el cableado de despliegue para Helm; (c) posponer todo — **elegida**.
- **Consecuencias:** se evita validar dos veces los mismos mecanismos y se evita escribir cableado de campañas en `deploy-zone.sh` que Helm reemplazaría. Coste: Fase 2 queda bloqueada por H2a, lo que la vuelve dependiente de un hito del que antes era independiente — si H2a se retrasa, Fase 2 se retrasa con él (registrado en `09-cronograma...§4`). A favor de la decisión juega también un dato medido en §2.0: con ~2.7 GiB de RAM disponibles y swap al ~50%, **el host no sostiene el banco v1 y un clúster Kubernetes a la vez**, así que mantener la v1 viva para desarrollar Fase 2 habría bloqueado H2a de todas formas.

## Definition of Done

1. Los cuatro mecanismos de §2.1–§2.4 existen en el banco y están verificados — ✅ los cuatro
   implementados; falta la prueba de integración conjunta (T-212).
2. El descriptor de campaña valida contra su esquema y se despliega sin tocar `generic-app` — ✅.
3. **La función de servicio predice lo que el banco mide**, con el error declarado y los límites de
   validez escritos — ✅ 2026-10-25: 7,5 % de error absoluto medio en 25 nodos, ≤ 2 % en los cuellos.
4. **La línea base de error está en banda 0,5–2 % en el pico del ciclo**, con la **mezcla** de
   `causa_error` (`shed`/`deadline`/`dependencia`, y el `UC` de Envoy de **E-67**) **medida y
   registrada** como metadato del *ground truth* —no una causa única: **D-2.5**, cerrada el
   2026-11-10— y el sesgo valle/pico registrado — ⬜ T-214a–d. **Es el único punto que bloquea.**
5. Cada medición de esta fase va acompañada de su corrida de `banco-metrics` sin veredictos
   `swap-thrashing`/`oom-kill` en la ventana — ✅ como práctica; ⬜ automatizado en `ventanear.py`
   (T-205).

**Estado de la DoD a 2026-11-30: 3 de 5**, igual que el 2026-10-25. Lo que falta es el punto 4 —y
con él el 1, porque T-212 depende de T-214a— y la mitad automática del 5 (T-205). **Las decisiones de
§2.7 ya están todas cerradas**: lo que queda es ejecución, en el orden T-225 → T-214a–d → T-226. Y
cualquier ciclo de medición de T-214b/c tiene que caer **entero a un lado** de una frontera de kernel
o de reinicio (**E-66**), o mide dos bancos.

---
*Última edición: 2026-11-30 · Versión del plan: 0.46.0*
