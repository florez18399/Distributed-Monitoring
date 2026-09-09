# Fase 2 — Integración de Comportamientos Dinámicos al Banco Experimental

**Versión del plan:** 0.15.0 · **Última edición:** 2026-09-09
**Corresponde a:** `PlanTrabajo.txt` punto 2

> ## ⚠️ Estado: FASE 2 NO COMPLETADA — parcialmente ejecutada, en pausa
>
> | Sección | Estado |
> |---|---|
> | §2.0 Instrumentación de recursos del host | ✅ **Completado** (2026-08-21) — `tools/banco-metrics/`, `artefactos-fase2/linea-base-recursos.md`. 3 ítems de checklist cerrados, 3 abiertos. |
> | §2.1 Propagación en cascada | ⬜ **No iniciado** |
> | §2.2 Degradación gradual `I(t)` | ⬜ **No iniciado** |
> | §2.3 Carga horaria NHPP λ(t) | ⬜ **No iniciado** |
> | §2.4 Escenarios mixtos | ⬜ **No iniciado** |
>
> **Los 7 ítems de checklist de §2.1-§2.4 quedan pospuestos hasta que H2a (migración a Kubernetes, Fase 3 §3.0) esté completo** — decisión del usuario, 2026-08-21, registrada como **D-2.2** más abajo. La Definition of Done de esta fase **no está cumplida** y no debe darse por cumplida hasta que los 4 mecanismos existan y estén validados sobre el banco v2.

## Objetivo

Diseñar (no solo enumerar) los cuatro mecanismos que convierten el generador de comportamiento de un modelo Bernoulli estático a un modelo con **memoria temporal, relación causal y variabilidad de carga**: propagación en cascada, degradación gradual con perfil temporal, carga horaria variable (Poisson λ(t)), y escenarios mixtos simultáneos.

> **Nota de alcance:** esta fase define el **diseño conceptual y la interfaz** de estos cuatro mecanismos. Su implementación concreta a nivel de recurso (CPU/memoria/I-O/red) se especifica en la Fase 4, que comparte con esta fase un mismo componente de ingeniería (ver `README.md §4`, nota de fusión Fase 2/Fase 4). Aquí se resuelve el **cuándo y con quién**; en Fase 4 se resuelve el **cómo, a qué nivel de recurso**.

## Diagnóstico actual

- El **lado servidor** (`generic-app/index.js`) no tiene estado ni reloj: cada request evalúa `Math.random()` de forma independiente contra un `SCENARIO` fijo leído una vez al arranque del contenedor.
- El **lado cliente** (`traffic_generator.py`) ya tiene ambas piezas que esta fase necesita, pero desconectadas del servidor:
  - `TemporalEngine._base_multiplier(hour)` ya implementa una curva diaria (noche 10% → mañana rampa → pico 100% → tarde declinando → noche). Es un multiplicador de *tasa de generación de tráfico*, no de *probabilidad de fallo*.
  - `AnomalyEngine._cascade_failure()` ya "inunda un app para provocar fallas en cadena", pero lo hace por fuerza bruta de concurrencia (saturar con requests reales), no por propagación causal explícita del estado de un servicio al de otro.
- `callDownstream()` en `generic-app` no lee ningún estado de salud del servicio destino antes de llamarlo — la propagación en cascada real (A se degrada porque B está degradado) **no existe hoy en ninguna forma**, ni siquiera aproximada.

## Marco conceptual aplicable

- Cascada: `[Sigelman-2010-Dapper]`, `[Janssens-2026-TNSM]` — modelar la propagación sobre el grafo de dependencias explícito que ya define `downstream_calls` en el manifiesto.
- Degradación gradual: `[Gunawi-2018]` (evidencia empírica de fail-slow con rampas, no saltos), `[Blazquez-2021]` (vocabulario de forma de la anomalía: rampa vs. escalón vs. pico).
- Carga horaria / Poisson λ(t): `[NHPP-Reliability]`, `[Arlitt-1997]`, `[Kingman-1961]`.
- Escenarios mixtos: `[Basiri-2016-ChaosEngineering]` (campañas de fallo controladas y compuestas, no ruido no dirigido).

## Diseño propuesto (punto de partida para el ejecutor — no es implementación final)

### 2.0 Instrumentación de recursos del host *(nuevo v0.5.0 — ejecutado)*

**Por qué esta sección va primero.** Los cuatro mecanismos de esta fase (§2.1-§2.4) tienen algo en común: todos aumentan la carga sobre el mismo host. La cascada multiplica las llamadas fallidas, λ(t) sube la tasa de llegada en el pico horario, y los escenarios mixtos por definición ocurren de forma simultánea. Si el host está saturado, aparecen latencias altas y errores **sin que ningún escenario los haya inyectado**, y nada en la traza los distingue de los simulados. Es una amenaza directa a la validez interna del ground truth que produce esta fase — y, aguas abajo, del dataset de Fase 5 y de las conclusiones de Fase 7.

La instrumentación no es opcional ni "cuando haya tiempo": es el control experimental que permite afirmar que una anomalía observada es del escenario y no del banco.

**Herramienta construida:** `tools/banco-metrics/` (Python 3, solo stdlib — el host no tiene `psutil` ni `nvidia-smi`). Cuatro subcomandos: `snapshot` (foto instantánea, con `--deep` sondea HDFS/Kafka/Redis), `watch` (muestreo a JSONL durante un experimento), `report` (agrega una corrida a Markdown), `budget` (costo en recursos por zona y margen restante). Documentación en `tools/banco-metrics/README.md`; skill de invocación en `.claude/skills/banco-metrics/SKILL.md`.

Lo que se mide y por qué esas fuentes y no `docker stats` a secas:

| Fuente | Aporta lo que `docker stats`/`free` no dan |
|---|---|
| `/proc/stat` (delta de jiffies) | CPU real; `loadavg` no separa CPU de espera de E/S |
| `/proc/meminfo` → `MemAvailable` | RAM realmente reclamable; `free` cuenta el page cache como usado |
| `/proc/vmstat` → `pswpin`/`pswpout` (delta) | Distingue **swap ocupado** (histórico, inocuo) de **swap activo** (paginado en curso → toda latencia de esa ventana está contaminada) |
| `/proc/pressure/*` (PSI) | Detecta contención *antes* de que CPU%/RAM% se vean mal; `full` = host entero detenido |
| `docker inspect` → `HostConfig.Memory` | Presión de cada contenedor contra **su propio** límite. `docker stats` reporta el % contra la RAM del host, lo que oculta que un contenedor con límite de 768 MiB al 99% de su límite parezca un 5% inofensivo |
| `docker inspect` → `RestartCount`, `OOMKilled` | Correlación causal entre un hueco en las trazas y un evento del host |
| `hdfs dfsadmin -report` + delta temporal | Tasa de crecimiento real → días de captura viables (insumo de Fase 7 §3.4) |
| `nvidia-smi` | Implementado pero **inactivo**: la GPU aún no está conectada a este host (ver §2.0.1) |

**Hallazgos de la línea base** (banco v1, 3 zonas, 62 contenedores, tráfico nominal `MODES=personas,temporal`) — detalle en `artefactos-fase2/linea-base-recursos.md`:

1. **Los 3 `spark-processor` corren al ~99.9% de su límite de 768 MiB de forma sostenida.** Es el hallazgo más accionable: son los siguientes candidatos a OOM kill, y si uno muere se corta la ingesta completa de su zona. Conecta directamente con el hallazgo crítico de Fase 1 (`reporte-garantias-banco-v1.md §2.1`): el reinicio del stream que causa la duplicación de filas se dispara ante fallos transitorios de commit, y la presión de memoria es una causa plausible de esos fallos. **La duplicación puede no ser un bug de lógica sino un síntoma de infraestructura**, hipótesis verificable ahora que existe la instrumentación.
2. **El host usa swap de forma permanente (~47-50% de 4 GiB) y ya pagina en reposo.** En 9 de 19 muestras hubo `pswpin > 0` (~12-95 páginas/s, sin `pswpout`) con solo tráfico nominal: no es thrashing, pero el host ya genera fallos de página mayores durante la operación normal, antes de que esta fase añada un solo mecanismo. Este dato calibró el umbral de la herramienta — a esta magnitud es `[WARN]`, y solo por encima de 500 páginas/s se eleva a `[CRIT] swap-thrashing` (ventana no utilizable); sin esa distinción todo experimento quedaría marcado como contaminado y el veredicto no discriminaría nada.
3. **50 de 62 contenedores no declaran límite de memoria.** Solo 12 lo hacen (Trino ×3, brokers ×3, spark ×3, consumers ×3). Kubernetes exige `requests`/`limits` por pod: esos 50 valores deben derivarse del consumo **medido**, no inventarse — `report` sobre una corrida representativa da el pico por contenedor. Es un insumo obligatorio de Fase 3 §3.0, no un detalle de implementación.
4. **La capacidad de HDFS que reporta `dfsadmin` (293 GB) es ficticia.** Suma los 3 DataNodes, pero los 3 viven sobre el mismo disco físico de 98 GB. Con replicación 3, el techo real de captura es ~1/3 del disco libre, y la replicación no da tolerancia a fallo de disco (un solo disco, un solo punto de fallo). Relevante para dimensionar los cortes de horizonte de Fase 7 §3.4.
5. Costo medido por zona: **~1.9 GiB de RAM y ~4% de CPU del host, 17 contenedores**. Infraestructura base: ~3.5 GiB. Con la RAM disponible actual cabe **una** zona más, no dos.
6. **El cuello de botella es RAM, no CPU** (host al 4% de CPU, load 0.05 por vCPU), y el peso está en la capa de datos: Trino + Spark + Kafka + HDFS suman el **77% de la RAM del banco**, mientras las 12 apps y sus 12 sidecars Envoy juntos son el 6.9%. Añadir servicios a una topología es barato; añadir zonas es caro, porque cada zona replica toda la capa de datos. Insumo de diseño para Fase 3: evaluar si las 3 arquitecturas piloto pueden **compartir** la capa de datos en vez de replicarla.
7. **Volumen real de captura** (cierra el gate de `08-fase7...§3.4`): **~274 000 filas/día**, y **~308 MiB/día lógicos en HDFS**. ~~~169 000 filas/día deduplicadas (38.4% de duplicación)~~ — **corregido 2026-08-25 (T-DUP1): no hay duplicación**, el 38,4 % era `id_transaccion` contado como clave primaria. Los horizontes de entrenamiento se definen sobre las **~274 000 filas/día**, sin deduplicar. La cifra de disco de 925 MiB/día suponía replicación 3; el banco v2 usa `dfs.replication=1`.

#### 2.0.1 Estado de la GPU

`08-fase7...` asume una RTX 3060 de 12 GB (respuesta del usuario a la pregunta abierta #3, `README.md §6`). **Esa GPU aún no está conectada a este host**: `nvidia-smi` no existe. El bloque de medición de GPU ya está implementado en `banco-metrics` y empieza a reportar solo, sin cambios de código, en cuanto el driver esté presente. Hasta entonces, ninguna estimación de tiempo de entrenamiento de Fase 7 puede validarse empíricamente — queda registrado como supuesto, no como hecho verificado.

### 2.1 Propagación en cascada

Formalizar un **estado de salud por servicio** `h_i(t) ∈ [0,1]` (1 = sano) que:
1. Decae cuando el propio servicio está bajo una condición de fallo activa (Fase 4 decide la causa física).
2. Se propaga a los llamadores: si `orders-api` llama a `payments-api` con `h_payments(t) < umbral`, la probabilidad de error/latencia de `orders-api` en esa llamada específica aumenta como función de `h_payments(t)` — **no** como un nuevo Bernoulli independiente, sino como una composición de la latencia/error propio con el observado en la respuesta downstream real (el dato ya existe: `callDownstream()` mide `duration_ms` y `status` de cada llamada, solo no se usa para nada).
3. El "radio de explosión" (*blast radius*) se acota por el grafo `downstream_calls` del manifiesto — esto es directamente lo que `[Janssens-2026-TNSM]` llama grafo de conocimiento dinámico, aquí simplificado a un grafo estático de configuración con pesos de salud dinámicos.

Implicación de diseño: el manifiesto de zona necesita un campo de estado compartido accesible por todos los servicios de la zona (candidato natural: `Redis local` de zona, que ya existe en la infraestructura — evita introducir un nuevo componente).

**Nota tras la migración a Kubernetes (Fase 3 §3.0, decidida 2026-08-21):** `Redis` sigue siendo el store correcto para `h_i(t)` incluso bajo Kubernetes — un `ConfigMap`/CR no es apto para estado que cambia por request. Redis se redespliega como `StatefulSet`/`Service` de zona, sin cambiar el diseño de esta sección.

### 2.2 Degradación gradual con perfil temporal

Sustituir el flag binario `DEGRADED` por una **función de intensidad `I(t)`** con al menos tres formas parametrizables (citando la taxonomía de forma de `[Blazquez-2021]`):
- Rampa lineal: `I(t) = clamp((t - t0) / duracion_rampa, 0, 1)`.
- Escalón con meseta y recuperación (actual `DEGRADED` es el caso degenerado `duracion_rampa = 0`).
- Oscilante con autocorrelación (para el caso *fail-slow oscillating* de `[Gunawi-2018]` — ver Fase 4, se comparte el mecanismo).

`I(t)` multiplica los parámetros existentes (`LATENCY_BASE`, `ERROR_RATE`) en vez de sustituirlos por una constante — esto es el cambio mínimo de interfaz sobre el código actual.

### 2.3 Carga horaria variable / Poisson λ(t)

No se construye desde cero: se **formaliza y reutiliza** `TemporalEngine`. Cambio de diseño clave: hoy `_base_multiplier(hour)` modula cuántas *personas* están activas (aproximación discreta de tasa de llegada); se propone reemplazar/complementar el muestreo por un proceso de Poisson no homogéneo explícito (`[NHPP-Reliability]`) con `λ(t)` derivado de la misma curva por tramos ya documentada en `README.md` del proyecto, de forma que el intervalo entre requests sea `Exponential(1/λ(t))` en vez de un `REQUEST_INTERVAL` fijo modulado. Esto no es un cambio de comportamiento observable grande, pero sí formaliza el proceso estocástico subyacente de forma que sea citable y calibrable con datos reales (`[Arlitt-1997]`).

### 2.4 Escenarios mixtos simultáneos

Diseñar un **descriptor de campaña de fallos** (JSON, análogo a `ANOMALY_PROFILES` que ya existe en `mock-client` pero a nivel de servidor) que permita declarar, por zona y por ventana temporal, una combinación de: qué servicios están bajo qué tipo de fallo (Fase 4), con qué intensidad `I(t)` (§2.2), y si están en modo cascada (§2.1) o aislados. Esto es la generalización del `SCENARIO` estático actual del manifiesto a una **línea de tiempo de escenarios**, en vez de un único valor por la vida del contenedor.

Ejemplo de forma propuesta (a validar/ajustar en implementación):

```json
{
  "zone": "zone1",
  "campaign": [
    { "service": "payments-api", "fault": "fail_slow_gradual", "start_s": 0,   "ramp_s": 120, "hold_s": 300, "intensity": 0.8 },
    { "service": "auth-api",     "fault": "noisy_neighbor",     "start_s": 60,  "hold_s": 600, "intensity": 0.5, "shared_resource": "cpu" }
  ]
}
```

## Checklist

> Actividades con identificador estable y checkpoint de aceptación. El punto en curso está en `ESTADO-ACTUAL.md`.

### 2.0 Instrumentación de recursos *(prerrequisito de toda medición de esta fase)*

| id | actividad | estado | checkpoint de aceptación |
|---|---|---|---|
| T-201 | Herramienta de medición de CPU/memoria/almacenamiento correlacionada con el estado del banco | ✅ 2026-08-21 | `tools/banco-metrics/` sin dependencias externas |
| T-202 | Línea base del banco v1 (3 zonas, tráfico nominal) | ✅ 2026-08-21 | `artefactos-fase2/linea-base-recursos.md` |
| T-203 | Bloque de GPU implementado y listo para cuando el hardware se conecte | ✅ 2026-08-21 | Reporta ausencia hoy (§2.0.1) |
| T-204 | Medir el consumo pico por contenedor bajo **carga de campaña**, no nominal | ⬜ | Requiere que §2.4 exista. Alimenta T-014 de Fase 3 |
| T-205 | Adoptar la regla de validez de ventanas de experimento | ⬜ | Ventanas con veredicto `swap-thrashing`, `oom-kill` o `contenedor-caido` se descartan o repiten; `swap-activo` y `contenedor-mem` se registran como condición |

### 2.0b Duplicación de filas — investigación y corrección *(bloque explícito v0.8.0)*

> ## ⚠️ RESUELTO 2026-08-25 — **no había duplicación**
>
> **T-DUP1 concluye que el 38,4 % era un artefacto de medición.** Se contó
> `id_transaccion` como clave primaria de la tabla, cuando es el identificador de una
> **traza**, que por diseño produce **una fila por cada servicio que la transacción
> atraviesa**. Sobre la clave real por salto — (`id_transaccion`, `id_recurso`) — hay
> **0 duplicados en 225 830 filas**.
>
> Informe completo: **[`artefactos-fase2/duplicacion-analisis.md`](artefactos-fase2/duplicacion-analisis.md)**.
>
> **Consecuencia que hay que propagar:** el volumen de captura es de **~274 000
> filas/día**, y **no** debe deduplicarse. Los horizontes de entrenamiento de Fase 7
> §3.4 calculados sobre "~169 000 deduplicadas" quedan **subestimados en ~38 %**.
>
> El bloque se conserva abajo tal como se planteó, con el estado real de cada tarea,
> porque el razonamiento que llevó a la hipótesis equivocada es parte del registro.

**Contexto (redacción original, 2026-08-21).** Fase 1 §2.1 halló **38,4 % de filas duplicadas** en la captura (~274 000 filas/día brutas → ~169 000 deduplicadas). Por decisión del usuario la corrección se **aplaza hasta después de la migración a Kubernetes**, para no arreglar dos veces el mismo pipeline — pero **no se olvida**: queda aquí como bloque con tareas y checkpoints propios.

**Por qué importa más de lo que parece.** No es solo desperdicio de disco: toda definición de horizonte de entrenamiento de Fase 7 §3.4 debe hacerse sobre el volumen **deduplicado**, y un duplicado no detectado sesga cualquier estadístico de ventana que Fase 5 calcule (conteos, tasas, percentiles). Es un defecto que contamina la variable dependiente del experimento.

**Hipótesis principal (Fase 2 §2.0 hallazgo 1):** los reinicios del stream de `spark-processor` por presión de memoria provocan reprocesamiento desde el último checkpoint sin *commit* efectivo, reescribiendo el lote. Los 3 `spark-processor` corrieron la línea base al **99,9 % de su límite de 768 Mi**, lo que hace la hipótesis plausible pero no probada.

| id | actividad | estado | checkpoint de aceptación |
|---|---|---|---|
| T-DUP1 | Caracterizar la duplicación | ✅ **2026-08-25** | **No hay duplicación.** 0 duplicados sobre (`id_transaccion`,`id_recurso`) en 225 830 filas; máximo 4 saltos = los 4 servicios de la malla; tasa estable 36,2–39,5 % en 25 h y en dos regímenes de carga que difieren ×6 ⇒ estructural, no episódica. Ver `artefactos-fase2/duplicacion-analisis.md` |
| T-DUP2 | Correlacionar las ventanas de duplicación con los reinicios de `spark-processor` | ⛔ **premisa anulada (2026-08-25)** | Sin objeto: con 0 duplicados no existe serie que correlacionar. Se cierra como *anulada*, **no** como *hecha* |
| T-DUP3 | Verificar la hipótesis de memoria subiendo el límite de Spark | 🔄 **absorbida por T-S1** | La mitad "duplicación" decae; el barrido de `limits` de Spark sobrevive por mérito propio en Fase 3 §8.1 |
| T-DUP4 | Fijar el límite corregido y verificar duplicación ≈ 0 | ⛔ **premisa anulada** | Ya es 0 sin intervención |
| T-DUP5 | Investigar la semántica de entrega del pipeline | ⛔ **premisa anulada** | No hay reescritura que explicar. El pipeline no muestra pérdida de idempotencia en 225 830 filas |
| T-DUP6 | Documentar el resultado como cierre del hallazgo de Fase 1 §2.1 | ✅ **2026-08-25** | `artefactos-fase2/duplicacion-analisis.md`. El hallazgo se cierra **corrigiendo su interpretación**, no aplicando un arreglo |

**Nueva tarea que sí deja abierta este análisis — T-DUP7:** la relación **filas/transacción (1,61 de media)** no es un defecto, pero **sí es una variable del experimento**: depende del número de servicios y de la topología de la malla. *Saltos por transacción* debe incorporarse al vector de complejidad de **Fase 3 §3.4** como observable derivado de la topología. Y **Fase 5 debe fijar explícitamente su unidad de análisis** — transacción o salto — porque difieren en ese mismo factor 1,61.

### 2.1-2.4 Mecanismos de comportamiento *(pospuestos hasta H2a — ninguno iniciado, ver D-2.2)*

| id | actividad | estado | checkpoint de aceptación |
|---|---|---|---|
| T-206 | Definir el modelo de estado de salud `h_i(t)` y dónde se persiste (Redis local de zona vs. memoria del proceso) | ⬜ | Decisión documentada con su costo en el presupuesto |
| T-207 | Definir la función de propagación de `h_i(t)` a la probabilidad de error/latencia del llamador | ⬜ | Validada con un experimento controlado de 2 servicios antes de generalizar a la cadena de 4 |
| ~~T-208~~ | **Sustituir `behaviorMiddleware` por un perfil de trabajo por recurso** | ✅ **2026-09-05** (ESTADO-ACTUAL §20) | Precisión del usuario (ESTADO-ACTUAL §18.2): un componente **no** se define con estado uniforme. `setTimeout` + `Math.random() < ERROR_RATE` deja de ser el mecanismo; la latencia y el error deben **emerger de trabajo real** de CPU/memoria/I-O/red parametrizado por nodo. `I(t)` modula ese perfil, no un escenario | El nodo no declara `scenario`; declara cuánto recurso consume una petición, y la latencia observada es consecuencia, no configuración |
| T-209 | Formalizar `TemporalEngine` como NHPP explícito | ⬜ | Documentada la equivalencia/diferencia con la implementación actual |
| T-210 | Diseñar el esquema JSON de "campaña de fallos" y su validador | ⬜ | JSON Schema + casos de prueba |
| T-211 | Extender el intérprete para aceptar una campaña **y retirar `scenario` del manifiesto** | 🟡 **la mitad hecha 2026-09-05**: `scenario` retirado del manifiesto, del chart y del traductor. Falta la campaña (depende de T-210) | Ya no es «campaña *además del* `scenario` estático»: el `scenario` estático **desaparece** (§18.2). El manifiesto pasa de `"scenario": "DEGRADED"` a un bloque de perfil de recurso por nodo. Afecta a `arq-a.json`, `arq-b.json`, al chart y a T-017 | El chart despliega sin `scenario` y `arq-a`/`arq-b` siguen levantando |
| T-214 | **Calibrar el punto de operación del motor** | 🟡 **primera pasada 2026-09-05**: codo medido en `pricing-api` (concurrencia ~4), `MAX_EN_VUELO` recalibrado en los 8 nodos, régimen invertido. **Falta**: barrer los otros 7 nodos (el factor 0,43 es una medida extrapolada) y alcanzar la banda 0,5–2 %, que **exige T-038** | Barrer la tasa, localizar el codo (donde el p95 sube de forma superlineal) y fijar `MAX_EN_VUELO` justo por encima, de modo que la tasa de error de línea base **en el pico del ciclo** caiga en la banda **0,5–2 %**. Una línea base de error exactamente 0 rompe el experimento (§19.3). En la misma corrida se mide el **sesgo de la latencia en el valle y en el pico**: si en el valle sale ~0 es un hallazgo que se reporta, no un defecto que se tapa | Banda alcanzada y registrada, con el codo medido y el sesgo de las dos fases |
| T-213 | **Ciclo semanal en `TemporalEngine` y base de tiempo de las ventanas** | ⬜ *(nueva 2026-09-05, §18.3)* | `DAILY_CURVE` es `% 24`: no hay estacionalidad semanal. Además hay que fijar la **razón ventana/periodo**, porque con `TIME_ACCELERATION=300` un día simulado dura 2 h de reloj | Existe modulación semanal (laborable vs. fin de semana) y está documentado en qué base de tiempo se definen las ventanas de Fase 5 |
| T-212 | Prueba de integración: cascada + degradación gradual + carga Poisson simultáneas | ⬜ | Trino muestra trazas que reflejan la composición esperada |

## Entregables

0. ✅ `tools/banco-metrics/` — instrumentación de recursos del host + skill de invocación, y `artefactos-fase2/linea-base-recursos.md` como línea base de referencia *(entregado 2026-08-21)*.
1. Especificación del modelo de salud `h_i(t)` y su mecanismo de propagación (documento + diagrama de secuencia).
2. JSON Schema del "descriptor de campaña de fallos".
3. `TemporalEngine` documentado como NHPP con parámetros calibrables.
4. Reporte de la prueba de integración de escenarios mixtos, acompañado de su corrida de `banco-metrics watch` como evidencia de que el host no lo contaminó.

## Herramientas

- `tools/banco-metrics/` (propia, §2.0) — medición de recursos del host y correlación con el estado del banco. Obligatoria alrededor de toda medición de esta fase.
- Redis (ya desplegado, local por zona) como store de estado de salud — evita nuevo componente de infraestructura.
- `numpy`/`scipy.stats` en el traffic generator (ya es Python) para el muestreo NHPP.
- JSON Schema (`ajv` en Node si se valida en `generic-app`, o `jsonschema` en Python si se valida en el orquestador de despliegue).

## Riesgos y bloqueos potenciales

| Riesgo | Impacto | Mitigación |
|---|---|---|
| Acoplar el estado de salud vía Redis introduce latencia/dependencia nueva en el *hot path* de cada request | Puede distorsionar las propias métricas de latencia que se están intentando simular con rigor | Leer el estado de salud de forma asíncrona/cacheada (TTL corto) en vez de en cada request; medir el overhead antes de aceptar el diseño |
| La propagación en cascada puede volverse inestable (retroalimentación positiva runaway) si no se acota | Escenarios mixtos se vuelven "todo cae" y pierden valor como ground truth diferenciado | Acotar `h_i(t)` con un piso mínimo y una función de propagación saturante (sigmoide), no lineal sin límite |
| El manifiesto de campaña mixta puede crecer en complejidad más rápido que la capacidad de validarlo | Configuraciones inválidas silenciosas | JSON Schema estricto + modo `--dry-run` en el script de despliegue que imprime la línea de tiempo resuelta antes de desplegar |
| **(v0.5.0)** El host satura y produce latencias/errores que se confunden con los del escenario simulado | Amenaza directa a la validez del ground truth: contamina el dataset de Fase 5 y las conclusiones de Fase 7, sin dejar rastro en las trazas | `banco-metrics watch` alrededor de cada experimento; descartar toda ventana con veredicto `swap-thrashing` u `oom-kill`. La línea base ya muestra swap permanente al ~50%, paginado en reposo en 9 de 19 muestras, y los 3 `spark-processor` al 99.9% de su límite — el margen es nulo, no teórico |
| **(v0.5.0)** Los mecanismos de §2.1-§2.4 aumentan simultáneamente el consumo del host, que hoy no tiene margen | Los escenarios mixtos (§2.4) podrían ser irrealizables sobre 3 zonas en este host | Medir el costo incremental de cada mecanismo por separado antes de componerlos; si no cabe, reducir a 2 zonas para los experimentos de esta fase (el costo medido por zona es ~1.9 GiB) y documentarlo como restricción del instrumento |

## Dependencias

- Depende de Fase 1 (contrato de interfaz actual documentado).
- Comparte implementación con Fase 4 (ver nota de fusión en `README.md §4`); debe coordinarse en paralelo, no en secuencia estricta.
- Es prerrequisito de Fase 5 (las series temporales deben capturar ventanas con comportamiento mixto para ser útiles) y de Fase 7 (las hipótesis de cada modelo se prueban contra estos escenarios).

## Decisiones

### D-2.1 — Instrumentación propia de recursos del host en vez de exportadores estándar
- **Fecha:** 2026-08-21
- **Contexto:** esta fase necesita distinguir una anomalía inyectada de una causada por saturación del host. El stack de observabilidad del banco (Grafana + Trino + Redis) mide el *tráfico*, no el *host*. La ruta convencional sería `node-exporter` + `cAdvisor` + Prometheus.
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

- Los 4 mecanismos (cascada, gradual, Poisson λ(t), mixto) están especificados con interfaz concreta y validados con al menos una prueba de integración cada uno.
- El descriptor de campaña de fallos es válido contra su JSON Schema y desplegable sin modificar manualmente `generic-app`.
- **(v0.5.0)** Cada prueba de integración de los 4 mecanismos va acompañada de su corrida de `banco-metrics` sin veredictos `swap-thrashing`/`oom-kill` en la ventana medida — sin eso, la prueba no es concluyente.

**Estado de la DoD a 2026-08-21: NO cumplida.** Ninguno de los 4 mecanismos existe. Lo único entregado de esta fase es §2.0 (instrumentación), que no forma parte de esta Definition of Done.

---
*Última edición: 2026-09-09 · Versión del plan: 0.15.0*
