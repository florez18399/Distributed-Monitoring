# Fase 2 — diagnóstico y diseño original (2026-08-15 … 2026-09-11)

> **Archivado el 2026-10-25.** Describe el banco **v1** y un diseño que el banco v2 no implementó
> así. Se conserva por trazabilidad del razonamiento, no como estado. Lo que de aquí sigue vigente
> está en `../03-fase2-integracion-comportamientos-dinamicos.md` §2.1-2.4, §2.5 y §2.6.
>
> **Qué cambió y por qué:**
> - **§2.1 `h_i(t)`** — nunca se implementó. D-A: la cascada es real por el mecanismo D
>   (`politica_dependencia`), no un estado de salud propagado por Redis. `T-206` y `T-207` retiradas.
> - **§2.2 `I(t)` sobre `LATENCY_BASE`/`ERROR_RATE`** — esos parámetros ya no existen (T-208,
>   2026-09-05). La forma temporal vive en el perfil de la campaña, no en el nodo.
> - **§2.3 NHPP** — el ciclo está implementado y medido (T-213, T-217, T-218); falta solo
>   formalizarlo (T-209).
> - **§2.4 descriptor `zone`/`service`/`fault`** — reescrito en el vocabulario del v2 (T-210); ninguno
>   de esos tres términos existe hoy.
> - **§2.0 hallazgos de línea base** — Trino, Spark y HDFS ya no existen en el banco; la
>   «duplicación» quedó anulada como premisa (§2.0b).

## Diagnóstico actual

> ⚠️ **Obsoleto — describe el banco v1 (2026-08-15). No usar como estado.** Hoy el servidor ejecuta trabajo real
> (motor D-2.3), no existe `SCENARIO`, la cascada es real por el mecanismo D, y el generador tiene ciclo
> semanal con `TIME_ACCELERATION = 150`. Estado vigente: `ESTADO-ACTUAL.md §1–§2`; medición del ciclo y
> de la línea base: `artefactos-fase2/revalidacion-corpus-2026-09-15.md`.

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
3. *(v1, histórico: Trino, Spark y HDFS ya no existen en el banco.)* **50 de 62 contenedores no declaran límite de memoria.** Solo 12 lo hacen (Trino ×3, brokers ×3, spark ×3, consumers ×3). Kubernetes exige `requests`/`limits` por pod: esos 50 valores deben derivarse del consumo **medido**, no inventarse — `report` sobre una corrida representativa da el pico por contenedor. Es un insumo obligatorio de Fase 3 §3.0, no un detalle de implementación.
4. **La capacidad de HDFS que reporta `dfsadmin` (293 GB) es ficticia.** Suma los 3 DataNodes, pero los 3 viven sobre el mismo disco físico de 98 GB. Con replicación 3, el techo real de captura es ~1/3 del disco libre, y la replicación no da tolerancia a fallo de disco (un solo disco, un solo punto de fallo). Relevante para dimensionar los cortes de horizonte de Fase 7 §3.4.
5. Costo medido por zona: **~1.9 GiB de RAM y ~4% de CPU del host, 17 contenedores**. Infraestructura base: ~3.5 GiB. Con la RAM disponible actual cabe **una** zona más, no dos.
6. *(v1, histórico.)* **El cuello de botella es RAM, no CPU** (host al 4% de CPU, load 0.05 por vCPU), y el peso está en la capa de datos: Trino + Spark + Kafka + HDFS suman el **77% de la RAM del banco**, mientras las 12 apps y sus 12 sidecars Envoy juntos son el 6.9%. Añadir servicios a una topología es barato; añadir zonas es caro, porque cada zona replica toda la capa de datos. Insumo de diseño para Fase 3: evaluar si las 3 arquitecturas piloto pueden **compartir** la capa de datos en vez de replicarla.
7. **Volumen real de captura** (cierra el gate de `08-fase7...§3.4`): **~274 000 filas/día**, y **~308 MiB/día lógicos en HDFS**. ~~~169 000 filas/día deduplicadas (38.4% de duplicación)~~ — **corregido 2026-08-25 (T-DUP1): no hay duplicación**, el 38,4 % era `id_transaccion` contado como clave primaria. Los horizontes de entrenamiento se definen sobre las **~274 000 filas/día**, sin deduplicar. La cifra de disco de 925 MiB/día suponía replicación 3; el banco v2 usa `dfs.replication=1`.

#### 2.0.1 Estado de la GPU

`08-fase7...` asume una RTX 3060 de 12 GB (respuesta del usuario a la pregunta abierta #3, `historico/README-plan-v0.11-diagnostico-y-rondas-de-decision.md §6`). **Esa GPU aún no está conectada a este host**: `nvidia-smi` no existe. *(Actualización 2026-09-15: la RTX 3060 **ya está conectada**; `nvidia-smi` falla por desajuste entre el módulo 595.84 y las librerías 595.91 — se corrige reiniciando el host. Ver `ESTADO-ACTUAL.md §5`.)* El bloque de medición de GPU ya está implementado en `banco-metrics` y empieza a reportar solo, sin cambios de código, en cuanto el driver esté presente. Hasta entonces, ninguna estimación de tiempo de entrenamiento de Fase 7 puede validarse empíricamente — queda registrado como supuesto, no como hecho verificado.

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

