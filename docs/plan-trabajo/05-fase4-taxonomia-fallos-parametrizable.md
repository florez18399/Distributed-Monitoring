# Fase 4 — Complejización de Escenarios: Taxonomía de Fallos Parametrizable por Recurso

**Versión del plan:** 0.34.0 · **Última edición:** 2026-10-25
**Corresponde a:** `PlanTrabajo.txt` punto 4

## 0. Nota de alcance y relación con Fase 2

Esta fase y la Fase 2 (`03-fase2-integracion-comportamientos-dinamicos.md`) son dos vistas del mismo componente de ingeniería ("el motor de comportamiento de servicio"): Fase 2 resuelve la dinámica temporal/relacional (cuándo, con qué intensidad, con quién se propaga), Fase 4 resuelve **qué mecanismo físico produce el síntoma** (a qué nivel de CPU/memoria/I-O/red) para cada uno de los ~20 tipos de fallo listados en `PlanTrabajo.txt`. Se recomienda ejecutar ambas en paralelo con sincronización frecuente, no en secuencia estricta.

**Requisito explícito del usuario, no negociable en el diseño:** *"las fallas no sean simuladas a nivel de un único componente, sino que se generen a partir de comportamientos parametrizables de CPU, memoria, I/O y red"*. Esto descarta como solución final el patrón actual (`setTimeout` + `Math.random()` dentro de `generic-app`) como mecanismo permanente — puede seguir existiendo como *fallback* barato para desarrollo, pero el mecanismo de referencia para generar ground truth debe tocar recursos reales.

## Diagnóstico actual (confirmado en código)

> ⚠️ **Obsoleto — describe el banco v1 (2026-08-15). Las cuatro afirmaciones son falsas hoy** (E-13): hay
> contención real de CPU con `limits.cpu`, *shedding*, timeouts, propagación y degradación con 200. Lo que
> sigue siendo cierto: **no hay ninguna campaña inyectada** (0 objetos de Chaos Mesh) y `callDownstream()` no
> reintenta. Mecanismos vigentes: `ESTADO-ACTUAL.md §1` y `BITÁCORA §19.5`.

De `zona-deploy/server-mesh/apps/generic-app/index.js`:
- Todo fallo hoy es **sintético a nivel de aplicación**: un `setTimeout` que retrasa la respuesta y un `Math.random()` que decide `res.status(500)`.
- **No existe** apagado real de proceso (fail-stop), no respuesta (omission), corrupción de contenido con status 200 veraz (Byzantine), ni contención real de CPU/memoria/I-O/red.
- Envoy (v1.35.3) corre como sidecar en cada pod pero **su filtro nativo `envoy.filters.http.fault` no está en uso** — es la pieza de infraestructura ya desplegada más cercana a un mecanismo de inyección de fallos a nivel de red/protocolo sin tocar el código de la app.
- Los contenedores no tienen límites de `cpus`/`mem_limit` declarados en los `docker-compose.yml` revisados — no hay un mecanismo de cgroups explotado hoy para contención de recursos.

## Marco conceptual aplicable

Todas las claves de la sección A de `01-marco-conceptual-y-citas.md` (`Avizienis-2004`, `Cristian-1991`, `Lamport-1982`, `Gunawi-2018`, `Do-2013`, `Huang-2017`, `Lou-2020`, `Dean-Barroso-2013`, `Liu-2024-Erms`, `RDT-Intel`, `CausalNoisyNeighbor-2026`, `Azure-RetryStorm`, `AWS-Jitter`, `Aonnis-2026`, `Sigelman-2010-Dapper`, `Janssens-2026-TNSM`, `Liu-2021-ResourceContention`, `Chandola-2009`, `Blazquez-2021`, `Lu-2019-ConceptDrift`, `Aminikhanghahi-2017`, `Wang-2025-Shapelet`, `TSAD-Foundations-2025`, `ARMO-2026`) — cada una ya está atada a su tipo de fallo específico en la tabla §3.

## 1. Arquitectura de mecanismos de inyección (capas)

Se proponen tres capas de mecanismo, no mutuamente excluyentes — la tabla §3 asigna cada tipo de fallo a la capa más adecuada:

| Capa | Dónde vive | Qué puede simular | Costo de implementación |
|---|---|---|---|
| **L1 — Red/protocolo (Envoy)** | Filtro `envoy.filters.http.fault` (delay, abort, rate-limit) en el sidecar ya desplegado; `tc/netem` a nivel de interfaz de red del contenedor para jitter/pérdida de paquetes/ancho de banda | Timing fault, omission (drop de conexión), heavy-tail (delay con distribución configurable), parte de partial failure por endpoint (Envoy enruta por `path`) | Bajo — reusa infraestructura existente, es configuración declarativa, no código nuevo de aplicación |
| **L2 — Recurso del contenedor (cgroups/Linux)** | Límites y saturación real de `cpus`, `mem_limit`, `blkio` vía Docker/cgroups v2; procesos auxiliares tipo `stress-ng` lanzados condicionalmente dentro del contenedor de la app | Resource contention (knee curve), noisy neighbor, fail-slow gradual real (no simulado con `setTimeout`), CPU/memoria realmente saturados | Medio — requiere decidir si se introduce una herramienta de terceros (pregunta abierta #1 de `README.md`) |
| **L3 — Estado de aplicación (`generic-app` o su sucesor)** | Lógica explícita en el código de la app: contenido de respuesta, códigos de estado, lectura de `X-CONSUMER-ID`/endpoint, colas internas, contadores | Byzantine/corrupción de contenido, gray failure (estado interno ≠ observable externo), configuration drift, contextual/concept drift/changepoint/shapelet (todos requieren lógica con memoria, no son inyectables solo a nivel de red o cgroups) | Medio-alto — es el único código propio que hay que mantener, pero es el que ya existe y se conoce |

### D-4.1 — Herramienta de inyección para L1/L2
- Fecha: 2026-08-21
- Contexto: L1/L2 pueden implementarse con herramientas de terceros o con control propio (`docker update`/`stress-ng` invocado a mano); la respuesta a la pregunta abierta #1 (`historico/README-plan-v0.11-diagnostico-y-rondas-de-decision.md §6`) fue: *"El enfoque híbrido está bien"*.
- Decisión: usar **Chaos Mesh** (`[Chaos-Mesh-CNCF]`) como mecanismo de terceros para L1 (`NetworkChaos`: delay/loss/partition/corrupt) y L2 (`StressChaos`: CPU/memoria, `IOChaos`: I-O), aprovechando que la Fase 3 ya migra el banco a Kubernetes (§3.0 de `04-fase3...`), donde Chaos Mesh es nativo (CRDs, sin privilegios manuales de contenedor). L3 se mantiene como código propio (no hay alternativa de terceros razonable para lógica de estado de aplicación).
- Alternativas consideradas: (a) todo custom (`tc/netem`+`stress-ng` invocados manualmente) — descartada, requiere gestionar privilegios de contenedor (`NET_ADMIN`/`SYS_ADMIN`) a mano en cada nodo; (b) Pumba — descartada, no tiene integración nativa con Kubernetes ni CRDs declarativos, es un binario orientado a Docker standalone.
- Consecuencias: el filtro nativo `envoy.filters.http.fault` pasa a ser complementario/opcional (Chaos Mesh cubre su función a nivel de red vía `NetworkChaos` con más control de distribución de delay); la dependencia de Fase 4 sobre Fase 3 §3.0 se vuelve más estricta (Chaos Mesh requiere el clúster Kubernetes operativo antes de poder implementar ningún fallo L1/L2).

## 2. Matriz de priorización propuesta

`PlanTrabajo.txt` explícitamente autoriza recortar la lista ("algunas pueden sobrar"). Se propone priorizar por **(a) qué tan fundamental es para diferenciar los 4 modelos objetivo** y **(b) qué tan barato es de implementar con la infraestructura ya desplegada (capa L1 > L2 > L3 en costo)**:

- **Prioridad 1 (implementar primero, cubre los 4 modelos):** fail-slow gradual, fail-slow oscilante, heavy-tail, resource contention (knee curve), cascading propagation, timing fault. Justificación: son los que más directamente ponen a prueba las hipótesis de OmniAnomaly (memoria temporal) y GDN (propagación topológica) — ver Fase 7.
- **Prioridad 2:** omission, Byzantine/corrupción, gray failure, partial failure por endpoint, noisy neighbor, retry storm.
- **Prioridad 3 (mayor costo de ingeniería o menor diferenciación entre modelos, implementar si el tiempo alcanza):** limplock, post-recovery overload, anti-correlated contention, contextual anomaly, concept drift, changepoint, shapelet, frequency/phase shift, configuration drift, fail-stop.

**Confirmado por el usuario 2026-08-21 (pregunta abierta #5):** se prioriza profundidad sobre amplitud, con una condición adicional explícita: *"eso debe discutirse y fundamentarse con el objetivo de tener un banco de experimentos que produzcan series temporales de sistemas distribuidos lo más cercano a la realidad."* Esto añade un criterio de selección que la matriz de arriba no tenía: no basta con priorizar por (a) valor diferenciador entre modelos y (b) costo de implementación — cada fallo de Prioridad 1 debe además justificarse con evidencia de que ocurre así en sistemas reales (no solo que es fácil de simular). En la práctica, esto refuerza por qué la Prioridad 1 ya se apoya en fuentes con casos empíricos concretos (`[Gunawi-2018]` con el caso de disco SATA, `[Dean-Barroso-2013]` con heavy-tail en servicios reales de Google) — el ejecutor debe mantener este criterio al ajustar la lista final, no solo al elegirla inicialmente.

**Precisión de secuenciación (seguimiento 2026-08-21):** la prioridad de ejecución inmediata es lograr el banco experimental robusto y parametrizable (Fases 1-3, y las dinámicas de Fase 2) — esta matriz de §2 es un **punto de partida deliberadamente no cerrado**, no una lista final a implementar cuanto antes. El alcance definitivo de qué fallos de Prioridad 1 se implementan, y con qué profundidad, se ajusta experimentalmente una vez el banco (arquitecturas piloto + mecanismo de inyección) esté funcionando, no se fija por completo en esta etapa de planeación.

## 3. Tabla de taxonomía completa: fallo → recurso → mecanismo propuesto

| Fallo | Fuente | Capa | Recurso primario | Mecanismo propuesto |
|---|---|---|---|---|
| Fail-stop | `[Avizienis-2004]`, `[Cristian-1991]` | L2/L3 | Proceso | Terminar el proceso de la app (no solo el health check) por una ventana de tiempo declarada; el contenedor deja de aceptar conexiones (`SIGSTOP` del proceso Node o cierre del socket de escucha), a diferencia de hoy que siempre responde |
| Omission fault | `[Avizienis-2004]` | L1 | Red | Filtro Envoy que hace *drop* silencioso de la conexión (sin `abort` HTTP, sin respuesta) para una fracción de requests — el cliente debe experimentar timeout, no un 500 explícito |
| Timing fault | `[Avizienis-2004]` | L1 | Red/CPU | Delay de Envoy calibrado para exceder un SLA declarado (ej. p99 objetivo) mientras la respuesta sigue siendo correcta — separarlo explícitamente de `DEGRADED` genérico, con el SLA como parámetro de la campaña (Fase 2 §2.4) |
| Byzantine-like / corrupción | `[Avizienis-2004]`, `[Lamport-1982]` | L3 | Aplicación | La app responde `200 OK` con `Content-Length` correcto pero payload con campo(s) alterados/inconsistentes respecto al request — status code veraz, contenido no |
| Fail-slow gradual | `[Gunawi-2018]` | L2 | CPU/I-O | Rampa de saturación real de CPU (`stress-ng --cpu` con `--cpu-load` creciente) o de I-O (escritura a disco simulada creciente), no un `setTimeout` fijo — la intensidad sigue `I(t)` de Fase 2 §2.2 |
| Fail-slow oscilante | `[Gunawi-2018]` (caso disco SATA §3) | L2 | I-O | Proceso de saturación de I-O que se activa/desactiva con autocorrelación temporal (cadena de Markov de 2 estados con probabilidad de permanencia alta), no Bernoulli sin memoria |
| Limplock | `[Do-2013]` | L2 | I-O | Simular un recurso "cojo" (limpware): operación de I-O que completa pero con latencia extrema sostenida en cola, manteniendo p50 estable y solo afectando p99 — requiere un pool de I-O separado del hot path normal |
| Gray failure / observabilidad diferencial | `[Huang-2017]` | L3 | Aplicación | Desacoplar el endpoint `/api/health` del comportamiento real: el health check reporta `UP` mientras las rutas funcionales están degradadas — estado interno y observable externo divergen explícitamente |
| Partial failure por endpoint | `[Lou-2020]` | L1/L3 | Red/Aplicación | Extender el manifiesto para permitir `scenario`/campaña por `(servicio, endpoint)` en vez de por servicio completo; Envoy puede enrutar el fallo por `path` en L1, o la app puede discriminar por ruta en L3 |
| Heavy-tail expansion | `[Dean-Barroso-2013]` | L1 | Red | Envoy con distribución de delay log-normal/Pareto (no uniforme) — p50 se mantiene, p99 se dispara; requiere que el filtro de fault injection soporte una distribución no uniforme (verificar en Fase 1 §1.3 si el Envoy nativo la soporta o si se necesita un pequeño proxy Lua adicional) |
| Resource contention (knee curve) | `[Liu-2024-Erms]`, teoría M/M/c | L2 | CPU | Límite de `cpus` real vía cgroups combinado con generación de carga que se acerca a la capacidad — la latencia debe emerger de la cola M/M/c real, no de una fórmula hardcodeada |
| Noisy neighbor / interferencia | `[Huang-2017]`, `[RDT-Intel]`, `[CausalNoisyNeighbor-2026]` | L2 | CPU/memoria compartida | Dos o más contenedores colocados en el mismo host compitiendo por el mismo `cpuset`/`mem` sin límites aislados (o con RDT si el host lo soporta) — requiere que la Arquitectura B de Fase 3 (estado/recurso compartido) exista primero |
| Retry storm / thundering herd | `[Azure-RetryStorm]`, `[AWS-Jitter]` | L3 | Aplicación (cliente interno) | Añadir lógica de reintento a `callDownstream()` (hoy no reintenta en absoluto — ver Fase 1 §1.3) con política configurable (reintentos fijos vs. backoff+jitter) para poder comparar el escenario patológico (sin jitter) contra el mitigado (con jitter) |
| Post-recovery overload | `[Azure-RetryStorm]`, `[Aonnis-2026]` | L3 | Aplicación | Cola/backlog interno que acumula requests rechazados durante una falla activa y los reintenta en ráfaga al recuperarse — depende de que exista retry storm (arriba) como precondición de diseño |
| Cascading propagation | `[Sigelman-2010-Dapper]`, `[Janssens-2026-TNSM]` | L3 (comparte diseño con Fase 2 §2.1) | Aplicación | Ver especificación completa del estado de salud `h_i(t)` en Fase 2 §2.1 — este es el mismo mecanismo, documentado aquí solo por completitud de la taxonomía |
| Anti-correlated noisy contention | `[Liu-2021-ResourceContention]`, `[Dean-Barroso-2013]` | L2 | CPU/memoria compartida | Dos servicios que comparten un recurso limitado (§ noisy neighbor) pero con una política de asignación que hace que cuando uno sube su consumo el otro explícitamente baja su rendimiento disponible (relación inversa declarada, no emergente por azar) |
| Contextual anomaly (ruptura de estacionalidad) | `[Chandola-2009]`, `[Blazquez-2021]` | L3 (coordinado con Fase 2 §2.3) | Aplicación/temporal | Un valor de latencia/error que sería normal en hora pico es anómalo en madrugada — requiere que el mecanismo de fallo lea la hora simulada de `TemporalEngine` (Fase 2) y compare contra el baseline esperado para esa hora, no un umbral absoluto |
| Concept drift (secuencia completa) | `[Lu-2019-ConceptDrift]`, `[Blazquez-2021]` | L3 | Aplicación | Evolución lenta y sostenida de `LATENCY_BASE`/`ERROR_RATE` a lo largo de una ejecución larga (horas/días), independiente de cualquier campaña de fallo activa — el "normal" deja de ser estático |
| Changepoint / level shift | `[Blazquez-2021]`, `[Aminikhanghahi-2017]` | L3 | Aplicación | Cambio sostenido y abrupto de régimen (nuevo `LATENCY_BASE` permanente) sin pasar por un evento de fallo transitorio visible — se diferencia de concept drift en que es un salto, no una rampa |
| Shapelet anomaly (cambio de forma local) | `[Wang-2025-Shapelet]`, `[Blazquez-2021]` | L3 | Aplicación | Alterar la distribución de latencia a bimodal o con forma distinta (no solo desplazar la media/magnitud como hace `BURSTY` hoy) — requiere muestrear de una mixtura de distribuciones en vez de una uniforme desplazada |
| Frequency / phase shift | `[Wang-2025-Shapelet]`, `[TSAD-Foundations-2025]` | L3 (coordinado con Fase 2 §2.3) | Temporal | Romper la periodicidad de la curva horaria de `TemporalEngine` en una ventana declarada (adelantar/atrasar la fase del ciclo diario, o cambiar su período) |
| Configuration drift | `[Huang-2017]` (caso Office 365), `[ARMO-2026]` | L3 | Aplicación | Cambio de un parámetro de configuración (ej. `LATENCY_VARIANCE`, una probabilidad de `downstream_calls`) en `t0` sin generar ningún log de error — la firma estadística del servicio cambia silenciosamente, sin que ningún fallo "visible" se dispare |

---

## 4. Catálogo inicial de fallos — **19, cerrado el 2026-10-04**

**Decisión del usuario 2026-10-04.** El catálogo inicial son estos 19 y **los mismos en las cuatro
arquitecturas** (P-15). Regla que no se negocia: **ningún fallo se declara en el manifiesto.** Las
tres vías son el motor D-2.3, un CRD de Chaos Mesh, o el actuador T-216 en caliente.

### 4.1 Grupo A — ya conseguidos (6)

El motor los produce hoy; no hay que implementar nada, solo etiquetarlos como campaña.

| # | fallo | capa | cómo se produce | firma en la traza |
|--:|---|---|---|---|
| 1 | Resource contention (*knee*) | L2 | carga real contra `umbral.cpu` y `en_vuelo` | `causa_error='shed'` |
| 2 | Cascading propagation | L3 | mecanismo D, causal | `causa_error='dependencia'` |
| 3 | Gray failure (variante propia) | L3 | política `parcial`: 200 con cuerpo de 30 B | `tasa_degradado`, `resp_bytes_cv` |
| 4 | Timing fault / deadline propio | L1/L3 | `deadline_ms` excedido | `causa_error='deadline'` |
| 5 | Omission vista desde el llamado | L1 | timeout de arista: el llamador aborta | `status 0`, `flags_envoy='DC'` |
| 6 | Malformed requests | L1 | generador, 4 rutas fijas | `tasa_4xx` |

### 4.2 Grupo B — Chaos Mesh (9) · **lista de comprobación dirigida**

Chaos Mesh está instalado desde el 2026-08-31 con **0 experimentos aplicados**. Criterio de
aceptación ya acordado en C2: **un fallo inyectado que no deja síntoma en las trazas no es *ground
truth*, es una etiqueta falsa.** Por eso cada uno lleva su **falsador**: qué observación significaría
que el CRD se aplicó pero el fallo **no ocurrió**.

- [ ] **7 · Timing fault de red** — `NetworkChaos` delay fijo.
  **Firma:** `time_transaction` de la **arista** (granularidad C, fila del llamador) sube ≈ el delay;
  p50 y p95 se desplazan **juntos**; la tasa de error no se mueve.
  **Falsador:** si el p50 del llamador no se mueve, el CRD no mordió. *Ojo:* el delay actúa sobre
  `eth0`, no sobre `localhost`, así que el access.log del **llamado** sigue normal — hay que mirar al
  llamador, no al objetivo.

- [ ] **8 · Resource contention externa** — `StressChaos` CPU sobre el objetivo.
  **Firma:** p95 y p99 propios suben más que el p50 (encolamiento); si cruza el plazo aparece
  `causa_error='deadline'`.
  **Falsador:** p95 plano. **Medir además la fuga** hacia la otra arquitectura (D-H): el host comparte
  CPU y no hay `limits.cpu`.

- [ ] **9 · Heavy-tail** — `NetworkChaos` delay con jitter alto.
  **Firma:** p50 casi quieto y p99 disparado → **el cociente p99/p50 sube**.
  **Falsador:** si p50 y p99 suben juntos es un delay plano (#7), no cola pesada.

- [ ] **10 · Omission real** — `NetworkChaos` loss.
  **Firma:** el llamado **no escribe fila** → los **saltos por transacción bajan**; el llamador marca
  `dependencia` o `degradado` según su política, con `flags_envoy` UF/UT.
  **Falsador:** si los saltos por transacción no bajan, no hubo pérdida.

- [ ] **11 · Partial failure por endpoint** — `HTTPChaos` por *path*. **Cierra R-1 sin tocar la app.**
  **Firma:** la granularidad **B** muestra el síntoma en **un solo** `(id_recurso, endpoint)` mientras
  los demás endpoints del mismo nodo siguen planos; la granularidad A lo diluye.
  **Falsador:** si todos los endpoints del nodo se mueven, no es parcial.

- [ ] **12 · Fail-stop** — `PodChaos` pod-kill.
  **Firma:** **hueco de filas** del `id_recurso` y `dependencia` en sus llamadores; luego recuperación.
  **Falsador:** sin hueco, el pod no murió o volvió demasiado rápido. *Ojo:* no confundir con el
  reinicio de Fluent Bit (E-7), que abre un hueco idéntico sin que el servicio caiga.

- [ ] **13 · Noisy neighbor** — `StressChaos` sobre un **vecino**, no sobre el objetivo.
  **Firma:** el objetivo se degrada **sin fallo propio**, con sus perillas intactas.
  **Falsador:** objetivo inalterado. **Es el más probable que falle:** el host va al 21 % de CPU, así
  que puede no haber escasez que disputar. Si falla, es un hallazgo sobre el banco, no sobre el fallo.

- [ ] **14 · Fail-slow oscilante** — `StressChaos` + `Schedule`.
  **Firma:** el p95 oscila con el período del *schedule*; la serie muestra **autocorrelación**.
  **Falsador:** serie plana o ruido sin período.

- [ ] **15 · Desfase de reloj** — `TimeChaos`. No estaba en la taxonomía de §3 y en sistemas reales
  es de los más difíciles de diagnosticar.
  **Firma:** para un `id_recurso`, su `event_timestamp` queda desplazado respecto al resto de la
  transacción → **hijos que aparecen antes que su padre**, o saltos de duración negativa.
  **Falsador:** orden relativo intacto. **Solo es detectable desde E-35** (2026-10-04): con la
  resolución de 1 s anterior, un desfase sub-segundo era invisible.

### 4.2.1 Soporte del ejecutor — **4 CRDs añadidos el 2026-10-04**

| mecanismo | CRD | decisión de diseño |
|---|---|---|
| `cola-pesada` | `NetworkChaos` delay | jitter ≫ latencia y `correlation: 0`, para que el p50 no se mueva y el p99 sí |
| `fallo-por-endpoint` | `HTTPChaos` | intercepta en el puerto del **core (8081)**, no en el de Envoy (8080): así el fallo ocurre por debajo de Envoy y **queda registrado en la traza**. En 8080 el síntoma no llegaría al `access.log` |
| `vecino-ruidoso` | `StressChaos` | el CRD es corriente; lo que lo hace «vecino ruidoso» es que el nodo estresado **no** es el observado. Esa relación vive en la campaña, y T-219 debe comprobarla |
| `desfase-reloj` | `TimeChaos` | desplaza el reloj de **`core` y `envoy`**: es Envoy quien escribe `%START_TIME%`, así que sin mover su reloj el desfase no sería observable en la traza |

Los cuatro **validados contra el API server real** con `kubectl apply --dry-run=server` (nada aplicado).

### 4.3 Grupo C — actuador y código propio (4)

| # | fallo | capa | cómo | esfuerzo |
|--:|---|---|---|---|
| 16 | **Configuration drift** | L3 | mover `carga.media` o `deadline_ms` por el actuador, sin log de error | **trivial** — ya funciona |
| 17 | **Fail-slow gradual** | L2 | rampa de `carga.media` por el actuador; el ejecutor ya rampa en escalones de 30 s | **trivial** |
| 18 | **Change-point / level shift** | L3 | salto sostenido de una perilla, sin rampa | **trivial** |
| 19 | **Byzantine** | L3 | 200 con `Content-Length` coherente y un campo alterado | ✅ **implementado 2026-10-04** en `generic-app:2.2`; falta construir la imagen y desplegar |

**Por qué Byzantine vale el único esfuerzo de código del catálogo:** es el único fallo que **ningún
estadístico de latencia ni de error detecta**. Las 20 series del catálogo lo ven como tráfico sano.
Si algún detector lo encuentra, será por la estructura, no por la magnitud — y eso es exactamente lo
que la tesis quiere poner a prueba.

**Relación de los 19 con las capas:** L1 = 4, 5, 6, 7, 9, 10, 11 · L2 = 1, 8, 13, 14, 17 ·
L3 = 2, 3, 12, 15, 16, 18, 19. Las tres capas quedan cubiertas, y **17 de los 19 no requieren
escribir código de aplicación**.


### 4.4 Las 68 campañas: configuración y propósito *(revisado 2026-10-24)*

**Qué es una campaña.** Un fichero JSON en `tools/campanas/campanas/` que declara **un mecanismo de
fallo**, **sobre qué nodo**, **con qué intensidad** y **con qué perfil temporal**, más su **control
negativo**. Es el objeto que produce el *ground truth* etiquetado: sin campañas no hay columna
`etiqueta` y sin ella Fase 7 no tiene nada que evaluar. **Ningún fallo se declara en el manifiesto**
—el manifiesto declara la arquitectura normal— y ninguna campaña modifica el manifiesto: todas
actúan en caliente y restauran al terminar.

**El conjunto.** 68 ficheros = **17 mecanismos × 4 arquitecturas**, generados por
`generar-campanas.py`. Cada fichero tiene **2 eventos**:

| evento | etiqueta | perfil | para qué |
|---|---|---|---|
| `control` | `normal` | 0 → 600 s, nada inyectado | línea base del **mismo nodo** en la **misma corrida**. Distingue si el detector reacciona a la anomalía o a la campaña |
| el mecanismo | `anomalia` · `degradacion` · `cambio-de-regimen` | ver abajo | la inyección |

Tres perfiles, y la forma **es** parte del fallo —`[Blazquez-2021]` (rampa vs. escalón vs. pico):

| etiqueta | inicio | subida | meseta | bajada | total | forma |
|---|--:|--:|--:|--:|--:|---|
| `anomalia` | 900 s | 120 s | 900 s | 120 s | **2 040 s** | pico con bordes nítidos |
| `degradacion` | 900 s | 300 s | 900 s | 300 s | **2 400 s** | rampa lenta (*fail-slow*) |
| `cambio-de-regimen` | 900 s | — | 1 800 s | **no vuelve** | **2 700 s** | escalón permanente |

Los 900 s iniciales no son relleno: son el margen que Fase 5 necesita para tener ventanas `NORMAL`
contiguas antes del borde (regla de purga de ancho W, T-039).

**Los 17 mecanismos.** La intensidad se declara **relativa al nodo objetivo** —`f:` fracción de su
`deadline`, `x:` factor sobre su propio valor declarado, `=` absoluto solo cuando ya es una
proporción— de modo que el número absoluto difiere entre arquitecturas pero el **valor normalizado
es idéntico**. Es lo que hace la campaña comparable entre bloques.

| | mecanismo | actuador | rol objetivo | intensidad | qué fallo de la taxonomía |
|---|---|---|---|---|---|
| c-100 | `saturacion` | motor | `cuello` | `carga.media` ×1,8 | A·1 *resource contention* por trabajo real |
| c-101 | `deadline-propio` | motor | `cuello` | `deadline` ×0,55 | A·4 *timing fault* |
| c-102 | `timeout-arista` | motor | `arista` | `timeout` ×0,50 del plazo | A·5 *omission* vista desde el llamado |
| c-103 | `propagacion` | motor | `entrada` | `politica` → `parcial` | A·2/3 *gray failure* declarado |
| c-104 | `malformadas` | generador | `entrada` | tasa = 5 % | A·6 subida de 4xx |
| c-105 | `presion-memoria` | motor | `hoja` | `residente_mb` ×4 | mecanismo E contra el cgroup |
| c-106 | `latencia-red` | Chaos Mesh | `hoja` | delay 0,40 × plazo | B·7 *timing fault* de red |
| c-107 | `cola-pesada` | Chaos Mesh | `intermedio` | delay 0,08 + jitter 0,60 | B·9 *heavy-tail* |
| c-108 | `perdida-red` | Chaos Mesh | `hoja` | pérdida 8 % | B·10 *omission* real |
| c-109 | `fallo-por-endpoint` | Chaos Mesh | `entrada` | abort 20 % por *path* | B·11 *partial failure* `[Lou-2020]` |
| c-110 | `caida` | Chaos Mesh | `hoja` | — | B·12 *fail-stop* |
| c-111 | `vecino-ruidoso` | Chaos Mesh | `intermedio` | 2 *workers*, 85 % | B·13 *noisy neighbor* |
| c-112 | `desfase-reloj` | Chaos Mesh | `intermedio` | desfase 0,30 × plazo | B·15 *clock skew* |
| c-113 | `fail-slow` | motor | `cuello` | `carga.media` ×2,5, rampa | C·17 `[Gunawi-2018]` |
| c-114 | `configuration-drift` | motor | `intermedio` | `carga.media` ×1,4, **sin volver** | C·16 `[Huang-2017]` |
| c-115 | `cambio-de-nivel` | motor | `intermedio` | `carga.media` ×1,5, escalón | C·18 *changepoint* |
| c-116 | `bizantino` | motor | `cuello` | 5 % de respuestas | C·19 `[Lamport-1982]` |

Tres actuadores, y la diferencia importa: **`motor`** escribe perillas en `127.0.0.1:8082` por
`kubectl exec`, **fuera de Envoy**, para que la orden de inyección no escriba su propia fila (12 de
17); **`chaos-mesh`** aplica un CRD (7 de 17 — nunca ejercitada); **`generador`** toca el generador
de tráfico (1 de 17). Cada mecanismo lleva en `notas` su **falsador**: la observación que diría que
el fallo *no* ocurrió —«sin hueco de filas no murió», «si p50 y p99 suben juntos es delay plano, no
cola pesada»—. Es lo que convierte la lista de comprobación de §4.2 en algo verificable.

**Cómo se resuelven los roles.** `generar-campanas.py` es **ayuda de autoría**, no resolutor en
ejecución (R-6): emite el nodo escrito literalmente. El rol se deriva del manifiesto —`cuello` =
máximo de `carga.media × llegada_relativa / umbral.cpu`, donde `llegada_relativa` se propaga por las
probabilidades de arista—, así que **cuenta la atrición de la topología**, que es lo que hace a esta
definición la correcta. Mapa vigente:

| rol | arq-a | arq-b | arq-c | arq-d |
|---|---|---|---|---|
| `entrada` | `catalog-api` | `edge-api` | `front-c` | `edge-d` |
| `cuello` | `catalog-api` | `pricing-api` | `price-c` | `payment-d` |
| `intermedio` | `orders-api` | `inventory-api` | `auth-c` | `audit-d` |
| `hoja` | `auth-api` | `ledger-api` | `audit-c` | `archive-d` |
| `arista` | `orders-api` | `inventory-api` | `auth-c` | `session-d` |

> ⚠️ **`cuello` significa dos cosas distintas en el banco y hay que cerrarlo** *(2026-10-24, E-43)*.
> Por esta definición declarada el cuello de `arq-a` es `catalog-api`; `ESTADO-ACTUAL.md §1` nombra
> `payments-api` (el de techo de CPU más bajo). Medido con `kubectl top`, el nodo más cerca de su
> techo es `catalog-api` en `arq-a`, `pricing-api` en `arq-b`, `search-c` en `arq-c` y `edge-d` en
> `arq-d` — **solo `arq-b` coincide con las dos**. Las campañas usan la definición declarada, que es
> la reproducible desde el manifiesto y no depende de la carga; es la que debe quedar, y el resto
> del plan debe dejar de nombrar otra.

**Veredicto del evaluador** (`evaluar-alineacion.py`, informe archivado en
`artefactos-fase4/alineacion-campanas-2026-10-10.md`): cobertura 17/17 × 4 · **0 desalineaciones
evitables** · 11/11 parámetros de intensidad comparables con **dispersión ≤ 1,07×** (umbral 1,50×).
Esa dispersión es el resultado **después** de regenerar: las campañas escritas el 2026-10-05 habían
caducado 27 minutos más tarde al cambiar los manifiestos, y daban 6 mecanismos no comparables con
dispersión de 6,7×–12,4× (E-37).

**Lo que queda desalineado, y es un hallazgo, no un defecto:** 8 de los 17 mecanismos apuntan a nodos
de papel **estructuralmente distinto**, y no hay alternativa en esas arquitecturas:

| rol objetivo | arquitectura desviada | por qué no se puede arreglar |
|---|---|---|
| `hoja` | **`arq-b`** — `ledger-api` es hoja **y** convergencia | es su única hoja |
| `entrada` | **`arq-a`** — `catalog-api` tiene fan-out 1 | es una cadena pura: su entrada no puede divergir |

Afecta a `caida`, `latencia-red`, `perdida-red` y `presion-memoria` (por `hoja`), y a
`fallo-por-endpoint`, `malformadas`, `propagacion` y `timeout-arista` (por `entrada`).
**No se debe «arreglar»:** igualar la composición de papeles exigiría darle divergencia a la cadena y
quitársela al DAG, es decir **borrar la diferencia entre arquitecturas**, que es lo que el eje de
complejidad mide. Lo correcto es declararlo: el informe se archiva junto al dataset y esos 8
mecanismos se reportan con la advertencia.

**Dos campañas violan el invariante de plazos anidados a propósito**, y está escrito en sus
descripciones: `timeout-arista` —la inversión *es* el mecanismo del fallo (E-21)— y `deadline-propio`,
donde el plazo nuevo puede quedar por debajo del timeout de las aristas salientes, que es lo que hace
dominante la causa `deadline`. `verificar-e2e.sh` reportará la violación mientras corren: **es
esperado, no una regresión**.

**Estado de ejecución: 1 de 68.** El piloto `c-100-a-saturacion` (2026-10-11) verificó la cadena
completa —la perilla se movió 0,96→1,44 en pasos de 30 s, el p50 la siguió 15→54 ms y **volvió a
17 ms al restaurar**, 4 filas de verdad en `banco.campanas`, 2 anotaciones en Grafana— y dejó dos
problemas abiertos:

1. **Cero errores.** `pct_5xx` = 0, ningún `causa_error`, p95 de 237 ms contra un plazo de 2 650.
   La causa está medida en **Fase 2 §2.5**: la concurrencia en vuelo es ~0,04 contra un umbral de 29.
   Una campaña de saturación que no satura no produce la anomalía que su etiqueta afirma, así que
   **T-214 es prerrequisito de las 67 restantes, no trabajo paralelo.**
2. **Fase del ciclo confundida con el mecanismo.** Con `aceleracion = 150` —*segundos de reloj por
   hora simulada*, luego 1 s de reloj = 24 s simulados— una campaña de 34 min barre **13,6 horas
   simuladas** y cruza fronteras de curva (la ventana de anomalía del piloto fue de la hora 23,6 del
   día 6 `finde` a la 07,2 del día 0 `laboral`). Cayó en valle: **160 filas en 19 minutos**.
   `fase_ciclo` se registra como un escalar en `ini_real`, que no puede describir ese barrido.
   **Decisión abierta** y bloqueante del lote (ver `15-registro-abierto.md §1`).

Las tres campañas anteriores (`c-010`, `c-011`, `c-012`) están en `campanas/historico-pre-catalogo/`:
se escribieron antes de la regla de intensidad y sus parámetros absolutos no son comparables.

## Checklist

- [x] ~~Instalar y validar Chaos Mesh sobre el clúster Kubernetes de Fase 3 §3.0~~ ✅ **2026-08-31 (T-011).** Chaos Mesh **2.8.4**, 4 pods, 23 CRDs, **75 Mi**. **Esta fase deja de estar bloqueada.** Ver `BITÁCORA` §16.1.

> **Antes de implementar nada: responder C1 de `12-preguntas-de-orientacion.md`** — si el
> catálogo de 20 fallos se implementa entero o se recorta. De esa respuesta cuelgan otras
> dos decisiones del banco: si hace falta Prometheus como ground truth de los fallos L2
> (E1) y si el broker de Kafka sigue sin compartirse entre arquitecturas (F2). Implementar
> fallos antes de responderla es trabajo que puede resultar no usarse.
- [~] **T-215 — Mecanismo F: los CRDs de Chaos Mesh.** 🟡 **El ejecutor está listo; ninguna campaña
  se ha aplicado.** Las 7 ramas de CRD están escritas en `ejecutar-campana.py` y las 68 campañas las
  declaran (§4.4), pero **Chaos Mesh lleva 54 días con 23 CRDs registrados y CERO experimentos
  ejecutados**: la rama `chaos-mesh` del ejecutor nunca se ha ejercitado. Es la ruta crítica de la
  fase y la razón de su 19 %. La lista de comprobación dirigida, fallo por fallo con su falsador,
  está en **§4.2**; el criterio de aceptación es C2: **un fallo inyectado que no deja síntoma en las
  trazas no es *ground truth*, es una etiqueta falsa.** Historia y hallazgos (`HTTPChaos` cierra R-1,
  `TimeChaos` añade un fallo fuera de la taxonomía de §3):
  `historico/fase4-T215-T216-T219-bitacora-2026-09-05-a-2026-10-11.md`.
- [~] **T-216 — Mecanismo G: el actuador del motor y el fallo bizantino.** 🟡 **implementado y
  desplegado; el fallo nunca se ha inyectado.** El actuador vive en `127.0.0.1:8082` con 9 perillas,
  semántica todo-o-nada, `restaurar`, y rechazo explícito de `umbral.cpu` (que es del cgroup, no del
  proceso); no lo publica ni Envoy ni el `Service`, para que la orden de inyección no escriba su
  propia fila. `bizantino.pct` corre en `generic-app:2.2` en los 25 pods: altera un dígito de un
  campo numérico **preservando la longitud en bytes**, a propósito, para que `resp_bytes_cv` no pueda
  delatarlo — es el único fallo del catálogo que ningún estadístico de latencia, error o tamaño ve, y
  su única cuenta está en el contador `bizantinos` de `/api/estado`. **Las 4 campañas `bizantino`
  están escritas y validadas, sin ejecutar.**
- [x] **T-220 — Piloto de extremo a extremo del ejecutor.** ✅ **2026-10-11** — `c-100-a-saturacion`
  sobre `catalog-api`, 34 min de reloj, 13 acciones. **Verificada la cadena completa**: la perilla
  se movió de verdad (`carga.media` 0,80 → 0,96 → 1,12 → 1,28 → 1,44 en escalones de 30 s), la
  mediana la siguió (15 → 43 → 50 → 54 ms) y **volvió a 17 ms al restaurar**, las 4 filas de
  `banco.campanas` quedaron en `hecho`, la perilla quedó restaurada y Grafana recibió sus 2
  anotaciones.
  **Tres defectos que el piloto atrapó antes de las 67 restantes:**
  1. `NameError: name 'arq' is not defined` en `ejecutar-campana.py` — `arq` era local de
     `rellenar_factores()` y `main()` lo usaba para `roles_derivados`. **Habría abortado las 68
     campañas en su primera llamada.** Corregido: la función lo devuelve.
  2. `intensidad_final` se escribía siempre `NULL`. El DDL la justifica por el lazo cerrado, pero su
     razón —«sin el valor final no se puede reportar qué recibió cada arquitectura»— vale igual en
     lazo abierto. Corregido: se rellena con el valor de meseta cuando el evento declara **una**
     perilla (52 de 64 eventos); con dos queda `NULL` porque una columna `Float32` no puede
     representarlas y elegir una sería arbitrario.
  3. El conjunto de 68 campañas estaba **caducado**: se escribió a las 03:43 del 2026-10-05 y los
     manifiestos cambiaron a las 04:10, 27 min después. Las intensidades absolutas en ms venían de
     los plazos viejos. Al regenerar, **23 de 68 cambiaron** y la dispersión cayó de 12,4× a 1,07×.
     Lo que sobrevivió intacto fue lo escrito como factor relativo — argumento empírico para no
     volver a parametrizar nada en milisegundos absolutos.
  **Y un hallazgo que no es un defecto sino una restricción de calendario:** a `TIME_ACCELERATION`
  150 una campaña de 34 min barre **13,6 horas simuladas** y cruza fases de la curva. La del piloto
  cayó en el valle nocturno: la tasa bajó de 0,502 a 0,141 req/s y toda la ventana de anomalía dio
  **160 filas en 19 minutos** — demasiado delgado para entrenar. Además **no produjo ni un error**
  (`pct_5xx` 0, ninguna `causa_error`): el p95 llegó a 237 ms contra un plazo de 2 650. Antes de
  lanzar las 67 hay que decidir entre repetir cada campaña en varias fases (×3–4 sobre 10,3 h),
  estratificar por la fase registrada, o **bajar la aceleración durante las campañas**.

- [x] **T-219 — Evaluador de alineación de campañas.** ✅ **2026-10-05**,
  `tools/campanas/evaluar-alineacion.py`. Comprueba, sin tocar el banco: (a) que cada mecanismo del
  catálogo esté definido en **las cuatro** arquitecturas; (b) que los nodos elegidos ocupen **papeles
  equivalentes**, usando el resolutor de roles para *comprobar* aunque no se use para *apuntar*;
  (c) que las intensidades sean comparables **en unidades del propio nodo**; (d) emite un informe que
  se archiva junto al dataset. Veredicto vigente y sus cifras: **§4.4**.
  Mitiga R-6, que el usuario dejó abierto a propósito al decidir que las campañas nombren nodos
  explícitos: **el riesgo mayor no es el objetivo sino la intensidad** —250 ms sobre un nodo de p50
  20 ms no es el mismo fallo que sobre uno de 800 ms—. Criterio de aceptación: una desalineación
  introducida a mano debe hacerlo fallar. *(El propio evaluador falló una vez al informar su
  veredicto: contaba desalineaciones estructurales e intensidades bajo una sola etiqueta — E-38.)*
- [ ] Confirmar en Fase 1 §1.3 si `envoy.filters.http.fault` sigue siendo necesario como complemento de `NetworkChaos` (D-4.1) o si Chaos Mesh cubre por sí solo los casos L1 de la tabla §3.
- [ ] 🔄 **Implementar L1 / L2 / L3** — *absorbidos (2026-10-24).* Estos tres puntos enumeraban los
  mismos fallos que ya cuentan uno por uno en **§4.2** (los 9 de Chaos Mesh, con su falsador) y en
  **§4.4** (los 17 mecanismos con actuador y rol). Mantenerlos duplicaba el denominador del avance.
  Se siguen por esas dos listas.
- [ ] Para cada fallo implementado, producir una prueba dirigida que confirme el síntoma esperado en las trazas (ej. para heavy-tail: confirmar en `banco.trazas` que p50 se mantiene estable mientras p99 crece — el falsador ya está escrito en las `notas` de cada campaña, §4.4), y documentar su fundamento de realismo (criterio añadido en la confirmación de la pregunta #5, ver §2).
- [ ] ~~Actualizar el descriptor de campaña de fallos de Fase 2 §2.4 para incluir `fault_type`~~ ⛔ **sin objeto (2026-10-24)**: el descriptor de §2.4 era vocabulario v1 y se reescribió; el campo vigente es `mecanismo`, con los 17 valores de §4.4.
- [ ] Ajustar la matriz de priorización de §2 aplicando el criterio de realismo confirmado por el usuario, documentando explícitamente por qué cada fallo de Prioridad 1 se considera representativo de un sistema distribuido real (no solo fácil de simular).

## Entregables

1. Matriz de priorización confirmada (ajuste de §2).
2. Los mecanismos L1/L2/L3 implementados según prioridad, cada uno documentado con: parámetros expuestos, recurso que consume, y prueba dirigida que confirma el síntoma.
3. Tabla de taxonomía (§3) actualizada con estado de implementación (`pendiente` / `implementado` / `descartado`) por fallo.
4. Extensión del JSON Schema de campaña de fallos (Fase 2) con el catálogo cerrado de `fault_type`.

## Herramientas

- **Chaos Mesh** (`[Chaos-Mesh-CNCF]`, D-4.1) — `NetworkChaos` para L1, `StressChaos`/`IOChaos` para L2, desplegado como parte de la infraestructura del clúster de Fase 3.
- `envoy.filters.http.fault` como complemento opcional de L1 (a confirmar en checklist si aporta algo que `NetworkChaos` no cubra, ej. distribución de delay a nivel HTTP en vez de IP).
- cgroups v2 (usado internamente por Chaos Mesh vía Kubernetes, ya no gestionado a mano).
- Extensión de `generic-app` (Node/Express) para L3 — o su reemplazo si Fase 3 decide introducir tipos de nodo (`stateful-service`) que requieran otra base de código.

## Riesgos y bloqueos potenciales

| Riesgo | Impacto | Mitigación |
|---|---|---|
| Chaos Mesh requiere permisos de administrador del clúster (CRDs, sidecar de inyección con privilegios de red/kernel) | Puede chocar con políticas de seguridad si el clúster Kubernetes es compartido con otras cargas | Documentar los permisos RBAC exactos que Chaos Mesh necesita como requisito explícito de despliegue del clúster de Fase 3, no como sorpresa a mitad de esta fase |
| Implementar los fallos priorizados con rigor y con el criterio de realismo confirmado (§2) lleva más tiempo del disponible | Retraso de toda la cadena de fases 5-7 | Mantener la matriz de priorización (§2) como límite explícito de alcance; documentar cualquier fallo de Prioridad 2-3 que se decida omitir, en vez de dejarlo implícito |
| Fallos L2 (contención real de recursos) pueden interferir entre sí si dos experimentos corren en el mismo host sin aislamiento | Ground truth contaminado (no se sabe si el síntoma vino del fallo inyectado o de interferencia del propio banco) | Cgroups estrictos por contenedor + documentar explícitamente qué recursos del host están dedicados a qué zona/arquitectura durante cada captura |
| El síntoma de un fallo L3 (ej. concept drift) puede ser indistinguible en las trazas de simple ruido si no se calibra la magnitud | Ground truth débil, modelos no pueden aprender la diferencia | Validar cada mecanismo con la prueba dirigida (checklist) *antes* de darlo por implementado — no basta con que el código corra, el síntoma debe ser verificable en `banco.trazas` |

## Dependencias

- Depende de Fase 3 §3.0 (clúster Kubernetes + Chaos Mesh operativo, D-4.1) — dependencia más estricta que en v0.1.0, ya no puede empezar L1/L2 en paralelo a Fase 3 sin ese prerrequisito.
- Depende de Fase 1 (confirmar soporte real de Envoy como complemento) y coordina en paralelo con Fase 2 (comparten el mecanismo de cascada y de intensidad temporal).
- Depende de Fase 3 para los fallos que requieren tipos de nodo/arista nuevos (noisy neighbor y anti-correlated contention requieren estado/recurso compartido, que solo existe en la Arquitectura B).
- Es prerrequisito de Fase 5 (las series temporales deben poder anotarse con el `fault_type` real inyectado como ground truth) y de Fase 7 (las hipótesis por modelo se prueban contra tipos de fallo específicos, ver Fase 7 §1).

## Definition of Done

- La matriz de priorización final está documentada con el criterio de realismo (§2) aplicado explícitamente a cada fallo incluido.
- Todos los fallos de prioridad 1 (mínimo) están implementados vía Chaos Mesh (L1/L2) o código propio (L3), probados con prueba dirigida, y su síntoma es verificable en `banco.trazas`/Grafana.
- El catálogo de `fault_type` está cerrado y versionado en el JSON Schema de campaña de fallos.

---
*Última edición: 2026-08-21 · Versión del plan: 0.8.0*
