> **HISTÓRICO — NO USAR COMO ESTADO ACTUAL.** Copia textual archivada el 2026-09-15 (plan v0.18.0).
> Contiene afirmaciones superadas (Trino/HDFS/Spark, escenarios, TIME_ACCELERATION 300, cifras de volumen
> y de fases desfasadas). Se conserva solo como registro de decisiones y hallazgos. El estado vigente está en
> `../ESTADO-ACTUAL.md`; los errores y decisiones abiertos, en `../15-registro-abierto.md`.

# Plan de Trabajo — Complejización Estadística del Banco Experimental

**Versión:** 0.11.0 · **Estado:** Fase 1 cerrada · Fase 2 **parcial y en pausa** (solo §2.0) · **Banco v3: capa de datos en ClickHouse, zonas aisladas por clave de partición, verificado extremo a extremo (22/22)** · **Fecha de emisión:** 2026-08-15 · **Última revisión:** 2026-08-27

> **Punto de ejecución en curso: ver `ESTADO-ACTUAL.md`.** Ese archivo es el punto de entrada para retomar el trabajo — dice qué tarea está activa, qué la bloquea y cuál es el siguiente comando.
**Autor:** Sesión de planeación (Claude) a partir de `PlanTrabajo.txt` y `docs/TESIS.md`

> Este directorio contiene el plan y, desde v0.4.0, el registro de su ejecución: las fases ya ejecutadas dejan sus artefactos en `artefactos-faseN/` y su checklist marcado.
> El versionamiento de este plan es independiente del versionamiento del banco experimental (`trazas_logs_v5`, manifiestos de zona, etc.) — y, desde v0.2.0, también independiente del versionamiento del propio banco como instrumento ("v1" Docker Compose vs. "v2" Kubernetes, ver §7).

---

## 0. Cómo leer esta documentación

| Archivo | Contenido |
|---|---|
| `../TESIS.md` | Documento de anclaje del trabajo de grado (resumen, justificación, objetivos) — fuera de este directorio porque no es parte del plan de ejecución, pero todo el plan debe ser consistente con él. Incorporado como grounding en v0.2.0. |
| `README.md` | Este índice: diagnóstico, objetivos, cómo se relacionan las fases, gobernanza documental |
| `01-marco-conceptual-y-citas.md` | Espacio de citas completo — todo el plan referencia claves de aquí (`[Apellido-AAAA]`) |
| `02-fase1-comprension-arquitectonica.md` | Fase 1 — Entendimiento del sistema actual |
| `03-fase2-integracion-comportamientos-dinamicos.md` | Fase 2 — Cascada, degradación gradual, Poisson λ(t), escenarios mixtos |
| `04-fase3-arquitecturas-declarativas-y-complejidad.md` | Fase 3 — Mecanismo declarativo ampliado + marco de complejidad + 3 arquitecturas piloto |
| `05-fase4-taxonomia-fallos-parametrizable.md` | Fase 4 — 20 tipos de fallo, modelados por CPU/memoria/I-O/red |
| `06-fase5-series-temporales.md` | Fase 5 — De trazas a series temporales (3 ejes) |
| `07-fase6-dashboards-grafana.md` | Fase 6 — Paneles Grafana |
| `08-fase7-metodologia-experimental.md` | Fase 7 — Metodología de entrenamiento/comparación de los 4 modelos |
| `09-cronograma-y-dependencias.md` | Orden de ejecución, dependencias entre fases, hitos |
| `10-fase8-interfaz-control-y-visualizacion.md` | Fase 8 — Interfaz visual de estado/complejidad de arquitecturas y control de comportamientos *(nueva v0.8.0)* |
| `12-preguntas-de-orientacion.md` | **Decisiones abiertas de diseño experimental.** 12 preguntas con lo que bloquea cada una, sus opciones y una recomendación. A1 y C1 son las raíces |
| `11-capa-datos-evaluacion-motores.md` | **Transversal** — Evaluación del motor de almacenamiento y consulta, y pertinencia de las TSDB. **Ejecutada y cerrada: el motor es ClickHouse**, y desde el 2026-08-27 también aloja la capa B *(v0.9.0, resuelto en v0.10.0, cerrado en v0.11.0)* |
| `13-marco-conceptual-complejidad-y-ventaneo.md` | **Marco conceptual, responde A2/B2/B3/D1/D2.** El vector de complejidad y el modelo de capacidad como dos máquinas distintas; qué es un costo unitario; `saltos_esperados` como métrica declarable con 0,05 % de error; las dos cotas del tamaño de ventana y las tres fugas de la partición *(nuevo v0.13.0)* |
| `14-evaluacion-por-fase.md` | **Evaluación del avance de las 8 fases y relectura del plan contra el banco en ejecución.** Qué está hecho de verdad, y qué quedó obsoleto, ambiguo o contradictorio tras los cambios al banco *(nuevo v0.15.0)* |
| `15-registro-abierto.md` | **Decisiones abiertas, errores conocidos y mejoras propuestas.** 11 decisiones sin tomar, 15 defectos verificados contra el banco corriendo, 12 mejoras *(nuevo v0.15.0)* |
| `artefactos-capa-datos/arquitectura-banco-v3.md` | **Diagrama de la cadena desplegada** y los cuatro planos de aislamiento por zona *(v0.11.0)* |
| `artefactos-capa-datos/` | Consultas doradas, resultados de referencia y `comparativa-motores.md` — el informe medido de los cuatro motores evaluados |
| **`ESTADO-ACTUAL.md`** | **Punto de ejecución actual, bloqueos y siguiente comando — se actualiza al cerrar cada tarea** |
| `CHANGELOG.md` | Historial de cambios a *este plan* (formato Keep a Changelog) |

Cada archivo de fase sigue la misma estructura: **Objetivo → Diagnóstico actual → Marco conceptual aplicable → Checklist → Entregables → Herramientas → Riesgos/bloqueos → Dependencias → Definition of Done**.

---

## 1. Diagnóstico de partida (verificado contra el código, 2026-08-15)

> **Nota (2026-08-27):** el flujo descrito en este párrafo es el del **banco v1** (Docker Compose). El banco desplegado hoy es el **v3**: `Envoy → Fluent Bit → Kafka → ClickHouse (vista materializada) → Grafana`, sobre k3s. Spark, HDFS, Hive, Trino y la Tracer API ya no forman parte de él. Diagrama actual en `artefactos-capa-datos/arquitectura-banco-v3.md`.

El banco `Distributed-Monitoring` tiene **madurez arquitectónica alta**: pipeline completo y operativo (`traffic_generator.py` → `main-gateway` (nginx) → `zone-gateway` (nginx) → sidecar `Envoy` (ingress Lua inyecta `x-resource-id`, egress Lua inyecta `X-CONSUMER-ID`) → `generic-app` (Node/Express) → `Fluent Bit` → `Kafka` (KRaft, por zona) → `Spark Structured Streaming` → `HDFS` (Parquet particionado `zona/year/month/day/hour`) + `Redis Streams` (global) → `Trino`/`Tracer API` (Flask)/`Grafana`). Despliegue 100% declarativo vía manifiestos `zona-deploy/zones/zone*.json` + `deploy-zone.sh` (bash + `jq` + `envsubst` + Docker Compose).

Tiene **madurez estadística baja**, confirmada línea por línea en `zona-deploy/server-mesh/apps/generic-app/index.js`:

```js
switch (SCENARIO.toUpperCase()) {
  case 'DEGRADED': latency += 3000; break;
  case 'CHAOS':    shouldFail = Math.random() < 0.5; latency = 50; break;
  case 'BURSTY':   if (Math.random() < 0.1) latency += 5000; break;
}
```

Hallazgos concretos que fundamentan cada fase de este plan:

1. **El escenario es un atributo estático por servicio**, fijado en el manifiesto (`zone1.json`: `catalog-api=NORMAL, orders-api=DEGRADED, payments-api=CHAOS, auth-api=BURSTY`) y nunca cambia durante la ejecución del contenedor. No hay rampas, no hay ventanas de intensidad, no hay reloj.
2. **Cada servicio decide su fallo con `Math.random()` independiente**, sin leer el estado de sus vecinos. `callDownstream()` no sabe si el servicio al que llama está degradado; no hay propagación causal.
3. **`shouldFail` siempre resuelve en HTTP 500 con `res.status(500).json(...)`** — nunca hay omisión (no respuesta), nunca hay corrupción de contenido con código 200, nunca hay `SIGSTOP`/caída real del proceso.
4. **La latencia y el error son parámetros sintéticos (`setTimeout`, `Math.random`), no consecuencia de contención real de recursos.** No hay CPU spin, no hay presión de memoria, no hay I/O real saturado, no hay `tc/netem` en la red del contenedor. Esto es exactamente la brecha que el punto 4 de `PlanTrabajo.txt` pide cerrar.
5. **`callDownstream()` no reintenta** (`fetch` una sola vez, `AbortSignal.timeout(5000)`) — no puede haber retry storm ni amplificación de carga en cascada aguas abajo.
6. **El generador de tráfico (`tests/mock-client/traffic_generator.py`, 710 líneas) ya tiene una curva horaria (`TemporalEngine`) y perfiles de estrés dirigidos (`AnomalyEngine`: `cascade_failure`, `zone_brownout`, `scanner_attack`, `ddos`)**, pero esto vive **del lado del cliente** (cuánto tráfico se genera), completamente desacoplado del **lado del servidor** (cómo reacciona cada servicio). El plan debe explotar esta asimetría: la Fase 2 conecta ambos lados.
7. **El manifiesto declarativo solo admite un tipo de nodo: "app HTTP detrás de un sidecar Envoy"**, y un tipo de arista: "llamada HTTP downstream con probabilidad fija". No hay forma de declarar una cola, un cache compartido, un componente stateful, ni relaciones asíncronas. Esto es la brecha que la Fase 3 debe cerrar.
8. **El dashboard Grafana (`monitoring/grafana/dashboards/main-dashboard.json`) tiene 2 paneles reales**: un *gauge* de memoria Redis y una tabla de trazas recientes vía Trino, más variables de plantilla. No hay anotaciones de eventos de falla, no hay series de estadísticos agregados, no hay vista comparativa entre arquitecturas.
9. Envoy ya corre como sidecar en cada pod y **soporta nativamente el filtro `envoy.filters.http.fault`** (delay/abort configurables) — no explotado hoy pero relevante para la Fase 4 (ver `04-fase3...` y `05-fase4...`).

**Añadido v0.2.0 — grounding de tesis:** `docs/TESIS.md` formaliza la pregunta de investigación ("¿qué arquitectura de aprendizaje profundo... detecta mejor... y bajo qué condiciones?") y 4 objetivos específicos. Los 3 primeros (OE 1.2.1, 1.2.2, 1.2.4) ya estaban cubiertos por este plan (Fases 1-3 y Fase 7 respectivamente); **OE 1.2.3 (volumen de datos históricos como variable de desempeño) no tenía una fase explícita en v0.1.0** y se incorpora ahora como un cuarto eje experimental en Fase 7 §3.4.

**Conclusión operativa:** el instrumento no está mal diseñado — está diseñado para otra pregunta (ground truth verificable, no realismo estadístico). Este plan no reescribe el pipeline de captura/almacenamiento/consulta (fases 1, y transversalmente 5-6-7 lo usan tal cual); interviene específicamente en (a) el generador de comportamiento de servicio, (b) el mecanismo declarativo de topología, y (c) la capa de transformación trazas→series temporales que alimenta a los 4 modelos.

---

## 2. Objetivo general

Elevar la madurez estadística del banco experimental sin sacrificar su madurez arquitectónica, produciendo un instrumento capaz de generar comportamiento anómalo con **base empírica, heterogeneidad temporal y propagación causal**, sobre **arquitecturas distribuidas de complejidad variable y declarable**, con una **capa de series temporales configurable** y una **metodología experimental** que permita comparar USAD, OmniAnomaly, GDN y TranAD en tres ejes: complejidad arquitectónica, ventana temporal, y tiempo de detección.

## 3. Objetivos específicos (mapeo directo a `PlanTrabajo.txt`)

| # | Objetivo específico | Fase |
|---|---|---|
| OE1 | Documentar el funcionamiento y arquitectura actuales como línea base auditable | Fase 1 |
| OE2 | Diseñar e integrar cascada, degradación gradual con perfil temporal, carga λ(t), y escenarios mixtos | Fase 2 |
| OE3 | Definir un mecanismo declarativo ampliado de arquitecturas + marco conceptual de complejidad + 3 arquitecturas piloto empaquetables/aisladas | Fase 3 |
| OE4 | Modelar ≥15 tipos de fallo de la taxonomía de `PlanTrabajo.txt` como funciones paramétricas de CPU/memoria/I-O/red, no como flags por componente | Fase 4 |
| OE5 | Definir y construir el pipeline de generación de series temporales (3 ejes: granularidad, estadístico, estructura) | Fase 5 |
| OE6 | Ampliar Grafana a paneles operativos, de ground-truth y de features | Fase 6 |
| OE7 | Definir metodología de entrenamiento/evaluación/comparación de los 4 modelos, con hipótesis por modelo, **incluyendo el volumen de datos históricos de entrenamiento como variable experimental explícita** (añadido v0.2.0 a partir de `TESIS.md` OE 1.2.3) | Fase 7 |

## 4. Relación de dependencia entre fases

```
Fase 1 (comprensión) ──────────────┐
                                    ▼
                     ┌─────────────────────────────┐
                     │  Fase 3 (arquitecturas       │
                     │  declarativas + complejidad) │
                     └──────────────┬───────────────┘
                                    ▼
                     ┌─────────────────────────────┐
                     │  Fase 4 (taxonomía de        │◄── Fase 2 (integración de
                     │  fallos parametrizable)      │     comportamientos dinámicos)
                     └──────────────┬───────────────┘
                                    ▼
                     ┌─────────────────────────────┐
                     │  Fase 5 (series temporales)  │
                     └──────────────┬───────────────┘
                                    ▼
                ┌───────────────────┴───────────────────┐
                ▼                                        ▼
     Fase 6 (dashboards Grafana)          Fase 7 (metodología experimental)
```

Detalle de por qué este orden y no otro, cronograma tentativo y bloqueos cruzados: ver `09-cronograma-y-dependencias.md`.

**Nota v0.2.0:** Fase 3 incorpora un sub-hito de entrada (§3.0 de `04-fase3...`, hito H2a en `09-cronograma...`) — migración de Docker Compose a Kubernetes — que ahora bloquea a Fase 4 (Chaos Mesh requiere el clúster). Este sub-hito no existía en v0.1.0; ver §7 más abajo.

**Nota de diseño importante:** Fase 2 y Fase 4 son conceptualmente el mismo problema (cómo se comporta un servicio bajo condición anómala) visto desde dos ángulos — Fase 2 es la *dinámica temporal y relacional* (cuándo, cuánto, quién contagia a quién) y Fase 4 es la *taxonomía y el mecanismo físico* (qué tipo de fallo, a qué nivel de recurso). Se recomienda fusionarlas en una única entrega de ingeniería (el "motor de comportamiento") aunque se documenten y planifiquen por separado, para evitar dos implementaciones incompatibles del mismo componente. Ver nota en `05-fase4-taxonomia-fallos-parametrizable.md §0`.

## 5. Gobernanza documental

### 5.1 Versionamiento semántico del plan

Este plan usa SemVer (`MAYOR.MENOR.PARCHE`) aplicado a *documentación de planeación*, no a código:

- **MAYOR**: cambia el alcance u objetivo general (ej. se elimina o añade una fase completa, cambia el conjunto de modelos objetivo).
- **MENOR**: se añade/detalla contenido sustantivo dentro de una fase (nuevo checklist, nueva cita, nuevo riesgo identificado) sin cambiar el objetivo de la fase.
- **PARCHE**: correcciones (typos, referencias rotas, aclaraciones) sin cambio de contenido técnico.

La versión vive en `README.md` (este archivo) y debe coincidir con la última entrada de `CHANGELOG.md`. Cada archivo de fase puede evolucionar independientemente; su fecha de última edición se registra al pie de cada archivo, pero el número de versión es único para todo el plan.

### 5.2 Registro de decisiones (ADR ligero)

Toda decisión de diseño no trivial (p. ej. "usamos el filtro nativo de Envoy en vez de un sidecar de fallas custom") debe registrarse como entrada en la sección **"Decisiones"** del archivo de fase correspondiente, con este formato mínimo:

```
### D-<fase>.<n> — <título corto>
- Fecha:
- Contexto:
- Decisión:
- Alternativas consideradas:
- Consecuencias:
```

### 5.3 Ciclo de vida de una fase

`Propuesta (este plan) → Aprobada por el usuario → En ejecución (por el agente ejecutor) → Verificada (checklist + Definition of Done cumplidos) → Congelada (no se vuelve a tocar salvo bug)`. El agente ejecutor debe actualizar el checklist de cada fase (marcando ítems) y el `CHANGELOG.md` a medida que avanza — este plan es un documento vivo, no un entregable de una sola vez.

## 6. Preguntas abiertas para el usuario

Estas preguntas no bloquean la redacción del plan (se tomaron decisiones por defecto, documentadas en cada fase), pero sí deberían resolverse antes de que el agente ejecutor empiece a construir:

1. **Alcance de infraestructura de fallos:** ¿se autoriza introducir herramientas de *chaos engineering* de terceros (Pumba, Chaos Mesh, `tc/netem`, `stress-ng`) dentro de los contenedores del banco, o se prefiere que todo el comportamiento siga viviendo en código propio (Node.js/Envoy Lua) por portabilidad y auditabilidad? (Fase 4 recomienda un híbrido — ver `05-fase4...§3`.)
RTA: El enfoque hibrido esta bien
2. **Orquestación:** ¿el banco se queda en Docker Compose puro (como hoy) o se contempla migrar a Kubernetes/Nomad para la Fase 3 (arquitecturas de mayor complejidad, ej. líder-réplica con failover real)? Esto cambia sustancialmente el "marco de empaquetado" de la Fase 3.
RTA: Migrar a Kubernetes es el paso correcto. Tengamos en cuenta tomarlo con una nueva version del banco y documentar esta nueva arquitectura y herramientas.
3. **Cómputo para entrenamiento (Fase 7):** ¿hay GPU disponible para entrenar los 4 modelos (especialmente TranAD con MAML, que es el más costoso), o el diseño experimental debe asumir CPU-only y ajustar tamaños de ventana/dataset en consecuencia?
RTA: Tenemos GPU disponible: RTX 3060 12 GB  
4. **Volumen de datos objetivo:** ¿existe una duración mínima de captura esperada (p. ej. "necesitamos N días de tráfico continuo por arquitectura") o el volumen se decide en la Fase 7 según lo que la literatura de cada modelo recomiende como mínimo de entrenamiento?
RTA: Se define en la fase 7, teniendo en cuenta que el diseño experimental debe contemplar el volumen como variable a comparar, definiendo como se comporta cada modelo con diferentes volumenes de datos.
5. **Prioridad relativa de las 20 fallas de la Fase 4:** dado que el propio `PlanTrabajo.txt` dice "algunas pueden sobrar", ¿se prioriza cobertura amplia (implementar todas superficialmente) o profundidad (implementar 8-10 con rigor estadístico validado)? Este plan asume **profundidad sobre amplitud** por defecto — ver `05-fase4...§2` para la matriz de priorización propuesta.
RTA: Priorizaria la profundidad, enfocarnos en un grupo pequeño de fallas, pero eso debe discutirse y fundamentarse con el objetivo de tener un banco de experimentos que produzcan series temporales de sistemas distribuida lo mas cercano a la realidad.

## 7. Decisiones registradas a partir de las respuestas del usuario (2026-08-21)

Con las 5 preguntas de §6 resueltas, el plan pasa de v0.1.0 a v0.2.0 con los siguientes cambios sustantivos (detalle completo en `CHANGELOG.md`):

| # | Respuesta | Dónde se refleja | Impacto |
|---|---|---|---|
| 1 | Enfoque híbrido aprobado para infraestructura de fallos | D-4.1 en `05-fase4...` — Chaos Mesh para L1/L2, código propio para L3 | Resuelve una decisión que en v0.1.0 estaba abierta; ahora depende del clúster Kubernetes (ver #2) |
| 2 | Migrar a Kubernetes, como nueva versión del banco, documentada aparte | D-3.1 y nueva §3.0 en `04-fase3...`; hito H2a en `09-cronograma...` | El de mayor impacto estructural: introduce un sub-hito bloqueante antes de las 3 arquitecturas piloto y antes de que Fase 4 pueda implementar L1/L2 |
| 3 | GPU disponible: RTX 3060, 12GB VRAM | Nueva sección de Diagnóstico en `08-fase7...` | Descarta la rama CPU-only que v0.1.0 dejaba abierta; obliga a decidir estrategia de VRAM para TranAD/MAML |
| 4 | El volumen de datos se trata como variable experimental, no solo como mínimo a satisfacer | Nueva §3.4 en `08-fase7...` (cruza directamente con `TESIS.md` OE 1.2.3, no cubierto en v0.1.0); checklist nuevo en `06-fase5...` | Añade un 4º eje experimental a la matriz de comparación final (antes 3, ahora 4 dimensiones + fallo) |
| 5 | Profundidad sobre amplitud, fundamentada en realismo frente a sistemas reales | Actualización de §2 en `05-fase4...` | Añade un criterio de selección adicional (realismo empírico) a los dos que ya existían (valor diferenciador entre modelos, costo de implementación) |

Todas las fases de código (`02` a `09`) fueron actualizadas a v0.2.0 reflejando estos 5 puntos; el espacio de citas (`01-marco-conceptual-y-citas.md`) suma un dominio H (Kubernetes/Chaos Mesh).

## 8. Seguimiento de decisiones (2026-08-21, segunda ronda)

Tras revisar v0.2.0, el usuario cerró 3 puntos que habían quedado como sugerencias del plan (no preguntas abiertas formales, pero sí decisiones pendientes de confirmar):

| # | Punto | Respuesta | Dónde se refleja |
|---|---|---|---|
| 1 | Helm vs. Kustomize (Fase 3 §3.0) | **Helm** | D-3.1 extendida en `04-fase3...`; checklist y herramientas actualizados |
| 2 | Niveles concretos del horizonte de entrenamiento (Fase 7 §3.4) | Se definen **cuando Fase 1 complete** (requiere el volumen real de captura), no en esta etapa de planeación | `08-fase7...§3.4` y checklist actualizados con el gate explícito |
| 3 | ¿Se prioriza completar la matriz de Fase 7 recortando Fase 4/6? | **No** — la prioridad inmediata es lograr el banco experimental robusto y parametrizable (Fases 1-3); el alcance final de Fase 4 y Fase 6 se refina experimentalmente conforme el banco madura, no se cierra en la planeación | Notas de secuenciación añadidas en `05-fase4...§2`, `07-fase6...`, `08-fase7...` (Objetivo) y `09-cronograma...§4` |

Esto corrige la propuesta original de v0.2.0 (que sugería proteger la matriz completa de Fase 7 recortando Fase 4/6) — la secuencia de fases y sus dependencias no cambian, pero el criterio de "cuánto implementar" en Fase 4/6 pasa de "lo máximo que el tiempo permita antes de Fase 7" a "lo que la experiencia de construir el banco vaya mostrando como necesario y realista".

## 9. Fase 1 ejecutada (2026-08-21)

A diferencia de las secciones anteriores (planeación), esta es la primera fase efectivamente **ejecutada**, no solo planeada: se levantó el banco completo (infraestructura base + 3 zonas, 61 contenedores) en un host real, se generó tráfico, se ejecutó un perfil de `AnomalyEngine`, y se ejercitó `recover.sh` ante un fallo simulado. Resultado en `02-fase1-comprension-arquitectonica.md` (checklist cerrado) y dos artefactos nuevos:

- `artefactos-fase1/inventario-componentes.md` — contrato "banco v1" congelado.
- `artefactos-fase1/reporte-garantias-banco-v1.md` — 7 hallazgos verificados por ejecución real, el más importante: **duplicación de ~30-40% de filas en HDFS/Trino** tras el reinicio automático del stream de Spark ante fallos transitorios de commit. Este hallazgo es un requisito nuevo y no anticipado para Fase 5 (deduplicar por `id_transaccion` antes de cualquier agregación) — no estaba en el diagnóstico de v0.1.0-v0.3.0 porque requería ejecutar el banco, no solo leer su código.

También se cerró la validación bibliográfica de Fase 1 §1.4 (`01-marco-conceptual-y-citas.md`): 25/26 fuentes de dominios B-H confirmadas, 1 corrección de hecho (Chaos Mesh es Incubating, no Graduated, en CNCF), 1 pendiente de reemplazo (`[NHPP-Reliability]`, no es cita puntual).

## 10. Fase 2 — parcial y en pausa (2026-08-21)

> **Fase 2 NO está completa.** De sus cinco secciones, solo §2.0 (instrumentación de recursos) fue ejecutada. Los cuatro mecanismos que definen la fase — cascada (§2.1), degradación gradual (§2.2), Poisson λ(t) (§2.3) y escenarios mixtos (§2.4) — **no han sido iniciados** y quedan pospuestos hasta que H2a (migración a Kubernetes) esté completo, por decisión del usuario del 2026-08-21 (**D-2.2** en `03-fase2...`). Su Definition of Done no está cumplida.
>
> Razón: implementarlos sobre el banco v1 obligaría a validarlos dos veces y a escribir cableado de campañas en `deploy-zone.sh` que Helm reemplazaría. Además, la propia medición de §2.0 mostró que **el host no sostiene el banco v1 y un clúster Kubernetes simultáneamente** (~2.7 GiB disponibles, swap al ~50%), así que mantener la v1 viva para desarrollar Fase 2 habría bloqueado H2a de todos modos. El banco v1 se apagó el 2026-08-21 para liberar el host.

### 10.1 Lo que sí se entregó: §2.0 instrumentación de recursos

Por indicación del usuario, la duplicación de filas hallada en Fase 1 **no se corrige ahora**: se resuelve después de migrar a Kubernetes, para no arreglar dos veces el mismo pipeline. Fase 2 arranca en cambio por una sección nueva, §2.0, que no existía en v0.4.0: **instrumentación de CPU, memoria y almacenamiento del host, correlacionada con el estado del banco.**

La razón es de validez experimental, no de operación: los cuatro mecanismos de Fase 2 (cascada, degradación gradual, λ(t), escenarios mixtos) aumentan la carga sobre el mismo host. Si el host satura, produce latencias y errores **indistinguibles en la traza** de los que el escenario inyectó — contaminando el ground truth de Fase 5 y las conclusiones de Fase 7 sin dejar rastro. Medir el host es el control experimental que permite afirmar que una anomalía es del escenario.

- **Herramienta:** `tools/banco-metrics/` (Python stdlib, cero dependencias) — `snapshot` / `watch` / `report` / `budget`. Skill de invocación en `.claude/skills/banco-metrics/`. Decisión de no usar Prometheus registrada como **D-2.1** en `03-fase2...`.
- **Artefacto:** `artefactos-fase2/linea-base-recursos.md` — línea base del banco v1 con 3 zonas bajo tráfico nominal.
- **Hallazgo con mayor impacto:** los 3 `spark-processor` corren sostenidamente al **~99.9% de su límite de 768 MiB**. Esto conecta con el hallazgo crítico de Fase 1 (duplicación de filas por reinicio del stream): **la duplicación podría ser un síntoma de presión de memoria, no un bug de lógica** — hipótesis ahora verificable, y una razón más para no "arreglarla" a ciegas antes de migrar.
- **Insumo directo para Fase 3 §3.0:** 50 de 62 contenedores no declaran límite de memoria; Kubernetes los exige y deben derivarse del consumo medido. Costo medido por zona: ~1.9 GiB / ~4% CPU / 17 contenedores.
- **GPU:** aún no conectada al host (`nvidia-smi` ausente). Las estimaciones de cómputo de `08-fase7...` quedan marcadas como supuesto declarado, no verificado; el bloque de medición ya está listo y reportará solo cuando el driver exista.

## 11. Fase 3 §3.0 en ejecución (2026-08-21) — H2a, migración a Kubernetes

Fase activa desde el 2026-08-21. Precondición ya satisfecha: el banco v1 apagado (no destruido — datos de HDFS, checkpoints y volúmenes preservados) para liberar la RAM del host. Ver `04-fase3-arquitecturas-declarativas-y-complejidad.md §3.0` para el alcance, y `09-cronograma...§3` para la definición del hito.

**Avance al 2026-08-22.** Cerrado el bloqueante de apagado ordenado: los 4 servicios propios (`generic-app`, generador de tráfico, sincronizador de Hive, compactor) ahora responden a SIGTERM y salen con código 0 drenando lo que tienen en curso, verificado con `docker stop -t 30`. En el camino apareció un segundo problema del mismo tipo —las sondas de salud pasaban por el comportamiento simulado, de modo que un pod en escenario `DEGRADED` habría sido reiniciado por el kubelet— también corregido. Ambos son casos del mismo riesgo de validez: **el orquestador inyectando fallos indistinguibles en la traza de los que el experimento quiere simular**. Detalle en `artefactos-fase3/preparacion-migracion.md §5`.

**Avance al 2026-08-23.** Helm instalado (v3.21.4). El fallo de arranque de k3s quedó **diagnosticado**: no era un problema de permisos del instalador sino un proceso `k3s agent` huérfano, activo desde el 2026-08-08, que retiene el puerto `6444` del `kube-apiserver`. Se resuelve con un `sudo kill` — ver `ESTADO-ACTUAL.md §2`.

**Corrección de encuadre (2026-08-23).** El usuario corrigió una premisa que se había colado en la documentación de dimensionamiento: **las 3 zonas × 4 aplicaciones no son la topología que la tesis estudia**, fueron una definición arbitraria del banco v1. El objeto de estudio es la **comparación entre arquitecturas distribuidas diversas, declaradas de forma escalable**. En consecuencia el presupuesto de recursos se reformuló como modelo de capacidad —`PISO_INFRA + Σ COSTO_ARQUITECTURA(i)`— con herramienta de medida propia (`tools/banco-metrics/capacidad.py`). Hallazgo: el piso de infraestructura es el **86 %** del presupuesto y la malla de aplicaciones, que es lo único que la tesis hace variar, el **14 %**. Ver `04-fase3...§3.4` y `artefactos-fase3/dimensionamiento-recursos.md §6`.

**Bloqueante activo:** T-007, arrancar k3s. Requiere `sudo kill` del proceso huérfano por parte del usuario.

---
*Última edición: 2026-08-23 · Versión del plan: 0.8.0*
