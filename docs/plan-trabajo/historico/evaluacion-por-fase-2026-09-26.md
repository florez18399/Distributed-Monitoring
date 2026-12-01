# Evaluación por fase y relectura del plan contra el banco real

**Versión del plan:** 0.21.0 · **Fecha:** 2026-09-11 · **§1 recalculado el 2026-09-26**; §2 (evidencia por fase) del 2026-09-15 con los deltas del 26 en §1.1; §3 (relectura) y §4 (orden) del 2026-09-11
**Método:** cada afirmación se contrastó contra el banco **en ejecución**, no contra el plan.
Corpus de referencia: el vigente desde el **2026-09-26 03:05** (despliegue 2.1). Lo anterior está marcado para purga; las cifras del 09-15 que cita §2 son el registro de aquella medición, no del corpus actual.

> Este documento hace dos cosas distintas. La primera mitad **evalúa** el avance de cada fase.
> La segunda **relee** las fases pendientes buscando lo que los cambios al banco han dejado
> obsoleto, ambiguo o contradictorio. Lo segundo importa más que lo primero: un plan que
> describe un banco que ya no existe es peor que un plan incompleto, porque no se nota.

---

## 1. Cuadro de avance — recalculado el 2026-09-26

**Método.** Cada tarea contrastada contra el banco en ejecución y el avance **derivado del propio
checklist** con `contar-avance.py` (✅ = 1, 🟡 = ½, sobre tareas vigentes; ⛔ y 🔄 no cuentan). `verificar-e2e.sh`: **73 OK, 0 fallos** (03:39 UTC).
La columna «09-15» es la evaluación anterior, conservada para ver el movimiento.

| fase | ✅ / 🟡 / ⬜ | vigentes | avance | qué cambió desde el 09-15 |
|---|---|--:|--:|---|
| 1 — Comprensión arquitectónica | 18 / 0 / 0 | 18 | **100 %** | — |
| 2 — Comportamientos dinámicos | 10 / 2 / 4 | 16 | **69 %** | **T-217** y **T-218** entran cerradas (variabilidad declarada, reloj consultable) |
| 3 — Arquitecturas declarativas | 21 / 5 / 11 | 37 | **64 %** | **T-019 cerrada**; T-K1, T-021 y T-026 corregidas a 🟡 con su evidencia |
| 4 — Taxonomía de fallos | 1 / 2 / 7 | 10 | **20 %** | T-216 desplegado y probado, T-215 con ejecutor y 3 campañas. **0 inyecciones** |
| 5 — Series temporales | 7 / 1 / 6 | 14 | **54 %** | sin cambio de capacidad; los 12 datasets se purgan con el corpus viejo |
| 6 — Dashboards | 6 / 1 / 3 | 10 | **65 %** | entra al checklist el tablero **6.5**, ya entregado |
| 7 — Metodología experimental | 0 / 0 / 12 | 12 | **0 %** | GPU aún inutilizable |
| 8 — Interfaz de control | 0 / 0 / 7 | 7 | **0 %** | — |
| Capa de datos (T-CD) | 9 / 0 / 0 | 9 | **100 %** | — |

> El recuento lo produce `contar-avance.py` sobre los checklists. Las cifras publicadas el 09-15 se
> contaron a mano y diferían (p. ej. Fase 2 excluía las `T-DUP`): no son comparables una a una.

**Los dos techos reales, que el porcentaje no muestra:** Fase 3 está limitada por tener **2
arquitecturas de 4** (el eje principal de la tesis), y Fase 4 por no haber **inyectado ni una sola
anomalía** pese a tener ya el lenguaje, el actuador y las campañas escritas.

### 1.1 Evidencia del 2026-09-26

| verificación | resultado |
|---|---|
| Aislamiento entre arquitecturas | `a→b` y `b→a` **bloqueado**; interno, gateway y cableado a ClickHouse abiertos |
| Cuotas | `arq-a` 1 328 Mi / 2 Gi · `arq-b` 1 232 Mi / 2 Gi de `requests.memory` |
| Plazos anidados | 7/7 aristas cumplen deadline(destino) < timeout < deadline(origen) |
| Atribución del error | **0 filas `status 0`** desde el despliegue (494 el día anterior) |
| Reloj y variabilidad | `banco.reloj` cada 5 s por arquitectura; `m_efectivo/m_curva` 0,855–1,141; correlación con llegadas **0,84** |
| Cobertura por arquitectura | **0 minutos sin tráfico** en ninguna de las dos (E-22 cerrado) |
| Actuador T-216 | aplica, restaura y rechaza `umbral.cpu`; no expuesto en 8080 ni 8081 |
| Tableros | 6.1, 6.3 y 6.5 responden 200; **0 anotaciones** (6.2 sin empezar) |
| Host | `llama-server` activo: CPU del host **89 %**, banco 21 % — calibrar así mide el host (E-24) |
| Corpus | 13,6 M filas / 760 MiB; **marcado para purga** salvo lo posterior a 03:05 (E-34) |

## 2. Fase por fase — evidencia del 2026-09-15

### Fase 1 — cerrada

18/18. Describe el banco v1, que sigue apagado y preservado. Sin cambios.

### Fase 2 — el motor está vivo; la dinámica declarada no existe

| tarea | estado | evidencia |
|---|---|---|
| T-201 instrumentación del host | ✅ **con regresión** | `banco_metrics.py snapshot` corre, pero **mira contenedores Docker del v1**: da `CRIT` por 50 contenedores `zone*` parados y no ve ningún pod de k3s (**E-30**) |
| T-202 línea base v1 · T-203 bloque GPU | ✅ | artefacto existe; la GPU ya está conectada pero `nvidia-smi` falla (desajuste de driver) |
| T-204 pico bajo campaña · T-205 regla de validez | ⬜ | no hay campañas |
| T-206 · T-207 salud `h_i(t)` | ⛔ **retiradas** | D-A: RTA «no lo implementamos» |
| T-208 motor de trabajo por recurso | ✅ | pods con `CARGA_*`, `MAX_EN_VUELO`, `DEADLINE_MS`, `POLITICA_DEPENDENCIA`, `RESIDENTE_MB` y `limits.cpu`; `verificar-e2e §11` 7/7 |
| T-209 NHPP explícito | ⬜ | el generador no tiene ningún proceso de Poisson: personas con intervalo `0,5/m × U(0,7; 1,3)` |
| T-210 esquema de campaña | ✅ | autotest 10 casos, 0 fallos |
| T-211 retirar `scenario` / aceptar campaña | 🟡 | el traductor **rechaza** `scenario` con mensaje explícito (probado); ninguna campaña se acepta porque no hay actuador |
| T-212 integración cascada + gradual + Poisson | ⬜ | faltan gradual y Poisson |
| T-213 ciclo semanal | ✅ | **el checklist lo marcaba ⬜**; medido: picos a 12 h y 17–18 h sim, R² 0,96–0,97 |
| T-214 calibración | 🟡 | en el pico laborable (11–13 h sim, corpus limpio): **`payments-api` 5,01 %** de error propio (2,5× el techo de la banda 0,5–2 %; casi todo timeout de arista), **`pricing-api` 2,15 %** (justo encima). Los otros 6 nodos: ≤ 0,04 %. Siete nodos sin barrer |

**Lo que falta es la mitad que da *ground truth*:** actuador (T-216), NHPP (T-209) y la variabilidad
de línea base propuesta en `artefactos-fase2/revalidacion-corpus-2026-09-15.md §5`.

### Fase 3 — infraestructura hecha, eje experimental a medias

| bloque | estado | evidencia |
|---|---|---|
| Arranque k3s/Helm (T-001…T-010, T-012, T-013, T-016, T-030) | ✅ | `helm list`: `arq-a` rev 15, `arq-b` rev 5, `chaos-mesh`; `k3s-agent` deshabilitado |
| T-011 Chaos Mesh | ✅ | 4 pods, **98 Mi** hoy (75 Mi en reposo el 08-31) |
| T-022 / T-023 arquitecturas A y B | ✅ | saltos/tx a = 1,72 · b = 3,97 sobre 220 265 tx/24 h |
| T-024 C · T-040 D | ⬜ | `async-queue` sigue siendo `SystemExit` en el traductor |
| T-025 coexistencia | 🟡 | 2 de 4, sin colisión (0 partes que mezclen zonas, 1 broker por arquitectura) |
| **T-019 aislamiento** | ⬜ **verificado en falso** | 0 `NetworkPolicy`, 0 `ResourceQuota`, 0 `LimitRange`. Un pod de `arq-a` alcanzó `pricing-api.arq-b` y obtuvo respuesta (**E-32**). Incumple D-I |
| T-013 / T-018 modelo de capacidad | ✅ / ⬜ | `capacidad.py` da margen 8 372 Mi y el vector de complejidad, pero **su docstring aún describe NameNode/Hive/Trino**, cuenta `consumer-test` en `arq-b` (solo existe en `arq-a`) y el «host en reposo» es de 2026-08-23 (**E-33**). Las dos máquinas siguen sin separar |
| T-026 vector por arquitectura | 🟡 | lo calcula `capacidad.py` (\|V\|, \|E\|, profundidad, fan-in/out, stateful); falta la tabla comparativa documentada |
| T-027 costos unitarios | 🟡 | `cache` medido: 4 Mi. `stateful-service` y `queue` no existen |
| T-K1 Kafka | 🟡 | `-Xmx320m`; brokers a 470–473 Mi de 656 (72 %), 0 reinicios |
| T-036 versiones fijadas | ✅ | 0 etiquetas flotantes |
| T-014 / T-033 recursos bajo carga | ⬜ | malla hoy: 58–115 Mi por pod (3 contenedores) contra 128 Mi declarados; sin medida bajo campaña |
| T-015 · T-017 · T-020 · T-021 · T-035 · T-037 | ⬜ (T-021 🟡) | 2 métricas siguen «candidato a validar»; no hay JSON Schema del manifiesto; `saltos_esperados` no aparece en ningún script; `arquitectura-banco-v3.md` existe pero no al nivel de `Arch_Diagram.md` |

### Fase 4 — instalada, sin ejecutar

1/10. Verificado: 0 objetos de Chaos Mesh, 0 usos de `envoy.filters.http.fault`, 0 reintentos en
`generic-app` (solo emite `Retry-After`), y **ningún endpoint de administración** — la app expone
únicamente `/api/estado` (lectura). T-215 y T-216 sin empezar.

### Fase 5 — el job funciona sobre el corpus limpio

Prueba de hoy: `verif-20260915-a-A-W300` y `verif-20260915-b-B-W300`, una semana simulada completa
(2026-09-14 12:00–19:00), W = 300 s, s = 150 s — **1,0 s y 1,7 s** de ejecución.

| ítem | estado | evidencia |
|---|---|---|
| job de ventaneo · Estructura 1 · granularidad C · T-CD6 · `query_params` · partición de 3 vías (diseño) | ✅ | datasets escritos y catalogados |
| versionar datasets con metadatos | ✅ | **el checklist lo marcaba ⬜**; lo cubre `banco.datasets` (ventana, stride, granularidad, estadísticos, rango, campaña, partición, notas) |
| T-038 adecuación de muestreo | 🟡 | condicionado a la fase: **laborable activa p05 69–415 ✓**; fin de semana activo `auth` 18 y `payments` 20 (en el límite); valle 2–12 ✗ (por diseño) |
| granularidad B | ⬜ **inservible tal cual** | en arq-b produce 10 entidades, **4 son rutas 404** con 1–2 filas por ventana (p05 = 1), y `/checkout` y `/validate` quedan en p05 12–14 en fase activa (**E-31**) |
| T-039 purga y partición | ⬜ | el `Enum` de `banco.datasets.particion` sigue sin `calibracion` |
| T-041 barrido a escala IT · Estructura 2 · validación contra campaña · cortes por horizonte | ⬜ | Estructura 2 sin código (E-28); no hay campañas |
| E-26 ventanas vacías | abierto | en el valle, 94–95 de 95 ventanas en arq-a y 75–77 de 95 en los endpoints finos de arq-b |

### Fase 6 — tres tableros vivos

| ítem | estado | evidencia |
|---|---|---|
| *datasource* único · percentiles · 5xx/4xx · 6.3 | ✅ | por `/api/ds/query`: **6.1 13/13 y 6.3 16/16** consultas con datos, 0 errores |
| 6.5 explorador | ✅ (extra) | 20/20 estadísticos |
| versionar los JSON | ✅ | **el checklist lo marcaba ⬜** con la ruta v1; viven en `banco-v2/k8s/paneles/`, generados y en solo lectura |
| 6.4 tabla de resultados | 🟡 | decidido (D-J), sin crear |
| anotaciones · 6.2 · formato de 6.4 | ⬜ | **0 anotaciones** en Grafana |
| E-27 formato de consulta | abierto | 6.1 y 6.3 usan `format` 1/2 (tabla/logs); funcionan, pero no es el convenio del plugin |

### Fase 7 — no hay nada que verificar

0/12. Ningún código de modelo en el repositorio, PyTorch no instalado, `nvidia-smi` falla por
desajuste de driver y el nodo k3s no expone `nvidia.com/gpu`. El usuario decidió no reiniciar por
ahora: **Fase 7 queda bloqueada por hardware** hasta ese reinicio, además de por la falta de campañas.

### Fase 8 — solo documento

0/7. Su control de escritura (§8.2) es el mismo mecanismo que T-216.

---

## 3. Relectura: lo que los cambios al banco dejaron roto en el plan

### 3.1 Transversal — tres cifras del plan ya no son ciertas

**El volumen de captura está desfasado ×3.** Fase 7 §3.4 define los horizontes de
entrenamiento sobre «~274 000 filas/día» (medido en el v1) y anota «~166 000 filas/día» para
el v2 con una arquitectura. Medido sobre tres días completos del banco actual:

| | filas/día | transacciones/día |
|---|--:|--:|
| 2026-09-06 | 808 899 | 284 034 |
| 2026-09-07 | 810 873 | 284 185 |
| 2026-09-08 | 809 715 | 283 738 |

**~810 000 filas/día**, notablemente estable.

> **Corrección del 2026-09-11: esta cifra la invalidó nuestro propio cambio.** Los tres días
> medidos son **anteriores a D-C** (ciclo semanal). Con fines de semana en el corpus: 2026-09-09
> → **727 154** y 2026-09-10 → **645 158**. La caída del 20 % es la curva de fin de semana más
> `FACTOR_DIA` haciendo exactamente lo que se les pidió. La cifra para recalcular los horizontes
> es la **media sobre una semana simulada completa**, no la del día laborable — y una semana
> simulada son 7 h de reloj, así que medirla es barato.

Los tres niveles de horizonte (corto/medio/largo)
tienen que recalcularse sobre esta cifra, y el nivel «largo» pasa a ser alcanzable en días, no
en meses. La proyección de «~186 días hasta llenar el disco» quedó obsoleta dos veces.

**La versión del plan derivó.** `03-fase2-…` declara «Versión del plan: 0.8.0» en su cabecera
y en su pie mientras el resto del plan va por 0.14.0.

~~**`BITÁCORA` §3 y §6 están rancios.**~~ ✅ *Resuelto 2026-09-15 (E-11): `ESTADO-ACTUAL.md` reescrito y la bitácora archivada.* §3 («qué queda inmediatamente») todavía lista
tareas de Trino, HDFS y `stream-writer.py`, retirados el 2026-08-26. §6 («estado por fase»)
es anterior a Chaos Mesh y a la segunda arquitectura: dice que la Fase 4 está bloqueada y que
hay 12/30 en Fase 3. Ambas secciones contradicen al §1 del mismo fichero.

### 3.2 Fase 2 — el diagnóstico describe un banco que ya no existe

Su «Diagnóstico actual» dice que el lado servidor «no tiene estado ni reloj: cada request
evalúa `Math.random()` contra un `SCENARIO` fijo». **Las tres afirmaciones son falsas hoy.**

Y hay dos inconsistencias de diseño, no solo de redacción:

**(a) `I(t)` no tiene sobre qué multiplicar.** §2.2 especifica que la función de intensidad
«multiplica los parámetros existentes (`LATENCY_BASE`, `ERROR_RATE`)». Esos parámetros **no
existen**. La reformulación correcta es que `I(t)` module `carga.media` —o, simétricamente,
que apriete `umbral.cpu`— y que la latencia y el error salgan de ahí. No es un detalle de
redacción: es la diferencia entre inyectar un síntoma e inyectar una causa, que es justamente
el requisito no negociable de Fase 4 §0.

**(b) La cascada ya ocurre, pero por otro camino que el planeado.** §2.1 propone un estado de
salud `h_i(t)` en Redis que el llamador consulta. Mientras tanto, el **mecanismo D** propaga
fallo de forma *causal y real*: `edge-api` acumuló 3 267 fallos de dependencia porque
`pricing-api` de verdad rechazó esas peticiones. No es un Bernoulli compuesto: es la respuesta
real del hijo.

Son dos cosas distintas y el plan no las distingue. La propagación **real** ya está resuelta.
Lo que `h_i(t)` aportaría es propagación **declarada** — degradar a un servicio sin que su
dependencia falle de verdad. Antes de implementar T-206/T-207 hay que decidir si eso sigue
haciendo falta, y el argumento a favor es débil: si el fallo se inyecta con Chaos Mesh sobre
el recurso, la cascada emerge sola y `h_i(t)` sería un segundo mecanismo redundante en el
*hot path* de cada petición.

**(c) El descriptor de campaña de §2.4 habla el vocabulario del v1** (`"zone": "zone1"`,
`"service"`, `"fault"`). T-210 tiene que redactarlo en el vocabulario actual —arquitectura,
nodo, y los mecanismos A–G— antes de que nadie lo implemente.

### 3.3 Fase 5 — cuatro inconsistencias, una de ellas grave

**(a) GRAVE — el catálogo de estadísticos no ve la falla gris.** El Eje 2, familia «calidad»,
define la tasa de error como `status_response >= 500`. El mecanismo D responde **200 OK** con
un cuerpo pequeño cuando su dependencia falla. Medido sobre `edge-api`:

```
  200 · 402 B   267 259 filas   p95 1 258 ms   ← sano
  200 ·  30 B     3 266 filas   p95   239 ms   ← degradado
```

Un dataset construido con el catálogo tal como está escrito **etiquetaría esas 3 266
degradaciones como tráfico sano**. Y nótese el detalle que lo empeora: la respuesta degradada
es **más rápida**, porque se salta el trabajo. Un modelo que asuma «latencia alta = malo» no
solo la pierde; la puntúa como especialmente sana.

El catálogo necesita al menos un estadístico sobre la distribución de `resp_body_size` —su
dispersión, o directamente una tasa de respuestas por debajo de un umbral de tamaño— y hay que
trazarlo explícitamente al mecanismo D, como el propio Eje 2 exige de cada estadístico.

**(b) Los tres 503 son indistinguibles en la traza.** Shedding, deadline y fallo de dependencia
producen el mismo `503`. La traza no lleva ninguna columna que los separe, así que el
estadístico «tasa de timeout/omission» del Eje 2 **no es calculable**. Los contadores existen
dentro de la app (`/api/estado`), pero no viajan. Es el riesgo R-4, y afecta al *ground truth*
de Fase 4 tanto como al catálogo de Fase 5.

**(c) La granularidad B está rota por cardinalidad — y es un defecto que introdujimos.**

```
  endpoints distintos totales        9 212
  endpoints reales                      16
  paths malformados irrepetibles     9 196
```

El mecanismo de 4xx genera `/{arq}/{nodo}/no-existe-{uuid}`, con un UUID nuevo cada vez. La
granularidad B (`id_recurso` × `endpoint`) produciría 9 212 columnas, el 99,8 % de ellas con
una sola fila. Peor: `endpoint` es `LowCardinality(String)` en ClickHouse, y a esa cardinalidad
el diccionario deja de ayudar y empieza a estorbar.

Se arregla en una línea —sortear el path malformado de un conjunto fijo de tres o cuatro— y hay
que arreglarlo **antes** de la captura definitiva.

**(d) La granularidad C **ya funciona**, al contrario de lo que dice `ESTADO-ACTUAL`.** El §1
afirma que A1 «es lo único que bloquea el ventaneo con granularidad C». Medido:

```
  b/edge-api-1       → pricing-api-1     446 951
  b/edge-api-1       → inventory-api-1   446 951
  b/inventory-api-1  → ledger-api-1      268 316
  b/pricing-api-1    → ledger-api-1      176 070
```

Las cuatro aristas internas de B son recuperables hoy de `(id_consumer, id_recurso)`. Lo que
A1 añadiría es la arista **externa→entrada**, no las internas. La granularidad C no está
bloqueada; está disponible y sin usar.

**(e) Menor — dos columnas muertas.** `query_params` es `NULL` en 2 565 153 de 2 565 153 filas
(la conclusión de 2026-08-26 se sostiene sobre el corpus nuevo) y `tipo_operacion` tiene
**exactamente un valor** (`GET`). Ningún estadístico puede apoyarse en ninguna de las dos.

**(f) El criterio de T-038 necesita matizarse.** Pide «p05 ≥ 20 filas por ventana en el
servicio más pobre». Con el ciclo diario real, de madrugada el banco entero produce ~100 filas
cada cinco minutos: el criterio **es inalcanzable en el valle por diseño**, y un sistema real
tampoco tiene tráfico de madrugada. Hay que decidir explícitamente si el valle es un problema
de muestreo o una propiedad del fenómeno — y el argumento fuerte es lo segundo, porque las
ventanas de bajo tráfico son precisamente donde los detectores producen falsos positivos. La
propuesta: aplicar el criterio **condicionado a la fase del ciclo**, y reportar la adecuación
de muestreo como covariable, que es lo que el propio T-038 ya dice para el eje de complejidad.

### 3.4 Fase 4 — la tabla de taxonomía cita parámetros que no existen

Su «Diagnóstico actual (confirmado en código)» tiene cuatro afirmaciones y **las cuatro son
falsas hoy**: ya no todo fallo es `setTimeout` + `Math.random()`; sí hay contención real de
CPU; sí hay `limits.cpu` declarado; y los contenedores sí tienen límites.

La tabla §3 necesita cinco revisiones concretas:

| fila | qué pasa |
|---|---|
| **Resource contention (knee curve)** | **Ya implementado y medido.** El codo de `pricing-api` está en concurrencia ~4 y la latencia emerge de la cola real contra la cuota CFS, exactamente como la fila pedía. Deja de ser un fallo a construir: es la línea base. El fallo pasa a ser *empujar más allá del codo* |
| **Gray failure** | **Ya existe una variante** (mecanismo D, lado llamador). La que la tabla describe —`/api/health` en `UP` mientras las rutas funcionales se degradan— es **distinta** y sigue sin implementar. Hay que nombrarlas por separado |
| **Shapelet anomaly** | La fila dice «alterar la distribución a bimodal, no solo desplazar la media como hace `BURSTY`». **El banco ya es bimodal en operación normal**: el shedding produce p50 ~100 ms y p95 ~1 500 ms. Una anomalía de forma tendrá que definirse contra una línea base que ya tiene dos modos |
| **Partial failure por endpoint** | Propone «extender el manifiesto para permitir `scenario` por (servicio, endpoint)». `scenario` ya no existe. Además hoy todos los endpoints de un nodo comparten la misma `carga`, así que **no hay señal que diferenciar** aunque se inyecte. `HTTPChaos` resuelve la inyección; la diferenciación es el riesgo R-1, abierto |
| **Concept drift · changepoint · configuration drift** | Las tres se especifican como «evolución de `LATENCY_BASE`/`ERROR_RATE`». Hay que reescribirlas sobre `carga.media`, `carga.sigma` y `umbral.*`, que es lo que el endpoint de administración de T-216 debería exponer |

Y una oportunidad: **fail-slow gradual** está especificado con `stress-ng --cpu-load` creciente
vía `StressChaos`. Con el motor actual hay una alternativa más barata y más fiel —rampar
`carga.media` por el endpoint de administración— que produce la misma rampa *desde dentro del
servicio* en vez de desde un proceso vecino. Conviene evaluar las dos, no asumir la de terceros.

**Retry storm** sigue exactamente como el plan lo describe: `callDownstream()` no reintenta.

### 3.5 Fase 7 — §3.5 razona sobre una infraestructura retirada

Toda la sección «Restricción de RAM del host» descompone el presupuesto como
`INFRA_POR_ZONA = 2 048 Mi` por arquitectura, «su Kafka, su Spark, su DataNode». **Spark y
HDFS no existen desde el 2026-08-26.** La tabla de opciones está evaluada sobre esa premisa —y
la opción que califica como «de mayor impacto medido», compartir el pipeline de ingesta, se
razonaba sobre 1 920 Mi de Kafka + Spark + DataNode que hoy son solo Kafka.

Hoy, con dos arquitecturas desplegadas, el host va al **61 % de memoria y 24 % de CPU**. La
restricción que motivó §3.5 puede haberse disuelto sola. Hay que recalcularla con
`capacidad.py` antes de aceptar ninguna de sus amenazas de validez — sería un error
metodológico aceptar despliegue secuencial, con la amenaza a la validez interna que arrastra,
por una restricción que ya no aplica.

Y el objetivo cambió de número: el plan habla de **3** arquitecturas piloto (hito H6); con
T-040 son **4**.

---

## 4. Cómo continuar

El orden no es de importancia sino de **irreversibilidad**: primero lo que cambia la forma de
los datos, porque cambiarlo después obliga a tirar el corpus.

> **Estado al 2026-09-11.** Esta puerta —la de lo irreversible— está **cerrada**: los
> cuatro ítems que la componían están hechos. El cuello de botella se desplazó, y ahora
> es **uno solo y nombrable: T-216, el actuador.**

### Antes de la captura definitiva — cambian el esquema o la forma del dato

1. ✅ **2026-09-09. Cardinalidad de `endpoint`** (§3.3c). Una línea en el generador. Sin esto, la
   granularidad B de Fase 5 nace rota.
2. ✅ **2026-09-09 / completado 2026-09-11. Atribución del 503** (§3.3b, R-4). `causa_error`
   cubre los tres 503 del motor; `flags_envoy` (`%RESPONSE_FLAGS%`, E-17b) cubre los que emite
   Envoy por su cuenta, cuando la app nunca respondió y no hay cabecera que copiar. **Las dos
   juntas particionan el 503**, y un 503 sin ninguna de las dos pasa a ser un defecto detectable
   del instrumento.
3. ✅ **2026-09-11. T-038 — repartir la presión.** Y medido resultó peor de lo que este
   documento lo describía: no era que `pricing-api` concentrara la señal, era que **la
   arquitectura A entera producía variable dependiente exactamente cero** durante 42 h. La causa
   era la topología, no la configuración: la cadena lineal entrega a `payments-api` 4,9× menos
   tráfico que el fan-out a `pricing-api`, con el mismo punto de operación declarado. Corregido
   subiendo la carga (2,2 → 6,0), no bajando el techo — el nodo tiene que entrar en su codo por
   trabajo real. Ver `06-fase5 §T-038`.
4. ✅ **2026-09-09. T-213 — ciclo semanal.** Sin él, las escalas «jornada» y «semana» de T-041 no
   existen en los datos.

### Después — construir el ground truth

5. ✅ **2026-09-11. T-210 — esquema de campaña de fallos**, redactado en el vocabulario actual
   (§3.2c). `banco-v2/tools/campanas/`: JSON Schema + validador con 10 casos, 7 negativos. Ver
   `03-fase2 §2.4b`.
6. **T-216 — endpoint de administración. ES EL CUELLO DE BOTELLA, y ahora está solo.** Con
   T-210 cerrada existe el lenguaje para declarar una campaña, pero **no hay quien la ejecute**:
   el validador lo dice en cada corrida («actuador `endpoint-admin` — T-216, sin construir»).
   Diseñado **una sola vez** sirve a la vez a *configuration drift* (Fase 4), a la rampa de
   `I(t)` (Fase 2 §2.2) y al control de escritura de Fase 8 §8.2 — el plan los trata como tres
   cosas y son la misma.
7. **T-215 — los primeros CRDs de Chaos Mesh** con comprobación dirigida, y la revisión de la
   tabla §3 de Fase 4 (§3.4). Es el actuador *alternativo*, y cuál de los dos se usa para cada
   mecanismo es una variable del experimento, no una propiedad del fallo (D-H) — por eso el
   descriptor de campaña los declara por separado.

### En paralelo — no bloquean a nadie

8. **T-024 y T-040** — arquitecturas C y D. Amplían el eje principal de la tesis, que hoy tiene
   dos puntos.
9. ✅ **2026-09-09. Job de ventaneo de Fase 5**, con el catálogo corregido por §3.3a.
   Granularidades A y **C** (§3.3d). Y desde el **2026-09-11** el panel **6.3** lo inspecciona:
   adecuación de muestreo, cobertura de NaN y comparativa entre datasets.
10. **Recalcular Fase 7 §3.4 y §3.5** sobre las 810 000 filas/día y sobre el presupuesto real
    sin Spark ni HDFS.

### Mantenimiento del plan

11. ✅ **2026-09-15** (salvo la cabecera de `03-fase2`, ya sincronizada). Sincronizar `BITÁCORA` §3 y §6 con la realidad, y la cabecera de versión de
    `03-fase2-…` (§3.1).
12. **T-021** — documentar la arquitectura Kubernetes al nivel de `Arch_Diagram.md`.

---

*Documento nuevo, v0.15.0. Las decisiones abiertas, los errores conocidos y las mejoras
propuestas están en `15-registro-abierto.md`.*
