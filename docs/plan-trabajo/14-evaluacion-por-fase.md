# Evaluación por fase y relectura del plan contra el banco real

**Versión del plan:** 0.15.0 · **Fecha:** 2026-09-09
**Método:** cada afirmación se contrastó contra el banco **en ejecución**, no contra el plan.
Corpus de referencia: 2 565 153 filas, tres días de captura continua sin intervención.

> Este documento hace dos cosas distintas. La primera mitad **evalúa** el avance de cada fase.
> La segunda **relee** las fases pendientes buscando lo que los cambios al banco han dejado
> obsoleto, ambiguo o contradictorio. Lo segundo importa más que lo primero: un plan que
> describe un banco que ya no existe es peor que un plan incompleto, porque no se nota.

---

## 1. Cuadro de avance

| fase | avance | veredicto |
|---|---|---|
| 1 — Comprensión arquitectónica | **18/18** | ✅ cerrada. El banco que audita es hoy `banco-v1/`, congelado |
| 2 — Comportamientos dinámicos | **~36 %** | ▶️ el motor existe (T-208); faltan cascada declarada, NHPP, campañas y ciclo semanal |
| 3 — Arquitecturas declarativas | **~58 %** | ▶️ 2 de 4 arquitecturas; el mecanismo declarativo funciona y está probado |
| 4 — Taxonomía de fallos | **~20 %** | ▶️ desbloqueada. Seis mecanismos vivos, pero ninguno **inyectado**: son el régimen normal |
| 5 — Series temporales | **~23 %** | ⬜ decisiones tomadas, destino creado, **cero código** |
| 6 — Dashboards | **~10 %** | 🟢 desbloqueada, sin empezar |
| 7 — Metodología experimental | **0/11** | ⛔ GPU sin conectar; los números de volumen del plan están desfasados ×3 |
| 8 — Interfaz de control | **0/7** | ⬜ al final del orden |
| Capa de datos (T-CD1…9) | **9/9** | ✅ cerrada. ClickHouse elegido por medición |

El banco está **más maduro de lo que el plan refleja** en Fases 2–4, y **menos** de lo que
las cifras de Fase 7 suponen.

---

## 2. Fase por fase

### Fase 1 — cerrada, y su objeto de estudio se movió

Los 18 ítems están cerrados. Su valor hoy es documental: describe el banco v1, que tras la
reestructuración vive en `banco-v1/`. **Todas las rutas citadas en sus artefactos
(`zona-deploy/…`, `tests/mock-client/…`) hay que leerlas con el prefijo `banco-v1/`.**

### Fase 2 — el motor existe; la dinámica declarada, no

Lo entregado es sustancial y no estaba planeado así: **T-208 sustituyó el modelo de escenarios
por un motor de trabajo real**. Eso cierra la deuda conceptual más grande de la fase.

Lo que falta es la mitad **declarativa**: hoy el banco produce dinámica *emergente* (la carga
varía, el error nace de la cola contra el umbral) pero no hay forma de **declarar** una
campaña — «este servicio, en esta ventana, con esta intensidad». Sin eso no hay *ground truth*
y sin *ground truth* la Fase 5 no puede etiquetar y la Fase 7 no puede evaluar.

| tarea | estado |
|---|---|
| T-201/202/203 instrumentación | ✅ |
| **T-208** motor de trabajo por recurso | ✅ 2026-09-05 |
| T-211 retirar `scenario` / aceptar campaña | 🟡 mitad: `scenario` retirado, campaña no |
| T-214 calibrar el punto de operación | 🟡 primera pasada; falta repartir la presión |
| T-204/205 pico bajo campaña, regla de validez | ⬜ dependen de §2.4 |
| T-206/207 salud `h_i(t)` y su propagación | ⬜ **y hay que replantearlas** (§3.2) |
| T-209 NHPP explícito | ⬜ |
| T-210 esquema de campaña + validador | ⬜ **es el cuello de botella de la fase** |
| T-212 prueba de integración | ⬜ |
| T-213 ciclo semanal y base de tiempo | ⬜ |

### Fase 3 — el mecanismo declarativo está probado; faltan arquitecturas

Lo importante de esta fase ya funciona: **una arquitectura se declara en JSON y se despliega
sin tocar código**. Se probó dos veces con topologías genuinamente distintas (A cadena lineal,
B fan-out/fan-in con estado compartido), y el vector de complejidad las separa.

Falta ancho de eje: **2 arquitecturas de las 4 objetivo**. Con dos puntos no se distingue una
tendencia de una diferencia — es la advertencia que el propio plan hace en Fase 7 §3.5 y hoy
se aplica a sí misma. `T-024` (C) es prerrequisito de `T-040` (D): la arista `async-queue` es
todavía un `SystemExit` en el traductor.

También sigue abierto **T-021** (documentar la arquitectura Kubernetes al nivel de detalle de
`Arch_Diagram.md`), y la reestructuración de este repositorio lo vuelve más urgente, no menos.

### Fase 4 — desbloqueada, con una confusión de fondo que hay que deshacer

Chaos Mesh está instalado y medido (75 Mi, no los 500 supuestos). La fase dejó de estar
bloqueada el 2026-08-31.

**Pero hay una confusión que el plan todavía no distingue:** los seis mecanismos de error que
implementamos **no son fallos inyectados**. Son el *régimen normal* del banco — la línea base
sobre la que un fallo tendrá que destacar. Un shedding a 0,8 % en el pico del ciclo no es una
anomalía: es el comportamiento sano de un sistema con contrapresión.

Fase 4 empieza cuando algo **se declara** y **se inyecta** contra esa línea base. Hoy no hay
ni un solo CRD de Chaos Mesh aplicado. El avance real de la fase es su desbloqueo, no su
ejecución.

### Fase 5 — todas las decisiones tomadas, cero código

Las tres decisiones de diseño están cerradas (granularidad, estadísticos, estructura), el
destino existe (`banco.series`, `banco.datasets`) y el motor calcula los estadísticos nativos
en 280 ms sobre medio millón de filas. **No existe ni una línea del job de ventaneo.**

Es la fase con mejor relación entre lo decidido y lo pendiente: el trabajo que queda es
ejecución, no diseño. Pero arrastra cuatro inconsistencias serias con el banco actual (§3.3).

### Fase 6 — desbloqueada y sin empezar

Un solo datasource (ClickHouse) cubre 6.1–6.3. Lo único abierto de diseño es si 6.4 necesita
su propia tabla (recomendado: `banco.resultados`, mismo argumento que cerró T-CD6).

Dos notas de la relectura: el checklist apunta los dashboards a `monitoring/grafana/dashboards/`,
que es **ruta del banco v1** y hoy vive en `banco-v1/`; y la saturación de CPU/memoria por pod
—que 6.1 necesita— **no está en ninguna traza**, lo que hace de Prometheus una dependencia
real y no una opción.

### Fase 7 — sus números de partida están desfasados

Cero de once. Y peor: **las cifras sobre las que se calcularían los horizontes de
entrenamiento están mal por un factor de tres** (§3.1).

### Fase 8 — sin empezar, pero con un atajo nuevo

Su §8.2 («control de comportamientos dinámicos», escritura) y la tarea T-216 («endpoint de
administración para *configuration drift*») **son el mismo mecanismo visto desde dos lados**:
un endpoint que cambia `carga.media`, `umbral.en_vuelo` o `deadline_ms` en caliente sirve a la
vez para inyectar deriva y para que la interfaz controle el banco. Conviene diseñarlo una sola
vez.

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

**~810 000 filas/día**, notablemente estable. Los tres niveles de horizonte (corto/medio/largo)
tienen que recalcularse sobre esta cifra, y el nivel «largo» pasa a ser alcanzable en días, no
en meses. La proyección de «~186 días hasta llenar el disco» quedó obsoleta dos veces.

**La versión del plan derivó.** `03-fase2-…` declara «Versión del plan: 0.8.0» en su cabecera
y en su pie mientras el resto del plan va por 0.14.0.

**`ESTADO-ACTUAL` §3 y §6 están rancios.** §3 («qué queda inmediatamente») todavía lista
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

### Antes de la captura definitiva — cambian el esquema o la forma del dato

1. **Cardinalidad de `endpoint`** (§3.3c). Una línea en el generador. Sin esto, la
   granularidad B de Fase 5 nace rota.
2. **Atribución del 503** (§3.3b, R-4). Que la traza distinga shedding de deadline de fallo de
   dependencia. Es una cabecera que Envoy ya puede registrar; el coste es bajo ahora y alto
   después.
3. **T-038 — repartir la presión.** Hoy `pricing-api` concentra el 100 % del error y los otros
   siete tienen cero. Un banco donde una sola columna lleva toda la señal no discrimina entre
   modelos. Incluye fijar el criterio de muestreo condicionado al ciclo (§3.3f).
4. **T-213 — ciclo semanal.** Sin él, las escalas «jornada» y «semana» de T-041 no existen en
   los datos.

### Después — construir el ground truth

5. **T-210 — esquema de campaña de fallos**, redactado en el vocabulario actual (§3.2c). Es el
   cuello de botella real: sin campañas declaradas no hay etiquetas, y sin etiquetas las
   Fases 5, 6 y 7 no pueden cerrar.
6. **T-215 — los primeros CRDs de Chaos Mesh** con comprobación dirigida, y la revisión de la
   tabla §3 de Fase 4 (§3.4).
7. **T-216 — endpoint de administración**, diseñado **una sola vez** para servir a la vez a
   *configuration drift* (Fase 4), a la rampa de `I(t)` (Fase 2 §2.2) y al control de escritura
   de Fase 8 §8.2.

### En paralelo — no bloquean a nadie

8. **T-024 y T-040** — arquitecturas C y D. Amplían el eje principal de la tesis, que hoy tiene
   dos puntos.
9. **Job de ventaneo de Fase 5**, con el catálogo corregido por §3.3a. Puede empezar sobre el
   corpus actual con granularidades A y **C** (§3.3d), sin esperar a nada.
10. **Recalcular Fase 7 §3.4 y §3.5** sobre las 810 000 filas/día y sobre el presupuesto real
    sin Spark ni HDFS.

### Mantenimiento del plan

11. Sincronizar `ESTADO-ACTUAL` §3 y §6 con la realidad, y la cabecera de versión de
    `03-fase2-…` (§3.1).
12. **T-021** — documentar la arquitectura Kubernetes al nivel de `Arch_Diagram.md`.

---

*Documento nuevo, v0.15.0. Las decisiones abiertas, los errores conocidos y las mejoras
propuestas están en `15-registro-abierto.md`.*
