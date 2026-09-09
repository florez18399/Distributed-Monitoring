# Registro abierto — decisiones, errores conocidos y mejoras propuestas

**Versión del plan:** 0.15.0 · **Fecha:** 2026-09-09
**Alcance:** banco v2 en ejecución. Todo lo listado aquí está **verificado contra el banco
corriendo**, no inferido del plan. Lo que no pude verificar está marcado como tal.

> Compañero de `14-evaluacion-por-fase.md`. Aquel evalúa y ordena el trabajo; éste es el
> registro de lo que está sin decidir, lo que está roto y lo que convendría cambiar.

---

## 1. Decisiones abiertas

Ordenadas por lo que bloquean. Ninguna está tomada; para varias hay una recomendación, que se
señala como tal.

### D-A · ¿Sigue haciendo falta el estado de salud `h_i(t)`?

**Bloquea:** T-206, T-207 (Fase 2 §2.1).

El plan diseñó la propagación en cascada como un estado `h_i(t)` en Redis que cada llamador
consulta. Mientras tanto el **mecanismo D** ya propaga fallo de forma causal y real: `edge-api`
acumuló 3 267 fallos de dependencia porque `pricing-api` de verdad rechazó esas peticiones.

La propagación real está resuelta. Lo que `h_i(t)` añadiría es propagación **declarada**:
degradar a un servicio sin que su dependencia falle de verdad.

**Recomendación: no implementarlo.** Si el fallo se inyecta con Chaos Mesh sobre el recurso, la
cascada emerge sola, y `h_i(t)` sería un segundo mecanismo redundante metido en el *hot path*
de cada petición — con el coste de latencia que el propio plan registra como riesgo. Decisión
del usuario, no mía.

### D-B · ¿El valle del ciclo diario es un problema de muestreo o una propiedad del fenómeno?

**Bloquea:** T-038, T-041, y el criterio de validez de ventanas de toda la Fase 5.

T-038 pide «p05 ≥ 20 filas por ventana en el servicio más pobre». De madrugada el banco entero
produce ~100 filas cada cinco minutos: **el criterio es inalcanzable en el valle por diseño**, y
un sistema real tampoco tiene tráfico de madrugada.

**Recomendación: es una propiedad del fenómeno.** Las ventanas de bajo tráfico son
precisamente donde los detectores producen falsos positivos; eliminarlas del dataset sería
quitarle al experimento su parte más informativa. Aplicar el criterio **condicionado a la fase
del ciclo** y reportar la adecuación de muestreo como covariable.

### D-C · Base de tiempo definitiva y ciclo semanal

**Bloquea:** T-213, T-041.

`TIME_ACCELERATION=300` (un día simulado = 2 h de reloj) está puesto pero **no decidido**. Y no
existe ciclo semanal: `DAILY_CURVE` es `% 24`. Sin ambas cosas, las escalas «jornada» y
«semana» del barrido de ventanas no existen en los datos.

Hay que fijar además la **razón ventana/periodo**, porque lo que importa no es la unidad
absoluta sino cuántas ventanas caben en un ciclo.

### D-D · Cuántas arquitecturas, y simultáneas o secuenciales

**Bloquea:** H6, T-024, T-040, y el eje principal de la tesis.

Hoy hay **2 de 4**. Con dos puntos no se distingue una tendencia de una diferencia — es la
advertencia que el propio plan hace en Fase 7 §3.5 y que hoy se aplica a sí misma.

La sección §3.5 razonaba la imposibilidad de desplegarlas a la vez sobre un presupuesto que
**incluía Spark y HDFS, retirados el 2026-08-26**. Con dos arquitecturas el host va al 61 % de
memoria. **Hay que recalcular con `capacidad.py` antes de aceptar el despliegue secuencial**,
que arrastra una amenaza directa a la validez interna.

### D-E · Diferenciación por endpoint (riesgo R-1)

**Bloquea:** granularidad B de Fase 5, y *partial failure por endpoint* de Fase 4.

Hoy todos los endpoints de un nodo comparten la misma distribución de `carga`. Aunque se
inyecte un fallo en un endpoint concreto, **no hay señal de fondo que lo diferencie**.
`HTTPChaos` resuelve la inyección; la diferenciación del coste sigue sin decidir.

### D-F · Prometheus: decidido que entra, sin desplegar

**Bloquea:** panel 6.1 (saturación por pod), y el cruce de métricas de recurso con trazas.

La saturación de CPU/memoria por pod **no está en ninguna traza** y es justo lo que el
mecanismo de contención produce. Se decidió que Prometheus entra con configuración dinámica
(`kubernetes_sd_configs`, que los *labels* actuales ya soportan). No está desplegado.

Arrastra **R-3** sin resolver: el `id_recurso` de la traza es `pricing-api-1` y el *label* del
pod es `pricing-api`. Si no se reconcilian, el *join* falla **en silencio**.

### D-G · Niveles del horizonte de entrenamiento

**Bloquea:** Fase 7 §3.4, OE 1.2.3.

Los tres niveles (corto/medio/largo) están sin fijar, y las cifras sobre las que se calcularían
**están desfasadas ×3**: el plan usa ~274 000 filas/día y el banco produce ~810 000.

### D-H · Mecanismo de *fail-slow gradual*: de terceros o nativo

**Bloquea:** T-215.

El plan lo especifica con `StressChaos` y `stress-ng --cpu-load` creciente. Con el motor actual
hay una alternativa: rampar `carga.media` por el endpoint de administración, lo que produce la
rampa **desde dentro del servicio** en vez de desde un proceso vecino. Son fenómenos
distintos —contención externa contra trabajo propio creciente— y probablemente valga la pena
tener los dos, pero hay que decidirlo explícitamente.

### D-I · Presupuesto total por arquitectura y aislamiento de red

**Bloquea:** B1, T-019.

Se acordó «cada arquitectura con un presupuesto total», sin implementar. Y la `NetworkPolicy`
que haría el aislamiento equivalente a las redes Docker del v1 no existe: **hoy una
arquitectura alcanza por red a otra**.

### D-J · Tabla propia para los resultados de Fase 7

**Bloquea:** panel 6.4.

**Recomendación: `banco.resultados` en ClickHouse**, por el mismo argumento que cerró T-CD6 —
coste marginal cero y evita un cuarto formato de intercambio.

### D-K · GPU

La RTX 3060 sigue **sin conectar**. Ninguna estimación de tiempo de entrenamiento de Fase 7
está validada empíricamente. El bloque de medición ya está implementado en `banco-metrics` y
empieza a reportar solo en cuanto exista el driver.

---

## 2. Errores conocidos

### 2.1 Defectos que contaminan el dato

| # | defecto | evidencia | gravedad |
|---|---|---|---|
| **E-1** | **Cardinalidad de `endpoint` sin acotar.** El path malformado del generador lleva un UUID nuevo cada vez | **9 196 de 9 212** endpoints distintos son basura; los reales son **16**. Además `endpoint` es `LowCardinality(String)`, donde esa cardinalidad estorba | **Alta** — rompe la granularidad B de Fase 5 |
| **E-2** | **Los tres `503` son indistinguibles en la traza.** Shedding, deadline y fallo de dependencia producen el mismo código, y la traza no lleva columna que los separe | Los contadores existen en `/api/estado` pero no viajan. `pricing-api`: 3 439 rechazadas, 0 deadlines — invisible desde la traza | **Alta** — el estadístico «tasa de timeout/omission» de Fase 5 no es calculable, y el *ground truth* de Fase 4 queda ambiguo (R-4) |
| **E-3** | **El catálogo de estadísticos de Fase 5 no ve la falla gris.** Define error como `status_response >= 500`; el mecanismo D responde `200` | 3 266 degradaciones (`200 · 30 B`) se etiquetarían como sanas. Y son **más rápidas** que las sanas: p95 239 ms contra 1 258 | **Alta** — sesga la variable dependiente del experimento |
| **E-4** | Dos columnas muertas | `query_params` es `NULL` en 2 565 153 de 2 565 153 filas; `tipo_operacion` tiene **un** valor (`GET`) | Baja — ningún estadístico puede apoyarse en ellas |

### 2.2 Defectos operativos

| # | defecto | evidencia | gravedad |
|---|---|---|---|
| **E-5** | **`broker-0` opera pegado a su techo y muere por OOM periódicamente** | arq-a: **612 Mi de un límite de 656 Mi (93 %), 25 reinicios**, último `OOMKilled` el 2026-09-09 02:23. arq-b: 600 Mi (91 %), 5 reinicios. **Es el patrón de T-031 otra vez**, y el límite se puso a ojo: **T-K1 sigue abierta** | **Alta** — hoy no se ve hueco en el corpus (Kafka retiene, Fluent Bit reintenta), pero es cuestión de que coincida con un pico |
| **E-6** | **`hostPath` absoluto en `40-gateway-observabilidad.yaml`**: el repositorio no puede moverse de sitio sin romper el clúster | Mordió hoy al reestructurar: el montaje apuntaba a `…/k8s/arquitecturas`, que pasó a `…/banco-v2/k8s/arquitecturas`. Corregido y verificado con un `rollout restart` | Media — corregido, pero la fragilidad sigue |
| **E-7** | **`fs.inotify.max_user_instances = 128`** (valor por defecto del host) | Fluent Bit entra en bucle de reinicio durante los *rollouts* cuando coexisten pods viejos y nuevos: `Too many open files`. Los *sidecars* acumulan 1–3 reinicios. **Requiere root para subirlo** | Media — molesta con 2 arquitecturas; con 4 será bloqueante |
| **E-8** | `main-api-gateway` (límite 64 Mi) muere por OOM si se usa como generador de carga | Comprobado con 120 `curl` concurrentes desde dentro. Usar `port-forward` desde el host | Baja — conocida, con rodeo |
| **E-9** | **Sesgo entre pods de `metrics-server`** | **9 s medidos** entre las lecturas de dos pods, con `--metric-resolution=15s` y sin historia. Cota inferior sobre el ancho de ventana W (R-2) | Media — argumento adicional a favor de D-F |

### 2.3 Defectos del propio instrumento de verificación

| # | defecto | evidencia |
|---|---|---|
| **E-10** | **`verificar-e2e.sh` imprime saltos/transacción sobre una ventana de 15 minutos.** En el valle del ciclo esa ventana no da para un cociente estable | Hoy imprimió `a=1,86` cuando el corpus completo da **1,73**. La **aserción** es robusta (solo exige que b − a ≥ 1,00); el **número impreso** no es citable. Es la tercera vez que aparece esta clase de defecto — un fallo por escasez de datos indistinguible de un fallo real |

### 2.4 Deuda documental

| # | defecto |
|---|---|
| **E-11** | `ESTADO-ACTUAL` §3 y §6 están rancios: §3 lista tareas de Trino, HDFS y `stream-writer.py`, retirados el 2026-08-26; §6 dice que la Fase 4 está bloqueada y da 12/30 en Fase 3. Ambas **contradicen al §1 del mismo fichero** |
| **E-12** | `03-fase2-…` declara «Versión del plan: 0.8.0» mientras el resto va por 0.14.0 |
| **E-13** | Los «Diagnóstico actual» de Fase 2, Fase 4 y Fase 5 describen el banco v1. En Fase 4 las **cuatro** afirmaciones del bloque son falsas hoy |
| **E-14** | El checklist de Fase 6 versiona los dashboards en `monitoring/grafana/dashboards/`, que es ruta del banco v1 y hoy vive bajo `banco-v1/`. El v2 necesita la suya |
| **E-15** | Fase 7 §3.5 razona sobre `INFRA_POR_ZONA = 2 048 Mi` = «Kafka, Spark y DataNode» por arquitectura. **Spark y HDFS no existen.** Toda su tabla de opciones está evaluada sobre una premisa retirada |

---

## 3. Mejoras propuestas

### 3.1 Baratas, y hay que hacerlas antes de la captura definitiva

1. **Acotar el path malformado** a un conjunto fijo de tres o cuatro rutas inválidas (E-1). Una
   línea en `traffic_generator.py`. Después de capturar, arreglarlo obliga a tirar el corpus.
2. **Atribuir el `503` en la traza** (E-2). El *shedding* ya emite `X-Shed`; basta con emitir
   una cabecera análoga en deadline y en fallo de dependencia, y que Envoy la registre. Coste
   bajo ahora, alto después: es cambio de esquema.
3. **Añadir un estadístico de degradación** al catálogo del Eje 2 de Fase 5 (E-3) — dispersión
   de `resp_body_size`, o tasa de respuestas por debajo de un umbral de tamaño — y trazarlo
   explícitamente al mecanismo D, como el propio Eje 2 exige de cada estadístico.
4. **Dimensionar Kafka de verdad** (E-5, T-K1). El límite actual está puesto a ojo y el
   contenedor vive al 93 % de él.

### 3.2 Estructurales

5. **Sustituir el `hostPath` absoluto por un ConfigMap generado en el despliegue** (E-6).
   `desplegar.sh` ya lee los manifiestos; crear el ConfigMap desde ahí desacopla el clúster de
   la ruta del repositorio, y de paso hace el despliegue reproducible en otra máquina.
6. **Un solo endpoint de administración**, diseñado una vez para servir a tres sitios:
   *configuration drift* (Fase 4, T-216), la rampa de `I(t)` (Fase 2 §2.2) y el control de
   escritura de Fase 8 §8.2. El plan los trata hoy como tres cosas distintas y son la misma.
7. **Persistir los contadores de `/api/estado` como serie**, no solo como sonda puntual. Son la
   única fuente que distingue los tres `503`, y hoy se pierden entre lecturas.
8. **Ventanas del corpus completo en `verificar-e2e.sh`** (E-10), o intervalo de confianza en
   los números que imprime. Ya se hizo con la comprobación de 4xx por esta misma razón.

### 3.3 De método

9. **Empezar el ventaneo de Fase 5 ya, con granularidades A y C.** La C **no está bloqueada**,
   al contrario de lo que dice `ESTADO-ACTUAL` §1: las cuatro aristas internas de la
   arquitectura B son recuperables hoy de `(id_consumer, id_recurso)`. Lo que A1 añadiría es la
   arista externa→entrada, no las internas.
10. **Recalcular Fase 7 §3.4 y §3.5** sobre las 810 000 filas/día reales y sobre el presupuesto
    sin Spark ni HDFS (E-15, D-G, D-D). Hay un riesgo metodológico concreto: aceptar despliegue
    secuencial —con la amenaza a la validez interna que arrastra— por una restricción de RAM
    que puede haberse disuelto sola.
11. **Distinguir explícitamente las dos fallas grises.** La del mecanismo D (el llamador
    responde 200 con cuerpo degradado) ya existe; la que Fase 4 describe (`/api/health` en `UP`
    mientras las rutas se degradan) no. Son fenómenos distintos y merecen nombres distintos en
    la taxonomía.
12. **Redefinir la anomalía de forma (*shapelet*) contra una línea base ya bimodal.** El
    *shedding* produce p50 ~100 ms y p95 ~1 500 ms en operación **normal**. La especificación
    actual («alterar la distribución a bimodal») describe algo que el banco sano ya hace.

---

## 4. Lo que este registro no cubre

- **No se auditó `banco-v1/`.** Está congelado; sus defectos conocidos (SIGTERM en las 12
  imágenes `zoneN-*-app`) siguen registrados en `ESTADO-ACTUAL` §8 y no se han revisado.
- **No se midió el consumo bajo campaña** (T-204, T-014, T-033): todas las cifras de recursos
  de este documento son de régimen normal. Un `requests` derivado del reposo es una cota
  inferior, no un dimensionamiento — es la lección de T-031, y sigue sin aplicarse a la malla.
- **El factor 0,43** que se usó para recalibrar `MAX_EN_VUELO` en los ocho nodos es **una sola
  medida, extrapolada**. Los otros siete nodos no se barrieron (resto de T-214).

---

*Documento nuevo, v0.15.0.*
