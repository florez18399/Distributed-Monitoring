# Changelog archivado — versiones 0.1.0 a 0.17.0 (2026-08-15 a 2026-09-11)

> **Esto no describe el plan vigente.** Es el tramo del `CHANGELOG.md` que cubre la era del
> **banco v1** (Compose, HDFS/Hive/Trino/Spark) y su migración a `banco-v2` (k3s + ClickHouse),
> archivado el 2026-10-24 para que el changelog vivo quepa en una lectura. Las rutas sin prefijo
> que aparezcan aquí se leen como `banco-v1/`. El changelog vigente arranca en **0.18.0**.

## [0.17.0] - 2026-09-11 (segunda sesión del día)

### Añadido — T-210, el descriptor de campaña de fallos
- `banco-v2/tools/campanas/`: **JSON Schema** (draft 2020-12) + **validador** con
  **10 casos de prueba, 7 de ellos negativos**. Cierra T-210, que era el cuello de botella
  declarado de Fase 2. Reescrito entero en el vocabulario del v2: el descriptor de
  `03-fase2 §2.4` hablaba v1 (`zone`, `service`, `fault`) y **ninguno de esos tres términos
  existe hoy**.
- Cinco decisiones lo separan del boceto: una campaña es **declaración de *ground truth***, no
  configuración; `base_tiempo` es obligatorio; el vocabulario de mecanismos es **cerrado** y
  trazable al motor; el **actuador se declara aparte** del mecanismo (D-H); y la etiqueta
  `normal` declara el **control negativo** sin el cual no hay tasa de falsos positivos.
- La regla que solo el validador puede comprobar: **el solape no es un error** —§2.4 se titula
  «escenarios mixtos *simultáneos*»— pero **dos etiquetas distintas sobre el mismo objetivo al
  mismo tiempo sí**, porque la ventana común deja de tener *ground truth*.

### Añadido — Fase 6, panel 6.3
- `banco-v2/k8s/paneles/6.3-series-fase5.json`, **16 paneles**. No es un dashboard operativo:
  es un **inspector de dataset**. 6.1 mira el banco en vivo; 6.3 mira `banco.series`, que es lo
  que consumirán los modelos de Fase 7.
- Las 18 consultas verificadas contra ClickHouse **antes** de desplegar.
- Tres paneles que ningún dashboard operativo tendría: adecuación de muestreo con la línea de
  T-038 en 20, **cobertura de NaN**, y la comparativa entre datasets.

### Corregido — el punto de operación de `arq-a` (T-038 / T-214)
- **La arquitectura A producía variable dependiente exactamente cero.** Durante 42 h de corpus
  limpio, sus cuatro columnas dieron `shed`, `deadline`, `dependencia` y `degradado` en 0.
  Comparar detectores entre A y B era comparar *«detectar algo»* contra *«detectar nada»*.
- **La causa era la topología, no la configuración.** `payments-api` está declarado como gemelo
  de `pricing-api`, pero la cadena lineal tiene atrición (`0,4 × 0,5`) y le entrega **4,9× menos
  tráfico**. Cociente `concurrencia_pico / en_vuelo`: `pricing` 0,63 (shedding 1,135 %),
  `payments` **0,072**.
- Bajar `en_vuelo` no podía arreglarlo — igualar el cociente exigía `en_vuelo = 0,57`. Sube la
  **carga** (2,2 → 6,0) y baja el techo a 3: el nodo entra en su codo **por trabajo real**, que
  es el requisito no negociable de Fase 4 §0.

### Añadido — E-17b, `flags_envoy`
- La **20ª columna**. `causa_error` sale de una cabecera que emite la app; si la app **nunca
  respondió**, no hay cabecera. `%RESPONSE_FLAGS%` cubre ese hueco. Las dos juntas
  **particionan el 503**, y uno sin ninguna pasa a ser un defecto detectable del instrumento.

### Corregido — tres defectos del instrumento, encontrados al desplegar
- **E-18.** `desplegar.sh` sin argumentos desplegaba **solo `arq-a`** (`arqs=(a)`). Dos
  arquitecturas en revisiones distintas del mismo chart son dos instrumentos midiendo el mismo
  experimento — misma clase que E-17, pero en la **variable independiente** de la tesis.
- **E-19.** Un cambio del ConfigMap de Envoy **no reiniciaba los pods**: kubelet actualiza el
  fichero y Envoy solo lee su configuración al arrancar. El despliegue decía `unchanged`, el
  ConfigMap tenía el campo nuevo y las trazas no. Resuelto con anotación `checksum/envoy`.
- **E-20.** Y la comprobación que escribí para cazar E-18 estaba **mal**: el ConfigMap se
  renderiza por arquitectura, así que su hash difiere por construcción. Sustituida por la
  invariante real — que las dos arquitecturas escriban **el mismo esquema de traza**.

### Corregido — en el propio validador
- Trató `TIME_ACCELERATION` como cociente adimensional cuando `traffic_generator.py:504` la
  define como **«segundos de reloj por hora simulada»**: error de factor **6,25**. Queda escrito
  en el código, porque el instrumento que iba a impedir esa ambigüedad cayó en ella.

### Verificación
- `verificar-e2e.sh`: 52 → **63 comprobaciones**, sección 10 nueva. Incluye la que habría cazado
  el hallazgo de hoy: *cada arquitectura produce variable dependiente*.

## [0.16.1] - 2026-09-11

### Verificado — 42 h de operación continua tras las correcciones
- **Cero reinicios** en los 16 pods de la malla. `broker-0` plano en **451–453 Mi de 656** en
  las dos arquitecturas (era 612 Mi con 25 `OOMKilled`): la causa raíz de E-5 era la correcta.
- **El ciclo semanal está en el corpus** tras 6 semanas simuladas: sábado 15 681 y domingo
  12 281 filas por día simulado, contra ~33 900 los laborables.

### Encontrado — la tasa de error co-varía con el ciclo semanal
- `tasa_shed` cae a **cero exacto** sábado y domingo, y decrece de lunes (0,368 %) a viernes
  (0,093 %). No está declarada: el error es la cola de la carga contra el umbral, y el fin de
  semana no llega a saturar. **La fase del ciclo semanal pasa a ser covariable de diseño de
  campaña** — durante 2 de cada 7 días simulados la variable dependiente es idénticamente cero.
- **Dos `503` que el motor no produjo** en 1,17 M de filas: cuerpo de 95 bytes frente a los 43
  del *shedding*. Son el *local reply* de Envoy cuando el upstream no contesta. Propuesta:
  `%RESPONSE_FLAGS%` en el log de acceso — pero junto al siguiente reinicio planificado, para no
  abrir una segunda frontera en el corpus.

### Corregido — el mismo defecto de ventana, por cuarta vez
- `verificar-e2e.sh` medía sobre 20 min y 1 h magnitudes que **solo existen en la fase activa
  del ciclo**: E-2 y E-3 fallaban en el valle sin que nada estuviera roto. Ahora el script
  declara `VENTANA_CICLO = 24 HOUR` con la regla escrita arriba y la aplica a **once**
  comprobaciones. **49 OK, 0 fallos**, y los números impresos son citables.

### Añadido — Grafana con URL fija, y una sola puerta hacia fuera
- **`k8s/base/45-ingress.yaml`**: `http://localhost/grafana/` (y `http://192.168.40.100/grafana/`
  desde la red local). Traefik llevaba 18 días corriendo sin una sola regla declarada.
- **Se publica Grafana y nada más.** Publicar `main-api-gateway` —que ya resuelve
  `/grafana/`— habría expuesto también `/arq-a/` y `/arq-b/`, y **cualquier petición que llegue a
  un Envoy escribe una fila en `banco.trazas`**: no sería un problema de seguridad sino
  contaminación del corpus sin constancia. Tres comprobaciones nuevas lo vigilan en las dos
  direcciones. **52 OK, 0 fallos.**
- `GF_SERVER_ROOT_URL` corregido: apuntaba a `localhost:81`, donde en el host no escucha nadie.
- **`k8s/scripts/abrir-grafana.sh`** se conserva como plan B — un túnel no depende de Traefik.

## [0.16.0] - 2026-09-09

### Corregido — ocho defectos del banco, con su causa raíz
- **E-1** cardinalidad de `endpoint`: el path malformado se sortea de un conjunto fijo de cuatro
  rutas. Eran **9 196 de 9 212** valores basura sobre una columna `LowCardinality`.
- **E-2** los tres `503` ya son distinguibles: columna **`causa_error`** (19ª de `banco.trazas`),
  emitida por el motor como `X-Causa` y registrada por Envoy.
- **E-3** el catálogo del Eje 2 ve la falla gris: `tasa_degradado` y `resp_bytes_cv` —la segunda
  funciona **sin cabecera**, sobre el corpus ya capturado.
- **E-4** dos columnas muertas resucitadas: `POST /checkout` con cuerpo y *query string* en el
  listado. `tipo_operacion` pasa de 1 valor a 2 y `query_params` deja de ser `NULL` al 100 %.
- **E-5** `broker-0`. **La causa raíz no era el límite del contenedor:**
  `kafka-server-start.sh:29` arranca la JVM con `-Xmx1G -Xms1G` si `KAFKA_HEAP_OPTS` no está
  puesta — heap declarado **1,56× el cgroup de 656 Mi**. Fijado a `-Xmx320m`. Medido después:
  **506 Mi (77 %)** contra 612 (93 %) y 25 `OOMKilled`.
- **E-6** el `hostPath` absoluto desaparece: `desplegar.sh` genera el ConfigMap
  `arquitecturas-manifiestos`. El clúster deja de saber dónde está el repositorio.
- **E-10** `verificar-e2e.sh` calcula saltos/transacción sobre 24 h y publica el `n` que lo
  sostiene: `a=1,73 b=3,96 sobre 279 716 transacciones/24h`.
- `helm` no heredaba el kubeconfig de k3s y abortaba **después** de aplicar el piso global.

### Añadido — Fase 5 arranca
- **`tools/ventaneo/`**: `catalogo.py` (19 estadísticos, cada uno trazado al mecanismo de Fase 4
  que lo justifica) y `ventanear.py`, parametrizado en los tres ejes. Ventanas solapadas sin
  autojoin (`ARRAY JOIN range(W/s)`), idempotente por `dataset_id`.
- Ocho datasets catalogados, **124 716 filas** en `banco.series`. Granularidades A y C.
- Granularidad C: normalizar el exterior es obligatorio (E-16). Normalizada, reproduce **las 11
  aristas de los manifiestos**.

### Añadido — Fase 6 tiene su primer panel
- **`tools/paneles/generar-paneles.py`** → `k8s/paneles/6.1-vista-general.json`, provisionado en
  **solo lectura**. Trece paneles: golden signals con p50/p95/p99 y 5xx/4xx separados, más la
  **causa del error** apilada por mecanismo y la **falla gris** por caída del p05 del tamaño de
  respuesta. Verificado por `/api/ds/query`, no por inspección.

### Decidido — implementadas las respuestas del usuario al registro abierto
- **D-C**: `TIME_ACCELERATION = 150` (día = 1 h de reloj, semana = 7 h) y **ciclo semanal**. El
  fin de semana tiene curva propia, no es el laborable escalado: arranca más tarde, pierde el
  pico de mediodía y su máximo se desplaza a las 18 h.
- **D-A**: `h_i(t)` no se implementa.
- **D-B**: el criterio de muestreo va condicionado a la fase del ciclo — y ahora hay medición
  que lo respalda (ver abajo).

### Medido — y refuta una tarea del plan
- **T-038 no hace falta como está escrita.** Global, el criterio «p05 ≥ 20» falla en 5 de 6
  casos del barrido; **condicionado a la fase del ciclo se cumple en la fase activa en 5 de 6**
  (arq-a W=300 s: p05 = 39; arq-b W=60 s: 76). Lo que falla es el valle, por diseño. Subir la
  tasa de tráfico sería contraproducente: el valle es donde los detectores producen falsos
  positivos.
- **La cota inferior depende de la topología**, confirmado: a igual ventana, el servicio más
  pobre de arq-b tiene 3–5× las filas del de arq-a.

### Encontrado, no corregido
- **E-16** `source_service` tiene **215 955 valores distintos de 215 961**: lleva el id de sesión.
  Mitigado en el ventaneo, la columna sigue así en la traza.
- **E-17** el corpus tiene una **discontinuidad estructural** el 2026-09-09: cinco columnas
  cambian de régimen. Ningún dataset de Fase 5 debe cruzar esa frontera.
- **E-7** `fs.inotify.max_user_instances = 128`: arreglo escrito (`preparar-host.sh`), requiere
  `sudo`. Las imágenes nuevas tampoco están importadas al containerd de k3s por lo mismo.

## [0.15.0] - 2026-09-09

### Añadido — el repositorio se parte en dos bancos
- **`banco-v1/`** (congelado, Docker Compose) y **`banco-v2/`** (activo, Kubernetes). `docs/` es
  común. El motor `generic-app` **sale del árbol de la v1**: vivía en
  `zona-deploy/server-mesh/apps/`, que es infraestructura de un banco retirado.
- **`README.md`** nuevo en la raíz, del banco v2.
- **`14-evaluacion-por-fase.md`** — avance de las 8 fases y **relectura del plan contra el banco
  en ejecución**.
- **`15-registro-abierto.md`** — 11 decisiones abiertas, 15 errores conocidos, 12 mejoras.

### Medido — tres días de captura continua sin intervención
- **~810 000 filas/día** y ~284 000 transacciones/día, estable en tres días completos. El plan
  asumía ~274 000 en Fase 7 §3.4: **los horizontes de entrenamiento están desfasados ×3**.
- Saltos/transacción sobre el corpus completo: **a = 1,73** (predicho 1,736) y **b = 3,96**
  (predicho 4,000) — error de −0,3 % y −0,9 % sobre medio millón de transacciones.
- El error de línea base **nace del ciclo**: 0 % en el valle, **0,81 %** en el pico. Y `edge-api`
  acumuló **3 267 respuestas `200` degradadas** — la falla gris del mecanismo D, viva en el
  corpus, y **más rápida** que las sanas (p95 239 ms contra 1 258).
- `verificar-e2e.sh` desde la ruta nueva: **39 comprobaciones, 0 fallos**.

### Corregido
- **`hostPath` absoluto** en `40-gateway-observabilidad.yaml`: la reestructuración lo rompía.
  Corregido y verificado con un `rollout restart` del generador.
- **`BITÁCORA` §3 y §6**, que contradecían al §1 del mismo fichero. §6 recalculado; §3
  marcada como histórica.
- **`BITÁCORA` §1**: la granularidad C de Fase 5 **no está bloqueada por A1**. Las cuatro
  aristas internas de B son recuperables hoy de `(id_consumer, id_recurso)`.
- Cabecera de versión de `03-fase2-…`, que iba por 0.8.0.

### Encontrado, no corregido
- **La cardinalidad de `endpoint` está sin acotar**: 9 196 de 9 212 valores distintos son paths
  malformados irrepetibles; los reales son 16. Defecto **introducido con el mecanismo de 4xx**.
  Rompe la granularidad B de Fase 5 y hay que arreglarlo antes de capturar.
- **Los tres `503` son indistinguibles en la traza** (shedding / deadline / dependencia).
- **El catálogo de Fase 5 no ve la falla gris**: define el error como `status_response >= 500`.
- **`broker-0` opera al 93 % de su límite y muere por OOM**: 25 reinicios en arq-a, el último el
  2026-09-09 02:23. El límite se puso a ojo — **T-K1 sigue abierta**.

## [0.14.0] - 2026-09-05

### Cambiado — los escenarios uniformes se retiran del banco (D-2.3)
- **`SCENARIO`, `ERROR_RATE` y `behaviorMiddleware` eliminados.** Un componente ya no tiene estado
  uniforme: declara un **peso adimensional de carga** y sus **umbrales**, y la latencia es
  consecuencia del trabajo real contra ellos. Cumple el requisito no negociable de Fase 4 §0.
- **`limits.cpu` deja de omitirse.** La nota de `values.yaml:53` era correcta cuando la latencia era
  ruido; con la latencia como señal, la cuota CFS pasa de defecto a instrumento — sin techo de CPU
  no hay contención que emerja.
- `manifiesto-a-values.py` **rechaza `scenario`** con un error que dice qué poner en su lugar.

### Añadido — seis mecanismos de error
- **A** shedding por saturación (cabecera `X-Shed`), **B** timeout por arista, **C** deadline
  propio, **D** política de propagación (`estricta`/`parcial`/`tolerante`), **E** residente de
  memoria, **4xx** peticiones malformadas del cliente (`TASA_MALFORMADAS`).
- `/api/estado` para la calibración, dentro de `PROBE_PATHS` para poder leerlo con el pod saturado.
- `verificar-e2e.sh`: 32 → **39 comprobaciones**, sección 11 nueva. La que valida el motor entero:
  *la latencia sigue a la carga declarada*.
- **T-214** (calibración), **T-215** (Chaos Mesh), **T-216** (Byzantine y drift).

### Medido
- **El banco estaba en el régimen enfermo.** El codo de `pricing-api` está en concurrencia ~4 y
  `MAX_EN_VUELO` valía 28: el deadline vencía mucho antes de que el shedding actuara (93 deadlines
  contra 2 rechazos a concurrencia 24). Recalibrado a 6, el mismo barrido da **cero deadlines** y
  el p95 baja de 4 488 a ~1 500 ms.
- **El modelo de saltos sobrevive a la retirada de los escenarios**: predicho 1,736 / 4,000 con
  `s = 1`, medido **1,72 / 3,97** (error −0,9 % y −0,75 %).
- `resp_body_size` pasa de casi constante a **423 valores distintos**.
- Límites del host: `fs.inotify.max_user_instances = 128` provoca reinicios de Fluent Bit durante
  los rollouts; `main-api-gateway` (64 Mi) muere por OOM si se usa como generador de carga.

### Corregido
- **Dos defectos encontrados antes de desplegar.** (1) El path malformado del generador no habría
  llegado a ninguna traza: NGINX lo rechazaba antes de Envoy, así que el 4xx habría sido invisible.
  (2) Un deadline vencido durante el estado compartido se registraba como fallo de dependencia,
  porque el `catch` que hace que un cache caído degrade también absorbía el abort.

## [0.13.0] - 2026-09-05

### Añadido
- **`13-marco-conceptual-complejidad-y-ventaneo.md`** — marco conceptual que responde las cinco
  preguntas del doc 12 que el usuario marcó como «requieren profundización»: **A2, B2, B3, D1, D2**.
  Publicado también como página:
  https://claude.ai/code/artifact/cb9f055d-1d22-43c8-ba8f-ff47b1b277aa
- **Modelo analítico de `saltos_esperados`** (§I.4). La fórmula ingenua daba 1,76 contra 1,608
  medidos. Incorporando la mezcla de entrada del bloque `trafico` y el factor de supervivencia del
  escenario (`s(v)·p`, con s = 0,95 salvo CHAOS = 0,50), predice **1,609 / 3,803** contra
  **1,608 / 3,801** medidos: error del 0,05 %, y las 7 aristas dentro del 0,4 %. `saltos_esperados`
  pasa a ser métrica **declarada**.
- Tres tareas nuevas: **T-037** (perfil de tráfico como artefacto versionado), **T-038** (subir la
  tasa hasta p05 ≥ 20 filas/ventana antes del barrido), **T-039** (`calibracion` en
  `banco.datasets.particion` + purga de ancho W en el ventaneo).

### Corregido
- **T-035 estaba mal dimensionada**: no es «añadir una columna» sino dos artefactos distintos —
  `saltos_esperados` en el vector declarado y `brecha_saltos` como estadístico del Eje 2.
- **La recomendación de D2 vigilaba el riesgo equivocado.** Como el entrenamiento es no supervisado
  sobre `NORMAL`, un fallo no puede filtrarse a train. Las fugas reales son el solapamiento en el
  corte, el régimen de tasa y la calibración del umbral.
- Etiqueta duplicada en `12-preguntas-de-orientacion.md`: la respuesta de **B1** estaba rotulada
  «RTA A3».

### Medido
- Costo unitario en reposo por tipo de nodo con A y B desplegadas: `stateless-service` 50–63 Mi
  (declarado 128), `gateway` 2–3 Mi (32), `cache` 4 Mi (32, proyectado), `queue` 643–647 Mi (656).
  **La lectura ingenua de recortar es la equivocada** — ver T-031 y el caso del `cache`.
- Adecuación de muestreo por servicio y ventana (24 h): con W=30 s, `a/auth-api` tiene cobertura del
  **62 %** y p05 de **1 fila**, mientras los cuatro servicios de B quedan entre 88 % y 90 %.
- Confirmación incidental del *join* paralelo de la arquitectura B: `edge-api` mide 3 232 ms
  ≈ max(309, 3 196) + 36, no la suma 3 505.

## [0.12.0] - 2026-08-31

### H2a cerrado — la Fase 4 deja de estar bloqueada

- **T-011 ✅ Chaos Mesh 2.8.4 instalado y medido: 75 Mi**, no los 500 supuestos. Era la
  última condición de H2a, el único hito en la ruta crítica de todo lo pendiente. La
  reserva de `capacidad.py` queda en **128 Mi** (medida en reposo + margen para inyección
  activa, que pertenece a T-014). Ver `BITÁCORA` §16.1.

### Segunda arquitectura desplegada

- **T-023 ✅ Arquitectura B** (DAG con fan-out/fan-in y estado compartido) corriendo junto a
  la A, con su propio broker, su propio nodo `cache` y su propia partición física.
  Vector de complejidad distinto de A en fan-out (2 vs. 1), fan-in (2 vs. 1), tipos de
  arista (`shared-state`) y saltos/transacción (4,03 vs. 1,609).
- **T-029 ✅** El generador de tráfico se libera de la convención `zoneN` **y** de la
  topología de A: descubrimiento por marcador declarativo `# arquitectura:` y bloque
  `trafico` por manifiesto. La deuda registrada era la mitad del problema.
- **T-016 ✅** marcada: el chart base con `values.yaml` por arquitectura ya existía.
- `generic-app` gana **fan-out paralelo con join** (`DOWNSTREAM_MODE`) y la arista
  **`shared-state`** (cliente RESP mínimo sobre `net`, sin dependencias npm nuevas).
- El chart gana el tipo de nodo **`cache`**; `manifiesto-a-values.py` acepta `edges` de
  primera clase, sin lo cual una topología solo puede ser un árbol y **no hay dónde
  declarar un fan-in**.
- `desplegar.sh` / `destruir.sh` aceptan N arquitecturas.
- Retirado el ConfigMap `hadoop-config-local` del chart, muerto desde T-CD8.

### Correcciones

- **Dos "invariantes del banco" eran invariantes de la arquitectura A** (§16.4). La clave de
  salto de T-DUP1 —(`id_transaccion`, `id_recurso`)— solo vale en un árbol; en una DAG la
  identidad correcta incluye al llamador. El tope de saltos deja de ser la constante 4 y se
  deriva del manifiesto.
- **ClickHouse tocó su techo interno** con el corpus triplicado y dos vistas materializadas
  (`Code: 241`), que es el comportamiento diseñado: error legible en vez de OOMKill
  silencioso. Ampliado a 1 400 Mi internos / 1 792 Mi de cgroup, provisional hasta T-033.
- `verificar-e2e.sh`: el ayudante `CH()` se tragaba los errores del motor con `2>/dev/null`
  y los convertía en aserciones fallidas sin causa. Ahora un error se reporta como error.
- Fijadas las imágenes base de compilación: `node:18.20.8-alpine`, `python:3.11.14-slim`.
- `importar-imagenes.sh` acepta una lista de imágenes y fuerza la reimportación: sin eso,
  reconstruir una imagen propia conservando su etiqueta dejaba la versión vieja en
  containerd para siempre.

### Añadido

- **`12-preguntas-de-orientacion.md`**: 12 decisiones abiertas de diseño experimental, con
  lo que bloquea cada una, sus opciones con consecuencia y una recomendación. A1 (unidad de
  análisis) y C1 (qué fallos) son las raíces de las que cuelgan las demás.
- `k8s/arquitecturas/`: los manifiestos declarativos de la v3, uno por arquitectura.

### Verificación

`k8s/scripts/verificar-e2e.sh` — **32 comprobaciones, 0 fallos** (eran 22), tres ejecuciones
seguidas. La sección 10 es nueva: fan-out, fan-in, estado compartido, diferencia de forma
entre A y B, marcador declarativo y Chaos Mesh operativo.

## [0.11.0] - 2026-08-27

Origen: cuatro respuestas del usuario a las preguntas abiertas de 0.10.0, más un cambio de
diseño que salió de su pregunta «¿cómo quedan las zonas aisladas?».

### Añadido
- **La capa B tiene base de datos (T-CD6).** Dos tablas nuevas en el ClickHouse que ya corría — **cero componentes nuevos**, `PISO_GLOBAL` e `INFRA_POR_ZONA` sin cambios:
  - `banco.series` — salida de Fase 5 en **formato largo**: `(dataset_id, zona, granularidad, entidad, ventana_ini, estadistico, valor)`. Largo y no ancho porque el catálogo de estadísticos (Eje 2) y la granularidad (Eje 1) **son variables experimentales**: un esquema ancho exigiría un `ALTER TABLE` por cada estadístico nuevo y una tabla por granularidad.
  - `banco.datasets` — catálogo de metadatos de reproducibilidad. Convierte en consulta lo que el checklist de Fase 5 pedía como convención de nombres de fichero.
  - Ambas `ReplacingMergeTree`: reejecutar la ETL sobre un `dataset_id` existente es **idempotente**.
  - **Fase 7 sigue leyendo tensores desde ficheros.** La base de datos es el registro canónico y la fuente del panel 6.3; el fichero es una exportación desde ella.
- **`BITÁCORA §15`** — aislamiento por zona, capa B, reproducibilidad y disco.
- **`docs/plan-trabajo/artefactos-capa-datos/arquitectura-banco-v3.md`** — el diagrama de la cadena y de los cuatro planos de aislamiento.
- **`verificar-e2e.sh` §9** — cinco comprobaciones nuevas (22 en total): la zona encabeza la clave de partición, **0** partes que mezclen zonas, un broker por arquitectura, las tablas de la capa B existen, **0** imágenes con etiqueta flotante.

### Cambiado
- **La zona pasa a ser una frontera física, no un valor de columna.** `PARTITION BY toYYYYMMDD(event_timestamp)` → **`PARTITION BY (zona, toYYYYMMDD(event_timestamp))`**. Antes, repetir una campaña de Fase 4 sobre una sola arquitectura exigía un `DELETE` lógico (mutación cara y asíncrona); ahora es `ALTER TABLE banco.trazas DROP PARTITION ('b', 20260826)`, instantáneo y sin tocar a las demás. Coste: las partes pasan de `días` a `zonas × días` (8 × 30 = 240, muy por debajo del techo recomendado).
  - Migración ejecutada sobre el dato vivo: **530 935 → 530 935** filas, **0** discrepancias en `EXCEPT`, **0** duplicados tras reanudar, saltos por transacción **1,608** intactos.
- **T-036 cerrada, y extendida a toda su clase.** `apache/kafka:latest` → `4.3.1`; `redis:7-alpine` → `7.4.11-alpine`; `nginx:alpine` → `1.31.4-alpine`. Ninguna imagen desplegada tiene ya etiqueta flotante.
- **Fase 6 §6.3 deja de estar condicionada.** Su fuente es `banco.series`, y las variables de plantilla del dashboard se pueblan desde `banco.datasets` — el selector *es* el catálogo, no una lista escrita a mano.
- Fase 5: las herramientas dejan de mencionar Spark (retirado el 2026-08-26) y pasan a SQL sobre ClickHouse.

### Eliminado
- **T-CD10 retirada del plan** por decisión del usuario. `tracer_api/` es código del banco v1, no se despliega en v3 y **no se documenta**. El código permanece en el repositorio sin mantenimiento.
- **12,32 GB de imágenes Docker** de la capa de datos retirada (`apache/hive`, `hadoop-base`, `trinodb/trino`, `postgres:14` y las cuatro de `spark-processor`), con los contenedores parados del banco v1 que las retenían — **sin `-v`**, los volúmenes se conservan. La estimación previa de ~23 GB sumaba tamaños nominales; el real es menor porque las cuatro imágenes de Spark compartían capas. **29,73 GB → 17,41 GB.**

### Verificado *(2026-08-27)*
- **`verificar-e2e.sh` → 22 comprobaciones, 0 fallos.**
- **El host se reinició solo** a las 00:04 UTC (`Node wandalabs has been rebooted`): los 12 contenedores de la malla salieron con código 255 a la vez. **El banco se recuperó entero sin intervención.** Segundo reinicio superado, y el primero sin ningún arreglo manual — porque ya no hay HDFS que reparar.

---

## [0.10.0] - 2026-08-26

Origen: decisiones del usuario — no hace falta respaldo, Trino y HDFS se retiran, y hay que
evaluar alternativas y modificar el banco hasta probarlo de punta a punta. Todo ejecutado.

### Cambiado *(migración completada y verificada)*
- **La capa de datos del banco es ahora ClickHouse 25.8.** La cadena queda `Envoy → Fluent Bit → Kafka → ClickHouse (vista materializada) → Grafana`.
- **Retirados nueve componentes:** `trino` (coordinador), `trino-worker-0`, `trino-worker-1`, `namenode`, `datanode`, `hive-metastore`, `metastore-db`, `hive-sync-service` y `spark-processor`. **Nueve procesos sustituidos por uno.**
- **`spark-processor` eliminado, no reducido.** Su trabajo —parseo del JSON anidado y tres columnas derivadas— lo hace una vista materializada de ClickHouse, verificada caso por caso contra los cinco patrones reales de `id_consumer`. Coste por arquitectura: **0 Mi**.
- Con `hive-sync-service` desaparece el «paso manual no documentado» que Fase 1 había señalado: ya no hay que ejecutar `sync_partition_metadata` a mano.
- **Esquema de 22 a 18 columnas.** `year`/`month`/`day`/`hour` existían solo porque Hive necesitaba particiones físicas en el árbol de HDFS. Son seis líneas menos en cada consulta de panel.
- `queries.txt` reescrito para ClickHouse; las de Trino se conservan en `trino-sql/queries-trino-v1.txt`. `sql/create-tables.sql` anotado como obsoleto. Manifiestos retirados archivados en `k8s/base/retirados/` con su coste documentado.
- **T-B1 y T-S1 se cierran sin ejecutarse**: dimensionaban componentes que ya no existen.

### Añadido
- **`artefactos-capa-datos/`** — `consultas-doradas.sql`, `referencia.json` y los cuatro JSON de medición por motor.
- **`artefactos-capa-datos/comparativa-motores.md`** — informe de T-CD3/T-CD4.
- **`k8s/scripts/verificar-e2e.sh`** — verificación extremo a extremo reejecutable: 15 comprobaciones desde el HTTP hasta el *datasource* de Grafana, con las invariantes de las consultas doradas sobre el dato en vivo.
- **`k8s/base/30-clickhouse.yaml`** y **`k8s/base/20-redis.yaml`**.
- **`BITÁCORA §14`** — la migración completa: evaluación, retirada, efecto medido, cinco defectos encontrados y verificación.
- **Tareas nuevas:** **T-CD10** (`tracer_api` sigue hablando Trino), **T-036** (fijar la versión de `apache/kafka`).

### Medido *(2026-08-26)*
- **Piso global 4 272 → 1 015 Mi. Total de pods 6 245 → 2 117 Mi.** Arquitecturas que caben: **2 → 8**. **H6 pasa de inalcanzable a holgado** — era la ruta crítica que `dimensionamiento-recursos.md §7` había marcado.
- **La agregación por 17 columnas, que mataba a los dos *workers* de Trino, tarda 280 ms en ClickHouse.**
- 509 806 filas ocupan **30,6 MiB** frente a los 34 MB en 1 527 ficheros de HDFS. El corpus completo colapsa de 1 527 ficheros a **un Parquet de 12,9 MB**.
- Comparativa completa sobre el mismo corpus: ClickHouse 336 MiB / 29,9 MiB / 8|8 doradas · TimescaleDB 392 MiB / 30 MB / 8|8 · QuestDB 907 MiB / 781 MB / 7|8 · OpenSearch 971 MiB / 88,3 MB / **2|8**.

### Analizado *(los dos descartes no son por rendimiento)*
- **QuestDB 8.1.1 devuelve resultados silenciosamente falsos.** Filtrar por el alias de un agregado (`WHERE n=4` sobre una subconsulta) devuelve **0**; el valor correcto es 20 458. Verificado para `n=1,2,3,4`: los cuatro dan 0, cuando su suma tiene que ser el total de transacciones. `WHERE n>0` devuelve **1** en vez de 309 570. `HAVING` no está soportado.
- **OpenSearch 2.17 aproxima y trunca sin avisar.** La agregación por 17 columnas devuelve **1 000** donde la respuesta es 497 813. `search.max_buckets = 65535`, muy por debajo de las 309 570 transacciones. `count(DISTINCT)` con HyperLogLog y percentiles t-digest: hasta **26 %** de error en un p50.
- Ambos quedan fuera por la misma razón: este proyecto ya perdió tiempo persiguiendo un número plausible y falso (el 38,4 % de T-DUP1). Un motor que no avisa cuando se equivoca no sirve como instrumento de una tesis sobre *ground truth*.
- **Cierre de la pregunta sobre las TSDB:** ninguna gana la capa A. InfluxDB descartada por análisis (cardinalidad); QuestDB, que sí es orientada a tiempo, no falló por cardinalidad sino por consumo y por el fallo silencioso; **TimescaleDB resultó ser el segundo mejor candidato**, y su punto débil —`count(DISTINCT)` de alta cardinalidad, 2,5 s— es exactamente el que el análisis había predicho para los índices B-tree.

### Corregido
- **`KAFKA_ADVERTISED_LISTENERS` pasa a FQDN.** Kafka anunciaba `broker:29092`, que solo resuelve dentro de su namespace, y el consumidor de ClickHouse se quedaba en `Can't get assignment`. **Es la misma clase de defecto que T-028**, en el lado de Kafka.
- **`id_consumer` es `Nullable`.** Declararlo no-nullable convertía en cadena vacía las 123 filas que lo tienen `NULL`. **Lo detectó la consulta dorada G6, en el primer candidato** — las doradas se pagaron solas.
- **Redis creía disponer de 512 MB con un cgroup de 64 Mi** (`--maxmemory 512mb` frente a `limits.memory: 64Mi`). Nunca estalló porque el uso real es de 14 Mi. Corregido a 48 mb: el techo interno queda **por debajo** del externo, el mismo patrón aplicado a ClickHouse (943 MiB internos contra 1 056 Mi de cgroup). Es la lección de T-031 llevada a la práctica.
- **`global-redis` estaba definido dentro de `30-trino.yaml`** y se borró al retirar Trino. Restaurado en su propio fichero.
- **`tools/banco-metrics/capacidad.py`** actualizado con los costes medidos del banco v3.

---

## [0.9.0] - 2026-08-26

Origen: decisión estructural del usuario sobre la capa de datos, y cierre de T-034.

### Añadido
- **`11-capa-datos-evaluacion-motores.md`** *(documento transversal nuevo)* — evaluación del motor de almacenamiento y consulta. Contiene el diagnóstico medido, la separación del problema en **dos capas de forma distinta**, la respuesta a la pregunta sobre las TSDB, la tabla de candidatos contra 8 requisitos, el protocolo de decisión y el bloque de tareas **T-CD1…T-CD9**.
- **`BITÁCORA §13`** — cierre de T-034, corrección de la premisa «sin internet», y registro del tercer `OOMKilled` de la capa analítica.

### Cambiado *(decisión estructural)*
- **HDFS, Hive Metastore, Trino y Spark Structured Streaming entran en evaluación de sustitución.** Decisión del usuario: la complejidad de la capa de almacenamiento actual no sirve al objetivo de la tesis — fue un laboratorio de sistemas distribuidos. Se evaluarán motores especializados en logs/observabilidad (Elasticsearch/OpenSearch) y se validará la pertinencia de las TSDB (InfluxDB, TimescaleDB, QuestDB). **Nada se retira hasta que T-CD9 demuestre comparabilidad con la línea base de Fase 1.**
- **T-B1** (dimensionar Trino) y **T-S1** (barrido de Spark) quedan absorbidas por **T-CD3**/**T-CD4**: dimensionar componentes candidatos a retirarse no es una inversión defendible. **T-K1** se parte — Kafka sigue siendo portante, HDFS pasa a la evaluación.
- **T-032** (DataNode tras reinicio del NameNode) se degrada a paliativo: su causa raíz es el `OOMKilled` del `namenode`, no un defecto independiente, y desaparece con HDFS.
- **`artefactos-fase3/dimensionamiento-recursos.md §8`** queda parcialmente superada. La política de derivación de `limits` de **§5** sigue vigente y se aplica al motor que resulte elegido.

### Corregido
- **La premisa «esta máquina no tiene salida a internet» era falsa.** v0.8.1 la registró apoyándose en un `wget` fallido. Comprobado el 2026-08-26: el host **y los pods** alcanzan `grafana.com` (200), `github.com` (200) y `registry-1.docker.io`. Los plugins de Grafana se instalaron a la primera.
- **La causa real de que Grafana no tuviera *datasources* era otra, y no se había detectado:** `monitoring/grafana/provisioning/datasources/datasources.yaml` existía desde el banco v1 pero **ningún manifiesto de Kubernetes lo montaba**. Se quedó atrás en la migración de Compose. Aunque los plugins hubieran estado instalados, Grafana no habría tenido ninguna fuente configurada.
- **~~T-034~~ cerrada.** Plugins instalados en el PVC, `ConfigMap` `grafana-datasources` montado, ambas fuentes verificadas con `Data source is working`. **Fase 6 desbloqueada.**
- **Fase 7 §3.4** — ritmo de captura actualizado al banco v2: **~166 000 filas/día con una arquitectura** (medido), frente a las ~274 000/día de la v1 con tres zonas.

### Medido *(2026-08-26)*
- **El histórico completo son 29,8 MB** en 1 516 ficheros de ~20 KB (58 directorios). El bloque HDFS es de 128 MB: **todo el corpus ocupa el 23 % de un bloque.**
- **La capa que gestiona el dato pesa 3 910 Mi — una razón de 134 : 1 frente al dato.** Desglose: Trino 2 688 Mi (coordinador + 2 *workers*), NameNode 468, Hive Metastore 423, DataNode 245, PostgreSQL 81, `hive-sync` 5.
- **El instrumento de observación pesa 16 veces el objeto observado.** La malla de 4 microservicios que la tesis hace variar consume **241 Mi**. Con Kafka y Spark incluidos, la razón sube a **23 : 1**.
- **`stream-writer.py` no ejecuta ninguna operación con estado** — solo `withColumn` fila a fila. Un motor de streaming distribuido de **975 Mi por arquitectura** hace el trabajo de un filtro de Fluent Bit.
- **Tercer `OOMKilled` de la capa analítica:** `namenode-0`, 2026-08-26 03:43, límite 704 Mi. Con los dos *workers* de Trino son **3 de los 8 componentes** de esa capa; la malla no ha fallado ni una vez.
- **Cardinalidad de la traza:** `id_transaccion` **301 724** valores distintos y sin cota, `id_consumer` 71 880, `source_service` 70 983, `ip_consumer` 28 564, frente a `id_recurso` **4** y `endpoint` **4**.
- **`query_params` es `NULL` en 491 317 de 491 317 filas (100 %).** Responde sin trabajo la primera casilla del checklist de Fase 5.
- Proyección: a 60,6 bytes/fila, **un año continuo de captura son ~3,7 GB**. El volumen nunca será la restricción de esta tesis.

### Analizado
- **Pertinencia de las TSDB, resuelta por capa.** El banco produce dos conjuntos de forma distinta y el diseño actual fuerza ambos por un solo motor. **Capa A (trazas crudas):** eventos anchos con dimensiones de cardinalidad ilimitada — una TSDB de índice por etiquetas es el motor **equivocado**, porque declarar `id_transaccion` como etiqueta da una serie por traza (301 724 y creciendo) y **no** declararlo pierde el encadenamiento causal del que dependen la cascada de Fase 2, la granularidad C de Fase 5 y la hipótesis entera de GDN. **Capa B (series de Fase 5):** ~40 series regulares — es el caso de uso propio de una TSDB, pero tan pequeño que ninguna base de datos se justifica por rendimiento, y su consumidor real (Fase 7) lee ficheros, no SQL. **Veredicto: la pertinencia es real pero marginal, y está en la capa contraria a donde la intuición la busca.**
- **Ventana temporal de la decisión** (doc. 11 §8): el motor debe decidirse **antes** de la campaña de captura larga de Fase 7 — migrarlo a mitad fracturaría el corpus justo en la variable que OE 1.2.3 mide. En paralelo, **Fase 4 no depende del motor** y puede avanzar.

---

## [0.8.1] - 2026-08-25

Origen: reverificación del banco tras reinicio del host, y cierre de T-031 y T-DUP1.

### Corregido *(premisa de fondo)*
- **No había duplicación de filas.** El **38,4 %** que Fase 1 §2.1 reportó como *filas duplicadas* era un **artefacto de medición**: se contó `id_transaccion` como clave primaria de la tabla, cuando identifica una **traza** que produce una fila por cada servicio que la transacción atraviesa. Sobre la clave real por salto — (`id_transaccion`, `id_recurso`) — hay **0 duplicados en 225 830 filas**. Informe: `artefactos-fase2/duplicacion-analisis.md`.
- **La instrucción de volumen de Fase 7 §3.4 estaba invertida.** Decía *"contar siempre sobre el volumen deduplicado o los niveles quedarán inflados en ~38 %"*. Aplicarla habría **subestimado** los horizontes de entrenamiento en ~38 %. El volumen correcto es **~274 000 filas/día, sin deduplicar**.
- **El bloqueo de k3s estaba mal diagnosticado (segunda corrección).** v0.8.0 lo atribuyó a un *proceso huérfano*. No lo era: hay **dos unidades systemd habilitadas a la vez**, y `k3s-agent.service` arranca en cada boot ocupando `127.0.0.1:6444`. Por eso reaparecía tras cada reinicio. Corrección permanente: `systemctl disable --now k3s-agent.service`. Ver `BITÁCORA §10`.

### Añadido
- **`artefactos-fase2/duplicacion-analisis.md`** — informe de T-DUP1 con cuatro evidencias independientes, la corrección a propagar y la nota metodológica sobre el artefacto de escala decimal que estuvo a punto de convertirse en el hallazgo principal.
- **`BITÁCORA §10, §11, §12`** — diagnóstico definitivo de k3s, reverificación extremo a extremo tras el reinicio, y cierre de T-031 y T-DUP1.
- **Tareas nuevas:** **T-031** (Grafana, cerrada), **T-032** (DataNode que sobreviva al reinicio del NameNode), **T-033** (revisar `limits` contra consumo real), **T-034** (*datasources* de Grafana sin internet — **bloquea la Fase 6**), **T-035** (*saltos por transacción* en el vector de complejidad), **T-DUP7** (unidad de análisis de Fase 5: transacción o salto).

### Medido
- **Un `limits.memory` demasiado ajustado no produce `OOMKilled`, sino quema sostenida de CPU.** Grafana, con 224 Mi de límite contra un conjunto de trabajo real de **374 Mi**, entraba en **GC continuo**: 1 713–2 219m de CPU sin una sola línea de log, y `exit 1` cada ~55 min (50 reinicios). Al subir el límite: **5–7m**. En las trazas ese artefacto es **indistinguible de un fallo de agotamiento de CPU inyectado a propósito**. Es el mismo principio que obligó a omitir `limits.cpu`.
- **RAM real vs. reservada por término** (`BITÁCORA §11.2`): piso global 88 %, ingesta 90 %, **malla 36 %**. La malla — el término que la tesis hace variar — está sobredimensionada ×3. Pendiente de re-medir bajo carga de experimento antes de corregir `capacidad.py` (T-014/T-033).
- **Los *workers* de Trino mueren `OOMKilled`** con una agregación por las 17 columnas de la tabla. Cambia el signo de **T-B1**: la pregunta pasa a ser si están **infra**dimensionados.

### Cambiado
- `capacidad.py`: `monitoring-grafana` pasa de 160 a **416 Mi** (medido). Piso global 4 080 → **4 336 Mi**; margen 4 912 → **4 656 Mi**.
- `k8s/base/40-gateway-observabilidad.yaml`: Grafana con imagen **fijada** a `13.0.2` (era `:latest`, no reproducible), **PVC** en `/var/lib/grafana` (era `emptyDir`: perdía la BD y reejecutaba ~789 migraciones por arranque), sin `GF_INSTALL_PLUGINS` y sin comprobaciones de analítica.
- Disco del host: 342 GB → **638 GB** (516 GB libres). El techo de almacenamiento pasa a más de 4 años con `dfs.replication=1`.

## [0.8.0] - 2026-08-23

Origen: instrucciones del usuario en `apuntes.txt` (2026-08-23).

### Corregido *(premisa de fondo)*
- **La topología dejó de tratarse como constante.** `dimensionamiento-recursos.md` v0.7.0 afirmaba que los recortes propuestos *"no tocan las 3 zonas × 4 aplicaciones, que son la topología que la tesis estudia"*. **Es falso**: esa topología fue una definición arbitraria del banco v1. El objeto de estudio son **arquitecturas diversas, de tamaños y componentes distintos, declaradas de forma escalable**. Corregido explícitamente en `04-fase3...§3.4` (nueva) y en `dimensionamiento-recursos.md §6`.
- **El bloqueante de H2a estaba mal atribuido.** No era la falta de `sudo` para instalar k3s (el instalador corrió bien y Helm quedó instalado), sino un proceso **`k3s agent` huérfano desde el 2026-08-08** que retiene `127.0.0.1:6444`, el puerto del `kube-apiserver`. 306 reintentos en bucle. Diagnóstico y comandos en `BITÁCORA §2`.

### Añadido
- **`ESTADO-ACTUAL.md`** — punto de ejecución del plan, para que otro agente pueda retomar el trabajo sin contexto previo: tarea activa, bloqueo con su diagnóstico, qué se puede avanzar mientras tanto, secuencia inmediata, decisiones vigentes y hechos del entorno verificados.
- **Identificadores de tarea estables (`T-xxx`) y checkpoints de aceptación** en los checklists de Fase 2 y Fase 3, sustituyendo las listas de casillas sin identidad. Cada actividad dice ahora cómo se verifica que está hecha.
- **`10-fase8-interfaz-control-y-visualizacion.md`** — fase nueva: interfaz visual para ver el estado y la complejidad de las arquitecturas desplegadas (8.1) y modificar los comportamientos dinámicos parametrizables (8.2), con registro obligatorio de intervenciones (8.3). Se separa de Fase 6 porque **muta el sistema** y su unidad es el grafo, no la métrica. Hito **H9** añadido al cronograma.
- **`tools/banco-metrics/capacidad.py`** — mecanismo de medida del modelo de capacidad `PISO_INFRA + Σ COSTO_ARQUITECTURA(i)`. Lee el manifiesto v1 y el ampliado de Fase 3 §3.2, emite costo por arquitectura, **vector de complejidad de §3.1** y veredicto de si cabe. Validado: reproduce exactamente el total derivado por medición (11 856 Mi, 790m).
- **`dimensionamiento-recursos.md` §6** — descomposición del presupuesto. **Piso de infraestructura 10 224 Mi (86 %), malla de aplicaciones 1 632 Mi (14 %).** Consecuencia: recortar aplicaciones no libera nada; todo el margen está en el piso. Con el piso recortado caben ~28 nodos de aplicación (~7 arquitecturas de 4 nodos) frente a los 12 de la v1, lo que **vuelve alcanzable el hito H6**.
- **`dimensionamiento-recursos.md` §8** — protocolos de medida para los tamaños que fueron definidos arbitrariamente: **T-S1** (Spark, barrido de límite buscando la rodilla de rendimiento por *lag* de Kafka y duración de micro-batch), **T-B1** (Trino, 2 workers vs. 1 vs. 0 sobre el volumen real de HDFS), **T-K1** (Kafka/HDFS, 3 réplicas sobre un solo disco). El criterio en los tres es *encontrar el punto de operación sin pérdida de rendimiento*, no "usar menos".
- **`03-fase2...§2.0b`** — bloque explícito para la duplicación de filas (**T-DUP1…T-DUP6**), con hipótesis, protocolo y criterio de cierre. Sigue aplazada hasta después de la migración por decisión del usuario, pero deja de ser una nota suelta. T-DUP1/T-DUP2 son consultas sobre datos ya capturados y pueden ejecutarse sin clúster; T-DUP3 se ejecuta junto con T-S1 para no pagar dos veces la misma corrida.

### Decidido
- **Recorte D aprobado:** se eliminan los 3 `consumer-test` (−384 Mi). **Costo asumido y registrado:** se pierde la validación externa de las trazas contra Kafka y la verificación pasa a depender de los logs de Spark — el componente que escribe pasa a ser el que testifica. Tarea compensatoria **T-D1** abierta.
- **Recorte B NO aprobado:** no se reduce Trino a un nodo sin medir antes. Objeción del usuario: riesgo de degradar el rendimiento de lectura/escritura. Nótese que Trino no está en la ruta de ingesta pero sí en la de consumo (Fase 5 construye datasets con consultas, Fase 6 alimenta dashboards): es un compromiso de productividad, no de validez, y se decide con números (T-B1).

### Actualizado
- **Disco del host: 98 GiB → 342 GiB (290 libres).** La proyección de captura pasa de ~186 a ~320 días: el horizonte largo de entrenamiento de Fase 7 §3.4 deja de estar limitado por el almacenamiento. El almacenamiento **deja de ser restricción de diseño**; la RAM sigue siéndolo.
- Helm instalado (v3.21.4) — cierra T-006.
- Condición de H2a ampliada: el presupuesto debe expresarse como modelo de capacidad y los tamaños arbitrarios de Spark y Trino deben estar medidos.

### Pendiente
- **T-007**: `sudo kill` del proceso huérfano y arranque de k3s. Requiere al usuario. Único bloqueante de H2a, y H2a bloquea todo lo demás.

## [0.7.0] - 2026-08-22

### Corregido
- **Apagado ordenado (SIGTERM) en los 4 servicios propios — se levanta el bloqueante de H2a registrado en v0.6.0.** La causa raíz resultó más amplia que la falta de un manejador en `generic-app`: el kernel **no aplica la acción por defecto de una señal al PID 1**, de modo que cualquier proceso que sea PID 1 de un contenedor y no instale manejador propio *descarta* SIGTERM y acaba muriendo por SIGKILL. Eso explica de una sola vez los tres códigos de salida observados en el apagado del v1 (1 = npm como PID 1 no propaga la señal; 137 = Python y `sh` la descartan; 137 de `hive-metastore` = no es defecto de código, sino plazo de gracia insuficiente).
- Cambios: `generic-app` pasa a `CMD ["node","index.js"]` (npm dejaba de propagar la señal) y gana drenado ordenado — readiness a 503, espera de propagación de 5 s, `server.close()` + `closeIdleConnections()`, salida 0, con red de seguridad a los 20 s — más un endpoint `/api/ready` y `keepAliveTimeout` explícito para el sidecar Envoy. `traffic_generator.py` usa `loop.add_signal_handler` y cancela sus motores ordenadamente. `synchronizer.sh` y `compactor/entrypoint.sh` usan `trap` con esperas interrumpibles (`sleep & wait`).
- Verificado con `docker stop -t 30`: `generic-app` de salida 1 a **salida 0 en 5,2 s** drenando una petición en vuelo (HTTP 200) y devolviendo 503 en readiness durante el drenado; generador de tráfico de **30 115 ms/SIGKILL a 121 ms/salida 0**; sincronizador de SIGKILL a **108 ms/salida 0**; compactor **98 ms/salida 0**. Detalle y tablas en `artefactos-fase3/preparacion-migracion.md` §5.

### Añadido
- **Hallazgo secundario: las sondas de salud pasaban por el middleware de comportamiento simulado.** En escenario `DEGRADED` (+3000 ms) una probe de Kubernetes (`timeoutSeconds: 1` por defecto) fallaría y el kubelet reiniciaría un pod que solo estaba *simulando* degradación — el orquestador inyectando un fallo encima del escenario observado. Corregido excluyendo `/api/health` y `/api/ready` del middleware; medido: 1,9 ms y 1,8 ms frente a 3125 ms de `/products` en el mismo contenedor. No altera las trazas (el generador solo ejercita `/products`, `/checkout`, `/validate`).
- Consecuencias para los manifiestos de la v2 (bitácora §5.5): `terminationGracePeriodSeconds` por defecto basta para las apps pero **no** para Hive Metastore ni Spark; liveness y readiness deben apuntar a rutas distintas; y las **12 imágenes `zoneN-<app>-app` se sustituyen por una sola `generic-app:2.0`** parametrizada por entorno — eran builds separados del mismo contexto, ya diferenciados solo por variables. El inventario a importar en containerd baja de 28 a 17 imágenes.
- Runtime de clúster elegido por el usuario: **k3s nativo**.

### Añadido *(dimensionamiento)*
- **`artefactos-fase3/dimensionamiento-recursos.md`** — `requests`/`limits` de las 17 plantillas de pod del banco, derivados de las 19 muestras de la línea base (p95 × 1,10 para requests, máximo × 1,50 para limits, media en milicores para CPU). Cierra el ítem de checklist abierto en v0.5.0. Reproducible con el nuevo `tools/banco-metrics/derivar_recursos.py`.
- **Hallazgo: el banco v2 no cabe en el host una vez se suma Chaos Mesh.** La suma de `requests` es **11,58 GiB** frente a **~12,0 GiB** disponibles tras el overhead de k3s: caben 400 Mi de margen, y Chaos Mesh (obligatorio por D-4.1) necesita 300-500 Mi. En Compose la sobresuscripción se pagaba en swap de forma invisible; Kubernetes la convierte en pods `Pending`. Documentadas 4 opciones de recorte con su ahorro medido, ninguna de las cuales toca las 3 zonas × 4 aplicaciones; recomendación B+D (9,52 GiB). **Requiere decisión del usuario.**
- Confirmado desde otro ángulo que el recurso escaso es la RAM y no la CPU: el banco completo pide **0,79 de los 8 núcleos**.
- Recomendaciones de configuración derivadas: **no fijar `limits.cpu`** en ningún pod (la cuota CFS frena el contenedor y añade latencia de cola indistinguible de una latencia inyectada; y sobra CPU por un factor de 9 — si hace falta simular saturación, se hace con `StressChaos`, que sí queda en el ground truth), **sí fijar siempre `limits.memory`** (un pod sin techo arrastra al nodo entero a paginar y degrada todo a la vez), y asignar clase **Guaranteed** a los componentes con estado (HDFS, Kafka, Postgres, Spark) para que el kubelet no los desaloje, ya que cada desalojo inyecta un fallo que el experimento no pidió.

### Pendiente
- **Instalar k3s como servicio systemd e instalar Helm — requiere `sudo` con contraseña, que el agente no puede aportar.** Es ahora el bloqueante activo de H2a.
- Decidir el recorte de infraestructura de §6 de `dimensionamiento-recursos.md`; re-medir `spark-processor` con el límite elevado; re-derivar los valores con una corrida bajo carga de experimento.
- Las 12 imágenes `zoneN-*-app:latest` de la v1 conservan el defecto de SIGTERM: si se reanuda el banco v1, hay que reconstruirlas.
- Todo lo pendiente de v0.6.0 salvo el bloqueante de SIGTERM.

## [0.6.0] - 2026-08-21

### Cambiado
- **Fase 2 marcada explícitamente como NO COMPLETADA.** De sus cinco secciones solo §2.0 (instrumentación) fue ejecutada; los cuatro mecanismos que definen la fase (§2.1 cascada, §2.2 degradación gradual, §2.3 NHPP λ(t), §2.4 escenarios mixtos) **no han sido iniciados** — 7 ítems de checklist abiertos — y su Definition of Done no está cumplida. Añadido un bloque de estado al inicio de `03-fase2...` para que no vuelva a leerse como cerrada.
- Decisión **D-2.2** registrada en `03-fase2...`: §2.1-§2.4 se implementan sobre el banco v2, no sobre el v1. Motivo: hacerlo sobre v1 obligaría a validar dos veces los mismos mecanismos y a escribir cableado de campañas en `deploy-zone.sh` que Helm reemplazaría; y la medición de §2.0 mostró que el host no sostiene v1 y un clúster Kubernetes a la vez, así que el paralelismo no era realizable en este hardware.
- `09-cronograma...`: anulado el paralelismo Fase 2 ‖ H2a que asumía v0.2.0. Secuencia efectiva: **H2a → Fase 2 (§2.1-§2.4) sobre el banco v2**. H2a queda como único hito en la ruta crítica de todo lo pendiente.
- Versión del plan: `0.5.0` → `0.6.0` en `README.md`, `03`, `04`, `09` y `VERSION`.

### Añadido
- **Fase 3 §3.0 (H2a) en ejecución** desde 2026-08-21. Nueva bitácora `artefactos-fase3/preparacion-migracion.md` y sub-checklist §3.0 en `04-fase3...` (3 ítems cerrados, 4 abiertos).
- Banco v1 apagado de forma **no destructiva** (stop, no destroy): 62 contenedores en `Exited`, 40 volúmenes, 5 redes y los datos de HDFS preservados; reanudable con `docker start`/`recover.sh`. RAM disponible del host: 2.7 GiB → **12.7 GiB**, que es el presupuesto para el banco v2.
- Referencia de host en reposo capturada (`corridas/2026-08-21-host-reposo.json`) como medida contra la cual evaluar el overhead del clúster vacío.
- **Hallazgo bloqueante de H2a: `generic-app` no maneja SIGTERM** — cero manejadores de señal en el código; los 12 contenedores `-core` salieron con código 1, y 3 servicios requirieron SIGKILL. En Kubernetes, donde los pods se reinician como parte de la operación normal, esto haría que cada rollout inyecte errores HTTP indistinguibles de un fallo simulado: la misma contaminación del ground truth que Fase 2 §2.0 busca evitar, introducida por el orquestador. Corrección requerida antes de dar H2a por cumplido.
- Inventario de herramientas del host: `k3s` v1.36.2 instalado como binario pero **sin servicio systemd ni clúster**, `kubectl` presente, **`helm` no instalado** (requerido por D-3.1), `kind`/`k3d`/`minikube` ausentes.

### Pendiente
- Elegir runtime de clúster local e instalar Helm; importar las 28 imágenes existentes (14.5 GiB) al almacén del clúster sin reconstruirlas.
- Todo lo pendiente de v0.5.0.

## [0.5.0] - 2026-08-21

### Añadido
- **Nueva §2.0 "Instrumentación de recursos del host" en `03-fase2-integracion-comportamientos-dinamicos.md`**, ejecutada, no solo planeada. Justificación: los 4 mecanismos de Fase 2 aumentan la carga sobre el mismo host; si el host satura produce latencias/errores indistinguibles en la traza de los inyectados por el escenario, contaminando el ground truth de Fase 5 y las conclusiones de Fase 7. Medir el host es el control experimental de esta fase.
- `tools/banco-metrics/` — herramienta propia (Python 3 stdlib, sin dependencias) con 4 subcomandos: `snapshot` (foto + veredictos, `--deep` sondea HDFS/Kafka/Redis), `watch` (muestreo a JSONL durante un experimento), `report` (agrega una corrida, exporta Markdown), `budget` (costo por zona y margen restante). Mide vía `/proc/stat`, `/proc/meminfo`, `/proc/vmstat`, `/proc/pressure/*` (PSI), `statvfs`, `docker stats`, `docker inspect` y `hdfs dfsadmin`. Documentación en `tools/banco-metrics/README.md`.
- `.claude/skills/banco-metrics/SKILL.md` — skill de invocación: cuándo usar cada subcomando y cómo leer la salida.
- `docs/plan-trabajo/artefactos-fase2/linea-base-recursos.md` — línea base medida del banco v1 (3 zonas, 62 contenedores, tráfico nominal), referencia contra la cual comparar toda medición posterior de Fases 2-7.
- Decisión **D-2.1** registrada en `03-fase2...`: instrumentación propia en vez de `node-exporter`+`cAdvisor`+Prometheus (habría añadido 3 contenedores a un host que ya usa swap al 50% — el instrumento habría empeorado lo que mide — y no expone PSI, límite propio por contenedor, ni paginado activo).
- Nueva §2.0.1 en `03-fase2...` y nota de verificación pendiente en `08-fase7...`: **la GPU RTX 3060 aún no está conectada al host** (`nvidia-smi` ausente). Las estimaciones de cómputo de Fase 7 pasan de "hecho confirmado" a "supuesto declarado"; el bloque de medición de GPU ya está implementado y reportará automáticamente cuando el driver exista.

### Cambiado
- `04-fase3...§3.0` incorpora el dimensionamiento del clúster como **insumo medido, no estimado**: costo por zona (~1.9 GiB RAM, ~4% CPU, 17 contenedores), infraestructura base (~3.5 GiB), y el hecho de que **50 de 62 contenedores no declaran límite de memoria** — valores que Kubernetes exige y que deben derivarse del consumo medido. Dos ítems nuevos de checklist y actualización de la fila de riesgo correspondiente (deja de ser hipotética: el host ya corre con swap permanente al ~50%).
- `03-fase2...`: checklist reorganizado en §2.0 (instrumentación, 3 ítems cerrados + 3 abiertos) y §2.1-2.4 (mecanismos, sin cambios); dos filas nuevas de riesgo; entregable 0 añadido; Definition of Done exige que cada prueba de integración vaya acompañada de su corrida de `banco-metrics` sin veredictos `swap-thrashing`/`oom-kill`.
- Prioridad de corrección de la duplicación de filas (Fase 1 §2.1): por decisión del usuario **se pospone hasta después de la migración a Kubernetes**, para no intervenir dos veces el mismo pipeline. Refuerza esa decisión un hallazgo nuevo de §2.0 (ver abajo).
- Versión del plan: `0.4.0` → `0.5.0` en `README.md`, `03`, `04`, `08`, `09` y `VERSION` (`01`, `02`, `05`, `06`, `07` no tocados en esta ronda).

### Hallazgos de la línea base (nuevos, medidos)
- Los 3 `spark-processor` corren sostenidamente al **~99.9% de su límite de 768 MiB**. Son los siguientes candidatos a OOM kill y, si uno muere, se corta la ingesta de su zona. **Hipótesis derivada:** la duplicación de filas de Fase 1 §2.1 podría ser un síntoma de presión de memoria (el reinicio del stream se dispara por fallos transitorios de commit) y no un bug de lógica — verificable ahora que existe la instrumentación.
- El host usa swap de forma **permanente** (~47-50% de 4 GiB) y **ya pagina en reposo**: 9 de 19 muestras con `pswpin > 0` (~12-95 páginas/s) con solo tráfico nominal. No es thrashing, pero calibró el umbral de la herramienta (`swap-activo` = WARN; `swap-thrashing` = CRIT solo por encima de 500 páginas/s, para que el veredicto discrimine algo en vez de marcar todo experimento como contaminado).
- **Volumen real de captura medido** (cierra el gate de `08-fase7...§3.4`): ~274 000 filas/día brutas, ~169 000 deduplicadas (38.4% de duplicación, consistente con Fase 1), ~308 MiB/día lógicos en HDFS (~925 MiB/día en disco con replicación 3), ~186 días hasta llenar el disco al ritmo actual.
- **El cuello de botella es RAM, no CPU** (host al 4% de CPU): Trino+Spark+Kafka+HDFS son el 77% de la RAM del banco; las 12 apps y sus 12 sidecars, el 6.9%. Añadir servicios es barato, añadir zonas es caro.
- La capacidad de HDFS que reporta `dfsadmin` (293 GB) es ficticia: suma 3 DataNodes que viven sobre el mismo disco físico de 98 GB. Con replicación 3, el techo real de captura es ~1/3 del disco libre, y la replicación no aporta tolerancia a fallo de disco.

### Pendiente
- Verificar la hipótesis "duplicación = presión de memoria" subiendo el límite del `spark-processor` y observando si desaparecen los reinicios del stream (tras la migración, según la prioridad fijada).
- Medir consumo pico bajo carga de campaña (no nominal) para derivar `requests`/`limits` de Kubernetes.
- Todo lo pendiente de v0.4.0 (reemplazo de `[NHPP-Reliability]`, resto de hallazgos de `reporte-garantias-banco-v1.md §3`).

## [0.4.0] - 2026-08-21

### Añadido
- **Fase 1 ejecutada de punta a punta** (no solo planeada): infraestructura base + 3 zonas (61 contenedores) + generador de tráfico + 1 perfil `AnomalyEngine` (`cascade_failure`) + `recover.sh` sobre un `docker kill namenode` simulado, en un host real de 8 vCPU/15GB RAM.
- `docs/plan-trabajo/artefactos-fase1/inventario-componentes.md` — contratos de interfaz por componente, redes, puertos, congelamiento formal de "banco v1 (Docker Compose)".
- `docs/plan-trabajo/artefactos-fase1/reporte-garantias-banco-v1.md` — qué garantiza/no garantiza el banco, con 7 hallazgos nuevos verificados por ejecución real (no solo lectura de código), el más crítico: **duplicación de filas en HDFS/Trino** (~30-40%) tras el reinicio automático del stream de Spark ante un fallo transitorio de commit — impacto directo en Fase 5 (ETL debe deduplicar por `id_transaccion`).
- Validación bibliográfica completa de Fase 1 §1.4: 25/26 fuentes de dominios B-H confirmadas contra fuentes primarias (ACM DL, IEEE, AAAI, VLDB, arXiv, sitios oficiales); 1 corrección de hecho (`[Chaos-Mesh-CNCF]` es Incubating, no Graduated, en CNCF); 1 fuente marcada pendiente de reemplazo por no ser una cita puntual verificable (`[NHPP-Reliability]`).

### Cambiado
- Checklist completo de `02-fase1-comprension-arquitectonica.md` (1.1-1.4) marcado como ejecutado, con hallazgos enlazados a los artefactos nuevos. Definition of Done de Fase 1 cumplida y cerrada.
- `01-marco-conceptual-y-citas.md`: 25 claves marcadas ✅ *validada 2026-08-21*, 1 marcada ⚠️ pendiente de reemplazo, nota de corrección sobre el estado de Chaos Mesh en CNCF.
- Versión del plan: `0.3.0` → `0.4.0` en `README.md`, `01`, `02` y `VERSION` (resto de archivos de fase no tocados en esta ronda, permanecen en su versión previa).

### Pendiente
- Reemplazar `[NHPP-Reliability]` por una cita puntual verificada antes de usarse en el documento final de tesis (sugerencia no verificada: Musa 1975, IEEE TSE).
- Los hallazgos de `reporte-garantias-banco-v1.md §3` (duplicación HDFS, documentación de prerrequisitos, bug de `MODES`/`ANOMALY_PROFILES`, orden de arranque, bug cosmético de `recover.sh`) quedan como entrada priorizada para las fases 2-6 — no se corrigieron en código durante Fase 1, por diseño (1.1 es "correr el banco tal cual, sin cambios").
- Definición numérica de los 3 niveles de horizonte de entrenamiento (Fase 7 §3.4) — ahora que Fase 1 cerró, este gate queda liberado; pendiente de ejecución en Fase 5/7.

## [0.3.0] - 2026-08-21

### Cambiado
- Decisión D-3.1 (Fase 3 §3.0) extendida: **Helm** confirmado como mecanismo de plantillas (antes "Helm o Kustomize, a decidir"). `04-fase3-arquitecturas-declarativas-y-complejidad.md` actualizado (checklist, herramientas, D-3.1).
- Los 3 niveles concretos del horizonte de entrenamiento (Fase 7 §3.4: corto/medio/largo) quedan explícitamente **gateados a que Fase 1 complete** su auditoría de volumen real de captura — no se definen en esta etapa de planeación. `08-fase7-metodologia-experimental.md` actualizado.
- Corrección de criterio de secuenciación: la propuesta de v0.2.0 sugería proteger la matriz completa de Fase 7 recortando alcance de Fase 4/6 si el tiempo apretaba. El usuario corrigió esto: la prioridad inmediata es lograr el banco experimental robusto y parametrizable (Fases 1-3); el alcance final de Fase 4 (fallos) y Fase 6 (paneles) se refina **experimentalmente** conforme el banco madura, no se fija por adelantado ni se subordina a proteger Fase 7. Notas añadidas en `05-fase4-taxonomia-fallos-parametrizable.md §2`, `07-fase6-dashboards-grafana.md`, `08-fase7-metodologia-experimental.md` (Objetivo) y `09-cronograma-y-dependencias.md §4`.
- Versión del plan: `0.2.0` → `0.3.0` en `README.md`, `04`, `05`, `07`, `08`, `09` y `VERSION` (archivos no tocados en esta ronda — `01`, `02`, `03`, `06` — permanecen en `0.2.0` hasta su próxima edición sustantiva).

### Pendiente
- Estructura concreta del Helm chart base y sus `values.yaml` por arquitectura (checklist de `04-fase3...`).
- Definición numérica de los 3 niveles de horizonte de entrenamiento — bloqueada hasta que Fase 1 entregue el volumen real de captura.
- Todo lo ya pendiente de v0.2.0 (validación bibliográfica, documento de arquitectura del banco v2).

## [0.2.0] - 2026-08-21

### Añadido
- `docs/TESIS.md` incorporado como documento de anclaje del plan (resumen, justificación, objetivos del trabajo de grado) — referenciado desde `README.md §0` y `§1`.
- Objetivo específico OE 1.2.3 de `TESIS.md` (volumen de datos históricos como variable de desempeño), no cubierto explícitamente en v0.1.0: nueva §3.4 "Volumen de datos históricos de entrenamiento" en `08-fase7-metodologia-experimental.md`, con hipótesis propia y checklist asociado en `06-fase5-series-temporales.md`.
- Nueva §3.0 "Migración de infraestructura a Kubernetes (banco v2)" en `04-fase3-arquitecturas-declarativas-y-complejidad.md`, resolviendo D-3.1.
- Nuevo hito H2a en `09-cronograma-y-dependencias.md` (clúster Kubernetes + Chaos Mesh operativos), prerrequisito de Fase 3 (resto) y Fase 4 completa.
- Dominio H de citas (`[Burns-2016-Borg]`, `[Kubernetes-Docs]`, `[Chaos-Mesh-CNCF]`) en `01-marco-conceptual-y-citas.md`.
- Decisión D-4.1 registrada en `05-fase4-taxonomia-fallos-parametrizable.md` (Chaos Mesh para L1/L2).
- Sección de diagnóstico de cómputo (GPU RTX 3060, 12GB VRAM) en `08-fase7-metodologia-experimental.md`, con implicaciones concretas para el entrenamiento de TranAD/MAML.

### Cambiado
- Las 5 preguntas abiertas de v0.1.0 (`README.md §6`) fueron respondidas por el usuario el 2026-08-21; nueva `README.md §7` resume el impacto de cada respuesta y qué archivo la refleja.
- Matriz de resultados de Fase 7 (`08-...§5`) pasa de 4 a 5 dimensiones (`modelo × arquitectura × ventana × horizonte de entrenamiento × fallo`).
- Matriz de priorización de fallos de Fase 4 (`05-...§2`) incorpora un criterio adicional de realismo empírico, no solo costo/valor diferenciador.
- Cronograma (`09-...`) reordenado para reflejar el sub-hito H2a como bloqueante de Fase 4.
- Fase 1 (`02-...`), Fase 2 (`03-...`), Fase 5 (`06-...`), Fase 6 (`07-...`) actualizadas con referencias cruzadas menores a la migración a Kubernetes y al nuevo eje de volumen de datos.
- Versión del plan: `0.1.0` → `0.2.0` en todos los archivos de fase, `README.md`, `01-marco-conceptual-y-citas.md`, `09-cronograma-y-dependencias.md` y `VERSION`.

### Pendiente
- Documento de arquitectura del "banco v2" (Kubernetes) — a producir dentro de la ejecución de Fase 3 §3.0, no en este plan.
- Decidir Helm vs. Kustomize (checklist de `04-fase3...`).
- Definir los 3 niveles concretos (corto/medio/largo) del horizonte de entrenamiento de Fase 7 §3.4, coordinado con Fase 5.
- Validación bibliográfica de las nuevas citas del dominio H (verificar versión/compatibilidad de Kubernetes/Chaos Mesh, no solo existencia bibliográfica) — se suma al ítem ya existente de Fase 1 §1.4.
- Validación bibliográfica de las fuentes candidatas de v0.1.0 (dominios B-G), aún no realizada.

## [0.1.0] - 2026-08-15

### Añadido
- Primera versión completa del plan de trabajo, derivada de `PlanTrabajo.txt`, tras auditoría directa del código del banco experimental (`generic-app/index.js`, `traffic_generator.py`, `deploy-zone.sh`, `zone*.json`, `Arch_Diagram.md`, `create-tables.sql`, dashboard de Grafana, `envoy.yaml.template`).
- `README.md`: diagnóstico verificado, objetivos general/específicos, mapa de dependencias entre fases, gobernanza documental (versionamiento SemVer del plan, formato ADR), 5 preguntas abiertas para el usuario.
- `01-marco-conceptual-y-citas.md`: espacio de citas organizado en 7 dominios (A-G), con las fuentes verificadas por el usuario marcadas ✅ y las candidatas de esta sesión marcadas como pendientes de validación bibliográfica.
- `02` a `08`: las 7 fases del plan, cada una con Objetivo, Diagnóstico actual (grounded en código real), Marco conceptual aplicable, Checklist, Entregables, Herramientas, Riesgos/bloqueos, Dependencias y Definition of Done.
- `09-cronograma-y-dependencias.md`: orden de ejecución, justificación del paralelismo entre Fase 2/3/4, 8 hitos de validación cruzada (H1-H8).

### Decisiones registradas
- D (transversal): Fase 2 y Fase 4 se tratan como un mismo componente de ingeniería ("motor de comportamiento") documentado en dos archivos separados por claridad temática, pero a ejecutarse coordinadamente — ver `README.md §4`.
- D (transversal): se prioriza *profundidad sobre amplitud* en la taxonomía de 20 fallos de Fase 4 por defecto, sujeto a confirmación del usuario (pregunta abierta #5).

### Pendiente (no resuelto en esta versión)
- 5 preguntas abiertas sin responder por el usuario (ver `README.md §6`): alcance de herramientas de chaos engineering de terceros, Compose vs. Kubernetes, disponibilidad de cómputo/GPU, volumen mínimo de captura, priorización final de los 20 fallos.
- Validación bibliográfica de las fuentes no marcadas ✅ en `01-marco-conceptual-y-citas.md` (ítem explícito del checklist de Fase 1).
- Ninguna fase ha sido ejecutada — este plan es 100% prospectivo a la fecha de esta versión.

---
*Formato de entrada esperado para futuras versiones:*

```
