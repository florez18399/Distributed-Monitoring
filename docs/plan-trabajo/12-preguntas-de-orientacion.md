# 12 — Preguntas de orientación: qué debe medir el banco y cómo se configura

**Versión del plan:** 0.27.0 · **Última edición:** 2026-09-26 · **Creado:** 2026-08-31
**Página:** https://claude.ai/code/artifact/d68e6eac-e5d1-46d1-bd6b-2a355a593d88 (fuente en `artefactos-fase3/preguntas-de-orientacion.html`)
**Respondido:** 2026-09-05. Las cinco que pedían profundización (A2, B2, B3, D1, D2) se desarrollan en
`13-marco-conceptual-complejidad-y-ventaneo.md` — página: https://claude.ai/code/artifact/cb9f055d-1d22-43c8-ba8f-ff47b1b277aa

> Este documento no es un checklist de tareas. Es el conjunto de **decisiones que
> nadie ha tomado todavía** y que, cada una, cambia lo que el banco produce.
> Están escritas como preguntas porque su respuesta es del autor de la tesis, no
> del agente: son elecciones de diseño experimental, no de implementación.
>
> Cada pregunta lleva: **qué bloquea**, **las opciones con su consecuencia real**,
> y una **recomendación razonada**. Responder una pregunta = escribir la respuesta
> aquí y abrir/cerrar las tareas que dependan de ella.
>
> Orden: las del bloque A son las que más cambian aguas abajo. Si solo se puede
> responder un bloque hoy, que sea el A.

---

## A. Unidad de análisis — qué es «un evento» para esta tesis

### A1 · ¿La serie temporal cuenta **transacciones** o **saltos**? *(T-DUP7)*

`banco.trazas` tiene **una fila por salto**: la identidad de fila es
(`id_transaccion`, `id_recurso`), y hoy hay **1,608 saltos por transacción**
(invariante histórica, estable en dos regímenes de carga que difieren ×6). Toda
la Fase 5 se apoya en un `count()` por ventana — pero nunca se ha dicho de qué.

**Bloquea:** el job de ventaneo de Fase 5, y con él el Eje 2 entero.

| Opción | Consecuencia |
|---|---|
| **Transacciones** (`uniqExact(id_transaccion)`) | Es la unidad de negocio: una petición de usuario, un evento. Pero un *retry storm* o un *cascading propagation* — que multiplican saltos sin crear transacciones nuevas — se vuelven **invisibles** en la serie |
| **Saltos** (`count()`) | Captura la propagación, que es la mitad del objeto de estudio. Pero un fallo que tumba transacciones enteras se **diluye**: perder una transacción de 4 saltos y una de 1 salto no se distingue de perder dos de 2,5 |
| **Ambas, como dos estadísticos** | El formato largo de `banco.series` hace que añadir un estadístico no cueste esquema (por eso se eligió, T-CD6). El cociente saltos/transacción se vuelve **una serie más** — y es justo la que delata la amplificación |

> **Evidencia nueva del 2026-08-31.** Al desplegar la arquitectura B esta pregunta dejó de
> ser teórica. La comprobación G2 del banco —«0 duplicados sobre (`id_transaccion`,
> `id_recurso`)», establecida por T-DUP1— **falló**, y no por un defecto: en B,
> `ledger-api` es llamado por `inventory-api` **y** por `pricing-api` dentro de la misma
> transacción. Esas dos filas no son un duplicado, son dos saltos distintos al mismo
> destino. La identidad de fila que T-DUP1 estableció era correcta **solo mientras toda
> topología fuera un árbol**; para una topología arbitraria hay que incluir al llamador:
> (`id_transaccion`, `id_recurso`, `id_consumer`). Ver `BITÁCORA` §16.4.
>
> Consecuencia directa para esta pregunta: en una DAG, «cuántos saltos» y «cuántas
> transacciones» divergen mucho más que en una cadena — A mide **1,609** saltos/transacción
> y B **4,03**. Elegir una sola de las dos unidades hace que las dos arquitecturas no sean
> comparables entre sí, que es el eje de la tesis.

**Recomendación: las dos, y además el cociente.** El coste marginal es cero en
formato largo, y la diferencia entre ambas *es señal*, no ruido: una campaña de
Fase 4 que dispare `saltos/transacción` de 1,61 a 3,0 sin mover el conteo de
transacciones es exactamente la firma de un retry storm. Descartar una de las dos
ahora es tirar esa firma antes de haberla visto.


**RTA A1** Procedamos con ambas. Pero verifiquemos:
 1. El id_recurso del consumidor debe llegar en las solicitudes a las otras apis que consuma, como id_recurso
 2. Hacemos un cambio en la traza, agregaremos un id_correlation que se envie desde consumidor a servicio 

 de esta manera determinamos en las trazas la relacion entre recursos(servicios) y la relacion entre transacciones(que son unicas), pero ese correlation_id sera el que se propaga

> **Verificado contra el banco el 2026-09-26.** De los dos puntos de la RTA, el primero **ya está
> cumplido** y el segundo **es redundante**:
>
> 1. `id_consumer` ya trae al llamador cualificado (`b/edge-api-1`, `b/pricing-api-1`,
>    `external/user-window-…`), que es exactamente lo que pedía el punto 1.
> 2. `id_transaccion` **ya se propaga entre saltos**: medido en 5 minutos de arq-b, 245
>    transacciones de 3 saltos, 516 de 4 y 256 de 5, todas agrupadas correctamente. Un
>    `id_correlation` adicional duplicaría lo que esa columna ya hace.
>
> La relación entre recursos y entre transacciones se obtiene hoy de
> `(id_transaccion, id_consumer, id_recurso)`. Lo que **sí** falta, y se encontró buscando esto, es
> **E-35: la resolución temporal es de 1 segundo**, así que los saltos de una transacción no pueden
> ordenarse causalmente.
>
> **Decisión del usuario 2026-09-26:** se arregla E-35 y `id_correlation` se **aplaza al *retry
> storm*** de Fase 4 L3, que es donde por primera vez habrá dos transacciones distintas causadas por
> la misma acción de usuario y hará falta un id que las agrupe (o un contador `intento`). Evita una
> columna sin consumidor. Ambos cambios abren frontera y están **congelados** hasta que se resuelva
> la base comparativa (`artefactos-fase7/marco-comparativo-arquitecturas-2026-09-26.md`).

### A2 · ¿«Saltos por transacción» entra en el **vector de complejidad**? *(T-035)*

El vector de §3.4 hoy es estructural y **declarado**: |V|, |E|, profundidad,
fan-out/fan-in máximos, tipos de nodo y arista, proporción stateful. Se calcula
del manifiesto sin desplegar nada. «Saltos por transacción» es **medido**: sale
de las trazas y depende de las probabilidades de llamada, no solo del grafo.

**Bloquea:** T-035, y la comparabilidad entre arquitecturas de Fase 7.

| Opción | Consecuencia |
|---|---|
| No entra | El vector sigue siendo puramente declarativo y calculable antes de desplegar. Pero dos arquitecturas con el mismo grafo y probabilidades distintas (0,4 vs. 0,95) tienen el **mismo vector** y comportamiento radicalmente distinto |
| Entra como **métrica declarada** (esperanza analítica del número de saltos, derivable de las probabilidades del manifiesto) | Sigue siendo calculable sin desplegar, y sí distingue esos dos casos. Para la arquitectura A: `1 + 0,4 + 0,4·0,5 + 0,4·0,5·0,8 = 1,76` esperado contra **1,608 medido** — la diferencia son los 5xx que cortan la cadena antes de tiempo |
| Entra como **métrica medida** | Es la verdad, pero exige haber desplegado y generado tráfico; deja de poder usarse para *predecir* el costo de una arquitectura antes de levantarla |

**Recomendación: las dos, y separadas.** El vector declarado gana una entrada
(`saltos_esperados`, calculable del manifiesto) y el informe de cada arquitectura
registra además el medido. La **brecha entre ambos** es un dato en sí: mide
cuánta cadena se está perdiendo por errores, y es un indicador de salud de la
arquitectura que hoy nadie está mirando.

**RTA A2** Sobre esto haremos un marco conceptual y un analisis mas detallado, para ver como esta
ahora y cuales serian los vectores esperados.

> **Resuelta 2026-09-05 en `13-marco-conceptual-complejidad-y-ventaneo.md` §I.4.** Entra como
> **metrica declarada**: el desfase de 9 % que hacia dudar se explica entero con dos cosas que
> tambien estan declaradas —la mezcla de entrada del bloque `trafico` y el factor de supervivencia
> del escenario (0,95 NORMAL/DEGRADED/BURSTY, 0,50 CHAOS)—. Con ambas, el modelo predice **1,609**
> contra 1,608 medidos en A y **3,803** contra 3,801 en B: error del 0,05 %, y las siete aristas
> dentro del 0,4 %. La **brecha medido − predicho** pasa a ser un estadistico del Eje 2 con cero
> significativo. Abre T-037. 


### A3 · ¿Qué se etiqueta como anómalo en el **ground truth**: la ventana, la transacción o el servicio?

Fase 4 inyecta un fallo en un *servicio* durante un *intervalo*. Fase 7 evalúa
modelos que puntúan *ventanas*. La traducción entre ambos no está escrita.

**Bloquea:** el dashboard 6.2, el formato de `banco.datasets`, y la métrica de
evaluación de Fase 7 (precisión/recall se calculan sobre qué).

**Recomendación: la ventana, con el servicio como atributo.** Es lo que consumen
los cuatro modelos, y permite dos métricas distintas sin recalcular nada:
detección (¿marcó la ventana?) y **localización** (¿acertó el servicio?). La
segunda es la que hace interesante a GDN frente a USAD, y se pierde si el ground
truth solo dice «hubo anomalía».


**RTA A3** Las dos la ventana, con el servicio como atributo

---

## B. Topología — cuántas arquitecturas y cómo se comparan

### B1 · ¿Cuántas arquitecturas entran en el estudio final?

El plan propone **3 piloto** (A cadena, B DAG, C multi-tier asíncrono). El
presupuesto medido admite **8 más** de 4 nodos con el margen actual.

**Bloquea:** el diseño de la matriz experimental de Fase 7 y el cronograma.

| Opción | Consecuencia |
|---|---|
| Las 3 piloto | Es lo comprometido. Con 3 puntos, cualquier afirmación del tipo «la métrica de complejidad X predice la detectabilidad» tiene **3 observaciones**: no se sostiene estadísticamente, solo ilustrativamente |
| 6–8 arquitecturas | Convierte «la arquitectura» en una **variable con rango**, que es lo que §3.4 dice que la tesis necesita. El costo marginal es bajo: el chart ya las genera desde el manifiesto, y cada una cuesta ~1 200 Mi |

**Recomendación: 3 piloto para cerrar el método, y luego 3–5 variantes baratas**
(mismos tipos de nodo, distinto grafo: cadena de 6, estrella, doble diamante,
ciclo). Variar solo la topología manteniendo el resto constante es el diseño que
permite atribuir diferencias a la complejidad y no al escenario.

**RTA B1** Seguimos con las 3 piloto, pero con la posibilidad de agregar mas a la comparacion.

> **Resuelta 2026-09-26: son 4.** Esta RTA decía 3 y D-D decía 4; **la cifra vigente es 4**, y
> `arq-b` no se retira. (Hubo un paso intermedio ese día en que se consideró reducir a 2; quedó
> superado.)
>
> La objeción que motivó ese paso intermedio —con pocos puntos nada es atribuible— se resuelve
> **cambiando la unidad de agregación, no el número de arquitecturas**: los puntajes absolutos entre
> arquitecturas no son comparables, pero los **rangos dentro de cada bloque** sí lo son, y es sobre
> rangos que `[Demsar-2006]` construye la comparación de varios algoritmos sobre conjuntos de
> dificultad distinta. Cada arquitectura es un **bloque**; los bloques se multiplican además por
> ventana y por tipo de fallo, que no cuestan captura adicional. Detalle en
> `artefactos-fase7/diseno-experimental-comparacion-modelos-2026-09-26.md §5`.
Importante: Cada arquitectura debe ser aislada, es decir no compartir ningun recurso de hardware para evitar el ruido. Definamos limites de cpu y memoria para que la saturacion en una no afecte el comportamiento de las demas 

### B2 · ¿El vector de complejidad se emite como **artefacto por despliegue**? *(T-018)*

Hoy `capacidad.py` lo calcula al vuelo pero no lo guarda. Fase 7 y GDN necesitan
el grafo como entrada estructural, no como salida de consola.

**Recomendación: sí, y en la base de datos.** Mismo argumento que cerró T-CD6:
una tabla `banco.arquitecturas` (id, manifiesto, vector, fecha de despliegue)
cuesta cero infraestructura y convierte en consulta lo que si no es un fichero
suelto por despliegue. Es también lo que hace posible el panel 8.1 sin inventar
otra fuente.

**RTA B2** Si, no hay problema de almacenarlo en una base de datos, pero requiero entender mejor
como esta funcionando el vector de complejidad y el objetivo del script de capacidad.py.

> **Resuelta 2026-09-05 en `13-...` §I.2.** `capacidad.py` contiene **dos maquinas** que solo
> comparten el manifiesto de entrada: el **modelo de presupuesto** (¿cabe? — piso global + Σ por
> arquitectura) y el **vector de complejidad** (¿cuan compleja? — recorre el grafo, no conoce el
> host). T-018 empieza separandolas.

### B3 · ¿Se miden los costos reales de `stateful-service`, `cache` y `queue` antes de la arquitectura C? *(T-027)*

`capacidad.py` los marca hoy como **proyectados, no medidos** — y desde
2026-08-31 hay un nodo `cache` real corriendo (`catalogo-cache` en la
arquitectura B) del que se puede sacar la primera medida.

**Recomendación: sí, empezando por `cache`, que ya está desplegado.** Es media
hora y quita la única marca de «proyectado» que hoy contamina el presupuesto de B.

**RTA B3** Esto tampoco lo comprendo, debemos crear un marco conceptual.

> **Resuelta 2026-09-05 en `13-...` §I.3.** Un costo unitario es un `requests`, no un RSS: **el pico
> del conjunto de trabajo bajo la carga del experimento, mas un margen declarado**. Medir en reposo
> da solo una cota inferior, y actuar sobre ella es reescribir el defecto de T-031 a proposito. El
> `cache` es el contraejemplo: hoy 1 clave y 4 Mi, pero su `maxmemory` es 24 MB y cuando Fase 4 lo
> use como blanco la proyeccion de 32 Mi puede quedarse **corta**.

---

## C. Fallos y ground truth

### C1 · ¿El catálogo de 20 fallos se implementa entero, o se recorta a los que cada modelo puede distinguir?

Fase 4 §3 lista 20 tipos con su mecanismo. Implementarlos todos con rigor es,
según los propios riesgos de esa fase, el mayor consumidor de tiempo del plan.

| Opción | Consecuencia |
|---|---|
| Los 20 | Taxonomía completa y defendible. Riesgo real de que la Fase 7 se quede sin tiempo |
| Un subconjunto por **capa** (L1/L2/L3), 2–3 por capa | Cubre los tres mecanismos de inyección y permite decir algo sobre *dónde* falla la detección, no solo sobre *si* falla |
| Un subconjunto por **firma en la serie** | Elegir los fallos que producen firmas distinguibles entre sí (nivel, dispersión, forma, calidad — las 4 familias del Eje 2). Es el criterio que conecta Fase 4 con Fase 5 |

**Recomendación: el tercero, con el segundo como restricción.** Elegir 6–8
fallos tales que (a) cubran las tres capas y (b) cada uno active una familia
distinta del catálogo de estadísticos. Un fallo que no vuelve observable ningún
estadístico que no lo fuera ya no aporta al experimento, por muy citado que esté.

**RTA C1** La tercera opcion es correcta. 

### C2 · ¿El ground truth se anota **por inyección** o **por observación**?

**Recomendación: por inyección, y verificar por observación.** El CRD de Chaos
Mesh tiene la ventana exacta y es la verdad por construcción. Pero la
comprobación dirigida que pide el checklist de Fase 4 («confirmar el síntoma
esperado en las trazas») debe ser un requisito de aceptación: un fallo inyectado
que **no** deja síntoma no es ground truth, es una etiqueta falsa positiva que
envenena la evaluación de los cuatro modelos.

**RTA C2** por inyección, y verificar por observación. 


### C3 · ¿Cuál es el sustituto de la verificación externa de trazas? *(T-D1)*

`consumer-test` lee del *topic* de Kafka y es hoy la única comprobación del
pipeline **independiente** de ClickHouse. Con el recorte D hay uno solo en todo
el banco, y está en `arq-a`: la arquitectura B **no tiene verificación externa**.

| Opción | Consecuencia |
|---|---|
| Uno por arquitectura | 128 Mi × N. Recupera la simetría, revierte el recorte D |
| Ninguno, comparar con el `access.log` | Coste cero: contar líneas del `access.log` de un Envoy y contrastarlas con las filas en ClickHouse para esa ventana. Es una verificación **de extremo a extremo real**, no del transporte |
| Uno itinerante | Un solo `consumer-test` que se apunta al broker de la arquitectura que se esté verificando |

**Recomendación: la segunda.** Cuenta lo que importa (¿llegó a la base de datos
lo que Envoy escribió?) y no cuesta memoria. `consumer-test` verifica el
transporte, que es el eslabón que menos falla.


**RTA C3** Ninguno, pero midamos que las trazas activadas desde los clientes simulados sean la misma cantidad de las que se almacenan

---

## D. Series y datasets (Fase 5)

### D1 · ¿Ventana y stride **fijos** o **barrido**?

`banco.datasets` ya los guarda como columnas, así que el barrido no cuesta
esquema. Pero cada combinación es un dataset entero y un entrenamiento de los 4
modelos.

**Recomendación: 3 ventanas (30 s / 60 s / 300 s) con stride = ventana/2.**
Suficiente para mostrar que la elección de ventana cambia el resultado — que es
un hallazgo publicable en sí — sin multiplicar por diez el cómputo de Fase 7.

**RTA D1** Esto tambien requiere de una profundizacion.

> **Resuelta 2026-09-05 en `13-...` §II.2.** El barrido de 3 ventanas se mantiene, pero **no es el
> primer paso**: la ventana tiene cota inferior estadistica (con W=30 s, `auth-api` no tiene ninguna
> fila en el **38 %** de las ventanas) y cota superior metodologica (con W=300 s el retardo de
> deteccion esperado es ~225 s para cualquier modelo). Hallazgo no previsto: **la cota inferior
> depende de la topologia** — 30 s es holgada para B y esta rota para A —, asi que la adecuacion de
> muestreo es hoy una **covariable del eje de complejidad**. Primero subir la tasa hasta p05 ≥ 20
> filas/ventana en el servicio mas pobre. Abre T-038.

### D2 · ¿`train`/`test` se separan por **tiempo** o por **campaña**?

`banco.datasets.particion` acepta `train`/`test`/`mixto`, pero no dice el
criterio.

**Recomendación: por campaña, no por tiempo.** Partir por tiempo dentro de una
campaña deja fugas: el modelo ve el mismo fallo en train y test. Partir por
campaña (entreno con las campañas 1–3, evalúo en la 4) responde a la pregunta
que de verdad interesa — ¿generaliza a un fallo que no vio? — y es lo que hace
comparable el eje «horizonte de entrenamiento» de Fase 7 §3.4.

**RTA D2** Esto tambien requiere de una profundizacion.

> **Resuelta 2026-09-05 en `13-...` §II.4.** La pregunta estaba bien, el riesgo era otro: como el
> entrenamiento es **no supervisado sobre `NORMAL`**, ningun fallo puede filtrarse. Lo que si filtra
> es el **solapamiento en el corte** (purga de ancho W, no s), el **regimen de tasa** y —la peor— la
> **calibracion del umbral**. La particion es de **tres vias**: entrenamiento / calibracion /
> evaluacion, todas las de entrenamiento `NORMAL`. `banco.datasets.particion` necesita el valor
> `calibracion`. «Por campaña» sigue vivo, pero como **ablacion dentro de la evaluacion**, no como
> la particion. Abre T-039.

---

## E. Observabilidad (Fase 6)

### E1 · ¿Hace falta Prometheus / `kube-state-metrics` para el panel 6.1?

El panel de salud quiere saturación **por pod** (CPU, memoria, reinicios). Eso no
está en las trazas: las trazas dicen latencia y error, no consumo.

| Opción | Consecuencia |
|---|---|
| Sí | ~300–500 Mi más en el piso global. Da la métrica real y la correlación saturación↔latencia, que es la mitad del argumento de los fallos L2 |
| No, usar `banco-metrics` | Ya existe, cuesta cero y mide el host y los contenedores. Pero es una herramienta de línea de comandos: no hay *datasource* de Grafana que la lea |
| No, y declararlo | El panel 6.1 se limita a lo que las trazas ven |

**Recomendación: no todavía, y decidirlo con datos.** Con Chaos Mesh ya medido
(75 Mi en reposo, no los 500 supuestos) hay margen de sobra para Prometheus. Pero
la pregunta real es si Fase 4 necesita la métrica de saturación **como ground
truth** de los fallos L2 — si la respuesta es sí, deja de ser un panel bonito y
pasa a ser infraestructura obligatoria. Responder C1 primero.

**RTA E1** Si, almacenemoslo por ahora. Creo que en el futuro podemos enriquecer las trazas con informacion de saturacion por pod 

### E2 · ¿El panel comparativo 6.4 lleva su propia tabla `banco.resultados`?

**Recomendación: sí**, por el mismo argumento que cerró T-CD6: el motor ya está,
el coste marginal es cero, y la alternativa (ficheros de resultados por
ejecución) reintroduce a mano el problema de reproducibilidad que
`banco.datasets` acaba de resolver.

**RTA E2** De acuerdo

---

## F. Escala y presupuesto

### F1 · ¿Cuánto Kafka? *(T-K1, mitad de dimensionamiento)*

La mitad de versión está cerrada (`apache/kafka:4.3.1`). Queda el tamaño: hoy
son 656 Mi de `requests` y 896 Mi de `limits` **por arquitectura**, y es el
término más caro del modelo — el 55 % del costo de una arquitectura.

**Bloquea:** cuántas arquitecturas caben (B1)


**RTA F1** Dejamos kafka por ahora

**Recomendación: medir bajo carga de campaña, no en reposo.** El broker está en
630 Mi ahora mismo con una arquitectura y tráfico nominal; con retención de 2 h y
un solo *topic* de un solo consumidor, la sospecha razonable es que el
dimensionamiento actual es una herencia de la JVM por defecto y no una necesidad.
Si baja a 384 Mi, caben **3 arquitecturas más** en el mismo host.

### F2 · ¿Se mantiene una infraestructura de ingesta **por arquitectura**? *(T-708)*

Ya está decidido que sí (un broker por arquitectura), y el motivo está escrito:
Kafka es blanco de fallo en Fase 4, y compartirlo haría que un fallo inyectado en
una arquitectura alcanzara a todas. Compartirlo permitiría **15** arquitecturas
en vez de 7.

**La pregunta que queda abierta no es si compartir, sino si Kafka es blanco de
fallo de verdad.** Si ningún fallo del catálogo elegido en C1 ataca el
transporte, el argumento del aislamiento se cae y compartir el broker duplica la
capacidad del banco por cero coste conceptual. **Responder C1 antes que esta.**

**RTA F2** Un broker por arquitectura. Verificamos aislamiento de las arquitecturas y aislamiento de las zonas
---

## Cómo usar este documento

1. Responder un bloque entero de una vez (las preguntas dentro de un bloque se
   condicionan entre sí).
2. Escribir la respuesta bajo la pregunta, con fecha, igual que las decisiones
   `D-x.y` de `BITÁCORA §5`.
3. Abrir o cerrar las tareas que la respuesta desbloquee, y anotarlo en
   `ESTADO-ACTUAL.md`.

**Dependencias entre preguntas:** `C1 → E1`, `C1 → F2`, `A1 → D1`, `B1 → F1`.
`A1` y `C1` son las dos raíces: todo lo demás cuelga de ellas.

---

*Versión del plan: 0.14.0*
