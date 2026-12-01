# Diseño experimental de la comparación de modelos — Fase 7

**Fecha:** 2026-09-26 · **Versión del plan:** 0.27.0 · **Estado: PROPUESTA — las 17 con respuesta propuesta; 4 marcadas ☑ para desarrollar antes de cerrar**

> Complementa a `marco-comparativo-arquitecturas-2026-09-26.md` y **reduce su alcance**. Aquel
> documento planteaba el problema de comparar *entre* arquitecturas. La decisión del usuario del
> 2026-09-26 —**los 4 modelos se comparan sobre una misma arquitectura y una misma configuración**,
> y nunca el mismo modelo entre arquitecturas distintas— disuelve la mayor parte de ese problema.
> Lo que queda vivo de él está en §2.3.

---

## 0. Glosario

Vocabulario de diseño experimental usado en todo el documento. Se adopta la terminología estándar;
donde una sesión anterior usó una metáfora («escalera», «peldaño»), queda **retirada** en favor de
estos términos.

| término | definición en este banco |
|---|---|
| **Factor** | Variable que el experimento manipula deliberadamente. Los factores son: **modelo**, **complejidad**, **ventana**, **tipo de fallo** y **horizonte de entrenamiento**. |
| **Nivel** | Un valor concreto de un factor. Un nivel del factor complejidad **es una configuración desplegable** —un manifiesto— con su captura. `arq-a` y `arq-b` son dos niveles del factor complejidad; 300 s y 900 s son dos niveles del factor ventana. *(Sustituye a «peldaño».)* |
| **Niveles del factor complejidad** | El conjunto ordenado de configuraciones que se capturan para recorrer el eje de complejidad. *(Sustituye a «escalera».)* |
| **Tratamiento** | Lo que se compara. Aquí el tratamiento es **el modelo** (USAD, OmniAnomaly, GDN, TranAD, más las líneas base). |
| **Bloque** | Un conjunto de condiciones mantenidas constantes mientras se comparan los tratamientos. Aquí un bloque es una combinación (complejidad, ventana, tipo de fallo, horizonte): **dentro de un bloque los modelos ven datos idénticos**. |
| **Celda** | La intersección de un tratamiento y un bloque: un modelo entrenado y evaluado en un bloque, con sus semillas. Es la unidad de cómputo. |
| **Covariable** | Variable que se registra pero no se manipula, y que puede afectar al resultado: fase del ciclo simulado, estado del host, interferencia entre capturas paralelas. |
| **Coordenada del vector** | Componente del vector de complejidad: \|V\|, \|E\|, profundidad, fan-in/out máximos, tipos de nodo y arista, proporción *stateful*, `saltos_esperados`. |
| **Separabilidad** | Dos coordenadas son separables si existe un cambio que mueve una y deja la otra fija. En una cadena pura \|V\| y profundidad **no** son separables: son la misma variable (P-3). |
| **Dominancia** | Orden parcial: la configuración c₁ es menos compleja que c₂ si **ninguna** coordenada de c₁ es mayor. No exige inventar pesos, pero deja pares incomparables (P-4). |
| **Pseudo-replicación** | Tratar observaciones dependientes como independientes. Aquí: contar cada **ventana** como una muestra. El tamaño muestral del contraste es el número de **bloques** (§2.2). |
| **Rango** | Posición de un modelo entre los que compartieron el mismo bloque. Es agregable entre bloques de dificultad distinta; el puntaje absoluto no (§5). |
| **OFAT** | *One factor at a time*: mover un factor por vez. Atribuye con claridad pero es ciego a las interacciones. |
| **ROPE** | *Region of practical equivalence*: el intervalo de diferencia que se declara irrelevante. Debe fijarse **antes** de ver resultados (P-12). |

### 0.1 Ejemplo de niveles «un factor por nivel» sobre `arq-a`

Base: cadena `catalog → orders → payments → auth` con probabilidades 0,4 / 0,5 / 0,8, de donde
`saltos_esperados = 1 + 0,4 + (0,4·0,5) + (0,4·0,5·0,8) = 1,76`.

| nivel | qué cambia | \|V\| | \|E\| | prof. | fan-out máx | saltos esp. |
|---|---|--:|--:|--:|--:|--:|
| **N0** base | — | 4 | 3 | 3 | 1 | 1,76 |
| **N1** | solo las probabilidades: 0,4/0,5/0,8 → **0,8/0,9/0,9** | 4 | 3 | 3 | 1 | **3,17** |
| **N2** | solo la **forma**: cadena → estrella; `catalog` llama a los otros tres en paralelo con **0,4 / 0,2 / 0,16** | 4 | 3 | **1** | **3** | 1,76 |

**N1** es el nivel más barato que existe: cambia el manifiesto y nada más —misma imagen, mismo
grafo, **sin rediseñar topología**—. Pero triplica el tráfico entregado aguas abajo, así que **exige
recalibrar** `en_vuelo` para volver a la banda de error (§4.3).

**N2** es el contraste limpio. Las probabilidades 0,4 / 0,2 / 0,16 no son arbitrarias: son las
probabilidades **acumuladas** de la cadena, así que la estrella entrega **la misma tasa de llegadas a
cada nodo** y el mismo `saltos_esperados`. Quedan idénticos \|V\|, \|E\|, `saltos_esperados` y la
carga por servicio, y **lo único que cambia es la forma**. Lo que eso mueve es justo lo relevante: la
latencia pasa de ser **suma** de tres saltos secuenciales a **máximo** de tres paralelos, y los tres
llamados quedan correlacionados entre sí — que es la estructura que GDN explota. Casi no necesita
recalibración, porque las llegadas por nodo no cambian.

**Advertencia que hay que declarar:** N2 mueve dos coordenadas a la vez (profundidad 3→1, fan-out
1→3) porque a \|V\| y \|E\| fijos **no son independientes**: es un solo grado de libertad expresado
en dos números. Es un caso de no separabilidad (P-3), no un descuido.

Orden recomendado: **N2 antes que N1**, porque es el más limpio y el que menos recalibración exige,
aunque sea el que menos «sube» la complejidad.

---

## 1. La decisión que fija el diseño

Enunciada por el usuario:

1. Los 4 modelos (USAD, OmniAnomaly, GDN, TranAD) se comparan **sobre la misma arquitectura, con la
   misma configuración de ventana y de complejidad**.
2. **No** se compara el mismo modelo entre arquitecturas distintas: el banco no produce sintéticos
   comparables entre ellas.
3. El vector de complejidad sí sirve como **variable descriptiva** de una arquitectura y, si se
   refina, como **variable de estudio parametrizable**: la misma arquitectura medida bajo distintas
   configuraciones de complejidad.

### 1.1 Por qué esto es metodológicamente más fuerte

El diseño anterior (comparar A contra B) tenía **confusión perfecta**: A y B difieren a la vez en
topología y en diez parámetros de comportamiento, y con dos puntos ninguna diferencia es atribuible.

El diseño nuevo elimina el problema de raíz para la comparación primaria, porque **los 4 modelos ven
exactamente el mismo dataset**. Todo lo que no es el modelo —topología, calibración, política de
dependencia, ruido, fase del ciclo, campañas— queda constante **por construcción**, no por
argumento. Es la diferencia entre controlar una variable y esperar que no importe.

En vocabulario de diseño experimental: la **configuración es un bloque** y el **modelo es el
tratamiento**. Es un diseño de medidas repetidas por bloques, que es exactamente el escenario para
el que `[Demsar-2006]` desarrolló el protocolo estándar de comparación de algoritmos.

---

## 2. El diseño, en términos estándar

### 2.1 Estructura

```
bloque  b = (configuración de complejidad c, ventana w, tipo de fallo f, horizonte h)
tratamiento              m ∈ {USAD, OmniAnomaly, GDN, TranAD, + líneas base}
observación   y(m, b, s) = métrica del modelo m en el bloque b con la semilla s
```

Dentro de cada bloque, los modelos compiten sobre **datos idénticos**. Entre bloques no se comparan
modelos: se compara **cómo cambia el orden entre modelos** al moverse el bloque. Esa es la pregunta
de la tesis: *¿el ranking de detectores depende de la complejidad de la arquitectura?*

### 2.2 El error que hay que evitar: pseudo-replicación

**La unidad de análisis estadístico es el bloque, no la ventana.** Un dataset de 24 h con W = 300 s
tiene ~2 300 ventanas, pero **no son 2 300 observaciones independientes**: provienen del mismo
sistema, la misma configuración y la misma campaña. Tratarlas como muestras independientes infla la
significancia hasta volverla decorativa —cualquier diferencia sale «significativa»—.

El tamaño muestral del contraste es **el número de bloques**, y eso impone una cota de diseño
concreta: `[Demsar-2006]` recomienda el test de Friedman con post-hoc de Nemenyi para k algoritmos
sobre N conjuntos, y con k = 4 la potencia exige **N del orden de 10 o más bloques**. No 10
ventanas: 10 configuraciones/fallos/ventanas distintos. **Esto es una restricción de planeación, no
un detalle de análisis** — determina cuántas capturas hay que producir.

### 2.3 Lo que sobrevive del problema de confusión

La decisión no elimina todo. Si las configuraciones c₁…c_K difieren en complejidad **y además** en
punto de operación, el «efecto de la complejidad» vuelve a estar confundido —ahora dentro de la
familia, no entre arquitecturas—.

Añadir un nodo a una cadena cambia la complejidad **y** cambia dónde está el cuello, cuánto tráfico
llega a cada servicio y cuál es la tasa de error de la línea base. Así que la disciplina de
calibración del documento anterior sigue haciendo falta, pero **con un alcance mucho menor y mucho
más tratable**: igualar el punto de operación entre configuraciones de una misma familia, que
comparten base, en vez de entre arquitecturas ajenas.

---

## 3. Base conceptual en la literatura

### 3.1 Referencias nuevas que este diseño requiere

| clave propuesta | referencia | qué aporta |
|---|---|---|
| `[Demsar-2006]` | Demšar, J. (2006). *Statistical Comparisons of Classifiers over Multiple Data Sets*. JMLR 7, 1–30. | **El protocolo central.** Wilcoxon de rangos con signo para 2 algoritmos; **Friedman + post-hoc de Nemenyi** para varios sobre múltiples conjuntos, con el diagrama de diferencia crítica. Es exactamente la forma de este experimento con «conjunto» = bloque |
| `[Benavoli-2017]` | Benavoli, A., Corani, G., Demšar, J., & Zaffalon, M. (2017). *Time for a Change: a Tutorial for Comparing Multiple Classifiers Through Bayesian Analysis*. JMLR 18, 1–36. | Alternativa bayesiana al contraste de hipótesis nula; permite afirmar **equivalencia práctica** («estos dos modelos no difieren de forma relevante»), que el marco frecuentista no puede afirmar. Relevante porque es un resultado probable aquí |
| `[Audibert-2022-DoDNN]` | Audibert, J., Michiardi, P., Guyard, F., Marti, S., & Zuluaga, M. A. (2022). *Do deep neural networks contribute to multivariate time series anomaly detection?* Pattern Recognition 132, 108945. | **Obliga a incluir líneas base no profundas.** Compara 16 métodos convencionales, de ML y profundos sobre 5 conjuntos reales y encuentra que los profundos no dominan. Sin una línea base simple, comparar cuatro modelos profundos entre sí no dice si alguno aporta algo. Lo firman los mismos autores de USAD |
| `[Schmidl-2022-Eval]` | Schmidl, S., Wenig, P., & Papenbrock, T. (2022). *Anomaly Detection in Time Series: A Comprehensive Evaluation*. PVLDB 15(9), 1779–1797. | Evaluación sistemática de ~71 algoritmos; protocolo de comparación, y tratamiento de eficacia, **eficiencia y robustez** como dimensiones separadas |
| `[Wenig-2022-TimeEval]` | Wenig, P., Schmidl, S., & Papenbrock, T. (2022). *TimeEval: A Benchmarking Toolkit for Time Series Anomaly Detection Algorithms*. PVLDB 15(12), 3678–3681. | Precedente de infraestructura de *benchmarking* reproducible; referencia para el formato de resultados y para no reinventar el arnés de evaluación |
| `[Garg-2021-Eval]` | Garg, A., Zhang, W., Samaran, J., Savitha, R., & Foo, C.-S. (2021). *An Evaluation of Anomaly Detection and Diagnosis in Multivariate Time Series*. IEEE TNNLS 33(6), 2508–2517. | **Separa el modelo de la función de puntuación** y los varía en rejilla independiente. Muestra que una parte grande de la diferencia atribuida al modelo viene del post-procesado del error, no de la red |
| `[Tatbul-2018-RangePR]` | Tatbul, N., Lee, T. J., Zdonik, S., Alam, M., & Gottschlich, J. (2018). *Precision and Recall for Time Series*. NeurIPS 2018. | Precisión y recuerdo **por rango**, con términos separados para tamaño del solape, su **posición** y su **cardinalidad** — parametrizable según si interesa detectar pronto o detectar completo |
| `[Paparrizos-2022-VUS]` | Paparrizos, J., Boniol, P., Palpanas, T., Tsay, R., Elmore, A., & Franklin, M. (2022). *Volume Under the Surface*. PVLDB 15(11), 2774–2787. | Integra sobre un rango de **tolerancias temporales**: el resultado no depende de elegir una tolerancia concreta |

> Las ocho son **candidatas a validar** según la convención de `01-marco-conceptual-y-citas.md`:
> verificadas por búsqueda contra fuente primaria el 2026-09-26 (JMLR, PVLDB, IEEE, ScienceDirect),
> pendientes de confirmación de DOI antes de citarse en el documento final.

### 3.2 Referencias ya en el plan que este diseño activa

- `[Kim-2022-PA]` y `[Huet-2022-Affiliation]` — la elección de métrica deja de ser un detalle: con
  *point-adjustment* casi cualquier detector parece excelente, y eso borraría las diferencias que el
  experimento busca medir.
- `[Wu-2021-Benchmark]` — el *ground truth* es sintético al 100 %; si la línea base es casi
  determinista, las anomalías son triviales y los cuatro modelos empatan arriba.
- `[McCabe-1976]`, `[Bogner-2017]`, `[Newman-2010-Networks]` — de aquí sale el vector de
  complejidad; ahora hay que usarlos también para justificar **qué coordenada se varía**.
- `[DeathStarBench-2019]` — precedente de suite con topologías de distinta complejidad, pero como
  aplicaciones distintas, no como variación paramétrica de una misma.
- `[Deng-2021-GDN]` — GDN consume el grafo explícitamente, así que es **el único de los cuatro cuya
  entrada cambia** cuando cambia la configuración de complejidad. Eso lo vuelve el modelo más
  sensible al eje de estudio, y probablemente la hipótesis más interesante.

### 3.3 Sobre el precedente

Los *benchmarks* de microservicios con inyección de fallos existen (GAIA, los conjuntos del AIOps
Challenge sobre HipsterShop, AnoMod, TADBench, todos con fallos inyectados y trazas). Lo que **no**
se encontró en la búsqueda del 2026-09-26 es un banco que **varíe la complejidad topológica de forma
paramétrica y controlada** manteniendo el resto constante. Si eso se confirma tras una revisión
sistemática, es el argumento de contribución del trabajo. **Debe verificarse formalmente antes de
afirmarlo en la tesis** — una búsqueda web no es una revisión de literatura.

---

## 4. Cómo se parametriza la complejidad sobre una misma arquitectura

Es el punto que el usuario pide refinar, y tiene una dificultad que conviene enunciar antes de
proponer nada.

### 4.1 El problema: las coordenadas del vector son colineales

No se puede «subir |V| dejando lo demás igual». Añadir un servicio a la cadena sube |V|, sube |E|,
sube la profundidad y sube `saltos_esperados` **a la vez**. La mayoría de los movimientos naturales
mueven tres o cuatro coordenadas juntas, de modo que «efecto de la complejidad» sería, otra vez, un
efecto no atribuible a ninguna coordenada concreta.

Hay un movimiento que sí separa: **profundidad contra anchura a |V| y |E| constantes.** Con cinco
nodos y cuatro aristas se puede armar una cadena (profundidad 4, fan-out 1) o una estrella
(profundidad 1, fan-out 4). Mismo tamaño, misma densidad, complejidad estructural distinta. Esa es
la comparación más limpia que el banco puede producir hoy.

### 4.2 Tres formas de definir los niveles

| alternativa | cómo se construye | ventaja | costo y riesgo |
|---|---|---|---|
| **A · Índice escalar monótono** | Se define un índice compuesto de complejidad (ponderación declarada de las coordenadas, al estilo de `[Bogner-2017]`) y se construyen K configuraciones de índice creciente, sin pretender aislar coordenadas | Simple; K puede ser pequeño (4–6); el resultado se lee como «el ranking cambia con la complejidad» | No permite decir **qué** de la complejidad importa. La ponderación del índice es una decisión arbitraria que hay que defender |
| **B · Un factor por nivel** | Cada nivel cambia **una** coordenada respecto al anterior, usando los movimientos que sí lo permiten (profundidad↔anchura a \|V\| constante; densidad a \|V\| constante; `saltos_esperados` vía probabilidades a grafo constante; proporción *stateful* sustituyendo un nodo por un `cache`) | Atribuible por coordenada; es el diseño que da respuestas causales | Cada nivel es una configuración a desplegar, calibrar y capturar. Algunas coordenadas **no** son separables y hay que declarar cuáles quedan fuera |
| **C · Factorial sobre 2–3 coordenadas** | Se eligen 2 o 3 coordenadas (p. ej. profundidad × fan-out × proporción *stateful*) y se cruzan a 2 niveles: 4 u 8 configuraciones | Permite estimar **interacciones** («la profundidad solo importa cuando hay estado compartido»), que es donde estaría el hallazgo interesante | 8 configuraciones × captura completa cada una. Es el más caro y el más informativo |

**Recomendación:** las **4 arquitecturas A/B/C/D ya son los niveles de tipo A** —se diseñaron como
complejidad creciente— así que lo único que conviene añadir es **un contraste de tipo B**: la misma
arquitectura reorganizada de cadena a estrella a \|V\| y \|E\| constantes. Es la única atribución
causal limpia que el banco puede producir (§4.1) y cuesta una configuración. El factorial C queda
como ampliación. Ver P-1.

### 4.3 Qué hay que igualar entre niveles

Para que un nivel mida complejidad y no otra cosa, entre configuraciones deben mantenerse
constantes: la política de dependencia, el CV de la carga, el generador y su semilla, la
variabilidad declarada de la línea base, el catálogo de estadísticos, el ventaneo, y **el punto de
operación** —cada configuración calibrada a la misma banda de error de línea base—.

Esto reabre, en versión reducida, la discusión del documento anterior: igualar el punto de operación
**dentro de una familia** es legítimo y necesario (es control experimental); lo que se descartó fue
igualarlo **entre arquitecturas ajenas** para pretender que eran comparables.

---

## 5. Cómo conviven 4 arquitecturas con «no comparar el mismo modelo entre arquitecturas»

Las dos cosas que pidió el usuario parecen incompatibles y no lo son. La distinción que las
reconcilia es la que está en el corazón de `[Demsar-2006]`:

> **Los puntajes absolutos entre bloques no son comparables. Los rangos dentro de un bloque sí.**

Decir «USAD saca 0,78 de F1 en arq-a y 0,71 en arq-b, luego arq-a es más fácil» **no es válido**:
son sintéticos distintos, con dificultad intrínseca distinta, y la diferencia no es interpretable.
Eso es lo que el usuario descarta, y con razón.

Decir «en arq-a el orden fue TranAD > USAD > GDN > OmniAnomaly y en arq-b fue el mismo» **sí es
válido**, porque el rango se calcula **dentro** del bloque, donde todos los modelos compartieron el
mismo dataset. Precisamente por eso `[Demsar-2006]` construye todo su protocolo sobre rangos y no
sobre puntajes: para poder agregar resultados de conjuntos de dificultad incomparable.

### 5.1 Consecuencia para el diseño

Las 4 arquitecturas **son bloques**, no puntos de una curva de puntaje:

```
arq-a (|V|=4, cadena)   ─┐
arq-b (|V|=5, DAG+cache) ├─► 4 bloques × (ventana × tipo de fallo × horizonte)
arq-c (asíncrono+réplica)│    dentro de cada uno: 4 modelos + líneas base sobre datos idénticos
arq-d (superior en el vector) ─┘
```

y las preguntas que el experimento puede responder son:

| pregunta | cómo se responde | validez |
|---|---|---|
| ¿Qué modelo es mejor? | rangos medios sobre todos los bloques + Friedman/Nemenyi | **alta** — es el uso canónico de `[Demsar-2006]` |
| ¿Cambia el orden con la complejidad? | se comparan los rangos **por bloque** contra el vector de complejidad del bloque | **media** — legítima, pero con 4 bloques la potencia es baja |
| ¿Es arq-a «más fácil» que arq-b? | **no se responde** | descartada por el usuario, y correctamente |

### 5.2 Lo que esto implica sobre el número de bloques

Si el orden entre modelos coincide en las 4 arquitecturas, es evidencia fuerte de que el resultado
no depende de la topología. Si difiere, ese desacuerdo es el hallazgo — y es el que alimenta la
hipótesis del eje de complejidad.

Pero 4 bloques no alcanzan el N ≳ 10 de `[Demsar-2006]`. La salida **no** es desplegar más
arquitecturas: es que los bloques se multiplican por ventana y por tipo de fallo, y **esos dos ejes
no cuestan captura adicional** (§6). Cuatro arquitecturas × tres ventanas × cuatro tipos de fallo
son 48 bloques a partir de cuatro capturas. La niveles paramétricos **dentro** de una arquitectura
(§4) es un refinamiento opcional, no un requisito.

## 6. Costo de captura — el factor que realmente limita el diseño

> **No bloqueante (decisión del usuario, 2026-09-26).** Este cálculo se rehará **cuando pueda
> afirmarse que el banco está completo**; hasta entonces las cifras de abajo son una referencia de
> orden de magnitud para dimensionar, no un compromiso de calendario. Lo que sí conviene retener
> ahora son las dos consecuencias estructurales del final de la sección, porque afectan al diseño y
> no al cronograma.

Con `TIME_ACCELERATION = 150`: 1 día simulado = 1 h de reloj, 1 semana simulada = 7 h.

**Lo que no cuesta captura adicional:** las ventanas (se re-ventanea el mismo corpus) y los
horizontes de entrenamiento (el corto y el medio son **prefijos** del largo — se captura una vez el
más largo y se recortan los demás). Esto es importante: dos de los cuatro ejes de la tesis son
gratuitos en tiempo de reloj.

**Lo que sí cuesta captura:** cada configuración de complejidad, y cada instancia de fallo.

Estimación de orden de magnitud, a validar:

| concepto | cálculo | reloj |
|---|---|---|
| corpus NORMAL por configuración (4 semanas simuladas) | 4 × 7 h | **28 h** |
| campañas: 5 tipos × 10 instancias × (2 h sim de fallo + 2 h sim de recuperación) | 50 × 4 h sim × 150 s/h | **~8 h** |
| **total por configuración** | | **~36 h** |
| 4 arquitecturas, 2 en paralelo (presupuesto de RAM actual) | 2 × 36 h | **~72 h (3 días)** |
| 4 arquitecturas + 1 nivel adicional, 2 en paralelo | ⌈5/2⌉ × 36 h | **~108 h (4,5 días)** |

Dos consecuencias de planeación:

1. **El número de despliegues simultáneos es el multiplicador del calendario**, pero **el paralelismo
   no es gratis**: la CPU es compartida y sin techo, así que dos capturas simultáneas se interfieren y
   esa interferencia entra en el corpus. Es la misma clase de problema que E-36, con el banco como
   contaminante de sí mismo. Ver **P-17**, que propone medirla una vez.
2. **El número de instancias de fallo, no el horizonte, es lo que determina si habrá estadística de
   tiempo de detección.** Diez instancias por tipo de fallo es el mínimo razonable para dar un
   intervalo; con tres el número no es citable.

---

## 7. Protocolo de evaluación: lo que falta decidir

> **Resumen.** Cada fila está desarrollada, con sus conceptos y opciones, en §8 (P-6 a P-13).

| tema | estado | opciones y recomendación |
|---|---|---|
| **Métrica primaria** | sin decidir | *point-adjustment* queda descartado por `[Kim-2022-PA]`. Candidatas: F1 de afiliación `[Huet-2022-Affiliation]`, métricas por rango, o VUS. **Recomendación: afiliación como primaria y F1 puntual como secundaria declarada**, para poder comparar con la literatura que sigue usándola |
| **Líneas base** | **ausentes del plan** | `[Audibert-2022-DoDNN]` hace esto obligatorio: sin al menos una línea base no profunda (media móvil + umbral, PCA, *Isolation Forest*) la comparación entre los cuatro no es interpretable. **Es la carencia más grave del diseño actual** |
| **Función de puntuación** | no contemplada | `[Garg-2021-Eval]` muestra que el post-procesado del error explica buena parte de la diferencia atribuida al modelo. O se fija **una** función de puntuación común, o se cruza como factor |
| **Umbral de decisión** | en el checklist, sin criterio | Percentil del score sobre validación NORMAL, **el mismo criterio para los cuatro modelos** |
| **Semillas** | sin decidir | Varias por celda; reportar dispersión. Sin esto no se distingue una diferencia entre modelos de la varianza de inicialización |
| **Partición train/test (D2)** | abierta | Entrenamiento sobre NORMAL; el test debe contener **todos** los tipos de fallo. Partir por tiempo arriesga confundir con deriva; partir por campaña arriesga fuga del mismo tipo de fallo. **Recomendación: por tiempo para el tramo NORMAL, y estratificado por tipo de fallo en el test** |
| **Tiempo de detección** | eje de la tesis, sin definir | Hay que fijar el origen (inicio de la inyección según `banco.campanas`) y la unidad. **Depende del tamaño de ventana**, así que debe reportarse en ventanas *y* en segundos, o no es comparable entre configuraciones de W |
| **Contraste estadístico** | sin decidir | Friedman + Nemenyi `[Demsar-2006]`, o bayesiano `[Benavoli-2017]`. **Recomendación: ambos** — el primero por convención del área, el segundo porque permite concluir equivalencia práctica, que es un desenlace probable con cuatro modelos del mismo linaje |

---

## 8. Preguntas abiertas, con los conceptos para decidirlas

Cada pregunta trae **qué está en juego**, los **conceptos** necesarios, las **opciones** con su
consecuencia, una **recomendación** y la **reversibilidad** (cuánto cuesta equivocarse). Al final de
cada una hay dos marcas: `RTA:` para la respuesta y `PROFUNDIZAR:` para lo que convenga desarrollar
antes de decidir.

**Estado (2026-09-26).** **P-1 a P-10 llevan una respuesta *propuesta por mí*, no confirmada por el
usuario** —marcada explícitamente como tal—, para que baste confirmarla o corregirla. De esas diez,
**cuatro están marcadas ☑ porque no deberían cerrarse sin desarrollarlas antes**: **P-4** (cómo se
presenta el eje de complejidad), **P-5** (la potencia del contraste con pocos bloques), **P-6** (la
métrica, que conviene elegir viendo las candidatas sobre *scores* reales) y **P-10** (la única
irreversible). **P-11 a P-17 también llevan ya respuesta propuesta** (2026-09-26), ninguna marcada ☑.

---

### P-1 · ¿Cómo se definen los niveles del factor complejidad: índice escalar (A), un factor por nivel (B) o factorial (C)?

**En juego.** De aquí sale el número de configuraciones a capturar y, sobre todo, **qué tipo de
afirmación podrá hacer la tesis**: «el orden cambia con la complejidad» (A) frente a «el orden cambia
con la profundidad, y no con el fan-out» (B/C).

**Conceptos.**
- **OFAT (*one factor at a time*)** — variar un factor por vez. Atribuye con claridad pero **es
  ciego a las interacciones**: si la profundidad solo importa cuando hay estado compartido, un
  diseño OFAT no puede verlo, ni siquiera con muchos niveles. Es el resultado clásico que motivó
  los diseños factoriales.
- **Diseño factorial** — cruzar 2–3 factores a 2 niveles (2³ = 8 celdas). Es el único que estima
  **interacciones**, que es donde suele estar el hallazgo interesante.
- **Resolución de un diseño** — cuántos efectos puede separar. Con 4 bloques no se separa casi nada;
  con 8 configuraciones factoriales se separan efectos principales e interacciones de dos factores.

**Observación importante.** Las 4 arquitecturas A/B/C/D **ya son unos niveles de tipo A**: se
diseñaron como complejidad creciente. La pregunta no es si se hace A, sino **si se añade algo más**.

**Opciones.**

| | qué añade sobre las 4 arquitecturas | costo |
|---|---|---|
| **A sola** | nada; se usa lo que ya está comprometido | **0** |
| **A + un contraste B** | un solo par extra: la misma arquitectura reorganizada de cadena a estrella a \|V\| y \|E\| constantes. Es **la única atribución limpia que el banco puede producir** (§4.1) | 1 configuración |
| **A + factorial C** | interacciones entre 2–3 coordenadas | 4–8 configuraciones |

**Recomendación: A + un nivel de tipo B.** Las 4 arquitecturas ya son los niveles; el contraste
profundidad↔anchura añade la única afirmación causal limpia disponible, por el costo de una
configuración. El factorial se deja como ampliación si el presupuesto lo permite.

**Reversibilidad: alta.** Cada configuración es una captura independiente; añadir niveles después no
invalida lo capturado antes, siempre que el instrumento no cambie entre ellas.

`RTA propuesta (pendiente de confirmación):` **A + un nivel de tipo B.** Las 4 arquitecturas ya son los niveles de tipo A; se añade un único contraste de tipo B —`N2` del glosario §0.1, cadena→estrella a \|V\| y \|E\| constantes—. El factorial C queda como ampliación explícita, no descartado.

`PROFUNDIZAR:` ☐ — basta confirmar; la recomendación es reversible.

---

### P-2 · Si se añaden niveles internos a una arquitectura, ¿sobre cuál se construyen?

**En juego.** La familia elegida es la que tendrá que desplegarse varias veces, así que conviene la
mejor caracterizada y la más fácil de variar sin cambiar su identidad.

**Conceptos.**
- **Historia de calibración** — una arquitectura con más mediciones previas permite detectar antes
  si un nivel se salió del punto de operación.
- **Grados de libertad topológicos** — una cadena admite reorganizarse (estrella, árbol) a \|V\| y
  \|E\| constantes. Un DAG con `cache` ya gasta coordenadas (tipos de nodo, estado compartido) que
  quedarían fijas.

**Opciones.** `arq-a` (cadena de 4: la más medida, la más simple de reorganizar, y donde el
contraste cadena↔estrella es natural) · `arq-b` (DAG: más realista, pero su `cache` y su
`politica_dependencia = parcial` introducen coordenadas que habría que mantener constantes) · una
base nueva diseñada para ser variable desde el principio (más limpia, pero sin historia y con costo
de diseño).

**Recomendación: `arq-a`.** Es la que tiene el historial de calibración más largo y la que admite el
contraste de §4.1 sin tocar \|V\| ni \|E\|.

**Reversibilidad: alta**, mientras no se haya capturado.

`RTA propuesta (pendiente de confirmación):` **`arq-a`.** Es la más medida (tiene el historial de calibración más largo) y la única donde el contraste forma↔profundidad sale a \|V\| y \|E\| constantes sin tocar tipos de nodo.

`PROFUNDIZAR:` ☐ — basta confirmar; la recomendación es reversible.

---

### P-3 · ¿Qué coordenadas del vector definen los niveles, y cuáles se declaran **no separables**?

**En juego.** Declarar esto por adelantado es lo que evita reclamar después una atribución que el
diseño no soporta. Es una de las declaraciones de validez más importantes de la tesis.

**Conceptos.**
- **Colinealidad estructural** — en una cadena pura, `profundidad = |V| − 1`: las dos coordenadas son
  **la misma variable**, y ningún análisis las separará.
- **Coordenada declarada frente a medida** — algunas se leen del manifiesto (\|V\|, \|E\|, tipos);
  otras se derivan (`saltos_esperados`) y otras solo se miden (saltos reales).

**Mapa de separabilidad, tal como está el banco hoy:**

| par de coordenadas | ¿separable? | cómo |
|---|---|---|
| \|E\| a \|V\| constante | **sí** | añadir aristas sin añadir nodos |
| profundidad ↔ fan-out a \|V\| y \|E\| constantes | **sí** | cadena contra estrella — el contraste limpio |
| `saltos_esperados` a grafo constante | **sí, y es el más barato** | cambiar `probability` en las aristas: **no requiere redesplegar nada**, solo el manifiesto |
| proporción *stateful* a \|V\| constante | **sí** | sustituir un nodo por uno de tipo `cache`/`queue` |
| \|V\| ↔ profundidad en cadena pura | **no** | son la misma variable; hay que declararlo |

**Recomendación.** Declarar separables las cuatro primeras y no separable la última. Y **empezar por
`saltos_esperados` vía probabilidades**, porque es la única coordenada de complejidad que se mueve
sin redesplegar: es el experimento piloto más barato que existe para validar toda la cadena de
análisis antes de gastar capturas.

**Reversibilidad: alta** — es una declaración documental, no una construcción.

`RTA propuesta (pendiente de confirmación):` **Separables:** \|E\| a \|V\| fijo · forma (profundidad↔fan-out) a \|V\| y \|E\| fijos · `saltos_esperados` a grafo fijo, vía probabilidades. **No separables, y se declara:** \|V\|↔profundidad en cadena pura (son la misma variable) **y también la proporción *stateful*** —hallazgo del 2026-09-26: en el motor actual un nodo `cache` **no declara `carga` ni `umbral`** (`catalogo-cache` los tiene vacíos), así que sustituir un servicio por un `cache` cambia a la vez el tipo de nodo **y** todo su perfil de comportamiento, arrastrando el punto de operación. Con el motor de hoy esa coordenada no es limpiamente variable.

`PROFUNDIZAR:` ☐ — basta confirmar; la recomendación es reversible.

---

### P-4 · ¿El vector se reporta como vector o se colapsa en un índice escalar?

**En juego.** Si se colapsa, hace falta una ponderación, y toda ponderación es arbitraria y atacable.
Si no se colapsa, hay que poder ordenar las configuraciones de otra manera.

**Conceptos.**
- **Índice compuesto** — suma ponderada de coordenadas normalizadas, al estilo de `[Bogner-2017]`.
  Simple de graficar; el problema es que **los pesos deciden el resultado** y no hay forma empírica
  de fijarlos.
- **Orden parcial por dominancia (Pareto)** — la configuración c₁ es menos compleja que c₂ **si y
  solo si** ninguna coordenada de c₁ es mayor. No inventa pesos, pero **no todos los pares son
  comparables**: cadena de 6 y estrella de 6 no se ordenan entre sí, y eso es honesto, no un defecto.
- **Primera componente principal** — alternativa empírica al peso arbitrario, pero con 4–8
  configuraciones la PCA es inestable y no es defendible.

**Recomendación: reportar el vector y ordenar por dominancia**, eligiendo los niveles de modo que los
consecutivos **sí** sean comparables bajo dominancia. Colapsar a un escalar solo si hace
falta un eje para graficar, y entonces declarar los pesos y mostrar que la conclusión no cambia con
ponderaciones razonables alternativas (análisis de sensibilidad).

**Reversibilidad: total** — es una decisión de análisis, se puede cambiar después de capturar.

`RTA propuesta (pendiente de confirmación):` **Reportar el vector y ordenar por dominancia**, eligiendo los niveles para que los consecutivos sí sean comparables. Colapsar a escalar solo si hace falta un eje para graficar, declarando los pesos y con análisis de sensibilidad.

`PROFUNDIZAR:` ☑ — la elección entre dominancia y un índice ponderado decide cómo se presenta el eje principal de la tesis, y enlaza con B1/B2 de `12-preguntas-de-orientacion.md`, donde usted pidió entender mejor el vector de complejidad. Conviene desarrollarla con un ejemplo numérico sobre las 4 arquitecturas antes de comprometerla.

---

### P-5 · ¿Se acepta que la agregación entre arquitecturas sea **por rangos** y no por puntajes?

**En juego.** Es la pieza que hace compatible «4 arquitecturas» con «no comparar el mismo modelo
entre arquitecturas» (§5). Sin ella, o se renuncia a agregar los resultados de las 4, o se hace una
comparación inválida.

**Conceptos.**
- **Puntaje absoluto** — F1, precisión, etc. Depende de la dificultad intrínseca del dataset, que
  entre arquitecturas es distinta y desconocida. **No agregable.**
- **Rango dentro del bloque** — posición del modelo entre los competidores que vieron el mismo
  dataset. Invariante a la dificultad del bloque. **Agregable**, y es la base de `[Demsar-2006]`.
- **Pérdida de información** — el rango descarta la magnitud: «gana por poco» y «gana por mucho» se
  ven igual. Se compensa reportando los puntajes crudos **por bloque**, sin agregarlos.

**Recomendación: sí.** Rangos para agregar y contrastar; puntajes crudos publicados por bloque en un
anexo, sin promediarlos entre arquitecturas. Es exactamente la política que hace válida la respuesta
del usuario.

**Reversibilidad: total** — decisión de análisis.

`RTA propuesta (pendiente de confirmación):` **Sí: rangos para agregar, puntajes crudos publicados por bloque sin promediar entre arquitecturas.** Es la pieza que hace compatible mantener 4 arquitecturas con no comparar el mismo modelo entre ellas.

`PROFUNDIZAR:` ☑ — es la clave de todo el diseño y conviene que quede firme, no aceptada por confianza. Y arrastra una pregunta técnica sin resolver: con pocos bloques el test de Friedman tiene poca potencia, así que hay que calcular cuántos bloques hacen falta para detectar la diferencia que interesa **antes** de capturar (§2.2).

---

### P-6 · ¿Cuál es la métrica primaria, y cuál la secundaria para comparabilidad con la literatura?

**En juego.** La métrica decide el resultado. Con *point-adjustment* casi cualquier detector parece
excelente, y las diferencias que el experimento busca medir desaparecen.

**Conceptos.**
- ***Point-adjustment* (PA)** — si se detecta **un solo punto** de un intervalo anómalo, se marca el
  intervalo entero como detectado. `[Kim-2022-PA]` demuestra que con PA un detector **aleatorio**
  supera a los modelos publicados. **Queda descartado**, y conviene decirlo explícitamente.
- **Métricas por rango** `[Tatbul-2018-RangePR]` — extienden precisión y recuerdo a intervalos,
  con términos separados para **tamaño del solape, su posición y su cardinalidad**; parametrizables
  según si interesa detectar pronto o detectar completo.
- **Afiliación** `[Huet-2022-Affiliation]` — mide la **distancia temporal** entre predicción y verdad,
  normalizada contra un detector aleatorio. Es local y sensible al retardo.
- **VUS** `[Paparrizos-2022-VUS]` — integra la curva ROC/PR sobre un rango de tolerancias temporales,
  de modo que el resultado **no depende de elegir un umbral de tolerancia**.

**El criterio que decide aquí.** Uno de los tres ejes de la tesis es el **tiempo de detección**. Una
métrica puntual es ciega al retardo: detectar en el segundo 5 o en el 500 da el mismo F1. Así que la
métrica primaria **tiene que ser sensible al retardo**, lo que deja fuera al F1 puntual como primaria.

**Opciones.** Afiliación como primaria (sensible al retardo, normalizada, buena propiedad
interpretativa) · por rango con parámetros declarados (más control, más parámetros que justificar) ·
VUS (evita elegir tolerancia, pero es menos legible para un lector no especialista).

**Recomendación: afiliación como primaria**, **F1 puntual sin PA como secundaria declarada** —para
que los números sean cotejables con la literatura que la sigue usando— y **PA excluido con su
justificación citada**. Reportar las tres si el arnés lo permite: el costo de calcular varias
métricas sobre resultados ya obtenidos es despreciable.

**Reversibilidad: total** — se recalcula sobre los *scores* guardados, siempre que se guarden los
*scores* por ventana y no solo la métrica final. **Consecuencia operativa: guardar los scores crudos.**

`RTA propuesta (pendiente de confirmación):` **Afiliación `[Huet-2022-Affiliation]` como primaria** —es sensible al retardo, y el tiempo de detección es uno de los tres ejes—, **F1 puntual sin *point-adjustment* como secundaria declarada** para comparabilidad con la literatura, y **PA excluido con su justificación citada `[Kim-2022-PA]`**. **Consecuencia operativa: guardar los *scores* crudos por ventana**, o ninguna métrica se puede recalcular después.

`PROFUNDIZAR:` ☑ — hay tres familias candidatas (afiliación, por rango `[Tatbul-2018-RangePR]`, VUS `[Paparrizos-2022-VUS]`) y la elección puede cambiar el resultado principal. Lo sensato es decidirla **viendo las tres sobre los mismos *scores*** de un bloque piloto, no en abstracto.

---

### P-7 · ¿Qué líneas base no profundas entran?

**En juego.** Es la carencia más grave del diseño actual. Sin línea base, si los cuatro modelos
empatan no se distingue «los cuatro son buenos» de «el problema es trivial».

**Conceptos.**
- **Función de la línea base** — no es competir: es **acotar la dificultad de la tarea**. Da la
  escala contra la que se lee cualquier diferencia entre modelos.
- **Línea base ciega a la topología** — un detector univariante por servicio, que ignora el grafo. Es
  **la hipótesis nula de esta tesis**: si iguala a GDN, el grafo no aporta, y eso es un resultado
  publicable en sí mismo.
- **Evidencia de que hace falta** — `[Audibert-2022-DoDNN]`, de los propios autores de USAD, compara
  16 métodos y encuentra que los profundos no dominan a los convencionales.

**Opciones, por categoría.**

| categoría | candidatos | qué acota |
|---|---|---|
| trivial | predictor constante, aleatorio con la misma tasa | el piso absoluto; detecta fugas de *ground truth* `[Wu-2021-Benchmark]` |
| estadística clásica | **EWMA + umbral** por serie, residuo de ARIMA, 3σ móvil | si basta con mirar cada serie por separado |
| ML clásico | **PCA** (error de reconstrucción), *Isolation Forest*, One-Class SVM | si basta con correlación lineal entre series |

**Recomendación: tres.** (1) **EWMA univariante por serie** —la ciega a la topología, que es la nula
de la tesis—, (2) **PCA** como multivariante lineal, (3) **aleatorio calibrado** como piso y como
detector de fugas triviales. Las tres son de implementación trivial y ninguna requiere GPU.

**Reversibilidad: alta** — se pueden añadir después sobre los datasets ya capturados, sin recapturar.
Pero si se omiten en la redacción, el resultado principal queda sin escala.

`RTA propuesta (pendiente de confirmación):` **Tres líneas base:** (1) **EWMA univariante por serie** —ciega a la topología: es la hipótesis nula de la tesis, porque si iguala a GDN el grafo no aporta—, (2) **PCA** por error de reconstrucción, como multivariante lineal, (3) **aleatorio calibrado** como piso y como detector de fugas triviales `[Wu-2021-Benchmark]`. Ninguna necesita GPU.

`PROFUNDIZAR:` ☐ — basta confirmar; la recomendación es reversible.

---

### P-8 · ¿Se fija una función de puntuación común o se cruza como factor?

**En juego.** `[Garg-2021-Eval]` muestra que **buena parte de la diferencia atribuida al modelo viene
del post-procesado del error**, no de la red. Si cada modelo usa la función de su paper original, se
está comparando «modelo + post-procesado» y atribuyéndolo todo al modelo.

**Conceptos.**
- **Función de puntuación** — lo que convierte el error de reconstrucción multivariado en un escalar
  por ventana: media, máximo, error por dimensión, ajuste gaussiano/Mahalanobis, suavizado EWMA.
- **Confusión modelo↔puntuación** — es exactamente la misma clase de problema que el confusor de
  `politica_dependencia`: un parámetro fuera del objeto de estudio que cambia el resultado.

**Opciones.** Una función común para los cuatro (comparación limpia del modelo, pero se aparta de
cada paper original y hay que justificarlo) · la de cada paper (fiel a la literatura, pero el
resultado no es atribuible al modelo) · cruzarla como factor (correcto pero multiplica las celdas).

**Recomendación: una función común declarada** para la comparación primaria, **más el cruce completo
sobre una sola configuración** como control de robustez. Eso acota el costo y cubre la amenaza: si en
esa configuración el orden entre modelos no cambia al cambiar la puntuación, se puede afirmar que el
resultado no es un artefacto del post-procesado.

**Reversibilidad: media** — recalcular con otra puntuación exige haber guardado los errores de
reconstrucción por ventana, no solo los *scores*. **Consecuencia operativa: guardar los errores crudos.**

`RTA propuesta (pendiente de confirmación):` **Una función de puntuación común y declarada** para la comparación primaria, **más el cruce completo sobre una sola configuración** como control de robustez. **Consecuencia operativa: guardar los errores de reconstrucción por ventana**, no solo el *score* agregado.

`PROFUNDIZAR:` ☐ — basta confirmar; la recomendación es reversible.

---

### P-9 · ¿Cuántas semillas por celda y cómo se reporta la dispersión?

**En juego.** Si la varianza por semilla es mayor que la diferencia entre modelos, la comparación no
mide nada, y eso hay que descubrirlo **antes** de correr la matriz completa.

**Conceptos.**
- **Varianza de inicialización** — dos entrenamientos del mismo modelo con semillas distintas dan
  métricas distintas. En modelos adversariales (USAD, TranAD) la dispersión suele ser mayor.
- **Descomposición de varianza** — hay que separar varianza entre semillas, entre bloques y entre
  modelos. Solo la última es señal.
- **Pseudo-replicación, otra vez** — muchas semillas **no** compensan pocos bloques: aumentan la
  precisión de la estimación por celda, no el tamaño muestral del contraste (§2.2).

**Recomendación: 5 semillas**, mediana e IQR por celda, y —esto es lo importante— **una comprobación
previa en un solo bloque**: si la dispersión entre semillas de un mismo modelo se solapa con la
dispersión entre modelos, **parar y replantear** antes de gastar la matriz. Es una compuerta barata
que puede ahorrar todo el experimento.

**Reversibilidad: baja** — añadir semillas después obliga a reentrenar todas las celdas.

`RTA propuesta (pendiente de confirmación):` **5 semillas**, mediana e IQR por celda, y **una compuerta previa en un solo bloque**: si la dispersión entre semillas de un mismo modelo se solapa con la dispersión entre modelos, parar y replantear antes de gastar la matriz completa.

`PROFUNDIZAR:` ☐ — basta confirmar; la recomendación es reversible.

---

### P-10 · ¿Cómo se parte `train`/`validación`/`test`? (cierra D2)

**En juego.** Una partición mal hecha genera o fuga de información o falsos positivos sistemáticos, y
los dos arruinan la comparación por igual.

**Conceptos.**
- **Entrenamiento no supervisado** — los cuatro modelos se entrenan **solo con NORMAL**; el test
  contiene las campañas. Cualquier anomalía que se cuele en el entrenamiento es **contaminación**.
- **Fuga temporal** — con ventanas solapadas, una ventana de test que solape con una de
  entrenamiento comparte filas. La frontera debe respetar el ancho de ventana (es T-039: **purga de
  ancho W en cada corte**).
- **Representatividad del ciclo, y aquí está la trampa propia de este banco.** El generador tiene
  curva de fin de semana **de forma distinta**, no solo de nivel. Si el entrenamiento no contiene
  **semanas completas**, el modelo no aprende el sábado y marcará **todos** los fines de semana como
  anómalos. Eso no es un fallo del modelo: es un defecto de la partición, y produce un falso positivo
  estacional masivo que contaminaría todas las métricas.

**Opciones.** Por tiempo (natural para series; riesgo de confundir con deriva lenta si la hay) · por
campaña (garantiza que cada tipo de fallo aparezca, pero puede filtrar el mismo tipo entre
particiones) · mixta.

**Recomendación: mixta y con dos reglas duras.** Entrenamiento = las primeras K **semanas simuladas
completas** de NORMAL; validación = **una semana completa** (para fijar el umbral); test = periodo
posterior que contenga **todos** los tipos de fallo, estratificado. **Nunca partir a mitad de semana**,
y **purgar W en cada frontera** (T-039).

**Reversibilidad: alta** si el corpus es largo (se reparte de otra forma); **nula** si el corpus no
tiene semanas completas de sobra. **Consecuencia: la longitud de captura debe planearse en semanas
completas, no en días.**

`RTA propuesta (pendiente de confirmación):` **Mixta, con dos reglas duras.** Entrenamiento = las primeras K **semanas simuladas completas** de NORMAL; validación = **una semana completa** para fijar el umbral; test = periodo posterior con **todos** los tipos de fallo, estratificado. **Nunca partir a mitad de semana** (o el modelo no aprende la curva de fin de semana y marca todos los sábados) y **purgar W en cada frontera** (T-039).

`PROFUNDIZAR:` ☑ — es la única de las diez que es **irreversible**: si el corpus no tiene semanas completas de sobra, no hay forma de repartirlo bien después. Y fija la longitud mínima de captura, así que condiciona P-14 y el estimado aplazado. Conviene cerrarla con el número concreto de semanas.

---

### P-11 · ¿Cómo se define exactamente el tiempo de detección, y en qué unidad?

**En juego.** Es uno de los tres ejes declarados de la tesis y hoy no tiene definición operativa. Sin
ella, el número no es reproducible ni comparable entre configuraciones de ventana.

**Conceptos.**
- **Origen** — el inicio de la inyección, que ya está registrado en `banco.campanas`. Conviene
  distinguir el inicio de la **orden** del inicio del **efecto** (una rampa tarda en morder): son dos
  orígenes distintos y dan números distintos.
- **Piso de cuantización** — no se puede detectar más rápido que un *stride*. Con W = 300 s y stride
  150 s, el tiempo de detección mínimo posible es 150 s, **por construcción**. Comparar el tiempo de
  detección entre configuraciones de ventana sin normalizar por el stride es comparar dos reglas
  distintas.
- ***Debounce*** — ¿cuenta la primera ventana que cruza el umbral, o hacen falta k consecutivas?
  Con k = 1 el tiempo baja y los falsos positivos suben; con k = 3 al revés. **Cambia el resultado
  sustancialmente** y suele quedarse sin declarar.

**Recomendación.** Origen = inicio de inyección según `banco.campanas`; detección = **primera ventana
cuyo score cruza el umbral y cuyo solape con el intervalo inyectado es no vacío**; `k = 1` declarado
explícitamente; y reportar el resultado **en segundos y en múltiplos del stride**, con el piso de
cuantización indicado junto al número. Si además se mide el origen del efecto, reportar los dos.

**Reversibilidad: total** — se recalcula de los *scores* guardados.

`RTA propuesta (pendiente de confirmación):` **Origen** = inicio de la inyección según `banco.campanas`. **Detección** = primera ventana cuyo *score* cruza el umbral **y** cuyo solape con el intervalo inyectado es no vacío. **`k = 1`** (sin *debounce*), declarado. **Se reporta en segundos y en múltiplos del *stride***, con el piso de cuantización indicado al lado: con W = 300 s y stride 150 s, el mínimo detectable es 150 s **por construcción**, así que un tiempo de detección sin su *stride* no es comparable entre niveles de ventana. Además se registran **dos orígenes**: el de la *orden* y el del *efecto* (una rampa tarda en morder), porque dan números distintos y confundirlos exagera el retardo.

`PROFUNDIZAR:` ☐ — basta confirmar; la recomendación es reversible.

---

### P-12 · ¿Contraste frecuentista, bayesiano o los dos?

**En juego.** El desenlace más probable es que los cuatro modelos **no difieran de forma relevante**.
El marco frecuentista solo puede decir «no significativo», que es débil y a menudo se malinterpreta
como «no hay diferencia».

**Conceptos.**
- **Friedman + Nemenyi** `[Demsar-2006]` — el estándar del área; produce el **diagrama de diferencia
  crítica**, que es la figura convencional para este tipo de resultado.
- **Ausencia de evidencia ≠ evidencia de ausencia** — un contraste no significativo no permite
  afirmar equivalencia. Es la limitación que pesa justo en el desenlace más probable aquí.
- **ROPE (*region of practical equivalence*)** — el intervalo de diferencia que se considera
  irrelevante (p. ej. «menos de 0,02 de F1 de afiliación no importa»). `[Benavoli-2017]` permite
  calcular la **probabilidad posterior** de que dos modelos sean prácticamente equivalentes.
  **La ROPE debe declararse antes de ver los resultados**, o el análisis pierde su garantía.

**Recomendación: los dos**, y **declarar la ROPE ahora**. El frecuentista por convención del área; el
bayesiano porque es el único que permite concluir algo afirmativo en el escenario más probable.
Definir la ROPE es una decisión que se puede tomar hoy, sin datos, y hacerlo por adelantado es
metodológicamente más fuerte.

**Reversibilidad: total** para el análisis; **la ROPE no**, porque declararla después de ver los
resultados invalida su propósito.

`RTA propuesta (pendiente de confirmación):` **Los dos.** Friedman + Nemenyi `[Demsar-2006]` por convención del área y por el diagrama de diferencia crítica; bayesiano `[Benavoli-2017]` porque es el único que permite concluir **equivalencia práctica**, que es el desenlace más probable. **La ROPE se declara antes de ver resultados**, y propongo fijarla con un criterio y no a dedo: **la ROPE debe ser al menos tan ancha como la dispersión entre semillas** del mismo modelo (P-9). Si las semillas de un modelo varían ±0,02 de F1 de afiliación, una diferencia de 0,01 entre modelos no es interpretable, luego la ROPE no puede ser menor que eso. El número exacto sale de la compuerta de P-9.

`PROFUNDIZAR:` ☐ — basta confirmar; la recomendación es reversible.

---

### P-13 · ¿Cuántas instancias por tipo de fallo?

**En juego.** Determina si el tiempo de detección tendrá intervalo de confianza o será una anécdota.

**Conceptos.**
- **Repeticiones y precisión** — con n = 3 no hay intervalo citable; con n ≈ 10 la mediana admite un
  intervalo por percentiles. Es la diferencia entre «tardó 340 s» y «tardó 340 s (IQR 280–420)».
- **Estratificación por fase del ciclo** — la RTA de D-B del usuario establece que la fase del ciclo
  es covariable. Si las 10 instancias caen todas en fase activa, se mide un solo régimen. El valle es
  donde los detectores producen falsos positivos, es decir, la parte más informativa.
- **Independencia entre instancias** — hace falta recuperación completa entre una y la siguiente, o
  la segunda mide un sistema aún degradado. Es una cota inferior al espaciado.

**Recomendación: 10 por tipo de fallo y configuración, estratificadas por fase del ciclo** (p. ej. 5
en fase activa laborable y 5 en valle), con recuperación verificada entre instancias. Son ~8 h de
reloj por configuración (§6), es decir, el componente **más barato** de la captura.

**Reversibilidad: alta** — se pueden añadir instancias más adelante, siempre que el instrumento no
haya cambiado entre tandas.

`RTA propuesta (pendiente de confirmación):` **10 instancias por tipo de fallo y por nivel**, **estratificadas por fase del ciclo** — la mitad en fase activa laborable y la mitad en valle, porque la RTA de D-B establece la fase del ciclo como covariable y el valle es donde los detectores producen falsos positivos—, con **recuperación verificada entre instancias** (si la siguiente empieza sobre un sistema aún degradado, mide otra cosa). Son ~8 h de reloj por nivel: el componente más barato de la captura.

`PROFUNDIZAR:` ☐ — basta confirmar; la recomendación es reversible.

---

### P-14 · D-G — ¿cuáles son los tres niveles del horizonte de entrenamiento?

**En juego.** Es la decisión más barata de la lista, porque **no cuesta calendario**: los tres niveles
son prefijos de una misma captura.

**Conceptos.**
- **Prefijos** — si se captura el horizonte largo, el medio y el corto son recortes iniciales del
  mismo corpus. No hay captura adicional (§6).
- **Espaciado multiplicativo** — las curvas de aprendizaje son aproximadamente logarítmicas en el
  volumen: 1 / 2 / 3 semanas apenas se distinguen; 1 / 4 / 12 sí. Si los niveles están demasiado
  juntos, el eje «volumen de datos» del OE 1.2.3 no producirá diferencia medible y el resultado será
  no concluyente por diseño.
- **Anclaje al mínimo de la literatura** — el nivel «corto» conviene fijarlo en el volumen mínimo que
  cada paper original reporta, para poder decir si el modelo funciona en su propio régimen declarado.
- **Semanas completas** — por P-10, todo nivel debe ser un número entero de semanas simuladas.

**Recomendación: 1 / 4 / 12 semanas simuladas** (7 h / 28 h / 84 h de reloj), los tres prefijos de
una única captura de 12 semanas, y verificar que el nivel corto no quede por debajo del mínimo que
reportan USAD, OmniAnomaly, GDN y TranAD.

**Reversibilidad: alta hacia abajo** (recortar siempre se puede), **nula hacia arriba** si no se
capturó suficiente. Por eso conviene fijar el largo con holgura.

`RTA propuesta (pendiente de confirmación):` **1 / 4 / 12 semanas simuladas** (7 h / 28 h / 84 h de reloj), los tres **prefijos de una única captura de 12 semanas**. Espaciado multiplicativo, no aditivo, porque las curvas de aprendizaje son aproximadamente logarítmicas en el volumen y niveles demasiado juntos darían un resultado no concluyente por diseño. Todos en semanas **enteras** (P-10). Antes de fijarlo, verificar que el nivel corto no quede por debajo del volumen mínimo que reportan USAD, OmniAnomaly, GDN y TranAD en sus papers.

`PROFUNDIZAR:` ☐ — basta confirmar; la recomendación es reversible.

---

### P-15 · ¿Se confirma que D-E y D-H deben ser idénticas entre bloques?

**En juego.** Poco: es más una confirmación que una decisión. Pero si no se declara, vuelve a abrirse
el confusor que costó la sesión anterior.

**Conceptos.**
- **Instrumento frente a objeto de estudio** — la heterogeneidad de coste por endpoint (D-E) y los dos
  mecanismos de *fail-slow* (D-H) son propiedades del **instrumento**, no de la arquitectura. Si
  varían entre bloques, se convierten en variables independientes no declaradas.
- **Consecuencia práctica de D-H** — cada tipo de fallo debe inyectarse en **todos** los bloques. Un
  fallo presente solo en algunas arquitecturas no puede entrar en la agregación por rangos, porque el
  bloque no estaría completo.

**Recomendación: sí, idénticas**, y el catálogo de fallos inyectados debe ser **el mismo en las cuatro
arquitecturas**. Esto tiene un mordisco ya identificado: las campañas `c-010`, `c-011` y `c-012`
nombran servicios literales (R-5), así que hay que **parametrizarlas por rol declarado** antes de
usarlas como captura definitiva.

**Reversibilidad: alta** ahora; **nula** una vez capturado con catálogos distintos.

`RTA propuesta (pendiente de confirmación):` **Sí, idénticas**, y el **catálogo de fallos inyectados debe ser el mismo en las cuatro arquitecturas**: un fallo presente solo en algunas no puede entrar en la agregación por rangos, porque dejaría el bloque incompleto. **Requisito previo, y es trabajo real:** las campañas `c-010`, `c-011` y `c-012` nombran servicios literales (`inventory`, `auth`, `ledger`), así que hay que **parametrizarlas por rol declarado** —«el nodo cuello», «el nodo de entrada», «el nodo con estado»— antes de usarlas como captura definitiva. Es R-5.

`PROFUNDIZAR:` ☐ — basta confirmar; la recomendación es reversible.

---

### P-16 · E-33 (`capacidad.py`) — ¿qué prioridad tiene?

**En juego.** El usuario ya lo declaró **no bloqueante** y aplazado hasta que el banco esté completo.
Se anota aquí solo para que la razón quede registrada.

**Conceptos.**
- **Multiplicador de calendario** — el número de configuraciones desplegables en paralelo divide el
  tiempo total de captura (§6).
- **Premisas retiradas** — `capacidad.py` todavía razona con NameNode, Hive y Trino, y su «host en
  reposo» es del 2026-08-23, antes de `llama-server`. Sus cifras de margen son optimistas en al menos
  137 Mi.
- **Pero** — véase P-17: más paralelismo no es gratis, así que el número que produzca esta herramienta
  no se puede usar solo.

**Recomendación: se mantiene aplazado**, y se recalcula junto con el estimado de experimentos cuando
el banco se declare completo. Antes de usar su salida, corregir las premisas retiradas.

`RTA propuesta (pendiente de confirmación):` **Se mantiene aplazado**, como usted decidió, y se recalcula junto con el estimado de experimentos cuando el banco pueda declararse completo. Dos condiciones para cuando se retome: corregir las premisas retiradas (`capacidad.py` todavía razona con NameNode, Hive y Trino, y su «host en reposo» es del 2026-08-23) y **no usar su salida sola**, porque el número de despliegues simultáneos que la RAM permite no es el número que el experimento admite — ver P-17.

`PROFUNDIZAR:` ☐ — basta confirmar; la recomendación es reversible.

---

### P-17 · ¿Cuántas configuraciones se pueden capturar simultáneamente? — y una tensión que conviene ver ahora

**En juego.** El usuario aplazó el cálculo, y es razonable. Pero hay un concepto que **no** es un
cálculo y que conviene tener presente antes de planear capturas en paralelo, porque afecta al diseño.

**Conceptos.**
- **RAM es la restricción declarada** — es lo que `capacidad.py` modela y lo que limitó a 2 hoy.
- **La CPU es compartida y sin techo.** El `ResourceQuota` **no fija `limits.cpu`** —deliberadamente,
  para que el mecanismo de contención pueda morder—. Consecuencia: **dos arquitecturas capturando en
  paralelo compiten por CPU**, y esa competencia cambia la latencia de ambas.
- **La tensión.** Capturar en paralelo divide el calendario, pero **altera lo que se mide**: el corpus
  de cada configuración lleva dentro la interferencia de sus vecinas. Es la misma clase de problema
  que E-36 (la calibración contaminada por `llama-server`), solo que ahora el contaminante es el
  propio banco.
- **Tres salidas, ninguna gratis** — capturar en serie (limpio, pero el calendario se multiplica por
  el número de configuraciones) · fijar `limits.cpu` (aísla, pero cambia el mecanismo de contención y
  con él el fenómeno que la tesis estudia) · **medir y declarar la interferencia** (barato: comparar
  una configuración capturada sola contra la misma capturada con vecinas, y reportar la diferencia
  como covariable).

**Recomendación.** Mantener el cálculo aplazado, pero **medir la interferencia una vez** cuando se
retomen las campañas: es una comparación de dos capturas cortas de la misma configuración, cuesta
horas, y determina si el paralelismo es admisible o si el calendario tiene que ser secuencial. Es el
dato que falta para poder hacer el estimado que el usuario pide más adelante.

**Reversibilidad: alta** para la medición; **nula** para un corpus capturado en paralelo sin saber
cuánta interferencia llevaba dentro.

`RTA propuesta (pendiente de confirmación):` **Aplazado**, con una excepción barata que conviene hacer al retomar las campañas: **medir la interferencia una vez**. Dos capturas cortas de la misma configuración —una sola y otra con vecinas activas— y se reporta la diferencia como covariable. Cuesta horas y decide si el calendario puede ser paralelo o tiene que ser secuencial. Sin ese número, cualquier estimado es nominal: la CPU es compartida y **sin `limits.cpu` deliberadamente**, así que dos capturas simultáneas se contaminan entre sí igual que `llama-server` contaminó la calibración (E-36).

`PROFUNDIZAR:` ☐ — basta confirmar; la recomendación es reversible.

---

### 8.1 Resumen

| | preguntas |
|---|---|
| **Respuesta propuesta, basta confirmar** | P-1, P-2, P-3, P-7, P-8, P-9 |
| **Respuesta propuesta, pero ☑ conviene desarrollar antes de cerrar** | **P-4** (presentación del eje), **P-5** (potencia con pocos bloques), **P-6** (elegir métrica sobre *scores* reales), **P-10** (irreversible) |
| **Respuesta propuesta, basta confirmar** | P-11, P-12, P-13, P-14, P-15 |
| **Aplazadas por el usuario** | P-16, P-17 (estimado de experimentos; P-17 pide medir la interferencia del paralelismo) |

**Las tres cuya postergación sale más caro**, porque condicionan la captura y no se arreglan después:
**P-10** (semanas completas), **P-14** (holgura del horizonte largo) y **P-15** (mismo catálogo de
fallos en los cuatro bloques).

**Dos consecuencias operativas que salen de las respuestas propuestas** y que hay que implementar en
el arnés de evaluación antes de la primera corrida, porque si no se hacen ninguna métrica ni ninguna
función de puntuación se puede recalcular después:

1. **Guardar los *scores* crudos por ventana** (de P-6).
2. **Guardar los errores de reconstrucción por ventana**, no solo el *score* agregado (de P-8).

---

## 9. Sugerencias

1. **Añadir líneas base no profundas es la corrección de mayor impacto y menor costo.** Hoy el
   diseño compara cuatro modelos profundos entre sí; si todos empatan, el resultado no distingue
   entre «los cuatro son buenos» y «el problema es fácil». `[Audibert-2022-DoDNN]`.
2. **Fijar el número de bloques antes de capturar.** El tamaño muestral del contraste es el número
   de bloques (§2.2); descubrirlo después de capturar obliga a repetir capturas de días.
3. **Capturar el horizonte largo una sola vez y recortar.** Convierte un eje de la tesis en gratuito.
4. **GDN es la hipótesis natural del eje de complejidad**, porque es el único cuya entrada cambia
   con la topología. Conviene formular esa hipótesis explícitamente antes de medir, no después.
5. **Verificar formalmente la ausencia de precedente** (§3.3) antes de reclamarlo como contribución.
6. **Preparar el diseño para el desenlace más probable**, que es que los cuatro modelos no difieran
   de forma relevante. Con un marco frecuentista eso se reporta como «no significativo», que es
   débil; `[Benavoli-2017]` permite afirmar equivalencia práctica, que es un resultado publicable.

---

## 10. Consecuencia para el congelamiento vigente

El congelamiento se levanta **parcialmente**. La razón por la que se impuso —que no había base
comparativa entre arquitecturas— queda resuelta: el diseño por bloques con agregación **por rangos**
(§5) hace compatible mantener las **4 arquitecturas** con no comparar el mismo modelo entre ellas.

- ✅ **Se puede retomar:** T-214 (recalibración) y E-35 (precisión de ms), porque son propiedades del
  **instrumento** y deben ser idénticas en todos los bloques; y las campañas de Fase 4 como **prueba
  de mecanismo**, no como captura definitiva.
- ⛔ **Sigue bloqueado:** toda captura que pretenda ser definitiva, hasta responder al menos **P-10**
  (semanas completas), **P-14** (holgura del horizonte largo) y **P-15** (mismo catálogo de fallos en
  los cuatro bloques) — las tres que no se arreglan después de capturar (§8.1).
- ⏸️ **Aplazado por el usuario:** el estimado de experimentos frente a las limitaciones del entorno
  (§6, P-16, P-17). Se calculará cuando pueda afirmarse que el banco está completo. Lo único que
  conviene hacer antes es **medir la interferencia del paralelismo** una vez (P-17), porque es el dato
  que falta para que ese estimado sea real y no nominal.
