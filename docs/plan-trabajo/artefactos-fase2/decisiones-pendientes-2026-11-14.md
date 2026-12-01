# Las dos decisiones que faltan para cerrar la Fase 2

**Fecha:** 2026-11-14 · **Versión del plan:** 0.43.0 · **Para:** elegir una opción en cada una.

> **Por qué este documento.** Después de cerrar **E-52** el camino crítico de la fase
> (`T-225 → T-214a–d → T-226`) ya no tiene bloqueo técnico. Lo que queda son dos decisiones que no
> puedo tomar yo porque no son de implementación: una cambia **qué ven los modelos** y la otra cambia
> **el punto de operación del banco**. Cada una va con sus opciones, lo que cuesta cada una, y mi
> recomendación con el motivo.
>
> El análisis largo está en Fase 2 §2.7 (D-2.12) y §«Riesgos». Aquí está lo que hace falta para
> elegir, sin volver a derivarlo.

---

## Decisión 1 — T-223: ¿el ahogo de cuota entra en el corpus que ven los detectores?

### El problema, en una frase

El banco ya se ahoga mucho —`payment-d` pierde el **31 %** de sus periodos de CPU, `price-c` el 28 %,
nueve nodos pasan del 8 %— y **en los datos no se ve**. Una ventana con 31 % de ahogo y otra con 0 %
se leen exactamente igual: el ahogo solo existe en `/sys/fs/cgroup/cpu.stat`, que no se guarda.

### La analogía que lo ordena

Piensa en el banco como un coche instrumentado y en los detectores como alguien que mira el
salpicadero. El ahogo de cuota es *el freno de mano a medio echar*: explica por qué el coche va lento,
pero no aparece en ningún indicador. Hay tres sitios distintos donde se puede poner ese dato, y no
son el mismo sitio:

- en una **hoja de taller** que solo lee el mecánico → diagnóstico;
- en la **ficha de la prueba**, al lado de «llovía, asfalto mojado» → metadato de verdad-terreno;
- en el **salpicadero**, como una aguja más que el conductor mira → entrada del modelo.

La decisión es en cuál de los tres, y **la tercera es la única que cambia el experimento.**

### Las opciones

| | opción | qué implica | coste | qué toca |
|---|---|---|--:|---|
| **A** | **Serie de diagnóstico aparte.** Un recolector muestrea `cpu.stat` a tabla nueva (`banco.recursos`), visible en Grafana y para mí al validar. **No entra en los datasets.** | El ahogo deja de ser invisible **para quien audita**, y sigue invisible para los modelos | bajo · ~1 día | tabla nueva + un panel. **No toca Fase 5 ni Fase 7** |
| **B** | **Canal más en el corpus.** Lo de A, y además `ventanear.py` lo incorpora a `banco.series` como un `estadistico` por nodo, así que los detectores lo reciben como una señal más | Los modelos pueden aprender la relación ahogo → latencia | **alto** | esquema de datasets, los tres ejes de Fase 5, **y la dimensión de entrada de Fase 7**: GDN construye un grafo sobre los canales, así que añadir uno por nodo **cambia el grafo** de las cuatro arquitecturas |
| **C** | **Metadato de verdad-terreno.** Se registra por segmento de campaña en `banco.campanas`, como ya se hace con `fase_ciclo`/`fase_ciclo_fin` | Toda ventana etiquetada dice si estaba ahogada; sirve para **excluir** o **estratificar** al evaluar | bajo-medio · ~1 día | `banco.campanas` + el ejecutor. **No cambia la entrada de los modelos** |
| **D** | **No instrumentarlo.** Sondas puntuales con `sondeo-ahogo.py` cuando haga falta | Nada que construir | 0 | nada — y queda el agujero: una ventana ahogada es indistinguible de un fallo de latencia inyectado |

### Lo que cambia según elijas

**La diferencia que importa es si el ahogo es *parte del fenómeno* o *parte del instrumento*.**

- Si es **parte del fenómeno** (opción B), entonces el ahogo de CPU es una señal legítima de
  monitorización —los sistemas reales la exportan, es una métrica estándar de cualquier clúster— y
  negársela a los modelos los deja ciegos a propósito. Pero cambia el diseño de Fase 7 **después** de
  haberlo escrito: el protocolo, los niveles del factor complejidad y las cuatro hipótesis están
  redactados sobre el conjunto de canales actual, y la de **TranAD** es la única que cruza el eje de
  complejidad. Cambiar la dimensión de entrada ahora vuelve a abrir esa comparación.
- Si es **parte del instrumento** (A + C), el ahogo es *cómo* el banco produce latencia, igual que el
  `UNIDAD_TRABAJO_MS` o el periodo CFS: una constante del aparato que se documenta en el capítulo de
  validez y no se le entrega al sujeto del experimento.

### Mi recomendación: **A + C**, y dejar B anotada como ablación futura

Tres motivos, el tercero es el que pesa:

1. **Cubre la necesidad real a coste bajo.** Lo que hoy duele es no poder *auditar* si una ventana
   estaba ahogada. A lo resuelve para el auditor y C para el etiquetado, que es donde hace falta.
2. **No reabre Fase 7.** El diseño experimental ya está escrito (`artefactos-fase7/`) y una de las
   cuatro hipótesis depende de que el conjunto de canales sea el mismo en las cuatro arquitecturas.
3. **B sigue siendo posible después, y mejor.** Con A y C hechos, B se convierte en un **experimento
   adicional** —«¿mejoran los cuatro detectores si se les da el canal de ahogo?»— que es un resultado
   publicable en sí mismo, en vez de un cambio de esquema a mitad de camino. Primero el experimento
   principal con el corpus tal como está diseñado; la ablación después.

**Si prefieres B**, el momento correcto es **ahora o nunca**: después de T-225/T-214 el corpus
etiquetado empieza a acumularse, y cambiar el esquema entonces parte el corpus en dos (lección 6).

---

## Decisión 2 — D-2.12: ¿cuánto se acelera el reloj, y con qué caudal?

### Lo primero, porque deshace un malentendido

Tu motivo para abrirla fue *«permitirá acelerar los entrenamientos y la ejecución de las campañas»*.
Hay que separarlo, porque **solo una mitad es cierta**:

- **Las campañas NO se aceleran.** Una campaña de 1 800 s dura 1 800 s de reloj de pared, antes y
  después. Las 68 seguirán costando **10,3 h** en cuatro carriles. La aceleración no las toca.
- **La captura de ciclos SÍ se acelera.** Para que un detector aprenda un ciclo necesita verlo 3–5
  veces. Un ciclo **semanal** cuesta hoy **21–35 h** de reloj; a `accel = 60` cuesta **8,4–14 h**. Ahí
  el ahorro es real y grande.

Y el hecho de fondo: **acelerar no genera más datos.** El caudal está en segundos reales (≈ 0,9 req/s
por arquitectura), así que una ventana de 60 s contiene las mismas ≈ 54 transacciones con cualquier
aceleración. Acelerar solo **mueve** los puntos que tienes: de «detalle dentro de cada periodo» a
«número de periodos». Es una manta corta.

### El criterio que hay que declarar (y hoy no existe)

Antes de elegir un número, hace falta decir **cuántos puntos por periodo se exigen** para cada ciclo
declarado. Con eso la aceleración deja de ser gusto y pasa a ser consecuencia:

> **puntos por periodo = aceleración × periodo en horas ÷ ventana en segundos**

Propongo exigir **≥ 24 puntos por periodo** para el ciclo primario —uno por hora simulada en el ciclo
diario, que es la resolución mínima con la que la forma del día sobrevive—.

### Las opciones

| | opción | 1 día | 1 semana | pts/día simulado | campaña de 1 800 s abarca | regenerar 68 descriptores |
|---|---|---|---|--:|--:|---|
| **1** | **Quedarse en 150** (hoy), ventana 300 s | 1 h | 7 h | 12 | 12 h simuladas | no |
| **2** | **150 con ventana de 60 s** | 1 h | 7 h | **60** | 12 h simuladas | no |
| **3** | **accel 60 con ventana de 60 s** | **24 min** | **2,8 h** | **24** | **30 h simuladas** ⚠️ | **sí** |
| **4** | **accel 60, ventana 60 s y λ ×2,5** (= T-224) | 24 min | 2,8 h | 24 | 30 h simuladas ⚠️ | **sí** |

⚠️ **El efecto colateral que hay que mirar:** a `accel = 60` una campaña de media hora abarca **más de
un día simulado**, así que su control y su meseta caen en **fases opuestas del ciclo**. El confusor de
fase que D-2.9 acepta como riesgo conocido pasa de molesto a dominante: estarías comparando el pico
con el valle y llamándolo «antes y después del fallo».

**La opción 4 trae un regalo aparte:** subir el caudal ×2,5 mueve la ocupación medida del 1–15 % hacia
el 25 %, **en la dirección en la que el error aparece**. Pero cuesta CPU del host y **mueve el punto de
operación que T-225 está a punto de calibrar**.

### Mi recomendación: **2 ahora, y 3 o 4 después de T-226**

La ventana de 60 s —opción **2**— te da **cinco veces más resolución sin tocar nada**: no mueve el
punto de operación, no regenera los 68 descriptores, no empeora el confusor de fase, y con 60 puntos
por día simulado el ciclo diario queda descrito de sobra. Es gratis.

Y la aceleración de verdad conviene **después de T-226**, por una razón de orden que D-2.12 ya
anotaba: el momento correcto para moverla es **antes de T-225 o después de T-226, nunca en medio**.
Hoy T-225 acaba de desbloquearse y es el camino crítico de la fase; moverle el caudal ahora es
calibrar contra un punto de operación que vas a cambiar. Cuando la línea base esté en banda y
estable, acelerar a 60 con ventana de 60 s —opción **3**— cuesta regenerar los descriptores y te deja
la semana en 2,8 h, que es lo que hace viable el ciclo semanal de D-2.11.

**Lo que NO recomiendo** es la opción 4 ahora mismo, aunque sea la más tentadora por el regalo de la
ocupación: junta dos cambios —caudal y aceleración— en el mismo movimiento, justo antes de la
calibración. Es exactamente la forma del error que acabamos de pagar en **E-62**.

---

## Resumen para decidir

| decisión | opciones | mi recomendación |
|---|---|---|
| **T-223** — el ahogo en el corpus | A diagnóstico · B canal del modelo · C metadato · D nada | **A + C**, y B anotada como ablación posterior |
| **D-2.12** — reloj y caudal | 1 statu quo · 2 ventana 60 s · 3 accel 60 · 4 accel 60 + λ | **2 ahora**; **3** (o 4) **después de T-226** |

Y una tercera, pequeña y de método, que conviene zanjar en el mismo movimiento: **E-62**, si el
checkpoint de ±5 % de T-228 se **acepta declarando** la dispersión por nodo, o se **dirime con un A/B
de un nodo** (~1 h de reloj). Recomiendo el A/B: es barato y deja el capítulo de validez sin un
«no se pudo separar».
