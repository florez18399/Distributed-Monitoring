# 13 — Marco conceptual: de topología a serie temporal

**Versión del plan:** 0.14.0 · **Creado:** 2026-09-05
**Página:** https://claude.ai/code/artifact/cb9f055d-1d22-43c8-ba8f-ff47b1b277aa
(fuente en `artefactos-fase3/marco-complejidad-y-ventaneo.html`)

> Responde a las cinco preguntas de `12-preguntas-de-orientacion.md` que el usuario
> marcó como «requieren profundización y un marco conceptual»: **A2, B2, B3, D1, D2**.
> Todas las cifras de este documento están medidas sobre el banco con las
> arquitecturas A y B desplegadas (corpus: 3 221 118 filas, 461 h).

---

## Parte I — La arquitectura como número

### I.1 Por qué el vector no se colapsa a un escalar

Una variable experimental necesita **orden** y **distancia**. El vector de §3.1 las da
midiendo el grafo declarado. El despliegue de B dio la razón empírica de no reducirlo:

| Componente | arq-a | arq-b |
|---|---|---|
| \|V\| | 5 | 6 |
| \|E\| | 3 | 6 |
| **profundidad** | **4** | **3** |
| fan-out máx | 1 | 2 |
| fan-in máx | 1 | 2 |
| cíclico | no | no |
| tipos de nodo | 2 | 3 |
| tipos de arista | 1 | 2 |
| prop_stateful | 0,00 | 0,17 |
| *saltos esperados* (nuevo) | 1,609 | 3,803 |
| *saltos medidos* | 1,608 | 3,801 |

**B es más compleja que A en siete componentes y menos en uno**: es más ancha y más
heterogénea, pero más plana. Cualquier escalar decide en silencio si la profundidad pesa
más que la anchura, y esa decisión no la respalda ninguna literatura.

### I.2 (B2) `capacidad.py` contiene dos máquinas que no se tocan

Comparten el manifiesto de entrada y nada más:

- **Presupuesto** — responde *¿cabe?*. Usa el `kind` de cada nodo para sumar memoria.
  `COSTO = PISO_GLOBAL + Σᵢ(INFRA_POR_ZONA + COSTO_ARQUITECTURA(i))`.
  Hoy con A y B: 896 + (784+544) + (656+576) = 3 456 Mi de 11 956 disponibles.
  Hace visible el hallazgo incómodo: **el broker de una arquitectura (656 Mi) cuesta más
  que la arquitectura entera (576 Mi)**. Ese es el argumento completo de T-708 y de F2.
- **Vector** — responde *¿cuán compleja?*. No conoce el host. Recorre el grafo.

**Consecuencia para T-018:** no es «guardar la salida del script», es **extraer la
segunda máquina a su propio módulo** y que `capacidad.py` lo importe. La tabla
`banco.arquitecturas` guarda `(id, manifiesto, vector, saltos_esperados, desplegado_en)`
— el manifiesto **completo**, para poder reconstruir un resultado de Fase 7 sin depender
del árbol de ficheros.

### I.3 (B3) Qué es un costo unitario

Tres números distintos que se confunden: `requests` (lo que el planificador reserva —
**es lo que el modelo suma**), `limits` (el techo del cgroup) y el RSS observado (el
resultado, no la entrada).

| Tipo de nodo | declarado | en reposo | ratio | estado |
|---|---|---|---|---|
| stateless-service | 128 Mi | 50–63 Mi | 0,4–0,5× | medido |
| gateway | 32 Mi | 2–3 Mi | 0,1× | medido |
| cache | 32 Mi | 4 Mi | 0,1× | **proyectado** |
| queue (Kafka) | 656 Mi | 643–647 Mi | 0,98× | proyectado |
| stateful-service | 192 Mi | — | — | sin desplegar |

**La lectura ingenua («sobra memoria, recortar») es la equivocada**, y el banco ya pagó
por ella: T-031 — Grafana con `limits` de 224 Mi contra un conjunto de trabajo de 374 Mi
no murió por OOM, entró en GC continuo y quemó **2 219m** de CPU; al subir el límite,
**6m**. Un límite mal puesto no falla, **degrada** — y una degradación del host es
indistinguible de un fallo inyectado.

**El `cache` es el mejor ejemplo.** Medido: 1 clave, 1,04 MB lógicos, 4 Mi de contenedor.
Pero su `maxmemory` declarado es **24 MB**, y hoy no está haciendo de cache sino de
contador. El día que Fase 4 lo use como blanco de *noisy neighbor* —su razón de existir—
tendrá que llenarse, y 24 MB de datos más overhead están **por encima** de los 32 Mi
proyectados. La proyección no es conservadora: es probablemente **insuficiente**, y medir
en reposo lo habría ocultado.

**Protocolo de T-027:** (1) poner al nodo en su régimen real —el `cache` lleno hasta
`maxmemory`, el `queue` con su retención, un `stateless-service` bajo tasa de campaña—;
(2) medir el **pico**, no la media, en una ventana que incluya una campaña; (3) declarar
el margen por separado y con su razón, como se hizo con Chaos Mesh (75 Mi medidos en
reposo → 128 reservados).

### I.4 (A2) `saltos_esperados` sí es declarable

La fórmula ingenua daba 1,76 contra 1,608 medidos (9 % de desfase). **El desfase entero
se explica con dos cosas que también están declaradas:**

1. **El tráfico no entra siempre por la cabeza.** El bloque `trafico` reparte los estados
   de persona: en A, 91,5 % entra por `catalog-api`, 4,5 % por `orders-api`, 4,0 % por
   `auth-api` — y una transacción que entra por el último eslabón vale 1 salto.
2. **Un nodo que falla no propaga.** El 5xx se decide *antes* de llamar aguas abajo, así
   que la probabilidad efectiva es `s(origen) · p`, con `s` = supervivencia del escenario
   declarado: 0,95 para NORMAL/DEGRADED/BURSTY, **0,50 para CHAOS**.

```
filas(v) = 1 + Σ_{w∈hijos(v)}  s(v) · p(v→w) · filas(w)
E[saltos/tx] = Σ_v  entrada(v) · filas(v)
```

| | predicho | medido | error |
|---|---|---|---|
| arq-a | 1,609 | 1,608 | **0,06 %** |
| arq-b | 3,803 | 3,801 | **0,04 %** |

Y no cuadra por compensación: **las siete aristas coinciden dentro del 0,4 %**. La más
llamativa es `payments → auth`: declarada 0,80, predicha 0,4000 (porque `payments-api` es
CHAOS), realizada **0,4005**.

**Condición para que sea reproducible:** la mezcla de entrada no está en el manifiesto —
sale de `PERSONA_MIX` y las matrices de transición del generador. `saltos_esperados` es
una propiedad de *la arquitectura bajo un perfil de tráfico*. Hay que exportar el perfil
como artefacto versionado antes de que el número entre en un resultado de Fase 7.

**Consecuencia:** T-035 se parte en dos. `saltos_esperados` en el vector declarado, y
**`brecha_saltos` = medido − predicho** como estadístico por ventana del Eje 2 (familia
«calidad»). La brecha pasa de ser el error del modelo a ser **todo lo que ocurre y no
está declarado**: reintentos, timeouts, saturación, un fallo que corta cadenas. Con la
brecha en 0,05 % ese canal por fin tiene cero significativo.

### I.5 Dos comprobaciones incidentales

- **El *join* es real y visible sin instrumentar nada.** `inventory-api` 309 ms,
  `pricing-api` 3 196 ms. Secuencial daría 3 505 ms; paralelo, `max` = 3 196.
  `edge-api` mide **3 232 ms** = max + 36 ms propios. Sobre 317 491 peticiones.
- **La arista `shared-state` sigue invisible en trazas, con efecto visible.** No es un
  salto HTTP, nunca llega al `access.log`. Su contador va por 287 336. Esa asimetría es
  el sustrato del *noisy neighbor* de Fase 4 y del fallo gris de `[Huang-2017]`.

---

## Parte II — El tiempo como número

### II.1 Los tres parámetros del ventaneo

**Ventana (W)** = ancho del cubo · **Estadístico** = la función que lo colapsa ·
**Stride (s)** = cuánto se avanza. La granularidad decide *cuántas columnas*; W y s
deciden *cuántas filas* tiene la matriz y **qué tan independientes** son.

### II.2 (D1) La ventana está apretada por los dos lados

**Cota inferior — un estadístico necesita muestras.** Últimas 24 h, granularidad A:

| Servicio | media W=30 s | p05 | cobertura 30 s | 60 s | 300 s |
|---|---|---|---|---|---|
| a/auth-api | 3,5 | 1 | **62 %** | 71 % | 92 % |
| a/payments-api | 5,2 | 1 | 69 % | 78 % | 95 % |
| a/orders-api | 9,7 | 1 | 79 % | 86 % | 99 % |
| a/catalog-api | 21,3 | 2 | 84 % | 89 % | 100 % |
| b/ledger-api | 20,2 | 1 | 88 % | 93 % | 100 % |
| b/inventory-api | 21,0 | 2 | 90 % | 94 % | 100 % |
| b/pricing-api | 21,0 | 2 | 90 % | 94 % | 100 % |
| b/edge-api | 22,0 | 2 | 90 % | 94 % | 100 % |

El banco **nunca para** (las 2 881 ventanas de 30 s del periodo tienen tráfico): los
huecos son de servicio, no de banco. Con W=30 s, `auth-api` **no tiene ninguna fila en el
38 % de las ventanas** y en el 5 % peor tiene una. Un p95 sobre una muestra es esa
muestra; una curtosis sobre una muestra no existe. Las familias «forma» y «dispersión»
del Eje 2 no son calculables ahí. Y el 38 % de vacíos obliga a una decisión de imputación
que nadie ha tomado (cero miente, arrastrar fabrica autocorrelación, NaN es honesto y
ninguno de los cuatro modelos lo acepta crudo).

**Hallazgo no previsto: la cota inferior depende de la topología.** En A la cadena
adelgaza (`auth` recibe el 7 % de `catalog`); en B el fan-out sale con p=1,00 y los cuatro
servicios quedan en un rango del 9 %. **La misma ventana de 30 s es holgada para B y está
rota para A.** Fijar una ventana común pone a la arquitectura «simple» en desventaja por
una razón ajena a su complejidad — amenaza directa al eje principal de la tesis.

**Cota superior — la ventana es el suelo del tiempo de detección.** Con W=300 s y
s=150 s el retardo mínimo estructural es 150 s y el esperado ~225 s *para cualquier modelo
y cualquier fallo*: comparar USAD contra OmniAnomaly con esa resolución es comparar dos
números dominados por la elección de ventana. Y un fallo de 60 s queda diluido 5× —
varios del catálogo de Fase 4 (*changepoint*, *fail-stop*) son de duración corta.

**Consecuencia:** el barrido de 3 ventanas se mantiene, pero **el primer paso es subir la
tasa**. Criterio sobre el **p05**, no sobre la media (hoy `auth-api` promedia 3,5 pero su
p05 es 1: las personas llegan a ráfagas). Objetivo propuesto: **p05 ≥ 20 filas por ventana
en el servicio más pobre**, para la ventana más corta del barrido. Mientras no se alcance,
**la adecuación de muestreo es una covariable del eje de complejidad** y hay que
reportarla en cualquier comparación A contra B.

### II.3 Stride, solapamiento y fuga

Con s = W/2 cada punto comparte la mitad de sus filas con el vecino. Tres consecuencias:

1. La serie está **autocorrelacionada por construcción** (es la mitad de la razón de
   solapar), así que dos puntos contiguos no son dos observaciones independientes.
2. **El número de ventanas no es el número de muestras efectivas.** Las 326 h de A dan
   39 136 ventanas a W=60/s=30, pero solo **19 568** tramos disjuntos — un factor `W/s`.
   Al reportar volumen para el eje 3.4 hay que decir cuál de los dos se usa.
3. **El corte no cae entre dos ventanas: cae dentro de una.** Con s=W/2 hay exactamente
   una que cruza; en general `W/s − 1`.

### II.4 (D2) La partición: la pregunta estaba bien, el riesgo era otro

La recomendación original («por campaña, porque partir por tiempo deja que el modelo vea
el mismo fallo en train y test») vigilaba un riesgo que **este banco no tiene**: el
protocolo de Fase 7 §2 es no supervisado y entrena *únicamente* sobre ventanas `NORMAL`.
Ningún fallo puede filtrarse porque ninguna ventana con fallo entra jamás al
entrenamiento. **Todos los fallos están del lado de la evaluación, siempre.**

Lo que sí filtra, de más barato a más caro de cerrar:

| Fuga | Mecanismo | Cómo se cierra |
|---|---|---|
| **de solapamiento** | las ventanas que cruzan el corte tienen filas a ambos lados | purgar una franja de **ancho W** (no s) en cada corte |
| **de régimen** | si la campaña corre a una tasa que el entrenamiento nunca vio, el modelo marca *la tasa*, no el fallo — y acierta por la razón equivocada | que el tramo de entrenamiento cubra el rango completo del controlador de tasa, **y verificarlo** |
| **de calibración** | si el umbral se elige mirando la campaña de evaluación, todas las métricas salen optimistas | un **tercer** tramo `NORMAL` disjunto, solo para fijar el umbral |

La tercera es la que más daño hace y la que más se comete; `[Wu-2021-Benchmark]` advierte
exactamente de esto para *ground truth* sintético, que es todo el de este banco.

**Consecuencia — la partición es de tres vías, no de dos:**
`entrenamiento` (NORMAL largo, cubriendo el rango de tasas) · `calibración` (NORMAL
posterior y disjunto, separado por una purga de ancho W) · `evaluación` (las campañas,
íntegras, nunca tocadas antes de reportar). **`banco.datasets.particion` necesita el valor
`calibracion`**, que hoy no tiene.

Y **«por campaña» sigue vivo como otro experimento**: reservar tipos de fallo completos
responde «¿generaliza a un fallo que no vio?». Eso no es la partición train/test, es una
ablación **dentro** del conjunto de evaluación — y es la que da sentido a la hipótesis de
transferencia de TranAD (Fase 7 §1).

### II.5 Qué soporta el corpus de hoy

| arq-a NORMAL | arq-b NORMAL | campañas | ventanas evaluables |
|---|---|---|---|
| 326 h · 39 136 ventanas | 135 h · 16 171 ventanas | **0** | **0** |

Volumen de entrenamiento sobra por cualquier criterio de los cuatro papers. No hay una
sola ventana con fallo inyectado: el dataset se puede construir y validar
*estructuralmente* hoy, pero la casilla «validar contra una campaña conocida» no se cierra
hasta que Fase 4 corra. El orden del cronograma era el correcto.

---

## Tareas que abre o modifica

| id | cambio |
|---|---|
| **T-035** | se parte en dos: `saltos_esperados` (declarado) y `brecha_saltos` (estadístico del Eje 2, familia calidad) |
| **T-018** | empieza extrayendo el vector a su propio módulo; la tabla guarda el manifiesto completo |
| **T-027** | protocolo explícito: régimen real → pico, no media → margen declarado aparte |
| **T-037** *(nueva)* | exportar el perfil de tráfico (`PERSONA_MIX` + matrices) como artefacto versionado; sin él `saltos_esperados` no es reproducible |
| **T-038** *(nueva)* | subir la tasa hasta p05 ≥ 20 filas/ventana en el servicio más pobre, antes del barrido de ventanas |
| **T-039** *(nueva)* | añadir `calibracion` a `banco.datasets.particion` e implementar la purga de ancho W en el job de ventaneo |

---

*Versión del plan: 0.14.0*
