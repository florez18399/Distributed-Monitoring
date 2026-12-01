# Registro abierto — decisiones, errores conocidos y mejoras propuestas

**Versión del plan:** 0.50.0 · **Fecha:** 2026-12-01 · **Revisado:** 2026-10-04 (E-17 y D-K cerrados tras la purga y el reinicio del host)
**Alcance:** banco v2 en ejecución. Todo lo listado aquí está **verificado contra el banco
corriendo**, no inferido del plan. Lo que no pude verificar está marcado como tal.

> Compañero de `14-evaluacion-por-fase.md`. Aquel evalúa y ordena el trabajo; éste es el
> registro de lo que está sin decidir, lo que está roto y lo que convendría cambiar.

> **Estado tras la sesión de corrección del 2026-09-09.** Las respuestas del usuario a las
> decisiones abiertas están recogidas bajo cada una como `RTA:`, y lo que se derivaba de ellas
> está implementado. De los 15 errores conocidos hay **9 corregidos** y 6 abiertos (dos de ellos, E-16 y E-17, encontrados hoy). El detalle de cada corrección, con su
> causa raíz, está en `BITÁCORA §22`. Lo cerrado se marca ✅ y **se conserva**: un
> registro que borra lo resuelto deja de servir para saber qué ya mordió una vez.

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

RTA: NO LO IMPLEMENTAMOS

### D-B · ¿El valle del ciclo diario es un problema de muestreo o una propiedad del fenómeno?

**Bloquea:** T-038, T-041, y el criterio de validez de ventanas de toda la Fase 5.

T-038 pide «p05 ≥ 20 filas por ventana en el servicio más pobre». De madrugada el banco entero
produce ~100 filas cada cinco minutos: **el criterio es inalcanzable en el valle por diseño**, y
un sistema real tampoco tiene tráfico de madrugada.

**Recomendación: es una propiedad del fenómeno.** Las ventanas de bajo tráfico son
precisamente donde los detectores producen falsos positivos; eliminarlas del dataset sería
quitarle al experimento su parte más informativa. Aplicar el criterio **condicionado a la fase
del ciclo** y reportar la adecuación de muestreo como covariable.

RTA: EN REALIDAD ESTO DEBERIA SER CONDICIONADO POR EL GENERADOR DE TRAFICO CONFIGURABLE Y POR EL MECANISMO DE GENERACION DE CAOS QUE SE IMPLEMENTE. Es decir si tiene trafico en madrugada o no, si es grande o pequeño es algo propio de cada arquitectura simulada. *Por ejemplo podemos simular un arquitectura que se base en un sistema de cargas nocturnas, la deteccion de anomalias seria capaz de validar esas cargas como normales. Ahora mismo el generador de trafico es el mismo para todos, lo dejamos asi por ahora, pero el objetivo es simular arquitecturas con distintos comportamientos. Aplicar el criterio **condicionado a la fase
del ciclo** y reportar la adecuación de muestreo como covariable parece correcto ahora.

🔁 **RETOMADA Y CONCRETADA EL 2026-11-10 (D-2.11, T-231).** «Lo dejamos así por ahora» duró hasta que
D-2.9 tropezó con ello: el cableado para que cada arquitectura declare su perfil existe desde el
2026-09-15 (`perfil_temporal`, `traffic_generator.py:213-214`) y **ninguna de las cuatro lo usa**. T-231
sustituye la estructura fija —dos curvas llamadas `laboral`/`finde`, semana de 7 días— por una **lista
de ciclos declarados** y escribe el perfil en los cuatro manifiestos. Con eso **D-B queda cerrada** y el
ejemplo de la propia RTA —«una arquitectura basada en cargas nocturnas, y la detección capaz de validar
esas cargas como normales»— pasa a ser declarable sin tocar código. Ver **E-51**.

### D-C · Base de tiempo definitiva y ciclo semanal

**Bloquea:** T-213, T-041.

`TIME_ACCELERATION=300` (un día simulado = 2 h de reloj) está puesto pero **no decidido**. Y no
existe ciclo semanal: `DAILY_CURVE` es `% 24`. Sin ambas cosas, las escalas «jornada» y
«semana» del barrido de ventanas no existen en los datos.

Hay que fijar además la **razón ventana/periodo**, porque lo que importa no es la unidad
absoluta sino cuántas ventanas caben en un ciclo.

RTA: Probemos que un dia sea 1h de reloj. Agregamos simulacion de semana, con la config actual todos los "dias" serian lo mismo, por ahora agreguemos fines de semana que varien cambios de uso.

✅ **IMPLEMENTADO 2026-09-09.** `TIME_ACCELERATION = 150` (día simulado = 1 h de reloj,
semana = 7 h) y el reloj deja de envolver en 24 h: se descompone en `(día_de_la_semana, hora)`.
El fin de semana **no es el laborable escalado** — tiene curva propia (`CURVA_FINDE`), arranca
más tarde, pierde el pico de mediodía de oficina y su máximo se desplaza a las 18 h, al 60 %
del nivel laborable. El cambio de **forma** es deliberado: un factor multiplicativo por día
solo cambia el nivel, y es el cambio de forma lo que separa a los modelos. Un detector que
aprenda solo el ciclo diario debe fallar el sábado, que es la clase de falso positivo
estacional que la tesis quiere distinguir de una anomalía real.

🔁 **REENCUADRADO EL 2026-11-10 POR D-2.11.** La periodicidad del tráfico es un **parámetro declarado
del motor**, no un supuesto sobre los sistemas reales — que es lo que la RTA de **D-B** (§1) ya había
establecido: «es algo propio de cada arquitectura simulada». El día, la semana y la estación pasan a
ser entradas del mismo tipo en el perfil de cada arquitectura (**T-231**), y «fin de semana» pasa a ser
**una configuración**, no un concepto del código. Lo que sustituye a «cota optimista» es un límite
medible: **declarable no es aprendible** — con 1 día simulado = 1 h de reloj, aprender un ciclo pide
3–5 periodos, o sea 3–5 h para el diario, 21–35 h para el semanal y ≈ 90 h para el mensual. Ver
**E-51**.

⚠️ **REVERTIDO EN PARTE EL 2026-11-10 (D-2.9, RTA del usuario: «la instrucción es eliminar fines de
semana, en fases posteriores veremos si la agregamos de nuevo, por ahora anotada como riesgo»).** La
base de tiempo se queda (`TIME_ACCELERATION = 150`, el reloj sigue sin envolver en 24 h); lo que se
apaga es la **semana**: `CICLO_SEMANAL=0` deja `FINDE = ∅`, `FACTOR_DIA = [1,0]×7` y sin atípico
`festivo`. **La consecuencia es exactamente el párrafo de arriba leído al revés**: el banco deja de
contener la clase del falso positivo estacional, luego la tasa de falsos positivos que mida Fase 7 es
**cota optimista** y la escala «semana» de T-041 vuelve a no tener periodo propio —que era el motivo
de esta decisión—. Es una decisión explícita, no un olvido, está anotada como riesgo en Fase 2 §«Riesgos y bloqueos potenciales» y
la vuelta atrás es el interruptor. **Pendiente de redespliegue**: la imagen 2.1 no lee la variable.

### D-D · Cuántas arquitecturas, y simultáneas o secuenciales

**Bloquea:** H6, T-024, T-040, y el eje principal de la tesis.

Hoy hay **2 de 4**. Con dos puntos no se distingue una tendencia de una diferencia — es la
advertencia que el propio plan hace en Fase 7 §3.5 y que hoy se aplica a sí misma.

La sección §3.5 razonaba la imposibilidad de desplegarlas a la vez sobre un presupuesto que
**incluía Spark y HDFS, retirados el 2026-08-26**. Con dos arquitecturas el host va al 61 % de
memoria. **Hay que recalcular con `capacidad.py` antes de aceptar el despliegue secuencial**,
que arrastra una amenaza directa a la validez interna.

RTA: Corregimos la estimacion. Seguimos con 4 arquitecturas inicialmente

**RTA 2026-09-26 (definitiva): siguen siendo 4.** Hubo un paso intermedio ese mismo día en que se
habló de «2 por ahora»; **queda superado**. El objetivo es 4 arquitecturas de complejidad distinta, y
`arq-b` no se retira. La cifra vigente del plan es **4**, y con ella concuerdan el OE3 del README y
B1 (que decía 3, ahora corregida a 4).

Lo que resuelve la objeción de «con dos puntos no se atribuye nada» **no es reducir el número de
arquitecturas sino cambiar la unidad de agregación**: los puntajes absolutos entre arquitecturas no
son comparables, pero **los rangos dentro de cada bloque sí** — que es la base de `[Demsar-2006]`.
Cada arquitectura es un **bloque**, no un punto de una curva de puntaje. Detalle en
`artefactos-fase7/diseno-experimental-comparacion-modelos-2026-09-26.md §5`.

**Pendiente asociado, no bloqueante:** estimar los experimentos contra las limitaciones del entorno.
Se calculará cuando el banco pueda declararse completo (§6 y P-16/P-17 de ese documento).

### D-E · Diferenciación por endpoint (riesgo R-1)

**Bloquea:** granularidad B de Fase 5, y *partial failure por endpoint* de Fase 4.

Hoy todos los endpoints de un nodo comparten la misma distribución de `carga`. Aunque se
inyecte un fallo en un endpoint concreto, **no hay señal de fondo que lo diferencie**.
`HTTPChaos` resuelve la inyección; la diferenciación del coste sigue sin decidir.

RTA: Indefinido, por ahora. Debemos evaluar alternativas

**RTA 2026-09-26:** el usuario prefiere declararlo en el manifiesto, **pero primero hay que acotar
el riesgo experimental**: declarar coste por endpoint introduce diferencias entre arquitecturas que
el vector de complejidad no captura y que pueden viciar la comparativa final.

🟡 **REPLANTEADA, y congelada hasta que se resuelva la base comparativa**
(`artefactos-fase7/marco-comparativo-arquitecturas-2026-09-26.md §6`). El diseño que evitaría el
confusor, si se acepta, es: **un solo escalar declarado** `heterogeneidad_endpoint ∈ [0,1]` del que
se derivan los costes por endpoint con forma fija y semilla —en vez de un número libre por
endpoint—, **con el mismo valor en todas las arquitecturas** (categoría «instrumento»). Si más
adelante se quiere estudiar, se barre como factor propio sobre una misma arquitectura, nunca como
diferencia entre ellas.

### R-6 · Las campañas quedan atadas a cada arquitectura, por decisión explícita *(nuevo 2026-10-04)*

**Decisión del usuario 2026-10-04:** **no** se construye un resolutor de roles. Las campañas declaran
nodos **explícitos por arquitectura**, aunque las de `arq-a` no sirvan para `arq-b`. Se gana
simplicidad y transparencia —lo que la campaña golpea está escrito, no derivado— y se asume el riesgo.

**El riesgo que se asume, y que hay que declarar en la comparativa:** nada garantiza que la campaña
`c-0NN-a` y la `c-0NN-b` produzcan **el mismo fenómeno**. Dos vías de desalineación:

1. **El objetivo.** «La hoja de A» y «la hoja de B» pueden tener papeles distintos en su arquitectura.
2. **La intensidad.** Un parámetro absoluto no es portable: 250 ms sobre un nodo de p50 20 ms es
   catastrófico y sobre uno de 800 ms es invisible. Esto pesa **más** que el objetivo.

Si las campañas no están alineadas, el bloque de P-15 queda incompleto sin que nadie lo note, y la
agregación por rangos entre arquitecturas deja de ser válida.

**Mitigación acordada: hace falta un mecanismo evaluador de las campañas definidas** — una
herramienta que, dado el conjunto de campañas, compruebe antes de capturar que:

- cada tipo de fallo del catálogo común existe en **todas** las arquitecturas;
- los objetivos ocupan papeles equivalentes (el resolutor de roles, aunque no se use para
  *apuntar*, sigue sirviendo para **auditar**);
- las intensidades son comparables en unidades del propio nodo;
- y produce un **informe de alineación** que se archiva con el dataset.

🟡 **MITIGADO 2026-10-05.** `tools/campanas/evaluar-alineacion.py` (T-219) construido y corrido
sobre el conjunto completo de 68 campañas: cobertura completa de los 17 mecanismos, intensidades
comparables (dispersión ≤ 1,33×) y **0 desalineaciones evitables**. El riesgo de intensidad —el mayor
de los dos— queda cerrado aplicando `fraccion-plazo` **en tiempo de autoría**.

**Lo que queda abierto, y no se puede cerrar:** 8 de los 17 mecanismos apuntan a nodos de papel
estructuralmente distinto, porque `arq-b` tiene una sola hoja (que además converge) y `arq-a` es una
cadena pura (su entrada no diverge). Igualarlos exigiría borrar la diferencia entre arquitecturas.
Se **declara** en el informe de alineación, que se archiva junto al dataset. Detalle en Fase 4 §4.4.

### R-5 · Los mecanismos de Fase 2 y Fase 4 deben ser independientes de la topología *(nuevo 2026-09-26)*

**Planteado por el usuario** al decidir seguir con dos arquitecturas. Si un comportamiento o un
fallo se define apoyándose en propiedades de A o de B —que `payments` sea el cuello, que la
profundidad sea 4, que exista un `cache`—, al declarar una arquitectura nueva el mecanismo cambia de
significado y las campañas dejan de ser comparables entre arquitecturas, que es el eje de la tesis.

**Criterio de aceptación:** cada mecanismo se define sobre el **rol declarado** del nodo en el
manifiesto, nunca sobre su nombre ni su posición.

**Mordisco ya presente:** las tres campañas escritas (`c-010`, `c-011`, `c-012`) nombran servicios
literales (`inventory`, `auth`, `ledger`). Tal cual, no se pueden correr sobre una arquitectura C.


### D-F · Prometheus: decidido que entra, **y desde el 2026-11-17 tiene tarea: T-232**

**Bloquea:** panel 6.1 (saturación por pod), y el cruce de métricas de recurso con trazas.

La saturación de CPU/memoria por pod **no está en ninguna traza** y es justo lo que el
mecanismo de contención produce. Se decidió que Prometheus entra con configuración dinámica
(`kubernetes_sd_configs`, que los *labels* actuales ya soportan). No está desplegado.

Arrastra **R-3** sin resolver: el `id_recurso` de la traza es `pricing-api-1` y el *label* del
pod es `pricing-api`. Si no se reconcilian, el *join* falla **en silencio**.

RTA: Lo debemos agregar. Arreglar la parte del join. Esto nos ayudaria a determinar los fallos en cascada y las trazas relacionadas. Los sidecars de envoy pueden inyectar esos metadatos que relacionen las trazas.

**Actualización 2026-11-17.** Al cerrar **T-223** en las opciones A + C, el usuario pidió anotar
«la posibilidad de agregar Prometheus o herramientas parecidas para enriquecer las trazas con
información de cpu, memoria y demás». Es esta misma decisión, así que se hacen una sola vez: es
**T-232**. Y la sonda ya existe — comprobado contra el clúster el 2026-11-17, el kubelet de k3s
publica por contenedor `container_cpu_cfs_throttled_periods_total` y `container_cpu_cfs_periods_total`
en `/api/v1/nodes/<nodo>/proxy/metrics/cadvisor`, con CPU y memoria al lado. O sea que **el ahogo de
cuota que T-223 quería instrumentar ya se está publicando y nadie lo recoge.** Lo que falta sigue
siendo exactamente lo que esta decisión dice que falta: **el *join*, que es R-3**. Con los nombres de
hoy la regla es mecánica (`pod` hasta el penúltimo guion, más `-1`, da el `id_recurso` de la traza),
pero tiene que ir con **una aserción que falle si no empareja** — un `LEFT JOIN` que devuelva nulos
es justo la forma silenciosa de fallar que R-3 anticipa.


### D-G · Niveles del horizonte de entrenamiento

**Bloquea:** Fase 7 §3.4, OE 1.2.3.

Los tres niveles (corto/medio/largo) están sin fijar, y las cifras sobre las que se calcularían
**están desfasadas ×3**: el plan usa ~274 000 filas/día y el banco produce ~810 000.

RTA: Lo definiremos cuando tengamo el banco funcionando correctamente

### D-H · Mecanismo de *fail-slow gradual*: de terceros o nativo

**Bloquea:** T-215.

El plan lo especifica con `StressChaos` y `stress-ng --cpu-load` creciente. Con el motor actual
hay una alternativa: rampar `carga.media` por el endpoint de administración, lo que produce la
rampa **desde dentro del servicio** en vez de desde un proceso vecino. Son fenómenos
distintos —contención externa contra trabajo propio creciente— y probablemente valga la pena
tener los dos, pero hay que decidirlo explícitamente.

RTA: LOS DOS, COMO FALLOS DISTINTOS EN LA TAXONOMÍA *(2026-09-26)*

✅ **CERRADA.** Cada uno recibe su propia entrada y su propia prueba dirigida. Condiciones que
impone la decisión, derivadas de R-5:

1. **Los dos se corren en todas las arquitecturas**, nunca `StressChaos` en una y rampa en otra:
   el tipo de fallo es un factor de la matriz de Fase 7 §5, no una diferencia entre arquitecturas.
2. **`StressChaos` no está aislado.** El `ResourceQuota` no fija `limits.cpu` deliberadamente, así
   que el robo de CPU en una arquitectura puede alcanzar a la otra por el host compartido. La rampa
   por actuador no tiene ese problema. En cada campaña de contención hay que **medir la fuga**
   (instantánea de la otra arquitectura durante la campaña); si no es despreciable, o se corre una
   arquitectura a la vez o se añade `limits.cpu`.

### D-I · Presupuesto total por arquitectura y aislamiento de red

**Bloquea:** B1, T-019.

Se acordó «cada arquitectura con un presupuesto total», sin implementar. Y la `NetworkPolicy`
que haría el aislamiento equivalente a las redes Docker del v1 no existe: **hoy una
arquitectura alcanza por red a otra**.

RTA: Cada arquitectura debe ser completamente aislada, lo unico que comparten es la bd de trazas

### D-J · Tabla propia para los resultados de Fase 7

**Bloquea:** panel 6.4.

**Recomendación: `banco.resultados` en ClickHouse**, por el mismo argumento que cerró T-CD6 —
coste marginal cero y evita un cuarto formato de intercambio.

RTA: Correcto — pendiente de implementar; la tabla se crea cuando Fase 7 produzca el primer resultado.

### D-K · GPU — ⚠️ **REABIERTA el 2026-11-14**

> **Medido el 2026-11-14:** `nvidia-smi` responde «couldn't communicate with the NVIDIA driver», los
> modulos estan compilados pero **sin cargar**, y `lspci` **no muestra ningun dispositivo NVIDIA** en
> el bus —solo una VGA genérica—. El 2026-10-04 esta decision se cerro con la RTX 3060 de 12 GiB
> «conectada y libre», y hoy no lo esta. **No lo toco**: hay que comprobar si el equipo sigue siendo
> el mismo host fisico. **Qué afecta:** la Fase 7 entrena cuatro detectores profundos; sin GPU el
> entrenamiento no es imposible, pero cambia el presupuesto de tiempo del capitulo experimental y con
> el la variable «volumen de datos de entrenamiento» del OE7.

> **Medido el 2026-11-30, y responde a la pregunta de arriba: el banco corre en una MÁQUINA
> VIRTUAL.** `systemd-detect-virt` → **`kvm`**; DMI → `QEMU`, `Standard PC (i440FX + PIIX, 1996)`; y la
> «VGA genérica» de `lspci` es `1234:1111`, la tarjeta de vídeo **emulada por QEMU**. Tras el reinicio
> de ese día (**E-66**, kernel nuevo) sigue sin haber ningún dispositivo NVIDIA en el bus. La RTX 3060
> puede seguir existiendo en el anfitrión, pero **no se le pasa a la VM**. La decisión cambia de
> forma: ya no es «¿es el mismo equipo?» sino **(a) pasar la GPU a la VM (*passthrough* PCI)** o **(b)
> entrenar la Fase 7 fuera de la VM**, leyendo los datasets exportados. Efecto lateral: los
> coinquilinos que importan (E-24, E-36) pueden estar **en el anfitrión**, fuera de la vista de
> `banco-metrics`; el único rastro desde dentro es el *steal* de CPU (`/proc/stat`), ≈ 0,04 % ese día.

#### Lo que decia cuando estaba resuelta (2026-10-04)

✅ **RESUELTO 2026-10-04:** `nvidia-smi` responde — driver 595.91.07, CUDA 13.2, RTX 3060 de 12 288 MiB al 0 %. *(Revalidado el 2026-10-24: driver **595.99.02**, 1 MiB en uso, 0 %, 44 °C. La deuda que quedaba era documental: Fase 7 seguía diciendo «la GPU aún no está conectada».)* El desajuste driver/librerías se corrigió al reiniciar el host. Las estimaciones de tiempo de entrenamiento de Fase 7 ya se pueden validar empíricamente, y `banco-metrics` debería empezar a reportar el bloque de GPU.

Original: La RTX 3060 sigue **sin conectar**. Ninguna estimación de tiempo de entrenamiento de Fase 7
está validada empíricamente. El bloque de medición ya está implementado en `banco-metrics` y
empieza a reportar solo en cuanto exista el driver.

RTA:  Lo definiremos cuando tengamo el banco funcionando correctamente

---

## 2. Errores conocidos

### 2.1 Defectos que contaminan el dato

| # | defecto | evidencia | gravedad |
|---|---|---|---|
| **E-1** ✅ | ~~**Cardinalidad de `endpoint` sin acotar.**~~ **Corregido 2026-09-09:** el path malformado se sortea de un conjunto fijo de cuatro rutas inertes. Original: El path malformado del generador lleva un UUID nuevo cada vez | **9 196 de 9 212** endpoints distintos son basura; los reales son **16**. Además `endpoint` es `LowCardinality(String)`, donde esa cardinalidad estorba | **Alta** — rompe la granularidad B de Fase 5 |
| **E-2** ✅ | ~~**Los tres `503` son indistinguibles en la traza.**~~ **Corregido 2026-09-09:** columna `causa_error` (`shed`\|`deadline`\|`dependencia`\|`degradado`\|`interno`), emitida por el motor como `X-Causa` y registrada por Envoy. Original: Shedding, deadline y fallo de dependencia producen el mismo código, y la traza no lleva columna que los separe | Los contadores existen en `/api/estado` pero no viajan. `pricing-api`: 3 439 rechazadas, 0 deadlines — invisible desde la traza | **Alta** — el estadístico «tasa de timeout/omission» de Fase 5 no es calculable, y el *ground truth* de Fase 4 queda ambiguo (R-4) |
| **E-3** ✅ | ~~**El catálogo de estadísticos de Fase 5 no ve la falla gris.**~~ **Corregido 2026-09-09:** el catálogo existe (`tools/ventaneo/catalogo.py`) y lleva `tasa_degradado` y `resp_bytes_cv` — la segunda funciona sin cabecera, sobre el corpus ya capturado. Original: Define error como `status_response >= 500`; el mecanismo D responde `200` | 3 266 degradaciones (`200 · 30 B`) se etiquetarían como sanas. Y son **más rápidas** que las sanas: p95 239 ms contra 1 258 | **Alta** — sesga la variable dependiente del experimento |
| **E-16** | **`source_service` tiene cardinalidad no acotada, por la misma razón que E-1.** Lleva el identificador de sesión de la persona | **remedido 2026-10-24: 1 155 422 valores distintos de 19 470 196 filas** (antes 215 955 de 215 961); los internos son **6**. Usarlo tal cual como origen de arista da un dataset de 215 961 «aristas» de una observación cada una. Normalizado (`externo` para todo lo que venga de fuera), el banco entero tiene **11 aristas**: 6 en arq-a y 5 en arq-b, exactamente las del manifiesto | **Alta para la granularidad C** — mitigada en `catalogo.py`, pero la columna sigue así en la traza |
| **E-17b** ✅ | ~~**Los `503` que emite Envoy por su cuenta quedan sin atribuir.**~~ **Corregido 2026-09-11:** columna `flags_envoy` (`%RESPONSE_FLAGS%`), la 20ª. `causa_error` sale de una cabecera que emite la app; si la app **nunca respondió**, no hay cabecera que copiar. Las dos juntas particionan el 503: o lo explica el motor, o lo explica Envoy — y un 503 sin ninguna de las dos pasa a ser un defecto detectable del instrumento, comprobado en `verificar-e2e.sh §10` | Eran 2 filas en 42 h, distinguibles solo por el cuerpo: 95 B (respuesta local de Envoy) contra los 43 B constantes del motor | Media — pocas filas, pero eran las únicas sin causa asignable |
| **E-17** ✅ | **CERRADO: purga ejecutada.** Verificado 2026-10-04: el corpus arranca en el corte 2026-09-26 03:05, 3,64 M filas y 206 MiB, un único régimen y ninguna frontera de esquema. (Queda un **hueco de disponibilidad** 09-28 23:24 → 10-01 19:54 por apagón del host, que no es frontera de esquema pero que ningún dataset debe cruzar.) Original: Se cerraba con la purga del 2026-09-26 (`k8s/scripts/purgar-corpus.sh '2026-09-26 03:05:00'`), que deja un único régimen y elimina las tres fronteras del histórico. Pendiente de ejecutar. Original: **El corpus tiene una discontinuidad estructural el 2026-09-09.** Cinco columnas cambian de régimen ese día: `endpoint` (9 212 → ~20 valores), `tipo_operacion` (1 → 2), `query_params` (100 % `NULL` → poblado), `causa_error` (no existía) y la base de tiempo (`TIME_ACCELERATION` 300 → 150) | Las 2,6 M de filas anteriores **no son homogéneas** con las posteriores | **Alta** — ningún dataset de Fase 5 debe cruzar esa frontera. Ver §4.3 |
| **E-21** ✅ | **Causa general encontrada 2026-09-15**: las 7 aristas de A y B tenían timeout < deadline del llamado; plazos anidados en los manifiestos (sin desplegar) y aviso en el traductor. **El timeout de arista era invisible como error.** Cuando el llamador aborta (mecanismo B), el Envoy del servicio llamado registra `status_response = 0`, `flags_envoy = 'DC'` y `time_transaction ≈ timeout_ms`. Toda definición de error `status ≥ 500` lo ignora. **Mitigado 2026-09-15:** estadístico `tasa_abortada` en `catalogo.py` y en el explorador 6.5. **Sigue sin reflejarse en el panel 6.1** (5xx) | `payments-api`, 2026-09-11 → 09-15: **1,94 %** abortadas a ~2 500 ms frente a 0,13 % de shed. Su p99 (2 499 ms) es el timeout de la arista, no el nodo | **Alta** — era el fallo dominante del cuello de botella de arq-a |
| **E-22** ✅ | **Corregido y desplegado 2026-09-26** (`mock-traffic-generator:2.1`: pool por arquitectura). Verificado: 0 minutos sin tráfico en cualquiera de las dos arquitecturas. **De noche el tráfico alterna entre arquitecturas.** Con `m ≈ 0,1` el *pool* del generador es **una** persona, que elige arquitectura al azar por sesión: la otra queda sin tráfico | 77 horas simuladas sin filas (2,3 %), todas entre 22 h y 9 h sim; huecos de hasta **530 s** reales | **Media** — de noche A y B no se observan simultáneamente. Mejora: *pool* por arquitectura |
| **E-23** | **El multiplicador temporal no es lineal.** `RateController` escala *pool* (`int(10·m)`) **e** intervalo (`0,5/m`): la carga va como ≈ m² | Rango declarado valle→pico 10×; medido **67×**. R² vs m 0,955–0,970; vs m² 0,963–0,974 | Baja para el dato, **alta para la interpretación** del manifiesto |
| **E-24** | **Coinquilino del host fuera del banco** — *el proceso cambia, el defecto no.* **2026-10-24: hoy es `open-webui`** (1,61 GiB de RAM, 0,30 % de CPU), más `python3` 862 MiB y dos JVM. El original (`llama-server` + `llmster`, 100 % del swap) ya no corre. | PSI de memoria `full` = 0 el 2026-10-24; pero ninguna de esas actividades está en una traza. **E-36 es la prueba de que esto no es teórico:** la calibración del 2026-09-15 se midió con `llama-server` al 89 % y midió el inquilino, no el banco | Media — covariable a controlar **antes** de lanzar las campañas, no después |
| **E-25** ✅ | **Corregido y desplegado 2026-09-26**: `RELOJ_ORIGEN` fijo (reloj continuo tras el reinicio: siguió en «dom 09:58») y tabla `banco.reloj` con un registro cada 5 s por arquitectura; correlación reloj ↔ llegadas 0,84. **La fase del ciclo simulado no es consultable.** El reloj vive solo en memoria del generador; se reconstruye del `startTime` del pod y cambia de origen si el pod se reinicia | Revalidación 2026-09-15 §7 | Media — toda campaña y todo dataset necesitan la fase del ciclo como covariable. Mejora: registrar origen y aceleración en ClickHouse |
| **E-26** | **Las ventanas sin filas no se emiten.** El `GROUP BY` de `ventanear.py` (y del explorador 6.5) solo produce ventanas con al menos una fila: una ventana vacía es NaN implícito, no `n_filas = 0` | W = 300 s sobre 24 h de arq-a: 2 277 ventanas de 2 304 esperadas | Media — un modelo recibe huecos, no ceros, justo en el valle |
| **E-31** | **La granularidad B no sirve tal cual.** Las rutas malformadas del generador (4xx) se convierten en entidades propias con 1–2 filas por ventana, y los endpoints de poco tráfico quedan por debajo del criterio de muestreo incluso en fase activa | `verif-20260915-b-B-W300`: 10 entidades, **4 son rutas 404** (p05 = 1); `edge /checkout` y `/validate` p05 12–14 en fase activa laborable. En arq-a, B = A + rutas 404 (R-1) | **Media** — excluir `status 4xx` o las rutas malformadas de la entidad B, y decidir D-E |
| **E-35** ✅ | **CORREGIDO Y DESPLEGADO 2026-10-04 03:01.** Eran **dos** causas, no una: Envoy sin fracción **y** `parseDateTimeBestEffort`, que devuelve `DateTime` y habría truncado los ms de todas formas. Arreglado con `%START_TIME(...%3f...)%` y `parseDateTime64BestEffort(…,3)`. Verificado: transición 02:57 100 % sin ms → 03:01 **0 %**, y el orden causal de una transacción de 4 saltos ya es reconstruible (edge `.660` → hijos `.678` → ledger `.700`). Original: **La resolución temporal del corpus es de 1 segundo, no de 1 milisegundo.** La columna es `DateTime64(3)`, pero Envoy escribe `%START_TIME%` sin fracción, así que el milisegundo es siempre `000`. Con latencias de ~800 ms, **todos los saltos de una transacción caen en el mismo segundo**: la topología se reconstruye por `id_consumer`, pero el **orden causal** de la cascada no. Es cambio de esquema → abre frontera | 2026-09-26: de 6 833 filas de 5 min, **6 833 con milisegundo 0**; un único valor distinto de `ms` en todo el corpus reciente | **Alta para Fase 4** — el *ground truth* de propagación no puede ordenarse en el tiempo |
| **E-36** | **Una calibración medida sin control del host no mide el banco.** El ajuste vigente de `payments-api` (`carga` 6,0 → 5,0) se derivó de un 5,01 % de error medido el 2026-09-15 **con `llama-server` ocupando el 89 % de la CPU**. Al apagarlo, la tasa de error de línea base del banco entero cayó a **0,012 %** (3 errores en 25 324 filas, pico laborable), muy por debajo de la banda 0,5–2 % que exige D-2.3 | Comparativa 09-15 vs. 09-26 en `artefactos-fase7/marco-comparativo-arquitecturas-2026-09-26.md §3.4` | **Alta** — **T-214 se reabre**; y toda calibración futura debe registrar el estado del host como parte del resultado, no como nota al pie |
| **E-4** ✅ | ~~Dos columnas muertas~~ **Corregido 2026-09-09:** el `CHECKOUT` va por `POST` con cuerpo y el listado lleva *query string*. Original: `query_params` es `NULL` en 2 565 153 de 2 565 153 filas; `tipo_operacion` tiene **un** valor (`GET`) | Baja — ningún estadístico puede apoyarse en ellas |

| **E-37** ✅ | **El conjunto de campañas caducó sin que nada avisara.** Las 68 campañas se escribieron a las 03:43 del 2026-10-05 y los manifiestos cambiaron a las 04:10, 27 min después; las intensidades absolutas en ms seguían derivadas de los plazos viejos (`arq-a` 3000, `arq-b` 3500 → 1100/650/1250/1350) | `evaluar-alineacion.py`: 6 mecanismos *NO COMPARABLE* con dispersión de 6,7× a 12,4×. Al regenerar, **23 de 68 ficheros cambiaron** y la dispersión bajó a ≤1,07× | **Alta mientras duró** — habría etiquetado como «mismo estímulo» cosas que diferían 12×. **Corregido 2026-10-11.** Lo que sobrevivió intacto fue lo escrito como factor relativo: razón para no volver a parametrizar en ms absolutos. **Queda abierto el mecanismo:** nada ata una campaña a la versión del manifiesto con la que se generó |
| **E-38** ✅ | **El evaluador T-219 informaba mal su propio veredicto.** `avisos` se incrementaba en dos sitios —desalineaciones estructurales (§B) e intensidades no comparables (§C)— y el veredicto los imprimía con una sola etiqueta, «avisos de intensidad» | Los «18 avisos de intensidad» eran 12 estructurales + 6 de intensidad | Media — hacía parecer corregible lo que es estructural. **Corregido 2026-10-11**: contadores separados |
| **E-39** ✅ | **`desplegar.sh` activaba `consumer-test` en la primera arquitectura DE CADA INVOCACIÓN.** El recorte D de 2026-08-23 pedía «uno solo en todo el banco», pero `$primera` era por corrida: desplegar `c` y `d` por separado volvió a `d` «la primera» | Encendido en `arq-a` y `arq-d`, apagado en `arq-b` y `arq-c`: **las cuatro zonas no corrían en condiciones equivalentes**. Y corría `kafka-console-consumer --from-beginning`, que acumula el topic y muere por OOM: **31 reinicios en `arq-a` en 5 d 18 h**, al 88 % de su límite | Alta — metía un evento periódico de presión de memoria en dos de los cuatro bloques y no en los otros dos. **Corregido 2026-10-11**: `enabled: false` en las cuatro y el `$primera` eliminado del script |

| **E-40** | **La prosa de un manifiesto contradice sus propios datos, y es la prosa la que describe la calibración que funcionaba.** La `descripcion` de `arq-a.json` documenta con todo detalle el punto de operación que daba *shedding* al 1,03 %: «con `media` 6,0 la demanda de CPU en el pico es ~103m de los **120m declarados** (86 %)» y «`en_vuelo` 3 → 5, y la carga se **QUEDA** en 6,0». El bloque `nodes` del mismo fichero declara hoy `carga.media` **5,0** y `umbral.cpu` **400m** | Subir el techo de 120m a 400m quitó el *CFS throttling* que generaba los 877 ms de servicio, y con él la concurrencia y el *shedding*. `L = λ·E[S]` cayó de 0,68 a 0,024 (**29×**), lo que con `m` = 5 es un factor ≈ 2·10⁷ en la tasa de error: de 1 % a 10⁻⁹ | **Alta** — es la causa principal de que la línea base de error sea 0. Y es la forma inversa del riesgo que se vigilaba: no es que el manifiesto quedara «meramente anunciado», es que **sus datos se implementan y su prosa no, sin que nada detecte el desacuerdo**. Dos manifiestos más (`c`, `d`) citan el mismo `120m` en prosa. Medido en Fase 2 §2.5 |
| **E-41** | **El generador reparte su *pool* entre las arquitecturas desplegadas, así que desplegar una arquitectura cambia el punto de operación de las demás.** `traffic_generator.py:413`: `base_por_zona = PERSONA_POOL_SIZE / max(1, len(self.zones))`, con `PERSONA_POOL_SIZE = 10` | 5 personas por arquitectura con dos desplegadas, 3 con cuatro (`current_pool_size` redondea 2,5 → 3): desplegar `arq-c` y `arq-d` el 2026-10-05 bajó la tasa de llegadas de **todas** ~0,6× **sin que nadie tocara un parámetro de arquitectura**. Y en el valle el `max(1, …)` deja **1 sola persona** por arquitectura (verificado: `pool` = 1 con `m` = 0,10) | **Alta** — rompe la premisa de que una arquitectura es un bloque independiente: añadir un bloque altera los ya capturados, así que el corpus tiene una frontera en el 2026-10-05 que ninguna columna declara. Hay que decidir si el *pool* es **por arquitectura** (y entonces el host carga 4× más) o global declarado (y entonces la comparación entre bloques capturados antes y después del 10-05 no es válida) |
| **E-43** | **«Cuello» significa dos cosas distintas en el banco, y el plan usa las dos.** La definición declarada —máximo de `carga.media × llegada_relativa / umbral.cpu`, que es la que usa `generar-campanas.py` para apuntar las 68 campañas— da `catalog-api` en `arq-a`. `ESTADO-ACTUAL.md §1` nombraba `payments-api`, que es el nodo de **techo de CPU más bajo** | Medido con `kubectl top` contra el techo declarado, el nodo que más consume es `catalog-api` (a), `pricing-api` (b), `search-c` (c) y `edge-d` (d): **solo `arq-b` coincide con las tres definiciones**. Ninguno pasa del **2,5 %** de su `umbral.cpu` | Media — las campañas apuntan por la definición declarada, que es la correcta porque cuenta la atrición de la topología y es reproducible desde el manifiesto. **Corregido 2026-10-24** en `ESTADO-ACTUAL.md §1` y documentado en Fase 4 §4.4. Queda que el resto del plan deje de nombrar otra |
| **E-44** ✅ | ~~**`cpu_requests` solo está declarado en los manifiestos de `a` y `b`.**~~ **CERRADO 2026-11-10 (T-227):** declarado en los 17 nodos de `c` y `d` por **papel** del nodo, con el mismo criterio que `a`/`b` — **entrada 80m, intermedio 70m, hoja 50m, pesado 110m**, idéntica en las cuatro y dimensionada para caber en la ResourceQuota de 1200m por arquitectura (ver **E-58**). Los 25 declaran ya; nada depende del valor por defecto del chart. Enunciado original: En `arq-c` y `arq-d` ningún nodo lo trae, y el chart cae a un valor uniforme | Desplegado: 50–140m derivados del papel del nodo en `a`/`b`; **60m planos** en los 17 nodos de `c` y `d` | Media — la reserva de CPU es la **única** dimensión donde el aislamiento es real (ver D-I), y no está dimensionada igual en los cuatro bloques. Un bloque cuya reserva no corresponde a su papel compite distinto por el excedente |
| **E-45** | **El *throttling* del cgroup no desapareció al soltar el techo: sigue siendo el término dominante de la latencia de los cuellos, y no está declarado en ninguna perilla.** `umbral.cpu` se traduce en una cuota CFS de `q = cpu ÷ 10` ms por cada periodo de 100 ms. Una petición quema un núcleo entero mientras dura, así que choca contra `q`, no contra la media de consumo. Cada frontera de periodo que el trabajo cruza **ahogado** cuesta hasta `100 − q` ms de reloj. La forma correcta es la **esperanza sobre la fase de llegada**, no la del borde (`W + (100−q)(k−1)`, que es el peor caso y sobreestima hasta +134 %): con `k = ⌈W/q⌉` y `w = W − (k−1)q`, `T(W) = W + (100 − q)·[ (k−2) + (100 − q + 2w)/200 ]`. Derivación y límites: `16-manual-de-formulas.md` N3 | Medido 2026-10-25 en `/sys/fs/cgroup/cpu.stat` de los 12 nodos de `a` y `c`: `price-c` agota la cuota en el **25,1 %** de sus periodos y `payments-api` en el **19,9 %**, con **0,98** y **0,81** ms de espera por cada ms de CPU consumido. Las hojas (`auth-api`, `audit-c`), cuyo trabajo no llega a la cuota, caen a **0,6 ms** del modelo sin cuota | **Alta** — contradice la conclusión de Fase 2 §2.5 de que subir el techo de 120m a 400m «quitó el ahogo» (E-40): lo redujo de 9,7× a 1,9×, no lo eliminó. Y como el término es **discontinuo**, `E[S]` no crece proporcional a `carga.media`: **la aritmética lineal con la que se calcularon las cargas objetivo de T-214 es inválida**. Rehecho con el término de cuota, el sobrecoste de rebanado (N4) y Erlang-B, el modelo reproduce los **25 nodos** con un 7,5 % de error medio y la ventana sale para las cuatro arquitecturas calibrando su **cuello declarado** con `en_vuelo = 2`: `catalog-api` 1,24–2,69 · `pricing-api` 2,81–4,87 · `price-c` 4,74–8,93 · `payment-d` 4,50–8,52. Con eso **deja de hacer falta el cambio de topología** que se había anotado como decisión pendiente para `arq-a` |
| **E-46** | **El rol `entrada` de las campañas se deriva del grafo y no del bloque `trafico`, que es donde se declara por dónde inyecta el generador.** `generar-campanas.py:analizar()` calcula `entrada` como «nodo de servicio sin aristas entrantes», lo que supone una sola puerta. El manifiesto de `arq-a` declara **tres**: `catalog-api` (BROWSING, SELECTING), `orders-api` (CHECKOUT) y `auth-api` (VALIDATING) | Medido sobre 24 h al 2026-10-25, despejando `a = (I − Pᵗ)λ`: el caudal exógeno es 0,738 en `catalog-api` y **+0,032** y **+0,031** req/s en `orders-api` y `auth-api` (un 4 % de la entrada cada uno). Un modelo de una sola entrada se equivoca **11 %** en `orders-api` y **36 %** en `auth-api`. En `arq-c`, donde las cuatro personas entran por `front-c`, el mismo modelo acierta las **ocho** λ con menos del **1 %** de error | Media — no invalida las campañas ya escritas (el objetivo va literal en cada fichero, R-6), pero sí la derivación: en cualquier arquitectura futura con varias puertas, el rol `entrada` apuntará a un nodo que no recibe todo el tráfico de entrada. La fuente correcta es `trafico`, que ya está en el manifiesto |
| **E-47** | **La función de servicio tenía dos términos más, y uno de ellos invalidó la primera forma del término de cuota.** (1) El coste de **rebanado**: el motor cede el bucle de eventos cada `REBANADA_MS = 2`, y cada ida y vuelta cuesta un fijo, así que un cuello de `W = 75 ms` paga 38 rebanadas. (2) El subárbol de un nodo con `fanout: paralelo` es `E[max]` **sobre el subconjunto de aristas que realmente se lanzó**, no `max(p·E[S])` ni la suma. (3) Y el término de cuota hay que promediarlo sobre la **fase de llegada** dentro del periodo, no evaluarlo en el borde | Medido 2026-10-25 sobre los 25 nodos: con los tres arreglos el error absoluto medio baja a **7,5 %** (**≤ 2 %** en los cuatro cuellos) desde el 25 % de la forma del borde. `c_reb ≈ 0,40 ms`. `front-c`: 155,7 ms medidos contra 188 de la suma secuencial, 199,3 de `max(p·E[S])` y **155,7** de la enumeración de subconjuntos — la única que cuadra, y la prueba de que `fanout: paralelo` está implementado y no solo anunciado | Media — no cambia ninguna conclusión de E-45 (el ahogo sigue siendo el término dominante de los cuellos) pero sí **las cargas objetivo**: la forma del borde sobreestimaba `E[S]` en los nodos ligeros y habría llevado a calibrar por debajo. Además `E[T(W)] ≠ T(E[W])`: en los cuellos la esperanza sobre la distribución de `W` está 15–20 ms por encima de `T` en la media, así que calibrar con la media subestima el cuello un 12 % |
| **E-48** | **El generador es de bucle cerrado, asi que `a_n` no es exogena: depende de `E[S]`.** Una persona emite una peticion, **espera la respuesta** (`await self._make_request`) y solo entonces duerme su intervalo de reflexion (`traffic_generator.py:441-444`). Su tasa es por tanto `1/(E[S] + Z)`, no un parametro: **si se sube `carga.media` para calibrar, `E[S]` sube y λ baja**. N7 trata `a` como dato de entrada y eso solo vale a λ fija | Medido 2026-10-25: el caudal exogeno es 0,913 (a) · 0,915 (b) · 0,859 (c) · 0,843 (d) req/s con el **mismo** `pool` declarado para las cuatro — un 8 % de diferencia ordenada inversamente con la profundidad de la arquitectura, que es la firma del bucle cerrado. La magnitud del acoplamiento `∂λ/∂E[S]` no esta medida todavia (T-214c) | **Alta para la calibracion, baja para el modelo.** N7 y N8 siguen siendo validas *dadas* las λ medidas —de ahi el 7,5 %—, pero el **punto de operacion deja de ser una ecuacion y pasa a ser un punto fijo con realimentacion negativa**: la primera pasada de T-214a quedara **por debajo** de la banda, no por encima. Ademas explica en parte por que subir la carga no subia la latencia proporcionalmente, y obliga a que D-2.6 declare un caudal objetivo en req/s en vez de un tamano de *pool*, que no es portable entre arquitecturas de distinta profundidad |
| **E-49** | **El plan discutio D-2.9 en tres versiones sin usar el ciclo semanal que ya estaba implementado.** El generador no solo tiene fin de semana: tiene una **curva de forma distinta** (`CURVA_FINDE`, que arranca mas tarde, no tiene el pico de oficina de mediodia y culmina por la tarde-noche), un **nivel por dia** (`FACTOR_DIA`, lunes 1,05 … domingo 0,75), `FINDE = {5, 6}` y tratamiento de festivos (`traffic_generator.py:503-524, 645-695`). Entregado en T-213 y T-217 el 2026-09-09 y el 2026-09-26. Las tres versiones de D-2.9 —frenar el reloj, congelarlo, control por fase homologa— razonaron **solo sobre la hora del dia** | El propio codigo documenta la intencion que el plan no uso: *«un detector que aprenda solo el ciclo diario debe fallar el lunes y el sabado»* (`traffic_generator.py:503`). Y F5 (control por fase homologa) es **mejor** de lo que se escribio: puede exigir fase homologa en **dia de la semana** y no solo en hora. *(2026-11-10: esta ultima ventaja **caduca** — la RTA elimina el fin de semana, asi que F5 vuelve a exigir fase homologa solo en hora. El error registrado sigue siendo valido: razonar sobre una premisa del plan en vez de sobre el banco vivo.)* | **Baja en el banco, media en el plan.** No hay defecto de codigo: el banco hace mas de lo que el plan sabia. Pero es la segunda vez que una decision de Fase 2 se discute sobre una premisa desactualizada del plan en vez de sobre el banco vivo (la primera fue el cuello declarado). El habito que lo evita esta escrito en la memoria del proyecto: **verificar contra el banco vivo antes de replantear** |
| **E-50** | **Los 25 nodos operan al 1-15 % de su limite de CPU, y esa es la razon estructural de que la linea base de error sea cero.** Medido en unidades de computo el 2026-11-07: `arq-a` 1,4-7,4 %, `arq-b` 6,1-14,5 %, `arq-c` 1,9-11,9 %, `arq-d` 0,8-13,5 %, con `pricing-api` como maximo absoluto. **No hay nada que se encole**: ni el limite del cgroup ni `en_vuelo` (hoy 5-42) son restriccion activa en ningun nodo. Las cuatro arquitecturas juntas demandan ≈ 440 miliCPU en el pico, de 5,7 nucleos declarados en limites y 8 fisicos | `banco-v2/tools/fase2/sondeo-unidades.py` sobre los cuatro manifiestos y la tabla `MEDIDO` de `modelo-servicio.py` (λ pico por nodo). La demanda por nodo se calcula como `λ_pico × carga.media` en unidades, contra `umbral.cpu ÷ 100` unidades por periodo | **Alta, y reorienta la calibracion.** Explica por que T-214 necesitaba estrechar `en_vuelo` a mano para ver algun error: era el unico mecanismo que ataba. Y acota la salida, porque **subir la ocupacion tiene dos extremos y ninguno es gratis:** (i) con los limites de hoy, llegar a 0,85 exige **x11 de demanda** y quema **4,84 nucleos** solo de arquitectura; (ii) con la demanda de hoy, exige bajar los limites a **0,52 nucleos en total**, o sea ~**21m por nodo**, por debajo del suelo practico de un proceso Node con sondas HTTP. Con ClickHouse, Grafana, los *sidecars* y los coinquilinos compitiendo por los 8 nucleos, el punto viable esta en algun intermedio, y el regimen probable es `W > q` —ahogo de cuota de una sola peticion, que da latencia a saltos de periodo **sin necesidad de contencion**—. El suelo practico de `umbral.cpu` es lo que T-229 tiene que medir, porque es lo que decide el regimen |

| **E-51** | **El plan escribio el riesgo del ciclo semanal como si la estacionalidad fuera una propiedad del mundo que al banco le falta, cuando la RTA de D-B ya habia establecido lo contrario.** El 2026-11-10, al eliminar el fin de semana, se anoto como riesgo que «el banco no contiene la clase del falso positivo estacional, luego la tasa medida es cota optimista». Pero la RTA de D-B dice desde antes: *«esto deberia ser condicionado por el generador de trafico configurable … si tiene trafico en madrugada o no es algo propio de cada arquitectura simulada … el objetivo es simular arquitecturas con distintos comportamientos»*. El ciclo lo pone el generador: no falta, esta declarado o no | La propia RTA de D-B en §1 de este registro, y el cableado que la implementa sin usarse desde el 2026-09-15: `perfil_temporal` se lee del manifiesto (`traffic_generator.py:213-214`) y **ninguna de las cuatro arquitecturas lo declara** | **Media en el plan, nula en el codigo.** Sin corregir, el capitulo de validez habria presentado como carencia del banco lo que es un **parametro del experimento**, y habria dejado fuera la dimension que la RTA pedia: que cada arquitectura declare su propio comportamiento. Corregido por **D-2.11** el 2026-11-10, con **T-231**. Es la **tercera** vez que una decision de Fase 2 se razona sobre una premisa del plan en vez de sobre el banco vivo y sobre las RTA ya dadas (las dos primeras: el cuello declarado y E-49) |

| **E-52** | **El cambio de unidad de T-228 deja un sesgo sistematico de ~+5 % en `E[S]`, y el checkpoint de ±5 % NO se cumple todavia.** Medido el 2026-11-10, 5–15 min despues del despliegue, emparejando por fase del ciclo: **15 de 19 nodos con desvio POSITIVO, prueba de signos p = 0,019**, o sea no es ruido. Nodo a nodo, 3 superan la banda y el ruido a la vez (`edge-d` +11,1 %, `payment-d` +9,2 %, `order-d` +7,2 %) y 6 mas la superan pero caen dentro de ±2 EE. **El trabajo absoluto esta conservado por construccion** —los 25 `carga.media` y `sigma` se multiplicaron por 1,5 con asercion de que `media x UNIDAD` no cambia, y `modelo-servicio.py` reproduce los mismos `W`—, asi que el sesgo NO viene de las entradas del motor | `tools/fase2/verificar-unidad.py`, que empareja por hora simulada (la comparacion a secas da −6 % a −16 %, pero eso es el ciclo: la ventana «despues» cayo en la tarde-noche con `m` 0,33 frente a 0,91). Host no saturado: carga 1,17 de 8 nucleos | **Media, y bloquea el cierre de T-228.** Hipotesis por orden de verosimilitud: **(1) calentamiento** —los 25 pods se reiniciaron y el bucle de `quemar()` depende del JIT de V8—, que se descarta solo si el sesgo desaparece al repetir sobre un **dia simulado completo**; (2) replanificacion de los 25 pods en el mismo host de 8 nucleos tras el `helm upgrade`, que se mide con `banco-metrics` a los dos lados; (3) algo del cambio que no he visto, y entonces hay que buscarlo en `trabajar()`/`quemar()` y no en los manifiestos. **Hasta descartarlas, T-228 queda 🟡 y T-225 no debe calibrar encima**, porque calibrar sobre un `E[S]` con sesgo desconocido es lo que D-2.8 existe para evitar. · **Seguimiento (2026-11-10, 03:28, tras el segundo reinicio con las imagenes 2.2 y con muestras de 900–2 200 filas):** el **sesgo sistematico desaparece** —16 de 25 positivos, prueba de signos **p = 0,23**, compatible con ruido—, lo que apoya la hipotesis (1), calentamiento. Siguen 5 nodos fuera de banda y del ruido pero **en las dos direcciones** (`payments-api` −8,5 %, `index-c` +16,4 %), y eso ya no tiene forma de efecto de la unidad. **Confusor que introduje yo:** durante esa ventana corri `sondeo-ahogo.py`, que hace 50 `kubectl exec` contra los pods, y la carga del host subio de 1,17 a 2,48 de 8 nucleos. **La comprobacion definitiva necesita una ventana TRANQUILA de un dia simulado completo sin herramientas corriendo** · **CERRADA el 2026-11-14 — el sesgo sistematico NO existe.** La ventana tranquila llego sola: el banco corrio **3 d 21 h sin que nadie lo tocara** (pods en pie desde el redespliegue del 11-10, carga del host 1,44 de 8), o sea **~92 dias simulados** despues del cambio. Repetida la medicion con `--atras 72 --min-n 500` (n de 10^5 por lado, contra 10^3 antes): **12 de 25 desvios positivos, prueba de signos p = 1,00**. Las dos mediciones anteriores (p = 0,019 y p = 0,23) eran el transitorio de calentamiento: hipotesis (1) confirmada. **Lo que queda NO es un sesgo, es dispersion por nodo:** 18 de 25 dentro de ±5 %, y 7 fuera en **las dos direcciones** (`payments-api` −13,7 %, `price-c` −11,3 %, `basket-c` −10,8 %, `orders-api` −8,7 %, `search-c` +9,7 %, `catalog-d` +7,3 %, `catalog-api` −5,8 %). **Y aqui aparece el limite real, que es de registro, no de medida:** el redespliegue del 11-10 04:26–04:30 cambio **dos cosas a la vez** —la unidad (T-228) y los `cpu_requests` de los 25 nodos (T-227, 60m uniforme -> 80/70/50/110m por papel)—, asi que el efecto de la unidad **ya no es separable** del de la reserva en este corpus. El checkpoint de ±5 % por nodo, tal como esta escrito, **no se puede dirimir con estos datos**, y esperar mas corpus no lo arregla. Ver **E-62** |

| **E-53** | **«No hay nada que se encole» era cierto en el bucle de eventos y FALSO en el kernel: la cuota ya es restriccion activa en 22 de los 25 nodos.** Medido el 2026-11-10 por deltas de `cpu.stat` sobre 180 s: tasas de ahogo del **0,3 % al 34,2 %** de los periodos ejecutables, y ocupacion de la cuota del **11 % al 49 %** *de los periodos activos*. Ademas, la holgura `k` ordena el ahogo en las cuatro arquitecturas con **Spearman −0,952** sobre 25 nodos, y el codo esta en **`k ~ 1`** (tasa >= 10 % pide `k <= 1,11`; >= 15 %, `k <= 1,03`). Los dos regimenes de D-2.7 estan activos a la vez: 7 nodos por `W > q` (12–34 %) y **15 nodos con `W < q` que se ahogan igual** (0,3–16,5 %) por demanda AGREGADA del periodo, que **N3 no modela** | `banco-v2/tools/fase2/sondeo-ahogo.py` (dos muestras, deltas) · `artefactos-fase2/ahogo-y-regimen-2026-11-10.md` · fase del ciclo: martes 8,6–8,8 h simuladas, `laboral`, `m` 0,82; host a 2,48 de 8 nucleos | **Alta, y cambia el objetivo de T-225.** No contradice **E-50** —ahi el denominador es el reloj de pared y aqui los periodos activos: dos preguntas distintas— pero **si corrige su conclusion**: la linea base de error es cero no porque no haya ahogo, sino porque el ahogo que hay **no agota ningun plazo** (la espera son decenas de ms contra `deadline_ms` de 200 a 3 300). Luego T-225 **no tiene que subir la ocupacion a 0,85** y las dos ramas caras de E-50 —x11 de demanda, o limites de ~21m— **dejan de hacer falta**: lo que falta es **plazo**, no ocupacion. Y da a B17 la base empirica que le faltaba: `k` es la perilla, medido |
| **E-54** | **Mi primera version del sondeo de ahogo contrastaba N3 con el test equivocado y declaraba un desvio del −44 %.** Exigia que `throttled_usec / nr_throttled` valiera `P − q`. Pero `P − q` es la espera de una peticion que agota la cuota EXACTAMENTE en el ms `q` del periodo; si se agota mas tarde —trabajo troceado, compartido con el servidor HTTP— la espera es `P − t` con `t > q`. **`P − q` es una cota superior, no la media**, y N3 ya promedia sobre la fase de llegada: el contraste correcto es ratio <= 1 | Con el test corregido: ratio medio **0,52**, rango **0,25–0,74**, y la cota **se respeta en 20 de 20** nodos con muestra suficiente. El modelo estaba bien; el test, mal | **Baja en el banco, media en el metodo.** Es la clase de error que convierte un modelo correcto en «el modelo falla»: casi publique un desvio del −44 % contra N3. La herramienta lleva ahora el razonamiento escrito en su cabecera para que la proxima lectura no repita el test, y exige >= 10 periodos ahogados por nodo antes de promediar |

| **E-55** | **Las reservas de CPU declaradas son 10-60x el consumo real de los nodos.** Medido el 2026-11-10 sobre ventana de 123 s (deltas de `usage_usec`): los 25 contenedores `core` consumen de **0,6 a 12,8 miliCPU** cada uno, **122m en total**, o sea **0,12 de los 8 nucleos**. Las reservas van de 50m a 140m. Y el comentario del propio chart (`values.yaml:69`) dice que los defectos se subieron porque «el consumo real de los nodos iba de 42m a 106m»: esa medicion **ya no describe el banco** | Dos muestras de `/sys/fs/cgroup/cpu.stat` por nodo, 123 s de ventana, fase del ciclo martes ~9 h simuladas | **Media, y deliberadamente NO corregida ahora.** `requests` no es solo contabilidad del planificador: en cgroup v2 fija el **`cpu.weight`**, o sea el peso relativo del nodo frente a ClickHouse, Grafana, los *sidecars* y los coinquilinos **cuando el host aprieta** — que es justo lo que pasa durante una campana de saturacion. Bajarlas liberaria ~1,5 nucleos de reserva, pero cambiar el peso relativo de los 25 nodos justo antes de calibrar es la clase de toque que la regla de **congelar y documentar** existe para evitar. Queda como pregunta para **despues de T-226**: si se bajan, hay que rehacer el presupuesto de `capacidad.py` y volver a medir la cascada bajo contencion |
| **E-56** | **`helm upgrade --wait --timeout 8m` se queda corto para `arq-d` y deja la release marcada `failed` aunque TODO se haya aplicado.** El 2026-11-10 la revision 5 de `arq-d` termino en `failed: context deadline exceeded`; comprobado despues, los 9 nodos estaban Ready y **con las reservas nuevas ya aplicadas**. El chart despliega los *deployments* en serie y `arq-d` tiene 9 nodos mas la infra | `helm history arq-d` (rev 5 `failed`) contra `kubectl get deploy -o jsonpath=...requests.cpu`, que ya mostraba 60/80/80/75/80/80/80/110/80 | **Media como trampa operativa.** Una release en `failed` no es un estado inocuo: el siguiente `upgrade` parte de ahi, y alguien que lea `helm list` concluye que `arq-d` no se desplego cuando si lo hizo — la misma clase de **inhomogeneidad silenciosa** que E-17, y en la variable independiente. `desplegar.sh` tenia el `--timeout 10m` escrito a mano; se sube a 20m, que es lo que `arq-d` necesita con el host trabajando |

| **E-57** | **Las 68 campanas apuntaban el rol `cuello` al nodo equivocado en `arq-a`, y el criterio que lo elegia no era el correcto.** `generar-campanas.py:analizar()` elegia el cuello por **mayor demanda** N11 (`trafico x trabajo / techo`), que en `arq-a` da `catalog-api`. Medido el 2026-11-10: `catalog-api` tiene holgura `k` = 1,67 y se ahoga el **2,1 %** de los periodos, mientras `payments-api` tiene `k` = 0,53 y se ahoga el **25,9 %**. El nodo que de verdad se satura es el segundo | 17 descriptores de `arq-a` decian «objetivo por rol `cuello` = `catalog-api`». El criterio de demanda solo decide la saturacion **cuando hay cola**, y medido no hay: la concurrencia maxima en vuelo es **1** en los cinco nodos mas cargados. Lo que satura es el trabajo de UNA peticion contra la cuota, o sea `k`, que ordena el ahogo de los 25 nodos con Spearman −0,952 | **Alta: las campanas del grupo de saturacion de `arq-a` empujaban un nodo que no estaba cerca de su codo**, que es la premisa declarada de Fase 4 §0 —inyectar la causa, no el sintoma—. Corregido en T-222: el cuello es el de **menor holgura**, con la demanda como desempate. Solo cambia `arq-a`; en `b`, `c` y `d` los dos criterios coincidian. Efecto lateral bueno: los cuatro cuellos pasan a tener `k` = 0,53 / 0,93 / 0,52 / 0,53 —dispersion 1,8x— frente a 1,67 / 0,93 / 0,52 / 0,53 antes, o sea 3,2x: el rol **significa lo mismo** en las cuatro |
| **E-58** | **La ResourceQuota de 1200m por arquitectura es el limite real de las reservas, y un despliegue rodante necesita un pod de margen.** Al declarar `cpu_requests` en `c` y `d` con los valores de `a`/`b` (nucleo 675m y 725m), `arq-d` quedo a 110m del techo de 1200m. Un despliegue rodante crea un pod EXTRA antes de retirar el viejo —150m con sus dos sidecars— asi que `inventory-d` y `ledger-d` dieron `FailedCreate: exceeded quota` y **se quedaron con los pods viejos**: siete nodos con la reserva nueva y dos con la vieja, dentro de la misma arquitectura | `kubectl get events`: `exceeded quota: presupuesto-arquitectura, requested: requests.cpu=120m, used: 1090m, limited: 1200m`. La release de `arq-d` quedo `failed` en las revisiones 5 y 6 (ver tambien E-56) | **Alta mientras duro, y es la inhomogeneidad que E-17 describe, dentro de un bloque.** Dos nodos de la misma arquitectura con reservas distintas compiten distinto por el excedente. **Corregido** con una regla por papel que cabe en la cuota: **entrada 80m, intermedio 70m, hoja 50m, pesado 110m**, identica en las cuatro — nucleo 310/310/590/660m y 175m de margen en el caso mas apretado. **Lo que esto ensena y el plan no decia:** el presupuesto de reserva es **de la arquitectura**, no del nodo, asi que una arquitectura mas profunda **no puede** dar a cada nodo lo mismo que una de cuatro. La comparabilidad que el banco puede sostener es la del PAPEL dentro del presupuesto, no la del valor absoluto |

| **E-59** | **Con `maxSurge` al 25 % por defecto, `arq-c` y `arq-d` NO PUEDEN completar un despliegue rodante dentro de su propia cuota.** Los *deployments* de nodo tienen `replicas: 1`, y el 25 % redondea a **un pod extra**; la ResourceQuota de `requests.cpu` del namespace son **1200m** y `arq-c`/`arq-d` operan a 955-1065m, asi que el pod de relevo da `FailedCreate: exceeded quota` y el despliegue **se queda a medias**. No es consecuencia de haber subido las reservas: con los 60m planos de antes, `arq-d` estaba a 1090m y el relevo de 120m tampoco cabia | `kubectl describe rs audit-c-5f7858567c`: `ReplicaFailure True FailedCreate` · `requested: requests.cpu=90m, used: 1150m, limited: 1200m`. Tambien se topa con `limits.cpu`: `arq-d` usa 5880m de 6000m y un pod de relevo pide 630m | **Alta, y es la peor de las tres de hoy porque es SILENCIOSA y se repite en cada cambio.** Deja unos nodos con la configuracion nueva y otros con la vieja **dentro de la misma arquitectura** —E-17 dentro de un bloque— y `helm` lo reporta como `failed` sin decir que parte se aplico. **Corregido:** `strategy.rollingUpdate.maxSurge: 0` con `maxUnavailable: 1` en los *deployments* de nodo (`10-malla.yaml:33-45`). Se retira el pod viejo antes de crear el nuevo: hay un hueco de segundos por nodo —lo que ya ocurre en cualquier redespliegue— y **el presupuesto por arquitectura conserva su significado** en vez de tener que ensancharse. Verificado: las cuatro releases `deployed`, reservas 310/310/590/660m, 0 pods no listos |

| **E-60** | **Con `maxSurge: 0`, cada redespliegue inyecta una rafaga de `dependencia` en el corpus.** Es la contrapartida del arreglo de E-59: al retirar el pod viejo antes de crear el nuevo, el nodo desaparece unos segundos y sus llamadores escriben 5xx. Medido en el redespliegue de las 04:26-04:28 del 2026-11-10: **123 filas en `arq-c` (4,27 %) y 73 en `arq-d` (2,21 %)**, TODAS con `causa_error = dependencia`; en la ventana posterior al cierre, **0 en las cuatro** | `SELECT zona, causa_error, count() ... WHERE status_response >= 500` sobre las dos ventanas. Las tasas caen dentro de la banda 0,5-2 % de D-2.3, asi que **un lector descuidado las tomaria por la linea base de error que el banco lleva meses buscando** | **Media, y es trampa de interpretacion.** Un redespliegue produce exactamente la firma que Fase 4 quiere inyectar —hueco de filas mas propagacion— asi que la ventana de cualquier redespliegue **tiene que quedar fuera del corpus**: misma clase que el hueco de T-205 y que la ventana del experimento de suelo de CPU. Mitigacion barata y ya disponible: `banco.anotar` la ventana al desplegar, como hace el ejecutor de campanas, y filtrar por ella al ventanear. **No se revierte E-59 por esto**: la alternativa era ensanchar la cuota por arquitectura, y con eso el presupuesto —la unica dimension donde el aislamiento es real (D-I)— dejaria de significar nada |
| **E-61** | **`verificar-unidad.py --cambio` solo aceptaba una forma de fecha, y el error lo daba el servidor, no la herramienta.** `--cambio 2026-11-10T04:30` —ISO 8601 legitimo— entraba crudo en el SQL y ClickHouse respondia `Code 41: Cannot parse time component of DateTime 04:30`, sin decir cual era la forma buena. La herramienta que existe para desbloquear el camino critico era inusable para quien no adivinara el formato exacto | Reproducido el 2026-11-14 con el comando que figuraba en `ESTADO-ACTUAL.md §4` | **Corregido el 2026-11-14.** Normalizador `instante()` en la herramienta: acepta ISO con o sin `T`, con o sin segundos, con `Z` o con desplazamiento, y la fecha sola; siempre UTC; y si no entiende el valor **aborta ella misma listando las formas validas**, en vez de dejar que falle el servidor. De paso, el valor deja de entrar crudo en el SQL. Leccion generalizable: **una herramienta no debe delegar la validacion de sus argumentos al motor que consulta**, porque el mensaje de error que llega al usuario es del motor y habla de SQL, no del argumento |
| **E-62** | **El redespliegue del 2026-11-10 entrelazo dos cambios, y eso deja un checkpoint indecidible.** En la misma ventana de 4 minutos se aplicaron T-228 (unidad 15 -> 10 ms con `carga.media` x1,5) y T-227 (los `cpu_requests` de los 25 nodos, de 60m uniforme a 80/70/50/110m por papel). Los dos mueven `E[S]`: la unidad por construccion no deberia, la reserva si —cambia como el planificador reparte la CPU sobrante—. Al comparar «antes» con «despues» no hay forma de atribuir el desvio de un nodo a uno de los dos | E-52, seguimiento del 2026-11-14: 7 nodos fuera de ±5 % en las dos direcciones, sin sesgo global (p = 1,00) | **Media, y es una leccion de metodo, no un defecto de codigo: un redespliegue es un experimento, y dos cambios en el mismo redespliegue son un experimento confundido.** Dos salidas, y la eleccion es del usuario: **(a) aceptar y declarar** —18 de 25 dentro de banda, sin sesgo global, y T-214c calibra con `E[S]` **medido**, no predicho, que es justo el riesgo que D-2.8 cubre— anotando la dispersion por nodo como deriva declarada del instrumento; o **(b) dirimirlo con un A/B controlado de un nodo**: en `payments-api` (el peor, −13,7 %) poner `unidadMs` 15 con `carga.media` dividida por 1,5 —trabajo absoluto identico— sin tocar su reserva, y comparar emparejando por fase; cuesta ~1 h de reloj y aisla la unidad de la reserva. **Regla que queda en pie para el futuro: un cambio por redespliegue cuando el redespliegue es el instrumento de medida**  · **SALIDA ELEGIDA (b) el 2026-11-17, y ya aplicada.** `tools/fase2/ab-unidad.py` puso `payments-api` de `arq-a` —el peor desvio, −13,7 %— en `unidadMs` 15 con `carga.media` 7,5 -> 5,0 y `carga.sigma` 1,875 -> 1,25, de modo que `W = media x unidad` queda en **75 ms exactos a los dos lados** (comprobado en decimal, se aborta si la division no es exacta). **Su reserva, su limite, su plazo, su `en_vuelo` y su memoria, sin tocar**; los otros tres nodos de la zona, sin tocar, son el CONTROL. Antes de aplicarlo se verifico que el chart renderizado con la linea base es **identico** al que ya corria y que el del A/B difiere en **cuatro lineas, todas del mismo nodo**. Instante del cambio **2026-11-17 02:19:42 UTC**, corte de medida 02:34:42 (+15 min por el calentamiento del JIT que E-52 confundio con sesgo). Veredicto con `verificar-unidad.py --cambio '2026-11-17 02:34:42' --atras 24 --min-n 500` cuando haya un dia simulado completo. El nodo lleva mientras tanto una anotacion `banco/unidad-override: "15"` en su *deployment*, para que un nodo fuera de la linea base no pueda pasar inadvertido (la inhomogeneidad silenciosa de E-17, esta vez provocada). **Hay que revertirlo al terminar:** `ab-unidad.py --zona a --revertir --aplicar` · **VEREDICTO (2026-11-17 03:37, revertido 03:43:00–03:43:06): la unidad NO es neutra, y E-62 queda CERRADA.** El tratado pasa de **128,60 a 148,06 ms**, **+15,1 %** con ruido de ±3,3 %, y **no decae**: normalizado por fase, va de +14,3 % en el minuto 0 a +20,8 % en el minuto 70 —un **escalon plano**, no la curva de un calentamiento—, mientras `auth-api`, el control de al lado, se queda plano en **cero** durante los 80 min, lo que descarta a la vez la hipotesis (1) de E-52 y la deriva del host. **Los otros dos nodos «FUERA» de `arq-a` son el mismo efecto contado otra vez:** la zona es una cadena pura y `time_transaction` incluye la espera aguas abajo, asi que con las probabilidades del manifiesto la cuenta cierra sola (`orders` observado +8,90 ms contra 0,5 x 19,46 = +9,73 esperado; `catalog` +4,23 contra 0,4 x 8,90 = +3,56; `auth`, que esta **debajo** del tratado, +0,05 contra 0,00). **Mecanismo, y no es el esperado:** con la unidad gruesa el nodo se ahoga **menos veces** (20,9 % de periodos frente al 25,9 % de E-45 a 10 ms) y cada ahogo le cuesta **mas** (**50,7 ms** frente a 38,0). La cuota de `payments-api` es `q` = 40 ms: **40 es multiplo exacto de 10 y no de 15**, asi que a 10 ms la cuota corta **en la frontera de un trozo** y a 15 ms corta **dentro** de uno. Conservar `media x unidad` **no** conserva `E[S]`, porque entre los dos hay el termino de cuota **discontinuo** que E-45 ya habia declarado. **Consecuencia para T-228: su checkpoint no esta sin cumplir, es invalido** —pide invariancia a un cambio que demostrablemente no la tiene— y se sustituye por «unidad **uniforme** en los 25 nodos y `E[S]` **medido**», que es lo que D-2.8 cubre. La dispersion por nodo de E-52 deja de ser «deriva declarada» y pasa a tener causa. Hipotesis de divisibilidad **pendiente de prueba en T-232**, con la espera por ahogo como estadistico y `pricing-api`/`price-c` (`q` = 35 ms, no multiplo de nada) como caso predicho. Artefacto completo: `artefactos-fase2/veredicto-ab-unidad-2026-11-17.md` **REVISADO 2026-11-30 (T-235, E-68): el veredicto «la unidad no es neutra» baja de PROBADO a PROBABLE.** El A/B cambió la unidad **y reinició** `payments-api`, y un reinicio sin otro cambio desplaza nodos sueltos ±10–18 %. A favor de la unidad: `payments-api` se movió +4,5 % y −0,4 % en sus dos reinicios sin cambio, frente al +16,9 % del A/B, y la reversión lo devolvió a su nivel. Lo que discrimina es un ABAB con reinicios placebo (≈ 1,5 h por brazo), **no autorizado todavía**. T-228 no se reabre: su checkpoint sustituto no depende de esto |
| **E-63** | **El corpus tiene CINCO huecos de ingesta y el plan declaraba uno.** Medidos el 2026-11-14 sobre `banco.trazas` con cubos de 10 min: **68,5 h** (2026-09-28 23:20 -> 10-01 19:50), 8,8 h (10-15), **186,7 h** (10-16 08:30 -> 10-24 03:10, el unico que estaba declarado), **28,8 h** (10-28 22:30 -> 10-30 03:20) y 0,7 h (11-07, que coincide con un redespliegue). Son ~293 h de las ~1 150 h de calendario que abarca el corpus | Consulta de huecos por `lagInFrame` sobre `toStartOfTenMinutes`, umbral 20 min | **Media, y es trampa para cualquier dataset.** Un modelo entrenado sobre una matriz ventaneada que cruce uno de esos huecos ve un salto que no ocurrio, y el de 68,5 h no estaba en ningun documento. **La regla T-205 tiene que cubrir los cinco**, no solo el grande, y `ventanear.py` sigue sin aplicarla. Anotado en `ESTADO-ACTUAL.md §2`. **Pendiente de averiguar la causa** de los dos grandes: ninguno coincide con un cambio de esquema conocido |
| **E-64** | **T-038 aplicado sin condicionar a la fase del ciclo da un suelo de ventana falso, y casi me lo creo.** Midiendo `p05` de filas por ventana sobre el **dia simulado entero** salia un minimo de **900 s por servicio** y **1 800 s por arista**, con la ventana de 300 s del plan fuera de criterio en tres de las cuatro arquitecturas. Pero T-038 esta declarado desde el 2026-09-15 como **criterio CONDICIONADO A LA FASE**, no global, y por una razon que sigue siendo buena: el valle falla **por diseno** y aplanarlo le quitaria al experimento su parte mas informativa. Medido como manda —ventanas **enteras** dentro de la fase activa, horas simuladas [7, 18)— los suelos reales son **150 s por servicio**, **600 s por endpoint nominal** y **600 s por arista**, y los 300 s de hoy pasan con margen en granularidad A (`p05` 101–518). **Segundo tropiezo de la misma familia:** al filtrar por fase estaba filtrando FILAS y no VENTANAS, asi que los cubos del borde quedaban a medias y el `p05` medía el borde; se noto porque el resultado no era monotono —ventanas mas anchas con `p05` mas bajo, que es imposible—. Se descartan las ventanas truncadas, que es lo que `ventanear.py` ya hace en su `HAVING` | `artefactos-fase5/suelo-de-ventana-2026-11-17.md`, con `tools/ventaneo/barrido-ventanas.py` sobre las ultimas 24 h de reloj (24 dias simulados, sin campanas ni redespliegues). El techo tambien esta medido: aplicando la media movil del ancho al perfil horario real, 600 s se come el **2 %** de la amplitud del dia, 900 s el **3 %**, 1 800 s el **15 %** y 3 600 s —un dia simulado entero— el **100 %** | **Media, y es una leccion de metodo: el numero sale, la tabla se ve bien, y lo que esta mal es que poblacion se midio.** Consecuencias vigentes: (1) el barrido de **T-234** son **150 / 300 / 600 s con salto 150 s**, y 600 s es el unico que sirve para las tres granularidades a la vez; (2) las **rutas malformadas** de `traffic_generator.py:49` (24 entidades con `p05 = 1`) no pasan a ningun ancho y **no deben evaluarse con T-038**: son raras por diseno y van como recuento, no como forma; (3) **T-205** —instrumentada el 2026-10-05 y aun sin aplicar— tiene aqui el criterio que le faltaba: la ventana del valle **no se tira, se marca**; (4) queda sin dimensionar el **umbral de solape** que hace «anomala» a una ventana que cruza el borde de un segmento de campana, que con 300 s es buena parte de ellas. **Correccion de registro:** el criterio de «24 puntos por periodo» que escribi el 2026-11-14 iba sobre el ancho y va sobre el **salto** |
| **E-65** ✅ | **La prueba de signos de `verificar-unidad.py` trata los 25 nodos como 25 observaciones independientes, y en una cadena de llamadas no lo son.** `time_transaction` es la duracion de la peticion **vista en ese nodo, esperas aguas abajo incluidas**, asi que mover UN nodo mueve tambien a todos sus llamadores. Con el A/B de E-62 la herramienta imprimio «**SESGO SISTEMATICO: no es ruido**» (18 de 25 positivos, p = 0,043) cuando lo que habia era **un solo efecto propagando hacia arriba por la cadena de `arq-a`** | Contando la cadena de `arq-a` como **una** observacion: **16 de 23 positivos, p = 0,093**, compatible con ruido. Y sin `arq-a` entera: 15 de 22, p = 0,134. La propagacion cuadra con las probabilidades del manifiesto (`orders` +8,90 ms observado contra +9,73 esperado; `catalog` +4,23 contra +3,56) y el unico nodo de la zona que **no** se mueve es `auth-api`, que esta **aguas abajo** del tratado | **Media, y es del aparato de medida, no del banco.** Afecta a toda conclusion de «sesgo global» sacada con esta herramienta: la de E-52 (15 de 19, p = 0,019) se sostiene por otra via —los 25 pods se reiniciaron, asi que el calentamiento era independiente en cada uno, y la ventana tranquila del 11-14 dio p = 1,00—, pero **el estadistico seguia siendo el equivocado**. Arreglo: descontar el tiempo aguas abajo, o declarar cada cadena como una observacion, o restringir la prueba a nodos hoja. **Leccion general: una prueba de independencia sobre un grafo de llamadas mide la topologia, no el efecto** **CORREGIDO 2026-11-30 (T-235):** `verificar-unidad.py` mide por defecto el **tiempo propio** —el del nodo menos sus hijos en la misma transacción (suma si llama en serie, máximo si en paralelo; modo leído del clúster vivo), por visita— y `--total` conserva la medida vieja. **Validado con la respuesta conocida, el A/B de E-62:** solo `payments-api` sale fuera (+16,9 %, 119,3 → 139,5 ms: el efecto entero, +20 ms), `orders-api` −0,1 % y `catalog-api` +3,1 % vuelven a la banda, y la prueba de signos pasa de *p* = 0,043 a **0,23**. Añadidos también `--calentamiento` y `--hasta` **Y un segundo defecto, encontrado por el control negativo de T-235:** el error estándar por filas solo ve el ruido dentro de la ventana, y entre días simulados hay más (T-217). Sobre una frontera falsa sin cambio, el modo por filas dio 8 nodos «fuera» y *p* < 0,0001. Añadido `--dias N`: un día simulado completo por observación, z sobre la dispersión entre días y tasa de falsas alarmas calibrada contra los días previos. El modo por filas avisa al ejecutarse de que sobreafirma |
| **E-66** | **El host se reinició el 2026-11-30 y arrancó con OTRO kernel, y ningún documento lo registraba.** Sesión de arranque anterior: del 2026-11-09 23:10:50 al **2026-11-30 19:57:37 UTC** con `7.0.0-42-generic`; la nueva arranca a las **20:00:10** con **`7.0.0-44-generic`** (instalado el 2026-11-06, a la espera de un reinicio). Los 49 pods del banco se reiniciaron a la vez. No es un hueco de ingesta más: es una **frontera de configuración** dentro del corpus, como la del A/B de E-62 pero en las cuatro arquitecturas a la vez | `journalctl --list-boots`, `uptime -s`, `uname -r`. Hueco medido en `banco.trazas`: última fila **19:57:37,679**, primera **20:00:56,080** (3 min 18 s); `banco.reloj` corta en 19:57:36,7 y reanuda en 20:00:45,5 sin salto de reloj simulado. Reinicios de pod: todos con la misma edad tras las 20:00 | **Alta para Fase 2, baja para el volumen.** E-62 mostró que `E[S]` depende de **dónde corta la cuota CFS**, y eso lo decide el planificador del kernel: un cambio de kernel puede mover `E[S]` sin tocar el banco, y E-52 ya midió un calentamiento de JIT de ≈ +5 % tras un reinicio de pods. **Regla:** el corte es la **sexta exclusión** del corpus; los ciclos de medición de T-214b/c caen **enteros** a un lado de la frontera; el kernel entra en las constantes de entorno de T-227 (`constantes-entorno.py`). **Pendiente:** con E-65 arreglado, medir `E[S]` a los dos lados, pasado el calentamiento. **Lección: un reinicio del host es un cambio de configuración cuando trae otro kernel, y quien decide cuándo reiniciar no es el banco** |
| **E-67** | **La línea base de error no es exactamente cero: hay un mecanismo de 503 que el modelo N1–N12 no contiene.** Medido el 2026-11-30 sobre los 13,7 días posteriores a la reversión del A/B: **14 filas 5xx en 23 279 955**, que son **8 eventos**. Siete tienen una **raíz** con `status 503`, `causa_error` vacía, `flags_envoy = UC` (*upstream connection termination*) y `time_transaction` 0–9 ms —Envoy no llegó a hablar con la app—, y en 3 de esos 7 la raíz **sube por la cadena** como `dependencia` en sus llamadores (hasta 4 saltos en `arq-d` el 2026-11-20 00:44:33). El octavo es un `dependencia` **sin raíz visible**: `pricing-api` (2026-11-19 21:55:51) falló su llamada a `ledger-api` y `ledger-api` no tiene fila, o sea que la conexión murió **antes** de llegar al llamado, en el lado de salida, donde no se escribe traza. Y `edge-api` respondió **200** a pesar del 503 de `pricing-api`: la política `parcial` del mecanismo D absorbió el fallo, como está declarado. Repartidos: `a` 1, `b` 1, `c` 2, `d` 4 | Consulta `status_response >= 500 AND event_timestamp > '2026-11-17 03:45:00'`. Las 7 raíces llevan `UC`; 6 de las 7 filas `dependencia` son llamadores de una raíz, en el mismo segundo, y la séptima es la de `pricing-api`, con su llamado sin fila. **E-17b funcionó**: ningún 503 queda sin atribuir, la atribución está en `flags_envoy` | **Baja para la banda, media para el *ground truth*.** Tasa ≈ 0,6 eventos/día, del orden de 10⁻⁶ por fila: no mueve una banda de 0,5–2 %. Pero es una **cuarta clase** en la mezcla que T-214d debe medir, y un `UC` en campaña sería indistinguible de un fallo de red pequeño. **Hipótesis sin verificar:** carrera de *keep-alive* entre Envoy y el servidor HTTP de la app (la app cierra una conexión ociosa justo cuando Envoy la reutiliza). Se comprueba comparando los `keepAliveTimeout` de los dos lados. El plan decía «error de línea base **0**», y eso era redondeo |
| **E-68** | **Cada reinicio de un pod sortea un nivel de `E[S]` que el nodo conserva días, y eso confunde cualquier cambio que reinicie pods.** Medido el 2026-11-30 (T-235) con el **tiempo propio** y un **día simulado completo como observación** (`verificar-unidad.py --dias 48`): tras el reinicio del host con kernel nuevo, 8 nodos con \|z\| > 2 contra la dispersión entre días (control: 1 por día de media); tras el reinicio del **2026-11-09 con el MISMO kernel**, 4 nodos, con las mismas magnitudes (±10–18 %). `basket-c` y `price-c` salen en los dos y con **signo contrario** (−12/−18 % y +12/+9 %): no hay dirección, hay sorteo. En conjunto los dos reinicios son días normales (+0,38 %, z +0,21; −2,25 %, z −0,48) | `artefactos-fase2/kernel-y-reinicios-2026-11-30.md`, con las dos tablas nodo a nodo. Los reinicios conocidos de `payments-api` sin cambio de unidad: +4,5 % (11-09) y −0,4 % (11-30) | **Alta, y toca tres cosas.** (1) **E-62:** el A/B cambió la unidad **y** reinició el nodo; su +16,9 % queda como lo más probable pero no probado. (2) **Calibración:** el punto de operación se calcula sobre un sorteo y T-214a lo aplica redesplegando, o sea sobre otro; T-214c, con `E[S]` medido después del despliegue, pasa a ser imprescindible, y nada se redespliega entre T-214c y las campañas sin volver a medir. (3) **Fase 4 `#12 fail-stop`:** el pod que vuelve trae otro nivel, y la ventana posterior a la recuperación no es anomalía ni línea base vieja. **Hipótesis sin verificar:** JIT de V8 distinto por proceso, disposición de memoria, o la CPU donde cae el proceso frente a la contabilidad CFS. **Lección: un control negativo es lo que separa un efecto de un procedimiento; sin él, «el kernel movió 7 nodos» habría entrado en el plan** · **DECISIÓN DEL USUARIO (2026-11-30):** «esos reinicios también pueden ser parte del estudio»: el reinicio pasa a ser una **perilla de la metodología experimental** (T-236), y el ABAB de E-62 se mide más adelante junto con T-232. **Los reinicios fortuitos —como el del host— no alimentan ningún modelo**: su hueco y sus 30 min de calentamiento salen del corpus (regla T-205) |
| **E-69** | **B17 no alcanza la banda con los plazos declarados: degenera en B16.** Medido el 2026-11-30 (T-225) sobre dos días simulados a 10 ms sin reinicios dentro. El tiempo propio de un nodo vale ≈ `1000·ρ/λ` ms sea cual sea la perilla, así que la fracción de plazo alcanzable sin pasar de ρ = 0,5 al pico es **0,05** en `front-c` y `edge-d` y 0,07–0,10 en `catalog-api`/`edge-api`, frente a 2,4–2,7 en las hojas. Leído sobre el margen propio (plazo − mayor *timeout* a los hijos) tampoco: f = 0,2 da 0 / 0,31 / 0 / 0 %. La causa es N10: los plazos anidan el presupuesto **entero** de los hijos y el subárbol real no lo gasta, así que solo hojas y casi-hojas pueden acercarse a su plazo. **Y el modelo del nodo no ve la cola**: N3–N5 aciertan la media (11 %) pero el p99 sale −41 %; una simulación CFS + bucle de eventos con λ efectiva × 0,6 lo baja a +7 % de sesgo | `artefactos-fase2/b17-alcanzabilidad-2026-11-30.md`; `artefactos-fase2/medido-10ms.json`; `tools/fase2/t225-prototipos/` (`des.py`, `b17.py`, `b12.py`). Con plazos derivados de lo medido (`m·E[S]`, salida S1) el error sí aparece —m = 2,5: 0,33 / 8,71 / 1,20 / 0,76 %— pero concentrado en los cuatro pesados y `ledger-api` | **Alta: bloquea T-225.** D-2.10 eje B vuelve al usuario con tres salidas medidas: **S1** plazos derivados de lo medido con una constante `m` (da base empírica a los plazos, cambia el reparto), **S2** reescalar plazos y *timeouts* declarados por un factor común (≈ 0,12; hojas de 25 ms), **S3** aceptar la degeneración y declararla (B16). Nada se aplica al banco hasta decidir. De paso: **N12 queda superada** —con el reloj actual el pico por hora simulada es 2,6–3,0× la media, no 1,5–1,6×— y **N3–N5 no bastan para calibrar** sobre la cola · **SUPERADA EN LO SUSTANCIAL (2026-12-01), con un resto estructural declarado.** El usuario eligió S1 («Vamos con la S1 … que las tasas de error no se concentren en los nodos centrales sino que también los nodos hojas»). Reproducida sobre transacciones reales, S1 **por media** concentra igual —97 % y 100 % del origen en los intermedios de `c` y `d`, 6 nodos que nunca fallan— y se sustituye por **S1 por cuantil**: plazo = cuantil (1 − p) del tiempo medido en el pico, misma `p` en todos los nodos, N10 como piso. Con el escalar por arquitectura: e2e al pico 1,22–1,27 %, el error nace en los **cuatro papeles** de las cuatro arquitecturas (hojas 5–29 %, ningún nodo > 37 %). Pasada 1 (una sola `p`): 0,31 / 1,60 / 1,38 / 1,72 %, el hallazgo. **Resto:** `catalog-api`, `auth-c` y `session-d` no pueden fallar solos —N10 los protege, y relajarlo solo les atribuiría la lentitud del hijo (248/248, 34/39, 37/39)—; C1 y C2 fallan por esos tres, y aceptar el criterio enmendado es decisión del usuario. Fuera de muestra, e2e en banda en 4 de 5 pliegues (el quinto lleva el día con +30 % de tráfico). `artefactos-fase2/plazos-s1-2026-12-01.md` · **RESTO ACEPTADO por el usuario (2026-12-01):** los tres nodos protegidos por N10 quedan declarados como tales, y C1/C2 se leen sobre los 22 que pueden fallar solos. **Aplicada en T-214a** el mismo día |

### 2.2 Defectos operativos

| # | defecto | evidencia | gravedad |
|---|---|---|---|
| **E-5** ✅ | ~~**`broker-0` opera pegado a su techo y muere por OOM periódicamente**~~ **Corregido 2026-09-09, y la causa raíz no era el límite:** `kafka-server-start.sh:29` arranca la JVM con `-Xmx1G -Xms1G` si `KAFKA_HEAP_OPTS` no está puesta, dentro de un cgroup de 656 Mi — el heap declarado era **1,56× el límite del contenedor**, así que la JVM no tenía motivo para recolectar antes de chocar con el kernel. Fijado a `-Xmx320m` más techos de metaspace, code cache y memoria directa. Medido después: **506 Mi de 656 (77 %)**, contra 612 (93 %). Original: arq-a: **612 Mi de un límite de 656 Mi (93 %), 25 reinicios**, último `OOMKilled` el 2026-09-09 02:23. arq-b: 600 Mi (91 %), 5 reinicios. **Es el patrón de T-031 otra vez**, y el límite se puso a ojo: **T-K1 sigue abierta** | **Alta** — hoy no se ve hueco en el corpus (Kafka retiene, Fluent Bit reintenta), pero es cuestión de que coincida con un pico |
| **E-6** ✅ | ~~**`hostPath` absoluto en `40-gateway-observabilidad.yaml`**~~ **Corregido 2026-09-09:** `desplegar.sh` genera el ConfigMap `arquitecturas-manifiestos` desde los mismos ficheros que ya lee el traductor. El clúster deja de saber dónde está el repositorio. Original:: el repositorio no puede moverse de sitio sin romper el clúster | Mordió hoy al reestructurar: el montaje apuntaba a `…/k8s/arquitecturas`, que pasó a `…/banco-v2/k8s/arquitecturas`. Corregido y verificado con un `rollout restart` | Media — corregido, pero la fragilidad sigue |
| **E-7** ✅ | ~~**`fs.inotify.max_user_instances = 128`**~~ **Corregido 2026-09-09:** `k8s/scripts/preparar-host.sh` lo sube a 1 024 (y los *watches* a 524 288) de forma persistente vía `/etc/sysctl.d/99-banco-k3s.conf`. Aplicado y verificado. Importaba más aquí que en un clúster normal: un Fluent Bit que se reinicia a media captura abre un **hueco en las trazas indistinguible de una caída del servicio** — el orquestador inyectando en el corpus un fallo que nadie declaró. | Fluent Bit entra en bucle de reinicio durante los *rollouts* cuando coexisten pods viejos y nuevos: `Too many open files`. Los *sidecars* acumulan 1–3 reinicios. **Requiere root para subirlo** | Media — molesta con 2 arquitecturas; con 4 será bloqueante |
| **E-18** ✅ | ~~**`desplegar.sh` sin argumentos desplegaba SOLO `arq-a`.**~~ **Corregido 2026-09-11:** el defecto era literalmente `arqs=(a)`; ahora despliega todas las arquitecturas declaradas y lo dice por pantalla. Para una sola hay que **nombrarla**. Mordió hoy: el cambio de esquema se aplicó a `arq-a` y `arq-b` se quedó en la revisión anterior, sin un solo mensaje que lo dijera | Dos arquitecturas en revisiones distintas del mismo chart son **dos instrumentos distintos midiendo el mismo experimento** — y en la variable independiente de la tesis | **Alta** — misma clase que E-17, pero en el eje principal |
| **E-19** ✅ | ~~**Un cambio en el ConfigMap de Envoy no reiniciaba los pods.**~~ **Corregido 2026-09-11:** anotación `checksum/envoy` sobre el *pod template*, que convierte un cambio de config en un cambio del pod —lo único que Kubernetes sabe propagar. Un ConfigMap montado como volumen se actualiza en el fichero, pero Envoy solo lee su configuración **al arrancar** | El síntoma es el peor posible: el despliegue dice `unchanged`, el ConfigMap del clúster **sí** tiene el campo nuevo y las trazas siguen sin él. Sin error en ningún sitio. Es T-031 otra vez, con otra cara | **Alta** — hace que un cambio de esquema parezca aplicado cuando no lo está |
| **E-20** | **La comprobación de «mismo chart» por `checksum/envoy` no es válida**, y conviene dejarlo escrito porque parece que sí. El ConfigMap se renderiza **por arquitectura** (lleva su id, sus rutas, sus clusters), así que su hash difiere por construcción y comparar hashes daba un fallo permanente que no significaba nada. La invariante correcta es que las dos escriban **el mismo esquema de traza**: se comparan los nombres de campo del `json_format`. Sustituida en `verificar-e2e.sh §10` el mismo día en que la escribí mal | Detectado por el propio script: `a=7ca24d1d5eba b=1dad85dc3fcb` | Baja — defecto del instrumento de verificación, corregido en el acto |
| **E-29** ✅ | **Cambiar el `uid` de un tablero provisionado duplica su registro en Grafana 13.** Dos registros con el mismo id interno; el proveedor no puede borrar ninguno y el tablero responde 500. **Resuelto 2026-09-15** quitando la anotación `grafana.app/managedBy` del huérfano y borrándolo por `/apis/dashboard.grafana.app`. **Regla: el `uid` se fija en la primera versión de un tablero y no se cambia** | `found more than one provisioned dashboard with ID 1012910857539584` | Baja — resuelto; la regla evita repetirlo |
| **E-30** ✅ | **Corregido 2026-09-15**: `--modo auto` lee k3s, detecta coinquilinos del host y solo cuenta OOM recientes. **`banco-metrics` (T-201) seguía midiendo el banco v1.** `snapshot` enumera contenedores Docker y emite `CRIT` por los 50 contenedores `zone*` del v1 parados; no ve ningún pod de k3s. El *skill* `banco-metrics` describe todavía HDFS, Kafka por zona, Redis y Spark | `banco_metrics.py snapshot`, 2026-09-15: `[CRIT] zone3-api-gateway no esta corriendo`… «y 42 contenedores mas detenidos» | **Alta para Fase 4** — es el control experimental que distingue saturación del host de fallo inyectado, y hoy no observa el banco que se va a someter a campañas |
| **E-32** ✅ | **Resuelto 2026-09-26**: aislamiento activo en las dos arquitecturas (4 `NetworkPolicy` + `ResourceQuota`); cruce `a→b` y `b→a` bloqueado y comprobado en `verificar-e2e.sh §12`. **No hay aislamiento entre arquitecturas (T-019, D-I).** 0 `NetworkPolicy`, 0 `ResourceQuota`, 0 `LimitRange` en el clúster | Desde `arq-a/catalog-api` (contenedor `core`), `wget http://pricing-api.arq-b.svc.cluster.local:8080/pricing-api/api/estado` devolvió el JSON de estado. **Esa prueba dejó una fila en el corpus**: `zona = b`, `pricing-api-1`, `/pricing-api/api/estado`, 2026-09-15 03:13:05, `id_transaccion = 7b7fbbdf-8067-42e5-8109-907ecf02d303`, `id_consumer` nulo. No se borró (decisión del usuario) | **Alta** — con 4 arquitecturas y campañas, un fallo o una ráfaga en una puede contaminar a otra, y la comparación entre arquitecturas es el eje de la tesis |
| **E-33** | **`capacidad.py` arrastra premisas retiradas.** Su docstring describe NameNode, Hive y Trino; cuenta `consumer-test` en `arq-b` — **y desde el 2026-10-11 ese pod no existe en NINGUNA zona** (`consumerTest.enabled: false` en las cuatro), así que la línea `(1, 128, 10)` de su tabla y el recorte `D` entero sobran; y el «host en reposo» (12 994 Mi) es del 2026-08-23, antes de cualquiera de los coinquilinos de E-24 | salida de `capacidad.py arq-a.json arq-b.json`, 2026-09-15 | Media — las cifras de margen (8 372 Mi) son optimistas en al menos 137 Mi y en lo que ocupe el coinquilino (E-24) |
| **E-34** | **El corpus superó el presupuesto por consulta de ClickHouse.** Con 13,6 M de filas (760 MiB), tres invariantes de `verificar-e2e.sh` que agrupaban por `id_transaccion` sobre el corpus ENTERO se rechazan con `Code: 241 memory limit exceeded` (`max_memory_usage` 900 Mi). **Remedido 2026-10-24: el corpus va por 19 470 196 filas y 1 147 MiB**, 43 % más que cuando se detectó, lo que confirma que la mitigación era necesaria y no opcional. **Mitigado 2026-09-26**: son invariantes estructurales, así que se comprueban sobre `VENTANA_CICLO` (24 h) y el coste deja de crecer con el histórico | 73/73 tras acotarlas; antes 69 OK / 4 fallos, tres por esta causa | Media — **afecta también a Fase 5 y 7**: cualquier consulta de corpus completo con agregación por transacción necesitará ventana, `GROUP BY` externo o más memoria |
| **E-8** | `main-api-gateway` (límite 64 Mi) muere por OOM si se usa como generador de carga | Comprobado con 120 `curl` concurrentes desde dentro. Usar `port-forward` desde el host | Baja — conocida, con rodeo |
| **E-9** | **Sesgo entre pods de `metrics-server`** | **9 s medidos** entre las lecturas de dos pods, con `--metric-resolution=15s` y sin historia. Cota inferior sobre el ancho de ventana W (R-2) | Media — argumento adicional a favor de D-F |
| **E-70** | **Las anotaciones de Grafana fallan en silencio: la API ya no acepta `admin:admin`.** Comprobado el 2026-12-01 al anotar la ventana de T-214a: `/api/annotations` devuelve **401** `password-auth.failed`, desde el Ingress y desde dentro del pod. `GF_SECURITY_ADMIN_PASSWORD=admin` solo vale en la **primera** inicialización; la contraseña se cambió después en la base de Grafana. `ejecutar-campana.py:175` anota con `GRAFANA_AUTH` por defecto `admin:admin`, **con `capture_output` y sin mirar la respuesta**, y `verificar-e2e.sh` usa la misma credencial | 401 en `/grafana/api/annotations` y `/api/annotations` (`kubectl exec deploy/monitoring-grafana`); `t214a-registro.json` deja la anotación PENDIENTE | **Media.** El corpus no se contamina —las ventanas viven también en los registros JSON y en `banco.campanas`—, pero las campañas pierden su marca visual sin que nadie lo note. Arreglo: que `anotar()` compruebe el código HTTP y aborte; credencial por `GRAFANA_AUTH` o *token* de cuenta de servicio, no por defecto en el código |

### 2.3 Defectos del propio instrumento de verificación

| # | defecto | evidencia |
|---|---|---|
| **E-27** | **El convenio de `format` de `generar-paneles.py` es incorrecto para el plugin 4.x.** `q()` dice «1 = serie, 2 = tabla»; el plugin usa **0 = serie, 1 = tabla, 2 = logs**. 6.1 y 6.3 se ven bien porque sus series ya son anchas y sus *stats* toleran el formato logs. El explorador 6.5 usa el correcto | Con 1, `(time, entidad, valor)` vuelve como una tabla larga: 1 serie en vez de 8 | Media — corregir `q()` y regenerar 6.1/6.3 verificando por API |
| **E-28** | **`ventanear.py` remite a un `exportar.py` que no existe** para las Estructuras 1 y 2 | `ls tools/ventaneo/` | Media — la Estructura 2 (tensor para GDN) no tiene implementación |
| **E-10** ✅ | ~~**`verificar-e2e.sh` imprime saltos/transacción sobre una ventana de 15 minutos.**~~ **Corregido 2026-09-09:** la ventana pasa a 24 h y se imprime el número de transacciones que sostienen el cociente. Ahora da `a=1,73 b=3,96 sobre 279 716 transacciones/24h`. Original: En el valle del ciclo esa ventana no da para un cociente estable | Hoy imprimió `a=1,86` cuando el corpus completo da **1,73**. La **aserción** es robusta (solo exige que b − a ≥ 1,00); el **número impreso** no es citable. Es la tercera vez que aparece esta clase de defecto — un fallo por escasez de datos indistinguible de un fallo real |

### 2.4 Deuda documental

| # | defecto |
|---|---|
| **E-11** ✅ | **Resuelto 2026-09-15:** `ESTADO-ACTUAL.md` reescrito con solo el estado vigente; la bitácora completa archivada en `historico/`. Original: `ESTADO-ACTUAL` §3 y §6 estaban rancios: §3 lista tareas de Trino, HDFS y `stream-writer.py`, retirados el 2026-08-26; §6 dice que la Fase 4 está bloqueada y da 12/30 en Fase 3. Ambas **contradicen al §1 del mismo fichero** |
| **E-12** 🟡 | **Es más amplio de lo que decía esta línea.** Medido el 2026-09-11: **cinco versiones distintas** conviven en 18 ficheros del plan (0.8.0, 0.14.0, 0.15.0, 0.16.0, 0.17.0) contra `VERSION` = 0.17.0. Sincronizados los seis que se tocaron esa sesión (03, 06, 07, 14, 15, `ESTADO-ACTUAL`) siguiendo la convención del CHANGELOG —se sube la cabecera de lo que se toca, no de todo— así que **queda abierto para 01, 02, 04, 05, 08–13 y el README del plan**, que son los que no se han revisado desde su versión declarada |
| **E-13** 🟡 | **2026-09-15:** aviso de obsolescencia añadido en Fase 2, 4, 5 y 6; los bloques se conservan como diagnóstico de partida. Original: Los «Diagnóstico actual» de Fase 2, Fase 4 y Fase 5 describen el banco v1. En Fase 4 las **cuatro** afirmaciones del bloque son falsas hoy |
| **E-14** | El checklist de Fase 6 versiona los dashboards en `monitoring/grafana/dashboards/`, que es ruta del banco v1 y hoy vive bajo `banco-v1/`. El v2 necesita la suya |
| **E-15** 🟡 | **2026-09-15:** aviso añadido en §3.5; el recálculo sigue pendiente. Original: Fase 7 §3.5 razona sobre `INFRA_POR_ZONA = 2 048 Mi` = «Kafka, Spark y DataNode» por arquitectura. **Spark y HDFS no existen.** Toda su tabla de opciones está evaluada sobre una premisa retirada |

---

## 3. Mejoras propuestas

### 3.1 Baratas, y hay que hacerlas antes de la captura definitiva

1. ✅ **HECHO 2026-09-09.** **Acotar el path malformado** a un conjunto fijo de tres o cuatro rutas inválidas (E-1). Una
   línea en `traffic_generator.py`. Después de capturar, arreglarlo obliga a tirar el corpus.
2. ✅ **HECHO 2026-09-09.** **Atribuir el `503` en la traza** (E-2). El *shedding* ya emite `X-Shed`; basta con emitir
   una cabecera análoga en deadline y en fallo de dependencia, y que Envoy la registre. Coste
   bajo ahora, alto después: es cambio de esquema.
3. ✅ **HECHO 2026-09-09** (`tasa_degradado` y `resp_bytes_cv` en `tools/ventaneo/catalogo.py`). **Añadir un estadístico de degradación** al catálogo del Eje 2 de Fase 5 (E-3) — dispersión
   de `resp_body_size`, o tasa de respuestas por debajo de un umbral de tamaño — y trazarlo
   explícitamente al mecanismo D, como el propio Eje 2 exige de cada estadístico.
4. ✅ **HECHO 2026-09-09** — y la causa raíz era el `-Xmx1G` por defecto de la imagen, no el límite. **Dimensionar Kafka de verdad** (E-5, T-K1). El límite actual está puesto a ojo y el
   contenedor vive al 93 % de él.

### 3.2 Estructurales

5. ✅ **HECHO 2026-09-09.** **Sustituir el `hostPath` absoluto por un ConfigMap generado en el despliegue** (E-6).
   `desplegar.sh` ya lee los manifiestos; crear el ConfigMap desde ahí desacopla el clúster de
   la ruta del repositorio, y de paso hace el despliegue reproducible en otra máquina.
6. **Un solo endpoint de administración**, diseñado una vez para servir a tres sitios:
   *configuration drift* (Fase 4, T-216), la rampa de `I(t)` (Fase 2 §2.2) y el control de
   escritura de Fase 8 §8.2. El plan los trata hoy como tres cosas distintas y son la misma.
7. **Persistir los contadores de `/api/estado` como serie**, no solo como sonda puntual. Son la
   única fuente que distingue los tres `503`, y hoy se pierden entre lecturas.
8. ✅ **HECHO 2026-09-09.** **Ventanas del corpus completo en `verificar-e2e.sh`** (E-10), o intervalo de confianza en
   los números que imprime. Ya se hizo con la comprobación de 4xx por esta misma razón.

### 3.3 De método

9. ✅ **HECHO 2026-09-09** — el job existe (`tools/ventaneo/`), A y C funcionan y ya hay ocho datasets catalogados. **Empezar el ventaneo de Fase 5 ya, con granularidades A y C.** La C **no está bloqueada**,
   al contrario de lo que dice `BITÁCORA` §1: las cuatro aristas internas de la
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
13. **Calibrar el punto de operación por la COLA, no por la media** *(2026-09-11)*. El
    cociente `concurrencia_pico / umbral.en_vuelo` predice mal: `pricing-api` y `payments-api`
    midieron **0,25 y 0,23** —prácticamente el mismo— con **1,03 % y 4,84 %** de shedding. El
    shedding responde a la **cola** de la concurrencia, y las colas difieren porque los
    procesos de llegada difieren: el tráfico de `payments` cruza dos puertas de probabilidad
    (0,4 × 0,5), el de `pricing` sale de un fan-out determinista. **La atrición no solo
    entrega menos tráfico: entrega tráfico con más varianza.**

    Consecuencia para T-024 y T-040: **las arquitecturas C y D no se pueden calibrar por
    analogía** con las dos existentes. Cada una necesita su propia medición del régimen de
    saturación, y el procedimiento correcto es fijar `carga` por diseño —qué nodo es el
    cuello— y luego **barrer `en_vuelo`** hasta caer en la banda, midiendo contra la fase
    activa del ciclo.

    Y un hallazgo que va más allá de la calibración: si la topología determina la varianza del
    proceso de llegadas, **dos arquitecturas con la misma carga nominal presentan regímenes de
    saturación distintos**. Eso es señal para los detectores de Fase 7, no ruido — y es un
    argumento a favor del eje de complejidad de la tesis que el plan no había formulado.

14. **Línea base con variabilidad declarada, antes de las campañas** *(2026-09-15)*. El «normal» del
    banco es periódico y casi determinista: el total semanal varía 0,66 % entre semanas, el error es 0
    en todas las noches y en el 99,6 % de las horas de fin de semana, y 3 de 8 servicios nunca producen
    error. Inyectar Chaos Mesh sobre eso produce anomalías triviales `[Wu-2021-Benchmark]`. Propuesta:
    ruido de baja frecuencia sobre el multiplicador, deriva lenta, días atípicos, perfil de tráfico por
    arquitectura (RTA de D-B) y *pool* por arquitectura (E-22). Detalle:
    `artefactos-fase2/revalidacion-corpus-2026-09-15.md §5`.

12. **Redefinir la anomalía de forma (*shapelet*) contra una línea base ya bimodal.** El
    *shedding* produce p50 ~100 ms y p95 ~1 500 ms en operación **normal**. La especificación
    actual («alterar la distribución a bimodal») describe algo que el banco sano ya hace.

---

## 4. Lo medido en la sesión de corrección (2026-09-09)

### 4.1 T-038 no hace falta como está escrita, y aplicarla distorsionaría el fenómeno

T-038 pide **subir la tasa de tráfico antes de generar ningún dataset**, con el criterio
«p05 ≥ 20 filas por ventana en el servicio más pobre». Con el job de ventaneo ya construido se
pudo medir por primera vez sobre el pipeline real, y el criterio **global** falla en casi todo
el barrido:

| dataset | p05 peor servicio | % de ventanas bajo 20 |
|---|---|---|
| arq-a · W=60 s | 1 | 51,7 % |
| arq-a · W=300 s | 2 | 45,8 % |
| arq-a · W=900 s | 7 | 25,6 % |
| arq-b · W=60 s | 2 | 36,6 % |
| arq-b · W=300 s | 9 | 18,5 % |
| arq-b · W=900 s | **35** | **0 %** |

Pero **condicionado a la fase del ciclo**, que es como usted resolvió D-B, el cuadro se
invierte:

| dataset | p05 en fase **activa** | p05 en **valle** |
|---|---|---|
| arq-a · W=60 s | 14 | 1 |
| arq-a · W=300 s | **39** | 1 |
| arq-a · W=900 s | **226** | 4 |
| arq-b · W=60 s | **76** | 2 |
| arq-b · W=300 s | **267** | 4 |
| arq-b · W=900 s | **1 133** | 26 |

**El criterio ya se cumple en la fase activa** en cinco de los seis casos, y el único que no
(arq-a a W=60 s, p05 = 14) está cerca. Lo que falla es el valle — **por diseño**, y un sistema
real tampoco tiene tráfico de madrugada.

Consecuencia: subir la tasa de tráfico no es necesario, y sería **contraproducente**. El valle
es donde los detectores producen falsos positivos; aplanarlo le quitaría al experimento su parte
más informativa. **T-038 debe reescribirse** como «p05 ≥ 20 condicionado a la fase del ciclo, y
la adecuación de muestreo se reporta como covariable», que es exactamente su respuesta a D-B.

Queda un hallazgo firme: **la cota inferior depende de la topología**. A igualdad de ventana,
el servicio más pobre de arq-b tiene entre 3 y 5 veces más filas que el de arq-a, porque la
cadena lineal adelgaza el tráfico en cada salto y el fan-out de B lo mantiene. Eso hay que
reportarlo en toda comparación A contra B, no promediarlo.

### 4.2 La falla gris se ve en la serie, y desaparece justo en la frontera correcta

Granularidad C sobre arq-b, W=300 s: la arista `edge-api → pricing-api` acumula **0,42 %** de
error y la arista `externo → edge-api`, que va inmediatamente aguas arriba, **0 %**. Ahí está el
mecanismo D entero en dos números: `pricing` rechaza, `edge` (política `parcial`) absorbe y
responde 200. Un dataset construido solo con granularidad A no contiene esa diferencia.

### 4.3 La discontinuidad del corpus (E-17)

Las correcciones de hoy cambian la **forma** del dato, que es justamente por lo que había que
hacerlas antes de la captura definitiva. El efecto secundario es que **el corpus anterior al
2026-09-09 y el posterior no son el mismo experimento**. Dos consecuencias operativas:

1. Ningún dataset de Fase 5 debe cruzar esa frontera. El `--desde` de `ventanear.py` es el
   sitio donde se hace cumplir, y `banco.datasets.rango_ini` deja constancia.
2. Los ocho datasets generados hoy (`barrido-*`, `a-A-W60s30-*`, `b-C-W300`) son
   **exploratorios**: se construyeron sobre el corpus viejo para validar el job y medir §4.1.
   No sirven como insumo de Fase 7 y así están anotados.

---

## 5. Lo que este registro no cubre

- **No se auditó `banco-v1/`.** Está congelado; sus defectos conocidos (SIGTERM en las 12
  imágenes `zoneN-*-app`) siguen registrados en `BITÁCORA` §8 y no se han revisado.
- **No se midió el consumo bajo campaña** (T-204, T-014, T-033): todas las cifras de recursos
  de este documento son de régimen normal. Un `requests` derivado del reposo es una cota
  inferior, no un dimensionamiento — es la lección de T-031, y sigue sin aplicarse a la malla.
- **El factor 0,43** que se usó para recalibrar `MAX_EN_VUELO` en los ocho nodos es **una sola
  medida, extrapolada**. Los otros siete nodos no se barrieron (resto de T-214).

---

*Documento nuevo, v0.15.0.*
