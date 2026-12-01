# Estado del arte: análisis textual

**Versión del plan:** 0.48.0 · **Última edición:** 2026-11-30

> **Qué es.** La redacción en prosa del mapeo comparativo de `17-estado-del-arte-bancos-y-datasets.md`.
> No añade fuentes ni datos: cada afirmación sale de una ficha del documento 17, que conserva los
> niveles de evidencia (V, R, S, I, —, ✗), las citas literales y las secciones de origen. Cuando
> aquí se dice que una fuente «no indica» algo, significa que el texto leído no lo dice, no que la
> fuente no lo haga. Las conclusiones valen solo para las 20 fuentes revisadas.

---

## 1. Planteamiento

La evaluación de detectores de anomalías depende tanto del detector como de los datos sobre los que
se mide. En microservicios esa dependencia es más fuerte, porque la anomalía observable resulta de
tres decisiones del constructor del dataset: cómo se genera el comportamiento normal, cómo y dónde
se provoca el fallo, y qué se considera etiqueta. Si esas decisiones no se declaran, dos números de
F1 obtenidos sobre «el mismo» sistema pueden no ser comparables.

Este análisis sitúa el banco de la tesis frente a la literatura con cuatro preguntas:
1. Cómo obtienen la normalidad y las anomalías los bancos y datasets existentes.
2. Qué fallos inyectan y con qué mecanismo.
3. Cómo tratan el estado compartido (bases de datos, caches, colas).
4. Qué aporta el banco que esas fuentes no aportan, y en qué se queda corto.

## 2. Cómo se construyó el corpus

Se hizo un mapeo comparativo acotado, no una revisión sistemática completa:
- Se partió de una semilla de diez fuentes.
- Se hizo una única ronda de *snowballing* que añadió cinco más.
- Aparte se revisaron los datasets donde se publicaron los cuatro modelos de Fase 7 (USAD,
  OmniAnomaly, GDN y TranAD).
- El total son veinte fuentes.
- Después se hizo una **verificación dirigida** (documento 17, §13): una búsqueda corta para
  intentar refutar las dos afirmaciones que dependen de que «ninguna fuente lo haga», la forma
  temporal y el estado compartido. Las seis fuentes que leyó no entran en el corpus de veinte; solo
  sirven para matizar esas dos afirmaciones.

Todas, incluido el propio banco, se codificaron con el mismo libro de códigos de doce dimensiones:
- D1, origen de la normalidad.
- D2, modelo de carga.
- D3, mecanismo de anomalía.
- D4, capa.
- D5, forma temporal.
- D6, tipos.
- D7, *ground truth*.
- D8, modalidades.
- D9, topología y complejidad.
- D10, estado compartido.
- D11, reproducibilidad.
- D12, críticas de Wu y Keogh.

Aplicar al banco la misma vara era la única forma de afirmar en qué se distingue sin inclinar la
comparación a su favor. Por la misma razón, en el banco se separa siempre lo **implementado hoy** de
lo **declarado en el plan y aún sin ejecutar**.

El corpus tiene huecos que conviene decir desde el principio:
- No se pudieron leer los artículos de OmniAnomaly (origen de SMD), µBench (TPDS) y MSDS.
- No se pudo leer la documentación oficial de GAIA.
- Las secciones finales de Fang et al. solo se leyeron como resumen.
- El AIOps Challenge 2022 se sustituyó por RCAEval porque no tiene datos públicos.

Donde estos huecos afectan a una conclusión, se señala.

## 3. Cómo se obtiene la normalidad

Casi todas las fuentes de microservicios generan la normalidad en un **banco controlado**, no en
producción:
- AnoMod, Eadro, Nezha, RCAEval, Fang y MicroServo despliegan aplicaciones de referencia sobre
  Kubernetes o Docker: TrainTicket, SocialNetwork, Online Boutique y Sock Shop.
- LO2 llama «producción» a su sistema, pero lo ejecuta cada hora como tarea programada en un
  servidor de investigación.
- Las excepciones con datos de producción real son las del AIOps Challenge de 2018–2020 (Li et al.
  2022) y, entre los datasets de los modelos, SMD, SMAP y MSL.

Donde más varían las fuentes es en el **modelo de carga**, y en general es la dimensión peor
descrita:
- Eadro usa simuladores propios «a tasa uniforme», de 0,2 a 3 peticiones por segundo.
- RCAEval genera «carga aleatoria» de 10 a 200 peticiones por segundo.
- LO2 elige las tareas de Locust con igual probabilidad y declara que la variación de carga no es
  diseñada.
- AnoMod usa las pruebas de EvoMaster.
- Fang modela al usuario con una máquina de estados, con una media de unos 16 QPS.
- Nezha y MicroServo no describen su generador.

Ninguna de las fuentes que inyectan fallos declara una carga con estructura temporal explícita,
como un ciclo diario. DeathStarBench usa usuarios reales y µBench admite carga dirigida por
trazas, pero ninguna de las dos inyecta fallos.
Esto importa porque, sin variación natural de la carga, la normalidad es casi estacionaria y
cualquier perturbación destaca. Así se fabrican anomalías triviales en el sentido de Wu y Keogh.

El banco genera la carga con una curva λ(t) sobre un reloj simulado (la curva `laboral`). Esa
decisión ya está implementada; lo que falta es demostrar con campañas que la variación diaria hace
el problema más difícil.

## 4. Cómo se producen las anomalías

### 4.1 Mecanismos

Hay tres familias de mecanismos:
- **Herramientas de caos sobre la infraestructura.** Es la más común: ChaosMesh en AnoMod, Fang y
  MicroServo; ChaosBlade en Eadro y AnoMod; stress-ng y `tc` en RCAEval y en el reto de 2020. Actúan
  sobre recursos (CPU, memoria, disco) y sobre la red (retardo, pérdida, partición).
- **Defectos de código.** RCAEval modifica el código fuente (parámetros incorrectos u omitidos,
  llamadas omitidas, retornos erróneos, manejadores de excepción ausentes). Nezha usa inyectores por
  lenguaje que alteran el comportamiento sin reiniciar el servicio. Fang lo hace con agentes JVM.
- **Situaciones que no son inyección.** LO2 provoca errores por mal uso de la API (53 tareas
  erróneas, sin inyección de fallos). TrainTicket replica 22 fallos tomados de una encuesta
  industrial como ramas de código.

En amplitud de catálogo destaca Fang et al., con 31 tipos en seis o siete categorías (el propio
texto se contradice en el número): recurso, red, HTTP, JVM, DNS y tiempo.

### 4.2 Forma temporal

La forma temporal de la anomalía casi nunca es una variable:
- Eadro inyecta fallos de 2 o 10 minutos según el sistema.
- Nezha, fallos de 3 minutos.
- Fang alterna 4 minutos normales y 4 de fallo.
- AnoMod mantiene el fallo durante toda la carga.
- RCAEval y MicroServo no indican la duración.

Ninguna fuente declara perfiles distintos, como pico, rampa o escalón sin retorno, ni una intensidad
relativa a la capacidad del nodo. Todas tratan la anomalía como un rectángulo de duración fija.

La verificación dirigida matiza esta conclusión sin invertirla. Fuera del corpus aparecen formas no
rectangulares, pero sueltas y ligadas a un tipo de fallo concreto:
- Exathlon, un banco de Spark con solo métricas, tiene un tipo de evento que mantiene la entrada
  alta «hasta que la aplicación termina cayendo»: una anomalía sin retorno.
- CausalRCA inyecta la fuga de memoria asignando memoria de forma continua, es decir, una rampa
  implícita (leído solo como resumen).
- AIOps2025 sortea la duración y la magnitud de cada fallo dentro de rangos que publica con el
  dataset, pero sin perfil.

Lo que sigue sin aparecer es la forma temporal tratada como **variable experimental controlada**, con
intensidad relativa a la capacidad. Esa es la formulación que puede sostener la tesis.

### 4.3 Validez de los casos

La aportación metodológica más relevante del corpus es de Fang et al.:
- Un caso inyectado solo se acepta si produce una anomalía discernible en los puntos de entrada del
  sistema. Con ese criterio, el 84,4 % de sus 9 152 inyecciones no produjo anomalía y se descartó.
- Al aplicar su tipología a once subconjuntos de datasets previos, el 86 % de los casos resulta ser
  de Tipo I o II. El Tipo I tiene el síntoma solo en el servicio inyectado; el Tipo II no tiene un
  síntoma pronunciado. Muy pocos casos muestran propagación (Tipo III).

Dicho de otro modo, gran parte de los datasets públicos de microservicios no pone a prueba lo que
promete: la propagación de fallos entre servicios.

### 4.4 Visibilidad en trazas

Dos fuentes advierten sobre lo que las trazas pueden mostrar:
- Nezha muestra que los fallos de retorno erróneo y de excepción no se manifiestan en la latencia,
  así que los métodos basados solo en la latencia de las trazas no los ven.
- Eadro afirma que los métodos de trazas solo detectan anomalías con un impacto grande sobre las
  invocaciones.

Para un banco que solo entrega trazas, esto significa que las campañas con firma de error deben
analizarse también por el código de respuesta, no solo por la latencia.

## 5. Qué se etiqueta

La etiqueta casi siempre se **deriva de la inyección**, no de una anotación independiente:
- Eadro: la ventana de observación es anómala si en ella hubo inyección.
- RCAEval: añade un «indicador raíz», la métrica concreta afectada.
- Nezha: baja hasta la región de código o el tipo de recurso.
- LO2: etiqueta por corrida.
- Fang: etiqueta por servicio, después del filtro de validez.

La anotación manual solo aparece donde las anomalías son reales: en NAB, en SMAP y MSL (desde
informes de incidentes de la NASA) y en el reto de 2018.

La etiqueta derivada de la inyección tiene la ventaja de no depender de un juicio humano. Su
problema es el que señala Fang: si el fallo no tuvo efecto observable, la etiqueta afirma una
anomalía que no existe en los datos. Además, ninguna fuente etiqueta el **camino de propagación**,
solo el origen.

Exathlon, encontrado en la verificación dirigida, ofrece una alternativa: cada anomalía lleva un
intervalo de causa raíz, que coincide con la inyección, y un **intervalo de efecto extendido**, que
termina cuando las métricas vuelven a la normalidad o queda nulo si no vuelven. Es una forma de
etiquetar los efectos que sobreviven a la inyección.

GAIA es un caso aparte. Fang la excluye de su comparación por inconsistencias en las anotaciones,
su licencia se contradice entre dos partes del repositorio y su documentación no fue accesible. Por
eso queda fuera de la comparativa.

El banco declara una etiqueta por campaña en `banco.campanas`, con un evento de control negativo en
el mismo nodo. En las fichas codificadas no se registró un control negativo equivalente en ninguna fuente. Esta
lectura es nuestra: no se buscó de forma explícita, así que conviene verificarla antes de
afirmarla en la tesis. Pero el banco
aún no aplica un filtro de validez como el de Fang, y esa es la incorporación más barata y más
necesaria que sugiere este análisis.

## 6. El estado compartido

Esta es la dimensión que motivó el análisis, y la respuesta tiene matices.

**El estado está en todas partes, pero rara vez es objeto de estudio.**
- DeathStarBench usa memcached y MongoDB como servicios de apoyo.
- µBench permite añadir bases de datos como contenedores auxiliares (*sidecars*).
- GAIA monitoriza Redis y MySQL.
- LO2 tiene un único MySQL, que se reinicia entre corridas.

En estas fuentes el estado es infraestructura de apoyo, no algo que se perturbe.

**Cuatro fuentes sí inyectan sobre el estado:**
- AnoMod tiene una categoría de fallos de base de datos: presión de caché, agotamiento del *pool* de
  conexiones y problemas de transacción. No indica qué base de datos es ni si la comparten varios
  servicios.
- Fang inyecta latencia y excepciones MySQL **desde el cliente**, en la JVM del servicio, no sobre
  la base de datos.
- El dataset de 2020 descrito por Li et al. cierra el puerto de la base de datos o reduce su límite
  de sesiones.
- TrainTicket replica un fallo, F11, en el que dos servicios (pago y cancelación) escriben de forma
  asíncrona el mismo valor en la base de datos sin control de orden.

**Sobre la propagación,** DeathStarBench documenta que un cuello de botella en memcached puede
saturar el NGINX de entrada. Esa propagación ocurre a lo largo de la cadena de llamadas, no entre
servicios que no se llaman. LO2 plantea como pregunta abierta cómo determinar la causa raíz cuando
un único error causa anomalías en varios servicios.

**La conclusión, acotada a estas veinte fuentes:**
- Ninguna modela el estado compartido como una **arista explícita** del grafo de dependencias.
- Ninguna construye deliberadamente un acoplamiento entre servicios que no se invocan, con su efecto
  etiquetado.
- TrainTicket F11 es lo más cercano, pero es un fallo funcional (un valor incorrecto) y no forma
  parte de un dataset etiquetado.
- El fallo F5 de TrainTicket, un *pool* de hilos compartido por dos tipos de petición, muestra una
  forma de interferencia distinta: dentro de un servicio, no entre servicios.

La verificación dirigida encontró dos fenómenos cercanos, ninguno de los cuales es el del banco:
- **Interferencia por coubicación.** LEMMA-RCA (escenario *noisy neighbor*), Exathlon y el uso de
  DeathStarBench en KIMetrix cargan la CPU o la memoria de un nodo compartido. Es un recurso físico,
  no un estado lógico, y en ninguna se dice que se etiquete el efecto sobre el vecino.
- **Fallos sobre almacenamiento compartido.** AIOps2025 inyecta sobre TiDB y sobre un Redis, pero
  etiqueta solo la causa raíz y no dice qué servicios comparten ese almacenamiento.

Conviene, por tanto, separar en la tesis la interferencia por recurso físico compartido, que sí
existe en la literatura aunque sin etiqueta del efecto, del acoplamiento por estado lógico entre
servicios que no se llaman, que es lo que mide H y sigue sin aparecer.

El banco declara el estado compartido como arista del grafo y lo cuantifica con la medida H, el
número de pares de clientes del mismo estado que no se alcanzan por llamadas. En `arq-d`, H = 3.
**Es un diferencial de diseño, no todavía de resultado:** ninguna campaña apunta al cache, y hoy
ese cache es un contador con contención despreciable.

## 7. Topología y complejidad

Las fuentes de microservicios trabajan con pocas topologías fijas: TrainTicket, SocialNetwork,
Online Boutique y Sock Shop. La comparación entre sistemas es la única variación de complejidad que
ofrecen. Fang aporta un dato útil: su TrainTicket alcanza una profundidad de llamadas de 7, frente a
2–4 en los datasets previos, y siete de ellos no pasan de 2–3 saltos.

Una observación lateral: TrainTicket aparece con 41 servicios en la mayoría de las fuentes, con 50
en Fang y con 64 en RCAEval. Son versiones o conteos distintos del mismo sistema, así que citarlo
sin versión no basta.

Solo µBench genera topologías de forma paramétrica, mediante el modelo Barabási-Albert. Pero µBench
no inyecta fallos ni etiqueta anomalías: es una fábrica de aplicaciones sintéticas, no un dataset.

El banco combina ambas cosas: un vector de complejidad declarado en cuatro arquitecturas
desplegadas, junto con una taxonomía de fallos con etiquetas. En las fuentes revisadas, esa
combinación no aparece.

## 8. Los datasets de los cuatro modelos

Los cuatro modelos que se compararán en Fase 7 se validaron en datasets lejanos a los microservicios:
- **SWaT y WADI** son plantas de tratamiento de agua con ataques lanzados sobre el sistema físico.
- **SMD** son métricas de servidores de una empresa de Internet. Si sus anomalías son reales o
  inyectadas no se pudo verificar.
- **SMAP y MSL** son telemetría espacial con anomalías reales anotadas por expertos.
- Solo TranAD usa un dataset de sistema distribuido, **MSDS**, sobre OpenStack. Su mecanismo de
  fallo quedó sin verificar, y sus logs y métricas están en una zona horaria distinta de la de las
  trazas.

Hay dos consecuencias para la tesis:
1. **Los números publicados no son comparables entre sí.** GDN submuestrea SWaT a 10 segundos y
   descarta las primeras muestras, por eso trabaja con una décima parte de las filas que usan USAD y
   TranAD. USAD usa *point-adjust*, que según Kim et al. infla las métricas. TranAD se contradice en
   cuántos datasets usa.
2. **GDN no consume un grafo dado, lo aprende.** El plan lo presenta como el modelo que «requiere
   explícitamente un grafo de dependencias». Su artículo, en cambio, aprende las aristas a partir de
   los datos, y el grafo previo es opcional. Si en Fase 7 se le dará o no el grafo declarado del
   banco es una decisión aplazada a esa fase.

Con la reserva de que solo se revisaron los artículos originales, ninguno de los cuatro modelos se
evaluó allí frente a una topología de microservicios conocida.

## 9. Posición del banco

A partir del análisis de relevancia, la comparativa de la tesis se acota así:
- **Comparación completa** con cuatro fuentes: Fang, RCAEval, AnoMod y Eadro. Eadro es la única que
  evalúa detección por ventana, la misma tarea que Fase 7.
- **Contraste por eje:**
  - Complejidad: µBench.
  - Estado compartido: AnoMod, Li et al., TrainTicket, LO2 y DeathStarBench.
  - Visibilidad en trazas: Nezha y Eadro.
- **Referencia aparte** con los datasets de los modelos, para explicar sus números publicados.
- **Fuera de la comparativa:** MicroServo, GAIA, TADBench y el dataset privado de Orange.

Frente a ese conjunto, el banco se distingue en tres ejes:
1. **Complejidad declarada y variable con fallos etiquetados.** Es el único eje ya desplegado.
2. **Estado compartido como arista**, incluido el acoplamiento entre servicios que no se llaman.
3. **Forma temporal de la anomalía como variable experimental:** pico, rampa y escalón sin retorno,
   con intensidad relativa a la capacidad. Fuera del corpus hay formas no rectangulares sueltas
   (Exathlon, CausalRCA), pero no como variable controlada.

Los tres están declarados, pero los dos últimos dependen de campañas que no se han ejecutado: de 68
campañas, una ejecutada.

En otras dimensiones el banco queda por debajo de la literatura:
- Entrega solo trazas, cuando las fuentes centrales entregan métricas, logs y trazas.
- No inyecta defectos de código.
- No aplica un filtro de validez de casos.
- Su volumen ejecutado es mínimo frente a los cientos de casos de RCAEval o Fang.

## 10. Implicaciones

Del análisis se desprenden, por orden de coste, cinco incorporaciones. Ninguna está decidida.
1. **Adoptar el filtro de validez y la tipología de Fang** sobre `banco.campanas`. Es análisis sobre
   datos que el banco ya produce, y responde directamente a la crítica de trivialidad.
2. **Dirigir al menos una campaña al cache de `arq-d`.** Sin ella, el diferencial de estado
   compartido es solo de diseño. La literatura sugiere qué inyectar: presión de caché y agotamiento
   de conexiones (AnoMod), cierre de puerto o límite de sesiones (Li et al.), latencia en el cliente
   (Fang).
3. **Leer el código de respuesta además de la latencia** en las campañas con firma de error, por la
   advertencia de Nezha.
4. **Etiquetar un intervalo de efecto extendido** además de la ventana de inyección, como Exathlon,
   y publicar los rangos de duración e intensidad de las campañas, como AIOps2025. Encaja con el
   escalón sin retorno y con los efectos retardados a través del cache.
5. **Fijar en Fase 7 un preprocesado único** (muestreo, uso de *point-adjust*, grafo para GDN), para
   que la comparación de modelos no herede las inconsistencias de sus artículos de origen.

## 11. Límites de este análisis

- Es un mapeo de veinte fuentes elegidas por semilla y una sola ronda de *snowballing*. «Ninguna
  fuente hace X» no equivale a «la literatura no hace X». La verificación dirigida de la forma
  temporal y del estado compartido reduce ese riesgo para esas dos afirmaciones, pero fueron siete
  consultas web y seis lecturas, no una búsqueda sistemática; parte de lo leído llegó solo como
  resumen automático y debe releerse antes de citarse.
- Varias afirmaciones dependen de repositorios y no de artículos: µBench, GAIA, TADBench, MSDS y el
  conjunto de datos de OmniAnomaly.
- Los diferenciales del banco son de diseño mientras las campañas no se ejecuten. Cuando se
  ejecuten, este análisis debe revisarse con los resultados, empezando por el filtro de validez
  aplicado al propio banco.

---

*Las referencias completas, las claves de cita propuestas, el registro de acceso y la evidencia de
cada afirmación están en `17-estado-del-arte-bancos-y-datasets.md` (§2, §3, §11.1, §13).*
