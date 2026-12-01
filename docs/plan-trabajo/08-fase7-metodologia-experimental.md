# Fase 7 — Metodología Experimental: Entrenamiento, Hipótesis y Comparación

**Versión del plan:** 0.43.0 · **Última edición:** 2026-11-14
**Corresponde a:** `PlanTrabajo.txt` punto 7 (y formaliza los 3 ejes de comparación anunciados en el punto 3) · **Grounding adicional:** `docs/TESIS.md` OE 1.2.3

> ## ⚠️ Base metodológica: leer primero *(reescrito 2026-10-24)*
>
> **`artefactos-fase7/diseno-experimental-comparacion-modelos-2026-09-26.md` — VIGENTE.**
> Fija el diseño tras la decisión del usuario del 2026-09-26: **los 4 modelos se comparan sobre una
> misma arquitectura y una misma configuración** —la configuración es el *bloque*, el modelo es el
> *tratamiento*— y **nunca** el mismo modelo entre arquitecturas distintas. El vector de complejidad
> pasa a ser variable **descriptiva** y, si se refina, **paramétrica dentro de una misma familia de
> arquitectura**. Trae el protocolo de `[Demsar-2006]`, la advertencia de pseudo-replicación, tres
> alternativas de niveles del factor complejidad, el costo de captura y 17 preguntas abiertas.
>
> **`artefactos-fase7/marco-comparativo-arquitecturas-2026-09-26.md` — ALCANCE REDUCIDO.**
> Planteó el problema de comparar *entre* arquitecturas y la decisión de arriba lo disuelve en su
> mayor parte. **Sigue vigente** su inventario de los diez parámetros del manifiesto que quedan fuera
> del vector de complejidad: ya no como amenaza entre arquitecturas, sino como **lo que debe
> mantenerse idéntico entre niveles** del factor complejidad. Dos de ellos siguen siendo confusores
> que hay que fijar: `politica_dependencia` —decide en qué columna aparece un fallo— y la distancia al
> codo, que amplifica todo fallo inyectado y pega directo en el eje «tiempo de detección».
>
> **Dos avisos de aquella versión que ya no aplican** *(corregidos 2026-10-24)*:
> el banco **no está congelado** —se descongeló al cerrar la base comparativa y desde entonces se
> desplegaron `arq-c` y `arq-d`, se añadió el actuador y se generaron las 68 campañas— y el diseño ya
> **no tiene dos arquitecturas sino cuatro**, con lo que la objeción «con dos puntos no se distingue
> una tendencia de una diferencia» queda cubierta. Texto original: `historico/fase7-notas-de-cabecera-2026-09-26.md`.

## Objetivo

Definir cómo se entrena cada uno de los 4 modelos (USAD, OmniAnomaly, GDN, TranAD), qué hipótesis específica se prueba con cada uno, y cómo se comparan entre sí de forma estadísticamente defendible, en **4 ejes**: los 3 declarados por `PlanTrabajo.txt` punto 3 — **complejidad de arquitectura** (Fase 3), **ventana de tiempo de los datos** (Fase 5), **tiempo de detección de la anomalía** — más un cuarto eje incorporado en v0.2.0 a partir de `TESIS.md` OE 1.2.3: **volumen de datos históricos disponibles para entrenamiento** (§3.4).

**Nota sobre esta fase como entregable central, y sobre la secuenciación actual (actualizado 2026-08-21):** `TESIS.md` formula la pregunta de investigación del trabajo de grado directamente en términos de esta fase ("¿qué arquitectura... detecta mejor... y bajo qué condiciones?"). Las fases 1-6 son instrumento; esta fase produce el resultado científico que responde la pregunta de tesis. Dicho esto, el usuario fijó la prioridad de ejecución actual explícitamente: *"enfoquémonos en lograr el banco experimental robusto y parametrizable, por ahora"* — es decir, el esfuerzo inmediato es Fases 1-3 (y las dinámicas de Fase 2), no adelantar Fase 7. El alcance final de Fase 4 (qué fallos exactos) y de Fase 6 (qué paneles) **se refina experimentalmente** conforme el banco madura, en vez de cerrarse en esta etapa de planeación — ver notas correspondientes en `05-fase4...§2` y `07-fase6...`. Esta fase (7) sigue siendo el entregable científico central, pero es la última en ejecutarse, no la que determina recortes tempranos en las demás.

## Diagnóstico de partida

Esta fase no tiene diagnóstico de "código actual" porque no hay modelos entrenados hoy — su diagnóstico es de **disponibilidad de insumos**: esta fase no puede ejecutarse hasta que Fase 5 entregue al menos un dataset en Estructura 1, y su calidad de resultados depende directamente de qué tan bien Fase 4 haya calibrado el ground truth de cada tipo de fallo.

**Cómputo disponible (confirmado 2026-08-21, pregunta abierta #3):** 1× GPU NVIDIA RTX 3060, 12 GB VRAM. Esto resuelve la incertidumbre de diseño de v0.1.0 (que asumía posible CPU-only) a favor de entrenamiento en GPU para los 4 modelos, con las siguientes implicaciones concretas:
- Es una única GPU de gama media — no hay paralelismo multi-GPU. La matriz completa (§5) se ejecuta secuencialmente, no en paralelo por combinación; el presupuesto de tiempo de cómputo debe planearse en consecuencia (ver checklist).
- 12 GB VRAM es suficiente para USAD/OmniAnomaly/GDN con tamaños de ventana y batch moderados (los 3 son modelos comparativamente ligeros en la literatura original), pero **TranAD con meta-entrenamiento MAML es el más exigente de memoria** (mantiene gradientes de segundo orden/copias de parámetros por tarea) — puede requerir reducir el tamaño de meta-batch, usar first-order MAML (FOMAML) como aproximación, o gradient accumulation. Esto debe decidirse explícitamente y documentarse como desviación del paper original si aplica, no descubrirse a mitad de entrenamiento.
- No se requiere ajustar el diseño experimental a CPU-only (la rama de contingencia de v0.1.0 queda descartada).

> ✅ **Verificación cerrada el 2026-10-04 (D-K), revalidada el 2026-10-24.** `nvidia-smi` responde:
> **NVIDIA GeForce RTX 3060, 12 288 MiB, driver 595.99.02**, con **1 MiB en uso, 0 % de utilización**
> y 44 °C. Las estimaciones de VRAM de arriba dejan de ser supuesto declarado y pasan a poder
> validarse empíricamente. *(Este aviso llevaba 20 días diciendo que la GPU no estaba conectada:
> deuda documental, no técnica.)*
> Lo que **sigue en pie** es la advertencia de concurrencia, y no por la GPU sino por el host:
> 8 núcleos y 16,3 GiB con el banco encima (8,1 GiB en uso, `buff/cache` 8,2 GiB; el *swap*, eso sí,
> ya no está al 50 % sino en 24 KiB). **Entrenar y capturar no deben planearse como actividades
> simultáneas**, y es lo que §3.5 y T-708 tienen que resolver.

## Marco conceptual aplicable

Los 4 papers de modelo (`[Audibert-2020-USAD]`, `[Su-2019-OmniAnomaly]`, `[Deng-2021-GDN]`, `[Tuli-2022-TranAD]`), más la metodología de evaluación: `[Kim-2022-PA]` (crítica al point-adjustment), `[Huet-2022-Affiliation]` (métricas de afiliación temporal), `[Wu-2021-Benchmark]` (advertencia contra fugas triviales en ground truth sintético — aplica directamente porque *todo* el ground truth de este banco es sintético).

## 1. Hipótesis por modelo (punto de partida, refinar con el ejecutor)

Cada hipótesis se formula de forma que sea **falsable con los datos que este banco puede producir** (no una afirmación genérica del paper original, sino una predicción específica sobre el comportamiento de este instrumento):

| Modelo | Hipótesis específica | Tipo de fallo (Fase 4) que la pone a prueba más directamente |
|---|---|---|
| **USAD** (dos AE adversariales acoplados) | Al ser un modelo puramente reconstructivo sin componente temporal recurrente explícito, su desempeño se degrada más que el de OmniAnomaly/TranAD frente a fallos con **memoria temporal larga** (fail-slow gradual, concept drift), pero es competitivo o superior en fallos **puntuales/abruptos** (fail-stop, Byzantine, changepoint) | Fail-slow gradual (débil esperado) vs. changepoint (fuerte esperado) |
| **OmniAnomaly** (VAE secuencial + GRU + normalizing flows) | Su componente estocástico recurrente le permite capturar mejor la **autocorrelación** de fallos con memoria (fail-slow oscilante, limplock), superando a USAD/TranAD específicamente en la métrica de tiempo de detección para estos tipos | Fail-slow oscilante, limplock |
| **GDN** (GNN + atención entre servicios) | Al recibir explícitamente el grafo de dependencias (Fase 3), es el único de los 4 con ventaja estructural para **localizar el origen** de una propagación en cascada (Fase 2 §2.1) y para detectar *noisy neighbor*/*anti-correlated contention* (Fase 4), que dependen de relaciones entre nodos no capturables por un modelo que solo ve columnas planas | Cascading propagation, noisy neighbor, anti-correlated contention |
| **TranAD** (encoder-decoder + auto-condicionamiento + adversarial + MAML) | Su componente MAML le da ventaja de **adaptación few-shot** al cambiar de arquitectura piloto (Fase 3): entrenado en la Arquitectura A, debería requerir menos datos de la Arquitectura B/C para alcanzar el mismo desempeño que un modelo re-entrenado desde cero — esta es la única hipótesis de este plan que cruza directamente el eje "complejidad de arquitectura" | Transferencia entre Arquitecturas A→B→C (no un tipo de fallo específico, sino el eje de complejidad completo) |

**Nota importante:** la hipótesis de GDN requiere que Fase 3 entregue el grafo como artefacto real (no solo como configuración de despliegue) y que Fase 5 implemente Granularidad C/Estructura 2 — si esas dependencias no están listas, la hipótesis de GDN no es evaluable y debe marcarse explícitamente como bloqueada, no omitirse en silencio.

## 2. Protocolo de entrenamiento

- **Paradigma no supervisado / semi-supervisado**, consistente con los 4 papers: entrenar únicamente sobre ventanas etiquetadas como `NORMAL` puro (sin campaña de fallos activa durante la ventana, según el ground truth de Fase 2/4), evaluar sobre ventanas que sí contienen fallo inyectado.
- **Split de datos:** por tiempo, no aleatorio (evitar fuga de información entre ventanas contiguas) — entrenamiento sobre el primer tramo temporal de captura `NORMAL`, validación sobre un segundo tramo `NORMAL` no visto, prueba sobre las ventanas con campañas de fallo.
- **Por arquitectura piloto (Fase 3):** un modelo entrenado por combinación (modelo × arquitectura), salvo el experimento específico de transferencia de TranAD (§1), que reentrena deliberadamente entre arquitecturas para medir few-shot.
- **Reproducibilidad:** múltiples semillas de inicialización por combinación (mínimo 3, a definir con el ejecutor según presupuesto de cómputo — ver pregunta abierta #3 de `README.md`), reportando intervalo/desviación, no un único número puntual.
- **Selección de hiperparámetros:** grid o búsqueda acotada documentada explícitamente por modelo (tamaño de ventana de entrada es compartido con Fase 5 y es en sí mismo un eje experimental, no solo un hiperparámetro a optimizar y descartar).

## 3. Los 3 ejes de comparación (formalización de `PlanTrabajo.txt` punto 3)

### 3.1 Complejidad de arquitectura
Variable independiente: la arquitectura piloto (**A/B/C/D**, Fase 3 — son cuatro desde el 2026-09-26, D-D), caracterizada por su vector de complejidad (`topology-metrics.json`, Fase 3 §3.1). Métrica dependiente: desempeño de detección (§4) por modelo, graficado contra cada componente del vector de complejidad (no solo un índice compuesto — ver advertencia de Fase 3 sobre no reducir prematuramente a un escalar).

### 3.2 Ventana de tiempo de los datos
Variable independiente: tamaño de ventana de entrada (parametrizado en Fase 5, ej. 30s/1min/5min/15min de agregación, y longitud de secuencia en pasos). Métrica dependiente: desempeño de detección y tiempo de detección (§3.3), por modelo, graficado contra tamaño de ventana — permite responder si un modelo necesita contexto más largo que otro para el mismo tipo de fallo (relevante en particular para comparar USAD vs. OmniAnomaly, ver hipótesis §1).

### 3.3 Tiempo de detección de la anomalía
Definido operacionalmente como: `t_deteccion - t_inicio_fallo`, donde `t_inicio_fallo` viene del ground truth de la campaña (Fase 2 §2.4, con el mismo timestamp que alimenta las anotaciones de Grafana en Fase 6 §6.2) y `t_deteccion` es el primer punto donde el score de anomalía del modelo cruza su umbral de decisión. Esta métrica solo es comparable entre modelos si el umbral de decisión de cada uno se calibra con un criterio consistente (§4).

### 3.4 Volumen de datos históricos de entrenamiento (nuevo eje, `TESIS.md` OE 1.2.3)

**Distinción explícita con §3.2:** el eje 3.2 (ventana de tiempo) es cuántos pasos/segundos ve el modelo **por inferencia** (tamaño de entrada de la red). Este eje es distinto: cuánta historia `NORMAL` estuvo disponible **durante el entrenamiento**, antes de evaluar. Son variables independientes — un modelo puede entrenarse con poca historia y ventanas largas, o con mucha historia y ventanas cortas; confundirlas invalidaría la respuesta a OE 1.2.3.

Variable independiente: **horizonte de entrenamiento**, con 3 niveles (corto/medio/largo). **Confirmado por el usuario 2026-08-21: los valores concretos de estos 3 niveles no se fijan en esta etapa de planeación — se definen cuando Fase 1 complete su auditoría** (en particular, el volumen real de tráfico/trazas que el banco produce por unidad de tiempo, ver `02-fase1...§1.1`). Definición operativa provisional, a concretar entonces:
- **Corto**: el mínimo de datos `NORMAL` que la literatura de cada modelo reporta como suficiente (verificado en Fase 5 §checklist contra cada paper).
- **Medio**: un múltiplo intermedio del mínimo corto.
- **Largo**: el máximo de historia `NORMAL` disponible dado el tiempo total de captura del banco.

> **Insumo del gate — medido 2026-08-21 (Fase 2 §2.0, `artefactos-fase2/linea-base-recursos.md §6`).** El volumen real de captura que este gate esperaba ya existe, medido sobre el banco v1 con 3 zonas y 12 servicios bajo tráfico nominal:
> - **~274 000 filas/día.** ~~~169 000 deduplicadas (38.4% de duplicación por `id_transaccion`)~~ — **CORREGIDO 2026-08-25 por T-DUP1: no había duplicación.** `id_transaccion` identifica una **traza**, no una fila: una transacción genera una fila por cada servicio que atraviesa (hasta 4 en la malla actual). Ver `artefactos-fase2/duplicacion-analisis.md`.
> - **~308 MiB/día lógicos en HDFS** (~925 MiB/día en disco con replicación 3); ~186 días de captura antes de llenar el disco al ritmo actual.
>
> **Actualización 2026-08-26 (banco v2, una sola arquitectura desplegada):** ritmo medido de **~166 000 filas/día** sobre 491 317 filas capturadas entre el 2026-08-23 05:21 y el 2026-08-26 04:59. El corpus completo pesa **29,8 MB** (60,6 bytes/fila), lo que proyecta **~3,7 GB para un año continuo de captura** — es decir, **el volumen nunca será la restricción de esta tesis**, ni de disco ni de motor. La restricción es el costo fijo de la capa que lo gestiona (ver `11-capa-datos-evaluacion-motores.md`).
>
> **Ventana de decisión (doc. 11 §8):** el nivel «largo» exige captura continua durante un tramo prolongado. **Cambiar el motor de almacenamiento a mitad de esa captura fracturaría el corpus justo en la variable que OE 1.2.3 mide.** Por tanto T-CD5 debe resolverse *antes* de iniciar la campaña de captura larga, no después.
>
> Dos precisiones obligatorias al definir los 3 niveles: **(a)** contar sobre las **~274 000 filas/día** sin deduplicar — la instrucción anterior ("deduplicar o los niveles quedarán inflados en ~38 %") era **exactamente al revés**: aplicarla habría **subestimado** los horizontes en ~38 %; **(b)** estas cifras son de tráfico nominal — los mecanismos de Fase 2 y las campañas de Fase 4 elevan la tasa, así que el nivel "largo" debe recalcularse contra el ritmo real del régimen de captura que se acabe usando. La definición numérica sigue correspondiendo a Fase 5/7, no está fijada aquí.

Métrica dependiente: desempeño de detección (§4) y tiempo de detección (§3.3), por modelo, graficado contra el horizonte de entrenamiento — permite responder directamente OE 1.2.3 (*"determinar si el volumen de datos históricos disponibles... constituye una variable significativa"*).

**Hipótesis cruzada con §1 (a validar durante ejecución, no asumida):** los modelos con componente estructural explícito (GDN, que recibe el grafo) u autocorrelación explícita (OmniAnomaly, GRU estocástico) podrían necesitar menos volumen histórico que USAD/TranAD para alcanzar el mismo desempeño, porque parte de la información ya viene inyectada como sesgo estructural del modelo en vez de aprendida solo de los datos — esta es una hipótesis adicional de esta versión del plan, no una de las 4 originales de §1, y debe reportarse con el mismo rigor (confirmada/refutada/no evaluable).

## 3.5 Restricción de RAM del host — problema abierto trasladado a esta fase *(nuevo v0.8.1)*

> ⚠️ **Premisa retirada (E-15).** Esta sección razona sobre `INFRA_POR_ZONA` con Spark y DataNode, que **no existen
> desde el 2026-08-26**. Medido el 2026-09-15 con **dos** arquitecturas: nodo al 63 % de RAM y 10 % de CPU, y el
> usuario decidió 4 arquitecturas simultáneas (D-D). La restricción probablemente se disolvió: **recalcular con
> `capacidad.py` antes de usar cualquier cifra o amenaza de validez de esta sección.**

**Anotado por instrucción explícita del usuario (2026-08-23):** *"El problema actual es la escasez de RAM; deja anotado el problema para la fase 7 de diseño de metodología experimental, en ese punto evaluaremos otras opciones."*

### El problema

El host tiene 15 GiB de RAM (≈12 994 Mi medidos en reposo). Descontando el overhead **medido** del clúster k3s vacío (910 Mi) y la reserva de Chaos Mesh (500 Mi), quedan **11 584 Mi**. El banco se descompone así (`artefactos-fase3/dimensionamiento-recursos.md §6`, `tools/banco-metrics/capacidad.py`):

- `PISO_GLOBAL` = 4 080 Mi — una sola vez
- `INFRA_POR_ZONA` = 2 048 Mi — **por cada arquitectura**: su Kafka, su Spark, su DataNode
- malla de aplicaciones = 544 Mi por arquitectura de 4 nodos

Con **una** arquitectura sobran 4 912 Mi, que es cómodo. Con **tres** (hito H6) no alcanza: cada arquitectura cuesta 2 592 Mi, de los cuales solo 544 Mi son el sujeto experimental. **El problema no es el tamaño de las arquitecturas, es que cada una arrastra 3,5 veces su peso en pipeline de ingesta propio.**

Para desbloquear H2a se decidió arrancar con **una sola arquitectura**. Eso resuelve el arranque, pero **no** resuelve el diseño experimental.

### Por qué es un problema de esta fase y no solo de infraestructura

La matriz de comparación de §5 es `modelo × arquitectura × ventana × horizonte × fallo`. El eje **arquitectura** exige comparar topologías de complejidad creciente, y el hito **H6** pide las 3 arquitecturas piloto desplegadas *simultáneamente*. Con el presupuesto actual eso no cabe. Las consecuencias son metodológicas, no operativas:

1. **Despliegue secuencial en vez de simultáneo.** Si las arquitecturas se despliegan una a una, cada una corre en un momento distinto y bajo un estado distinto del host. Deja de poder descartarse que las diferencias observadas entre arquitecturas provengan del *momento* de la corrida y no de la topología — **una amenaza directa a la validez interna del eje principal de la tesis**. Mitigable con aleatorización del orden y corridas repetidas, pero hay que diseñarlo, no improvisarlo.
2. **Techo al tamaño de las arquitecturas comparables.** Con ~10 nodos de margen, la "arquitectura compleja" del extremo superior del eje no puede ser mucho mayor que la simple. Si el rango de complejidad es estrecho, el eje pierde poder de discriminación: se arriesga a concluir "la complejidad no influye" cuando lo que ocurre es que no se varió lo suficiente.
3. **Competencia entre el banco y el entrenamiento.** El entrenamiento de los 4 modelos sobre GPU necesita RAM de host para cargar y ventanear los datasets. Si coincide con el banco en ejecución, ambos se degradan. Probablemente haya que separar temporalmente captura y entrenamiento — lo que a su vez fija el orden del cronograma.

### Opciones a evaluar en esta fase (ninguna decidida)

| opción | qué resuelve | costo / riesgo |
|---|---|---|
| **Ampliar la RAM del host** | Todo, de raíz. Es la única que no impone compromisos metodológicos | Depende de hardware disponible; conviene cuantificar cuánta haría falta con `capacidad.py` antes de pedirla |
| **Reducir el piso de infraestructura** | Libera margen sin tocar el diseño | Requiere T-S1, T-B1, T-K1. Recortar Kafka/HDFS a réplica 1 elimina el fallo de contenedor como fenómeno observable — **choca con Fase 4** |
| **Despliegue secuencial de arquitecturas** | Permite comparar arquitecturas grandes | Introduce la amenaza de validez (1). Exige aleatorizar orden y repetir corridas |
| **Separar captura de entrenamiento en el tiempo** | Evita (3) | Alarga el cronograma; probablemente sea necesario de todos modos |
| **Segundo host / nodo agente k3s** | Suma RAM real y hace el clúster genuinamente multi-nodo, más representativo de un sistema distribuido | Requiere hardware; añade variabilidad de red que hay que caracterizar antes de atribuirle nada a los fallos inyectados |
| **Reducir el número de arquitecturas piloto de 3 a 2** | Encaja en el presupuesto actual | Debilita el eje de complejidad: con 2 puntos no se distingue una tendencia de una diferencia |
| **Compartir el pipeline de ingesta entre arquitecturas** *(añadido 2026-08-23)* | **La de mayor impacto medido: pasa de caber 1 arquitectura más a caber 9.** Cada arquitectura arrastra hoy 1 920 Mi de Kafka + Spark + DataNode propios frente a 544 Mi de malla — 3,5× más infraestructura que sujeto experimental | **Acopla las arquitecturas entre sí:** una que sature el broker degrada las trazas de las demás, y esa degradación es indistinguible de un fallo inyectado. Posición intermedia a evaluar: un `topic` por arquitectura dentro de un broker compartido, que aísla los datos aunque no los recursos |

**Criterio de decisión propuesto:** ninguna opción que introduzca una amenaza de validez debe adoptarse antes de agotar las que no lo hacen (ampliar RAM, recortar piso con medición). El despliegue secuencial es aceptable, pero solo con aleatorización y repetición diseñadas explícitamente y documentadas como desviación.

**Entrada de checklist:** T-708 (más abajo).

## 4. Métricas de evaluación (con advertencia metodológica explícita)

`[Kim-2022-PA]` documenta que el *point-adjustment* (ajuste que cuenta como detectada toda una ventana de anomalía si se detecta un solo punto dentro de ella) infla artificialmente F1 en la literatura de TSAD. Dado que este banco genera fallos de duración variable (desde spikes puntuales hasta degradaciones de horas — ver Fase 4), usar point-adjustment sin declararlo sería exactamente el tipo de "ilusión de progreso" que `[Wu-2021-Benchmark]` advierte.

**Protocolo propuesto:**
- Reportar F1/precision/recall **sin** point-adjustment como métrica principal.
- Reportar además una métrica de afiliación temporal (`[Huet-2022-Affiliation]`) como complemento, no como sustituto — permite dar crédito parcial a detecciones cercanas sin la sobre-estimación del point-adjustment clásico.
- Reportar tiempo de detección (§3.3) como métrica independiente, no derivada de F1.
- Documentar explícitamente, por cada resultado publicado, qué métrica se usó — nunca mezclar point-adjustment con no-ajustado en la misma tabla sin etiquetarlo.

## 5. Diseño de la comparación final

Tabla de resultados con **5 dimensiones**: `modelo × arquitectura (3.1) × tamaño de ventana (3.2) × horizonte de entrenamiento (3.4) × tipo de fallo (Fase 4 §3)`, con las 3 métricas de §4 como valores (tiempo de detección, F1 sin ajuste, métrica de afiliación). Este es exactamente el formato de datos que Fase 6 §6.4 necesita como contrato — coordinar el esquema de exportación (CSV/Parquet con esas columnas) entre ambas fases antes de que cualquiera de las dos se implemente en firme.

Dado el cómputo disponible (§Diagnóstico), la matriz completa de 5 dimensiones es grande — priorizar según §Checklist: primero fijar horizonte de entrenamiento en "medio" y ventana en un valor de referencia para cubrir `modelo × arquitectura × fallo` completo, luego variar horizonte y ventana de a un eje por vez sobre la Arquitectura A únicamente, documentando explícitamente qué combinaciones de la matriz completa no se ejecutaron.

## Checklist

- [ ] Con la GPU confirmada (RTX 3060, 12GB), definir número de semillas y tamaño de grid de hiperparámetros dentro de un presupuesto de tiempo de cómputo explícito (secuencial, una sola GPU — ver Diagnóstico).
- [ ] Decidir la estrategia de TranAD/MAML bajo el límite de VRAM (FOMAML, meta-batch reducido, o gradient accumulation) y documentar la desviación respecto al paper original si aplica.
- [ ] Definir los 3 niveles concretos del horizonte de entrenamiento (§3.4: corto/medio/largo, en días o número de ventanas `NORMAL`) — **gate liberado 2026-08-21**: el volumen real de captura ya está medido (§3.4, nota de insumo). Definirlos sobre el volumen deduplicado y coordinar con Fase 5 qué cortes de dataset generar.
- [ ] Confirmar volumen mínimo de datos `NORMAL` requerido por cada modelo contra su paper original (coordinar con Fase 5 §checklist) — este es el nivel "corto" de §3.4.
- [ ] Implementar el pipeline de entrenamiento por modelo (reusar implementaciones de referencia de los autores si están disponibles públicamente, documentando la fuente exacta del código usado — no reimplementar desde cero salvo necesidad justificada).
- [ ] Validar que GDN recibe el grafo de Fase 3 en el formato que su implementación espera.
- [ ] Ejecutar el experimento de transferencia few-shot de TranAD entre arquitecturas (hipótesis específica de §1).
- [ ] Calibrar el umbral de decisión de cada modelo con un criterio consistente y documentado (ej. percentil del score sobre el set de validación `NORMAL`) antes de calcular tiempo de detección.
- [ ] Ejecutar la matriz priorizada `modelo × arquitectura × ventana × horizonte × fallo` según la secuencia de §5 (documentar explícitamente qué combinaciones de la matriz completa se omitieron y por qué).
- [ ] Exportar resultados en el formato acordado con Fase 6 §6.4.
- [ ] **T-708 — Resolver la restricción de RAM del host (§3.5).** Evaluar las opciones de la tabla, decidir con `capacidad.py` cuánta RAM haría falta para el diseño deseado, y documentar la opción elegida junto con las amenazas de validez que introduzca. **Bloquea el diseño definitivo del eje "arquitectura" y el hito H6.**
- [ ] Redactar el análisis de las 4 hipótesis de §1 y de la hipótesis de §3.4: confirmada / refutada / no evaluable (con razón), no dejar ninguna sin veredicto explícito.

## Entregables

1. Pipeline de entrenamiento/evaluación reproducible por modelo.
2. Tabla de resultados completa (`modelo × arquitectura × ventana × fallo`, 3 métricas) en el formato acordado con Fase 6.
3. Reporte de veredicto de cada una de las 4 hipótesis de §1.
4. Documentación explícita de qué combinaciones de la matriz se omitieron por restricción de cómputo, si aplica.

## Herramientas

- Frameworks de referencia de cada modelo (buscar implementaciones oficiales/de referencia de los autores para USAD, OmniAnomaly, GDN, TranAD antes de reimplementar).
- PyTorch/TensorFlow según lo que use cada implementación de referencia (es esperable heterogeneidad entre los 4 — no forzar un único framework si eso implica reimplementar innecesariamente).
- `scikit-learn` para métricas base; implementación propia o librería de terceros para afiliación temporal (`[Huet-2022-Affiliation]` — verificar si el código de referencia del paper está disponible públicamente).

## Riesgos y bloqueos potenciales

| Riesgo | Impacto | Mitigación |
|---|---|---|
| Con una sola GPU RTX 3060, la matriz completa de 5 dimensiones (4 modelos × 3 arquitecturas × N ventanas × M horizontes × K fallos × S semillas) es intratable en tiempo razonable | Resultados parciales o no estadísticamente robustos | Seguir la secuencia priorizada de §5: cobertura completa de modelo×arquitectura×fallo primero con parámetros fijos, luego variar ventana/horizonte de a un eje sobre la Arquitectura A |
| TranAD/MAML excede la VRAM disponible con la configuración del paper original | Bloquea el entrenamiento de uno de los 4 modelos | Aplicar la estrategia decidida en checklist (FOMAML/meta-batch reducido/gradient accumulation) antes de declarar el modelo no entrenable |
| La hipótesis de GDN depende de artefactos de Fase 3/5 que pueden no estar completos a tiempo | Una de las 4 hipótesis queda bloqueada | Declarar el bloqueo explícitamente en el reporte final en vez de forzar una evaluación con datos incompletos |
| Ground truth sintético demasiado "fácil" (el modelo aprende artefactos del generador, no el fenómeno real) — advertencia directa de `[Wu-2021-Benchmark]` | Resultados no generalizables, conclusiones infladas | Usar la prueba dirigida de Fase 4 (confirmar que el síntoma esperado aparece) como control de calidad, pero además verificar que ningún campo no relacionado con el fallo (ej. un ID incremental) permite predecir la anomalía trivialmente |
| Point-adjustment se usa por accidente porque es el default de muchas librerías de evaluación de TSAD | Resultados no comparables con el estándar riguroso que este plan se propone seguir | Auditar explícitamente la métrica de cualquier librería de terceros usada, no asumir el default |

## Dependencias

- Depende de Fase 3 (arquitecturas + grafo), Fase 4 (ground truth de fallos calibrado), Fase 5 (datasets de series temporales, incluyendo los cortes por horizonte de §3.4), y coordina el contrato de datos con Fase 6 §6.4.
- Es la fase final de la cadena — no tiene fases posteriores que dependan de ella dentro de este plan, pero sus resultados son el entregable científico central del trabajo (ver nota en Objetivo).

## Definition of Done

- Las 4 hipótesis de §1 y la hipótesis de §3.4 tienen veredicto explícito (confirmada/refutada/no evaluable con razón).
- La tabla de resultados cubre al menos la Arquitectura A completa (los 4 ejes) para los 4 modelos, con el resto de la matriz documentado como pendiente/omitido si no se completó.
- La métrica de evaluación usada está declarada sin ambigüedad en cada resultado reportado.
- La estrategia de entrenamiento de TranAD/MAML bajo el límite de VRAM está documentada explícitamente si se desvió del paper original.

---
*Última edición: 2026-08-21 · Versión del plan: 0.8.0*
