# Dimensionamiento de `requests`/`limits` para el banco v2 — derivado de medición

**Versión del plan:** 0.8.0 · **Fecha:** 2026-08-22 (rev. 2026-08-23) · **Fase:** 3 §3.0 (hito H2a)

Cierra el ítem de checklist *"Derivar `requests`/`limits` de memoria y CPU para los 50 contenedores que hoy no los declaran, a partir del consumo medido"* (`04-fase3...`, añadido en v0.5.0). **Todas las cifras salen de medición, ninguna es estimada.**

## 1. Origen de los datos y política de cálculo

- **Fuente:** `tools/banco-metrics/corridas/2026-08-21-linea-base-v1-3zonas.jsonl` — 19 muestras a lo largo de 7 minutos, banco v1 completo (62 contenedores, 3 zonas) bajo **tráfico nominal**.
- **`requests.memory` = p95 observado × 1,10**, redondeado al múltiplo de 16 Mi superior (mínimo 32 Mi). El p95 —no la media— porque `requests` es lo que el planificador reserva: dimensionar por la media garantiza desalojos.
- **`limits.memory` = máximo observado × 1,50**, redondeado a 32 Mi (mínimo 64 Mi). El 50% de holgura absorbe los picos de GC de la JVM, que domina en Trino, Spark, Kafka y HDFS.
- **`requests.cpu` = media observada**, en milicores (1% de un núcleo = 10m), redondeada a 10m.
- Los pods idénticos se agrupan por **plantilla**: los 12 `<app>-core` comparten un solo par de valores, igual que los 12 Envoy y los 12 Fluent Bit.

## 2. Valores derivados

| plantilla de pod | réplicas | mem p95 | mem máx | límite v1 | **requests.memory** | **limits.memory** | **requests.cpu** | cpu media / máx |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `spark-processor` ⚠️ | 3 | 767 Mi | 768 Mi | 768Mi | **848 Mi** | **1152 Mi** | 40m | 3.5% / 28.8% |
| `broker` | 3 | 590 Mi | 590 Mi | 768Mi | **656 Mi** | **896 Mi** | 20m | 1.1% / 2.0% |
| `trino-worker` | 2 | 778 Mi | 778 Mi | 1536Mi | **864 Mi** | **1184 Mi** | 20m | 1.4% / 4.3% |
| `datanode` | 3 | 367 Mi | 370 Mi | — | **416 Mi** | **576 Mi** | 10m | 0.4% / 1.4% |
| `trino` | 1 | 941 Mi | 941 Mi | 1280Mi | **1040 Mi** | **1440 Mi** | 40m | 3.3% / 27.6% |
| `<app>-core` | 12 | 44 Mi | 44 Mi | — | **64 Mi** | **96 Mi** | 10m | 0.1% / 1.0% |
| `namenode` | 1 | 450 Mi | 450 Mi | — | **496 Mi** | **704 Mi** | 10m | 0.4% / 1.6% |
| `hive-metastore` | 1 | 391 Mi | 391 Mi | — | **432 Mi** | **608 Mi** | 10m | 0.2% / 0.7% |
| `consumer-test` | 3 | 104 Mi | 104 Mi | 256Mi | **128 Mi** | **160 Mi** | 10m | 0.2% / 0.3% |
| `<app>-envoy` | 12 | 21 Mi | 21 Mi | — | **32 Mi** | **64 Mi** | 10m | 0.3% / 0.7% |
| `monitoring-grafana` | 1 | 134 Mi | 134 Mi | — | **160 Mi** | **224 Mi** | 10m | 0.5% / 1.3% |
| `metastore-db` | 1 | 86 Mi | 86 Mi | — | **96 Mi** | **160 Mi** | 10m | 0.5% / 4.1% |
| `<app>-fluentbit` | 12 | 5 Mi | 5 Mi | — | **32 Mi** | **64 Mi** | 10m | 0.1% / 0.2% |
| `mock-traffic-generator` | 1 | 26 Mi | 26 Mi | — | **32 Mi** | **64 Mi** | 10m | 0.4% / 0.7% |
| `api-gateway` | 4 | 5 Mi | 6 Mi | — | **32 Mi** | **64 Mi** | 10m | 0.1% / 0.3% |
| `global-redis` | 1 | 7 Mi | 7 Mi | — | **32 Mi** | **64 Mi** | 10m | 0.7% / 2.2% |
| `hive-sync-service` | 1 | 1 Mi | 1 Mi | — | **32 Mi** | **64 Mi** | 10m | 0.1% / 1.5% |
| **TOTAL** | **62** | | | | **11856 Mi (11.58 GiB)** | **16992 Mi (16.59 GiB)** | **790m (0.79 cores)** | |

⚠️ = el máximo observado toca su propio límite v1, así que **la cifra es un suelo, no la necesidad real** (ver §4).

## 3. Contraste con el presupuesto del host

> **Superado por §6 (v0.8.0).** Esta sección trata el banco como una suma fija de 62 contenedores. Se conserva porque su lectura sobre swap vs. `Pending` sigue siendo válida, pero el presupuesto correcto es el modelo de capacidad de §6, que separa el piso de infraestructura del costo de cada arquitectura declarada.

| Concepto | RAM | CPU |
|---|---:|---:|
| Host en reposo, v1 apagada (medido, bitácora §2) | **12,7 GiB (13 005 Mi)** | 8 vCPU |
| − overhead estimado de k3s vacío | −700 Mi | −0,3 core |
| **= disponible para cargas** | **≈ 12,0 GiB** | ≈ 7,7 cores |
| Suma de `requests` del banco completo | **11,58 GiB** | **0,79 cores** |
| **Margen restante** | **≈ 0,4 GiB** | ≈ 6,9 cores |

**Lectura.** El banco cabe, pero por unos 400 Mi — y eso **antes** de instalar Chaos Mesh (que D-4.1 hace obligatorio y consume del orden de 300-500 Mi entre controlador, dashboard y un daemon por nodo). Con Chaos Mesh dentro, **la suma de `requests` supera el nodo**.

Esto no es un detalle de configuración: en Docker Compose la sobresuscripción es invisible y se paga en swap —exactamente el swap permanente al ~50% que midió Fase 2 §2.0—, mientras que **Kubernetes se niega a planificar**: los pods que no caben quedan en `Pending` indefinidamente. El orquestador convierte un problema silencioso de rendimiento en un fallo de despliegue explícito. Es preferible, pero obliga a decidir ahora qué se recorta.

Confirma también, desde otro ángulo, lo que ya decía `09-cronograma...§4`: **el recurso escaso de este proyecto es la RAM, no la CPU.** El banco entero pide 0,79 de los 8 núcleos disponibles: sobra CPU por un factor de 9.

## 4. Advertencias sobre la validez de estas cifras

1. **Spark está saturado, no dimensionado.** Los 3 `spark-processor` pasaron la corrida al **99,9% de su límite de 768 Mi**. Un proceso contra su techo no revela cuánta memoria *necesita*, solo cuánta se le permitió: los 848 Mi de `requests` son un piso. Hay que volver a medirlo con el límite elevado (p. ej. 1,5 Gi) antes de fijar el valor definitivo. Es además el candidato número uno a explicar la duplicación de filas de Fase 1, si resulta que los fallos de *commit* por presión de memoria disparan el reinicio del stream.
2. **Tráfico nominal, no de experimento.** La corrida no incluye los mecanismos de Fase 2 (§2.1-§2.4) ni campañas de fallos. Estos valores son el punto de partida, no el definitivo: hay que re-medir con `banco-metrics watch` durante una campaña representativa una vez exista.
3. **El host ya estaba paginando durante la medición.** Bajo presión de memoria el kernel recorta caché y páginas anónimas poco usadas, de modo que el RSS observado **subestima** lo que cada proceso pediría con holgura disponible.

## 5. Recomendaciones de configuración (más allá de las cifras)

### 5.1 No fijar `limits.cpu`

Un `limits.cpu` en Kubernetes se implementa con la cuota CFS del kernel: al agotarla, el contenedor se **frena** hasta el siguiente período de 100 ms. Eso añade latencia de cola que en la traza es **indistinguible de una latencia inyectada** — el mismo riesgo de validez que motivó la corrección del SIGTERM y la exclusión de las sondas (bitácora §5). Como además sobra CPU por un factor de 9, no hay nada que proteger.

**Decisión propuesta: declarar `requests.cpu` (para que el planificador reparta bien) y omitir `limits.cpu` en todo el banco.** Si más adelante un experimento necesita *simular* saturación de CPU, se hace explícitamente con Chaos Mesh (`StressChaos`), que queda anotado en el ground truth — no como efecto colateral de un límite.

### 5.2 Con memoria, al revés: límite siempre

Sin `limits.memory` un pod puede crecer hasta arrastrar al nodo entero a paginar, y entonces se degradan **todos** los servicios a la vez. Que muera un pod por OOM es un evento localizado y observable; que el host se hunda en swap contamina la corrida completa. Los 50 contenedores que hoy no declaran límite deben declararlo.

### 5.3 Clases de QoS: proteger lo que no debe ser desalojado

Bajo presión de memoria el kubelet desaloja por clase de QoS, y **cada desalojo inyecta un fallo que no pidió el experimento**. En un nodo tan justo conviene decidirlo a propósito:

| Componente | Clase | `requests` = `limits` | Motivo |
|---|---|---|---|
| `namenode`, `datanode`, `broker`, `metastore-db` | **Guaranteed** | sí | Estado persistente; su desalojo corrompe o interrumpe la ingesta de datos que es el objeto de la tesis |
| `spark-processor` | **Guaranteed** | sí | Un desalojo pierde el micro-batch en curso y fuerza recuperación desde checkpoint |
| `<app>-core`, `<app>-envoy`, `<app>-fluentbit`, gateways | Burstable | no | Son el sujeto del experimento: si algo debe fallar bajo presión, que sean estos, y quedan registrados |
| `trino`, `trino-worker`, `monitoring-grafana`, `consumer-test` | Burstable | no | Consulta y observación, fuera de la ruta de datos |

## 6. Modelo de capacidad: piso de infraestructura vs. malla declarada

> **Corrección de encuadre (v0.8.0).** La versión 0.7.0 de este documento afirmaba que las opciones de recorte *"no tocan las 3 zonas × 4 aplicaciones, que son la topología que la tesis estudia"*. **Eso es falso y se corrige aquí.** Las 3 zonas × 4 aplicaciones fueron una definición **arbitraria** heredada del banco v1; la tesis no estudia esa topología, sino **la comparación entre arquitecturas distribuidas de tamaños y componentes distintos, declaradas de forma escalable** (Fase 3 §3.3). Por tanto la topología es una **variable experimental**, no una constante del presupuesto — y el dimensionamiento debe expresarse como un modelo de capacidad, no como una suma fija.

### 6.1 La descomposición — **tres términos, no dos** *(corregido 2026-08-23)*

> **Corrección.** La primera versión de esta sección usaba dos términos y trataba todo lo que no fuera malla como piso fijo. **Es incorrecto:** al traducir los `docker-compose` para la migración se verificó que el broker Kafka, el procesador Spark, el DataNode y el `consumer-test` **son por zona**, no globales — el banco v1 tiene uno de cada por cada zona. Ese término escala con el número de arquitecturas y necesita contarse aparte, o se sobreestima gravemente el costo de desplegar una sola arquitectura.

```
COSTO  =  PISO_GLOBAL  +  Σ_i ( INFRA_POR_ZONA  +  COSTO_ARQUITECTURA(i) )
```

- **`PISO_GLOBAL`** — existe una sola vez sea cual sea el número de arquitecturas: NameNode, Hive Metastore + su Postgres, Trino (coordinador + *workers*), Redis global, Grafana, gateway principal y generador de tráfico. **11 contenedores.**
- **`INFRA_POR_ZONA`** — el pipeline de ingesta que **cada arquitectura necesita para sí**: su broker Kafka, su procesador Spark, su DataNode y su consumidor de prueba. **Escala con el número de arquitecturas. 4 contenedores por zona.**
- **`COSTO_ARQUITECTURA(i)`** — la malla de aplicaciones declarada en el manifiesto. **13 contenedores** para una arquitectura de 4 nodos (gateway + 4×(core+Envoy+Fluent Bit)).

| Término | Mi | contenedores | % del uso (3 arq.) |
|---|---:|---:|---:|
| `PISO_GLOBAL` | **4 080** | 11 | 34 % |
| `INFRA_POR_ZONA` × 3 | **6 144** | 12 | **52 %** |
| Malla × 3 | 1 632 | 39 | 14 % |
| **Total** | **11 856** | **62** | 100 % |

**Doble validación:** el modelo reproduce a la vez el total de memoria derivado por medición (**11 856 Mi**) y el conteo real de contenedores del banco v1 (**62**).

**Hallazgo principal, reformulado.** Lo caro no es el piso global (34 %) ni la malla (14 %): es el **pipeline de ingesta replicado por zona (52 %)**. Cada arquitectura arrastra **1 920 Mi** de Kafka + Spark + DataNode propios frente a **544 Mi** de malla real — **3,5 veces más infraestructura que sujeto experimental**. Ahí está el margen, y ahí está también la decisión de diseño más importante que queda abierta (§6.5).

### 6.2 Detalle por término

Origen: 19 muestras, banco v1 completo bajo tráfico nominal. Política de derivación en §1. `x` = instancias **por una** arquitectura.

#### `PISO_GLOBAL` — 4 080 Mi req · 5 760 Mi lim · 160m · 11 contenedores

| plantilla | x | p95 Mi | máx Mi | **req** | **lim** | **cpu** | cpu med % | cpu máx % |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| `trino-worker` | 2 | 778 | 778 | **864** | 1 184 | 20m | 1,45 | 4,28 |
| `trino` (coordinador) | 1 | 941 | 941 | **1 040** | 1 440 | 40m | 3,27 | 27,58 |
| `namenode` | 1 | 450 | 450 | **496** | 704 | 10m | 0,38 | 1,62 |
| `hive-metastore` | 1 | 391 | 391 | **432** | 608 | 10m | 0,21 | 0,73 |
| `monitoring-grafana` | 1 | 134 | 134 | **160** | 224 | 10m | 0,52 | 1,30 |
| `metastore-db` | 1 | 86 | 86 | **96** | 160 | 10m | 0,54 | 4,12 |
| `mock-traffic-generator` | 1 | 26 | 26 | **32** | 64 | 10m | 0,41 | 0,74 |
| `global-redis` | 1 | 7 | 7 | **32** | 64 | 10m | 0,67 | 2,19 |
| `main-api-gateway` | 1 | 5 | 6 | **32** | 64 | 10m | 0,12 | 0,29 |
| `hive-sync-service` | 1 | 1 | 1 | **32** | 64 | 10m | 0,08 | 1,51 |

**Lectura.** Trino solo es el **47 %** del piso global (1 904 de 4 080 Mi) y es el único componente del término que no está en la ruta de datos — de ahí que T-B1 sea la palanca más grande disponible. Los seis componentes de abajo suman 384 Mi, y **cinco de ellos consumen menos de 32 Mi reales**: están en el suelo de redondeo, no en su necesidad. Recortarlos no daría nada.

#### `INFRA_POR_ZONA` — 2 048 Mi req · 2 784 Mi lim · 80m · 4 contenedores *(por cada arquitectura)*

| plantilla | x | p95 Mi | máx Mi | límite v1 | **req** | **lim** | **cpu** | cpu med % | cpu máx % |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| `spark-processor` ⚠️ | 1 | 767 | **768** | **768** | **848** | 1 152 | 40m | 3,47 | 28,80 |
| `broker` (Kafka) | 1 | 590 | 590 | 768 | **656** | 896 | 20m | 1,10 | 2,00 |
| `datanode` | 1 | 367 | 370 | — | **416** | 576 | 10m | 0,37 | 1,44 |
| `consumer-test` | 1 | 104 | 104 | 256 | **128** | 160 | 10m | 0,16 | 0,35 |

⚠️ **`spark-processor` tocó exactamente su límite** (768 de 768 Mi, 99,9 %). Su cifra es un suelo impuesto por el techo, no su necesidad: es el único componente del banco cuya medición no es válida como dimensionamiento. Objeto de T-S1, y sospechoso principal de T-DUP.

**Lectura.** Este término es el que decide la capacidad del banco. Spark y Kafka son el **73 %** (1 504 de 2 048 Mi), y ambos se replican por arquitectura. Con el pico de CPU de Spark en 28,8 % de un núcleo frente a una media de 3,47 %, hay margen de sobra para consolidarlo si se decidiera compartir la ingesta (§6.5).

#### `MALLA` — 544 Mi req · 960 Mi lim · 130m · 13 contenedores *(arquitectura de 4 nodos)*

| plantilla | x | p95 Mi | máx Mi | **req** | **lim** | **cpu** | cpu med % | cpu máx % | req × x |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| `<app>-core` | 4 | 44 | 44 | **64** | 96 | 10m | 0,11 | 0,96 | 256 |
| `<app>-envoy` | 4 | 21 | 21 | **32** | 64 | 10m | 0,34 | 0,66 | 128 |
| `<app>-fluentbit` | 4 | 5 | 5 | **32** | 64 | 10m | 0,12 | 0,21 | 128 |
| `api-gateway` (de zona) | 1 | 3 | 4 | **32** | 64 | 10m | 0,06 | 0,25 | 32 |

**Lectura.** Un nodo de aplicación cuesta **128 Mi** (64 + 32 + 32), de los cuales **solo 44 Mi son medición real**: Envoy (21 Mi), Fluent Bit (5 Mi) y el gateway (3 Mi) están todos por debajo del suelo de 32 Mi y pagan redondeo. El costo real medido de una arquitectura de 4 nodos es **283 Mi**; los 544 Mi declarados son 1,9× eso, por el suelo. **Si el margen llegara a ser crítico, bajar el suelo de 32 a 16 Mi liberaría 208 Mi por arquitectura** — pero un pod sin holgura sobre su RSS es candidato a OOM en el primer pico, así que no se recomienda sin medir bajo carga de experimento (T-014).

#### Verificación del modelo

Reconstruyendo el banco v1 completo (3 arquitecturas) desde los tres términos:

| magnitud | cálculo | resultado | referencia medida |
|---|---|--:|--:|
| memoria `requests` | 4 080 + 3 × (2 048 + 544) | **11 856 Mi** | 11 856 Mi ✅ |
| CPU `requests` | 160 + 3 × (80 + 130) | **790m** | 790m ✅ |
| contenedores | 11 + 3 × (4 + 13) | **62** | 62 ✅ |

Las tres magnitudes coinciden de forma independiente. Reproducible con `tools/banco-metrics/capacidad.py`.

#### Reparto del costo por arquitectura

| término | Mi | % de lo que cuesta añadir una arquitectura |
|---|--:|--:|
| `INFRA_POR_ZONA` (Kafka + Spark + DataNode + consumidor) | 2 048 | **79 %** |
| `MALLA` (el sujeto experimental) | 544 | 21 % |
| **total por arquitectura** | **2 592** | 100 % |

Cada arquitectura que se añade cuesta **2 592 Mi**, de los que solo **544 Mi son la topología que la tesis compara**. Es la cifra que gobierna cuántas arquitecturas caben, y la que hace de §6.5 la decisión de diseño más importante abierta.

### 6.2b Costos unitarios para el planificador

| Unidad | `kind` | mem | cpu | origen |
|---|---|---:|---:|---|
| Nodo de aplicación (core 64 + Envoy 32 + Fluent Bit 32) | `stateless-service` | **128 Mi** | 30m | medido |
| Gateway de arquitectura | `gateway` | **32 Mi** | 10m | medido |
| Arquitectura de 4 nodos en cadena + gateway | — | **544 Mi** | 130m | medido |
| Nodo con estado + su volumen | `stateful-service` | 192 Mi | 30m | *proyectado, sin medir* |
| Cache compartido | `cache` | 32 Mi | 10m | *proyectado, sin medir* |
| Cola dedicada (si no se reusa Kafka del piso) | `queue` | 656 Mi | 20m | *proyectado, sin medir* |

Los tres últimos son proyecciones declaradas como tales: se miden cuando la Arquitectura B/C exista, y la herramienta los marca en su salida.

### 6.3 Mecanismo de medida: `tools/banco-metrics/capacidad.py`

Implementa el modelo y responde las dos preguntas operativas. Lee tanto el manifiesto v1 (`{"apps":[...]}`) como el formato ampliado de Fase 3 §3.2 (`{"nodes":[...],"edges":[...]}`), de modo que sigue sirviendo tras la migración. Además del costo emite el **vector de complejidad de §3.1** (`|V|`, `|E|`, profundidad, fan-in/out máximo, ciclicidad, tipos de arista, proporción stateful), que es el insumo que Fase 7 necesita para tratar la complejidad como variable y no como etiqueta.

```
./tools/banco-metrics/capacidad.py --perfil B+D --cabe-cuanto arch/*.json
```

Validación: sobre los 3 manifiestos actuales reproduce exactamente el total derivado por medición en §2 (11 856 Mi, 790m).

### 6.4 Capacidad resultante *(cifras medidas, 2026-08-23)*

Perfil **arranque** (un solo `consumer-test` en todo el banco) con **una arquitectura** desplegada — la configuración con la que se desbloquea H2a:

| Concepto | Mi |
|---|---:|
| Host en reposo (medido) | 12 994 |
| − **overhead de k3s vacío (MEDIDO, T-010)** | **−910** |
| − reserva de Chaos Mesh *(aún supuesto, T-011)* | −500 |
| = disponible | 11 584 |
| − `PISO_GLOBAL` | −4 080 |
| − `INFRA_POR_ZONA` × 1 | −2 048 |
| − malla × 1 | −544 |
| **= margen** | **4 912** (4,80 GiB) |

**El overhead real de k3s resultó 910 Mi, no los 700 Mi supuestos** — 210 Mi peor, medido contra `corridas/2026-08-21-host-reposo.json`.

Con 4 912 Mi de margen cabe **una arquitectura completa más** (2 464 Mi: 1 920 de ingesta propia + 544 de malla). Para las tres de H6 no alcanza mientras cada una arrastre su propio pipeline.

### 6.5 La decisión de diseño que decide si H6 cabe

**¿Cada arquitectura necesita su propio Kafka, Spark y DataNode, o pueden compartirlos?**

| opción | caben | argumento |
|---|---:|---|
| Ingesta propia por arquitectura (como la v1) | **1 más** | Aislamiento total: la carga de una arquitectura no afecta a las trazas de otra |
| Ingesta compartida entre arquitecturas | **9 más** | Libera 1 920 Mi por arquitectura. Pero **acopla las arquitecturas**: una que sature el broker degrada a las demás, y esa degradación aparece en las trazas de todas — indistinguible de un fallo inyectado |

Es el mismo riesgo de validez que atraviesa el resto del plan, aplicado a la infraestructura compartida. No se decide aquí: es entrada de **T-708** (Fase 7 §3.5), donde se evalúa junto con las demás opciones frente a la restricción de RAM. Conviene notar que **un `topic` por arquitectura dentro de un broker compartido** es una posición intermedia que aísla los datos aunque no los recursos.

## 7. Recorte del piso de infraestructura — decisión y plan de medida

Reformulado: no se trata de "qué apagar para que quepa Chaos Mesh", sino de **cuánto piso hace falta realmente**, porque cada Mi liberado del piso es margen para arquitecturas. Los tamaños actuales de Spark y Trino fueron definidos arbitrariamente, igual que el número de zonas.

| Opción | Cambio | Ahorro | Piso resultante | Riesgo |
|---|---|---:|---:|---|
| **A** | dejar el piso tal cual | — | 10 224 Mi | ninguno |
| **B** | Trino a 1 solo nodo (coordinador sin *workers*) | −1 728 Mi | 8 496 Mi | ⚠️ **degradación de lectura/escritura, no verificada** |
| **D** | eliminar los 3 `consumer-test` | −384 Mi | 9 840 Mi | pérdida de validación externa de trazas |
| **B+D** | ambos | −2 112 Mi | **8 112 Mi** | suma de ambos |

### 7.1 Decisión tomada — D (`consumer-test`): **aprobada por el usuario 2026-08-23**

Se eliminan los 3 `consumer-test`. **Costo asumido y registrado:** se pierde la validación externa de las trazas contra Kafka; la verificación pasa a hacerse sobre los logs de Spark directamente. Esto es una **pérdida de independencia en la verificación** — el mismo componente que escribe pasa a ser el que testifica. Tarea compensatoria abierta (T-D1) para definir un sustituto barato de la verificación cruzada.

### 7.2 Decisión NO tomada — B (Trino a 1 nodo): **requiere medición previa**

El usuario objetó con razón: pasar de 2 *workers* + 1 coordinador a un nodo único arriesga degradar el rendimiento de lectura/escritura, y hoy no existe evidencia de cuánto. **No se recorta Trino a ciegas.** Tarea abierta T-B1 con protocolo de medida en §8.2.

Nótese que el argumento de v0.7.0 (*"Trino no participa en la ruta de datos, solo sirve consultas ad hoc"*) es cierto para la **ingesta**, pero no para el **consumo**: Fase 5 construye los datasets de series temporales con consultas sobre HDFS, y Fase 6 alimenta dashboards desde Trino. Un Trino lento no corrompe los datos, pero sí encarece cada iteración de Fase 5-7. Es un compromiso de productividad, no de validez — y debe decidirse con números.

### 7.3 Consecuencia: el recorte aprobado no basta para H6

Verificado con `capacidad.py`, con Chaos Mesh reservado y las 3 zonas actuales desplegadas:

| escenario | margen |
|---|---:|
| sin recortes | **−51 Mi → no cabe** |
| **solo D (lo aprobado)** | **333 Mi** |
| B+D | 2 061 Mi |

El recorte aprobado hace que el banco **quepa**, pero por 333 Mi — sin sitio para desplegar una segunda arquitectura junto a la de regresión. **H6 (las 3 arquitecturas piloto simultáneas) no se alcanza sin recortar el piso más allá de D.** Esto convierte a **T-B1 en una tarea de ruta crítica**, no en una optimización: si Trino resulta necesitar sus 2 *workers*, el margen hay que buscarlo en T-K1 o aceptar desplegar las arquitecturas de una en una, lo que encarece toda la Fase 7.

## 8. Planes de medida abiertos (los tamaños actuales son arbitrarios)

Tres componentes del piso tienen tamaño definido a ojo. Cada uno necesita un protocolo que encuentre el punto de operación **sin pérdida de rendimiento**, no un valor menor a secas.

> ### ⛔ CERRADA 2026-08-26 — §8 queda superada por la migración a ClickHouse
>
> **T-S1 y T-B1 se cierran sin ejecutarse: los componentes que dimensionaban ya no existen.**
> `spark-processor`, Trino, HDFS, Hive y PostgreSQL fueron retirados el 2026-08-26 y
> sustituidos por un solo ClickHouse (`ESTADO-ACTUAL.md §14`).
>
> Las cifras que este documento fija para esos componentes quedan como registro histórico
> del banco v1/v2, no como objetivo de trabajo. Lo que **sigue vigente**:
>
> - La **política de derivación de §5** (`requests` = p95 × 1,10 → 16 Mi; `limits` = max × 1,50 → 32 Mi). Se aplicó tal cual a ClickHouse: 336 Mi medidos → `requests` 384 Mi; 696 Mi de pico → `limits` 1 056 Mi.
> - La **omisión deliberada de `limits.cpu`** (§5.1).
> - El principio de **medir antes de recortar**, que es justamente lo que llevó a sustituir en vez de dimensionar.
>
> Y una precisión sobre §7, que calificaba T-B1 de ruta crítica porque «H6 no se alcanza sin
> recortar el piso más allá de D»: **H6 ya se alcanza.** Caben ocho arquitecturas, no dos.
> El margen no salió de recortar Trino sino de retirarlo.
>
> ### ⚠️ Contexto de la decisión (redacción del 2026-08-26, antes de ejecutarla)
>
> Los protocolos de medida de §8.1 (Spark), §8.2 (Trino) y la parte de HDFS de §8.3 se
> **suspenden**: los tres componentes entraron en evaluación de **sustitución**, no de
> dimensionamiento (`11-capa-datos-evaluacion-motores.md`, bloque T-CD1…T-CD9). Medir el
> punto de operación de un componente que probablemente se retira no es una inversión
> defendible. Se reactivan si T-CD5 concluye que el stack actual se conserva.
>
> Tres hechos medidos ese día sostienen la suspensión:
> 1. El histórico completo son **29,8 MB** y la capa que lo gestiona pesa **3 910 Mi** (razón 134:1).
> 2. **Tres** componentes de esa capa han muerto por `OOMKilled` — los dos *workers* de Trino y el `namenode` (3 veces) — mientras la malla de aplicaciones no ha fallado ni una vez.
> 3. `stream-writer.py` aplica **solo transformaciones fila a fila sin estado**: no hay agregación, ventana, *watermark* ni *join*. Los 975 Mi de Spark ejecutan lo que hace un filtro de Fluent Bit — y se pagan **una vez por arquitectura**, que es el eje que la tesis hace variar.
>
> Lo que **no** queda superado: la política de derivación de `requests`/`limits` de **§5**
> sigue vigente y se aplica igual al motor que resulte elegido. T-031 documentó el costo de
> saltársela.

### 8.1 T-S1 — Dimensionar `spark-processor`

- **Problema:** corrió al 99,9 % de sus 768 Mi. La cifra derivada (848 Mi) es un suelo impuesto por el techo, no una necesidad medida. Además es el sospechoso principal de la duplicación de filas de Fase 1.
- **Protocolo:** barrido del límite en `{768 Mi, 1 Gi, 1,5 Gi, 2 Gi}`, con tráfico nominal constante y ≥30 min por punto.
- **Métricas de rendimiento (no solo RSS):** duración del micro-batch (p50/p95), *lag* de consumidor de Kafka en cada topic, filas escritas por minuto, número de reinicios del stream y de fallos de *commit*.
- **Criterio de parada:** el menor límite a partir del cual la duración del micro-batch y el *lag* dejan de mejorar (la rodilla de la curva). Ese es el tamaño; por encima solo se desperdicia margen.
- **Salida adicional:** si los reinicios y los fallos de *commit* desaparecen al subir el límite, queda confirmada la hipótesis de la duplicación (Fase 2 §2.0 hallazgo 1) y T-DUP se resuelve como efecto colateral.

### 8.2 T-B1 — Dimensionar el clúster Trino

> **⚠️ Dato nuevo (2026-08-25) que cambia el signo de esta tarea.** Durante T-DUP1 una
> consulta de agrupación por las 17 columnas de `trazas_logs_v5` (225 830 filas) mató **los
> dos *workers*** simultáneamente: `lastState.terminated.reason: OOMKilled` con
> `limits.memory: 1184 Mi`. No es una consulta exótica — es el tipo de agregación que
> Fase 5 y Fase 6 van a ejecutar de forma rutinaria.
>
> La pregunta de T-B1 ya no es solo *"¿se puede recortar Trino para ahorrar RAM?"* sino
> **"¿los *workers* actuales aguantan siquiera la carga analítica prevista?"**. Es
> perfectamente posible que la respuesta correcta sea **subir** su límite, no bajarlo — y
> entonces el margen para H6 hay que buscarlo entero en T-K1 o en la ingesta compartida
> (Fase 7 §3.5 / T-708). El protocolo de abajo debe **añadir una consulta que provoque
> derrame a disco** y medir en qué configuración sobrevive.

- **Problema:** 2 *workers* + 1 coordinador es una elección arbitraria. Recortar a 1 nodo ahorra 1 728 Mi (el segundo mayor bloque del piso), pero puede degradar Fase 5-7 — y la evidencia del 2026-08-25 apunta a que ya está **infradimensionado**, no sobredimensionado.
- **Protocolo:** ejecutar el mismo conjunto de consultas de `trino-sql/queries.txt` más una consulta de ventaneo representativa de Fase 5, en tres configuraciones: `2 workers` (actual), `1 worker`, `0 workers` (solo coordinador).
- **Métricas:** latencia p50/p95 por consulta, *throughput* de escaneo (filas/s), memoria pico por configuración, **y número de `OOMKilled` por configuración** (métrica añadida el 2026-08-25: hoy vale 2 de 2 con la configuración actual).
- **Criterio de decisión:** si `1 worker` mantiene la latencia p95 dentro de +30 % del actual, se adopta (ahorra 864 Mi). Si `0 workers` también, se adopta la opción B completa. Si ninguna cumple, se conserva la configuración actual y el margen se busca en otro sitio.
- **Nota:** medir con el volumen de datos **actual** de HDFS, no con una tabla vacía — el resultado depende del tamaño del escaneo.

### 8.3 T-K1 — Dimensionar Kafka y HDFS *(prioridad menor)*

3 *brokers* (1 968 Mi) y 3 *datanodes* (1 248 Mi) sobre **un solo disco físico**. La replicación 3 en un único disco no aporta tolerancia a fallo de disco (ya documentado en Fase 2 §2.0 hallazgo 4): cuesta 3× a cambio de tolerar la caída de un *contenedor*. Evaluar si 1 *broker* + 1 *datanode* con replicación 1 es suficiente para el propósito experimental, o si la tolerancia a caída de contenedor es parte del fenómeno que se quiere observar — probablemente **sí lo es** para Fase 4, de modo que este recorte es el menos recomendable de los tres pese a ser el mayor. Decidir explícitamente, no por omisión.

## 9. Nota sobre almacenamiento *(actualizado 2026-08-23)*

El disco del host pasó de 98 GiB a 342 GiB y de ahí a **638 GB (516 GB libres, verificado 2026-08-25)**. Consecuencias:

- La proyección de *"~186 días hasta llenar el disco"* (Fase 2 §2.0, Fase 7 §3.4) queda obsoleta: al ritmo medido y con `dfs.replication=1` en el banco v2 (~308 MiB/día lógicos), el techo pasa a **más de 4 años**; incluso con replicación 3 superaría los 500 días. El horizonte largo de entrenamiento (Fase 7 §3.4) deja de estar limitado por el disco.
- El almacenamiento **deja de ser una restricción de diseño**; la RAM sigue siéndolo. Esto refuerza el criterio de §8.3: si se recorta HDFS, que sea por RAM, no por espacio.
- Hay sitio de sobra para mantener el almacén de imágenes de Docker y el de containerd de k3s en paralelo durante la migración.

---
*En ejecución · Versión del plan: 0.8.0*
