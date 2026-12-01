# Fase 3 — Mecanismo Declarativo Ampliado + Marco de Complejidad + Arquitecturas Piloto

**Versión del plan:** 0.43.0 · **Última edición:** 2026-11-14
**Corresponde a:** `PlanTrabajo.txt` punto 3

## Objetivo

Reemplazar el mecanismo declarativo actual — que solo sabe expresar "agregar un microservicio HTTP a un mesh de sidecars" — por uno que pueda declarar **sistemas distribuidos de naturalezas distintas** (no solo microservicios), y definir un **marco conceptual de complejidad** medible (nodos, conexiones, llamadas, tipo de coordinación) que permita construir y comparar **3 arquitecturas piloto** de complejidad creciente, cada una empaquetable y administrable de forma aislada.

Este es el eje que hace comparable la investigación en 3 dimensiones (según `PlanTrabajo.txt` punto 3): **complejidad de arquitectura, ventana de tiempo de los datos, tiempo de detección de la anomalía**. Sin un marco de complejidad explícito y medible, "complejidad de arquitectura" no es una variable experimental — es una etiqueta.

## Diagnóstico actual

> ⚠️ **Obsoleto — describe el banco v1 (2026-08-15). No usar como estado** *(aviso añadido
> 2026-10-24, E-13)*. Ni `zone-deploy/zones/zone*.json` ni `deploy-zone.sh` ni Docker Compose
> existen hoy: el manifiesto vive en `banco-v2/k8s/arquitecturas/arq-{a,b,c,d}.json`, lo interpreta
> un chart de Helm, y declara **cuatro** tipos de nodo (`stateless-service`, `cache`, `queue`,
> `gateway`) y **dos** de arista (`sync-http`, `shared-state`). La complejidad es hoy una variable
> declarada y medida, no un hecho accidental. Estado vigente: `ESTADO-ACTUAL.md §1`.

- El manifiesto (`zona-deploy/zones/zone*.json`) tiene **un solo tipo de nodo** (`app` = contenedor Node/Express detrás de Envoy) y **un solo tipo de arista** (`downstream_calls[].{target,path,probability}` = llamada HTTP síncrona). No existe forma de declarar un componente stateful, una cola, un cache compartido, una relación asíncrona/pub-sub, ni una réplica.
- `deploy-zone.sh` es un script bash imperativo que interpreta ese único tipo de nodo con `jq` y genera Docker Compose + nginx sobre la marcha. Generalizar el manifiesto sin generalizar el intérprete no produce nada ejecutable — este script (o su sucesor) es tan parte de esta fase como el formato del manifiesto.
- Hoy la "complejidad" de una zona es un hecho accidental (4 apps en cadena lineal: `catalog → orders → payments → auth`, con probabilidades fijas), no una variable de diseño declarada y medida.

## Marco conceptual aplicable

- `[McCabe-1976]`, `[Newman-2010-Networks]` — métricas de grafo (grado, densidad, diámetro, ciclos) adaptables del grafo de flujo de control al grafo de llamadas entre servicios.
- `[Bogner-2017]` — métricas específicas de complejidad para arquitecturas de microservicios (acoplamiento, profundidad de llamadas, fan-in/fan-out).
- `[Lehman-1980]` — fundamento de por qué la complejidad debe tratarse como variable ordinal creciente (baja → media → alta), no como categorías arbitrarias.
- `[DeathStarBench-2019]` — precedente de un benchmark real con topologías de distinta complejidad, útil como referencia de diseño de las 3 arquitecturas piloto.
- `[OAM-CNCF]` — precedente de formato declarativo desacoplado del backend de despliegue, referencia de inspiración (no de adopción obligatoria) para el nuevo manifiesto.
- `[Deng-2021-GDN]` — GDN necesita el grafo de dependencias como insumo explícito del modelo; esta fase debe producir ese grafo como **artefacto de primera clase** (serializado, versionado), no solo como configuración de despliegue efímera.

## 3.0 Migración de orquestación a Kubernetes ("banco v2") — decisión tomada 2026-08-21

En respuesta a la pregunta abierta #2 (`historico/README-plan-v0.11-diagnostico-y-rondas-de-decision.md §6`), el usuario resolvió: *"Migrar a Kubernetes es el paso correcto. Tengamos en cuenta tomarlo con una nueva versión del banco y documentar esta nueva arquitectura y herramientas."* Esto cierra la Decisión D-3.1 (antes abierta entre bash+`jq` vs. CLI estructurado) directamente a favor de un intérprete estructurado, porque bash+`jq`+`envsubst`+Docker Compose no es el patrón natural para generar manifiestos Kubernetes.

Implicaciones concretas para el resto de esta fase:

- **Es un cambio de versión mayor del banco experimental, no una tarea más dentro de Fase 3.** El banco actual (Docker Compose, congelado como "v1" en Fase 1 §1.2) sigue siendo la línea base auditable; el trabajo de esta fase produce el "banco v2" sobre Kubernetes, documentado como una arquitectura nueva (no como un parche sobre la v1). Se recomienda tratar esta migración como un sub-hito explícito (**H2a**, ver `09-cronograma...`) que debe completarse *antes* de declarar las 3 arquitecturas piloto (§3.3), porque estas se definen directamente en el formato nuevo.
- **Mecanismo de empaquetado — decidido 2026-08-21: Helm.** Manifiestos Kubernetes (`Deployment`/`StatefulSet` según `kind` de nodo, `Service` para descubrimiento, `ConfigMap` para variables de entorno hoy inyectadas por Compose) generados por un **Helm chart por arquitectura piloto** (análogo al directorio `arch-deploy/<arquitectura>/` propuesto en v0.1.0, ahora como chart), con `values.yaml` exponiendo los parámetros que hoy vienen del manifiesto JSON (`downstream_calls`, `scenario`, etc.). Se descarta Kustomize para este uso — Helm da mejor soporte a parametrización profunda por arquitectura (values por chart) y es el más adoptado para paquetes desplegables de forma aislada, que es exactamente el requisito de "empaquetado aislado" de más abajo.
- **Componentes con estado:** `StatefulSet` es la primitiva nativa que resuelve directamente el nodo `stateful-service`/réplica líder-seguidor de la Arquitectura C (§3.3) — mejor ajuste que el patrón actual de contenedores Compose sin garantías de identidad estable.
- **Kafka/Redis:** evaluar si se re-despliegan como charts ya existentes de la comunidad (ej. Strimzi para Kafka-on-Kubernetes, Bitnami para Redis) en vez de reescribir sus manifiestos a mano — reduce esfuerzo de migración, pero introduce una dependencia externa a auditar (Fase 1 §1.4, extendido a validación de infraestructura además de bibliográfica).
- **Chaos Mesh (`[Chaos-Mesh-CNCF]`) se vuelve la implementación natural del enfoque híbrido L1/L2 de Fase 4** (ver `05-fase4...§0` actualizado) — es un proyecto CNCF nativo de Kubernetes, lo que resuelve simultáneamente la pregunta abierta #1 (aprobada como híbrido) y evita mantener `tc/netem`/`stress-ng` invocados manualmente.
- **Entorno de desarrollo local:** el host de desarrollo necesita un clúster local (`kind`, `k3d`, o `minikube`) antes de que cualquier arquitectura piloto pueda desplegarse — es un requisito de infraestructura previo, no solo de código.
- **Dimensionamiento del clúster — insumo medido, no estimado *(añadido v0.5.0)*.** La instrumentación de Fase 2 §2.0 (`tools/banco-metrics/`) ya entregó las cifras que esta migración necesita, medidas sobre el banco v1 en este host: **~1.9 GiB de RAM y ~4% de CPU por zona (17 contenedores), ~3.5 GiB para la infraestructura base**, con el host (8 vCPU / 15 GiB) ya usando swap de forma permanente al ~50% con solo tráfico nominal. Dos consecuencias duras para §3.0:
  1. **50 de los 62 contenedores no declaran límite de memoria.** Kubernetes exige `requests`/`limits` por pod, y ponerlos "a ojo" produce o bien pods desalojados o bien un clúster que no cabe. Esos valores deben derivarse del consumo **medido** — `banco-metrics report` sobre una corrida representativa da el pico por contenedor. Es una tarea de entrada de H2a, no un ajuste posterior.
  2. **El clúster local (`kind`/`k3d`/`minikube`) suma su propio overhead (control plane, kubelet, CNI, Chaos Mesh) sobre un host sin margen.** No es realista correr el banco v2 completo de 3 zonas *y* el banco v1 simultáneamente en este host. Planificar la migración asumiendo que la v1 se apaga durante las pruebas de la v2, o reducir la v2 a 2 zonas mientras se valida.
- **Documentación:** por instrucción explícita del usuario, la nueva arquitectura (topología de recursos Kubernetes, namespaces, `NetworkPolicy` por zona/arquitectura, equivalencia con el esquema de redes Docker de la v1) debe documentarse como artefacto propio de esta fase, con el mismo nivel de detalle que `Arch_Diagram.md` tiene para la v1 — no se asume que el lector infiera la migración a partir del código.

## 3.1 Marco conceptual de complejidad (propuesta base)

Se propone definir la complejidad de una arquitectura desplegada como un vector de métricas sobre su grafo de dependencias `G = (V, E)`, donde `V` son los nodos (servicios/componentes) y `E` las aristas (relaciones de llamada/mensajería):

| Dimensión | Métrica | Fuente conceptual |
|---|---|---|
| Tamaño | `\|V\|` (número de nodos), `\|E\|` (número de conexiones declaradas) | `[Newman-2010-Networks]` |
| Acoplamiento | Grado promedio y máximo (fan-in / fan-out por nodo) | `[Bogner-2017]` |
| Profundidad | Longitud del camino más largo en el grafo de llamadas (profundidad máxima de una traza extremo a extremo) | `[Bogner-2017]`, coincide con lo observable en `id_transaccion` a través de trazas encadenadas |
| Ciclicidad | Presencia de ciclos / componentes fuertemente conexos (llamadas circulares A→B→A) | `[Newman-2010-Networks]`, `[McCabe-1976]` adaptado |
| Heterogeneidad de coordinación | Tipos de arista presentes: síncrona (HTTP request/response), asíncrona desacoplada (cola/pub-sub), estado compartido (cache/DB) | Propuesta de esta sesión, sin cita directa — **candidato a validar** contra taxonomías de estilos de integración (p. ej. Hohpe & Woolf, *Enterprise Integration Patterns*, no verificado aún) |
| Estatalidad | Proporción de nodos stateful vs. stateless, presencia de réplicas y su relación de consistencia (líder-réplica, quorum, ninguna) | Propuesta de esta sesión — candidato a anclar en literatura clásica de sistemas distribuidos (Lamport, Brewer/CAP) durante Fase 1 §1.4 |

La complejidad total no se propone como un escalar único (evitar una métrica "de juguete" tipo índice compuesto sin justificación); se reporta como el vector completo y se usa comparativamente entre las 3 arquitecturas piloto (§3.3). Si más adelante se requiere un escalar (p. ej. para un eje X en una gráfica de Fase 7), se recomienda normalizar cada métrica y usar `\|V\| × \|E\| × profundidad` como proxy documentado explícitamente como una simplificación, nunca como "la" medida de complejidad.

## 3.2 Mecanismo declarativo ampliado

Generalización propuesta del manifiesto actual, manteniendo compatibilidad hacia atrás con `zone*.json` (los manifiestos actuales deben seguir siendo válidos como caso particular):

- **Tipos de nodo** (`kind`): `stateless-service` (el `generic-app` actual), `stateful-service` (mantiene estado local, ej. contador/cache propio), `queue` (componente de mensajería asíncrona — candidato: reusar Kafka/Redis ya desplegados en vez de introducir uno nuevo por arquitectura), `cache` (componente de estado compartido de lectura/escritura concurrente), `gateway` (ya existe como nginx, formalizarlo como tipo de nodo en vez de artefacto implícito del script de despliegue).
- **Tipos de arista** (`kind`): `sync-http` (equivalente al `downstream_calls` actual), `async-queue` (publica en una cola y no espera respuesta), `shared-state` (lectura/escritura a un nodo `cache`/`stateful-service` compartido por más de un nodo).
- **Metadatos de complejidad calculados**, no declarados a mano: el intérprete del manifiesto (sucesor de `deploy-zone.sh`) debe emitir, al desplegar, el vector de métricas de §3.1 como un artefacto JSON versionado (`topology-metrics.json`) — este es el insumo directo que GDN (`[Deng-2021-GDN]`) y la Fase 7 necesitan.
- **Empaquetado aislado**: cada arquitectura piloto se define en su propio directorio (análogo a `zona-deploy/` pero generalizado, p. ej. `arch-deploy/<arquitectura>/`), con su propio `docker-compose` generado, sus propias redes, y un script `deploy.sh`/`destroy.sh` simétrico al patrón ya validado en `zona-deploy/deploy-zone.sh` / `destroy-zone.sh` — **no se descarta el patrón actual, se generaliza**.

### D-3.1 — Orquestación e intérprete del manifiesto ampliado
- Fecha: 2026-08-21 (orquestación) · 2026-08-21 (mecanismo de plantillas, misma sesión de seguimiento)
- Contexto: el manifiesto ampliado (tipos de nodo/arista de más arriba) ya no puede interpretarse con el patrón bash+`jq`+`envsubst`+Compose actual sin perder expresividad (estado, réplica, mensajería asíncrona).
- Decisión: migrar la orquestación a **Kubernetes** (respuesta del usuario a la pregunta abierta #2, `historico/README-plan-v0.11-diagnostico-y-rondas-de-decision.md §6`), con **Helm** como mecanismo de plantillas/empaquetado (confirmado explícitamente por el usuario, ver §3.0). Ver §3.0 para el detalle completo de la migración.
- Alternativas consideradas: (a) mantener bash+`jq` y generar Compose extendido — descartada, no expresa estado/réplica de forma nativa; (b) CLI Python propio sin Kubernetes — descartada, reinventa lo que Kubernetes ya resuelve; (c) Kustomize en vez de Helm — descartada, Helm ofrece mejor soporte de parametrización por chart para el caso de "una arquitectura = un paquete aislado".
- Consecuencias: esfuerzo de migración no trivial (nuevo "banco v2"), pero resuelve de forma nativa `StatefulSet` para la Arquitectura C y habilita Chaos Mesh para Fase 4.

## 3.3 Tres arquitecturas piloto propuestas (punto de partida, ajustable)

| # | Nombre | Descripción | Complejidad relativa | Qué introduce que la anterior no tiene |
|---|---|---|---|---|
| A | **Cadena lineal** | Equivalente generalizado de la topología actual: 4 servicios stateless en cadena síncrona (`catalog → orders → payments → auth`) | Baja | Baseline — es literalmente lo que ya existe, re-declarado en el nuevo formato para validar retrocompatibilidad |
| B | **DAG con fan-out/fan-in + estado compartido** | Un gateway llama en paralelo a 2-3 servicios stateless, cuyos resultados se combinan antes de responder; los servicios comparten un nodo `cache` (ej. catálogo de inventario consultado por 2 servicios distintos) | Media | Sincronización (join de llamadas paralelas), contención sobre estado compartido (relevante para *noisy neighbor* de Fase 4) |
| C | **Multi-tier con mensajería asíncrona y réplica líder-seguidor** | Un tier de ingesta síncrona que publica en una cola (`async-queue`, reusando Kafka), un tier de procesamiento asíncrono que consume de la cola, y un componente `stateful-service` replicado (líder-seguidor simple) para el estado final | Alta | Desacoplamiento temporal productor/consumidor (relevante para *retry storm* / *post-recovery overload* de Fase 4), consistencia eventual, ciclo de vida asíncrono que las trazas HTTP actuales no capturan directamente (implicación para Fase 5: la arquitectura C puede requerir instrumentar también el consumo de cola, no solo el `access.log` de Envoy) |

Cada arquitectura debe desplegarse y destruirse de forma aislada (sin depender de que las otras estén activas), siguiendo el mismo principio de `zona-deploy/deploy-zone.sh` (idempotencia, registro en `.deployed/`, limpieza simétrica en `destroy.sh`).

## 3.4 La topología es una variable, no una constante — y su presupuesto *(nuevo v0.8.0)*

**Corrección explícita del usuario (2026-08-23).** Las **3 zonas × 4 aplicaciones** del banco v1 fueron una definición **arbitraria**. El proyecto no se dirige a estudiar esa topología, sino **diversas arquitecturas, de tamaños y componentes distintos**, declaradas de forma escalable. Cualquier documento de este plan que trate "3 zonas × 4 apps" como el objeto de estudio está mal escrito y debe corregirse; la topología de la v1 es únicamente el **caso de regresión** (Arquitectura A) que prueba la retrocompatibilidad del mecanismo declarativo.

Consecuencia práctica: **se empieza por arquitecturas sencillas, pero el mecanismo debe permitir escalar y ampliar declarativamente** — añadir nodos, tipos de nodo y tipos de arista sin tocar el intérprete.

### 3.4.1 El presupuesto debe expresarse como modelo, no como suma fija

Si la topología varía, no tiene sentido preguntar "¿cuánta RAM consume el banco?". La pregunta correcta es **"¿cuántas arquitecturas de qué tamaño caben?"**, y eso exige separar:

```
COSTO  =  PISO_GLOBAL  +  Σ_i ( INFRA_POR_ZONA  +  COSTO_ARQUITECTURA(i) )
```

- **`PISO_GLOBAL`** — existe una sola vez. *(Composición de 2026-08-26, caducada: NameNode, Hive, Trino, Redis global, Grafana, gateway principal, generador de tráfico, **4 080 Mi**. Los tres primeros ya no existen; el piso vigente es ClickHouse + Grafana + `global-redis` + `main-api-gateway` + generador + reloj. La cifra debe rederivarse — es parte de T-033.)*
- **`INFRA_POR_ZONA`** — el pipeline de ingesta que **cada arquitectura necesita para sí**: su broker Kafka, su procesador Spark, su DataNode. **2 048 Mi por arquitectura** — escala con el número de topologías desplegadas.
- **`COSTO_ARQUITECTURA(i)`** — la malla de aplicaciones declarada. **544 Mi** para una arquitectura de 4 nodos.

Validado doblemente: reproduce el total medido (**11 856 Mi**) y el conteo real de contenedores del banco v1 (**62**). Detalle y capacidad resultante en `artefactos-fase3/dimensionamiento-recursos.md` §6.

### 3.4.2 Mecanismo de medida

`tools/banco-metrics/capacidad.py` implementa el modelo: dado un conjunto de manifiestos, emite el costo del piso, el costo de cada arquitectura, su **vector de complejidad de §3.1**, y el veredicto de si cabe en el presupuesto medido del host. Lee tanto el formato v1 (`{"apps":[...]}`) como el ampliado de §3.2 (`{"nodes":[...],"edges":[...]}`).

Es la herramienta que convierte "complejidad de arquitectura" en algo **planificable antes de desplegar**: permite responder si una arquitectura propuesta cabe, y cuántas caben a la vez, sin ensayo y error sobre un host que ya iba justo.

### 3.4.3 Dos consecuencias de diseño

1. **Lo caro no es la malla, es el pipeline de ingesta replicado.** Cada arquitectura arrastra 1 920 Mi de Kafka + Spark + DataNode propios frente a 544 Mi de malla: **3,5 veces más infraestructura que sujeto experimental**. Por eso el hito **H6** (A, B y C simultáneas) no cabe hoy, y por eso la pregunta decisiva es si las arquitecturas pueden **compartir** el pipeline de ingesta — lo que las haría caber 9 en vez de 1, al precio de acoplarlas entre sí. Ver `dimensionamiento-recursos.md §6.5` y T-708.
2. **Los tamaños del piso también fueron arbitrarios.** Spark, Trino, Kafka y HDFS tienen hoy tamaños puestos a ojo. Cada uno tuvo un plan de medida abierto (T-S1, T-B1, T-K1) cuyo criterio no era "usar menos", sino **encontrar el punto de operación sin pérdida de rendimiento**. **Actualización 2026-08-26:** tres de esos cuatro componentes entran en evaluación de sustitución antes que de dimensionamiento — ver `11-capa-datos-evaluacion-motores.md`. Solo Kafka permanece como portante.

## Checklist

> Todas las actividades llevan **identificador estable** (`T-xxx`) y **checkpoint de aceptación** verificable, para que la ejecución pueda retomarse por otro agente sin contexto previo. El punto exacto en curso está en `ESTADO-ACTUAL.md`.

### §3.0 Migración (H2a) — en ejecución desde 2026-08-21, bitácora en `artefactos-fase3/preparacion-migracion.md`

| id | actividad | estado | checkpoint de aceptación |
|---|---|---|---|
| T-001 | Apagar el banco v1 de forma no destructiva y liberar el host | ✅ 2026-08-21 | 62 contenedores en `Exited`, 40 volúmenes y datos de HDFS preservados; RAM 2,7 → 12,7 GiB |
| T-002 | Capturar la referencia de host en reposo | ✅ 2026-08-21 | `corridas/2026-08-21-host-reposo.json` existe |
| T-003 | Inventariar las herramientas de Kubernetes del host | ✅ 2026-08-21 | `k3s` v1.36.2, `kubectl` presentes; `helm` faltaba |
| T-004 | Corregir el manejo de SIGTERM en los servicios propios | ✅ 2026-08-22 | Los 4 salen con código 0 bajo `docker stop -t 30`; bitácora §5 |
| T-005 | Elegir el runtime de clúster local | ✅ 2026-08-22 | **k3s nativo** (decisión del usuario) |
| T-006 | Instalar Helm | ✅ 2026-08-23 | `helm version` → v3.21.4 en `/usr/local/bin/helm` |
| **T-007** | **Arrancar k3s como servicio systemd** | ✅ 2026-08-23 | `kubectl get nodes` devuelve el nodo en `Ready`. **Bloqueante de H2a.** Ver `ESTADO-ACTUAL.md` — causa diagnosticada: proceso `k3s agent` huérfano (PID 1581, desde 2026-08-08) retiene `127.0.0.1:6444`; requiere `sudo` del usuario |
| T-008 | Excluir las sondas del comportamiento simulado y fijar `terminationGracePeriodSeconds` por servicio | ✅ 2026-08-23 | Sondas sobre `/api/health` y `/api/ready`; plazos 30 s apps, 60 s JVM, 90 s Hive, 120 s Spark | Ningún servicio con sonda la enruta por el middleware de comportamiento; Hive Metastore y Spark con margen > 30 s declarado |
| T-009 | Importar las imágenes al almacén containerd de k3s sin reconstruirlas | ✅ 2026-08-23 | 14/14 importadas, ninguna reconstruida |
| T-010 | Medir el overhead del clúster vacío contra la referencia de reposo | ✅ 2026-08-23 | **910 Mi medidos** (se suponían 700). `corridas/2026-08-23-k3s-vacio.json` |
| **T-030** | **Desplegar el banco v2 completo y verificarlo extremo a extremo** | ✅ 2026-08-23 | 20 pods listos; cadena tráfico → Envoy → Fluent Bit → Kafka → Spark → HDFS → Hive → Trino verificada. Ver `BITÁCORA §1` |
| ~~T-011~~ | Instalar Chaos Mesh y medir su consumo real | ✅ **2026-08-31** | Chaos Mesh **2.8.4**, `chaosDaemon.runtime=containerd` sobre el socket de k3s, 1 réplica del controlador. **75 Mi medidos** (8 muestras) contra 500 supuestos: se reservaba 6,7 veces de más. `capacidad.py` pasa a 128 Mi (reposo + margen de inyección; la cifra bajo campaña es T-014). **Cierra H2a.** `BITÁCORA` §16.1 |

### §3.0b Dimensionamiento y capacidad *(bloque nuevo v0.8.0)*

| id | actividad | estado | checkpoint de aceptación |
|---|---|---|---|
| T-012 | Derivar `requests`/`limits` de los 50 contenedores sin declararlos, a partir del consumo medido | ✅ 2026-08-22 | `artefactos-fase3/dimensionamiento-recursos.md` §2, reproducible con `derivar_recursos.py` |
| T-013 | Separar el presupuesto en **piso de infraestructura** vs. **costo por arquitectura declarada**, con herramienta de medida | ✅ 2026-08-23 | `capacidad.py` reproduce el total medido (11 856 Mi / 790m); descomposición 86 % / 14 % en §6 |
| ~~T-S1~~ | ~~**Dimensionar `spark-processor`**~~ | ⛔ **cerrada sin ejecutar, 2026-08-26** — `spark-processor` **ya no existe**. Su trabajo lo hace una vista materializada de ClickHouse a coste 0 por arquitectura (T-CD4) | Protocolo en `dimensionamiento-recursos.md` §8.1. Aceptación: existe un límite justificado por *lag* de Kafka y duración de micro-batch, no por RSS. **Su tamaño actual es arbitrario** |
| ~~T-B1~~ | ~~**Dimensionar el clúster Trino**~~ | ⛔ **cerrada sin ejecutar, 2026-08-26** — Trino **retirado**. La agregación que mataba a sus dos *workers* tarda **280 ms** en ClickHouse (T-CD3) | Protocolo en §8.2. Aceptación: decisión con latencia p50/p95 medida por configuración. **No recortar a ciegas** |
| T-K1 | Decidir explícitamente el tamaño de **Kafka** | 🟡 **parcial 2026-09-09**: el heap de la JVM se fijó a `-Xmx320m` por debajo del cgroup (E-5) y el broker lleva plano en 460–465 Mi de 656; falta el barrido que decida el TAMAÑO, no solo el techo interno | HDFS ya no existe. Kafka sigue siendo portante — transporte y objetivo de fallo de Fase 4. **T-036 cerrada el 2026-08-27**: versión fijada a `apache/kafka:4.3.1`, y de paso `redis:7.4.11-alpine` y `nginx:1.31.4-alpine` — ninguna imagen desplegada tiene ya etiqueta flotante, y `verificar-e2e.sh` lo vigila. Queda el **dimensionamiento** | **Se parte 2026-08-26**: Kafka sigue siendo portante — transporte y objetivo de fallo de Fase 4 — y hay que dimensionarlo. HDFS entra en la evaluación de la capa de datos | §8.3. Decisión documentada, no por omisión |
| T-D1 | Definir el sustituto de la verificación externa de trazas que se pierde al eliminar `consumer-test` | ⬜ | Existe un método de verificación cruzada que no dependa solo de los logs de Spark |
| T-014 | Volver a derivar `requests`/`limits` bajo carga de experimento (Fase 2 §2.1-§2.4 + campañas), no nominal | 🟡 **derivado bajo carga NORMAL, no de campaña (2026-10-05 y 2026-10-11)** | Los 7 tipos de contenedor del chart se redimensionaron el 2026-10-05 a partir de consumo medido, y se añadió `limits.cpu` y `ephemeral-storage` a todos. El 2026-10-11 se derivaron además los `requests.cpu` de ClickHouse (20m → 150m) y Grafana (10m → 50m), que eran nominales: medidos del cgroup sobre 7,0 días (54m y 13m de media). **Lo que falta es exactamente lo que la tarea pide:** rederivar bajo carga de campaña. Solo se ha ejecutado una campaña (piloto, 2026-10-11). Depende de T-204 |

### §3.1-§3.3 Resto de la fase

| id | actividad | estado | checkpoint de aceptación |
|---|---|---|---|
| T-015 | Validar el vector de métricas de complejidad de §3.1 contra literatura real | ⬜ | Ningún ítem queda marcado "candidato a validar" |
| ~~T-016~~ | Definir la estructura del Helm chart base compartido y sus `values.yaml` por arquitectura (D-3.1) | ✅ **2026-08-31** | Ya existía y funcionaba desde el banco v2; se marca al comprobarlo con una segunda arquitectura. `k8s/charts/arquitectura/` + `manifiesto-a-values.py`. `desplegar.sh` acepta N arquitecturas |
| T-017 | Diseñar el JSON Schema del manifiesto ampliado (tipos de nodo/arista de §3.2) | ⬜ | `zone1/2/3.json` siguen validando como caso particular |
| T-018 | Implementar el cálculo automático de `topology-metrics.json` desde el grafo declarado | ⬜ **replanteada 2026-09-05 (doc 13 §I.2)**: `capacidad.py` contiene **dos máquinas** que solo comparten el manifiesto de entrada — el modelo de presupuesto y el vector de complejidad. T-018 empieza **extrayendo el vector a su propio módulo**, que `capacidad.py` importa. El destino es `banco.arquitecturas` `(id, manifiesto, vector, saltos_esperados, desplegado_en)`, con el manifiesto **completo** para poder reconstruir un resultado de Fase 7 sin el árbol de ficheros | Coincide con la salida del vector de complejidad de `capacidad.py`, y el vector queda persistido |
| ~~T-019~~ | Levantar el clúster y validar el aislamiento multi-zona (namespaces + `NetworkPolicy` ≡ redes Docker v1) | ✅ **2026-09-26** — `05-aislamiento.yaml` desplegada en las dos arquitecturas: 4 `NetworkPolicy` + `ResourceQuota` cada una. Prueba negativa en `verificar-e2e.sh §12`: `a→b` y `b→a` **bloqueado**; el tráfico interno, la entrada del gateway y el cableado a ClickHouse siguen abiertos | 0 `NetworkPolicy`, 0 `ResourceQuota`, 0 `LimitRange`; un pod de `arq-a` obtuvo respuesta de `pricing-api.arq-b.svc` (E-32). Incumple D-I. — Una arquitectura no alcanza por red a otra salvo donde se declare |
| T-020 | Decidir Kafka/Redis: charts de comunidad (Strimzi/Bitnami) vs. manifiestos propios | ⬜ | Elección documentada con su justificación |
| T-021 | Documentar la arquitectura Kubernetes resultante al nivel de detalle de `Arch_Diagram.md` | 🟡 **parcial**: `artefactos-capa-datos/arquitectura-banco-v3.md` cubre la cadena y los planos de aislamiento; falta el nivel de detalle por componente de `Arch_Diagram.md` | Entregable explícito del usuario (§3.0) |
| ~~T-022~~ | Implementar y desplegar la **Arquitectura A** (cadena lineal) como prueba de regresión | ✅ **2026-08-31** | Re-declarada en el formato de §3.2 (`k8s/arquitecturas/arq-a.json`): genera un `values-a.yaml` **idéntico byte a byte** al del `zone1.json` v1, y sigue en **1,609 saltos/transacción** contra la invariante histórica de 1,608 |
| ~~T-023~~ | Implementar y desplegar la **Arquitectura B** (fan-out/fan-in + estado compartido) | ✅ **2026-08-31** | Desplegada en `arq-b`, 8 pods. Vector distinto de A en fan-out (2 vs 1), **fan-in (2 vs 1)**, tipos de arista (`shared-state`) y saltos/tx (4,03 vs 1,609). Exigió construir el fan-out paralelo con join en `generic-app`, la arista `shared-state` y el tipo de nodo `cache`. `BITÁCORA` §16.3 |
| T-024 | Implementar y desplegar la **Arquitectura C** (multi-tier asíncrono + réplica) | 🟡 **hay una arq-c desplegada, pero NO es la que esta tarea especifica (2026-10-05)** | Desplegadas `arq-c` (8 servicios, 9 aristas, profundidad 5, 6,006 saltos) y `arq-d` (9 servicios, 10 aristas, profundidad 6, 7,077 saltos), ambas con tráfico e ingesta verificados. **Pero ninguna usa `async-queue` ni `stateful-service` ni réplicas:** sus tipos de nodo son solo `stateless-service` y `cache`, y sus aristas solo `sync-http` y `shared-state`. La complejidad creció por topología (convergencia triple, profundidad, acoplamiento por estado), no por asincronía. El tipo de nodo `async-queue` sigue sin implementarse y con él no hay forma de capturar consumo de cola |
| **T-040** | **Diseñar y desplegar la Arquitectura D**, por encima de A/B/C en el vector. ⚠️ **Ojo con el nombre (nota 2026-11-14):** la «Arquitectura D» de esta tarea **no es** la zona `arq-d` que está desplegada y corriendo. `arq-d` existe (9 servicios, 13 pods, tráfico e ingesta verificados) pero **no usa `async-queue` ni `stateful-replica`**, que es justo lo que T-024 y T-040 especifican. Dos cosas distintas con la misma letra | ⬜ *(nueva 2026-09-05, BITÁCORA §18.4)* | Debe subir **varias** componentes a la vez, no solo |V|: mayor profundidad **y** mayor anchura, los cuatro tipos de nodo y los tres de arista. Cabe: el modelo da margen para 7 arquitecturas más de 4 nodos. Depende de T-024 (la arista `async-queue` es hoy un `SystemExit` en el traductor) | Desplegada junto a A/B/C, con su vector calculado y aislamiento de recursos verificado (B1) |
| T-025 | Verificar que las 3 arquitecturas coexisten desplegadas simultáneamente (**H6**) | ✅ **4 de 4 desde el 2026-10-05; H6 superado** | Las cuatro coexisten con brokers y particiones separados: 7 + 8 + 12 + 13 = 40 pods, 4 + 4 + 8 + 9 nodos en traza. Verificado de nuevo el 2026-10-24 tras un reinicio del host. Cuota por zona: `requests.cpu` 2 880m de 8 núcleos; `limits.cpu` suman 15 250m, o sea **1,91× sobrecompromiso** — los `requests` reservan, los `limits` solo recortan |
| T-026 | Documentar por arquitectura su vector de complejidad calculado | 🟡 **parcial**: `capacidad.py` lo calcula y lo imprime (\|V\|, \|E\|, profundidad, fan-in/out, tipos, prop. stateful); falta la tabla comparativa versionada que consume Fase 7 | Tabla comparativa — insumo directo de Fase 7 |
| ~~T-028~~ | ~~Eliminar los nombres de host escritos a mano en `stream-writer.py`~~ | ⛔ **disuelta 2026-08-26** | `stream-writer.py` ya no se ejecuta. Con él se van los dos *Services* `ExternalName` y el defecto `Wrong FS`. **La misma clase de defecto reapareció en Kafka** durante la migración —anunciaba `broker:29092`, un nombre corto— y se corrigió allí con un FQDN en `KAFKA_ADVERTISED_LISTENERS`. La lección era general, no específica de Spark |
| ~~T-029~~ | Liberar a `traffic_generator.py` de la convención `^zone\d+` en el descubrimiento de zonas | ✅ **2026-08-31** | **La deuda registrada era la mitad del problema.** Además del nombre, `STATE_ENDPOINTS` fijaba a mano los servicios de A: una arquitectura sin `catalog-api` no recibía tráfico. Ahora: marcador declarativo `# arquitectura:` en el conf + bloque `trafico` por manifiesto. `/zone1/` → `/arq-a/` sin fracturar el histórico. `BITÁCORA` §16.2 |
| T-027 | Medir el costo unitario real de `stateful-service`, `cache` y `queue` y sustituir las proyecciones de `capacidad.py` | 🟡 **desbloqueada parcialmente 2026-08-31 · protocolo fijado 2026-09-05 (doc 13 §I.3)** | **Un costo unitario es un `requests`, no un RSS en reposo**: el pico del conjunto de trabajo bajo la carga del experimento, más un margen declarado aparte. En reposo hoy: `stateless-service` 50–63 Mi (declarado 128), `gateway` 2–3 (32), `cache` 4 (32), `queue` 643–647 (656) — **recortar a esas cifras sería reescribir T-031 a propósito**. El `cache` es el caso claro: guarda 1 clave y 1,04 MB, pero su `maxmemory` es 24 MB y al usarlo Fase 4 como blanco los 32 Mi proyectados pueden quedarse **cortos**. Pasos: (1) régimen real, (2) pico durante una campaña, (3) margen declarado con su razón |
| ~~T-031~~ | Arreglar `monitoring-grafana` | ✅ **2026-08-25** | Causa: `limits.memory` de 224 Mi contra un conjunto de trabajo de 374 Mi ⇒ **GC continuo**, no OOMKill. CPU 2 219m → **6m**, 0 reinicios. Imagen fijada a `13.0.2`, PVC en `/var/lib/grafana`. Ver `BITÁCORA §12.1` |
| ~~T-034~~ | **Instalar los *datasources* de Grafana** | ✅ **2026-08-26** (el de Trino se sustituyó ese mismo día por el de ClickHouse) | **Fase 6 desbloqueada.** La premisa «esta máquina no tiene internet» era **falsa**: el pod alcanza `grafana.com` y los plugins se instalaron a la primera. La causa real y adicional era que `provisioning/datasources.yaml` **nunca se migró a Kubernetes** — ningún manifiesto lo montaba. Ambos *datasources* responden `Data source is working`. Ver `BITÁCORA §13` |
| **T-035** | **Incorporar *saltos por transacción* al vector de complejidad (§3.4)** | ⬜ **se parte en dos, 2026-09-05 (doc 13 §I.4)**: (a) `saltos_esperados` como métrica **declarada**, derivable del manifiesto con `filas(v) = 1 + Σ s(v)·p(v→w)·filas(w)` — predice 1,609/3,803 contra 1,608/3,801 medidos, error del 0,05 %; (b) `brecha_saltos` = medido − predicho como estadístico por ventana del Eje 2 de Fase 5, familia «calidad». Depende de T-037 | El vector declarado incluye `saltos_esperados` y la brecha se calcula por ventana |
| ~~T-032~~ | ~~DataNode que sobreviva al reinicio del NameNode~~ | ⛔ **disuelta 2026-08-26** — no hay DataNode ni NameNode. El defecto desapareció con HDFS, tal como se preveía | Tras reiniciar el host, HDFS registra el DataNode solo. Es la **segunda** ocurrencia: caché DNS de la JVM contra la IP del pod. Opciones: TTL de DNS en `HADOOP_OPTS`, o `Service` con ClusterIP estable en vez de *headless* |
| **T-037** | **Exportar el perfil de tráfico como artefacto versionado** | ⬜ *(nueva 2026-09-05, doc 13 §I.4)* | `saltos_esperados` es una propiedad de *la arquitectura bajo un perfil de tráfico*: la mezcla de entrada (en A: 0,915 `catalog` / 0,045 `orders` / 0,040 `auth`) sale de `PERSONA_MIX` y las matrices de transición del generador, que hoy son constantes de Python. Sin fijarlo, la métrica no es comparable entre corridas. **Bloquea a T-035** | Existe un JSON de perfil versionado que `capacidad.py` lee, y `saltos_esperados` se recalcula de él |
| **T-033** | **Revisar los `limits` derivados en Fase 3 contra el consumo real bajo carga** | ⬜ | Hoy la malla usa ~36 % de lo reservado y Grafana el 87 % de su `limit`. Ver `BITÁCORA §11`. Solapa con T-014 |

## Entregables

1. JSON Schema del manifiesto declarativo ampliado + validador.
2. Intérprete/orquestador (script o CLI) capaz de desplegar/destruir cualquier arquitectura declarada, generalizando `deploy-zone.sh`/`destroy-zone.sh`.
3. Definiciones de las 3 arquitecturas piloto (manifiestos concretos).
4. `topology-metrics.json` por arquitectura, con el vector de complejidad calculado.
5. Documento de marco conceptual de complejidad (versión validada de §3.1, con citas cerradas).

## Herramientas

- `kubectl`, Helm (D-3.1), `kind`/`k3d`/`minikube` para desarrollo local.
- Chaos Mesh (`[Chaos-Mesh-CNCF]`) — se instala en esta fase aunque lo consuma Fase 4, por ser parte de la infraestructura base del clúster.
- JSON Schema (`ajv`/`jsonschema`) para validación del manifiesto.
- Librería de grafos (`networkx` en Python) para calcular las métricas de §3.1 de forma reproducible en vez de a mano.
- Kafka/Redis, redesplegados en Kubernetes (charts de comunidad o manifiestos propios, §3.0) como implementación de `queue`/`cache` en vez de introducir componentes nuevos.
- `jq`/`envsubst`/Docker Compose quedan como herramientas del "banco v1" (Fase 1), mantenidas para referencia/comparación, no para desarrollo nuevo.

## Riesgos y bloqueos potenciales

| Riesgo | Impacto | Mitigación |
|---|---|---|
| Generalizar el manifiesto rompe compatibilidad con las zonas actuales | Se pierde el trabajo de las fases previas / hay que redesplegar todo | Exigir la prueba de regresión de la Arquitectura A como criterio de aceptación explícito antes de tocar `deploy-zone.sh` original |
| La Arquitectura C (asíncrona) no es capturable con el pipeline de trazas actual (Envoy solo ve HTTP síncrono) | Fase 5 no tendría datos completos de esa arquitectura | Evaluar en esta misma fase si Fluent Bit puede instrumentar también logs de consumidor Kafka, o si se requiere un exportador adicional — dejar la decisión explícita en el manifiesto de C, no implícita |
| Colisión de puertos/redes al desplegar 3 arquitecturas + 3 zonas actuales simultáneamente en el mismo host | Bloqueo operativo de recursos, no conceptual | Extender el esquema de offset de puertos de Fase 1 §1.2 antes de desplegar en paralelo; considerar límite de recursos del host (¿se corren secuencialmente?) |
| La migración a Kubernetes (§3.0, decidida) es un cambio de alcance grande, con curva de aprendizaje si el ejecutor no tiene experiencia previa con el ecosistema | Retrasa el resto de la fase y, en cascada, Fase 4-7 | Tratar §3.0 como un sub-hito bloqueante explícito (H2a) con su propio Definition of Done antes de tocar las 3 arquitecturas piloto; no mezclar aprendizaje de Kubernetes con diseño de topologías nuevas en el mismo sprint |
| El host de desarrollo puede no tener recursos suficientes para un clúster local + 3 arquitecturas piloto simultáneas | Bloqueo operativo | **Ya no es hipotético (v0.5.0):** medido con `banco-metrics`, el host corre con swap permanente al ~50% y ~2.7 GiB disponibles solo con el banco v1. Empezar con un clúster de un solo nodo (`kind`) y la Arquitectura A únicamente, con la v1 apagada; escalar a B/C y multi-nodo solo si la medición lo permite |

## Dependencias

- Depende de Fase 1 (contrato de interfaz actual, esquema de puertos/redes).
- Es prerrequisito de Fase 4 (los fallos deben poder inyectarse en cualquier tipo de nodo, no solo `stateless-service`), Fase 5 (GDN necesita el grafo como artefacto), y Fase 7 (la comparación entre modelos usa la complejidad como eje experimental).

## Definition of Done

- El clúster Kubernetes del "banco v2" está operativo y documentado (§3.0), con la Arquitectura A validada como prueba de regresión contra la v1.
- Las **4** arquitecturas están desplegadas, aisladas en memoria y red, y producen trazas verificables en `banco.trazas`. *(Actualizado 2026-10-24: son cuatro, no tres, y el aislamiento es **parcial por dimensión** — ver `ESTADO-ACTUAL.md §2`.)*
- El vector de complejidad de cada una está calculado automáticamente (no a mano) y documentado.
- El manifiesto ampliado es conceptualmente retrocompatible con los 3 manifiestos de zona existentes (misma información expresable, aunque el formato de archivo cambie).

---
*Última edición: 2026-08-27 · Versión del plan: 0.11.0*
