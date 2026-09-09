# Preparación de la migración a Kubernetes (H2a) — bitácora

**Versión del plan:** 0.8.0 · **Iniciado:** 2026-08-21 · **Última edición:** 2026-08-22 · **Fase:** 3 §3.0 (hito H2a)

Bitácora de la migración del banco v1 (Docker Compose) al banco v2 (Kubernetes). Este documento registra el estado de partida y los hallazgos que van apareciendo; la **arquitectura resultante** se documentará aparte, como exige §3.0 ("con el mismo nivel de detalle que `Arch_Diagram.md`").

## 1. Apagado del banco v1 (2026-08-21 06:40)

Apagado **no destructivo**, en orden de dependencia inversa al arranque para permitir que Spark cerrara su micro-batch en curso antes de perder Kafka y HDFS:

```
1. mock-traffic-generator          5. trino / hive / grafana / redis
2. apps, envoy, fluent-bit, nginx  6. datanodes
3. spark-processors (-t 45)        7. namenode
4. kafka brokers + consumers
```

**Estado preservado** (verificado tras el apagado): 62 contenedores en `Exited` (ninguno eliminado), 40 volúmenes Docker, 5 redes, y los datos de HDFS intactos (`/data/trazas_v5` 2.0 MiB lógicos, `/checkpoints` 281.5 KiB, 0 bloques faltantes o corruptos al momento del apagado). El banco v1 se puede reanudar con `docker start` o `recover.sh`; sigue siendo la línea base auditable congelada en Fase 1.

**Motivo:** liberar RAM del host. La medición de Fase 2 §2.0 mostró que el host no sostiene el banco v1 y un clúster Kubernetes simultáneamente.

## 2. Referencia de host en reposo *(la medida contra la que se evaluará el overhead del clúster)*

| Métrica | Banco v1 corriendo | Host en reposo (v1 apagada) | Δ |
|---|---|---|---|
| RAM usada | 12.4 GiB | **2.4 GiB** | −10.0 GiB |
| RAM disponible | 2.7 GiB (18%) | **12.7 GiB (84%)** | +10.0 GiB |
| Swap usado | 1.9 GiB (47%) | 1.2 GiB (31%) | −0.7 GiB (páginas rancias, no se recuperan solas) |
| CPU | ~4% | ~1.6% | — |
| Disco `/` | 36.8 GiB (37.6%) | 36.9 GiB (37.7%) | sin cambio (nada se borró) |

Snapshot crudo: `tools/banco-metrics/corridas/2026-08-21-host-reposo.json`.

**Presupuesto disponible para el banco v2: ~12.7 GiB de RAM y 8 vCPU.** Contra esto se mide el overhead del clúster vacío (checklist §3.0) antes de desplegar carga alguna. Nota: el swap conserva 1.2 GiB de páginas rancias del v1; si se quiere una referencia perfectamente limpia, un `swapoff -a && swapon -a` (requiere root, seguro con 12.7 GiB libres) las descarta.

## 3. Hallazgo bloqueante: `generic-app` no maneja SIGTERM ✅ *resuelto 2026-08-22, ver §5*

Descubierto durante el apagado, verificado en código.

**Evidencia:**
- `zona-deploy/server-mesh/apps/generic-app/index.js` **no contiene ningún manejador de señales**: cero ocurrencias de `SIGTERM`, `SIGINT`, `process.on` o `server.close`.
- Los 12 contenedores `-core` salieron con **código 1** al recibir SIGTERM (los demás roles salieron 0 o 143 = 128+SIGTERM, que es la salida normal).
- 3 contenedores (`mock-traffic-generator`, `hive-metastore`, `hive-sync-service`) salieron con **137** (128+SIGKILL): no terminaron dentro del plazo de gracia y hubo que matarlos.

**Por qué bloquea la migración.** Kubernetes termina pods enviando SIGTERM y esperando `terminationGracePeriodSeconds` (30 s por defecto) antes de SIGKILL. Sin manejador, la app muere de golpe: las peticiones en vuelo se cortan en vez de drenarse. Consecuencia directa para esta tesis: **cada rollout, reescalado o desalojo de pod inyectaría errores HTTP que en la traza son indistinguibles de un fallo simulado** — exactamente la clase de contaminación del ground truth que Fase 2 §2.0 existe para evitar, pero introducida por el orquestador mismo. En Docker Compose el problema es invisible porque los contenedores solo se detienen cuando el operador lo decide; en Kubernetes los pods se reinician como parte de la operación normal.

**Corrección requerida antes de dar H2a por cumplido:** manejador de SIGTERM en `generic-app` que deje de aceptar conexiones nuevas, drene las en vuelo (`server.close()`) y salga con código 0. Lo mismo debe revisarse en el generador de tráfico y en los servicios de Hive, que necesitaron SIGKILL. Es un cambio de código pequeño y **portable**: viaja con la imagen, sirve igual en v1 y en v2.

*Aplicado y verificado el 2026-08-22 — §5 documenta la causa raíz real (que resultó ser más amplia que la ausencia del manejador), los cambios y la evidencia de las pruebas.*

## 4. Herramientas presentes en el host (2026-08-21)

| Herramienta | Estado |
|---|---|
| `k3s` | **binario instalado** en `/usr/local/bin/k3s`, v1.36.2+k3s1 — pero **sin servicio systemd** (`not-found`) y sin kubeconfig: nunca se completó la instalación, no hay clúster corriendo |
| `kubectl` | presente (v1.36.2+k3s1, provisto por el propio binario de k3s) |
| `helm` | **no instalado** — requerido por D-3.1 (Helm es el mecanismo de plantillas decidido) |
| `kind` / `k3d` / `minikube` / `kustomize` | no instalados |
| Docker | 29.7.1, cgroup v2, driver `overlayfs` |
| Host | Ubuntu 26.04 LTS, kernel 7.0.0-28, systemd 259 |

**Consideración de imágenes:** el banco v1 tiene 28 imágenes Docker (14.5 GiB), varias construidas a medida (`generic-app`, Envoy configurado, Fluent Bit, Spark, Hadoop). El runtime de clúster que se elija debe poder consumirlas sin reconstruirlas desde cero — k3s usa su propio containerd (almacén separado del de Docker), así que habrá que importarlas explícitamente. Hay 56 GiB libres en disco, suficiente incluso si se duplican.

## 5. Corrección del apagado ordenado (2026-08-22)

### 5.1 Causa raíz: PID 1 no recibe la acción por defecto de las señales

Al corregir §3 apareció que el problema **no era solo la falta de un manejador en `generic-app`**, sino una propiedad del entorno que afecta a todos los servicios propios por igual:

> El kernel de Linux **no aplica la acción por defecto de una señal al PID 1**. Un proceso que es PID 1 y no instala un manejador explícito para SIGTERM simplemente *descarta* la señal. Fuera de un contenedor esto no se nota, porque PID 1 es `init`; dentro de un contenedor lo es el proceso de la aplicación.

De ahí salen los tres códigos de salida observados durante el apagado del banco v1, que hasta ahora se leían como tres problemas distintos y son en realidad la misma causa vista desde tres runtimes:

| Salida | Servicios | Lectura correcta |
|---|---|---|
| **1** | los 12 `-core` (`generic-app`) | `CMD ["npm", "start"]` → **npm** es PID 1, no `node`. npm sí instala manejador, pero no propaga la señal al hijo: mata el árbol y sale 1. El código de la app nunca se entera del SIGTERM |
| **137** (128+SIGKILL) | `mock-traffic-generator`, `hive-sync-service` | Python y `sh` como PID 1 sin manejador → SIGTERM descartado → el runtime espera el plazo de gracia completo y envía SIGKILL |
| **137** | `hive-metastore` | **No es un defecto de código.** `init-hive.sh` ya usaba `exec`, así que la JVM es PID 1 y la JVM sí instala manejador; simplemente tardó más de los 10 s de plazo por defecto de `docker stop`. Se corrige con configuración (`terminationGracePeriodSeconds`), no con código |
| **0 / 143** | Envoy, Fluent Bit, nginx, Kafka, Spark, HDFS, Redis, Trino | imágenes de terceros que ya manejan la señal correctamente — no se tocan |

### 5.2 Cambios aplicados

| Archivo | Cambio |
|---|---|
| `zona-deploy/server-mesh/apps/generic-app/Dockerfile` | `CMD ["npm","start"]` → `CMD ["node","index.js"]`, para que `node` sea PID 1 y la señal llegue al manejador |
| `zona-deploy/server-mesh/apps/generic-app/index.js` | Apagado ordenado: readiness → 503, espera de propagación (`SHUTDOWN_DRAIN_DELAY_MS`, 5 s), `server.close()` + `closeIdleConnections()`, salida 0; red de seguridad a los 20 s (`SHUTDOWN_TIMEOUT_MS`). Nuevo endpoint `/api/ready`. `keepAliveTimeout` explícito (65 s) para no cerrar conexiones keep-alive por debajo del sidecar Envoy |
| `zona-deploy/server-mesh/apps/generic-app/index.js` | **Las sondas quedan fuera del middleware de comportamiento** (ver 5.3) |
| `tests/mock-client/traffic_generator.py` | `loop.add_signal_handler` para SIGTERM/SIGINT sobre un `asyncio.Event`; el `gather` de los motores pasa a `asyncio.wait(..., FIRST_COMPLETED)` y se cancela ordenadamente; las esperas del bucle de descubrimiento se vuelven interrumpibles |
| `trino-sql/synchronizer/synchronizer.sh` | `trap` de TERM/INT + todas las esperas como `sleep & wait` (un `sleep` en primer plano retrasa el trap hasta que termina) + salida 0 |
| `compactor/entrypoint.sh` | mismo patrón: `trap`, `tail -f &` + `wait` |

### 5.3 Hallazgo secundario: las sondas de salud pasaban por el comportamiento simulado

`behaviorMiddleware` aplicaba su latencia a **todas** las rutas, incluida `/api/health`. En Docker Compose no importaba; en Kubernetes sí:

- Escenario `DEGRADED` añade **+3000 ms** a cada respuesta.
- El `timeoutSeconds` por defecto de una probe de Kubernetes es **1 s**.
- Resultado: el kubelet declararía muerto un pod que está *simulando* degradación y lo reiniciaría.

Sería el orquestador inyectando un fallo de disponibilidad encima del escenario que el experimento quería observar — la misma contaminación del ground truth que motivó §3, pero por otra vía. Corregido: `PROBE_PATHS` (`/api/health`, `/api/ready`) hacen `next()` antes del middleware. Esto no altera las trazas: el generador de tráfico solo ejercita `/products`, `/checkout` y `/validate`.

### 5.4 Verificación

Prueba sobre las imágenes reconstruidas, con `docker stop -t 30` (mismo mecanismo que usa Kubernetes: SIGTERM y luego SIGKILL al agotarse el plazo).

| Servicio | Antes | Después |
|---|---|---|
| `generic-app` | salida **1**, sin drenado | salida **0** en **5,2 s**; PID 1 = `node` |
| `mock-traffic-generator` | **30 115 ms** → SIGKILL, salida **137** | salida **0** en **121 ms** |
| `hive-sync-service` | SIGKILL, salida **137** | salida **0** en **108 ms** |
| `compactor` (entrypoint, con `cron`/`pkill` simulados) | — | salida **0** en **98 ms** |

Comprobaciones adicionales sobre `generic-app` con `SCENARIO=DEGRADED`:

- **Petición en vuelo durante el apagado:** se lanzó un `GET /checkout` y 0,5 s después un `docker stop`. La petición **terminó en HTTP 200** (3,30 s). Antes se habría cortado.
- **Readiness durante el drenado:** `GET /api/ready` → **HTTP 503** `{"status":"SHUTTING_DOWN"}` mientras el pod sigue atendiendo lo que ya tenía en curso. Este es el orden que necesita Kubernetes: primero salir del Service, después dejar de escuchar.
- **Sondas fuera del comportamiento simulado:** `/api/health` **1,9 ms** y `/api/ready` **1,8 ms** frente a `/products` **3125 ms** en el mismo contenedor y escenario.
- Los 5,2 s de apagado son la espera deliberada de propagación del endpoint; queda muy por debajo de los 30 s de `terminationGracePeriodSeconds` por defecto.

### 5.5 Consecuencias para los manifiestos de la v2

- `terminationGracePeriodSeconds`: **30 s** (el valor por defecto) sirve para `generic-app`, generador de tráfico y sincronizador. **Hive Metastore y Spark necesitan más** — el metastore ya excedió los 10 s de `docker stop` y Spark se apagó con `-t 45` a propósito para no cortar el micro-batch en curso.
- Las probes deben apuntar a `/api/ready` (readiness) y `/api/health` (liveness), **no a la misma ruta**: durante el drenado la readiness debe fallar y la liveness no, o el kubelet reiniciaría el pod en vez de dejarlo terminar.
- **Una sola imagen de aplicación en vez de doce.** Las 12 imágenes `zoneN-<app>-app` eran builds separados del mismo contexto (`apps/generic-app`), idénticas salvo por el momento de construcción; toda la diferenciación ya venía por variables de entorno (`APP_NAME`, `ZONE_ID`, `SCENARIO`, `DOWNSTREAM_CALLS`). Se sustituyen por **`generic-app:2.0`**, una sola imagen para los 12 Deployments. Reduce el inventario a importar en containerd de 28 a 17 imágenes y elimina 11 reconstrucciones redundantes por cada cambio de código.
- Imágenes reconstruidas y disponibles en el almacén de Docker del host: `generic-app:2.0`, `mock-traffic-generator:2.0`. Las 12 imágenes `zoneN-*-app:latest` de la v1 **conservan el defecto**: si se reanuda el banco v1, hay que reconstruirlas para que hereden la corrección.

---
*En ejecución · Versión del plan: 0.8.0*
