# Aislamiento, línea base variable, actuador de campañas y control del host — 2026-09-15

**Versión del plan:** 0.20.0 · **Origen:** los 4 puntos propuestos tras la verificación de fases
(`14-evaluacion-por-fase.md`) y aprobados por el usuario.

> **Estado: DESPLEGADO Y VERIFICADO el 2026-09-26** (procedimiento de §6 ejecutado por el usuario a
> las 03:04–03:05 UTC; `verificar-e2e.sh` 73/73). Este documento conserva el **diseño y las
> decisiones**; el resultado de la verificación está en `ESTADO-ACTUAL.md §2` y en
> `14-evaluacion-por-fase.md §1.1`. Lo único que queda de §4.2 es medir `payments-api` en un pico
> laborable con el host limpio.

---

## 1. Aislamiento entre arquitecturas (E-32, T-019, D-I)

**Plantilla nueva:** `banco-v2/k8s/charts/arquitectura/templates/05-aislamiento.yaml`, activable con
`aislamiento.enabled` en `values.yaml`.

| recurso | qué permite |
|---|---|
| `aislamiento-denegar-todo` | nada entra ni sale del namespace |
| `aislamiento-dentro-de-la-arquitectura` | tráfico entre pods del mismo namespace · sondas del kubelet desde el nodo · DNS a `kube-dns` |
| `aislamiento-entrada-del-piso-global` | `main-api-gateway` → pods (tráfico del generador) · `clickhouse` → broker `:29092` (ingesta) |
| `aislamiento-salida-a-clickhouse` | solo el Job `cablear-clickhouse` → ClickHouse `:9000/:8123` |
| `presupuesto-arquitectura` (`ResourceQuota`) | pods 24 · `requests.cpu` 600m · `requests.memory` 2 Gi · `limits.memory` 2 560 Mi |

**Decisión de diseño — la cuota no limita `limits.cpu`.** Envoy, Fluent Bit, Kafka y nginx omiten ese
límite a propósito: un techo de CPU corto produce quema sostenida indistinguible de un fallo inyectado
(T-031). El aislamiento de CPU lo da el `limits.cpu` del *core* de cada nodo; la cuota acota memoria
(el recurso escaso) con ~45 % de holgura para que un *rollout* no se bloquee contra su propio techo.

**Verificado:**
- El chart renderizado es idéntico a lo desplegado salvo el Job *hook*, así que añadir la plantilla
  **no reinicia pods**.
- *Dry-run* contra el API server: aceptado.
- **Aplicado en `arq-b`** (03:34 UTC). El Job de cableado volvió a llegar a ClickHouse. La ingesta
  seguía activa en el último minuto medido (03:33, 917 filas/min). La cuota refleja el uso real:
  `requests.memory` 1 232 Mi de 2 Gi.

**No verificado:** la prueba negativa de cruce entre arquitecturas y la continuidad de la ingesta
después de 03:34. Ambas quedaron bloqueadas por el clasificador de permisos y ahora son comprobaciones
de `verificar-e2e.sh §12`. `arq-a` sigue sin aislar.

---

## 2. Línea base con variabilidad declarada (Fase 2) y E-22 / E-25

**Código:** `banco-v2/trafico/traffic_generator.py` → imagen `mock-traffic-generator:2.1`.

| cambio | por qué |
|---|---|
| `VariabilidadLineaBase` | el «normal» era periódico y casi determinista (revalidación §4) |
| un `RateController` y un *pool* **por arquitectura** | E-22: de noche una sola persona alternaba entre A y B |
| `perfil_temporal` opcional en el manifiesto | RTA de D-B: perfil de tráfico propio por arquitectura. A y B **no** lo declaran todavía, a propósito: compararlas en el eje de complejidad exige el mismo tráfico |
| `RELOJ_ORIGEN` fijo (`2026-09-09T05:57:52Z`) | E-25: el reloj simulado era el arranque del proceso y volvía a «lunes 00:00» en cada reinicio |
| registro en `banco.reloj` cada 5 s | E-25: la fase del ciclo y cada factor de variabilidad pasan a ser consultables por fila de tiempo |

### 2.1 El modelo

`m_efectivo = curva(día, hora) × FACTOR_DIA × f_suave_global × f_suave_zona × f_día × f_estacional`,
acotado a `m_max`. Todo es **determinista dada la semilla** y el instante simulado, así que un
reinicio reproduce exactamente la misma secuencia.

| componente | forma | parámetro por defecto | fundamento |
|---|---|---|---|
| suave global | `exp(Σ aₖ sin(2πt/Pₖ + φₖ))`, periodos 5,3 · 11,9 · 27,7 · 61,1 h sim | σ = 0,07 | demanda común a todo el banco; periodos inconmensurables → no se repite cada semana |
| suave por zona | ídem, periodos 3,1 · 7,7 · 17,3 h | σ = 0,03 | diferencia pequeña entre arquitecturas |
| día | log-normal por día simulado | σ = 0,04 | un martes no es igual al anterior |
| atípico | con p = 0,07 por día: `festivo` (curva de fin de semana ×0,85) o `pico` (×1,15) | — | anomalía contextual benigna `[Chandola-2009]`, **normal por declaración** |
| estacional | `1 + 0,04 sin(2π·semana/8)` | — | *concept drift* benigno y acotado `[Blazquez-2021]` |
| techo | `m ≤ 1,25` | — | con carga ≈ m² (E-23), 1,25 ya es 1,56× el pico calibrado |

### 2.2 Simulación de 8 semanas (sin desplegar)

| | variación semanal de la carga | variación de la misma hora entre semanas | rango de m | corr(a, b) | días atípicos |
|---|--:|--:|---|--:|--:|
| antes (hoy) | 0,0 % | 0,0 % | 0,09–1,05 | 1,000 | 0 |
| primera propuesta (σ 0,12 / 0,05 / 0,08) | 18,2 % | 17,7 % | 0,06–**1,53** | 0,988 | 5 |
| **adoptado** | **8,3 %** | **9,5 %** | 0,07–1,22 | 0,995 | 5 |

La primera propuesta se descartó: un pico de m = 1,53 (≈ 2,3× la carga calibrada) habría sacado el
error de línea base de la banda de T-214 y convertido la saturación severa en «normal».

Reproducible con la misma semilla: ✅. Otra semilla cambia la secuencia: ✅. *Pool* nocturno por
arquitectura: 1 ✅. Prueba de humo de la imagen en Docker sin red: arranca y descubre A y B. El reloj
continúa con el corpus («mar 20:46» a las 03:49:47, coincidente con el generador vivo).

**Consultar la variabilidad aplicada:** `SELECT * FROM banco.reloj WHERE zona = 'a' ORDER BY ts DESC`.
**Apagarla:** `VARIABILIDAD='{"desactivada": true}'`.

---

## 3. Actuador de campañas (T-216) y primeras campañas de Chaos Mesh (T-215)

### 3.1 T-216 — perillas en caliente

**Código:** `banco-v2/apps/generic-app/index.js` → imagen `generic-app:2.1`.

Segundo *listener* en **`127.0.0.1:8082`**: no pasa por Envoy (las órdenes no escriben filas de
traza) y ni el Service ni el Ingress lo publican. Solo se alcanza con `kubectl exec` dentro del pod.

| ruta | efecto |
|---|---|
| `GET /perillas` | valores actuales, iniciales (manifiesto) e historial |
| `POST /perillas` `{campana, evento, cambios:[{perilla, valor, destino?}]}` | aplica **todo o nada** |
| `POST /restaurar` | vuelve al manifiesto |

Perillas: `carga.media`, `carga.sigma`, `umbral.en_vuelo`, `umbral.deadline_ms`,
`memoria.residente_mb`, `red.resp_bytes_media`, `politica_dependencia`, `arista.timeout_ms`,
`arista.probability`. `umbral.cpu` se rechaza con la alternativa (es del cgroup: Chaos Mesh o
manifiesto).

**Probado en local:**
- Latencia 22 ms → 170 ms con `carga.media` ×10 → 16 ms al restaurar.
- Una orden con una perilla inválida se deshace entera.
- El puerto público responde 404 a `/perillas`.

### 3.2 Ejecutor — `banco-v2/tools/campanas/ejecutar-campana.py`

Por cada evento, en este orden:
1. Escribe en **`banco.campanas`** lo que va a pasar (`en-curso`).
2. Lo realiza con su actuador:
   - `endpoint-admin`: rampa en pasos de 30 s y restauración al terminar.
   - `chaos-mesh`: CRD con `duration`, borrado al terminar.
3. Reescribe la fila con el fin real (`hecho`/`fallido`) y crea la **anotación en Grafana** (base del
   tablero 6.2).

Los eventos con etiqueta `normal` no se inyectan: son el control negativo. Ante un error o Ctrl-C, borra
los CRD y restaura las perillas, salvo las de `configuration-drift`. `--dry-run` imprime la secuencia sin
tocar el banco.

| mecanismo | CRD |
|---|---|
| `saturacion`, `fail-slow` | `StressChaos` cpu, `load = 100 × intensidad`, contenedor `core` |
| `presion-memoria` | `StressChaos` memory |
| `latencia-red` *(nuevo)* | `NetworkChaos` delay |
| `perdida-red` *(nuevo)* | `NetworkChaos` loss |
| `caida` | `PodChaos` pod-failure |

El vocabulario cerrado del esquema no tenía **ningún fallo de red** (capa L1 de Fase 4): se añadieron
`latencia-red` y `perdida-red` al esquema y al validador. Autotest: 10/10.

### 3.3 Las tres primeras campañas (`banco-v2/tools/campanas/campanas/`)

Todas empiezan con un **control negativo** del mismo largo sobre el mismo objetivo.

| campaña | arq | qué inyecta | por qué ese objetivo | firma esperada |
|---|---|---|---|---|
| `c-010-b-contencion-inventory` | b | `StressChaos` CPU 80 % en el core de `inventory-api`, 600 s | nodo con error propio **nulo** en la línea base | latencia y dispersión de `inventory` y de `edge` suben; la tasa de error apenas se mueve |
| `c-011-a-latencia-auth` | a | 250 ± 60 ms de red en `auth-api`, 600 s | hoja de la cadena; retardo por debajo de todos los plazos | *timing fault* puro `[Avizienis-2004]`: latencia ↑ en `auth` y en `payments`, error **plano** |
| `c-012-b-fail-slow-ledger` | b | rampa `carga.media` ×4 en 900 s + meseta 600 s en `ledger-api` (actuador T-216) | nodo de *fan-in* | *fail-slow* gradual `[Gunawi-2018]`: se mide **cuánto tarda** cada detector |

Duración de cada meseta: 600 s de reloj = 4 h simuladas, suficiente para que dos ventanas de 300 s
caigan enteras dentro.

---

## 4. Control del host (E-30) y recalibración de `payments-api` (T-214)

### 4.1 `banco-metrics` con modo k3s

`--modo auto|k8s|docker`. El modo k8s produce la misma estructura que el de Docker, así que los
veredictos no cambian. Añadidos:
- **Coinquilinos del host** (E-24): procesos fuera del banco con más de 300 MB.
- **OOM solo si es reciente** (menos de 1 h). Uno de hace 9 días no explica un hueco de la ventana
  actual.

**Medido con él a las 03:40 UTC:**
- 39/39 contenedores corriendo; brokers al 72–76 % de su límite.
- **`llama-server` activo: 5,1 GiB RAM + 2,9 GiB swap.**
- **PSI de CPU al 32 %:** hay contención real en el host, ajena al banco.

Recomendación: no ejecutar campañas mientras `llama-server` esté activo, o registrarlo como covariable.

### 4.2 Anidamiento de plazos y `payments-api`

Al revisar el E-21 apareció la causa general: **las 7 aristas de A y B tenían el timeout del llamador
por debajo del deadline del llamado**. Es la inversión de D-2.3: el llamador abortaba antes de que el
llamado fallara por su cuenta, y el fallo quedaba como `status 0` sin causa.

Regla nueva, comprobada por `manifiesto-a-values.py` y `verificar-e2e.sh §12`: **en la línea base,
para toda arista u→v, deadline(v) < timeout(u→v) < deadline(u)** (margen 500 ms). Un llamador
impaciente pasa a ser un fallo inyectado (`timeout-arista`), no el estado normal.

| arq | nodo o arista | antes | ahora |
|---|---|---|---|
| a | `auth-api` deadline | 4000 | 2000 |
| a | `payments → auth` timeout | 2000 | 2500 |
| a | `payments-api` deadline | 3000 | 3000 |
| a | `orders → payments` timeout | 2500 | 3500 |
| a | `orders-api` deadline | 4000 | 4000 |
| a | `catalog → orders` timeout | 3000 | 4500 |
| a | `catalog-api` deadline | 4000 | 5000 |
| a | **`payments-api` carga** | **6,0 ± 1,5** | **5,0 ± 1,25** |
| b | `ledger-api` deadline | 4000 | 1500 |
| b | `inventory/pricing → ledger` timeout | 2000 | 2000 |
| b | `inventory-api` deadline | 4000 | 2500 |
| b | `edge → inventory` timeout | 1500 | 3000 |
| b | `pricing-api` deadline | 3500 | 3500 |
| b | `edge → pricing` timeout | 3000 | 4000 |
| b | `edge-api` deadline | 4000 | 4500 |

Los deadlines de las hojas bajan, pero siguen 20–40 veces por encima de su p99 (`auth` 35 ms,
`ledger` 79 ms): en la línea base no se disparan.

**Pendiente de medición** tras el despliegue, en un pico laborable (11–13 h simuladas; ocurre cada hora
de reloj de lunes a viernes simulados). El objetivo es que el error propio de `payments-api` quede entre
0,5 % y 2 % y aparezca como `deadline`/`shed` atribuido, no como `status 0`.

---

## 5. Frontera del corpus

El despliegue de §6 abre la **tercera frontera**. Cambian a la vez:
- los plazos de las 7 aristas y la carga de `payments-api`;
- el pool por arquitectura, el volumen nocturno (al menos una persona por arquitectura) y la
  variabilidad declarada.

Se agrupan a propósito en **un solo** despliegue (lección 4 de `ESTADO-ACTUAL §8`). Ningún dataset
debe cruzar el instante de ese despliegue; anotarlo en `ESTADO-ACTUAL §1` al hacerlo.

---

## 6. Procedimiento de despliegue (lo ejecuta el usuario)

```bash
cd ~/TrabajoGrado/Distributed-Monitoring

# 0. Antes: estado del host (¿llama-server activo?)
banco-v2/tools/banco-metrics/banco_metrics.py snapshot

# 1. Importar las imagenes 2.1 al containerd de k3s (requiere sudo)
sudo banco-v2/k8s/scripts/importar-imagenes.sh generic-app:2.1 mock-traffic-generator:2.1

# 2. Desplegar: piso global (generador 2.1) + A y B (plazos, carga, generic-app 2.1, aislamiento).
#    Abre la frontera del corpus: anotar la hora.
date -u; banco-v2/k8s/scripts/desplegar.sh

# 3. Verificar (incluye la seccion 12 nueva: aislamiento, cruce bloqueado, plazos,
#    actuador, banco.reloj, banco-metrics)
banco-v2/k8s/scripts/verificar-e2e.sh

# 4. Si la ingesta de una arquitectura se corta tras aplicar el aislamiento, retirar
#    SOLO sus politicas (efecto inmediato, sin tocar pods ni imagenes) y avisar:
#    kubectl delete networkpolicy -n arq-b -l kind=aislamiento
#    (el siguiente desplegar.sh las vuelve a crear; para desactivarlas de forma
#     permanente: aislamiento.enabled=false en values.yaml)

# 5. Campanas: simulacro, y ejecucion en fase activa laborable del ciclo
banco-v2/tools/campanas/ejecutar-campana.py banco-v2/tools/campanas/campanas/c-011-a-latencia-auth.json --dry-run
banco-v2/tools/campanas/ejecutar-campana.py banco-v2/tools/campanas/campanas/c-011-a-latencia-auth.json
```

Orden recomendado de las campañas: `c-011` (A, red), `c-010` (B, CPU) y `c-012` (B, actuador nativo),
cada una empezando al inicio de un tramo laborable. Entre campañas sobre la misma arquitectura, dejar al
menos 1 h de reloj (un día simulado) de línea base limpia.
