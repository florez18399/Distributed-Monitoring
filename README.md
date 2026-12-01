# Distributed-Monitoring — banco experimental v2

Banco de experimentación para una tesis sobre **detección de anomalías en series temporales
de sistemas distribuidos**. El banco despliega arquitecturas de microservicios declaradas en
JSON, las somete a tráfico sintético con ciclo diario, y captura cada salto de cada
transacción como una fila de traza. Esas trazas son la materia prima de los datasets con los
que se comparan cuatro modelos de detección (USAD, OmniAnomaly, GDN, TranAD).

El objeto de estudio no es el software del banco: es **la serie temporal que produce**.

---

## 1. Las dos versiones

Este repositorio contiene dos bancos. No son alternativas: el v2 sucede al v1 y el v1 se
conserva porque los artefactos de la Fase 1 lo describen y deben poder reproducirse.

| | `banco-v1/` | `banco-v2/` |
|---|---|---|
| Orquestación | Docker Compose | Kubernetes (k3s) + Helm |
| Topología | 3 zonas × 4 apps, fija | N arquitecturas declaradas, arbitrarias |
| Capa de datos | HDFS + Hive + Trino + Spark | ClickHouse |
| Comportamiento | `SCENARIO` + `setTimeout` | trabajo real de CPU/memoria/red |
| Estado | **congelado** — no se mantiene | **activo** |

`banco-v1/` está congelado a propósito. Sus imágenes conservan defectos conocidos (manejo de
SIGTERM) y su capa de datos consumía 3 910 Mi para gestionar 29,8 MB de datos — la razón de
134 : 1 que motivó la migración. Se conserva como referencia reproducible, no como banco
utilizable.

`docs/` es común a las dos: el plan de trabajo, sus artefactos y su bitácora.

```
banco-v1/          congelado — Compose, HDFS/Hive/Trino/Spark
banco-v2/          activo
  apps/generic-app/    el motor de comportamiento (Node)
  trafico/             generador de tráfico (Python)
  k8s/
    arquitecturas/     manifiestos declarativos: arq-a.json, arq-b.json
    charts/            chart de Helm parametrizado por manifiesto
    base/              piso global: gateway, Kafka, ClickHouse, Grafana
    paneles/           dashboards de Fase 6 (generados, no editados a mano)
    scripts/           desplegar · destruir · verificar-e2e · importar-imagenes · preparar-host
  tools/
    banco-metrics/     instrumentación del host y modelo de capacidad
    ventaneo/          Fase 5: traza -> serie temporal (catálogo + job)
    paneles/           Fase 6: generador de los dashboards
    campanas/          Fase 2/4: esquema de campaña de fallos + validador (T-210)
  capa-datos/          bakeoff de motores de almacenamiento (histórico)
docs/plan-trabajo/ el plan, 8 fases, con bitácora y artefactos
```

---

## 2. Cómo funciona

### La cadena

```
generador ──► nginx ──► Envoy (sidecar) ──► generic-app ──► Envoy ──► ...
                                │                              │
                                └── access.log JSON ──► Fluent Bit ──► Kafka
                                                                        │
                                       Grafana ◄── ClickHouse ◄── vista materializada
```

Cada salto escribe **una fila**. Una transacción que atraviesa cuatro servicios produce
cuatro filas con el mismo `id_transaccion`. Ese cociente —*saltos por transacción*— es una
propiedad de la topología y forma parte del vector de complejidad.

### Una arquitectura se declara, no se programa

```json
{
  "id": "b", "nodos": [
    { "nombre": "edge-api", "tipo": "stateless-service", "entrada": 1.0,
      "carga":   { "media": 0.9, "sigma": 0.22 },
      "umbral":  { "cpu": "200m", "en_vuelo": 25, "deadline_ms": 4000 },
      "memoria": { "residente_mb": 8, "toque_kb_media": 64, "toque_kb_sigma": 16 },
      "red":     { "resp_bytes_media": 380, "resp_bytes_sigma": 90 },
      "politica_dependencia": "parcial",
      "downstream": [ { "target": "pricing-api", "probabilidad": 1.0, "timeout_ms": 3000 } ] }
  ]
}
```

`manifiesto-a-values.py` traduce eso a `values.yaml`; Helm despliega el namespace completo.
Añadir una arquitectura es escribir un JSON, no tocar código.

### El comportamiento emerge, no se configura

Un nodo **no declara latencia ni tasa de error**. Declara cuánto recurso consume una petición
—un peso de carga adimensional, muestreado de una normal— y cuáles son sus umbrales. La
latencia y el error son *consecuencia* de ese trabajo real contra esos umbrales.

Es un requisito explícito del diseño (Fase 4 §0): las fallas se generan a partir de
comportamientos parametrizables de CPU, memoria, I/O y red, no como estado uniforme de un
componente. Por eso `SCENARIO`, `ERROR_RATE` y `LATENCY_BASE` **no existen** en el v2; el
traductor de manifiestos rechaza `scenario` con un error explícito.

Seis mecanismos producen error:

| | mecanismo | señal observable | `causa_error` |
|---|---|---|---|
| A | shedding por saturación | `503` + cabecera `X-Shed` | `shed` |
| B | timeout por arista | el llamador ve fallar la dependencia | (en el llamador) |
| C | deadline propio de la petición | `503` con `transcurrido_ms` | `deadline` |
| D | política de propagación | `estricta` → 503 · `parcial` → **200 degradado** | `dependencia` · `degradado` |
| E | residente de memoria | presión contra `limits.memory` | — |
| — | 4xx del cliente | peticiones malformadas del generador | — |

Los tres primeros producen **el mismo código de estado**. La columna `causa_error` —19ª de
`banco.trazas`, añadida el 2026-09-09— es lo único que los separa: sin ella, saturación,
lentitud propia y propagación son el mismo dato, y el *ground truth* de Fase 4 es ambiguo.

El mecanismo D es el más interesante para la tesis: un servicio con política `parcial` cuya
dependencia falla responde **200 OK con un cuerpo pequeño**. El código de estado no delata
nada. Es una *falla gris* real, y es la clase de anomalía que separa a los modelos.

### El ciclo diario

### El ciclo diario y el semanal

`TIME_ACCELERATION=150` — 150 s de reloj por hora simulada: **un día simulado dura 1 h y una
semana 7 h**. El volumen recorre dos órdenes de magnitud entre el valle y el pico, y la tasa de
error sube y baja con él: nace de la cola de la distribución de carga chocando contra el umbral,
no de una constante.

```
  20:15    84 filas   0 %      p95  195 ms   ← madrugada
  21:00  6 418        0,81 %        1 179    ← pico
  22:10   102         0 %            216     ← noche
```

El reloj **no envuelve en 24 h**: se descompone en `(día_de_la_semana, hora)`. El fin de semana
no es el laborable escalado — tiene curva propia, arranca más tarde, pierde el pico de mediodía
de oficina y su máximo se desplaza a las 18 h, al 60 % del nivel laborable. El cambio de
**forma** es deliberado: un factor multiplicativo por día solo cambia el nivel, y es el cambio de
forma lo que separa a los modelos. Un detector que aprenda solo el ciclo diario debe fallar el
sábado — la clase de falso positivo estacional que la tesis quiere distinguir de una anomalía
real.

---

## 3. Puesta en marcha

Requiere k3s corriendo, Helm y las imágenes propias construidas en Docker.

```bash
# 0. ajustes del host (inotify). Una vez, persistente.
sudo banco-v2/k8s/scripts/preparar-host.sh

# 1. construir las imágenes propias
docker build -t generic-app:2.0            banco-v2/apps/generic-app
docker build -t mock-traffic-generator:2.0 banco-v2/trafico

# 2. importarlas al almacén de containerd de k3s (requiere root)
sudo banco-v2/k8s/scripts/importar-imagenes.sh generic-app:2.0 mock-traffic-generator:2.0

# 3. desplegar piso global + arquitecturas
banco-v2/k8s/scripts/desplegar.sh a b

# 4. verificar de punta a punta
banco-v2/k8s/scripts/verificar-e2e.sh        # 73 comprobaciones, 0 fallos

# destruir
banco-v2/k8s/scripts/destruir.sh
```

El paso 2 hay que **repetirlo cada vez que se reconstruye una imagen propia**: `docker build`
escribe en el almacén de Docker, y k3s usa el suyo. Sin reimportar y reiniciar los pods, el
cambio de código no llega nunca al clúster — y no da ningún error.

`desplegar.sh` comprueba el presupuesto de RAM **antes** de desplegar y aborta si no cabe. El
`values-<id>.yaml` se regenera desde el manifiesto en cada despliegue: el manifiesto es la
fuente, el values un artefacto derivado que no se edita a mano.

### Consultar

```bash
kubectl exec -n banco-base deploy/clickhouse -- clickhouse-client -q \
  "SELECT zona, count(), round(count()/uniqExact(id_transaccion),3) AS saltos
   FROM banco.trazas GROUP BY zona"
```

Tres tablas: `banco.trazas` (una fila por salto), `banco.series` (salida del ventaneo de
Fase 5) y `banco.datasets` (catálogo de datasets versionados).

### Generar una serie temporal

```bash
banco-v2/tools/ventaneo/ventanear.py \
    --zona b --granularidad C --ventana 300 --stride 150 \
    --desde '2026-09-11 01:35:00' --hasta '2026-09-11 08:35:00'   # 1 semana simulada, corpus limpio
```

Tres ejes, tres parámetros, ninguno cableado: `--granularidad` (A por servicio · B por endpoint ·
C por arista), `--estadisticos` (20 en el catálogo, cada uno trazado al mecanismo de Fase 4 que
lo justifica) y `--ventana/--stride`. Escribe formato largo en `banco.series`, registra el
dataset en `banco.datasets` e imprime la **adecuación de muestreo** sin que se la pida — un
dataset cuyo p05 de filas por ventana es 1 se ve exactamente igual que uno bueno hasta que
alguien calcula una curtosis sobre una muestra de tamaño uno.

### Declarar una campaña de fallos

```bash
banco-v2/tools/campanas/validar-campana.py --linea-tiempo campana.json
banco-v2/tools/campanas/validar-campana.py --autotest      # 10 casos, 7 negativos
```

Una campaña **no es una configuración: es una declaración de *ground truth***. Del mismo
fichero salen las órdenes que un actuador aplica y las etiquetas con que Fase 5 marca sus
ventanas — si la etiqueta se escribiera aparte, nada garantizaría que describe lo que de
verdad pasó.

El validador comprueba dos cosas que el JSON Schema no puede: que el objetivo exista **en esa
arquitectura** y que el mecanismo, la perilla y el actuador sean compatibles entre sí. Y una
puramente metodológica — **el solape está permitido** (escenarios mixtos son el objetivo) pero
**dos etiquetas distintas sobre el mismo objetivo al mismo tiempo no**, porque entonces la
ventana común no tiene *ground truth*.

`--linea-tiempo` imprime el plan resuelto **en las dos bases de tiempo**, de reloj y simulada.
Hace falta: con `TIME_ACCELERATION` un `start_s: 300` son 5 minutos de reloj o 2 horas
simuladas según cómo se lea.

> Ejecutarla todavía no es posible: falta el actuador (T-216). El validador lo dice en cada
> corrida en vez de fallar al desplegar.

### Ver una arquitectura

**`http://localhost/grafana/`** → admin/admin → carpeta **Banco** →
*6.1 · Vista general por arquitectura* (el banco en vivo),
*6.5 · Explorador de estadísticos* (cualquier estadístico del catálogo, con ventana W y solape
elegibles y comparación con el periodo simulado anterior) o
*6.3 · Series de Fase 5* (los datasets que consumirán los modelos — son cosas
distintas, ver `BITÁCORA §24.4` en `docs/plan-trabajo/`). Desde otra máquina de la red local,
`http://192.168.40.100/grafana/`.

No hace falta levantar nada: Traefik viene con k3s y publica los puertos 80/443 del
host. El `/grafana/` final **sí** hace falta — Grafana corre con
`serve_from_sub_path` porque en el diseño vive detrás del gateway, así que la raíz
no es suya.

**Lo único publicado es Grafana.** El Ingress apunta a `monitoring-grafana` y a nada
más; `/arq-a/` y `/arq-b/` devuelven 404 desde fuera. No es prudencia genérica:
cualquier petición que llegue a un Envoy **escribe una fila en `banco.trazas`**, así
que una puerta de más no sería un problema de seguridad sino contaminación del
corpus, del tipo que no deja constancia. `verificar-e2e.sh` lo comprueba en las dos
direcciones. El generador de tráfico tiene que seguir siendo la única fuente.

Si Traefik o el Ingress fallan, queda el túnel como plan B — no depende de ninguno
de los dos:

```bash
banco-v2/k8s/scripts/abrir-grafana.sh        # :13000, Ctrl-C para cerrar
```

---

## 4. Estado medido

Verificado el **2026-09-26**, tras el despliegue `2.1`. `verificar-e2e.sh`: **73 comprobaciones, 0 fallos**.

| | |
|---|---|
| Arquitecturas | 2 (A cadena lineal, B fan-out/fan-in con estado compartido), **aisladas**: `NetworkPolicy` + cuota por arquitectura, cruce bloqueado en ambos sentidos |
| Motor | trabajo real; plazos **anidados** (deadline del llamado < timeout del llamador < deadline del llamador) en las 7 aristas |
| Línea base | **variabilidad declarada** (ruido suave, factor por día, días atípicos, ciclo estacional), determinista por semilla y registrada en `banco.reloj` |
| Actuador de campañas | `127.0.0.1:8082` en cada nodo, fuera de Envoy: aplica, restaura y rechaza lo que no es suyo |
| Campañas | lenguaje, validador, ejecutor y 3 campañas listas — **ninguna ejecutada todavía** |
| Corpus | régimen vigente desde el 2026-09-26 03:05; lo anterior (13,5 M filas, 756 MiB) **marcado para purga** con `k8s/scripts/purgar-corpus.sh` |
| Tableros | **6.1** vista general · **6.3** inspector de datasets · **6.5** explorador de estadísticos |
| Host | `llama-server` ajeno al banco consume CPU: medir con `tools/banco-metrics/banco_metrics.py snapshot` antes de calibrar o inyectar |

Avance por fase (derivado de los checklists con `docs/plan-trabajo/contar-avance.py`, 2026-09-26):
F1 100 % · F2 69 % · F3 64 % · F4 20 % · F5 54 % · F6 65 % · F7 0 % · F8 0 %. Los dos techos reales
son **2 arquitecturas de 4** y **0 anomalías inyectadas**.

### Versiones fijadas

Ninguna imagen desplegada lleva etiqueta flotante, y `verificar-e2e.sh` lo vigila.

`k3s v1.36.2` · `Helm v3.21.4` · `ClickHouse 25.8` · `Chaos Mesh 2.8.4` ·
`apache/kafka:4.3.1` · `redis:7.4.11-alpine` · `nginx:1.31.4-alpine` · `Grafana 13.0.2` ·
`Envoy 1.35.3` · `Node 18`

---

## 5. Dónde seguir

El estado exacto de ejecución vive en **`docs/plan-trabajo/ESTADO-ACTUAL.md`**. La evaluación
por fase y lo que falta en cada una está en **`docs/plan-trabajo/14-evaluacion-por-fase.md`**.
Las decisiones abiertas, los errores conocidos y las mejoras propuestas, en
**`docs/plan-trabajo/15-registro-abierto.md`**.

Lo siguiente, en orden: purgar el corpus anterior al 2026-09-26; medir el primer pico laborable
(calibración de `payments-api`); correr las tres campañas; y después el tablero 6.2 sobre el *ground
truth*, las arquitecturas C y D, y Prometheus. Detalle en `ESTADO-ACTUAL.md §4`.

---

## 6. Restricción de proceso

**No se hace `git commit` salvo petición explícita.** El historial de este repositorio es
parte del registro de la tesis y no se escribe por iniciativa de un agente.
