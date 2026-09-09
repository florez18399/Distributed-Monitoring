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
    scripts/           desplegar · destruir · verificar-e2e · importar-imagenes
  tools/banco-metrics/ instrumentación del host y modelo de capacidad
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

| | mecanismo | señal observable |
|---|---|---|
| A | shedding por saturación | `503` + cabecera `X-Shed` |
| B | timeout por arista | el llamador ve fallar la dependencia |
| C | deadline propio de la petición | `503` con `transcurrido_ms` |
| D | política de propagación | `estricta` → 503 · `parcial` → **200 degradado** |
| E | residente de memoria | presión contra `limits.memory` |
| — | 4xx del cliente | peticiones malformadas del generador |

El mecanismo D es el más interesante para la tesis: un servicio con política `parcial` cuya
dependencia falla responde **200 OK con un cuerpo pequeño**. El código de estado no delata
nada. Es una *falla gris* real, y es la clase de anomalía que separa a los modelos.

### El ciclo diario

`TIME_ACCELERATION=300` — 300 s de reloj por hora simulada, así que **un día simulado dura
2 h**. El volumen recorre dos órdenes de magnitud entre el valle y el pico, y la tasa de error
sube y baja con él: nace de la cola de la distribución de carga chocando contra el umbral, no
de una constante.

```
  20:15    84 filas   0 %      p95  195 ms   ← madrugada
  21:00  6 418        0,81 %        1 179    ← pico
  22:10   102         0 %            216     ← noche
```

**No hay ciclo semanal todavía** (`DAILY_CURVE` es `% 24`). Es la tarea T-213 y bloquea las
escalas «jornada» y «semana» del ventaneo de Fase 5.

---

## 3. Puesta en marcha

Requiere k3s corriendo, Helm y las imágenes propias construidas en Docker.

```bash
# 1. construir las imágenes propias
docker build -t generic-app:2.0            banco-v2/apps/generic-app
docker build -t mock-traffic-generator:2.0 banco-v2/trafico

# 2. importarlas al almacén de containerd de k3s (requiere root)
sudo banco-v2/k8s/scripts/importar-imagenes.sh generic-app:2.0 mock-traffic-generator:2.0

# 3. desplegar piso global + arquitecturas
banco-v2/k8s/scripts/desplegar.sh a b

# 4. verificar de punta a punta
banco-v2/k8s/scripts/verificar-e2e.sh        # 39 comprobaciones

# destruir
banco-v2/k8s/scripts/destruir.sh
```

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

---

## 4. Estado medido

Verificado el 2026-09-09 sobre 3 días de captura continua sin intervención.

| | |
|---|---|
| Comprobaciones de punta a punta | **39 OK, 0 fallos** |
| Corpus | 2 565 153 filas · 3 días continuos |
| Ritmo | **~810 000 filas/día** · ~284 000 transacciones/día |
| Arquitecturas desplegadas | 2 (A cadena lineal, B fan-out/fan-in con estado compartido) |
| Saltos/transacción | a = **1,73** (predicho 1,736) · b = **3,96** (predicho 4,000) |
| Tasa de error | 0 % en el valle → **0,81 %** en el pico |
| Pods | 28 Running · 0 reinicios en la malla |
| Host | CPU 24 % · memoria 61 % de 15 GiB |

El error del modelo analítico de saltos frente a lo medido es de **−0,3 % y −0,9 %** sobre
medio millón de transacciones: la topología declarada predice la serie que produce.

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

Tres cosas hay que cerrar **antes** de la captura definitiva, porque las tres cambian la forma
de lo que se captura:

1. **T-038** — repartir la presión. Hoy un solo nodo (`pricing-api`) concentra toda la señal
   de error y los otros siete tienen cero.
2. **T-213** — el ciclo semanal, que hoy no existe.
3. **Cardinalidad de `endpoint`** — 9 196 de 9 212 valores distintos son paths malformados
   irrepetibles. Rompe la granularidad por endpoint de Fase 5.

---

## 6. Restricción de proceso

**No se hace `git commit` salvo petición explícita.** El historial de este repositorio es
parte del registro de la tesis y no se escribe por iniciativa de un agente.
