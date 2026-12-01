# Fase 6 — Paneles Grafana para Arquitecturas Simuladas y Series Temporales

**Versión del plan:** 0.43.0 · **Última edición:** 2026-11-14
**Corresponde a:** `PlanTrabajo.txt` punto 6

## Objetivo

Ampliar el contenedor Grafana ya desplegado (`monitoring/`) de un dashboard operativo mínimo a un conjunto de paneles que sirvan a **cuatro audiencias distintas**: operación del banco, verificación de ground truth de fallos inyectados, inspección de las series temporales construidas (Fase 5), y comparación post-hoc de resultados de los modelos (Fase 7).

> **Actualización 2026-09-09 — el 6.1 existe y está provisionado.**
>
> `banco-v2/tools/paneles/generar-paneles.py` genera `k8s/paneles/6.1-vista-general.json`;
> `desplegar.sh` lo empaqueta en el ConfigMap `grafana-paneles` y Grafana lo monta en **solo
> lectura** (`allowUiUpdates: false`). El JSON se **escribe**, no se exporta de la UI: un
> dashboard editado en el navegador vive solo en el PVC y no es reproducible — la misma lección
> de T-031 con `:latest`. El selector de arquitectura se puebla de
> `SELECT DISTINCT zona FROM banco.trazas`, así que desplegar una arquitectura nueva la hace
> aparecer sola. Las consultas se verificaron **por `/api/ds/query`**, no por inspección visual.
>
> El diagnóstico de abajo describe el dashboard del banco **v1** y se conserva como histórico.

## Diagnóstico actual *(reescrito 2026-10-24)*

**Punto de partida (v1, 2026-08-15):** `main-dashboard.json` tenía **2 paneles funcionales** —un
*gauge* de memoria de Redis y una tabla de trazas— sin anotaciones de eventos, sin series de
estadísticos agregados, sin vista comparativa entre arquitecturas y sin *ground truth* superpuesto.
Y, sin que se supiera, la fase estaba **bloqueada**: el fichero de provisión de *datasources* existía
desde el v1 pero **nunca se migró a Kubernetes**, así que Grafana llevaba todo el proyecto sin
ninguna fuente de datos configurada (cerrado con T-034).

**Hoy:** un solo *datasource*, **ClickHouse**, y tres tableros provisionados desde
`banco-v2/tools/paneles/generar-paneles.py` — **6.1** vista general, **6.3** inspector de datasets y
**6.5** explorador de estadísticos. **Trino, el *gauge* de Redis y el «filtro de partición común» de
seis líneas ya no existen**: `$__timeFilter(event_timestamp)` basta y el motor hace el *pruning*,
desde el 2026-08-27 también por zona. Los percentiles dejaron de ser un riesgo —`quantileExact` sobre
500 000 filas tarda ~120 ms, y son **exactos**, lo que descartó a OpenSearch— y Redis se conserva
solo como implementación del `kind: cache` de Fase 3 §3.2, no como parte de la ruta de trazas.

**Lo único que ningún *datasource* del banco cubre** es la saturación real de CPU/memoria **por pod**,
que ninguna traza contiene: ahí haría falta Prometheus + `kube-state-metrics`, y es justo el recurso
que Chaos Mesh satura en Fase 4 L2. Sigue como candidato, no como requisito (D-F: Prometheus entra,
sin desplegar).

Historia completa de las cuatro capas de corrección: `historico/fase6-diagnostico-2026-08-15-a-2026-08-27.md`.

## Marco conceptual aplicable

`[Beyer-2016-SRE]` (golden signals: latencia, tráfico, errores, saturación, como estructura para el dashboard operativo), `[Grafana-Annotations]` (mecanismo técnico para superponer ground truth).

**Precisión de secuenciación (seguimiento 2026-08-21):** el usuario confirmó que la prioridad inmediata es el banco experimental robusto y parametrizable (Fases 1-3), y que el alcance de esta fase — igual que el de Fase 4 — se refina experimentalmente conforme avance esa base, no se cierra ahora. El diseño de 4 dashboards de más abajo sigue siendo el punto de partida, pero 6.3/6.4 en particular no deben tratarse como comprometidos hasta que Fase 5/7 tengan avance real.

## Diseño propuesto: 4 dashboards, no una ampliación monolítica del actual

### 6.1 Dashboard operativo (extensión del actual)
Por zona/arquitectura: los 4 *golden signals* (`[Beyer-2016-SRE]`) — tráfico (requests/s desde `banco.trazas`), errores (tasa de `status_response >= 500` y `4xx` por separado), latencia (p50/p95/p99, no solo promedio — necesario para que heavy-tail de Fase 4 sea visible), saturación (si Fase 4 L2 expone métricas de cgroups, incorporarlas). Mantiene y reemplaza el *gauge* de memoria Redis actual dentro de un panel de saturación más completo, en vez de descartarlo.

### 6.2 Dashboard de ground truth de fallos (nuevo)
El aporte de mayor valor de esta fase: usar la **Annotations API de Grafana** (`[Grafana-Annotations]`) para marcar automáticamente, sobre los paneles de latencia/error del 6.1, las ventanas exactas en que una campaña de fallos (Fase 2 §2.4) estuvo activa por servicio — con color/etiqueta por `fault_type` (catálogo cerrado de Fase 4 §3). Esto convierte a Grafana en la herramienta de **verificación visual de ground truth**, no solo de monitoreo: un evaluador puede confirmar a simple vista que el síntoma esperado (ej. p99 sube, p50 estable, para heavy-tail) efectivamente ocurrió durante la ventana anotada, antes de confiar el dato a un modelo.

### 6.3 Dashboard de series temporales / features (nuevo)

> **Desbloqueado el 2026-08-27 (T-CD6): la fuente es `banco.series`, en el mismo ClickHouse.** Este panel era el único consumidor de la capa B que necesitaba SQL, y era también el argumento que decidió la pregunta. La consulta pivota el formato largo a matriz plana:
>
> ```sql
> SELECT ventana_ini, entidad, estadistico, valor
> FROM banco.series
> WHERE dataset_id = '$dataset' AND zona = '$zona' AND granularidad = 'A'
>   AND $__timeFilter(ventana_ini)
> ```
>
> Las variables de plantilla `$dataset` y `$zona` se pueblan desde `banco.datasets`, así que el selector del dashboard **es** el catálogo de datasets — no una lista escrita a mano que se desincroniza.

Visualización directa de las columnas producidas por Fase 5 (Estructura 1: matriz plana) — una serie por estadístico relevante (nivel, dispersión, forma, calidad) por servicio/endpoint, con capacidad de comparar la misma ventana entre arquitecturas piloto (Fase 3). Este dashboard es el puente entre "lo que el pipeline capturó" y "lo que el modelo va a ver", y sirve para detectar errores de la ETL de Fase 5 antes de entrenar nada.

### 6.5 Explorador de estadísticos *(nuevo 2026-09-15, implementado)*
Cubre el hueco entre 6.1 (agrega por `$__interval`, así que el ancho del estadístico cambia con el zoom) y 6.3 (solo ve lo ya materializado). Calcula en vivo sobre `banco.trazas` **cualquiera de los estadísticos del catálogo de Fase 5** con la **misma expresión SQL** que `ventanear.py`, con ventana W y solape como variables del tablero, granularidad A/B/C, un gráfico por estadístico elegido y superposición del día o la semana simulada anterior. Diseño, verificación y límites: `artefactos-fase5/inventario-series-temporales.md §5`.

### 6.4 Dashboard comparativo de modelos (post-hoc, alimentado por Fase 7)
Panel de resultados: score de anomalía de cada uno de los 4 modelos superpuesto sobre la ventana real con ground truth anotado (reutilizando el mecanismo de 6.2), más una tabla resumen de métricas por modelo × tipo de fallo × arquitectura (los 3 ejes de comparación de `PlanTrabajo.txt` punto 3). Este dashboard depende de que Fase 7 produzca resultados — se construye al final, pero su diseño de datos (qué tabla/formato esperar) debe decidirse en esta fase para que Fase 7 sepa en qué formato exportar sus resultados.

## Checklist

- [x] ~~Confirmar que los datasources actuales bastan para 6.1-6.3~~ ✅ **2026-08-27: uno solo basta.** ClickHouse cubre 6.1 (trazas), 6.2 (ventanas de fallo) y 6.3 (`banco.series`, T-CD6). Trino y Redis dejan de ser fuentes del panel. **Sigue abierto solo el caso de saturación real de CPU/memoria por pod en 6.1**, que ninguna traza contiene: ahí sí haría falta Prometheus/`kube-state-metrics`, y la decisión se toma con Fase 4 (T-011), que es quien produce esa saturación.
- [~] Decidir si 6.4 requiere una tabla propia para los resultados de Fase 7. **Decidido por el usuario 2026-09-09 (D-J): sí, `banco.resultados` en el mismo motor.** Se crea cuando Fase 7 produzca el primer resultado. **Recomendado: `banco.resultados` en el mismo motor**, por el mismo argumento que cerró T-CD6 — el coste marginal es cero y evita un cuarto formato de intercambio.
- [x] ~~Implementar 6.1: percentiles de latencia (p50/p95/p99)~~ ✅ **2026-09-09.** Panel «Latencia — p50 / p95 / p99» con `quantileExact` (exacto, no aproximado). Los tres juntos a propósito: la línea base de este banco **ya es bimodal** en operación normal —el *shedding* produce p50 ~100 ms y p95 ~1 500 ms—, así que mirar la media esconde justo el fenómeno que se quiere medir.
- [x] ~~Implementar 6.1: separar tasa de error 5xx vs. 4xx~~ ✅ **2026-09-09**, y con un panel más que el checklist no pedía porque no era posible: **«Causa del error»**, apilado por mecanismo (`shed` · `deadline` · `dependencia` · `degradado` · `interno`). Lo habilita la columna `causa_error` (E-2): hasta hoy los tres `503` del motor eran el mismo dato. Y un cuarto panel, **«Falla gris»**, que sigue el p05 del tamaño de respuesta — el mecanismo D responde **200**, así que por definición no aparece en ninguna tasa de error.
- [x] ~~Implementar 6.5: explorador de estadísticos~~ ✅ **2026-09-15, verificado el 2026-09-26.** `banco-6-5-explorador`: ventana W y solape como variables, los 20 estadísticos del catálogo con la misma expresión SQL que `ventanear.py`, granularidad A/B/C y comparación con el día o la semana simulada anterior. No estaba en el checklist original porque el hueco que cubre (el ancho del estadístico cambiaba con el zoom) se descubrió midiendo.
- [x] ~~Diseñar el mecanismo de creación automática de anotaciones~~ ✅ **2026-10-11, verificado contra Grafana.** Resuelto por la primera vía: `tools/campanas/ejecutar-campana.py` llama a la Annotations API al iniciar y al terminar cada evento, con etiquetas `[campana, zona, etiqueta, mecanismo]`. No se infiere post-hoc. El piloto `c-100-a-saturacion` dejó 2 anotaciones comprobadas por la API (`00:42` control, `00:57` anomalía). Texto original de la tarea: ¿el orquestador de campañas de Fase 2 llama a la Annotations API de Grafana al iniciar/terminar cada fallo, o se infiere post-hoc de las trazas?). Recomendado: automático desde el orquestador, para que el ground truth no dependa de inferencia posterior.
- [~] **1 de 2 tipos de fallo anotados de punta a punta** *(2026-10-11)*. El mecanismo está probado, pero con **un solo mecanismo**: `saturacion` sobre `catalog-api`, con su control negativo. Las 2 anotaciones existentes son del mismo tipo de fallo, no de dos. Falta un segundo tipo —y conviene que sea de la rama `chaos-mesh`, que **nunca se ha ejercitado**: el actuador de campañas tiene las ramas de CRD escritas pero 0 experimentos aplicados, así que esa mitad del mecanismo de anotación sigue sin prueba.
- [x] ~~Implementar 6.3 una vez Fase 5 entregue el primer dataset de Estructura 1.~~ ✅ **2026-09-11.** `banco-v2/k8s/paneles/6.3-series-fase5.json`, uid `banco-6-3-series-fase5`, **16 paneles**, generado por `tools/paneles/generar-paneles.py`. Las 18 consultas verificadas contra ClickHouse **antes** de desplegar.

  **No es un dashboard operativo: es un inspector de dataset.** 6.1 mira el banco
  en vivo; 6.3 mira lo que `ventanear.py` dejó escrito en `banco.series`, que es lo
  que consumirán los modelos de Fase 7. Se confunden con facilidad, y la distinción
  importa: una serie de aspecto sano en 6.1 no dice nada sobre si el dataset
  derivado es utilizable.

  Consecuencia de diseño: **las consultas no llevan `$__timeFilter`.** Un dataset es
  una ventana histórica fija y filtrarlo por el rango del navegador lo vaciaría. El
  rango propio del dataset se imprime arriba, y el selector de tiempo por defecto es
  `now-7d` — con `now-1h` el panel nacería vacío, que parece un fallo y no lo es.

  Tres paneles que ningún dashboard operativo tendría:
  - **Adecuación de muestreo** — `n_filas` por ventana con la línea de T-038 en 20,
    y la tabla del p05 por entidad ordenada ascendente: la primera fila es el
    «servicio más pobre» que T-038 nombra. Es D-B dibujado donde se ve, en vez de
    en la tabla de un informe.
  - **Cobertura (NaN)** — qué estadísticos **no son calculables** y en qué fracción
    de ventanas. Medido nada más desplegarlo: `lat_asimetria` y `lat_curtosis` son
    NaN en el **10,4 %** de las ventanas del dataset `barrido-a-A-W60`. Los momentos
    de orden alto caen primero cuando la ventana tiene pocas muestras. Un modelo
    alimentado con esa columna recibe huecos, y conviene saberlo antes de entrenar.
  - **Todos los datasets** — el único panel que no filtra por `$dataset`, a
    propósito: los tres ejes de Fase 5 son variables experimentales y su efecto solo
    se ve comparando datasets entre sí. `campana` vacío marca los exploratorios.
- [ ] Definir el formato de exportación de resultados de Fase 7 (tabla de scores + metadatos) y diseñar 6.4 contra ese formato (aunque se implemente al final).
- [x] ✅ **Verificado 2026-09-15:** los JSON viven en `banco-v2/k8s/paneles/`, generados por `tools/paneles/generar-paneles.py` y provisionados en solo lectura (6.1, 6.3, 6.5). Texto original: Versionar los JSON de dashboard en `monitoring/grafana/dashboards/` siguiendo el patrón de provisión ya existente (`dashboards.yaml`).

## Entregables

> **Rutas corregidas el 2026-11-14.** Esta lista nombraba los cuatro tableros bajo
> `monitoring/grafana/dashboards/`, que es la disposición del banco **v1** y un sitio donde no existen
> ni van a existir. Los tableros del banco v2 viven en **`banco-v2/k8s/paneles/`**, se **generan** con
> `tools/paneles/generar-paneles.py` —no se exportan desde la interfaz (E-14)— y se provisionan en
> solo lectura. Solo el entregable 3 llevaba la corrección; los otros tres seguían apuntando al sitio
> equivocado.

1. ✅ `banco-v2/k8s/paneles/6.1-vista-general.json` (6.1, reemplaza/extiende `main-dashboard.json` del v1).
2. ⬜ `banco-v2/k8s/paneles/6.2-*.json` (6.2, *ground truth*) + mecanismo de creación automática de anotaciones documentado. **No existe todavía.**
3. ✅ **2026-09-11** — `banco-v2/k8s/paneles/6.3-series-fase5.json`, **generado, no exportado** (E-14).
4. ⬜ `banco-v2/k8s/paneles/6.4-*.json` (6.4, comparativo de modelos: esqueleto de diseño aunque se rellene al final de Fase 7). **No existe todavía.**
5. ⬜ Especificación del formato de datos que 6.4 espera de Fase 7.
6. ✅ `banco-v2/k8s/paneles/6.5-explorador-estadisticos.json` — existe y no estaba en esta lista.

## Herramientas

- Grafana OSS (ya desplegado) con `grafana-clickhouse-datasource` (`uid: clickhouse-uid`, provisionado y verificado). Los plugins `redis-datasource` y `grafana-trino-datasource` quedan sin uso en la ruta de trazas.
- Grafana Annotations API (HTTP, nativa) — invocable desde el orquestador de campañas de Fase 2/Python del `traffic_generator`/nuevo controlador.
- `queries.txt` (reescrito para ClickHouse) como base. El «filtro de partición común» de seis líneas que encabezaba la versión de Trino **ya no existe**: basta `$__timeFilter(event_timestamp)` y el motor hace el *pruning* solo — y desde el 2026-08-27 también por zona, porque la clave de partición es `(zona, toYYYYMMDD(event_timestamp))` (`BITÁCORA §15.2`).

## Riesgos y bloqueos potenciales

| Riesgo | Impacto | Mitigación |
|---|---|---|
| ~~Cálculo de percentiles (p95/p99) en tiempo real puede ser costoso~~ | — | ⛔ **premisa perdida (2026-08-26)**: con ClickHouse `quantileExact` sobre 500 000 filas tarda ~120 ms y el *pruning* es automático. Medido de nuevo el 2026-10-24: p50 de 2 ms y p95 de 3 ms sobre 5 787 consultas; el panel más pesado, 9 ms |
| El mecanismo de anotaciones automáticas depende de que Fase 2 exponga un evento claro de inicio/fin de cada fallo | Sin eso, 6.2 requeriría inferencia post-hoc (menos confiable como "ground truth") | Diseñar el orquestador de campañas de Fase 2 con esta necesidad en mente desde su propia fase — dejarlo como requisito cruzado explícito, no un descubrimiento tardío |
| 6.4 se diseña antes de que existan resultados reales de Fase 7 | Riesgo de tener que rediseñar el panel cuando Fase 7 produzca datos en un formato distinto al anticipado | Tratar el "esqueleto" de 6.4 como borrador; el contrato de formato de datos debe negociarse explícitamente entre quien ejecute Fase 6 y quien ejecute Fase 7, no asumirse unilateralmente |

## Dependencias

- Depende de Fase 2/4 (para 6.2, necesita el orquestador de campañas y el catálogo de `fault_type`) y Fase 5 (para 6.3, necesita el dataset de series temporales).
- 6.4 depende de Fase 7, pero su diseño de contrato de datos debe coordinarse en paralelo, no esperar a que Fase 7 termine por completo.

## Definition of Done

- 6.1 y 6.2 están implementados y verificados con al menos un caso real de fallo inyectado visible con su anotación correspondiente.
- El contrato de datos de 6.4 está documentado y acordado, aunque el panel mismo se rellene al cierre de Fase 7.

---
*Última edición: 2026-08-27 · Versión del plan: 0.11.0*
