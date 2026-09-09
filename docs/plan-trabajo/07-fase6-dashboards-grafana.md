# Fase 6 — Paneles Grafana para Arquitecturas Simuladas y Series Temporales

**Versión del plan:** 0.14.0 · **Última edición:** 2026-08-27
**Corresponde a:** `PlanTrabajo.txt` punto 6

## Objetivo

Ampliar el contenedor Grafana ya desplegado (`monitoring/`) de un dashboard operativo mínimo a un conjunto de paneles que sirvan a **cuatro audiencias distintas**: operación del banco, verificación de ground truth de fallos inyectados, inspección de las series temporales construidas (Fase 5), y comparación post-hoc de resultados de los modelos (Fase 7).

## Diagnóstico actual

`monitoring/grafana/dashboards/main-dashboard.json` (240 líneas) tiene exactamente **2 paneles funcionales**: un *gauge* de uso de memoria de Redis (zona 1, vía `redis-datasource`) y una tabla de trazas recientes (vía `trino-datasource`/`grafana-trino-datasource`), más variables de plantilla. No hay anotaciones de eventos, no hay series temporales de estadísticos agregados, no hay vista comparativa entre zonas/arquitecturas, no hay ninguna superposición de ground truth sobre las métricas.

Los datasources ya provisionados (`monitoring/grafana/provisioning/datasources/datasources.yaml`) son Redis y Trino — ambos siguen siendo válidos y suficientes como fuente para todos los paneles nuevos propuestos; no se requiere un datasource adicional salvo que Fase 5 decida persistir los datasets de series temporales en un store distinto (a evaluar cuando esa fase concluya).

> **Actualización 2026-08-26 — esta fase estaba bloqueada sin que se supiera, y ya no lo está.**
>
> El fichero de provisión citado arriba existía desde el banco v1 pero **nunca se migró a Kubernetes**: ningún manifiesto lo montaba, y los plugins tampoco estaban instalados. Grafana llevaba todo el proyecto **sin ninguna fuente de datos configurada** — los 2 paneles del diagnóstico de abajo no podían dibujar nada.
>
> Cerrado con **T-034** (`ESTADO-ACTUAL.md §13`): plugins `trino-datasource` v1.1.1 y `redis-datasource` instalados en el PVC, `ConfigMap` `grafana-datasources` montado en `/etc/grafana/provisioning/datasources`, ambos verificados con `Data source is working`.
>
> **Resuelto el 2026-08-26 (T-CD5/T-CD7): el *datasource* es ClickHouse**, no Trino. Verificado con `Data source is working`. Tres consecuencias para esta fase:
>
> - **Las consultas de panel se simplifican.** Desaparece el «filtro de partición común» que encabezaba `queries.txt` — seis líneas de aritmética sobre `year*10000+month*100+day` en **cada** panel, que existían solo porque Hive exponía las particiones de HDFS como columnas. ClickHouse hace el *pruning* desde `$__timeFilter(event_timestamp)`.
> - **Los percentiles dejan de ser un riesgo.** El riesgo registrado más abajo («calcular p95/p99 sobre Trino en tiempo real puede ser costoso») queda sin objeto: `quantileExact` sobre 500 000 filas tarda ~120 ms. Y son **exactos**, no aproximados — lo que descartó a OpenSearch.
> - **Redis deja de hacer falta como caché de tiempo real.** Existía porque Trino era demasiado lento para los paneles en vivo. Se conserva como implementación del `kind: cache` de Fase 3 §3.2, no como parte de la ruta de trazas.
>
> `queries.txt` ya trae las consultas de 6.1 (golden signals), la serie temporal de latencia, la cadena causal completa y la salud de la ingesta, escritas para ClickHouse.

**Nota tras la decisión de migrar a Kubernetes (Fase 3 §3.0, 2026-08-21):** una vez el banco corre sobre Kubernetes, **Prometheus + `kube-state-metrics`** se vuelve una fuente natural adicional para el panel de saturación de 6.1 — expone uso real de CPU/memoria por pod (el mismo recurso que Chaos Mesh satura en Fase 4 L2), algo que hoy no es observable con Redis/Trino solos. Se deja como candidato de datasource nuevo a confirmar en el checklist, no como requisito bloqueante de esta fase.

## Marco conceptual aplicable

`[Beyer-2016-SRE]` (golden signals: latencia, tráfico, errores, saturación, como estructura para el dashboard operativo), `[Grafana-Annotations]` (mecanismo técnico para superponer ground truth).

**Precisión de secuenciación (seguimiento 2026-08-21):** el usuario confirmó que la prioridad inmediata es el banco experimental robusto y parametrizable (Fases 1-3), y que el alcance de esta fase — igual que el de Fase 4 — se refina experimentalmente conforme avance esa base, no se cierra ahora. El diseño de 4 dashboards de más abajo sigue siendo el punto de partida, pero 6.3/6.4 en particular no deben tratarse como comprometidos hasta que Fase 5/7 tengan avance real.

## Diseño propuesto: 4 dashboards, no una ampliación monolítica del actual

### 6.1 Dashboard operativo (extensión del actual)
Por zona/arquitectura: los 4 *golden signals* (`[Beyer-2016-SRE]`) — tráfico (requests/s desde Redis Streams o Trino), errores (tasa de `status_response >= 500` y `4xx` por separado), latencia (p50/p95/p99, no solo promedio — necesario para que heavy-tail de Fase 4 sea visible), saturación (si Fase 4 L2 expone métricas de cgroups, incorporarlas). Mantiene y reemplaza el *gauge* de memoria Redis actual dentro de un panel de saturación más completo, en vez de descartarlo.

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

### 6.4 Dashboard comparativo de modelos (post-hoc, alimentado por Fase 7)
Panel de resultados: score de anomalía de cada uno de los 4 modelos superpuesto sobre la ventana real con ground truth anotado (reutilizando el mecanismo de 6.2), más una tabla resumen de métricas por modelo × tipo de fallo × arquitectura (los 3 ejes de comparación de `PlanTrabajo.txt` punto 3). Este dashboard depende de que Fase 7 produzca resultados — se construye al final, pero su diseño de datos (qué tabla/formato esperar) debe decidirse en esta fase para que Fase 7 sepa en qué formato exportar sus resultados.

## Checklist

- [x] ~~Confirmar que los datasources actuales bastan para 6.1-6.3~~ ✅ **2026-08-27: uno solo basta.** ClickHouse cubre 6.1 (trazas), 6.2 (ventanas de fallo) y 6.3 (`banco.series`, T-CD6). Trino y Redis dejan de ser fuentes del panel. **Sigue abierto solo el caso de saturación real de CPU/memoria por pod en 6.1**, que ninguna traza contiene: ahí sí haría falta Prometheus/`kube-state-metrics`, y la decisión se toma con Fase 4 (T-011), que es quien produce esa saturación.
- [ ] Decidir si 6.4 requiere una tabla propia para los resultados de Fase 7. **Recomendado: `banco.resultados` en el mismo motor**, por el mismo argumento que cerró T-CD6 — el coste marginal es cero y evita un cuarto formato de intercambio.
- [ ] Implementar 6.1: percentiles de latencia (p50/p95/p99) — hoy el dashboard no calcula percentiles, solo muestra filas crudas.
- [ ] Implementar 6.1: separar tasa de error 5xx vs. 4xx explícitamente (relevante para diferenciar *omission*/*Byzantine* de errores normales de Fase 4).
- [ ] Diseñar el mecanismo de creación automática de anotaciones (¿el orquestador de campañas de Fase 2 llama a la Annotations API de Grafana al iniciar/terminar cada fallo, o se infiere post-hoc de las trazas?). Recomendado: automático desde el orquestador, para que el ground truth no dependa de inferencia posterior.
- [ ] Implementar 6.2 con al menos 2 tipos de fallo anotados de punta a punta (una prueba de que el mecanismo funciona antes de generalizar a los ~20 de Fase 4).
- [ ] Implementar 6.3 una vez Fase 5 entregue el primer dataset de Estructura 1.
- [ ] Definir el formato de exportación de resultados de Fase 7 (tabla de scores + metadatos) y diseñar 6.4 contra ese formato (aunque se implemente al final).
- [ ] Versionar los JSON de dashboard en `monitoring/grafana/dashboards/` siguiendo el patrón de provisión ya existente (`dashboards.yaml`).

## Entregables

1. `monitoring/grafana/dashboards/operativo.json` (6.1, reemplaza/extiende `main-dashboard.json`).
2. `monitoring/grafana/dashboards/ground-truth.json` (6.2) + mecanismo de creación automática de anotaciones documentado.
3. `monitoring/grafana/dashboards/series-temporales.json` (6.3).
4. `monitoring/grafana/dashboards/comparativo-modelos.json` (6.4, esqueleto de diseño aunque se rellene al final de Fase 7).
5. Especificación del formato de datos que 6.4 espera de Fase 7.

## Herramientas

- Grafana OSS (ya desplegado) con `grafana-clickhouse-datasource` (`uid: clickhouse-uid`, provisionado y verificado). Los plugins `redis-datasource` y `grafana-trino-datasource` quedan sin uso en la ruta de trazas.
- Grafana Annotations API (HTTP, nativa) — invocable desde el orquestador de campañas de Fase 2/Python del `traffic_generator`/nuevo controlador.
- `queries.txt` (reescrito para ClickHouse) como base. El «filtro de partición común» de seis líneas que encabezaba la versión de Trino **ya no existe**: basta `$__timeFilter(event_timestamp)` y el motor hace el *pruning* solo — y desde el 2026-08-27 también por zona, porque la clave de partición es `(zona, toYYYYMMDD(event_timestamp))` (`ESTADO-ACTUAL.md §15.2`).

## Riesgos y bloqueos potenciales

| Riesgo | Impacto | Mitigación |
|---|---|---|
| Cálculo de percentiles (p95/p99) sobre Trino en tiempo real puede ser costoso si no se aprovecha partition pruning | Dashboards operativos lentos, poco útiles en vivo | Reutilizar el patrón de `queries.txt` (filtro `year*10000+month*100+day BETWEEN ...`) en toda query nueva; considerar Redis (ventana corta, ya en memoria) para el panel en tiempo real y Trino solo para históricos |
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
