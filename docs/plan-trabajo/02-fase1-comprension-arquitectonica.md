# Fase 1 — Comprensión del Funcionamiento y Arquitectura Actual

**Versión del plan:** 0.20.0 · **Última edición:** 2026-09-15
**Corresponde a:** `PlanTrabajo.txt` punto 1 · **Grounding adicional:** `docs/TESIS.md`
**Estado de ejecución (2026-08-21):** checklist 1.1-1.4 completado mediante ejecución real del banco (no solo lectura de código) — ver `artefactos-fase1/inventario-componentes.md` y `artefactos-fase1/reporte-garantias-banco-v1.md` para el detalle completo y los hallazgos nuevos encontrados durante la auditoría.

## Objetivo

Producir una línea base auditable del banco experimental — cómo interactúan sus componentes hoy, qué garantías provee, y qué **no** provee — para que las fases 2-7 tomen decisiones informadas y no reconstruyan conocimiento que ya existe en el código. Esta fase es mayormente de **documentación y verificación**, no de construcción.

## Diagnóstico actual (ya realizado en esta sesión de planeación)

Como insumo directo para el ejecutor, este plan ya deja registrado el mapeo de componentes verificado contra el código (ver `historico/README-plan-v0.11-diagnostico-y-rondas-de-decision.md §1`). El ejecutor de la Fase 1 debe **profundizar y formalizar** esto, no repetirlo desde cero:

> **Nota (2026-08-27):** el flujo descrito en este párrafo es el del **banco v1** (Docker Compose). El banco desplegado hoy es el **v3**: `Envoy → Fluent Bit → Kafka → ClickHouse (vista materializada) → Grafana`, sobre k3s. Spark, HDFS, Hive, Trino y la Tracer API ya no forman parte de él. Diagrama actual en `artefactos-capa-datos/arquitectura-banco-v3.md`.

- Flujo confirmado: `traffic_generator.py` → `main-gateway` (nginx, puerto 81) → `zone-gateway` (nginx, generado por zona) → `Envoy` sidecar (ingress `:8080` / egress `:9001`, filtros Lua) → `generic-app` (Node/Express) → `Fluent Bit` (tail de `access.log` JSON) → `Kafka` KRaft (`envoy-logs`, por zona) → `Spark Structured Streaming` (`stream-writer.py`, doble sink) → `HDFS` (Parquet, `zona/year/month/day/hour`) + `Redis Streams` (global, TTL 15 min) → `Trino`/`Tracer API` (Flask)/`Grafana`.
- Despliegue: `zona-deploy/deploy-zone.sh` orquesta 8 pasos por zona (red, topología HDFS, Kafka, Redis, render de `envoy.yaml` vía `envsubst`, apps del manifiesto, nginx de zona, registro en gateway principal, Spark). ~17 contenedores por zona × 3 zonas.
- Recuperación: `recover.sh` (8 fases) para post-crash del host; `compactor.py` (cron 6h) consolida small files Parquet y hace backfill de `consumer_type`/`source_zone`/`source_service`.
- Esquema de trazas confirmado en `sql/create-tables.sql` (12 campos + 3 derivados + 5 columnas de partición) — coincide con los 12 campos listados en `PlanTrabajo.txt` punto 5, con la salvedad de que `query_params` se persiste como `varchar` serializado, no como `Map<String,String>` nativo (verificar impacto en Fase 5).

## Marco conceptual aplicable

Esta fase no introduce fuentes nuevas; su rol es **verificar** las fuentes usadas en fases posteriores (§ ver checklist ítem de validación bibliográfica) y producir los diagramas de referencia que las fases 3-4 van a extender. Referencia transversal: `01-marco-conceptual-y-citas.md`.

## Checklist

### 1.1 Verificación operativa (correr el banco tal cual, sin cambios)
- [x] Levantar infraestructura base (`hadoop-cluster`, `main-gateway`, `redis-streaming`, `trino-sql`, `monitoring`) siguiendo `README.md` del proyecto. *(2026-08-21 — requirió reiniciar `main-api-gateway` tras `monitoring`, ver hallazgo `reporte-garantias-banco-v1.md §2.4`)*
- [x] Desplegar `zone1`, `zone2`, `zone3` con sus manifiestos actuales y confirmar los ~17 contenedores/zona arriba. *(61 contenedores confirmados, ninguno caído bajo carga)*
- [x] Levantar `tests/mock-client` con `MODES=personas,temporal` y confirmar tráfico fluyendo hasta Trino y Redis (query de `queries.txt`). *(confirmado en las 3 zonas; requirió crear manualmente la tabla Hive, no documentada como prerrequisito — ver `inventario-componentes.md §6`)*
- [x] Ejecutar al menos un perfil de `AnomalyEngine` (`cascade_failure`, `zone_brownout`, `scanner_attack`, `ddos`) y verificar que se refleja en `trazas_logs_v5`. *(`cascade_failure` sobre zone1/catalog-api, 50 concurrentes/90s, verificado en Trino; el mecanismo `MODES`/`ANOMALY_PROFILES` del README está roto, ver hallazgo §2.2)*
- [x] Ejercitar `recover.sh` en un entorno de prueba (simular un `docker kill` de NameNode) y documentar si las 8 fases descritas siguen siendo válidas con el estado actual del código. *(las 8 fases siguen siendo válidas sin modificación; bug cosmético menor en el paso de sync de particiones, ver hallazgo §2.6)*

### 1.2 Documentación de arquitectura (formalizar, no repetir)
- [x] Actualizar `Arch_Diagram.md` si algo cambió desde la última sesión registrada en `lastsession.md` (verificar fecha/hash de commit vs. estado real de contenedores). *(verificado: `Arch_Diagram.md` está al día con el código actual; `lastsession.md` sí está obsoleto — describe una topología de 2 apps/zona ya reemplazada — no se modifica `Arch_Diagram.md` por no requerirlo)*
- [x] Producir un **inventario de contratos de interfaz** por componente → `artefactos-fase1/inventario-componentes.md`.
- [x] Documentar explícitamente las **redes Docker** → `artefactos-fase1/inventario-componentes.md §3`.
- [x] Documentar los **puertos y su esquema de offset** → `artefactos-fase1/inventario-componentes.md §2`.
- [x] Congelar el inventario de 1.2 como **"banco v1 (Docker Compose)"** → `artefactos-fase1/inventario-componentes.md §7`.

### 1.3 Auditoría de límites del generador de comportamiento actual
- [x] Confirmar línea por línea que `behaviorMiddleware` en `generic-app/index.js` es Bernoulli puro, sin estado, sin lectura de vecinos. *(confirmado, código releído completo 2026-08-21)*
- [x] Confirmar que `callDownstream()` no reintenta y no lee el estado de salud del destino antes de llamar. *(confirmado; además: el `status_response` propio nunca depende de si las llamadas downstream fallaron — ni siquiera hay propagación pasiva, precisión nueva respecto al diagnóstico de v0.1.0, ver `reporte-garantias-banco-v1.md §2.3`)*
- [x] Confirmar el comportamiento real de Envoy: ¿el filtro `envoy.filters.http.fault` está disponible en la versión desplegada (v1.35.3)? *(sí, filtro GA nativo desde Envoy 1.9+, confirmado disponible en v1.35.3)*
- [x] Confirmar límites de `TemporalEngine`/`AnomalyEngine` no conectados a `SCENARIO` server-side. *(confirmado por ejecución real: el perfil `cascade_failure` genera volumen pero el servidor decide sus propios fallos de forma independiente)*

### 1.4 Validación bibliográfica
- [x] Verificar existencia/DOI real de las fuentes no marcadas ✅ en `01-marco-conceptual-y-citas.md` (secciones B-H). *(2026-08-21: 25/26 confirmadas vía búsqueda directa contra ACM DL/IEEE/AAAI/VLDB/arXiv/sitios oficiales; 1 corrección de hecho — `[Chaos-Mesh-CNCF]` es Incubating, no Graduated; 1 fuente marcada ⚠️ para reemplazo — `[NHPP-Reliability]` no es una cita puntual verificable. Detalle en `01-marco-conceptual-y-citas.md §1.4`.)*

## Entregables

1. `docs/plan-trabajo/artefactos-fase1/inventario-componentes.md` — tabla de contratos de interfaz por componente (variables de entorno, puertos, redes, formatos de mensaje).
2. `docs/plan-trabajo/artefactos-fase1/diagrama-actualizado.md` (o edición directa de `Arch_Diagram.md`) si hubo drift respecto al código.
3. Reporte corto (1-2 páginas) de "qué garantiza el banco hoy vs. qué no garantiza" — este reporte es el que justifica ante un comité/asesor por qué las fases 2-4 son necesarias.
4. Bibliografía de `01-marco-conceptual-y-citas.md` con estado de validación actualizado.

## Herramientas

- Docker / Docker Compose (ya en uso), `jq`, `envsubst`.
- `docker logs`, `docker exec ... trino --execute`, `hdfs dfs -ls` (ya documentados en `README.md`/`recover.sh` del proyecto).
- Editor de diagramas Mermaid (ya usado en `Arch_Diagram.md`) — mantener el mismo formato para consistencia.
- Gestor bibliográfico simple (Zotero/BibTeX) recomendado para el ítem 1.4, exportable a un `.bib` versionado junto al plan.

## Riesgos y bloqueos potenciales

| Riesgo | Impacto | Mitigación |
|---|---|---|
| El entorno no arranca limpio (dependencias de recursos: "+8GB RAM" recomendados) | Bloquea toda verificación | Confirmar recursos disponibles antes de iniciar; si no alcanza, reducir a 1 zona para la auditoría inicial |
| Drift entre `Arch_Diagram.md`/`README.md` y el estado real del código (algunos ajustes recientes — ver `lastsession.md` — pueden no estar reflejados) | Documentación de línea base incorrecta alimenta mal las fases siguientes | Tratar el código como fuente de verdad; los `.md` existentes son hipótesis a verificar, no hechos |
| Fuentes bibliográficas candidatas (secciones B-G) no verificables o inexistentes tal como fueron propuestas | Debilita el rigor académico del marco conceptual | Sustituir por alternativas equivalentes; documentar el reemplazo en el changelog, nunca dejar una cita sin verificar en el entregable final |

## Dependencias

Ninguna — es la fase de entrada. Todas las fases 2-7 dependen de sus entregables como línea base.

## Definition of Done

- [x] El banco corre de punta a punta sin intervención manual fuera de lo documentado en el `README.md` del proyecto. *(con matices: dos prerrequisitos no documentados — `.env` y `create-tables.sql` — fueron necesarios; ver `artefactos-fase1/inventario-componentes.md §5-6`)*
- [x] El inventario de contratos de interfaz existe y fue verificado contra el código (no contra la documentación previa) → `artefactos-fase1/inventario-componentes.md`.
- [x] Cada fuente citada en `01-marco-conceptual-y-citas.md` tiene un estado explícito: `validada`, `reemplazada` o `pendiente` → 25 `validada`, 1 `pendiente de reemplazo` (`[NHPP-Reliability]`), ninguna sin marcar.

**Fase 1 cerrada 2026-08-21.** Hallazgos que las fases 2-7 deben absorber están priorizados en `artefactos-fase1/reporte-garantias-banco-v1.md §3`.

---
*Última edición: 2026-08-21 · Versión del plan: 0.8.0*
