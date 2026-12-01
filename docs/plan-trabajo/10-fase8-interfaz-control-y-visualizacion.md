# Fase 8 — Interfaz de Control y Visualización de Arquitecturas

**Versión del plan:** 0.32.0 · **Última edición:** 2026-10-24
**Origen:** solicitud explícita del usuario (2026-08-23, `apuntes.txt` punto 5)

## Objetivo

Construir una **interfaz visual** que, una vez el banco esté definido, permita:

1. **Ver** el estado y la complejidad de las arquitecturas desplegadas.
2. **Modificar** los comportamientos dinámicos que el banco permite parametrizar.

## Por qué es una fase propia y no parte de Fase 6

Fase 6 (dashboards Grafana) es **observación de solo lectura sobre series temporales**: percentiles de latencia, tasas de error, anotaciones de ground truth. Esta fase es distinta en dos sentidos que hacen inadecuado mezclarlas:

- **Muta el sistema.** Cambiar `scenario`, la intensidad `I(t)` o una campaña de fallos es una operación de escritura sobre el banco. Meter un plano de control dentro de un dashboard de observación mezcla el instrumento de medida con el objeto medido — el mismo riesgo de validez que atraviesa todo este plan.
- **Su unidad no es la métrica, es el grafo.** Lo que hay que mostrar es la topología declarada (nodos, aristas, tipos, vector de complejidad), que Grafana no representa de forma natural.

**Regla de validez heredada:** toda modificación hecha desde la interfaz debe quedar **registrada en el ground truth** con marca de tiempo, igual que un fallo inyectado por Chaos Mesh. Una interfaz que permita cambiar el comportamiento sin dejar rastro convierte cualquier corrida posterior en no reproducible. Esto no es opcional.

## Alcance propuesto

### 8.1 Vista de arquitecturas desplegadas (lectura)

- Listado de arquitecturas activas con su namespace y estado de despliegue.
- **Grafo de topología** renderizado desde el manifiesto declarativo (Fase 3 §3.2): nodos por `kind`, aristas por tipo (`sync-http`, `async-queue`, `shared-state`).
- **Vector de complejidad** por arquitectura (Fase 3 §3.1), tal como lo calcula `topology-metrics.json` / `capacidad.py`. Vista comparativa entre arquitecturas — es el insumo visual del eje "complejidad" de Fase 7.
- **Estado de salud por nodo**: réplicas listas, reinicios, consumo vs. `requests`/`limits`. Diferenciar visualmente un pod caído por fallo inyectado de uno caído por desalojo del kubelet (los dos casos que el plan insiste en no confundir).
- **Ocupación del presupuesto**: piso de infraestructura vs. malla desplegada vs. margen libre, con la descomposición de Fase 3 §3.4.

### 8.2 Control de comportamientos dinámicos (escritura)

Solo sobre lo que el banco ya sabe parametrizar; la interfaz **no inventa mecanismos**, expone los existentes:

- `scenario` por nodo (`NORMAL` / `DEGRADED` / `CHAOS` / `BURSTY`) y los parámetros de latencia/error del comportamiento de Fase 2.
- Intensidad `I(t)` y estado de salud `h_i(t)` cuando Fase 2 §2.1-§2.2 los implemente.
- Lanzar / detener una **campaña de fallos** (descriptor JSON de Fase 2 §2.4) y ver la que esté activa.
- Disparar / detener experimentos de Chaos Mesh de Fase 4.
- Parámetros del generador de tráfico (modos, concurrencia, perfil temporal).

### 8.3 Registro de intervenciones (obligatorio)

- Toda escritura genera un evento con marca de tiempo, actor, arquitectura, nodo y valor anterior → nuevo.
- Ese registro es una fuente de ground truth adicional, consumible por Fase 6 §6.2 (anotaciones) y por Fase 5 al etiquetar ventanas.

## Decisiones abiertas

| id | decisión | opciones | nota |
|---|---|---|---|
| D-8.1 | Tecnología de la interfaz | (a) app web propia; (b) plugin/panel de Grafana; (c) CLI + vista estática generada | (b) reaprovecha autenticación y despliegue pero encaja mal con la escritura; (c) es la más barata y puede bastar |
| D-8.2 | Cómo aplica los cambios | (a) editar `values.yaml` y `helm upgrade`; (b) parchear `ConfigMap`/`Deployment` vía API de Kubernetes; (c) API propia en los servicios | (a) mantiene el manifiesto como fuente única de verdad — coherente con el enfoque declarativo de la tesis; (b) es más rápido pero desincroniza el manifiesto |
| D-8.3 | Alcance mínimo viable | ¿8.1 sola es suficiente para la tesis, o 8.2 es requisito? | 8.1 aporta directamente al objetivo (comparar complejidad); 8.2 es productividad experimental |

## Checklist

| id | actividad | estado | checkpoint de aceptación |
|---|---|---|---|
| T-801 | Decidir D-8.1, D-8.2 y D-8.3 | ⬜ | Decisiones registradas con justificación |
| T-802 | Definir el contrato de lectura: de dónde sale el estado (API de Kubernetes, `topology-metrics.json`, ClickHouse, `banco-metrics`) | ⬜ | Documento de fuentes por dato mostrado |
| T-803 | Implementar 8.1 — vista de topología + vector de complejidad | ⬜ | Renderiza correctamente las Arquitecturas A, B y C con sus diferencias visibles |
| T-804 | Implementar la vista de ocupación de presupuesto sobre `capacidad.py` | ⬜ | Coincide con la salida de la herramienta en línea de comandos |
| T-805 | Implementar 8.3 — registro de intervenciones | ⬜ | **Precede a 8.2**: no se habilita ninguna escritura sin registro |
| T-806 | Implementar 8.2 — control de comportamientos | ⬜ | Un cambio desde la interfaz se refleja en las trazas y queda anotado en el ground truth |
| T-807 | Verificar que la interfaz no altera lo que mide | ⬜ | Su consumo está declarado en el presupuesto y no compite con las cargas del experimento |

## Dependencias

- **Requiere** Fase 3 (H2a + manifiesto ampliado + `topology-metrics.json`): sin arquitecturas declaradas no hay nada que mostrar.
- **Requiere** Fase 2 §2.1-§2.4 para que 8.2 tenga comportamientos que parametrizar.
- **Alimenta** a Fase 6 §6.2 (anotaciones de ground truth) y a Fase 5 (etiquetado de ventanas).
- **Se sitúa al final del orden de ejecución**: es una capa de productividad y presentación sobre un banco que debe existir primero. El propio usuario la enmarcó como *"una vez ya definido el banco"*.

## Riesgo principal

**Que absorba tiempo que necesitan las fases 5 y 7.** Es la fase más visible y la más fácil de sobredimensionar, y no produce por sí sola ningún resultado de la tesis. Mitigación: tratar 8.1 como el entregable comprometido y 8.2 como opcional, sujeto a que el trabajo experimental esté encaminado.

---
*Pendiente de inicio · Versión del plan: 0.8.0*
