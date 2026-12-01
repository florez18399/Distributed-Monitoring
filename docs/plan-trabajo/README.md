# Plan de Trabajo — Complejización Estadística del Banco Experimental

**Versión:** 0.50.0 (ver `VERSION` y `CHANGELOG.md`) · **Emitido:** 2026-08-15 · **Última revisión:** 2026-11-30

> **🟢 Enfoque vigente: calibrar la línea base de error, que ya no está bloqueada.** Las cuatro
> arquitecturas corren, las 68 campañas están escritas, validadas y alineadas, y el régimen del banco
> está medido: la holgura `k` ordena el ahogo de cuota con **Spearman −0,954** sobre los 25 nodos y el
> codo está en `k ≈ 1` —replicado sobre 3 d 21 h, no es un transitorio—. Lo que falta para que el
> error aparezca es **plazo**, no ocupación (**E-53**). **E-52 quedó cerrada el 2026-11-14**: el sesgo
> de `E[S]` que bloqueaba T-225 **no existía** —era calentamiento del JIT; sobre 92 días simulados la
> prueba de signos da p = 1,00—, así que el camino crítico `T-225 → T-214a–d → T-226` es **ejecutable
> hoy**. **T-230 cerrada**: el fin de semana salió del corpus y está comprobado en 13 semanas
> simuladas. **D-2.10 cerrada en A1 · B17 · C5**, con la vía que mide la constante única en la línea
> base; **D-2.5** cerrada en (a). **D-2.11** reencuadra la periodicidad como **parámetro declarado del
> motor**, no supuesto sobre los sistemas reales (T-231).
>
> **Las tres decisiones que quedaban se resolvieron el 2026-11-17**
> (`artefactos-fase2/decisiones-tomadas-2026-11-17.md`): **T-223 → A + C** —el ahogo de cuota se
> audita y se etiqueta, pero **no entra como canal del modelo**, así que el grafo de GDN y la
> dimensión de entrada de Fase 7 no se tocan—, **D-2.12 cerrada** —el reloj se queda en 150 y el
> ancho de ventana pasa a ser un eje que se barre, con los suelos ya medidos (**E-64**)— y **E-62**
> dirimida con un **A/B de un solo nodo**, que corrió entre las 02:19:42 y las 03:43:06 UTC y **dio
> veredicto: la unidad NO es neutra.** Con el trabajo absoluto idéntico (75 ms exactos), mover
> `UNIDAD_TRABAJO_MS` de 10 a 15 hace al nodo **+15,1 %** más lento, sin decaer y con el control de al
> lado plano en cero. Así que el checkpoint de **T-228** no estaba sin cumplir: **era inválido**, y se
> sustituye por «unidad **uniforme** en los 25 nodos y `E[S]` **medido**». La línea base está
> restaurada y **T-228 cierra** (`artefactos-fase2/veredicto-ab-unidad-2026-11-17.md`).
>
> **⚠️ Aviso del 2026-11-14: la GPU no responde** —`nvidia-smi` falla y `lspci` no muestra ningún
> dispositivo NVIDIA—, luego **D-K queda reabierta** y afecta al presupuesto de la Fase 7. Ver
> `ESTADO-ACTUAL.md §2`.
>
> Ver `ESTADO-ACTUAL.md §4`, el recuento con diagramas
> (<https://claude.ai/artifact/GstnZUUXkW2hrYpyZxkxQK>) y el diseño experimental en
> `artefactos-fase7/`.

> **Para retomar el trabajo, empezar por `ESTADO-ACTUAL.md`.** Dice qué es el banco hoy, qué se midió,
> qué sigue y qué decisiones están vigentes. Este README es solo el índice y las reglas del plan.
>
> Origen del plan: `PlanTrabajo.txt` (raíz del proyecto) y `../TESIS.md`.

---

## 0. Mapa de la documentación

### Estado y registro (leer primero)

| archivo | contenido |
|---|---|
| **`00-DICCIONARIO.md`** | Qué significa cada identificador (`T-`, `E-`, `D-`, `R-`, `H`, `BITÁCORA §`…), colisiones de letras y organización de las secciones |
| **`ESTADO-ACTUAL.md`** | Estado vigente y verificado, siguiente trabajo, decisiones vigentes. Se **reescribe**, no crece |
| **`16-manual-de-formulas.md`** | **Las trece fórmulas con las que se predice qué latencia y qué tasa de error produce un manifiesto** (N1–N12), con cada término definido y su rango de validez medido (N1–N12 más N2b). Referencia de cálculo de Fases 2, 3, 4 y 7 |
| `15-registro-abierto.md` | Decisiones abiertas (D-A…D-K), errores conocidos (E-1…E-70) y mejoras propuestas |
| `14-evaluacion-por-fase.md` | **Archivada 2026-10-24** — era la evaluación contra la versión 0.21.0. Queda un enlace al original en `historico/` y al recuento vigente |
| `sellar-cabeceras.py` | Sella la cabecera de cada documento (versión del plan + fecha de última edición) **desde el `CHANGELOG`**, para que la regla 4.1 no dependa de la memoria. `--aplicar` escribe; sin bandera solo informa |
| `contar-avance.py` | Calcula el avance de cada fase **desde los checklists** (✅ = 1, 🟡 = ½). El número publicado sale de aquí |
| `CHANGELOG.md` | Historial de cambios del plan |

### Plan por fase

| archivo | fase |
|---|---|
| `01-marco-conceptual-y-citas.md` | Espacio de citas — todo el plan referencia claves `[Apellido-AAAA]` de aquí |
| `02-fase1-comprension-arquitectonica.md` | Fase 1 — comprensión del banco v1 (**cerrada**) |
| `03-fase2-integracion-comportamientos-dinamicos.md` | Fase 2 — cascada, degradación gradual, λ(t), campañas mixtas |
| `04-fase3-arquitecturas-declarativas-y-complejidad.md` | Fase 3 — mecanismo declarativo, marco de complejidad, arquitecturas piloto |
| `05-fase4-taxonomia-fallos-parametrizable.md` | Fase 4 — taxonomía de fallos sobre CPU/memoria/I-O/red |
| `06-fase5-series-temporales.md` | Fase 5 — de trazas a series temporales (3 ejes) |
| `07-fase6-dashboards-grafana.md` | Fase 6 — tableros de Grafana |
| `08-fase7-metodologia-experimental.md` | Fase 7 — metodología de entrenamiento y comparación de USAD, OmniAnomaly, GDN y TranAD |
| `09-cronograma-y-dependencias.md` | Orden de ejecución, dependencias e hitos |
| `10-fase8-interfaz-control-y-visualizacion.md` | Fase 8 — interfaz de estado y control |
| `11-capa-datos-evaluacion-motores.md` | Transversal — evaluación de motores de datos (**cerrada: ClickHouse**) |
| `12-preguntas-de-orientacion.md` | 12 preguntas de diseño experimental y sus respuestas |
| `13-marco-conceptual-complejidad-y-ventaneo.md` | Vector de complejidad, modelo de capacidad, `saltos_esperados`, cotas de ventana |

### Artefactos

| carpeta | contenido principal |
|---|---|
| `artefactos-fase1/` | inventario y reporte de garantías del banco **v1** |
| `artefactos-fase2/` | línea base de recursos (v1), análisis de duplicación, revalidación del corpus 2026-09-15, aislamiento, línea base variable y campañas 2026-09-15, **el régimen de ahogo y los suelos de CPU (`ahogo-y-regimen-2026-11-10.md`)**, las opciones de las decisiones (`decisiones-pendientes-2026-11-14.md`) y **cómo se resolvieron (`decisiones-tomadas-2026-11-17.md`, `veredicto-ab-unidad-2026-11-17.md`)** |
| `artefactos-fase3/` | dimensionamiento, preparación de la migración, páginas del marco de complejidad y de mecanismos de error |
| `artefactos-fase5/` | **inventario de series temporales y formas de consulta** (2026-09-15) |
| `artefactos-fase7/` | **base metodológica de la Fase 7** (2026-09-26): `diseno-experimental-comparacion-modelos-…` (vigente: diseño por bloques, niveles del factor complejidad, protocolo de comparación) y `marco-comparativo-arquitecturas-…` (alcance reducido: inventario de parámetros fuera del vector) |
| `artefactos-capa-datos/` | diagrama de la cadena v3, consultas doradas, comparativa de motores |
| `historico/` | **copias archivadas que ya no describen el banco.** Solo como registro. `BITÁCORA §N` = `historico/ESTADO-ACTUAL-bitacora-2026-08-21-a-2026-09-11.md`. Desde el 2026-10-24 incluye el `CHANGELOG` 0.1.0–0.17.0, la evaluación por fase del 09-26, y las bitácoras archivadas de T-214, del descriptor de campaña, de la duplicación, de T-215/216/219, del diagnóstico de Fase 6 y de la cabecera de Fase 7 |

### Convenciones de lectura

- **Rutas:** desde el 2026-09-09 el repositorio tiene `banco-v1/` (Compose, HDFS/Hive/Trino/Spark,
  **congelado**) y `banco-v2/` (k3s + ClickHouse, **activo**). Rutas sin prefijo en documentos
  anteriores a esa fecha (`zona-deploy/…`, `k8s/…`, `tools/…`) se leen con el prefijo que corresponda.
- **«Diagnóstico actual»** en los ficheros de fase es el diagnóstico **del momento en que se escribió
  la fase**. Donde ya no aplica lleva un aviso que remite al estado vigente.
- Identificadores estables: `T-xxx` tareas · `D-x` decisiones · `E-n` errores · `R-n` riesgos · `H-n` hitos.

---

## 1. Objetivo general

Elevar la madurez estadística del banco experimental sin sacrificar su madurez arquitectónica,
produciendo un instrumento capaz de generar comportamiento anómalo con **base empírica,
heterogeneidad temporal y propagación causal**, sobre **arquitecturas distribuidas de complejidad
variable y declarable**, con una **capa de series temporales configurable** y una **metodología
experimental** que compare USAD, OmniAnomaly, GDN y TranAD en: complejidad arquitectónica, ventana
temporal, tiempo de detección y volumen de datos de entrenamiento (`TESIS.md` OE 1.2.3).

El diagnóstico de partida (banco v1: escenarios Bernoulli estáticos, sin propagación, sin reloj) y
las rondas de decisión del 2026-08-21 están en
`historico/README-plan-v0.11-diagnostico-y-rondas-de-decision.md`. **Nada de ese diagnóstico describe
el banco actual.**

## 2. Objetivos específicos

| # | objetivo | fase |
|---|---|---|
| OE1 | Documentar el funcionamiento y arquitectura como línea base auditable | 1 |
| OE2 | Integrar cascada, degradación gradual con perfil temporal, carga λ(t) y campañas mixtas | 2 |
| OE3 | Mecanismo declarativo ampliado + marco de complejidad + **4** arquitecturas aisladas y empaquetables (confirmado 2026-09-26) | 3 |
| OE4 | Modelar un grupo priorizado de fallos (profundidad sobre amplitud) como funciones de CPU/memoria/I-O/red | 4 |
| OE5 | Pipeline de series temporales en 3 ejes: granularidad, estadístico, estructura | 5 |
| OE6 | Tableros operativos, de *ground truth*, de series y comparativo de modelos | 6 |
| OE7 | Metodología de entrenamiento/evaluación/comparación, con el volumen de datos como variable | 7 |
| OE8 | Interfaz de estado y control del banco | 8 |

## 3. Dependencias entre fases

```
Fase 1 ─► Fase 3 (arquitecturas) ─► Fase 4 (fallos) ◄─ Fase 2 (dinámica temporal y campañas)
                                         │
                                         ▼
                                   Fase 5 (series) ─► Fase 6 (tableros)
                                         │
                                         ▼
                                   Fase 7 (metodología) ─► Fase 8 (interfaz)
```

Fases 2 y 4 son el mismo problema visto desde dos ángulos (cuándo/cuánto frente a qué/cómo) y
comparten mecanismo: el motor D-2.3 y el actuador de campañas T-216. Detalle en
`09-cronograma-y-dependencias.md`.

## 4. Gobernanza documental

### 4.1 Versionamiento

SemVer aplicado a la documentación del plan: **MAYOR** cambia el alcance (fases, modelos objetivo);
**MENOR** añade contenido sustantivo (tareas, decisiones, hallazgos, artefactos); **PARCHE** corrige
sin cambiar contenido técnico. La versión vive en `VERSION` y coincide con la última entrada de
`CHANGELOG.md`. Al tocar un fichero se sube su cabecera; los no tocados conservan la suya (E-12).

### 4.2 Registro de decisiones

Toda decisión no trivial se registra en la sección «Decisiones» de su fase o en
`15-registro-abierto.md §1`, con fecha, contexto, decisión, alternativas y consecuencias, y la
respuesta del usuario como `RTA:`.

### 4.3 Higiene del contexto (2026-09-15)

- `ESTADO-ACTUAL.md` se **reescribe** al cerrar una sesión: estado vigente, no crónica. La crónica
  va al `CHANGELOG.md` y, si es extensa, a un artefacto fechado.
- Lo que deja de describir el banco se **archiva** en `historico/` con aviso, en vez de acumularse
  tachado en el documento vivo.
- Todo número que se cite dice **dónde y en qué fase del ciclo** se midió.

### 4.4 Ciclo de vida de una fase

`Propuesta → Aprobada por el usuario → En ejecución → Verificada (checklist + Definition of Done) → Congelada`.
