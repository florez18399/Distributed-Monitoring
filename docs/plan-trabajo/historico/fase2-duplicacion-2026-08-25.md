# Fase 2 §2.0b — investigación de duplicación de filas (2026-08-25)

> Archivado el 2026-10-24. Las seis tareas están cerradas y cuatro de ellas con la **premisa
> anulada**: no había duplicación. Se conserva porque es el origen de la lección «desconfiar del
> número plausible» (`ESTADO-ACTUAL.md §8`, punto 7) y de T-DUP7.

### 2.0b Duplicación de filas — investigación y corrección *(bloque explícito v0.8.0)*

> ## ⚠️ RESUELTO 2026-08-25 — **no había duplicación**
>
> **T-DUP1 concluye que el 38,4 % era un artefacto de medición.** Se contó
> `id_transaccion` como clave primaria de la tabla, cuando es el identificador de una
> **traza**, que por diseño produce **una fila por cada servicio que la transacción
> atraviesa**. Sobre la clave real por salto — (`id_transaccion`, `id_recurso`) — hay
> **0 duplicados en 225 830 filas**.
>
> Informe completo: **[`../artefactos-fase2/duplicacion-analisis.md`](../artefactos-fase2/duplicacion-analisis.md)**.
>
> **Consecuencia que hay que propagar:** el volumen de captura es de **~274 000
> filas/día**, y **no** debe deduplicarse. Los horizontes de entrenamiento de Fase 7
> §3.4 calculados sobre "~169 000 deduplicadas" quedan **subestimados en ~38 %**.
>
> El bloque se conserva abajo tal como se planteó, con el estado real de cada tarea,
> porque el razonamiento que llevó a la hipótesis equivocada es parte del registro.

**Contexto (redacción original, 2026-08-21).** Fase 1 §2.1 halló **38,4 % de filas duplicadas** en la captura (~274 000 filas/día brutas → ~169 000 deduplicadas). Por decisión del usuario la corrección se **aplaza hasta después de la migración a Kubernetes**, para no arreglar dos veces el mismo pipeline — pero **no se olvida**: queda aquí como bloque con tareas y checkpoints propios.

**Por qué importa más de lo que parece.** No es solo desperdicio de disco: toda definición de horizonte de entrenamiento de Fase 7 §3.4 debe hacerse sobre el volumen **deduplicado**, y un duplicado no detectado sesga cualquier estadístico de ventana que Fase 5 calcule (conteos, tasas, percentiles). Es un defecto que contamina la variable dependiente del experimento.

**Hipótesis principal (Fase 2 §2.0 hallazgo 1):** los reinicios del stream de `spark-processor` por presión de memoria provocan reprocesamiento desde el último checkpoint sin *commit* efectivo, reescribiendo el lote. Los 3 `spark-processor` corrieron la línea base al **99,9 % de su límite de 768 Mi**, lo que hace la hipótesis plausible pero no probada.

| id | actividad | estado | checkpoint de aceptación |
|---|---|---|---|
| T-DUP1 | Caracterizar la duplicación | ✅ **2026-08-25** | **No hay duplicación.** 0 duplicados sobre (`id_transaccion`,`id_recurso`) en 225 830 filas; máximo 4 saltos = los 4 servicios de la malla; tasa estable 36,2–39,5 % en 25 h y en dos regímenes de carga que difieren ×6 ⇒ estructural, no episódica. Ver `../artefactos-fase2/duplicacion-analisis.md` |
| T-DUP2 | Correlacionar las ventanas de duplicación con los reinicios de `spark-processor` | ⛔ **premisa anulada (2026-08-25)** | Sin objeto: con 0 duplicados no existe serie que correlacionar. Se cierra como *anulada*, **no** como *hecha* |
| T-DUP3 | Verificar la hipótesis de memoria subiendo el límite de Spark | 🔄 **absorbida por T-S1** | La mitad "duplicación" decae; el barrido de `limits` de Spark sobrevive por mérito propio en Fase 3 §8.1 |
| T-DUP4 | Fijar el límite corregido y verificar duplicación ≈ 0 | ⛔ **premisa anulada** | Ya es 0 sin intervención |
| T-DUP5 | Investigar la semántica de entrega del pipeline | ⛔ **premisa anulada** | No hay reescritura que explicar. El pipeline no muestra pérdida de idempotencia en 225 830 filas |
| T-DUP6 | Documentar el resultado como cierre del hallazgo de Fase 1 §2.1 | ✅ **2026-08-25** | `../artefactos-fase2/duplicacion-analisis.md`. El hallazgo se cierra **corrigiendo su interpretación**, no aplicando un arreglo |

**Nueva tarea que sí deja abierta este análisis — T-DUP7:** la relación **filas/transacción (1,61 de media)** no es un defecto, pero **sí es una variable del experimento**: depende del número de servicios y de la topología de la malla. *Saltos por transacción* debe incorporarse al vector de complejidad de **Fase 3 §3.4** como observable derivado de la topología. Y **Fase 5 debe fijar explícitamente su unidad de análisis** — transacción o salto — porque difieren en ese mismo factor 1,61.

