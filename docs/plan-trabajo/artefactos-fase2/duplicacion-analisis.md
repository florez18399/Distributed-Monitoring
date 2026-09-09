# T-DUP1 — Caracterización de la "duplicación" del 38,4 %

**Fecha:** 2026-08-25 · **Fase:** 2 §2.0b · **Estado:** ✅ cerrada
**Datos:** `hive.default.trazas_logs_v5`, 225 830 filas, 2026-08-23 05:00 → 2026-08-25 03:00 (banco v2 sobre k3s)

---

## 1. Conclusión

**No hay duplicación.** El 38,4 % que Fase 1 §2.1 reportó como *filas duplicadas* es un
**artefacto de medición**: se contó `id_transaccion` como si fuera clave primaria de la
tabla, cuando es el identificador de una **traza** que, por diseño, produce **una fila por
cada servicio que la transacción atraviesa**.

La clave real de una fila es el par **(`id_transaccion`, `id_recurso`)** — la traza y el
salto. Sobre esa clave hay **cero** duplicados en 225 830 filas.

---

## 2. Evidencia

### 2.1 La métrica de Fase 1 se reproduce

```sql
SELECT count(*), count(DISTINCT id_transaccion),
       100.0*(1 - CAST(count(DISTINCT id_transaccion) AS DOUBLE)/CAST(count(*) AS DOUBLE))
FROM trazas_logs_v5;
-- 225 830 filas · 140 245 transacciones · 37,9 %
```

37,9 % frente al 38,4 % de Fase 1: **la misma cifra**. El fenómeno es real y estable, lo
que estaba mal era su interpretación.

### 2.2 Sobre la clave por salto no hay duplicados

```sql
WITH hop AS (SELECT id_transaccion, id_recurso, count(*) AS n
             FROM trazas_logs_v5 GROUP BY 1,2)
SELECT count(*) AS saltos, sum(n) AS filas, sum(n)-count(*) AS sobrantes,
       count_if(n>1) AS saltos_repetidos, max(n) AS max_rep
FROM hop;
-- 225 830 saltos · 225 830 filas · 0 sobrantes · 0 repetidos · max_rep = 1
```

**Corolario que evita una consulta cara:** si ningún par de filas coincide en
(`id_transaccion`, `id_recurso`), ningún par puede coincidir en *todas* las columnas.
La pregunta "¿son filas idénticas byte a byte?" queda respondida por deducción: **no
existen duplicados exactos**, porque no existen duplicados sobre una clave más gruesa.

### 2.3 La distribución de saltos coincide con la cadena de 4 servicios

| saltos por transacción | transacciones |
|--:|--:|
| 1 | 88 518 |
| 2 | 27 552 |
| 3 | 15 021 |
| 4 | 9 378 |

El máximo es **exactamente 4**, que es el número de servicios de la malla desplegada
(`catalog → orders → payments → auth`). Ninguna transacción produce 5 filas.

### 2.4 Una transacción de 4 saltos, en detalle

| `id_recurso` | `endpoint` | `source_service` | hora | `time_transaction` |
|---|---|---|---|--:|
| catalog-api-1 | /catalog-api/products | user-casual-bdb8f870 | 17:33:22 | 3 765 |
| orders-api-1 | /orders-api/checkout | catalog-api | 17:33:22 | 3 623 |
| payments-api-1 | /payments-api/checkout | orders-api | 17:33:25 | 346 |
| auth-api-1 | /auth-api/validate | payments-api | 17:33:25 | 291 |

Cuatro servicios distintos, cuatro *endpoints* distintos, latencias distintas, y un
`source_service` que encadena causalmente cada salto con el anterior. **Es la traza
propagada de una transacción, que es justo lo que la tesis quiere observar.**

### 2.5 No hay concentración temporal

Tasa según la métrica de Fase 1, por hora (25 horas):

| régimen | filas/hora | tasa |
|---|--:|---|
| diurno simulado | ~17 600 | 37,5 – 38,1 % |
| nocturno simulado | ~2 750 | 36,2 – 39,5 % |

Rango total **36,24 – 39,51 %**, sin una sola ráfaga. Un defecto de escritura
(reintentos de Spark, fallos de *commit*) sería **episódico**; una proporción estable a
lo largo de 25 horas y a través de dos regímenes de carga que difieren ×6 es una
**propiedad estructural** del tráfico, no un artefacto del pipeline.

> **Nota metodológica.** La primera versión de esta consulta devolvía exactamente
> `40.00 %` en las 25 horas. Esa uniformidad perfecta era un **artefacto de la propia
> consulta**: `count(...)*1.0/count(*)` en Trino produce un `DECIMAL` de escala 1, que
> trunca el cociente a 0,6 antes de restar. Repetida con `CAST(... AS DOUBLE)` aparece
> la dispersión real. Se deja registrado porque el error casi se convierte en el
> hallazgo principal.

---

## 3. Consecuencias sobre el plan

| tarea | efecto |
|---|---|
| **T-DUP2** (correlacionar duplicados con reinicios de Spark) | **Sin objeto.** Con 0 duplicados no hay serie que correlacionar. Se cierra como *premisa anulada*, no como *hecha* |
| **T-DUP3…T-DUP6** | La parte de duplicación decae. El barrido de `limits` de Spark sobrevive por mérito propio como **T-S1** |
| **Fase 7 §3.4** | **Corrección obligatoria.** El volumen de captura es de **~274 000 filas/día**, no "~169 000 deduplicadas". Cualquier horizonte de entrenamiento calculado sobre la cifra deduplicada queda **subestimado en ~38 %** |
| **Fase 5** | No hay sesgo que corregir en los estadísticos de ventana. Sí queda una definición que fijar: si la unidad de análisis es la **transacción** o el **salto**, porque difieren en un factor de 1,61 |
| **Fase 1 §2.1** | Se anota la corrección; el dato medido era correcto, la etiqueta "duplicados" no |

---

## 4. Lo que este resultado sí deja abierto

La relación filas/transacción (**1,61** de media) no es un defecto, pero **sí es una
variable del experimento**: depende del número de servicios de la malla y de su
topología. Una arquitectura en cadena de 4 saltos y otra en abanico producen
distribuciones de saltos distintas con el mismo volumen de peticiones. Eso conecta
directamente con el vector de complejidad de **Fase 3 §3.4** y debería figurar allí
como métrica derivada: *saltos por transacción* es un observable de la topología.
