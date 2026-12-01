# Revalidación del corpus tras el fin de semana — 2026-09-15

> ⚠️ **El corpus que sostiene estas cifras está marcado para purga (2026-09-26).** Las mediciones
> siguen siendo válidas como registro de lo que el banco hacía entre el 09-11 y el 09-15, y son la
> justificación de los cambios desplegados el 09-26 (variabilidad declarada, plazos anidados, pool por
> arquitectura). **No se pueden reproducir** una vez ejecutada la purga.

**Versión del plan:** 0.18.0 · **Corpus:** `banco.trazas`, 2026-09-09 06:10 → 2026-09-15 02:00 UTC
(6 458 773 filas en total; tramo limpio desde **2026-09-11 01:35**, cuando `payments-api` quedó
con `en_vuelo = 5`). **Método:** consultas sobre ClickHouse y reconstrucción del reloj simulado de
cada fila a partir del arranque del generador (`2026-09-09T05:57:52Z`, `TIME_ACCELERATION = 150`).
Scripts en el *scratchpad* de la sesión; las consultas clave se reproducen al final.

---

## 1. Respuesta corta

| pregunta | respuesta medida |
|---|---|
| ¿Por qué no hay errores? | **Sí los hay, pero solo en el pico laborable y en 2 de 8 servicios.** Error total 0,4–0,8 % por semana simulada. **0 errores en el 100 % de las horas nocturnas y en el 99,6 % de las de fin de semana.** Además, el modo de fallo dominante de `payments-api` (status 0, abortado por el llamador) **no cuenta como 5xx** y era invisible en los paneles |
| ¿Las tendencias son «normales»? | Son **las declaradas**, con fidelidad casi perfecta — y ese es el problema: R² = 0,96–0,97 contra la curva; el total semanal varía **0,66 %** entre semanas. El «normal» es periódico y estacionario por construcción |
| ¿Se cumplen los tiempos simulados? | **Sí.** Pico laborable a las 12 h sim, pico de fin de semana a las 17–18 h, ciclo semanal de 7 h reales. El reloj reconstruido coincide con el log del generador al minuto |
| ¿Chaos Mesh reduce el riesgo? | **Solo en parte, y no el riesgo que usted describe.** Chaos Mesh aporta el *test set* (anomalías con *ground truth*); no hace más realista la línea base. Inyectar fallos sobre un «normal» tan regular produce anomalías **triviales de detectar** `[Wu-2021-Benchmark]`. Hacen falta las dos palancas — ver §5 |

---

## 2. Tiempos simulados — se cumplen

Llegadas externas por hora simulada, promediadas sobre 20 semanas simuladas:

| | pico medido | pico declarado |
|---|---|---|
| laborable | **12 h** (584 llegadas/h sim), luego 13 h y 11 h | meseta 12–13 h (`CURVA_LABORAL`) |
| fin de semana | **17 h** (265), luego 18 h y 16 h | 18 h (`CURVA_FINDE`) |

Ajuste de las llegadas contra la curva declarada, 3 315 horas simuladas por arquitectura:

| | R² vs `m` | R² vs `m²` | autocorrelación lag 24 h | lag 168 h |
|---|---|---|---|---|
| arq-a | 0,955 | **0,963** | 0,77 | 0,72 |
| arq-b | 0,970 | **0,974** | 0,77 | 0,72 |

**Hallazgo E-23 — el multiplicador no es lineal.** `RateController` escala a la vez el *pool* de
personas (`max(1, int(10·m))`) y el intervalo entre peticiones (`0,5/m`), así que la carga efectiva
va como **≈ m²**, con escalones enteros. La curva declara un rango valle→pico de **10×** (0,10 → 1,00);
el medido es **67×** (9,3 → 624 llegadas/h sim). No es un defecto del dato, pero sí de lo que el
manifiesto *dice*: quien lea `0,10` subestima el contraste real del ciclo en un factor ~7.

---

## 3. Por qué casi no hay errores

### 3.1 El error es una función del reloj

| fase (semanas 4–19) | horas sin ningún error | error medio |
|---|---|---|
| arq-a · día laborable | 64,8 % | 0,536 % |
| arq-a · noche | **100 %** | **0** |
| arq-a · fin de semana | **99,6 %** | 0,004 % |
| arq-b · día laborable | 55,6 % | 0,334 % |
| arq-b · noche | **100 %** | **0** |
| arq-b · fin de semana | **99,7 %** | 0,002 % |

Perfil medio de martes: error de arq-a 0,23 % a las 8 h, **2,36 % a las 12 h**, 0,05 % a las 17 h, 0
desde las 20 h. Es la consecuencia directa de D-2.3: el error **emerge** de la cola de la carga contra
`en_vuelo`, y fuera del pico ρ es demasiado baja para que ocurra. El diseño hace exactamente lo que se
le pidió; lo que no se le pidió es variabilidad **entre** días.

### 3.2 Solo 2 de 8 servicios producen error propio

Tramo limpio (2026-09-11 01:35 → 09-15):

| servicio | filas | 5xx | shed | dependencia | degradado | **abortada (st 0)** | 4xx | p50 | p95 | p99 |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| a/catalog-api | 417 543 | 0,41 % | 0 | 0,41 % | 0 | 0 | 1,00 % | 18 | 1 149 | 2 082 |
| a/orders-api | 185 237 | 1,04 % | 0 | 1,04 % | 0 | 0 | 0,10 % | 199 | 1 659 | 2 515 |
| a/payments-api | 92 518 | 0,13 % | 0,13 % | 0 | 0 | **1,94 %** | 0 | 728 | 1 989 | 2 499 |
| a/auth-api | 91 607 | 0 | 0 | 0 | 0 | 0,02 % | 0,18 % | 11 | 16 | 35 |
| b/edge-api | 457 283 | 0 | 0 | 0 | 0,72 % | 0 | 0,99 % | 316 | 1 126 | 1 435 |
| b/inventory-api | 452 766 | 0 | 0 | 0 | 0 | 0 | 0 | 23 | 106 | 192 |
| b/pricing-api | 452 764 | 0,73 % | 0,72 % | 0 | 0 | 0 | 0 | 293 | 1 071 | 1 369 |
| b/ledger-api | 450 812 | 0 | 0 | 0 | 0 | 0 | 0 | 10 | 17 | 79 |

`auth-api`, `inventory-api` y `ledger-api` **nunca** producen error propio: su ρ en el pico no llega
al codo. Para Fase 7 son columnas cuya variable dependiente es idénticamente cero.

### 3.3 E-21 — el fallo dominante de `payments-api` no era un 5xx

1 796 filas de `payments-api` tienen `status_response = 0`, `flags_envoy = 'DC'` y
`time_transaction` entre 2 414 y 2 573 ms (mediana 2 499). Es el **mecanismo B** — el `timeout_ms`
de 2 500 ms de la arista `orders → payments` — visto desde el servicio llamado: `orders-api` aborta,
el Envoy de `payments-api` registra la conexión cortada. La cascada de A **no la inicia el shedding
(0,13 %) sino el timeout (1,94 %)**: es el régimen 2 de `BITÁCORA` §19.2 (*gray failure*: el
servicio se ve sano en su propia tasa de 5xx).

Consecuencias, ya corregidas o registradas:

- Toda tasa de error definida como `status >= 500` (panel 6.1, `tasa_error` del catálogo) **no la
  veía**. → estadístico nuevo `tasa_abortada` en `tools/ventaneo/catalogo.py`.
- `lat_p95`/`lat_p99` de `payments-api` están **acotados por el timeout**, no por el servicio: el p99
  = 2 499 ms es el `timeout_ms`, no una propiedad del nodo.
- La comprobación «un 503 sin `causa_error` ni `flags_envoy` es un defecto» sigue siendo válida, pero
  el caso `status 0 + DC` necesita su propia etiqueta de *ground truth*.

### 3.4 Evolución por semana simulada

| semanas | arq-a error | arq-b error | nota |
|---|---|---|---|
| 0–5 | **0 %** | 0,49–0,62 % | antes de subir la carga de `payments-api` (arq-a sin variable dependiente, `BITÁCORA §24.1`) |
| 6 | 0,46 % | 0,42 % | cambio a mitad de semana |
| 7–19 | 0,56–0,96 % | 0,28–0,44 % | régimen actual, estable |

La variación semana a semana del error (arq-a 0,56 → 0,96 %) es mayor que la del volumen (±0,7 %):
el error vive en la cola, y la cola es sensible a pocas ráfagas. Es la única fuente real de
variabilidad entre semanas que tiene hoy el banco.

---

## 4. Uniformidad — por qué todos los días se parecen

La uniformidad que usted observa en Grafana es real y medible:

1. **La intensidad λ(t) es determinista y estrictamente periódica.** Misma curva, mismo
   `FACTOR_DIA`, sin ruido sobre el multiplicador, sin festivos, sin tendencia, sin cambio de régimen.
   El total semanal de llegadas varía un **0,66 %** entre semanas simuladas (CV sobre 4 semanas
   completas de arq-a).
2. **La única estocasticidad es de corto plazo.** Dentro de una misma celda (día, hora) el CV entre
   semanas es ~16–17 % y el índice de dispersión var/media es **2,7–3,7** (sobredispersión respecto a
   Poisson, compatible con que las sesiones de persona agrupan peticiones). Es variación de corto
   plazo alrededor de un ciclo que se repite idéntico en esperanza.
3. **`TEMPORAL_EVENTS=[]` y `ANOMALY_PROFILES=[]`** en el despliegue: los dos mecanismos de evento del
   generador están apagados.
4. **Cero experimentos de Chaos Mesh.** 23 CRDs registrados, **0** objetos `PodChaos`,
   `NetworkChaos`, `StressChaos`, `HTTPChaos`, `IOChaos`, `TimeChaos`, `Workflow` o `Schedule`.
5. **Las dos arquitecturas comparten reloj.** Correlación de llegadas por hora entre arq-a y arq-b:
   **0,968**. No es un defecto para comparar, pero significa que no hay ninguna diferencia de
   comportamiento temporal entre arquitecturas — la respuesta del usuario a D-B («si tiene tráfico
   de madrugada o no es algo propio de cada arquitectura») no está implementada.

### 4.1 E-22 — de noche el tráfico alterna entre arquitecturas

77 horas simuladas sin ninguna fila (≈2,3 %), **todas entre las 22 h y las 9 h simuladas**, con
huecos de hasta **530 s reales** (3,5 h simuladas). No es pérdida de ingesta: con `m ≈ 0,1` el
*pool* es **una sola persona**, que elige `arq-a` o `arq-b` al azar para toda su sesión. Mientras esa
persona está en una, la otra no recibe nada. Consecuencias:

- De noche las dos arquitecturas **no son observadas simultáneamente**: la comparación nocturna
  compara ventanas distintas.
- Las ventanas vacías **no existen como filas** en `banco.series` (el `GROUP BY` no las emite): un
  dataset las ve como NaN implícito, no como `n_filas = 0`. Mismo defecto en el explorador 6.5 → E-26.

**Mejora propuesta:** *pool* por arquitectura (o `max(1, …)` por arquitectura), que además es el
primer paso para que cada arquitectura tenga su propio perfil de tráfico (RTA de D-B).

---

## 5. ¿Chaos Mesh reduce el riesgo de un banco poco dinámico?

**Separar dos riesgos distintos**, porque Chaos Mesh ataca solo uno:

| riesgo | qué lo produce | qué lo resuelve |
|---|---|---|
| **R-α · No hay anomalías que detectar** (sin *test set*, sin *ground truth*) | 0 campañas ejecutadas; T-216 sin construir | **Chaos Mesh** (L1/L2) + actuador de campaña (T-216) + descriptor T-210 |
| **R-β · La línea base es demasiado regular** — cualquier desviación es trivialmente detectable y los 4 modelos empatan | λ(t) determinista y periódica; error solo en el pico; 3/8 servicios con variable dependiente nula | **Variabilidad de la línea base** declarada como normal: no la aporta Chaos Mesh |

Si se inyecta Chaos Mesh sobre la línea base actual, el resultado esperable es el que describe
`[Wu-2021-Benchmark]`: anomalías tan separadas de un «normal» casi determinista que **un umbral
sobre una sola columna las detecta**, los modelos profundos no se diferencian y la comparación de la
tesis pierde poder. Es el mismo argumento de §19.3 de `ESTADO-ACTUAL` (una línea base con error cero
rompe el experimento), llevado del error al **tiempo**. Y `[Kim-2022-PA]` añade que con
*point-adjust* ese empate se infla todavía más.

**Recomendación — las dos palancas, en este orden:**

1. **Línea base con variabilidad declarada (Fase 2, antes de las campañas).** Todo esto es «normal»
   para el detector y va etiquetado como tal:
   - ruido de baja frecuencia sobre el multiplicador (p. ej. proceso de Ornstein-Uhlenbeck o factor
     log-normal por día) — rompe la identidad entre semanas sin romper el ciclo;
   - deriva lenta del nivel (*concept drift* benigno, `[Blazquez-2021]`) y días atípicos (festivo,
     cierre de mes);
   - **perfil de tráfico por arquitectura** (RTA de D-B): p. ej. una arquitectura con carga batch
     nocturna — la misma curva para todas es hoy un confusor del eje de complejidad;
   - *pool* por arquitectura (E-22).
2. **Chaos Mesh como fuente del *test set* (Fase 4, T-215/T-216)** con el diseño que lo hace
   informativo y no trivial:
   - **intensidad graduada**, no ON/OFF — `StressChaos` con carga creciente o rampa de `carga.media`
     (D-H), para que exista una zona gris entre normal y anómalo `[Gunawi-2018]`;
   - **inicio aleatorizado y fase del ciclo como covariable** (§23.1 de `ESTADO-ACTUAL`: un fallo en
     fin de semana no produce el mismo contraste que uno en el pico);
   - **fallos que no mueven la tasa de error**: `NetworkChaos` con latencia moderada, gray failure
     `[Huang-2017]`, *limplock* — los que separan a un modelo multivariante de un umbral;
   - apuntar también a los 6 nodos **sin** variable dependiente propia: una anomalía en `ledger-api`
     sobre una línea base plana es trivial; en `pricing-api` sobre una línea base con shedding, no.

Coste de recursos: no es la restricción. Nodo al 10 % de CPU y 63 % de RAM; Chaos Mesh mide 75 Mi.

---

## 6. Hechos del host que conviene saber

- **Swap al 100 % (4 095/4 095 Mi) — no es el banco.** `llama-server` ocupa 3,6 GB de swap y `llmster`
  254 MB. Presión de memoria (PSI) = 0. Es un **coinquilino del host fuera del banco**: si se activa
  durante una campaña, su CPU/memoria contamina las trazas (lección de T-031). Registrar como
  covariable o apagarlo durante capturas definitivas (E-24).
- Los 26 pods del banco llevan 4–14 días con **0 reinicios** (salvo Grafana: 1, hace 4 d).
- Resolución temporal: `event_timestamp` sale de `%START_TIME%` de Envoy con **resolución de 1 s**
  (el `DateTime64(3)` siempre termina en `.000`). Suficiente para W ≥ 30 s; a tener en cuenta si se
  baja la ventana.

---

## 7. Consultas de referencia

```sql
-- hora simulada de una fila (generador arrancado 2026-09-09 05:57:52, 150 s/h sim)
WITH (toUnixTimestamp64Milli(event_timestamp)/1000.0
      - toUnixTimestamp(toDateTime('2026-09-09 05:57:52','UTC'))) / 150.0 AS sim_h
SELECT zona, toUInt32(floor(sim_h)) AS hsim,
       countIf(id_consumer LIKE 'external%') AS entradas, count() AS filas,
       countIf(status_response >= 500 OR status_response = 0 OR causa_error = 'degradado') AS errores
FROM banco.trazas GROUP BY zona, hsim ORDER BY zona, hsim;

-- el modo de fallo que el 5xx no ve
SELECT id_recurso, flags_envoy, count(), quantiles(0.5, 0.99)(time_transaction)
FROM banco.trazas WHERE status_response = 0 GROUP BY ALL;
```

> **Limitación:** el reloj simulado no está en la traza; se reconstruye del `startTime` del pod del
> generador. Si el generador se reinicia, la fórmula cambia de origen. Mejora propuesta (E-25):
> registrar el reloj (origen y aceleración) en ClickHouse para que la fase del ciclo sea consultable.
