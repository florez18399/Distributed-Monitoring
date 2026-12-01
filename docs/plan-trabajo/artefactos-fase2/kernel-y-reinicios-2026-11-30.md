# T-235 — ¿movió el kernel nuevo `E[S]`? Y lo que el control enseñó sobre los reinicios

**Fecha:** 2026-11-30 · **Tarea:** T-235 (paso 0 del camino crítico) · **Registro:** E-65, E-66, E-68, E-62
**Herramienta:** `banco-v2/tools/fase2/verificar-unidad.py` (tiempo propio, `--calentamiento`, `--dias`)

## Veredicto en tres líneas

1. **En conjunto, el kernel `7.0.0-44` NO movió `E[S]`.** El día simulado posterior al calentamiento
   se desplaza **+0,38 %** (mediana de los 25 nodos), contra una dispersión entre días de 2,11 %:
   **z = +0,21**, puesto 29 de 48. Un día corriente.
2. **Nodo a nodo, el día es atípico — pero un reinicio con el MISMO kernel también lo es.** 8 nodos con
   |z| > 2 (el control da 1 por día de media; solo 1 de 48 días llega a 8). El reinicio del 2026-11-09,
   con el kernel viejo, desplaza 4 nodos con magnitudes iguales (±10–18 %). **Cada reinicio de un pod
   sortea un nivel de `E[S]` que el nodo conserva días** (**E-68**). Con un reinicio de cada tipo no se
   puede atribuir al kernel ningún desplazamiento por nodo.
3. **Consecuencia operativa:** la calibración de T-225 se hace con datos **posteriores al último
   reinicio** (2026-11-30 20:30:56 en adelante) y vale **hasta el siguiente**. Y el veredicto de E-62
   queda rebajado: el A/B cambió la unidad **y** reinició `payments-api`.

## Cómo se llegó, incluido el error

**Primero, la prueba que había (por filas) — y su control negativo la tumbó.** `verificar-unidad.py`
comparaba las filas de después contra las de antes con el error estándar de la diferencia de medias.
Sobre el día posterior al reinicio dio 7 nodos «fuera». La misma prueba sobre una **frontera falsa** —el
2026-11-29 20:30:56, donde no cambió nada— dio **8 nodos fuera y 24 de 25 desvíos positivos, *p* <
0,0001, «SESGO SISTEMÁTICO»**. El error estándar por filas solo ve el ruido **dentro** de la ventana; el
banco tiene variabilidad **entre días simulados** (T-217, declarada) y una ventana de 1 h es **un** día.
La prueba sobreafirmaba. Sin el control, el resultado se habría leído como «el kernel movió 7 nodos».

**Después, la prueba por días.** Cada hora de reloj es un día simulado completo —todas las fases— y se
toma como **una** observación. El día 0 (20:30:56 → 21:30:56, tras 30 min de calentamiento) se compara
contra las 48 horas previas al reinicio, por nodo (z sobre la dispersión entre días) y en conjunto. El
criterio se calibra contra sí mismo: cada día previo contra los otros 47 da la tasa de falsas alarmas.
Queda en la herramienta como `--dias 48`.

**El calentamiento se midió, no se supuso.** En tramos de 10 min tras el reinicio: 10–20 min, 18 de 25
positivos (*p* = 0,043, mediana +2,7 %); 20–30 min, *p* = 0,42 (+2,4 %); 30–40 min, mediana −1,1 %. Se
descartan **30 min**. (Los tramos de 10 min son un sexto de día y su dispersión por nodo es ±15 %: no
sirven para veredicto, solo para ver la caída.)

**El tiempo propio (E-65) se validó con un caso de respuesta conocida, el A/B de E-62:** sale fuera
solo `payments-api` (+16,9 %, 119,3 → 139,5 ms, el efecto entero), y sus llamadores vuelven a la banda
(`orders-api` −0,1 %, `catalog-api` +3,1 %). La prueba de signos pasa de *p* = 0,043 a 0,23.

## Los dos reinicios, nodo a nodo (tiempo propio, día simulado completo)

Negrita = |z| > 2. Columnas de la izquierda: reinicio del **2026-11-30** (kernel `-42` → `-44`), día
20:30:56–21:30:56 contra las 48 h previas. Columna derecha: reinicio del **2026-11-09 23:10:50** (mismo
kernel `-42`), día 23:40:50–00:40:50 contra sus 48 h previas, antes de que T-228 tocara nada (02:42 del
11-10).

| arq | nodo | media 48 días (ms) | sd entre días | día 0 (ms) | dif | z | reinicio 11-09 (mismo kernel): dif · z |
|---|---|--:|--:|--:|--:|--:|--:|
| a | `auth-api` | 11.01 | 1.2 % | 11.05 | +0.4 % | +0.33 | **+6.6 %** · +3.88 |
| a | `catalog-api` | 16.28 | 4.4 % | 16.10 | -1.1 % | -0.24 | -6.4 % · -0.76 |
| a | `orders-api` | 42.65 | 2.7 % | 44.62 | +4.6 % | +1.74 | -5.0 % · -1.38 |
| a | `payments-api` | 119.96 | 2.2 % | 119.51 | -0.4 % | -0.17 | +4.5 % · +1.78 |
| b | `edge-api` | 21.34 | 4.7 % | 20.71 | -3.0 % | -0.63 | -6.8 % · -0.76 |
| b | `inventory-api` | 19.34 | 4.5 % | 17.54 | **-9.3 %** | -2.09 | -4.4 % · -0.55 |
| b | `ledger-api` | 10.76 | 2.0 % | 10.31 | **-4.2 %** | -2.08 | -3.3 % · -1.02 |
| b | `pricing-api` | 65.59 | 4.0 % | 66.47 | +1.3 % | +0.34 | -10.4 % · -1.22 |
| c | `audit-c` | 6.54 | 0.5 % | 6.60 | +0.8 % | +1.59 | +0.2 % · +0.27 |
| c | `auth-c` | 8.79 | 1.4 % | 8.80 | +0.1 % | +0.07 | -1.3 % · -0.72 |
| c | `basket-c` | 35.20 | 2.7 % | 39.58 | **+12.4 %** | +4.52 | **-12.3 %** · -2.30 |
| c | `front-c` | 25.73 | 4.0 % | 25.54 | -0.7 % | -0.18 | -1.4 % · -0.15 |
| c | `index-c` | 17.36 | 3.1 % | 17.59 | +1.3 % | +0.43 | -3.4 % · -0.89 |
| c | `ledger-c` | 13.70 | 1.7 % | 14.44 | **+5.5 %** | +3.20 | -2.0 % · -0.61 |
| c | `price-c` | 128.99 | 3.2 % | 141.18 | **+9.5 %** | +2.97 | **-17.7 %** · -3.43 |
| c | `search-c` | 51.97 | 4.3 % | 49.46 | -4.8 % | -1.11 | -0.4 % · -0.06 |
| d | `archive-d` | 5.02 | 0.8 % | 5.05 | +0.8 % | +0.91 | +0.1 % · +0.12 |
| d | `audit-d` | 9.08 | 1.1 % | 9.19 | +1.2 % | +1.07 | -0.1 % · -0.08 |
| d | `catalog-d` | 44.05 | 4.0 % | 37.58 | **-14.7 %** | -3.64 | -0.9 % · -0.15 |
| d | `edge-d` | 31.33 | 4.1 % | 31.03 | -1.0 % | -0.23 | -0.8 % · -0.08 |
| d | `inventory-d` | 21.45 | 2.0 % | 24.29 | **+13.2 %** | +6.61 | -3.7 % · -1.09 |
| d | `ledger-d` | 17.58 | 3.1 % | 17.79 | +1.2 % | +0.38 | -0.0 % · -0.00 |
| d | `order-d` | 49.67 | 2.6 % | 49.43 | -0.5 % | -0.18 | **+16.7 %** · +4.29 |
| d | `payment-d` | 159.02 | 3.0 % | 150.31 | -5.5 % | -1.81 | -10.0 % · -1.68 |
| d | `session-d` | 12.55 | 2.0 % | 13.12 | **+4.5 %** | +2.31 | -9.6 % · -1.17 |

| | reinicio 11-30 (kernel nuevo) | reinicio 11-09 (mismo kernel) |
|---|--:|--:|
| desplazamiento de conjunto | **+0,38 %** (z +0,21) | **−2,25 %** (z −0,48) |
| nodos con \|z\| > 2 | 8 | 4 |
| control: media de nodos \|z\| > 2 por día | 1,0 | 1,3 |
| control: días previos con al menos esa cifra | 1 de 48 | 3 de 48 |

`basket-c` y `price-c` salen en **los dos** reinicios y con **signo contrario** (−12 / −18 % el 11-09,
+12 / +9 % el 11-30): no es un nodo «roto» ni un efecto con dirección, es un **sorteo** por reinicio. La
referencia del 11-09 contiene a su vez otro reinicio del host (2026-11-07 21:18), lo que puede explicar
su control más ruidoso (máximo 15 nodos en un día); no se ha comprobado día a día.

## Lo que esto hace a E-62

El A/B del 2026-11-17 cambió la unidad de `payments-api` **y lo reinició**, y volvió a reiniciarlo al
revertir. Los reinicios conocidos de ese nodo **sin** cambio de unidad lo movieron **+4,5 %** (11-09) y
**−0,4 %** (11-30); el del A/B, **+16,9 %**, y la reversión lo devolvió a su nivel. `payments-api` es
estable ante reinicios y el A/B es el caso atípico, así que **la unidad sigue siendo la explicación más
probable**. Pero el sorteo llega a ±18 % en otros nodos, y con dos reinicios de control no se descarta.
**E-62 pasa de «probado» a «probable, con el confusor de reinicio sin descartar».** Lo que discrimina es
un diseño **ABAB con reinicios placebo**: reiniciar `payments-api` varias veces a 10 ms sin cambiar nada,
y alternar con 15 ms, ≈ 1,5 h de reloj por brazo. Cambia el banco y **no** está autorizado.

**Lo que no cambia:** T-228 sigue cerrada — su checkpoint se sustituyó por «unidad uniforme y `E[S]`
medido», que no depende de si la unidad es neutra. Y la predicción de T-232 (`pricing-api`/`price-c`,
`q` = 35 ms) sigue siendo falsable, pero ahora **tiene que separarse del sorteo de reinicio**.

## Consecuencias para el camino crítico

- **T-225:** la tabla `MEDIDO` del modelo se sustituye con datos **posteriores a 2026-11-30 20:30:56**,
  no de las 48 h previas: el reinicio sorteó niveles nuevos.
- **T-214a redespliega, y redesplegar sortea otra vez.** El punto de operación se calcula con un sorteo
  y se aplica sobre otro. Por eso T-214c —la segunda iteración con `E[S]` **medido** después del
  despliegue— deja de ser una corrección fina y pasa a ser **imprescindible**, y ningún despliegue
  puede ocurrir entre T-214c y las campañas sin repetir la medición.
- **Fase 4, `#12 fail-stop` (`PodChaos`):** un pod muerto vuelve con otro sorteo. La ventana posterior a
  la recuperación tendrá un `E[S]` distinto **sin anomalía**: o se excluye, o se etiqueta como
  «recuperado, línea base nueva».
- **Hipótesis del mecanismo, sin verificar:** compilación JIT de V8 distinta por proceso, disposición de
  memoria, o la CPU en la que cae el proceso respecto a la contabilidad CFS. Se distingue reiniciando
  **un** nodo varias veces y midiendo si el nivel cambia en cada reinicio.
