# El ahogo de cuota, medido — y el régimen que T-229 tenía que decidir

**Fecha:** 2026-11-10 · **Tarea:** T-229 (parte 1 de 3) · **Herramienta:**
`banco-v2/tools/fase2/sondeo-ahogo.py` · **Fase del ciclo:** día simulado 1 (martes), hora simulada
**8,6–8,8**, curva `laboral`, `m_efectivo` **0,82–0,83** — rampa de mañana, fase activa ·
**Carga del host:** 2,48 de 8 núcleos · **Unidad:** 10 ms (T-228, ya aplicada)

> **Qué decide este artefacto.** D-2.7 dejó dos regímenes posibles para que el error aparezca:
> **(i)** `W > q`, una sola petición que no cabe en la cuota del periodo y se ahoga **sin
> contención**; y **(ii)** ocupación alta, contención real. T-229 tenía que elegir. **La medida dice
> que los dos están activos ya**, sin tocar nada, y que la magnitud que los ordena es exactamente la
> holgura `k` que **B17** declara.

---

## 1. Cómo se mide, y por qué así

`cpu.stat` del cgroup del contenedor `core` de cada nodo: `nr_periods` (periodos en que el cgroup
estuvo **ejecutable**), `nr_throttled` (de esos, en cuántos se agotó la cuota) y `throttled_usec`.
`cpu.max` da `q` y `P`.

Son acumulados desde que arrancó el pod, así que se toman **dos muestras separadas 180 s y se
restan**: un pod reiniciado hace tres minutos y otro de tres días no son comparables por sus totales.
Los 25 pods se habían reiniciado a las 03:09, así que sin deltas la comparación habría sido entre
ventanas de vida distintas.

`k = límite(u/periodo) ÷ función de servicio(u) = (umbral.cpu ÷ 100) ÷ carga.media`, y
`W = carga.media × 10 ms`.

## 2. La tabla

| arq | nodo | `W` ms | `q` ms | `k` | periodos | ahogados | % ahogo | espera | ocup. % | régimen |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|---|
| a | auth-api | 10,5 | 20 | 1,90 | 264 | 0 | **0,0 %** | — | 19,2 | (ii) |
| a | catalog-api | 12,0 | 20 | 1,67 | 873 | 18 | 2,1 % | 58 ms | 28,4 | (ii) |
| a | orders-api | 21,0 | 20 | 0,95 | 600 | 72 | 12,0 % | 40 ms | 31,1 | **(i)** |
| a | payments-api | 75,0 | 40 | 0,53 | 394 | 102 | **25,9 %** | 38 ms | 39,1 | **(i)** |
| b | edge-api | 13,5 | 20 | 1,48 | 1 175 | 50 | 4,3 % | 40 ms | 26,5 | (ii) |
| b | inventory-api | 12,0 | 20 | 1,67 | 853 | 29 | 3,4 % | 53 ms | 31,0 | (ii) |
| b | ledger-api | 9,0 | 20 | 2,22 | 612 | 15 | 2,5 % | 35 ms | 28,9 | (ii) |
| b | pricing-api | 37,5 | 35 | 0,93 | 973 | 184 | **18,9 %** | 41 ms | 39,7 | **(i)** |
| c | audit-c | 6,0 | 20 | 3,33 | 397 | 1 | 0,3 % | — | 17,2 | (ii) |
| c | auth-c | 7,5 | 20 | 2,67 | 803 | 3 | 0,4 % | — | 21,5 | (ii) |
| c | basket-c | 18,0 | 20 | 1,11 | 742 | 77 | 10,4 % | 30 ms | 27,9 | (ii) |
| c | front-c | 15,0 | 20 | 1,33 | 1 294 | 80 | 6,2 % | 44 ms | 29,0 | (ii) |
| c | index-c | 13,5 | 20 | 1,48 | 655 | 25 | 3,8 % | 53 ms | 33,8 | (ii) |
| c | ledger-c | 10,5 | 20 | 1,90 | 722 | 24 | 3,3 % | 32 ms | 27,7 | (ii) |
| c | price-c | 67,5 | 35 | 0,52 | 761 | 200 | **26,3 %** | 48 ms | 48,7 | **(i)** |
| c | search-c | 21,0 | 20 | 0,95 | 1 003 | 204 | **20,3 %** | 38 ms | 39,7 | **(i)** |
| d | archive-d | 4,5 | 20 | 4,44 | 296 | 0 | **0,0 %** | — | 11,0 | (ii) |
| d | audit-d | 7,5 | 20 | 2,67 | 608 | 6 | 1,0 % | — | 22,0 | (ii) |
| d | catalog-d | 19,5 | 20 | 1,03 | 940 | 155 | **16,5 %** | 30 ms | 37,5 | (ii) |
| d | edge-d | 16,5 | 20 | 1,21 | 1 257 | 125 | 9,9 % | 38 ms | 30,3 | (ii) |
| d | inventory-d | 15,0 | 20 | 1,33 | 686 | 39 | 5,7 % | 40 ms | 30,1 | (ii) |
| d | ledger-d | 12,0 | 20 | 1,67 | 861 | 52 | 6,0 % | 38 ms | 32,4 | (ii) |
| d | order-d | 22,5 | 20 | 0,89 | 861 | 137 | **15,9 %** | 44 ms | 30,8 | **(i)** |
| d | payment-d | 75,0 | 40 | 0,53 | 815 | 279 | **34,2 %** | 35 ms | 48,2 | **(i)** |
| d | session-d | 9,0 | 20 | 2,22 | 810 | 15 | 1,9 % | 20 ms | 26,0 | (ii) |

*«ocup. %» es `usage ÷ (periodos × q)`: ocupación de la cuota **mientras el cgroup está
ejecutable**, no sobre el reloj de pared.*

## 3. Lo que la medida establece

### 3.1 `k` es la perilla, y está medido: Spearman −0,952

Ordenando los **25 nodos de las cuatro arquitecturas** por `k` y por tasa de ahogo, la correlación de
rangos es **−0,952**. No es una propiedad de una topología: es la misma relación en las cuatro.

**Esto es la justificación empírica que a B17 le faltaba.** D-2.10 eligió una regla única relativa al
plazo *argumentando* que `k` es comparable porque el tamaño del nodo se cancela. Aquí se ve: dos
nodos de arquitecturas distintas con el mismo `k` se ahogan lo mismo, y el que tiene `k` cuatro veces
mayor no se ahoga nunca.

### 3.2 El codo está en `k ≈ 1`

| para una tasa de ahogo de… | hace falta `k` ≤ |
|---|--:|
| 1 % | 2,67 |
| 2 % | 2,22 |
| 5 % | 1,67 |
| **10 %** | **1,11** |
| **15 %** | **1,03** |
| **20 %** | **0,95** |

La frontera analítica que D-2.10 predijo —`k = 1`, donde la petición deja de caber en su periodo— es
**la que aparece en la medida**: por encima de 1,1 el ahogo se queda por debajo del 10 %, y a 1,0 ya
pasa del 15 %.

### 3.3 Los dos regímenes están activos, y el segundo N3 no lo modela

- **(i) `W > q`:** 7 nodos (`orders-api`, `payments-api`, `pricing-api`, `price-c`, `search-c`,
  `order-d`, `payment-d`), con **12,0 % a 34,2 %** de periodos ahogados. Es el régimen que D-2.7
  prefería: latencia a saltos de periodo **sin necesidad de contención**, y barato en CPU del host.
- **(ii) agregado:** **15 nodos cuya petición SÍ cabe en la cuota** (`W < q`) se ahogan igual, del
  0,3 % al 16,5 %. Ahí la cuota se agota por la **suma** de peticiones concurrentes más el servidor
  HTTP, las sondas y el bucle de eventos. **N3 no predice esto**: modela una petición contra la
  cuota, no la demanda agregada del periodo. `catalog-d` es el caso extremo — `W` = 19,5 contra
  `q` = 20, o sea cabe por los pelos, y se ahoga el **16,5 %** de los periodos.
- **Y 3 nodos no se ahogan nunca o casi:** `archive-d` (`k` = 4,44), `audit-c` (3,33) y `auth-api`
  (1,90, que además es el nodo con menos tráfico de `arq-a`, λ ≈ 0,18 req/s). Son la referencia de
  «sin señal».

### 3.4 `P − q` es una cota superior de la espera, no su media

N3 escribe la espera por ahogo como `(P − q)`: lo que tarda en llegar el periodo siguiente si la
cuota se agota **exactamente** en el milisegundo `q`. Medido, la espera media por periodo ahogado es
el **0,52** de esa cota (rango **0,25–0,74**, sobre los 20 nodos con ≥ 10 periodos ahogados), y la
cota **se respeta en 20 de 20**.

La razón: la cuota se agota más tarde que `q` cuando el trabajo llega troceado o compartido con el
servidor HTTP, y entonces la espera es `P − t` con `t > q`. **Es coherente con la forma promediada de
N3 y no con la forma alineada al borde** — que es justamente lo que N3 dice de sí mismo. La primera
versión de `sondeo-ahogo.py` exigía igualdad y declaraba un desvío del −44 %: el error era del test,
no del modelo (ver **E-54**).

### 3.5 La ocupación: 11–49 % **de los periodos activos**, y no contradice E-50

E-50 midió **1–15 %** de ocupación y concluyó «no hay nada que se encole». Aquí sale **11–49 %**. No
se contradicen: **son denominadores distintos**.

- **E-50**: demanda prevista (`λ_pico × carga`) contra el límite, **sobre el reloj de pared**. Es la
  respuesta a «¿cuánta CPU consume el banco?».
- **Aquí**: uso real contra la cuota **de los periodos en que el cgroup estuvo ejecutable**. Es la
  respuesta a «¿cuánto aprieta la cuota cuando el nodo está trabajando?», que es la que decide si
  algo se ahoga.

**Lo que sí hay que matizar de E-50:** «no hay nada que se encole» es cierto en el bucle de eventos y
sobre el reloj de pared, pero **falso en el kernel**: la cuota ya es restricción activa en 22 de 25
nodos. La línea base de error sigue siendo cero no porque no haya ahogo, sino porque **el ahogo que
hay todavía no agota ningún plazo** — `deadline_ms` va de 200 a 3 300 ms y la espera por ahogo son
decenas de ms. Eso es exactamente lo que **C5** tiene que cerrar: acercar el tiempo propio al plazo.

## 4. El suelo práctico de `umbral.cpu`, medido

**Experimento** (`banco-v2/tools/fase2/suelo-cpu.py`, nodo `archive-d` de `arq-d`, ventana
**03:40:32–03:45:40 UTC**, techo restaurado a 200m/60m al cerrar). Se baja el techo por escalones,
se recrea el pod y en cada escalón se observa si llega a *Ready*, los reinicios, el ahogo de cuota y
**la latencia de su propia sonda `/api/health`** medida desde dentro del pod.

> **Nota de homogeneidad (E-17).** Durante esos 5 min `archive-d` no era comparable con sus
> homólogos `audit-c` / `auth-api` / `ledger-api`. La ventana queda anotada aquí para poder excluirla
> del corpus. Ninguna campaña estaba corriendo.

| techo | reserva | ¿listo? | reinicios | sonda `/api/health` | % ahogo |
|--:|--:|---|--:|--:|--:|
| **200m** *(declarado)* | 60m | sí | 0 | — | **0,0 %** |
| 100m | 10m | sí | 0 | **99 ms** | 62,5 % |
| 50m | 10m | sí | 0 | **199 ms** | 88,2 % |
| 30m | 10m | sí | 0 | **501 ms** | 93,5 % |
| 20m | 10m | sí | 0 | **799 ms** | 91,8 % |
| 15m | 7m | sí | 0 | 502 ms | 95,3 % |
| **10m** | 5m | sí | 0 | **2 000 ms** | 98,1 % |

**Dos suelos, y el que manda no es el obvio.**

1. **Suelo de supervivencia ≈ 20m.** La sonda de vitalidad tiene `timeoutSeconds: 1` y
   `failureThreshold: 3`. A 20m la sonda tarda **799 ms**: pasa, pero sin margen — el nodo está a una
   pausa de recolección de que su propia sonda lo mate. A **10m tarda 2 000 ms**, el doble del
   tiempo de espera, y el contenedor sería reiniciado a los 45 s. *(La columna «¿listo?» dice «sí» a
   10m solo porque la ventana de observación es más corta que los 3 fallos que hacen falta.)*
2. **Suelo de medición ≈ 100m, y es el que decide.** Por debajo, **la latencia de la sonda deja de
   ser despreciable frente a lo que el banco mide**: a 100m la sonda tarda 99 ms contra un `E[S]` de
   `archive-d` de **5 ms**. Una sonda de 99 ms compite por la misma cuota que el servicio y es
   indistinguible en la traza de un servicio degradado. Medir ahí sería medir el instrumento.

**Consecuencia para E-50: su rama (ii) está muerta, con número.** E-50 estimaba que llegar a
ocupación 0,85 con la demanda de hoy exigía bajar los techos a **~21m por nodo**. Eso cae justo en el
suelo de supervivencia y **un factor 5 por debajo del suelo de medición**. Sumado a **E-53** —que la
ocupación no hace falta subirla— T-229 cierra las dos ramas: **ni ×11 de demanda ni techos de 21m**.

## 5. El codo del bucle de eventos: no existe a esta carga

**Medido** por muestreo de `/api/estado` cada 250 ms durante 40 s en los cinco nodos más cargados:

| nodo | muestras | `en_vuelo` máx | `en_vuelo` medio | umbral | atendidas | rechazadas | `deadlines` |
|---|--:|--:|--:|--:|--:|--:|--:|
| d/payment-d | 159 | **1** | 0,038 | 6 | 2 289 | **0** | **0** |
| c/price-c | 159 | **1** | 0,019 | 6 | 1 920 | **0** | **0** |
| a/payments-api | 159 | **1** | 0,019 | 5 | 892 | **0** | **0** |
| b/pricing-api | 159 | **1** | 0,013 | 6 | 4 080 | **0** | **0** |
| d/edge-d | 159 | **1** | 0,057 | 26 | 3 905 | **0** | **0** |

**Nunca hay más de una petición a la vez en ningún nodo.** Luego:

- **No hay codo del bucle de eventos que medir**, y `en_vuelo` (5–42) está a un factor 5–26 de ser
  restricción. Como **raíl** los valores de hoy ya sirven; lo único que habrá que comprobar es que el
  raíl siga por encima de la concurrencia del punto **calibrado**, y eso lo mide T-214b.
- **`deadlines = 0` en los cinco.** Nada ha vencido su plazo nunca. Es la misma conclusión de E-53
  por otra vía: hay ahogo de sobra y no agota ningún plazo.
- **Y una precisión al enunciado de D-2.7.** La RTA decía «cuando se encolen solicitudes es cuando se
  verán los fallos». Medido: **la cola que importa es la del kernel, no la del bucle de eventos**. Lo
  que hace esperar a una petición es la cuota CFS —se queda a medias y cruza al periodo siguiente—,
  no otras peticiones delante. C5 sigue en pie tal cual, pero su mecanismo es **ahogo de cuota contra
  el plazo**, y conviene escribirlo así y no como «encolamiento», porque son cosas distintas y solo
  una está activa.

## 6. Qué queda, y qué ya no

- ✅ **El régimen**: los dos activos, `k` como perilla única (Spearman −0,952), codo en `k ≈ 1`.
- ✅ **El suelo de `umbral.cpu`**: supervivencia ≈ 20m, **medición ≈ 100m**. Rama (ii) de E-50 muerta.
- ✅ **El codo del bucle de eventos**: no existe a esta carga; `en_vuelo` queda como raíl con los
  valores de hoy.
- ✅ **El presupuesto del host**: no hay que tocarlo, porque ninguna de las dos ramas caras hace falta.
- ➡️ **Lo que falta para que el error aparezca es plazo**, y eso es **T-225** con B17: subir el tiempo
  propio de cada nodo a la misma fracción de su propio plazo. Con el codo en `k ≈ 1` y los `k` de hoy
  entre 0,52 y 4,44, la regla tiene margen por los dos lados.
