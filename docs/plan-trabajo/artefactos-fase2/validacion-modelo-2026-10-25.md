# Validación del modelo de servicio y de flujo — 2026-10-25

> Fuente de los números de `16-manual-de-formulas.md` y de la calibración de T-214.
> **Ventana:** 26 h continuas de tráfico sobre las cuatro arquitecturas desplegadas
> (`banco.trazas`, agregado por `id_recurso`), más `/sys/fs/cgroup/cpu.stat` de los 25 pods de
> servicio. **0 filas 5xx** en toda la ventana: la línea base de error sigue en 0.

## 1. Medición por nodo

`λ` en req/s sobre 24 h; `λ_pico` es el máximo del agregado horario sobre 26 h; `E[S]` es
`avg(time_transaction)` en ms, que **incluye el subárbol**.

| arq | nodo | λ | λ_pico | ρ | E[S] | p99 | 5xx |
|---|---|--:|--:|--:|--:|--:|--:|
| a | `catalog-api` | 0,8427 | 1,2369 | 1,55 | 63,2 | 342 | 0 |
| a | `orders-api` | 0,3725 | 0,5608 | 1,59 | 120,1 | 351 | 0 |
| a | `payments-api` | 0,1852 | 0,2811 | 1,61 | 153,0 | 325 | 0 |
| a | `auth-api` | 0,1832 | 0,2725 | 1,57 | 11,1 | 18 | 0 |
| b | `edge-api` | 0,9126 | 1,3697 | 1,59 | 88,0 | 261 | 0 |
| b | `inventory-api` | 0,9033 | 1,3558 | 1,59 | 23,2 | 77 | 0 |
| b | `pricing-api` | 0,9033 | 1,3558 | 1,59 | 67,5 | 186 | 0 |
| b | `ledger-api` | 0,9058 | 1,3578 | 1,59 | 10,7 | 63 | 0 |
| c | `front-c` | 0,8589 | 1,2389 | 1,53 | 155,7 | 501 | 0 |
| c | `auth-c` | 0,8504 | 1,2250 | 1,53 | 12,3 | 39 | 0 |
| c | `search-c` | 0,7648 | 1,1036 | 1,53 | 68,5 | 214 | 0 |
| c | `basket-c` | 0,4258 | 0,6150 | 1,53 | 199,3 | 497 | 0 |
| c | `index-c` | 0,6115 | 0,8792 | 1,52 | 23,1 | 96 | 0 |
| c | `price-c` | 0,4257 | 0,6150 | 1,53 | 162,3 | 422 | 0 |
| c | `ledger-c` | 0,7341 | 1,0464 | 1,51 | 18,6 | 86 | 0 |
| c | `audit-c` | 0,4399 | 0,6367 | 1,53 | 6,6 | 11 | 0 |
| d | `edge-d` | 0,8388 | 1,2153 | 1,53 | 188,6 | 551 | 0 |
| d | `session-d` | 0,8302 | 1,2000 | 1,53 | 19,8 | 101 | 0 |
| d | `catalog-d` | 0,7885 | 1,1422 | 1,53 | 65,0 | 197 | 0 |
| d | `order-d` | 0,4989 | 0,7219 | 1,53 | 223,1 | 531 | 0 |
| d | `inventory-d` | 0,5517 | 0,7967 | 1,53 | 36,8 | 134 | 0 |
| d | `payment-d` | 0,4989 | 0,7219 | 1,53 | 170,3 | 398 | 0 |
| d | `ledger-d` | 0,9536 | 1,3858 | 1,54 | 26,8 | 96 | 0 |
| d | `audit-d` | 0,6672 | 0,9675 | 1,53 | 11,1 | 21 | 0 |
| d | `archive-d` | 0,2621 | 0,3747 | 1,51 | 5,0 | 8 | 0 |

**ρ = 1,51–1,61 en los 25 nodos**: el factor de pico es una propiedad del generador, no de la
topología, y es homogéneo entre arquitecturas. Eso es lo que hace comparable «el pico» como fase de
referencia (D-2.3).

## 2. Flujo (N7) — `a_n = λ_n − Σ λ_u·p(u→n)`

| arq | nodo | λ medida | interno (grafo) | `a_n` | `a_n`/λ |
|---|---|--:|--:|--:|--:|
| a | `catalog-api` | 0,8427 | 0,0000 | +0,8427 | 100 % |
| a | `orders-api` | 0,3725 | 0,3371 | +0,0354 | **9,5 %** |
| a | `payments-api` | 0,1852 | 0,1862 | −0,0010 | −0,6 % |
| a | `auth-api` | 0,1832 | 0,1482 | +0,0350 | **19,1 %** |
| b | `inventory-api` | 0,9033 | 0,9126 | −0,0093 | −1,0 % |
| b | `pricing-api` | 0,9033 | 0,9126 | −0,0093 | −1,0 % |
| b | `ledger-api` | 0,9058 | 0,9033 | +0,0025 | +0,3 % |
| c | `auth-c` | 0,8504 | 0,8589 | −0,0085 | −1,0 % |
| c | `search-c` | 0,7648 | 0,7730 | −0,0082 | −1,1 % |
| c | `basket-c` | 0,4258 | 0,4294 | −0,0036 | −0,9 % |
| c | `index-c` | 0,6115 | 0,6118 | −0,0003 | −0,1 % |
| c | `price-c` | 0,4257 | 0,4258 | −0,0001 | 0,0 % |
| c | `ledger-c` | 0,7341 | 0,7367 | −0,0026 | −0,3 % |
| c | `audit-c` | 0,4399 | 0,4405 | −0,0006 | −0,1 % |
| d | `ledger-d` | 0,9536 | 0,9490 | +0,0046 | +0,5 % |
| d | `archive-d` | 0,2621 | 0,2669 | −0,0048 | −1,8 % |

Resto de `d` (`session-d`, `catalog-d`, `order-d`, `inventory-d`, `payment-d`, `audit-d`): todos
dentro de ±1,1 %.

**Dos lecturas.** (1) El grafo describe el banco: 21 de 25 nodos con `a_n ≈ 0`. (2) `arq-a` tiene
**tres puertas** (`catalog-api`, `orders-api`, `auth-api`, declaradas en su bloque `trafico`), y el
derivador de campañas las ignora porque calcula la entrada como «nodo sin aristas entrantes» — de
ahí el 9,5 % y el 19,1 % (**E-46**).

Tasa exógena total por arquitectura: a 0,913 · b 0,915 · c 0,859 · d 0,843 req/s. No está declarada
en ningún manifiesto: sale del reparto del *pool* de personas (**E-41**).

## 3. Servicio (N3–N6)

`propio` = `E[S]` medida menos el subárbol calculado con N6 sobre las `E[S]` medidas de los hijos.

| arq | nodo | carga | q | W | propio medido | E[T(W)] N3 | E[R(W)] N4 | modelo | error |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|
| a | `catalog-api` | 0,80 | 20 | 12,0 | 15,2 | 12,2 | 2,6 | 14,8 | −2 % |
| a | `orders-api` | 1,40 | 20 | 21,0 | 43,6 | 43,1 | 4,4 | 47,5 | +9 % |
| a | `payments-api` | 5,00 | 40 | 75,0 | 144,1 | 129,7 | 15,3 | **145,0** | **+1 %** |
| a | `auth-api` | 0,70 | 20 | 10,5 | 11,1 | 10,6 | 2,3 | 12,9 | +16 % |
| b | `edge-api` | 0,90 | 20 | 13,5 | 20,5 | 14,3 | 2,9 | 17,2 | −16 % |
| b | `inventory-api` | 0,80 | 20 | 12,0 | 16,8 | 12,2 | 2,6 | 14,8 | −12 % |
| b | `pricing-api` | 2,50 | 35 | 37,5 | 63,2 | 54,9 | 7,7 | **62,6** | **−1 %** |
| b | `ledger-api` | 0,60 | 20 | 9,0 | 10,7 | 9,1 | 2,0 | 11,1 | +3 % |
| c | `front-c` | 1,00 | 20 | 15,0 | 24,6 | 18,0 | 3,2 | 21,3 | −14 % |
| c | `auth-c` | 0,50 | 20 | 7,5 | 8,6 | 7,5 | 1,7 | 9,3 | +8 % |
| c | `search-c` | 1,40 | 20 | 21,0 | 50,0 | 43,1 | 4,4 | 47,5 | −5 % |
| c | `basket-c` | 1,20 | 20 | 18,0 | 37,0 | 30,4 | 3,8 | 34,2 | −8 % |
| c | `index-c` | 0,90 | 20 | 13,5 | 17,5 | 14,3 | 2,9 | 17,2 | −2 % |
| c | `price-c` | 4,50 | 35 | 67,5 | 145,6 | 130,3 | 13,8 | **144,1** | **−1 %** |
| c | `ledger-c` | 0,70 | 20 | 10,5 | 14,6 | 10,6 | 2,3 | 12,9 | −12 % |
| c | `audit-c` | 0,40 | 20 | 6,0 | 6,6 | 6,0 | 1,4 | 7,4 | +13 % |
| d | `edge-d` | 1,10 | 20 | 16,5 | 29,6 | 23,5 | 3,5 | 27,0 | −9 % |
| d | `session-d` | 0,60 | 20 | 9,0 | 11,8 | 9,1 | 2,0 | 11,1 | −6 % |
| d | `catalog-d` | 1,30 | 20 | 19,5 | 39,2 | 36,6 | 4,1 | 40,7 | +4 % |
| d | `order-d` | 1,50 | 20 | 22,5 | 52,8 | 48,0 | 4,7 | 52,8 | 0 % |
| d | `inventory-d` | 1,00 | 20 | 15,0 | 23,4 | 18,0 | 3,2 | 21,3 | −9 % |
| d | `payment-d` | 5,00 | 40 | 75,0 | 147,5 | 129,7 | 15,3 | **145,0** | **−2 %** |
| d | `ledger-d` | 0,80 | 20 | 12,0 | 19,0 | 12,2 | 2,6 | 14,8 | −22 % |
| d | `audit-d` | 0,50 | 20 | 7,5 | 9,1 | 7,5 | 1,7 | 9,3 | +2 % |
| d | `archive-d` | 0,30 | 20 | 4,5 | 5,0 | 4,5 | 1,1 | 5,6 | +13 % |

**Error absoluto medio 7,5 % sobre 25 nodos; ≤ 2 % en los cuatro cuellos declarados.** El sesgo
no es aleatorio: el modelo se queda **corto** en los nodos ligeros con hijos (`ledger-d` −22 %,
`edge-api` −16 %) y **se pasa** en las hojas más pequeñas (`audit-c` +13 %, `archive-d` +13 %).
Las dos direcciones son coherentes con lo que N6 deja fuera: en los primeros, el subárbol real es
`E[max]` o incluye el estado compartido, que `max` de medias subestima; en las hojas, el sobrecoste
por rebanada `c_reb` está ajustado al conjunto y sobra cuando hay dos o tres rebanadas.

### Por qué la forma del borde no servía

| W | q | borde `W+(P−q)(k−1)` | N3 en `W` | **E[N3(W)]** sobre la distribución | propio medido |
|--:|--:|--:|--:|--:|--:|
| 21 | 20 | 101,0 | 53,8 | **43,1** | 43,6 (`orders-api`) |
| 37,5 | 35 | 102,5 | 60,2 | **54,9** | 63,2 (`pricing-api`) |
| 67,5 | 35 | 132,5 | 109,8 | **130,3** | 145,6 (`price-c`) |
| 75 | 40 | 135,0 | 114,0 | **129,7** | 144,1 (`payments-api`) |

La forma del borde sobreestima hasta **+134 %** (`orders-api`: 101 ms contra 43,6 medidos) en los
nodos cuyo trabajo apenas cruza la cuota, que son la mayoría del banco. Verificada N3 contra una
simulación de la contabilidad CFS sobre la fase de llegada: coincidencia **exacta** (diferencia
< 0,001 ms en 45 pares `(W, q)`).

La cuarta columna y la quinta no coinciden, y la diferencia es el otro aviso de método: `T` es
discontinua, así que **`E[T(W)] ≠ T(E[W])`**. En los cuellos la esperanza sobre la distribución de
`W` está 15–20 ms *por encima* de `T` evaluada en la media, porque la cola alta de `carga` cruza un
múltiplo más de la cuota. Calibrar con `T(E[W])` subestimaría el cuello en un 12 %.

### `cpu.stat` — el ahogo sigue vivo

| nodo | periodos ahogados | ms ahogado / ms de CPU |
|---|--:|--:|
| `price-c` | **25,1 %** | 0,98 |
| `payments-api` | **19,9 %** | 0,81 |
| `search-c` | 17,0 % | 1,06 |
| `orders-api` | 12,2 % | 0,89 |
| `basket-c` | 8,5 % | — |
| `front-c` | 5,0 % | — |
| `audit-c` | 0,04 % | — |

El ahogo es monótono con la inflación de la latencia propia sobre el trabajo nominal, en los 12
nodos de `a` y `c` medidos. **En los cuellos, casi la mitad del tiempo de servicio es espera de
cuota** (E-45).

## 4. Ventana de operación (N8–N12)

Banda `P(shed) ∈ [0,5 %, 2 %]` **en el pico**, bajo `E[S] ≤ deadline/3`. Solo el cuello declarado
de cada arquitectura (N11); la tabla completa de los 25 nodos está en el script.

| arq | cuello declarado | `m` hoy | `carga` hoy | **`m` propuesto** | **ventana de `carga`** | `E[S]` | CPU media en el pico |
|---|---|--:|--:|--:|---|--:|--:|
| a | `catalog-api` | 29 | 0,8 | **2** | **1,24 – 2,69** | 85–181 ms | 37m de 200m |
| b | `pricing-api` | 6 | 2,5 | **2** | **2,81 – 4,87** | 78–165 ms | 77m de 350m |
| c | `price-c` | 6 | 4,5 | **2** | **4,74 – 8,93** | 171–363 ms | 63m de 350m |
| d | `payment-d` | 6 | 5,0 | **2** | **4,50 – 8,52** | 146–310 ms | 70m de 400m |

Las cuatro entran con `m = 2`, que es además el `m` de **razón más ancha** (2,07× entre los dos
extremos de la banda). `payment-d` ya está dentro de su ventana con la carga desplegada: le basta
bajar `en_vuelo`.

**Alternativas descartadas y por qué.** `m = 1` serializa el nodo (`L ≪ m` deja de valer y el nodo
se bloquea a sí mismo). `m = 3` exige `E[S]` de 480–980 ms, que en `b`, `c` y `d` rompe
`deadline/3`. Para `a`, `payments-api` con `m = 2` pide `E[S] ≥ 375 ms` contra un `deadline/3` de
367: **queda 2 % fuera**, y por eso se calibra el cuello declarado (`catalog-api`) y no el nodo
profundo — lo que además hace la regla uniforme en las cuatro arquitecturas.

## 5. Reproducir

```
tools/fase2/modelo-servicio.py            # N1-N12 y las tablas 2, 3 y 4
tools/fase2/modelo-servicio.py --ventana  # solo la tabla de ventanas
```
