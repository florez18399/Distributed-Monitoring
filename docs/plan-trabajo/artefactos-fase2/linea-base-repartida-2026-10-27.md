# Línea base repartida entre todos los nodos — viabilidad y formas

**Fecha:** 2026-10-27 · **Fase:** 2 · **Decide:** D-2.8 = (b) *repartir* (RTA del usuario, 2026-10-27)

> **Estado al 2026-11-07: la conclusión de §1–§3 sigue en pie, la de §4–§7 está superada.**
> Lo que **se conserva**: la relación que gobierna el reparto, la tabla de saltos esperados, y el
> resultado de viabilidad —el reparto **uniforme no cabe en `arq-d`** porque el `E[S]` de un nodo
> está acotado por abajo por su propio subárbol—. Lo que **queda superado**: la configuración por
> nodo bajo `prop-demanda` (§4) y la sub-elección de `en_vuelo` mínimo/máximo (§7). La RTA del
> 2026-11-07 descarta declarar valores **por nodo** porque rompe la comparabilidad, y D-2.7 convierte
> `en_vuelo` en raíl en vez de perilla, con lo que la bifurcación de §7 desaparece. El reparto se
> busca ahora como **regla local única relativa al grafo** (D-2.10, alternativas B9–B16).

Calculado con `tools/fase2/modelo-servicio.py` (N1–N12) sobre las λ al pico medidas el 2026-10-25.
Objetivo: **1,25 % de transacciones con error** (centro de la banda 0,5–2 %), al pico.

## 1. La relación que gobierna el reparto

Con `politica_dependencia: estricta`, una transacción falla si falla **cualquiera** de los nodos que
visita. Para `p` pequeñas la tasa por transacción es lineal:

```
tasa_e2e  =  Σ_n  λ_rel(n) · p_n          λ_rel(n) = λ(n) / transacciones_por_segundo
```

`Σ λ_rel(n)` son los **saltos esperados**: cuántos nodos toca una transacción en promedio.

| arq | nodos de servicio | transacciones/s al pico | saltos esperados |
|---|--:|--:|--:|
| a | 4 | 1,351 | **1,74** |
| b | 4 | 1,372 | **3,97** |
| c | 8 | 1,248 | **5,90** |
| d | 9 | 1,229 | **6,94** |

**De aquí sale la elección que no se puede esquivar.** `tasa_e2e = p · saltos` si `p` es uniforme,
así que **igualar la tasa por transacción e igualar la tasa por nodo son incompatibles**: a la misma
tasa e2e del 1,25 %, `arq-a` necesita `p` = 0,718 % por nodo y `arq-d` 0,180 % — un factor **4**.

## 2. Tres formas de repartir

| forma | regla | `p` por nodo en `arq-a` | en `arq-d` |
|---|---|---|---|
| **uniforme** | `p_n` igual para todos | 0,718 % (los 4) | 0,180 % (los 9) |
| **prop-demanda** | `p_n ∝ dem(n)` (N11) | 0,168 % – 0,873 % | 0,019 % – 0,310 % |
| **prop-λ** | `p_n ∝ λ(n)` | 0,230 % – 1,046 % | — |

En las tres, declarada la forma queda **un solo escalar por arquitectura** (el factor `k` que fija el
nivel), resuelto con una búsqueda de raíz en una dimensión. **No es un punto fijo de 25 dimensiones**:
la objeción que se había anotado contra repartir estaba sobredimensionada.

## 3. Viabilidad: `uniforme` no cabe en `arq-d`

Cada nodo necesita `E[S]` estrictamente **mayor que su subárbol** y **≤ deadline/3** (N10). Buscando
para cada nodo el menor `en_vuelo` que cumpla ambas:

| forma | a | b | c | d |
|---|---|---|---|---|
| **uniforme** | viable | viable | viable | **NO viable** |
| **prop-demanda** | viable | viable | viable | **viable** |

`inventory-d` y `order-d` no tienen ningún `m` que funcione con `p` uniforme: a 0,180 % el `E[S]`
alcanzable queda **por debajo de su propio subárbol** (86,4 y 331,8 ms). Es estructural, no un
detalle de ajuste: repartir parejo obliga a `p` bajas, `p` baja exige `L` baja, `L` baja exige `E[S]`
baja — y el `E[S]` de un nodo aguas arriba está acotado por abajo por lo que tarda en esperar a sus
hijos, que no se puede bajar.

## 4. Configuración resultante con `prop-demanda`

### `arq-a` (4 nodos, 1,74 saltos)

| nodo | `p` | `en_vuelo` | subárbol | `carga.media` hoy → objetivo |
|---|--:|--:|--:|---|
| `catalog-api` | 0,873 % | 1 | 5,0 | 0,8 → **0,11** |
| `orders-api` | 0,693 % | 1 | 11,1 | 1,4 → **0,06** |
| `payments-api` | 0,620 % | 1 | 5,0 | 5,0 → **0,94** |
| `auth-api` | 0,168 % | 1 | 0,0 | 0,7 → **0,33** |

### `arq-c` (8 nodos, 5,90 saltos)

| nodo | `p` | `en_vuelo` | subárbol | `carga.media` hoy → objetivo |
|---|--:|--:|--:|---|
| `front-c` | 0,274 % | 4 | 225,4 | 1,0 → **4,19** |
| `search-c` | 0,342 % | 2 | 55,5 | 1,4 → **1,04** |
| `basket-c` | 0,163 % | 3 | 142,2 | 1,2 → **4,03** |
| `price-c` | 0,350 % | 2 | 50,5 | 4,5 → **3,37** |
| `index-c` | 0,175 % | 2 | 16,8 | 0,9 → **1,49** |
| `ledger-c` | 0,162 % | 2 | 32,2 | 0,7 → **1,06** |
| `auth-c` | 0,136 % | 2 | 11,2 | 0,5 → **1,18** |
| `audit-c` | 0,056 % | 2 | 0,0 | 0,4 → **1,51** |

### `arq-d` (9 nodos, 6,94 saltos)

| nodo | `p` | `en_vuelo` | subárbol | `carga.media` hoy → objetivo |
|---|--:|--:|--:|---|
| `edge-d` | 0,229 % | 4 | 226,8 | 1,1 → **3,98** |
| `order-d` | 0,186 % | 3 | 113,6 | 1,5 → **3,86** |
| `payment-d` | 0,310 % | 2 | 39,1 | 5,0 → **3,08** |
| `catalog-d` | 0,255 % | 2 | 47,2 | 1,3 → **0,93** |
| `inventory-d` | 0,137 % | 2 | 23,0 | 1,0 → **1,35** |
| `ledger-d` | 0,190 % | 2 | 30,1 | 0,8 → **0,85** |
| `session-d` | 0,124 % | 2 | 13,8 | 0,6 → **1,14** |
| `audit-d` | 0,083 % | 2 | 21,2 | 0,5 → **1,03** |
| `archive-d` | 0,019 % | 2 | 0,0 | 0,3 → **1,50** |

`arq-b` (4 nodos, 3,97 saltos): `edge-api` `m`=2 carga 0,9 → 1,56 · `inventory-api` `m`=1 → 0,05 ·
`pricing-api` `m`=1 → 0,15 · `ledger-api` `m`=1 → 0,07.

## 5. Lo que esto obliga a cambiar

1. **`en_vuelo` deja de ser un número de holgura y pasa a ser la perilla principal del reparto.** Va
   de 1 a 4 según el nodo, forzado por abajo por el subárbol y por arriba por el plazo. Ya es un
   campo por nodo del manifiesto (`umbral.en_vuelo`), así que no hay cambio de esquema.
2. **`causa_error` será una mezcla, no un valor único.** Con 25 nodos descartando y el mecanismo D
   activo, un `shed` aguas abajo llega aguas arriba como `dependencia`. La mezcla hay que **medirla
   y registrarla** como metadato del *ground truth*; no se puede declarar de antemano.
3. **Las cargas bajan en los cuellos y suben en las hojas.** `payments-api` 5,0 → 0,94 y `price-c`
   4,5 → 3,37, mientras `audit-c` sube 0,4 → 1,51. El perfil de consumo del host cambia de forma,
   no solo de nivel: hay que remedirlo (T-204).
4. **Queda por verificar la estabilidad.** 25 nodos operando en su codo con cascada activa es el
   escenario donde la propagación puede volverse inestable. No está medido.

## 6. Reproducir

```
tools/fase2/modelo-servicio.py --cuellos      # ventana del cuello declarado (línea base concentrada)
```

El cálculo del reparto está en §1–§4 de este documento y debe incorporarse a la herramienta como
modo `--reparto <forma>` (T-225).

## 7. La segunda elección escondida: qué `en_vuelo` se toma de los viables

Las tablas de §4 toman el **menor** `en_vuelo` viable. No es neutral: `m` pequeño hace que el nodo
se bloquee con muy poca ocupación, así que la misma `p` se consigue con **mucho menos trabajo**.

| arq | regla | `carga.media` sumada | efecto |
|---|---|--:|---|
| a | menor `m` | **1,45** | `catalog-api` `m`=1, carga 0,11 — el nodo queda ocioso el 99 % y el error sale de colisiones, no de carga |
| a | mayor `m` | **13,50** | `catalog-api` `m`=4, carga 8,49 — el nodo trabaja de verdad y el error sale de saturación |
| c | menor `m` | 17,88 | |
| c | mayor `m` | 25,40 | |

**El caso de `arq-a` es degenerado con la regla del menor `m`:** los cuatro nodos entran con `m` = 1
y cargas de 0,06 a 0,94, o sea el banco trabajando **menos** que hoy para producir más error. La
tasa observable sería la correcta, pero la latencia caería y el ahogo de cuota desaparecería — se
perderían las dos señales que hacen interesante al banco. La regla del **mayor `m` viable** produce
la misma tasa de error con nodos que sí trabajan, que es lo que pide «más realismo».
