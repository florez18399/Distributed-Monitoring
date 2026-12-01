# Manual de fórmulas del banco

**Versión del plan:** 0.43.0 · **Última edición:** 2026-11-14

> **Qué es.** Las trece fórmulas con las que se predice, antes de desplegar, qué latencia y qué
> tasa de error va a producir un manifiesto. Cada una con su propósito, sus términos definidos y
> su rango de validez medido. Es la referencia de cálculo de Fase 2 (calibración), Fase 3 (vector
> de complejidad), Fase 4 (intensidad de los fallos) y Fase 7 (diseño experimental).
>
> **Validado el 2026-10-25** contra 26 h de tráfico y los 25 nodos de servicio de las cuatro
> arquitecturas: error absoluto medio del **7,5 %** en `E[S]`, **≤ 2 %** en los cuatro cuellos, y
> `λ` reproducida por el grafo con **≤ 1,1 %** en los 21 nodos que no son puerta declarada.

## 0. Términos

| símbolo | qué es | de dónde sale |
|---|---|---|
| `n`, `v`, `u` | nodos de servicio (`kind: stateless-service`) | `nodes[]` del manifiesto |
| `p(u→v)` | probabilidad de que una petición atendida en `u` llame a `v` | `edges[].probability` |
| `a_n` | **tasa exógena**: peticiones/s que entran a `n` desde fuera de la arquitectura | el generador, por el bloque `trafico` |
| `λ_n` | tasa total de llegadas a `n` (exógenas + internas), req/s | medida: `count()/Δt` sobre `banco.trazas` |
| `W` | trabajo propio de una petición, en **ms de CPU** | sorteado por el motor (N1) |
| `U` | `UNIDAD_TRABAJO_MS` = **10 ms**, **la unidad de cómputo** del banco (T-228, 2026-11-10): la décima parte del periodo CFS, o sea **100 miliCPU**. Igual para todos los nodos. *(Era 15 ms hasta el 2026-11-10; al cambiarla se reescalaron los 25 `carga.media` y `carga.sigma` por ×1,5, así que `W` no se movió.)* | env del chart |
| `r` | `REBANADA_MS` = **2 ms**, tamaño de rebanada del bucle de eventos | env del chart |
| `P` | periodo del planificador CFS = **100 ms** (`cpu.max` del cgroup). **Medido en vivo el 2026-11-10**: un nodo de 200m da `20000 100000`, cuota 20 ms y periodo 100 ms exactos | kernel; `/estado` lo publica desde el cgroup (T-228) |
| `q` | **cuota**: ms de CPU que el cgroup concede por periodo | derivada de `umbral.cpu` (N2) |
| `S_propio(n)` | tiempo de pared del trabajo del nodo, **sin** el subárbol | modelado (N5) |
| `E[S(n)]` | tiempo de servicio del nodo **con** su subárbol | medido: `avg(time_transaction)` |
| `L` | ocupación: peticiones simultáneamente en vuelo, en media | derivada (N8) |
| `k` | **holgura**: `límite(u/periodo) ÷ función de servicio(u)` = `(umbral.cpu/100) ÷ carga.media`. Los periodos que tarda una petición son `1/k` y **el tamaño del nodo se cancela**, así que `k` es comparable entre nodos y arquitecturas. `k ≥ 1` no hay ahogo; `k < 1` la petición cruza al periodo siguiente. Es la magnitud de B17 (D-2.10) | derivada; `/estado` la publica |
| `m` | `umbral.en_vuelo`, cupo de admisión del mecanismo A. Con D-2.7 es un **raíl**, no la perilla | manifiesto |
| `ρ` | factor de pico del ciclo diario | medido: **1,51–1,61** |

**Nota de método.** `time_transaction` de un nodo no-hoja **contiene su subárbol**: sirve para
`E[S]` y para `L` (porque `enVuelo` también cuenta la espera aguas abajo), pero **no** para estimar
uso de CPU. Para eso, `kubectl top` o `cpu.stat`.

## 1. El nodo

### N1 · Trabajo propio
```
W = max(0, Normal(carga.media, carga.sigma)) × U          [ms de CPU]
```
**Propósito:** traducir el peso adimensional declarado a ms de CPU. `U` es común a todos los nodos
precisamente para que `carga.media` sea comparable entre servicios y entre arquitecturas.
`carga.sigma` es siempre 0,25 × `carga.media` en el banco.

### N2 · Cuota del cgroup
```
q = umbral.cpu ÷ 10                                        [ms de CPU por periodo de 100 ms]
```
`umbral.cpu` en miliCPU: `200m` → `cpu.max = "20000 100000"` → **20 ms de cada 100**. No es un
límite de uso *medio*: es un cupo por periodo, y es la pieza que faltaba en el modelo hasta E-45.

### N2b · Límite y función de servicio **en la misma unidad** *(T-228, 2026-11-10)*
```
1 unidad de cómputo = U = 10 ms de CPU en el periodo P = 100 ms = 100 miliCPU

límite(n)             = umbral.cpu ÷ 100          [unidades por periodo]
función de servicio(n)= carga.media               [unidades]
holgura k(n)          = límite(n) ÷ carga.media   [adimensional]
```
**Propósito:** que las dos magnitudes que deciden si algo se encola —cuánta CPU concede el cgroup y
cuánta pide una petición— estén en la misma unidad, sin convertir. Un nodo a `500m` tiene **5
unidades por periodo**; si su función de servicio son **2 unidades**, caben 2,5 peticiones por
periodo antes de que algo espere.

**Por qué `k` y no el tamaño:** los periodos que tarda una petición son `1/k`, y la función de
servicio **se cancela** — un nodo el doble de grande con peticiones el doble de caras tarda lo
mismo. Por eso `k` es la magnitud comparable entre nodos y entre arquitecturas, y por eso **B17**
(D-2.10) declara una regla única sobre ella y no sobre `carga` ni sobre `umbral.cpu` por separado.

**Equivalencia con N2:** `límite(u/periodo) = q ÷ U`, así que las dos formas dicen lo mismo —
`umbral.cpu ÷ 100 = (umbral.cpu ÷ 10) ÷ 10`. N2 queda como la forma en ms, que es la que entra en
N3; esta es la forma en unidades, que es la que se declara y la que publica `/api/estado`.

**Condición de validez, verificada en vivo** (2026-11-10): `/sys/fs/cgroup/cpu.max` de un nodo de
`200m` devuelve `20000 100000` — cuota 20 ms, periodo 100 ms **exactos**. Es la comprobación directa
de que `limits.cpu` *es* la cuota CFS y de que el periodo de este kernel es el que el modelo supone.
`/api/estado` publica `periodo_ms`, `cuota_ms`, `limite_u_periodo`, `funcion_servicio_u` y
`holgura_k` leídos del cgroup, para que la condición sea comprobable en cualquier réplica.

### N3 · Término de cuota (espera por ahogo)
Con `j = ⌈W/q⌉` periodos de cuota necesarios y `w = W − (j−1)·q` el resto del último
*(se llamaba `k` hasta el 2026-11-10; se renombró porque `k` es ahora la **holgura** de la tabla de
símbolos, y las dos cosas aparecen juntas: `j ≈ ⌈1/k⌉`)*:
```
T(W) = W                                                    si W ≤ q
T(W) = W + (P − q) · [ (j − 2) + (P − q + 2w) / (2P) ]      si W > q
```
**Propósito:** el tiempo de **pared** que tarda una petición que necesita `W` ms de CPU cuando su
cgroup solo le concede `q` por periodo. Una petición quema un núcleo entero mientras dura, así que
choca contra la cuota, no contra la media de uso.

**Por qué esta forma y no la del borde.** Si la petición llegara justo al inicio del periodo, el
coste sería `W + (P−q)(j−1)` —el **peor caso**—. El instante de llegada dentro del periodo es
uniforme, y una petición que llega tarde en el periodo gasta su presupuesto contra el reloj que ya
se acaba y cruza el borde **sin ahogarse**. N3 es la esperanza sobre esa fase. La diferencia no es
cosmética: para `W = 21 ms, q = 20` el borde da 101 ms y N3 da **53,8** y la esperanza sobre la distribución de `W` da **43,1** (medido: 43,6).

**Es discontinua:** `E[S]` salta ≈ `(P−q)` ms cada vez que `W` cruza un múltiplo de `q`, así que
**no crece proporcional a `carga.media`** y ninguna aritmética lineal sobre la carga es válida.

**Validez:** supone que el cgroup está por lo demás ocioso, es decir que la petición dispone de la
cuota entera. Vale mientras `L ≪ 1`; por encima, dos peticiones comparten `q` y `T` crece más.

### N4 · Sobrecoste de rebanado
```
R(W) = ⌈W / r⌉ × c_reb                      c_reb ≈ 0,40 ms  (ajustado sobre 25 nodos)
```
**Propósito:** el motor cede el bucle de eventos (`setImmediate`) entre rebanadas de 2 ms para que
`enVuelo` cuente bien y las sondas respondan. Cada ida y vuelta cuesta un fijo. Para el cuello
(`W = 75 ms`) son 38 rebanadas ≈ 15 ms de sobrecoste: un 10 % de su latencia propia, no despreciable.

### N5 · Tiempo propio del nodo
```
S_propio(n) = E_W[ T(W) + R(W) ]
```
La esperanza es sobre la distribución de `W` (N1), **no** `T` evaluada en la media: `T` es convexa
a trozos y discontinua, así que `E[T(W)] ≠ T(E[W])`.

## 2. La arquitectura

### N6 · Tiempo de servicio, hacia atrás
Resuelto desde las hojas, en orden topológico inverso. Con `H(n)` = hijos síncronos de `n`:
```
secuencial  E[S(n)] = S_propio(n) + Σ_{v∈H(n)}  p(n→v) · E[S(v)]

paralelo    E[S(n)] = S_propio(n) + Σ_{A⊆H(n)} [ Π_{v∈A} p(n→v) · Π_{v∉A} (1−p(n→v)) ] · max_{v∈A} E[S(v)]
```
**Propósito:** el tiempo de servicio de un nodo es su trabajo más lo que espera por sus
dependencias. `fanout: paralelo` (`DOWNSTREAM_MODE=paralelo`, `Promise.all`) **no** suma: paga el
**máximo del subconjunto que realmente se lanzó**, y hay que promediar sobre qué subconjunto es,
porque cada arista se lanza con su probabilidad.

**Medido:** `front-c` 155,7 ms. Suma secuencial daría 188; `max(p·E[S])` da 199,3; la enumeración
de subconjuntos da 131,1 de subárbol + 24,6 propio = **155,7**. Es la única de las tres que
cuadra, y es lo que demuestra que `fanout: paralelo` está implementado y no solo anunciado.

**Cota:** `max` de medias ≤ `E[max]` (Jensen), así que N6 subestima ligeramente el subárbol.

### N7 · Llegadas, hacia delante — **la relación de λ entre nodos**
```
λ_n = a_n + Σ_u λ_u · p(u→n)              forma nodal
λ   = (I − Pᵗ)⁻¹ a                        forma matricial
a_n = λ_n − Σ_u λ_u · p(u→n)              forma inversa, que es el contraste
```
**Propósito:** `λ` no es un parámetro por nodo: es **una consecuencia del grafo** y de un único
vector de entrada. Un nodo recibe tantas peticiones como le manden sus llamadores, cada uno en
proporción a la probabilidad de su arista. Como el grafo es un DAG, no hace falta invertir nada:
basta sustituir hacia delante en orden topológico.

**La forma inversa es el test.** Si el grafo describe el banco, `a_n` tiene que salir ≈ 0 en todo
nodo que no sea puerta declarada en `trafico`. Medido sobre 24 h:

| arq | puertas declaradas | máx \|a_n\|/λ_n fuera de las puertas | veredicto |
|---|---|--:|---|
| a | `catalog-api`, `orders-api`, `auth-api` | 0,6 % | tres puertas, no una |
| b | `edge-api` | 1,0 % | una puerta |
| c | `front-c` | 1,1 % | una puerta |
| d | `edge-d` | 1,8 % | una puerta |

El residuo del 1 % es el desfase de los 26 h de ventana, no un flujo real.

**Consecuencias de método, las dos que importan:**
1. **Un nodo profundo se muere de hambre por construcción.** En `arq-a`, `payments-api` recibe
   `λ(catalog) × 0,4 × 0,5` = el 20 % de la entrada. Para saturarlo hay que subirle el trabajo, no
   el tráfico — o cambiar la topología, que mueve el vector de complejidad (Fase 3 §3.4).
2. **`a` no está declarado en ninguna parte.** Sale del *pool* de personas del generador, que se
   reparte entre arquitecturas desplegadas: `base_por_zona = PERSONA_POOL_SIZE / len(zones)`
   (`traffic_generator.py:413`). Desplegar una quinta arquitectura baja `λ` de las otras cuatro
   sin que nadie toque un manifiesto. Es **E-41**, y es la razón de que la banda de error se
   declare en una fase de referencia y no en un absoluto.

### N8 · Ocupación
```
L = λ · E[S]          [λ en req/s, E[S] en SEGUNDOS]
```
**Propósito:** cuántas peticiones hay a la vez dentro del nodo, en media. Es la ley de Little en
un sistema sin cola para el servidor (`M/G/∞`), y es **insensible a la forma** del tiempo de
servicio: por eso `carga.sigma` no mueve `L` ni la tasa de *shedding*. [Kleinrock-1975]

**Error que costó un día:** `E[S]` se mide en ms y `L` exige segundos. Con ms, `L` sale 1000× y
`P(shed)` da 0,80 donde lo real es 10⁻¹¹.

### N9 · Probabilidad de rechazo (mecanismo A)
```
P(shed) = B(m, L) = (L^m / m!) / Σ_{k=0..m} (L^k / k!)
```
**Propósito:** el control de admisión (`enVuelo ≥ umbral.en_vuelo` → 503 `X-Causa: shed`) es un
**sistema de pérdidas** de `m` servidores sin cola: Erlang-B. Para `L` pequeño,
`P(shed) ≈ L^m / m!`, de donde la sensibilidad brutal del banco: una caída de 29× en `L` con
`m = 5` divide la tasa de error por 2·10⁷.

**Validez:** supone que el nodo no se bloquea a sí mismo, es decir `L ≪ m`.

### N10 · Invariante de plazos anidados
```
deadline(v) < timeout(u→v) < deadline(u)          para toda arista u→v
deadline(n) ≥ 3 · E[S(n)]                         regla de dimensionado
```
**Propósito:** garantizar que **el nodo que falla escribe su propia fila**. Si el plazo del llamado
fuera mayor que el *timeout* del llamador, el error aparecería en la fila del llamador con
`causa_error = dependencia` y el *ground truth* señalaría al nodo equivocado. La segunda línea es
la que acota por arriba la calibración: fija el techo de `E[S]` y por tanto el de `L`.

### N11 · Demanda y cuello declarado
```
dem(n) = carga.media(n) × λ_rel(n) / umbral.cpu(n) × 1000          cuello = argmax_n dem(n)
```
con `λ_rel` normalizada a 1 en la entrada. **Propósito:** nombrar, desde el manifiesto y sin
desplegar, el nodo que primero se saturará — el que la campaña apunta con el rol `cuello`
(`generar-campanas.py:analizar()`). Cuellos declarados: `catalog-api`, `pricing-api`, `price-c`,
`payment-d`.

### N12 · Factor de pico
```
λ_pico(n) = ρ · λ_media(n)          ρ medido 1,51–1,61 (26 h, agregado horario)
```
**Propósito:** la banda de error se declara **en el pico del ciclo** (D-2.3), porque `L` oscila a lo
largo del día y ningún `m` entero mantiene la banda en todo el ciclo.

## 3. Cómo se usa: de manifiesto a tasa de error

```
manifiesto ──N1──> W ──N3,N4──> S_propio ──N6(hacia atras)──> E[S]
     │                                                          │
     └── trafico ──N7(hacia delante)──> λ ──N12──> λ_pico ───────┴──N8──> L ──N9──> P(shed)
                                                                              │
                                        N10 acota E[S] ≤ deadline/3 ──────────┘
```
Dos recorridos en direcciones opuestas sobre el mismo grafo. `λ` se propaga hacia delante desde las
puertas; `E[S]` vuelve hacia atrás desde las hojas; el producto de los dos es lo único que decide
si hay error.

**El punto de operación es un punto fijo, con tres términos de realimentación que no apuntan al
mismo lado** *(corregido 2026-10-27 con **E-48**)*. Uno **sube** la tasa medida: subir `carga.media`
sube `E[S]`, que sube `L`, que aumenta el solapamiento de peticiones, que hace que compartan la cuota
y suba `E[S]` otra vez — N3 supone cuota entera (`L ≪ 1`) y por ahí subestima `E[S]`. Dos la
**bajan**, y pesan más: el generador es de **bucle cerrado**, así que `λ` cae cuando `E[S]` sube
(E-48), y en cuanto `P(shed) > 0` el `E[S]` medido mezcla rechazos rápidos con servicios lentos. El
tercero —la discontinuidad de la cuota— solo actúa donde `W` cruza un múltiplo de `q` y es de signo
variable. **El neto empuja por debajo de la banda**, así que hay que apuntar al **centro** de la
ventana, leer la primera pasada como medición e iterar. *(Este párrafo decía lo contrario: «la tasa
saldrá por encima de la diseñada, apuntar a la mitad baja». Era la dirección invertida.)*

## 4. Límites de validez

| supuesto | dónde se usa | qué pasa si se rompe |
|---|---|---|
| `L ≪ 1` (cuota entera disponible) | N3 | `T` subestimado, luego la tasa de error predicha queda **corta**. Es uno de los tres términos del punto fijo y el único de este signo; los otros dos (bucle cerrado, mezcla de rechazos) pesan más y empujan al revés |
| `λ` exógena e independiente de `E[S]` | N7, N8 | **Se rompe siempre**: el generador es de bucle cerrado (**E-48**), así que `λ` cae cuando `E[S]` sube. N7 y N8 valen *dadas* las λ medidas, no como predicción al cambiar el punto de operación |
| `UNIDAD_TRABAJO_MS` y el tramo CFS fijos | N2, N3, N11 | Son **la unidad del modelo** (D-2.7): `1 u = 10 ms de CPU en el periodo de 100 ms`. Una réplica con otro `--cpu-cfs-quota-period` debe reescalar `carga.media` y `umbral.cpu` **a la vez** o el modelo deja de describir el banco |
| `L ≪ m` (el nodo no se bloquea a sí mismo) | N9 | Erlang-B deja de valer; hace falta M/M/m/m con bloqueo |
| grafo acíclico | N7 | con ciclos hay que invertir `(I − Pᵗ)` de verdad, y puede no converger |
| sin reintentos | N7 | un *retry storm* multiplica `λ` aguas abajo y rompe la conservación |
| aristas independientes | N6 paralelo | la enumeración de subconjuntos supone sorteos independientes por arista |
| `shared-state` no modelado | N5 | Redis añade latencia propia no contabilizada (medido < 2 ms) |
| host sin ruido externo | todo | una ventana con `oom-kill` o `swap-thrashing` no observa el fenómeno (T-205) |

## 5. Citas

- `[Kleinrock-1975]` Kleinrock, *Queueing Systems, Vol. 1* — Little, `M/G/∞`, Erlang-B.
- `[Detti-2023-uBench]` Detti, Funari, Petrucci, *µBench: An Open-Source Factory of Benchmark
  Microservice Applications* — función de servicio por nodo declarada con medidas de estrés de
  CPU, memoria y disco, y el mismo patrón de manifiesto + grafo de llamadas que usa este banco.
- `[Gunawi-2018]` *Fail-Slow at Scale* — degradación sin error, el régimen que N3 explica.

---
*Creado 2026-10-25 · versión del plan 0.33.0 · fuente de los números:
`artefactos-fase2/validacion-modelo-2026-10-25.md`*
