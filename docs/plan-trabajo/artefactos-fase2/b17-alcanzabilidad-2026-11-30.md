# B17 bajo los plazos declarados: no alcanza la banda — T-225, 2026-11-30

**Fecha:** 2026-11-30 · **Fase:** 2 · **Tarea:** T-225 · **Registro:** E-69 · **Banco tocado:** no

> **Resultado en una línea.** Con los plazos que declaran hoy los manifiestos, la regla B17 («el tiempo
> propio de cada nodo es la misma fracción de su plazo») **no puede producir la banda 0,5–2 %**: los
> nodos de entrada no llegan ni al 5–10 % de su plazo sin saturar su cuota, y la regla **degenera en
> B16** (error solo en las hojas), el mismo defecto que descartó B10. La decisión D-2.10 vuelve al
> usuario con tres salidas medidas (§5).

## 1. Datos: el banco a 10 ms, sin reinicios dentro

`tools/fase2/modelo-servicio.py --medir` → `artefactos-fase2/medido-10ms.json`. Ventana
**2026-11-30 20:30:56 – 22:30:56 UTC**: dos días simulados completos, después del reinicio del host
(E-66) y de sus 30 min de calentamiento (T-235). Los 25 nodos en `UNIDAD_TRABAJO_MS = 10`,
verificado en los *deployments* vivos el mismo día. Por nodo: **tiempo propio** (menos los hijos,
E-65) con su histograma en cubos de 5 ms, λ media y por hora simulada, 5xx por causa.
**Cero 5xx** en 32 751 transacciones: la línea base sigue en 0 %.

λ al pico **por hora simulada** (24 s de reloj) sale **2,6–3,0×** la media, no el 1,5–1,6× de N12:
N12 se midió con agregado horario cuando una hora de reloj ya no era un día. **N12 queda superada**
para el reloj actual.

## 2. El modelo del nodo acierta la media y falla la cola

| modelo | error medio de la media | sesgo del p99 | error abs. del p99 |
|---|--:|--:|--:|
| N3–N5 (cuota entera, sin concurrencia) | 11 % | **−41 %** | 43 % |
| simulación CFS + bucle de eventos, λ medida | 13 % | +30 % | 31 % |
| la misma con λ efectiva × **0,6** (β, ajustado sobre 25 nodos) | **9 %** | **+7 %** | **16 %** |

- **N3 no ve la cola.** El p99 medido es casi siempre la mediana **más un periodo de ahogo**
  (~80 ms): `catalog-api` 88 ms frente a 23 del modelo, `inventory-api` 82 frente a 23. Es la
  petición que llega cuando otra ya gastó parte de la cuota del periodo. B17 produce el error
  justamente en esa cola, así que N3 no sirve para calibrar.
- **La simulación** (`t225-prototipos/des.py`): llegadas de Poisson con el perfil horario medido, un
  hilo, rebanadas de 2 ms en turno rotatorio, cuota `q` por periodo de 100 ms, la cesión de N4 como
  tiempo de pared. Con λ→0 reproduce N5. Con la λ medida **sobrestima la concurrencia**, sobre todo
  en los cuatro nodos pesados. `cpu.stat` lo confirma desde el otro lado: `payments-api` se ahoga
  ≈ 1 vez por petición, 49 ms de media, que es lo que da N3 sin concurrencia. `cpu.max.burst` = 0,
  así que no hay ráfaga acumulada. Con β = 0,6 la cola de los nodos ligeros cuadra (`basket-c` 168
  frente a 162, `index-c` 98 frente a 101).
- **Lo que β no explica.** Los pesados siguen entre +10 y +50 % en el p99, y su p99 descansa en ~17
  muestras. β es una constante de ajuste, como `c_reb`; su causa probable es que las llegadas no son
  Poisson (bucle cerrado, E-48). **No verificado.**

## 3. B17 leído al pie de la letra: inalcanzable en las entradas

Si W ≫ q, el tiempo propio vale ≈ `W·P/q` y la ocupación de cuota `ρ = λ·W/(10·q)`, así que

```
tiempo propio ≈ 1000 · ρ / λ   [ms]      — sea cual sea la perilla (carga o límite)
```

La fracción del plazo que un nodo puede alcanzar sin pasar de una ocupación ρ al pico es
`f_max = 1000·ρ/(λ_pico·plazo)`:

| nodo (entrada) | plazo | λ pico | f_max (ρ 0,5) | f_max (ρ 0,8) |
|---|--:|--:|--:|--:|
| `catalog-api` | 2650 | 2,63 | 0,072 | 0,115 |
| `edge-api` | 1500 | 3,36 | 0,099 | 0,159 |
| `front-c` | 3050 | 3,25 | **0,050** | 0,081 |
| `edge-d` | 3300 | 2,90 | **0,052** | 0,084 |

Las hojas, en cambio, llegan holgadas (`auth-api` 2,4; `archive-d` 2,7). Con una sola `f` ≤ 0,05,
ningún nodo queda cerca de su plazo: **tasa e2e ≈ 0** en las cuatro.

## 4. B17 leído sobre el margen propio: tampoco

Segunda lectura, coherente con N10: «plazo propio» = plazo del nodo − el mayor *timeout* hacia sus
hijos (en una hoja, su plazo entero). Las entradas pasan a `f_max` ≈ 0,2–0,35. Simulado
(`t225-prototipos/b17.py`, la carga como perilla):

| f | a | b | c | d |
|--:|--:|--:|--:|--:|
| 0,10 | 0,00 % | 0,00 % | 0,00 % | 0,00 % |
| 0,20 | 0,00 % | 0,31 % | 0,00 % | 0,00 % |

Con f = 0,2, `edge-api` ya va a ρ = 0,58 al pico y el único error es de `ledger-api`, una hoja. **La
razón es la misma en las dos lecturas.** N10 anida los plazos con holgura
—`plazo(u) > timeout(u→v) > plazo(v)`, dimensionados a ≥ 3·E[S]—, así que el plazo de un nodo
superior contiene el presupuesto **entero** de sus hijos y el subárbol real no lo gasta nunca. Para
fallar por su propio plazo, el nodo tendría que llenar esa diferencia con tiempo propio, y no puede
sin saturar la cuota. Solo las hojas y casi-hojas se acercan a su plazo: **B17 degenera en B16**.

## 5. Las tres salidas, medidas

**(S1) Plazos derivados de lo medido — una constante `m` para el banco.**
`plazo(n) = max(m·E[S_total(n)], plazo de cada hijo + 2·margen)`, *timeout* = plazo del hijo +
margen (50 ms). Carga y cuota sin tocar. Es la regla de dimensionado de N10 aplicada con igualdad, y
**da base empírica a los plazos**, que era el vacío declarado de B17. Simulado
(`t225-prototipos/b12.py`):

| m | a | b | c | d |
|--:|--:|--:|--:|--:|
| 2,0 | 1,03 % | 12,3 % | 4,21 % | 2,00 % |
| 2,5 | 0,33 % | 8,71 % | 1,20 % | 0,76 % |
| 3,0 | 0,01 % | 5,74 % | 0,37 % | 0,55 % |
| 4,0 | 0,00 % | 3,52 % | 0,34 % | 0,06 % |

El error **sí** aparece, pero se concentra en los cuatro pesados (`pricing-api`, `price-c`,
`payments-api`, `payment-d`) y en `ledger-api`, cuya cola es larga en términos relativos. `arq-b` no
entra en banda ni con m = 4. Con A1 el escalar por arquitectura la metería, pero el reparto **no**
es el de B17: el error lo pone la forma de la cola de cada nodo, no su cercanía declarada al plazo.

**(S2) Reescalar los plazos y *timeouts* declarados por un factor común.** Conserva la forma del
anidamiento de Fase 3. Para que las entradas alcancen f ≈ 0,4 hace falta un factor ≈ 0,12, que deja
hojas con 25 ms de plazo, donde el salto de red y los dos Envoy ya pesan. Es S1 sin base empírica.

**(S3) Aceptar la degeneración y declararla.** B17 con techo de alcanzabilidad: cada nodo en
`min(f, f_max)`. Las entradas no fallan nunca por sí mismas y el error nace en hojas y casi-hojas.
Es B16, con su vacío: casi ningún nodo falla por su propia razón.

## 6. Límites de esta medida

- **Dos días simulados.** Suficiente para medias y medianas; el p99 de los nodos de λ baja descansa
  en pocas muestras. Repetir `--medir` con más horas antes de fijar números (y sin cruzar reinicios).
- **Bucle cerrado sin modelar** (E-48): la λ se tomó fija, y en el banco cae cuando E[S] sube.
- **Aristas independientes y sin reintentos**, como N6–N7.
- La simulación modela **un** hilo. El nodo tiene 7–11 hilos (libuv, GC); su CPU entra en la misma
  cuota y no está contada. Puede ser parte de lo que absorbe β.

## 7. Qué sigue

Nada se aplica al banco hasta que D-2.10 se resuelva otra vez. Cuando se elija, `--holgura` (o
`--plazos`, si gana S1) entra en `modelo-servicio.py` con la simulación como motor, y los prototipos
de `t225-prototipos/` se retiran.
