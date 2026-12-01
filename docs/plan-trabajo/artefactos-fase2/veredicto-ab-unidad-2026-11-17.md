# El veredicto del A/B: la unidad **no** es neutra

**Fecha:** 2026-11-17 · **Cierra:** **E-62** · **Tarea:** T-228 (checkpoint) ·
**Herramientas:** `tools/fase2/ab-unidad.py`, `tools/fase2/verificar-unidad.py`, cAdvisor del kubelet

> **El resultado en una frase.** Mover `UNIDAD_TRABAJO_MS` de 10 a 15 ms **conservando el trabajo
> absoluto exacto** (75 ms a los dos lados, comprobado en decimal) hace que `payments-api` sea
> **+14 % más lento, de forma persistente**. No es calentamiento, no es el host, y no es ruido: es la
> unidad. Y eso **invalida la premisa del checkpoint de T-228**, que daba por hecho que conservar el
> trabajo bastaba para que `E[S]` no se moviera.

**Ventana del A/B:** aplicado **02:19:42**, corte de medida **02:34:42**, revertido
**03:43:00–03:43:06 UTC**. El banco estuvo **1 h 23 min** con un nodo fuera de la línea base, y
está de vuelta: `unidadMs` 10, `carga.media` 7,5, cero anotaciones `banco/unidad-override`.

---

## 1. Lo primero que hay que deshacer: tres «fallos» que son uno

La herramienta sacó **tres nodos de `arq-a` fuera de banda**, y eso asusta hasta que se mira el grafo.
`arq-a` es una **cadena pura** —`catalog-api` → `orders-api` → `payments-api` → `auth-api`— y
`time_transaction` es la duración de la petición **vista en ese nodo, esperas aguas abajo incluidas**.
O sea: si el tratado se vuelve más lento, sus **llamadores** se vuelven más lentos, y el aparato lo
cuenta como si fueran nodos distintos averiándose a la vez.

Con las probabilidades de llamada del propio manifiesto la cuenta cierra sola:

| nodo | papel en la cadena | Δ observado | Δ que predice la propagación |
|---|---|--:|--:|
| `payments-api` | **el tratado** | **+19,46 ms** | — |
| `orders-api` | llama al tratado con *p* = 0,5 | +8,90 ms | 0,5 × 19,46 = **+9,73** |
| `catalog-api` | llama a `orders` con *p* = 0,4 | +4,23 ms | 0,4 × 8,90 = **+3,56** |
| `auth-api` | **aguas abajo** del tratado | +0,05 ms | **0,00** ✓ |

El nodo que *no* se mueve es justo el único que no puede moverse: el que está **debajo** del tratado.
Un termómetro en la cadena de montaje: si una estación se atasca, las de antes acumulan cola y la de
después no se entera. Tres lecturas, un atasco.

**Consecuencia para el aparato de medida, y es un defecto real:** la prueba de signos de
`verificar-unidad.py` trata los 25 nodos como 25 observaciones independientes. No lo son. Contando la
cadena de `arq-a` como **una** observación:

| cómo se cuenta | positivos | *p* (dos colas) | lectura |
|---|--:|--:|---|
| 25 nodos «independientes» (lo que imprime hoy) | 18 de 25 | **0,043** | «sesgo sistemático» |
| cadena de `arq-a` = 1 observación | 16 de 23 | **0,093** | compatible con ruido |

El «SESGO SISTEMÁTICO: no es ruido» que imprimió la herramienta **es el propio efecto del A/B
contado tres veces**. Queda anotado como **E-65**.

## 2. Que no es calentamiento: la curva no decae

Esta era la hipótesis a batir, porque es la que ganó en **E-52**: allí el ~+5 % medido a los 5 min del
despliegue resultó ser el JIT de V8 calentándose, y solo se descartó con una ventana tranquila de un
día simulado. Así que el corte se tomó **15 min después** del despliegue… y aun así hay que
demostrarlo.

Desvío del tratado **normalizado por fase del ciclo** (cubos de 0,5 h simulada, referencia = las 24 h
anteriores al despliegue), por tramos de 10 min de reloj desde el despliegue:

| min desde el despliegue | 0 | 10 | 20 | 30 | 40 | 50 | 60 | 70 | 80 |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| **`payments-api`** (tratado) | +14,3 | +11,6 | +11,5 | +14,6 | +23,6 | +6,7 | **+16,3** | **+20,8** | +12,0 |
| `auth-api` (control, aguas abajo) | +0,1 | −0,1 | +0,2 | −0,4 | +5,6 | −0,4 | −0,7 | +2,1 | −6,2 |

**No decae.** El minuto 70 (+20,8 %) está igual o peor que el minuto 0 (+14,3 %). Un calentamiento
tiene forma de curva que baja; esto es un **escalón plano**. Los tramos de 40 y 80 min van con
muestras de 9 a 13 filas —el valle del ciclo— y por eso oscilan en los dos sentidos; los tramos
gruesos son los de 0, 10, 60 y 70.

Y el control de al lado **está plano en cero** durante toda la ventana, lo que mata de paso el segundo
confusor que E-52 dejó escrito: el host no está derivando. (Carga del host al leer: 1,36 de 8 núcleos
instantánea, 2,20 a 5 min, contra el 1,44 de la ventana tranquila del 11-14. El tramo positivo suave
de `arq-d` —de +0,5 a +3,0 %— probablemente sea eso, y es lo que queda del 16 de 23.)

## 3. Por qué pasa: no es *cuánto* ahoga la cuota, es **dónde corta**

Aquí estaba la sorpresa. La explicación cómoda sería «con la unidad gruesa el nodo se ahoga más», y
**es falsa**. Medido en cAdvisor sobre el contenedor tratado —cuyo contador arranca exactamente en el
despliegue, así que cubre la ventana del A/B y nada más— contra la tabla de **E-45/T-229** del 11-10
para el mismo nodo:

| | unidad 10 ms (11-10) | unidad 15 ms (el A/B) |
|---|--:|--:|
| periodos ahogados | **25,9 %** | **20,9 %** |
| espera por periodo ahogado | **38,0 ms** | **50,7 ms** |
| espera por periodo (producto) | 9,8 ms | 10,6 ms |

Con la unidad gruesa el nodo se ahoga **menos veces** y cada ahogo le cuesta **más**. Y la razón es
aritmética elemental: la cuota de `payments-api` es `q` = 400m ÷ 10 = **40 ms** de cada periodo de
100 ms, y el trabajo de una petición se quema en **trozos del tamaño de la unidad**.

- Con trozos de **10 ms**: 40 ÷ 10 = **4 trozos exactos**. La cuota se agota **en la frontera de un
  trozo**: el trabajo se corta donde iba a pararse de todos modos.
- Con trozos de **15 ms**: 40 ÷ 15 = **2,67**. Caben dos trozos (30 ms) y sobran 10 ms, que no dan
  para el tercero. La cuota se agota **dentro** de un trozo, y lo que queda de ese trozo espera al
  periodo siguiente.

Es la diferencia entre cortar una tabla por las marcas y cortarla por la mitad de una marca. El
trabajo total es el mismo —75 ms de los dos lados, por construcción— pero **el sitio donde la cuota
lo interrumpe no lo es**, y ese sitio es lo que paga la latencia. **E-45** ya había dejado escrito que
este término es **discontinuo** y que «la aritmética lineal con la que se calcularon las cargas
objetivo de T-214 es inválida». Esto es ese mismo término, visto por primera vez en un A/B controlado.

**Lo que es hipótesis y lo que es medida, dicho claro.** Medido: el escalón de +14 % y las dos cifras
de ahogo. Hipótesis: que la causa sea la **divisibilidad de `q` entre la unidad**. Se prueba o se
rompe con una predicción concreta y barata: el efecto debe **desaparecer** en un nodo cuya `q` sea
múltiplo de la unidad, y debe **aparecer** en uno cuya `q` no lo sea (`pricing-api` y `price-c` tienen
`q` = 35 ms, que no es múltiplo ni de 10 ni de 15). Y el estadístico que discrimina es la **espera por
ahogo**, no el porcentaje de periodos. Eso es trabajo de **T-232**.

**Caveat de método, porque las dos columnas no se midieron igual:** la del 11-10 es una **resta de dos
muestras separadas 180 s** en una fase concreta del ciclo; la del A/B es el **acumulado** del
contenedor sobre un día simulado completo. Comparables en orden de magnitud, no en la segunda cifra.
Una comparación limpia necesita el mismo método a los dos lados — otra razón para T-232.

## 4. Qué le hace esto a T-228

El checkpoint de T-228 está escrito así (riesgos de Fase 2): *«exige `E[S]` por nodo dentro del ±5 %
del valor de hoy, que es la prueba de que solo cambió la unidad»*. Y la premisa de T-228 era que
*«el trabajo absoluto está conservado por aserción»*, de donde se seguía que `E[S]` no debía moverse.

**Esa implicación es falsa, y ahora está medida:** conservar `media × unidad` **no** conserva `E[S]`,
porque entre los dos hay un término de cuota que depende del **tamaño del trozo**, no solo del total.
Así que el checkpoint no es un checkpoint que esté **sin cumplir**: es un checkpoint que **no se puede
cumplir**, porque pide invariancia a un cambio que demostrablemente no la tiene.

Lo que esto **no** cambia: nada de lo que ya está calibrado o por calibrar se cae. **T-225 y T-214c
calibran sobre `E[S]` medido, no predicho** —que es exactamente el riesgo que **D-2.8** cubre—, y el
corpus está entero y es homogéneo: la unidad es **10 ms en los 25 nodos**, antes y después del A/B.
La unidad no es neutra, pero es **uniforme**, y para comparar arquitecturas entre sí eso es lo que
hace falta.

Lo que sí cambia es **el capítulo de validez**, y a mejor: la dispersión por nodo que E-52 dejó como
«deriva declarada del instrumento» **tiene nombre**. No es ruido que haya que pedir disculpas por
tener; es un efecto identificado, medido en un A/B de un solo cambio, con un mecanismo propuesto y una
prueba pendiente que lo confirma o lo tira. Eso se escribe en una tesis mucho mejor que «no se pudo
separar».

## 5. Lo que queda

1. **T-228 cierra** con el checkpoint **declarado inválido y sustituido**: la unidad es uniforme en
   los 25 nodos y `E[S]` se usa **medido**. No se reabre la calibración.
2. **T-232 hereda la prueba del mecanismo** (la predicción de la divisibilidad de `q`, con la espera
   por ahogo como estadístico). Es la mejor razón que ha tenido T-232 para existir: la magnitud que
   decide esto **ya se publica y nadie la recoge**.
3. **`verificar-unidad.py` necesita arreglo** (**E-65**): o descuenta el tiempo aguas abajo, o declara
   cada cadena como una observación, o la prueba de signos seguirá contando propagación como sesgo.
4. **La ventana del A/B sale del corpus**, y está fechada al segundo para poder sacarla: entre
   **02:19:42 y 03:43:06 UTC** `arq-a` tuvo un nodo a otra unidad y dos nodos con la latencia
   desplazada por propagación. Declarado en `ESTADO-ACTUAL.md §2`, punto (3), junto a los cinco huecos
   de ingesta y las ventanas de rollout. Para eso se escribió `ab-e62-registro.json`: un A/B cuyo
   instante solo vive en la terminal es un A/B que contamina el corpus sin dejar rastro.
5. **Regla de E-62, confirmada por su propio uso:** un cambio por redespliegue cuando el redespliegue
   es el instrumento de medida. El A/B funcionó precisamente porque solo movió una cosa en un nodo.


---

## Revisión 2026-11-30: el reinicio es un confusor que este veredicto no descartó

T-235 midió que **cada reinicio de un pod sortea un nivel de `E[S]`** que el nodo conserva días
(**E-68**, `kernel-y-reinicios-2026-11-30.md`): un reinicio del host con el mismo kernel desplazó nodos
sueltos ±10–18 % sin ningún otro cambio. Este A/B cambió la unidad **y reinició** `payments-api`. El
argumento de arriba descartaba el calentamiento (la desviación no decae) y la deriva del host
(`auth-api` plano), pero **un nivel sorteado al reiniciar tampoco decae y tampoco mueve al vecino**:
es indistinguible con un solo reinicio.

A favor de la unidad: los dos reinicios conocidos de `payments-api` **sin** cambio lo movieron **+4,5 %**
y **−0,4 %**, frente al **+16,9 %** del A/B (medido de nuevo con tiempo propio), y la reversión —otro
reinicio— lo devolvió a su nivel. **Veredicto revisado: la unidad no neutra es lo más probable, no lo
probado.** El diseño que lo decide es un ABAB con reinicios placebo. Las tablas y el mecanismo de este
documento se conservan tal cual; lo que cambia es el grado de certeza.
