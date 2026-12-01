# Las tres decisiones de Fase 2 — inventario completo de alternativas

**Fecha:** 2026-10-27 · **Ampliado:** 2026-11-07 · **Decide:** D-2.10 (abierta), D-2.7 y D-2.9
(cerradas) · **Pide:** el usuario, «busca más alternativas y lista todas con pros y contras, define el
posible vacío metodológico de cada una», y el 2026-11-07 «verifiquemos más alternativas» para el
reparto

> **Estado al 2026-11-10.** **Eje B cerrado: B17** («B-17 me parece correcto»). **Eje C: C5.** Queda
> abierto solo el **eje A**: una constante para todo el banco (**A4**) o una por arquitectura (**A1**)
> — comparados con números en el bloque «Eje A *(continuación)*». Y **D-2.9 cambia de sentido**: el
> fin de semana **se elimina** («la instrucción es eliminar fines de semana … por ahora anotada como
> riesgo»), aplicado como interruptor `CICLO_SEMANAL=0`; el bloque F1–F9 de abajo describe el estado
> anterior y se conserva porque el motivo del descarte sigue valiendo.

> **Estado al 2026-11-07.** **D-2.7 cerrada**: la cuota pasa a ser la **unidad de cómputo** del
> modelo (E4 + E5 absorbida + E1; E2, E3, E6 y E7 descartadas). **D-2.9 cerrada**: el reloj no se
> toca, el fin de semana ya está implementado y el confusor de fase se anota como riesgo (F1, F3 y
> F7 descartadas; F5 y F6 siguen disponibles como decisiones de *análisis*). **D-2.10 sigue
> abierta**, reencuadrada: descartado todo el eje B que declara valores por nodo (B2–B5, B8) y
> descartado volver al cuello; se añaden **B9–B16** y **C5**.

> **Qué es aquí un «vacío metodológico»:** la afirmación que la tesis **no podría defender** si se
> toma esa opción. No es un inconveniente práctico — es lo que un evaluador podría objetar y para lo
> que no habría respuesta.

---

## D-2.10 — el reparto del error

La decisión no es una, son **tres ejes independientes**. Confundirlos es lo que hacía la pregunta
difícil de contestar. **❌ marca las opciones descartadas** por las RTA del 2026-10-27 y del
2026-11-07; se conservan porque el motivo del descarte es parte del argumento.

### Eje A — qué se iguala **entre** arquitecturas (el nivel)

| # | opción | a favor | en contra | vacío metodológico |
|---|---|---|---|---|
| A1 | **Tasa por transacción** igual en las cuatro | Es la tasa que se ve en la traza, que es el dato que consumen los detectores | Obliga a tasas por nodo muy distintas (factor 4 entre `a` y `d`) | Las series **por nodo** no son comparables entre arquitecturas. *Mitigado*: ya se decidió que los modelos se comparan dentro de una misma arquitectura, nunca entre ellas |
| A2 | **Tasa por nodo** igual en las cuatro | Cada nodo es una pieza equivalente; las series por nodo sí serían comparables | La tasa por transacción se multiplica por la profundidad: `arq-d` perdería 4× más clientes que `arq-a` | No se puede afirmar que las cuatro tengan «la misma normalidad»: cualquier diferencia de rendimiento del detector queda confundida con la tasa de error de partida |
| A3 | **Errores por segundo** iguales (absolutos, no tasa) | Trivial de verificar | Ignora que las arquitecturas ven caudales distintos | El corpus no tiene una tasa declarada; la frecuencia de la clase positiva depende del caudal, y eso descalibra cualquier métrica sensible al desbalance |
| A4 | **No igualar**: nivel declarado por arquitectura y tratado como covariable | Máxima libertad; permite arquitecturas «caóticas en su normalidad», que es algo que pediste en su momento | Hay que estimar el efecto del nivel, y con una repetición por celda no es estimable | Sin repetición, la covariable no se puede separar del efecto de la complejidad. El vacío es **estadístico, no conceptual**: se cierra con repeticiones |
| A5 | **Igualar por salto** (tasa por visita a nodo, ponderada por tráfico) | Intermedio entre A1 y A2 | Es A2 renormalizado; hereda su problema atenuado | El mismo de A2, en menor grado, y añade una magnitud que no se observa directamente en la traza |

### Eje A *(continuación, 2026-11-10)* — **A1 frente a A4, con números**

> **Por qué hay una continuación.** El eje B quedó resuelto con **B17** (RTA del 2026-11-10: «B-17 me
> parece correcto»), y entonces el eje A deja de ser una preferencia abstracta: B17 fija *una sola
> constante* —la fracción del plazo propio— y la pregunta pasa a ser si esa constante es **una para
> todo el banco** (A4) o **una por arquitectura** (A1).

**La magnitud que decide.** Con una regla única, la tasa por transacción de cada arquitectura es su
tasa por nodo compuesta sobre los **saltos esperados**: `a` 1,74 · `b` 3,97 · `c` 5,90 · `d` 6,94. La
dispersión que impone la topología es por tanto **3,99×**, y es una **cota inferior**: bajo B17 un
nodo profundo falla por su tiempo propio *más* el de sus hijos, así que la amplificación real es
mayor.

| escenario (una sola constante, A4) | `p` por nodo | `a` | `b` | `c` | `d` |
|---|--:|--:|--:|--:|--:|
| centro de la ventana que cabe en la banda 0,5–2 % | 0,2892 % | **0,50 %** | 1,14 % | 1,69 % | **1,99 %** |
| calibrada para que `a` quede en el centro de banda | 0,7203 % | 1,25 % | 2,83 % | 4,18 % | **4,89 %** |
| calibrada para que `d` quede en el centro de banda | 0,1811 % | **0,31 %** | 0,72 % | 1,06 % | 1,25 % |

**El hallazgo:** la banda declarada 0,5–2 % (D-2.3) admite A4 en **una ventana de 0,0030 pp** —`p`
entre 0,2877 % y 0,2907 %—. Es decir: **cabe, pero en el filo**, con `a` pegada al suelo y `d` pegada
al techo y sin margen para el error del modelo, que hoy es del 7,5 % (T-220). Para que la constante
única tolere ±10 % de error habría que declarar la banda **0,45–2,19 %**, y ±20 % pide **0,40–2,38 %**.
Eso no es un impedimento —la banda es una decisión declarada, no un dato— pero **hay que ensancharla
antes de medir**, no después.

| | **A1** (una constante por arquitectura) | **A4** (una constante para todo el banco) |
|---|---|---|
| parámetros libres | 4 | **1** |
| tasa e2e | igualada por construcción, 1,25 % en las cuatro | consecuencia del grafo: 0,50 / 1,14 / 1,69 / 1,99 % |
| banda 0,5–2 % | holgada | **en el filo**; hay que ensancharla a ≈ 0,4–2,4 % |
| lo que la tesis puede afirmar | «las cuatro tienen la misma normalidad al nivel e2e» | «la misma regla local produce **4× más error e2e** en la arquitectura profunda» — que es un **resultado**, no una calibración |
| comparación intra-arquitectura (la declarada) | válida | **válida igual**: dentro de un bloque los cuatro modelos ven el mismo corpus |
| hipótesis que cruzan arquitecturas | protegidas | **confundidas** (ver riesgos 1 y 3) |
| trabajo de calibración | T-225 + T-214b/c por arquitectura | una sola búsqueda; T-214b/c se simplifican |

**Los riesgos de A4, uno a uno.**

1. **Estadístico, el ya anotado.** El nivel pasa a covariable y con **una corrida por celda no es
   estimable**: no se puede separar «`arq-d` detecta peor porque es compleja» de «porque arrancaba
   con 4× más error». Cerrarlo exige variar el nivel **dentro** de cada arquitectura, o sea ≥ 2
   niveles × 4 arquitecturas: las 68 campañas pasan a 136 y las 10,3 h a ≈ 20,6 h — y eso **compite**
   con el ×3–4 que Fase 4 §4.4 ya contempla para repetir en varias fases del ciclo.
2. **Dos efectos del grafo quedan pegados.** El confusor no es externo: el nivel de error *lo causa*
   la topología. Luego el enunciado honesto no es «hay un confusor», sino «la arquitectura actúa por
   **dos vías** —más series y más propagación, y más error de base— y la tesis no puede decir cuánto
   aporta cada una». Es más defendible que un confusor ajeno, y es menos de lo que A1 permite afirmar.
3. **La hipótesis de TranAD es la que más sufre.** Es la **única** de las cuatro de `08-fase7 §1` que
   cruza el eje de complejidad directamente (transferencia *few-shot* A→B→C). Con A4, «necesita menos
   datos de la arquitectura destino» queda confundido con «la arquitectura destino tiene otra tasa de
   base», y F1 sin *point-adjustment* —la métrica principal— es sensible a la prevalencia. La de GDN,
   USAD y OmniAnomaly no se ven afectadas: son intra-arquitectura.
4. **Riesgo de viabilidad, el único que no se cierra escribiéndolo.** El 3,99× es cota inferior. Si
   la amplificación medida en T-226 resulta mayor, **ninguna constante única** cabe en una banda
   razonable, y la salida sería ensanchar la banda *después* de ver los datos — que es exactamente lo
   que no se puede hacer. Mitigación: fijar la banda en T-225, antes de calibrar, con el margen ya
   calculado arriba.

**Lo que A1 cuesta, para que la comparación sea justa.** A1 no es gratis: el escalar por arquitectura
**absorbe el efecto de la topología sobre la tasa de error**, que es un resultado medible del banco, y
lo convierte en una constante de calibración. Y obliga a decir explícitamente que «la misma
normalidad» solo es cierto al nivel e2e, no localmente (vacío de B10/B17). A1 **protege una
comparación sacrificando un hallazgo**; A4 **conserva el hallazgo sacrificando una comparación** —y la
que sacrifica no es la principal, sino la transferencia de TranAD.

**ELEGIDA A1 CON LA VÍA (RTA del 2026-11-10: «vamos con la recomendación A1, con una vía que no
renuncia al hallazgo»).** El razonamiento que la sostiene, conservado: **A1**, por el riesgo 3 — la hipótesis de TranAD es la única que cruza el eje de
complejidad y es la que la tesis declara como aportación propia sobre ese eje; perderla para ganar un
hallazgo que ninguna hipótesis declarada pide es un mal cambio. **Pero A4 queda viable y documentada**,
y hay una tercera vía que las reconcilia sin coste de campañas: **ejecutar A4 solo en la línea base de
normalidad** —medir y publicar la tasa e2e que la regla única produce en las cuatro, que es el
hallazgo— y **aplicar A1 para las campañas**, que es donde la comparabilidad hace falta. Son dos
corridas de línea base, no 68 campañas más.

### Eje B — cómo se distribuye **dentro** de la arquitectura (la forma)

| # | opción | a favor | en contra | vacío metodológico |
|---|---|---|---|---|
| B1 ❌ | **Uniforme** por nodo | La regla más simple de enunciar y defender | **No es viable en `arq-d`**: `inventory-d` y `order-d` no tienen ningún `en_vuelo` que funcione | Para hacerla viable habría que **modificar `arq-d`** (plazos o topología). La arquitectura dejaría de ser variable independiente: se tocó para que la calibración cupiera |
| B2 ❌ | **∝ demanda** (N11) | Única viable en las cuatro; se deriva del manifiesto, así que la regla no depende de la arquitectura | La forma sale de una fórmula propia | **No tiene base empírica.** A «¿por qué esa forma?» la respuesta es «porque fue la que funcionó», que es ingeniería, no método |
| B3 ❌ | **∝ tráfico visto** | Intuitiva: donde pasa más gente, más fallos | Viable solo en parte; en `arq-c` deja tres nodos sin ventana | El de B2, y además la forma correlaciona con la posición topológica, lo que confunde «error» con «centralidad» |
| B4 ❌ | **∝ profundidad** (más error en hojas, o más en la entrada) | Convierte la posición en la variable explícita | Arbitraria en el signo: no hay razón para preferir hojas o entrada | No hay literatura que respalde un gradiente de error por profundidad; sería un supuesto sin fuente |
| B5 ❌ | **Libre nodo a nodo** en el manifiesto | Control total; permite construir firmas a medida | 25 parámetros fuera del vector de complejidad | **El vector de complejidad pierde su papel de variable explicativa**: habría 25 perillas más capaces de explicar el resultado. Es el vacío más grave de la lista |
| B6 | **Sorteada de una distribución declarada** (p. ej. lognormal con media y dispersión en el manifiesto, semilla fija) | Reproducible por la semilla; la heterogeneidad del error pasa a ser **variable de estudio** (dispersión alta o baja); es lo que se parece a un sistema real, donde la heterogeneidad no se explica | Un sorteo puede dejar un nodo inviable; hay que re-sortear o acotar | La forma concreta sigue siendo arbitraria, pero **el vacío se convierte en un parámetro declarado**, que es la salida metodológicamente honesta: ya no se afirma conocer la forma, se declara su dispersión |
| B7 | **Heredada de un sistema real** (traza pública de microservicios) | La base empírica que le falta a todas las demás; citable | Hay que **verificar** que alguna traza pública publique tasa de error por servicio, no solo grafo y latencias; y el mapeo de sus servicios a nuestros nodos es arbitrario | Si la traza no trae errores por servicio, la opción no existe. Si los trae, el vacío es el **mapeo**: por qué su servicio X es nuestro nodo Y |
| B8 ❌ | **Concentrada en un subconjunto declarado** (cuello + entrada) | Intermedio entre un nodo y los 25 | Hay que justificar el subconjunto en cada arquitectura | «Dos de cuatro» y «dos de nueve» no son el mismo tratamiento: vuelve el problema de A1/A2 en pequeño |

### Eje C — por qué mecanismo se consigue (la perilla)

| # | opción | a favor | en contra | vacío metodológico |
|---|---|---|---|---|
| C1 ❌ | **Mostradores estrechos** (`en_vuelo` mínimo viable) | Barato en CPU del host: `arq-a` sumaría carga 1,45 | El nodo queda ocioso el 99 %: rechaza por estrechez, no por saturación. `arq-a` trabajaría **menos que hoy**; la latencia baja y el ahogo de cuota desaparece | **Solo se mueve el contador de errores.** La tesis no podría afirmar que las anomalías son multivariantes: no habría nada en latencia ni en recursos que un detector multivariante pueda aprovechar frente a un umbral sobre la tasa de 5xx |
| C2 ❌ | **Mostradores anchos y llenos** (`en_vuelo` máximo viable) | El error sale de saturación real; latencia y ahogo se mueven con él | Más CPU del host (carga 13,50 en `arq-a`); hay que verificar la estabilidad de la cascada | El rango viable de `en_vuelo` depende del plazo declarado, que no está justificado empíricamente. Vacío heredado de Fase 3 |
| C3 | **Por plazo** en vez de por rechazo | Produce `causa_error = deadline`, que es una firma temporal más rica | Rompe el anidamiento de plazos (N10) si no se dimensiona con cuidado | El error lo escribiría un nodo distinto del que lo causó: el *ground truth* apuntaría al sitio equivocado |
| C4 | **Mezcla declarada** de los tres mecanismos | La más realista | Tres restricciones simultáneas sobre el mismo punto de operación | La mezcla no es identificable: varias combinaciones dan la misma tasa observada, así que el *ground truth* del mecanismo no es recuperable desde la traza |

*Propuesta del 2026-10-27, **superada** por la RTA del 2026-11-07: A1 · B2 · C2.*

### Eje B *(continuación, 2026-11-07)* — reglas **únicas**, relativas al grafo

> **Por qué hay una continuación.** La RTA del 2026-11-07 descarta todo lo que declara valores por
> nodo —**B2, B3, B4, B5 y B8**— porque rompe la comparabilidad: si cada nodo lleva su propio `p`,
> dos nodos de arquitecturas distintas no son piezas equivalentes y los 25 valores son parámetros
> libres **fuera** del vector de complejidad. También descarta volver a concentrar el error en el
> cuello. Lo que se busca es una **regla local idéntica en los 25 nodos**, con la distribución del
> error como respuesta del grafo. **B1 sigue descartada** por inviable en `arq-d`; **B6 y B7** siguen
> vivas como variantes de la regla, no como formas por nodo.

| # | opción | a favor | en contra | vacío metodológico |
|---|---|---|---|---|
| **B9** | **Misma holgura relativa en los 25 nodos**: el límite de cada nodo es el mismo múltiplo de su propia función de servicio | **Cero** parámetros por nodo y **uno** para todo el banco. Cualquier diferencia entre arquitecturas es atribuible solo al grafo, que es la afirmación central de la tesis. La atrición de `arq-a` frente al *fan-out* determinista de `arq-b` ya está medida entregando la misma media con **varianzas distintas** (E-2), así que la misma holgura produce tasas distintas por topología | La tasa e2e **no queda igualada**: las cuatro arquitecturas caen donde el grafo las deje, y alguna puede salirse de la banda 0,5–2 % | Es el vacío de **A4**: el nivel de error pasa a ser covariable y **con una corrida por celda no es estimable**. Vacío estadístico, no conceptual: se cierra con repeticiones |
| **B10** | **Misma holgura relativa + un escalar por arquitectura** que mete la tasa e2e en banda | Cuatro números en total, **ninguno** por nodo. Conserva la comparabilidad **dentro** de cada arquitectura, que es donde la tesis compara modelos, y cumple A1 | La holgura difiere entre arquitecturas, así que la regla no es literalmente la misma en las cuatro | «Las cuatro tienen la misma normalidad» solo es cierto **al nivel e2e**, no localmente. Defendible porque la comparación declarada es intra-arquitectura, pero hay que decirlo explícitamente |
| **B11** | **Por capa topológica**: los nodos a la misma profundidad comparten holgura | Pocos parámetros (4, 3, 5 y 6 capas) y derivados del grafo | La profundidad de un nodo es ambigua cuando le llegan caminos de distinta longitud | El de **B4**: no hay literatura que respalde un gradiente de error por profundidad, y aquí además hay que declarar el signo |
| **B12** | **La regla sobre las aristas, no sobre los nodos**: el `timeout` de cada arista es el mismo múltiplo del `E[S]` del hijo | El grafo *son* sus aristas: lo más literalmente «relativo al grafo» de la lista. El mecanismo B ya existe y una arista es la pieza que de verdad se repite entre arquitecturas | Hay que respetar el anidamiento de plazos (N10) en **todos** los caminos a la vez, no solo por arista | El error lo escribe el **llamador**, así que el *ground truth* señala la arista y no el nodo que tardó. Es el vacío de **C3** trasladado a la topología |
| **B13** | **Sobre el camino crítico** (la rama más profunda) | Distribuido —no es un nodo— y definido por el grafo, sin parámetros libres | El camino crítico de `arq-a` es casi todo el grafo (4 de 4 nodos) y el de `arq-d` son 6 de 9 | «Todo el grafo» y «dos tercios del grafo» no son el mismo tratamiento: reaparece A1 frente a A2 encubierto |
| **B14** | **∝ `llegada_relativa`** (solo probabilidades de arista propagadas, sin umbrales del manifiesto) | Grafo **puro**: a diferencia de B2 no mezcla tráfico con el techo de CPU declarado. Un parámetro global | La entrada se lleva siempre la mayor parte, por construcción | Confunde «error» con «centralidad»: un nodo tendría más error **por recibir más tráfico**, que es un supuesto sin fuente —y es justo el contrario del *fail-slow* de `[Gunawi-2018]`, donde falla el componente degradado, no el concurrido— |
| **B15** | **∝ grado de fan-out** (quien llama a más hijos está más expuesto) | Grafo puro; captura que la exposición crece con las dependencias | Deja las hojas —que no llaman a nadie— en error **cero** | Las hojas sin error hacen que el mecanismo D no tenga nada que propagar: la cascada quedaría apagada en el mismo sitio donde la tesis quiere medirla |
| **B16** | **Error declarado solo en las hojas y propagado hacia arriba** por el mecanismo D | La tasa e2e queda como función **pura** de la alcanzabilidad del grafo, que es lo más cerca de «el error es relativo al grafo» que se puede escribir. Enciende el mecanismo D por construcción | Un parámetro por tipo de hoja; y la propagación amplifica, así que la banda e2e es sensible | La causa dominante sería `dependencia` en casi todo el grafo: **casi ningún nodo falla por su propia razón**, la firma multivariante aguas arriba es débil y el *ground truth* siempre apunta a una hoja |

### Eje C *(continuación, 2026-11-07)* — el mecanismo que abre D-2.7

| # | opción | a favor | en contra | vacío metodológico |
|---|---|---|---|---|
| **C5** | **Encolamiento contra el plazo, en unidades de cómputo**: límite y función de servicio en la misma unidad (1 u = 10 ms de CPU en el periodo de 100 ms); el fallo aparece cuando la cola hace inalcanzable el plazo | La magnitud queda **declarada en el manifiesto** y en una unidad que el propio Kubernetes cuenta. Latencia, ahogo y error se mueven juntos, así que la anomalía es multivariante de hecho. `en_vuelo` baja a **raíl** y deja de ser perilla, con lo que desaparece la bifurcación C1/C2. Y el tramo de 100 ms pasa de *valor por defecto que estorba* a *unidad declarada* | Exige el cambio de unidad (T-228) y verificar el régimen contra el host (T-229): la contención real pediría ≈ 4,85 de 8 núcleos | La unidad es **la de este kernel**: una réplica con otro `--cpu-cfs-quota-period` tendría que reescalar `carga.media` y `umbral.cpu` a la vez. Queda como **instrucción de réplica comprobable**, no como agujero silencioso — pero sigue siendo una condición de entorno que la tesis hereda |

| **B17** | **La regla es relativa al PLAZO del nodo, no a su función de servicio**: cada nodo se configura para que su tiempo propio sea la misma fracción de su propio plazo declarado | Un parámetro para todo el banco, y **es el único que reparte de verdad**: todos los nodos quedan igual de cerca de fallar, así que el error se distribuye por todo el grafo en vez de concentrarse en las hojas. Los plazos ya son propiedad del grafo —están anidados por la regla N10, `plazo(hijo) < timeout < plazo(padre)`—, así que la regla sigue siendo relativa al grafo y no añade nada que elegir por nodo | El tiempo propio **no es ajustable de forma continua**: salta ~80 ms por cada periodo extra de cuota, así que un nodo con plazo corto tiene solo 2 o 3 puntos de operación alcanzables. Medido: con plazo de 200 ms y techo de 200m, los tiempos propios alcanzables son 61, 88 y 161 ms — la fracción objetivo no se puede acertar, solo aproximar | Los plazos declarados **no tienen base empírica**: se heredan de Fase 3. La forma del reparto descansa por tanto sobre ellos. Es un vacío mejor situado que «elegimos la forma» —el plazo ya está declarado, ya está anidado por una regla y ya es parte de la descripción de la arquitectura— pero es el mismo vacío movido de sitio |

> **Por qué aparece B17 (2026-11-07, al evaluar B10).** Con una sola holgura `k`, el tiempo propio de
> un nodo resulta **idéntico en los 25** —los periodos que tarda una petición son `1/k` y el tamaño
> del nodo se cancela—, que es justo lo que la hace comparable. Pero entonces **el nodo que revienta
> primero es siempre el de plazo más corto**, y esos son las hojas: `auth-api`, `ledger-api`,
> `audit-c`, `archive-d`. Medido a `k = 0,33`: `audit-c` y `archive-d` al **127 %** de su plazo
> mientras la entrada va al 36 %. Luego **B10 degenera en B16** —error en las hojas y propagación
> hacia arriba— y hereda su vacío: casi ningún nodo falla por su propia razón. B17 es la corrección
> mínima que conserva «una sola regla relativa al grafo» y reparte de verdad.

**DECIDIDO (2026-11-10): A1 · B17 · C5**, con la vía: la constante única se mide en la **línea base**
—ahí está el hallazgo de que el grafo por sí solo produce ≈ 4× más error e2e en `d` que en `a`— y el
escalar por arquitectura gobierna las **campañas**. D-2.10 queda cerrada en los tres ejes.
*(Texto del 2026-11-07, conservado: la justificación de B17 no cambia.)*

**Propuesta del 2026-11-07: A1 · B17 · C5**, revisada desde A1 · B10 · C5 al evaluarla con
números: B10 es correcta en su intención —una sola regla, nada por nodo— pero el tiempo propio que
produce es el mismo en los 25 nodos, así que el reparto lo acaba decidiendo el plazo más corto y
degenera en B16. **B17 mantiene la regla única y la hace relativa al plazo**, que ya es propiedad
declarada del grafo. **B10 y B9** quedan anotadas como variantes más limpias
—una sola constante para el banco entero— si se acepta que la tasa e2e difiera entre arquitecturas
(A4) y se asume su vacío estadístico. **B12** anotada como la alternativa a explorar si se objeta que
la holgura por nodo, aun con regla única, sigue siendo una propiedad del nodo y no del grafo.

---

## D-2.7 — el límite de CPU y el tramo de 100 ms

| # | opción | a favor | en contra | vacío metodológico |
|---|---|---|---|---|
| E1 | **Dejarlo emergente y medirlo** (T-223) | Es el *fail-slow* de `[Gunawi-2018]`; la latencia emerge de trabajo real | El mismo número hace dos trabajos: aislar y fijar latencia | **El término dominante de la latencia es un valor por defecto de Kubernetes, no del manifiesto.** Una réplica en un clúster con otro `--cpu-cfs-quota-period` mediría otra cosa. Es un vacío de **reproducibilidad**, el más serio de esta decisión |
| E2 ❌ | **Declarar el tramo** por nodo (como µBench) | Separa los dos significados; el tramo pasa a ser dimensión parametrizable | Kubernetes **no lo expone por pod**: es bandera del kubelet, de nodo, y la máquina es una sola. Habría que escribir `cpu.max` desde un contenedor privilegiado | El capítulo de aislamiento necesitaría un asterisco: se perforó el aislamiento para poder declarar la latencia |
| E3 ❌ | **Subir todos los techos** hasta que no haya ahogo | Simple | E-40 midió que 120m→400m solo lo bajó de 9,7× a 1,9×; harían falta techos que el host no tiene | La latencia dejaría de emerger de contención y volvería a ser un número declarado — justo lo que Fase 2 existe para sustituir |
| E4 | **Separar reserva y techo** declarando `umbral.cpu_requests` en las cuatro | **El campo ya existe y el chart ya lo cablea aparte** (`10-malla.yaml:101` y `:108`); hoy está vacío en `c` y `d` (**E-44**). Coste: declarar 17 números, sin código ni esquema | No elimina el ahogo ni declara el tramo | Resuelve el conflicto de «un número, dos trabajos», pero **el tramo de 100 ms sigue sin declarar**: el vacío de reproducibilidad de E1 permanece, solo deja de estar enredado con el aislamiento |
| E5 | **Registrar el tramo como constante de entorno** del corpus (documental, no aplicada) | Gratis; cierra el vacío de reproducibilidad **por declaración**: una réplica puede comprobar si su clúster coincide | No cambia nada del comportamiento | Se documenta el agujero en vez de taparlo. Es poco, pero es exactamente lo que exige la reproducibilidad: que el lector sepa qué tendría que igualar |
| E6 ❌ | **Quitar el límite y producir contención real** co-locando nodos que compitan | La contención más realista posible | Destruye el aislamiento entre arquitecturas | No se podría afirmar que los bloques son independientes. El host pasa a ser confusor de todas las comparaciones |
| E7 ❌ | **Usar ráfaga del cgroup** (`cpu.max.burst`) para suavizar el ahogo sin subir el techo | Permitiría un techo bajo con picos tolerados | **Hay que verificar** si k3s/cgroup v2 de este host lo expone y si Kubernetes tiene API para ello; puede no estar disponible | Si se aplica fuera de la API de Kubernetes, hereda el asterisco de E2 |

**Propuesta: E4 + E5 + E1.** Las tres son compatibles y suman: declarar la reserva en las cuatro
(barato, y cierra E-44), registrar el tramo como constante del corpus (cierra el vacío de
reproducibilidad por declaración) y seguir midiendo el ahogo (T-223). **E2 queda descartada** salvo
que el vector de complejidad llegue a necesitar el tramo como dimensión, porque su coste es el
aislamiento.

---

## D-2.9 — la fase del ciclo durante las campañas

> **Hallazgo que cambia el orden de preferencia:** las opciones que aplanan el ciclo durante las
> campañas (F1, F3, F7) crean un **desajuste entre entrenamiento y prueba**. Los detectores se
> entrenan sobre el corpus de normalidad, que **sí** tiene ritmo diario; si el corpus de campañas no
> lo tiene, un modelo que aprendió el ciclo marcará como anómalo **todo** el tramo plano. Eso no es
> un inconveniente: invalida la medición. Es un vacío que no había anotado.

| # | opción | a favor | en contra | vacío metodológico |
|---|---|---|---|---|
| F1 ❌ | **Frenar el reloj** durante el lote | Gratis en tiempo de pared: la campaña se mide en segundos de reloj. Control y meseta a la misma fase | El corpus de campañas pierde el ritmo diario | **Desajuste entrenamiento/prueba.** El detector entrenado con ciclo ve datos sin ciclo; su tasa de falsos positivos no es interpretable |
| F2 | **Dejar el reloj y usar la fase como covariable** | No toca nada | Con **una** repetición por campaña el efecto de la fase no es separable del del fallo | Una covariable **no es estimable sin repetición**. La opción no resuelve nada con el diseño actual: es declarar el problema, no tratarlo |
| F3 ❌ | **Congelar** el reloj en la hora del pico | Elimina el confusor por completo | Corpus de campañas sin ciclo alguno | El de F1, agravado: ni siquiera hay variación de fase |
| F4 | **Intercalar** control y fallo en bloques cortos | Ambos muestrean el mismo rango de fase | El intercalado introduce una periodicidad propia | Los detectores pueden aprender **la periodicidad del intercalado** y confundirla con la firma del fallo |
| F5 | **Control por fase homóloga**: suprimir el control interno y comparar la ventana de fallo contra **las mismas horas simuladas de otros días** del corpus de normalidad | Control a fase idéntica **por construcción**; muchas muestras de control en vez de una; **no hay que tocar el reloj**, así que el corpus de campañas conserva su ritmo y no hay desajuste | El corpus de normalidad tiene que cubrir esas horas y estar libre de inyecciones. Comparación entre días distintos | La deriva lenta entre días contamina el control — y **`configuration drift` es uno de los fallos que inyectamos**, así que el supuesto «los otros días son normales» es exactamente el que una de las campañas viola |
| F6 | **Control simétrico**: control antes **y** después del fallo | Barato; acota la deriva de fase y permite restarla | Supone que la deriva es lineal en 34 min | Cerca del pico el supuesto es razonable; en la rampa no. Vacío acotado y verificable |
| F7 ❌ | **Aplanar λ** durante las campañas (reloj corriendo, multiplicador fijo) | Elimina el confusor sin tocar el reloj, así que `fase_ciclo` sigue registrándose | Corpus sin ciclo | El de F1 |
| F8 | **Aleatorizar la hora de arranque** de las 68 campañas y tratar la fase como bloque aleatorio | La respuesta clásica del diseño experimental: sin confusión *en promedio* sobre el lote | Necesita repeticiones por campaña | Con una corrida por campaña, el bloque aleatorio no se puede estimar. Mismo vacío que F2 |
| F9 | **Acortar la campaña** para que barra menos ciclo | Directo | Menos ventanas para Fase 5 | Con pocas ventanas por tratamiento, las métricas por ventana pierden potencia |

**Propuesta: F5 como control principal + F6 como seguro, con el reloj sin tocar.** Es la única
combinación que da un control válido **sin** aplanar el ciclo, y por tanto la única que no crea el
desajuste entrenamiento/prueba. Esto **revierte** la propuesta de F1 del 2026-10-25, cuyo vacío no
estaba identificado. El vacío de F5 —que los días de control tienen que ser normales— se cierra
excluyendo del control las horas en que corrió `c-114 configuration-drift`, que es una condición
verificable sobre `banco.campanas`, no un supuesto.
