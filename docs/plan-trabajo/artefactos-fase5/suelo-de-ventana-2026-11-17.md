# Cuánto puede durar una ventana: el rango medido, y el error que casi me como

**Versión del plan:** 0.44.0 · **Fecha:** 2026-11-17 · **Medido contra:** el banco en ejecución
(corpus de 52,99 M filas; las últimas 24 h de reloj = 24 días simulados, sin campañas ni
redespliegues en ese tramo) · **Herramienta:** `tools/ventaneo/barrido-ventanas.py`

> **Por qué este documento.** Al cerrar **D-2.12** el 2026-11-17 se decidió dejar el reloj como está
> y **probar varios anchos de ventana** en vez de fijar uno. Antes de gastar una pasada de
> `ventanear.py` por cada ancho hacía falta saber cuáles son posibles. Esto es **E-64**.

---

## La idea en una frase

Una ventana es una **fotografía con el obturador abierto**. Si se abre poco, la foto sale oscura:
hay tan pocas peticiones dentro que el percentil 95 o la curtosis se calculan sobre cuatro números y
no significan nada. Si se abre mucho, sale movida: la ventana promedia media jornada simulada y la
forma del día —que es justo lo que los detectores tienen que aprender— se aplana.

**Hay un suelo y un techo. Medidos, el rango es cómodo** — pero solo si el suelo se mide como el plan
dice que hay que medirlo, y ahí es donde casi me equivoco.

---

## El error, primero, porque es el resultado más útil

Medí el suelo aplicando T-038 **sobre el día simulado entero**, valle incluido. Con esa lectura el
ancho mínimo salía de **900 s por servicio** y **1 800 s por arista**, la ventana de 300 s que el
plan usa de ejemplo **no pasaba en tres de las cuatro arquitecturas**, y la conclusión era alarmante:
no cabría ni una ventana entera en el control de una campaña.

**Era una lectura equivocada, y el plan ya lo decía.** T-038 quedó declarado el 2026-09-15 como
**criterio condicionado a la fase del ciclo**, no global, y por una razón que sigue siendo buena: el
valle falla **por diseño**, y aplanarlo le quitaría al experimento su parte más informativa, porque
el valle es donde los detectores producen falsos positivos. Medido como el criterio manda —solo
ventanas **enteras** dentro de la fase activa, horas simuladas [7, 18)— el panorama cambia por
completo.

Lo dejo escrito porque es la clase de error que no avisa: **el número sale, la tabla se ve bien, y lo
que está mal es qué población se midió.**

Hubo un segundo tropiezo de la misma familia, y también vale la pena: al filtrar por fase estaba
filtrando **filas**, no ventanas, así que los cubos de los bordes de la fase activa quedaban a medias
y el `p05` acababa midiendo **el borde** en vez del valle. Se notaba porque el resultado no era
monótono —ventanas más anchas daban `p05` más bajo, que es imposible—. La solución es la que
`ventanear.py` ya aplica en su `HAVING`: **una ventana truncada no es un dato malo, es que no es una
ventana**, y se descarta.

---

## El suelo: T-038, medido como está declarado

Ancho mínimo en el que **todas** las entidades llegan a `p05 ≥ 20` filas por ventana, sobre la fase
activa y con ventanas enteras:

| granularidad | arq-a | arq-b | arq-c | arq-d | **suelo común** | lo que lo fija |
|---|--:|--:|--:|--:|--:|---|
| **A** — por servicio | **150 s** | 60 s | 60 s | 60 s | **150 s** | `auth-api` de `arq-a` |
| **B** — por endpoint *(solo los nominales)* | 150 s | **600 s** | 600 s | 600 s | **600 s** | los `/validate` de `b`, `c`, `d` |
| **C** — por arista | **600 s** | 150 s | 150 s | 150 s | **600 s** | `externo → auth-api` de `arq-a` |

Con los **300 s** del ejemplo, la granularidad A pasa en las cuatro y con margen (`p05` de 101 a 518).

El cuello es casi siempre `arq-a`, que es la de menos caudal: **2,12 filas/s** frente a 7,6 en
`arq-d`. Y conviene recordar por qué eso no es un defecto: menos nodos y menos aristas es la
**variable independiente** de la tesis, no un descuido del banco.

### Las rutas malformadas no cuentan, y hay que decirlo

A granularidad B hay 24 entidades con `p05 = 1` que **nunca** van a pasar, a ningún ancho: son las
cuatro rutas malformadas de `traffic_generator.py:49` (`/no-existe`, `/v9/products`,
`/orders/9999999`, `/products/undefined`), que existen para que el 4xx sea observable y son **raras
por diseño** — de 8 a 256 filas en 24 h, frente a las 96 277 del endpoint nominal de `catalog-api`.
Aplicarles T-038 es un error de categoría: no son series mal muestreadas, son series de un fenómeno
poco frecuente. La tabla de arriba las excluye, y el ventaneo debería tratarlas como **recuento**, no
como forma.

---

## El techo: cuánto del día sobrevive a la ventana

Promediar es filtrar. Medido sobre el perfil horario real de `arq-d` —las 24 horas simuladas, con su
valle y su pico, de 0,12 a 2,40 veces la media— y aplicándole una media móvil del ancho de cada
ventana:

| ventana | abarca | amplitud del ciclo que sobrevive | pérdida |
|--:|--:|--:|--:|
| 150 s | 1 h simulada | 0,905 | 0 % |
| 300 s | 2 h | 0,898 | 1 % |
| **600 s** | **4 h** | **0,891** | **2 %** |
| 900 s | 6 h | 0,882 | 3 % |
| 1 800 s | 12 h | 0,770 | **15 %** |
| 3 600 s | 24 h | 0,000 | **100 %** |

*(amplitud cruda sin ventanear: 0,905)*

La pérdida es suave hasta las 6 h simuladas y se dispara después, porque el día del banco no es una
sinusoide: son unas horas de noche planas y una jornada ancha. A 3 600 s la ventana es exactamente un
día simulado y el ciclo **desaparece del todo** — la media móvil de un periodo completo es una
constante.

---

## Dónde queda el ancho, entonces

**Entre 150 s y 900 s hay sitio de sobra para las tres granularidades**, y el valor que el plan ya
usaba —300 s— está dentro. No hay crisis: hay un eje con rango.

| ancho | pasa T-038 en | pierde del ciclo | papel en el barrido |
|--:|---|--:|---|
| **150 s** | A | 0 % | el extremo fino: resolución máxima, solo sirve por servicio |
| **300 s** | A | 1 % | **el que ya se usaba**, y queda confirmado para la granularidad A |
| **600 s** | A, B, C | 2 % | **el único que sirve para las tres granularidades a la vez** |

Ese es el barrido de **T-234**: **150 / 300 / 600 s**, con **salto de 150 s** en los tres (una hora
simulada exacta, y `ventanear.py` exige que el ancho sea múltiplo del salto).

### Una corrección a lo que yo mismo propuse el 2026-11-14

En el artefacto de decisiones escribí un criterio de «**≥ 24 puntos por periodo**» y lo puse sobre el
**ancho** de la ventana. Está mal puesto: con ventanas solapadas, **la resolución de la serie la da el
salto (`--stride`), no el ancho**. Con salto de 150 s salen 24 puntos por día simulado con cualquiera
de los tres anchos. El ancho decide **cuánta muestra hay detrás de cada punto**; el salto decide
**cuántos puntos hay**. Son dos perillas distintas y las había juntado.

---

## Lo que esto sí deja abierto: el valle y las etiquetas

El criterio se cumple **en la fase activa**. En el valle no, y eso es deliberado desde el 2026-09-15.
Pero el ventaneo no se detiene de noche: esas ventanas **van a existir en el dataset**, con cuatro o
cinco filas detrás de cada estadístico. Que sean legítimas no las hace comparables, así que la regla
tiene que ser explícita y está a medio camino:

- **T-205 ya instrumenta el veredicto por ventana** (desde el 2026-10-05) y sigue **sin aplicarse**.
  Esto le da un criterio concreto que aplicar: una ventana del valle no se tira, se **marca**, y el
  que evalúe decide si estratifica por fase o excluye.
- **Y hay un segundo etiquetado que nadie ha dimensionado.** Una campaña tiene control de 600 s y
  meseta de 900 s. Con ventanas de 300 s caben 2 ventanas enteras en el control y 3 en la meseta; con
  600 s, una y una. O sea que **buena parte de las ventanas de una campaña cruzan el borde del
  segmento** y son mitad normales, mitad anómalas. La etiqueta por ventana **no puede ser binaria sin
  declarar un umbral**: hace falta decir qué fracción de solape convierte una ventana en «anómala».
  Es trabajo de T-205 y de `evaluar-alineacion.py`.

Y la holgura de todo esto se compra con **caudal**: con λ ×2,5 (**T-224**) los suelos bajan por un
factor 2,5 y la meseta de una campaña pasa a contener varias ventanas enteras incluso a 600 s. **No
se hace ahora**, por la razón de orden que D-2.12 fijó y que E-62 acaba de cobrar: mover el caudal
mueve el punto de operación que T-225 está a punto de calibrar.
