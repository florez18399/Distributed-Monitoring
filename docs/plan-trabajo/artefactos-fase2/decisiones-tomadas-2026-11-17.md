# Las tres decisiones, resueltas

**Versión del plan:** 0.44.0 · **Fecha:** 2026-11-17 · **Resuelve:**
`artefactos-fase2/decisiones-pendientes-2026-11-14.md`

> Las tres preguntas que quedaban abiertas al cerrar **E-52** tienen respuesta del usuario. Esto
> recoge qué se eligió, qué cambia, qué trabajo nuevo aparece y qué ya está hecho.

| decisión | elegido | estado |
|---|---|---|
| **T-223** — el ahogo de cuota en el corpus | **A + C** (diagnóstico + metadato), **no B** | abre **T-232** y **T-233** |
| **D-2.12** — reloj y ventana | **reloj como está** (aceleración 150); la **ventana se barre** con varios valores | **cerrada**, abre **T-234** |
| **E-62** — el checkpoint indecidible de T-228 | **salida (b): A/B de un solo nodo** | **corrido y revertido** (02:19:42 → 03:43:06 UTC). **Veredicto: la unidad NO es neutra.** Cierra E-62 y T-228 |

---

## T-223 — A + C: el ahogo se audita y se etiqueta, pero no se le da al modelo

Queda como estaba razonado: el ahogo de cuota es **parte del instrumento**, no parte del fenómeno.
Se mide y se registra para quien audita y para etiquetar las campañas; **no entra como canal en
`banco.series`**, así que el grafo de GDN y la dimensión de entrada de Fase 7 no se tocan y la
comparación entre arquitecturas sigue siendo la misma comparación. La opción **B** queda anotada como
**ablación posterior** —«¿mejoran los cuatro detectores si se les da el canal de ahogo?»—, que es un
resultado en sí mismo en vez de un cambio de esquema a mitad de camino.

### La indicación sobre Prometheus cambia cómo se implementa A — y la abarata

El usuario pidió anotar «la posibilidad de agregar Prometheus o herramientas parecidas para
enriquecer las trazas con información de cpu, memoria y demás». **Eso no es una idea nueva: es
`D-F`**, que ya está decidida —la RTA del usuario fue «Lo debemos agregar. Arreglar la parte del
join. Esto nos ayudaria a determinar los fallos en cascada»— y que nunca se desplegó.

**Comprobado hoy contra el clúster:** el kubelet de k3s ya expone cAdvisor, y ahí están las dos
magnitudes exactas que T-223 pedía, por contenedor y sin escribir ningún recolector:

```
kubectl get --raw /api/v1/nodes/<nodo>/proxy/metrics/cadvisor | grep throttled
container_cpu_cfs_throttled_periods_total{container="core",namespace="arq-a",pod="payments-api-…"} 128
container_cpu_cfs_periods_total{…}
```

Es decir: `nr_throttled` y los periodos totales —de donde sale el porcentaje de ahogo— **ya se están
publicando**, junto con CPU y memoria por contenedor. Lo que falta no es la sonda, es **recogerlas y
poder cruzarlas con las trazas**. Dos consecuencias:

1. **T-232 deja de ser «escribir un recolector de `cpu.stat`» y pasa a ser «desplegar D-F».** Más
   barato y, sobre todo, estándar: lo que el banco exporte será lo mismo que exporta cualquier
   clúster real, que es un argumento de validez externa, no solo de comodidad.
2. **El trabajo de verdad es el *join*, que es R-3 y sigue sin resolver.** La traza dice
   `id_recurso = payments-api-1` y la métrica dice `pod = payments-api-5cb676f569-8swkx`,
   `container = core`. Si no se reconcilian, el cruce **falla en silencio** — que es la peor forma de
   fallar y la razón por la que R-3 está escrita. Con los nombres de hoy la regla es mecánica
   (`pod` hasta el penúltimo guion + `-1` = `id_recurso`), pero tiene que estar **escrita y
   comprobada con una aserción**, no supuesta.

### Trabajo que abre

- **T-232 · Desplegar Prometheus y cerrar el cruce con las trazas (= D-F + T-223 A).** Prometheus con
  `kubernetes_sd_configs`, cAdvisor y `kube-state-metrics`; la vista de ahogo, CPU y memoria por nodo
  del banco; el panel 6.1 que lleva desde agosto esperando esta fuente; y la **aserción del *join***
  entre `pod`/`container` e `id_recurso`. **No entra en `banco.series`.**
- **T-233 · Ahogo como metadato de verdad-terreno por segmento de campaña.** Igual que ya se hace con
  `fase_ciclo`/`fase_ciclo_fin`: al abrir y al cerrar cada segmento se anota el porcentaje de
  periodos ahogados del objetivo, de modo que al evaluar se pueda **excluir** o **estratificar** por
  él. Sin esto, una ventana ahogada y un fallo de latencia inyectado son indistinguibles, que es la
  misma clase de error que T-205.

---

## D-2.12 — el reloj se queda; la ventana pasa a ser un eje que se barre

**Cerrada.** La aceleración sigue en **150** (un día simulado = 1 h de reloj; una semana = 7 h) por el
motivo que la propia decisión deshacía: **las campañas no se aceleran** —una de 1 800 s dura 1 800 s
con cualquier reloj, y las 68 seguirán costando 10,3 h—, así que acelerar solo servía para capturar
ciclos antes, y eso no compensa regenerar los 68 descriptores ni empeorar el confusor de fase de
D-2.9 justo antes de calibrar. El caudal (**T-224**, λ ×2,5) **no se toca todavía**, por la misma
razón de orden: mueve el punto de operación que T-225 va a calibrar.

El ancho de ventana, en cambio, deja de ser un número fijo y pasa a ser un **eje experimental con
varios valores**. Pero no es libre, y eso hubo que medirlo: está en
**`artefactos-fase5/suelo-de-ventana-2026-11-17.md`** (**E-64**). En corto:

- **Hay un suelo de muestreo.** T-038 pide `p05 ≥ 20` filas por ventana, **condicionado a la fase
  del ciclo** —así quedó declarado el 2026-09-15, porque el valle falla por diseño y aplanarlo le
  quitaría al experimento su parte más informativa—. Medido así, el mínimo es **150 s** por servicio
  y **600 s** por arista o por endpoint nominal: **los 300 s que ya se usaban quedan confirmados**
  para la granularidad A, con `p05` de 101 a 518.
- **Hay un techo de ciclo.** Promediar es filtrar: una ventana de 600 s se come el **2 %** de la
  amplitud del día, una de 900 s el **3 %**, una de 1 800 s el **15 %** y una de 3 600 s —un día
  simulado entero— se lo come **todo**.
- **Y hay un aviso de método que vale más que las dos cifras.** Medí primero el suelo **sin**
  condicionar a la fase, y salían 900 y 1 800 s: la ventana del plan quedaba fuera de criterio y la
  conclusión era alarmante. Era falsa. El número salía, la tabla se veía bien, y lo que estaba mal
  era qué población se había medido.
- **La resolución de la serie la da el salto, no el ancho.** Esto corrige algo que yo mismo había
  escrito mal el 2026-11-14: el criterio de «24 puntos por periodo» va sobre `--stride`, no sobre
  `--ventana`. Con salto de **150 s** (una hora simulada exacta) salen 24 puntos por día simulado con
  cualquiera de los anchos.

### Trabajo que abre

- **T-234 · Barrer el eje de ventana con los tres peldaños medidos:** **150 / 300 / 600 s, salto
  150 s**, donde **600 s es el único ancho que sirve para las tres granularidades a la vez**. Va
  **después** de T-226, porque antes no hay línea base calibrada que ventanear.

### Lo que el barrido deja en manos de T-205

**T-205 lleva instrumentada desde el 2026-10-05 y sin aplicar**, y este barrido le da las dos reglas
concretas que le faltaban:

1. **La ventana del valle no se tira, se marca.** El criterio se cumple en la fase activa; de noche
   no, y eso es deliberado. Pero el ventaneo no se detiene de noche: esas ventanas van a existir en
   el dataset con cuatro filas detrás de cada estadístico. Legítimas, pero no comparables.
2. **La etiqueta de una ventana que cruza el borde de un segmento no puede ser binaria sin declarar
   un umbral.** Una campaña tiene control de 600 s y meseta de 900 s: con ventanas de 300 s caben 2
   enteras en el control y 3 en la meseta, y el resto son mitad normales y mitad anómalas. Hay que
   decir **qué fracción de solape** la convierte en «anómala». Es trabajo de T-205 y de
   `evaluar-alineacion.py`.

La holgura de todo esto se compra con **caudal**: con λ ×2,5 (**T-224**) los suelos bajan por 2,5 y
la meseta pasa a contener varias ventanas enteras incluso a 600 s. **No ahora**, por la razón de
orden de siempre.

---

## E-62 — se dirime, y ya está corriendo

Elegida la **salida (b)**: mover la unidad **sola**, en **un solo nodo**, sin tocar su reserva.

**Aplicado el 2026-11-17 a las 02:19:42 UTC** sobre `arq-a` / `payments-api` —el peor desvío del
checkpoint, −13,7 %— con `tools/fase2/ab-unidad.py`:

| | antes | después |
|---|--:|--:|
| `UNIDAD_TRABAJO_MS` | 10 ms | **15 ms** |
| `carga.media` | 7,5 | **5,0** |
| `carga.sigma` | 1,875 | **1,25** |
| **trabajo absoluto `W`** | 75 ms | **75 ms** (idéntico, comprobado en decimal exacto) |
| reserva, límite, plazo, `en_vuelo`, memoria | — | **sin tocar** |

Los otros tres nodos de `arq-a` —`catalog-api`, `orders-api`, `auth-api`— **no se han tocado y son el
control**: llevan 6 d 23 h en pie y su desvío en la misma ventana es la deriva del banco. El veredicto
es la **diferencia** entre el nodo tratado y los controles, no el desvío a secas.

Comprobado antes de aplicar, y es lo que hace que esto sea un A/B y no otro redespliegue entrelazado:
el chart renderizado con la línea base es **idéntico byte a byte** al que ya corría, y el del A/B
difiere en **cuatro líneas, todas del mismo nodo**. Un cambio por redespliegue, que es la regla que
E-62 dejó escrita.

**VEREDICTO (03:37 UTC): la unidad no es neutra.** El tratado pasa de **128,60 a 148,06 ms** —**+15,1 %**
con ruido de ±3,3 %— y **el escalón no decae**: normalizado por fase va de +14,3 % en el minuto 0 a
+20,8 % en el minuto 70, mientras `auth-api` —el control de al lado— se queda en **cero** los 80
minutos. Eso descarta a la vez el calentamiento del JIT y la deriva del host, que eran las dos
hipótesis que E-52 había dejado escritas. **Los otros dos nodos que salieron «fuera de banda» son el
mismo efecto contado otra vez** (`arq-a` es una cadena y la latencia propaga hacia los llamadores), y
**el mecanismo no es «más ahogo» sino «peor sitio de corte»**: a 15 ms el nodo se ahoga **menos**
(20,9 % de periodos frente al 25,9 % de E-45) y cada ahogo cuesta **más** (50,7 ms frente a 38,0),
porque su cuota de 40 ms es múltiplo exacto de 10 y no de 15.

**Consecuencia:** el checkpoint de ±5 % de T-228 **no está sin cumplir, es inválido** —pide
invariancia a un cambio que demostrablemente no la tiene— y se sustituye por «unidad **uniforme** en
los 25 nodos y `E[S]` **medido**». Nada de la calibración se cae. Todo el detalle, con las tablas y
la hipótesis falsable que hereda T-232, está en
**`artefactos-fase2/veredicto-ab-unidad-2026-11-17.md`**.

**Revertido** el 2026-11-17 a las **03:43:00–03:43:06 UTC** con
`ab-unidad.py --zona a --revertir --aplicar`: `unidadMs` 10, `carga.media` 7,5 y **cero anotaciones
`banco/unidad-override`** en el clúster. El redespliegue dejó **3 `503` en `orders-api`** en esos 3 s
— la ráfaga de `maxSurge: 0` que **E-60** ya tiene escrita.
