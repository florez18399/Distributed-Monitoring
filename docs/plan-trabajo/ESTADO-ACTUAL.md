# ESTADO ACTUAL — punto de ejecución del plan

**Actualizado:** 2026-12-01 · **Versión del plan:** 0.50.0

> Este documento se **reescribe**, no crece. Es el estado vigente y verificado, no la crónica.
> La crónica va al `CHANGELOG.md`. Lo que deja de describir el banco se archiva en `historico/`.
> Todo número de aquí se midió contra el banco vivo el **2026-11-14**, salvo donde dice otra fecha.
>
> **Comprobado de nuevo el 2026-11-30, 20:20 UTC — y el host se había reiniciado 20 minutos antes.**
> El banco corrió **13 días seguidos** sin que nadie lo tocara tras revertir el A/B de E-62 (≈ 1,7 M
> filas/día, sin huecos), hasta que el host se reinició de **19:57:37 a 20:00:10 UTC** y arrancó con
> **otro kernel** (`7.0.0-42` → `7.0.0-44`, **E-66**). Los 49 pods se reiniciaron a la vez; las
> *releases* siguen en las revisiones **25 / 12 / 6 / 8**, la reversión del A/B sobrevivió al reinicio
> (`payments-api` en `unidadMs` 10 y `carga.media` 7,5, 25/25 nodos a 10, cero anotaciones
> `banco/unidad-override`), y manifiestos y pods coinciden en reservas y cargas. **Ese reinicio es la
> sexta exclusión del corpus y una frontera de configuración** (§2, puntos 1 y 5). **Medido después
> (T-235):** el kernel no movió `E[S]` en conjunto; lo que se movió fue el nivel de nodos sueltos, y
> eso lo hace **cualquier** reinicio de pods (**E-68**).
---

## 1. Qué es el banco hoy

**Cuatro arquitecturas desplegadas y corriendo** sobre un k3s de un nodo (8 núcleos, 16,3 GiB),
parametrizadas desde `banco-v2/k8s/arquitecturas/arq-{a,b,c,d}.json` por un mismo chart de Helm.
49 pods del banco: 40 de arquitectura, 5 de base, 4 de Chaos Mesh.

| arq | servicios | aristas HTTP | profundidad | saltos esperados *(declarados)* | pods | reserva core | cuota usada |
|---|--:|--:|--:|--:|--:|--:|--:|
| a | 4 | 3 | 4 | 1,760 | 7 | 310m | 505m / 1200m |
| b | 4 | 4 | 3 | 4,000 | 8 | 310m | 515m / 1200m |
| c | 8 | 9 | 5 | 6,006 | 12 | 590m | 955m / 1200m |
| d | 9 | 10 | 6 | 7,077 | 13 | 660m | 1065m / 1200m |

El vector crece de forma monótona, que es la condición para tratar la complejidad como variable de
estudio. `b`, `c` y `d` añaden un nodo con estado compartido; `d` acopla por estado a tres servicios
que **nunca se llaman entre sí**.

> **Los «saltos esperados» tienen dos vectores y hay que decir cuál se usa.** Los de la tabla son los
> **declarados**, propagando las probabilidades de arista del manifiesto (N7); los que aparecen en la
> discusión de D-2.10 —**1,74 / 3,97 / 5,90 / 6,94**— son los **medidos** sobre `banco.trazas`. La
> dispersión de 3,99× que decidió el eje A sale de los medidos. Son dos magnitudes distintas con el
> mismo nombre: la tabla usa la declarada porque es la reproducible desde el manifiesto.

### Los cuatro papeles, y la holgura `k` de cada nodo

El **papel declarado** es lo que apuntan las campañas (R-5), nunca el nombre ni la posición. Desde
**T-222** el `cuello` se elige por **holgura mínima** `k = límite(u/periodo) ÷ función de servicio`,
no por demanda máxima: la demanda solo decide la saturación cuando hay cola, y medido no hay (E-57).

| arq | entrada | cuello *(k)* | intermedio | hoja |
|---|---|---|---|---|
| a | `catalog-api` | **`payments-api`** (0,53) | `orders-api` | `auth-api` |
| b | `edge-api` | **`pricing-api`** (0,93) | `inventory-api` | `ledger-api` |
| c | `front-c` | **`price-c`** (0,52) | `auth-c` | `audit-c` |
| d | `edge-d` | **`payment-d`** (0,53) | `audit-d` | `archive-d` |

Los cuatro cuellos quedan en `k` 0,52–0,93: **dispersión 1,8×**, frente a 3,2× con el criterio
anterior. Eso es lo que hace que «cuello» signifique lo mismo en las cuatro arquitecturas.

### La cadena

generador → `main-api-gateway` :81 → `api-gateway` :80 de la zona → `envoy` :8080 → `core`
(generic-app 2.2) :8081 → `fluent-bit` → `broker` Kafka :29092 → ClickHouse (`kafka_z` + `mv_z` por
zona) → `banco.trazas` → Grafana y `ventanear.py`. **Envoy escribe la traza, no la aplicación.** El
actuador de campañas entra por el puerto 8082 del `core` saltándose Envoy, para que una orden de
inyección no escriba su propia fila.

Diagramas: <https://claude.ai/artifact/GstnZUUXkW2hrYpyZxkxQK>

## 2. Verificado el 2026-11-14, revisado el 2026-11-30

| | |
|---|---|
| Pods | 49/49 del banco en marcha · 0 no listos · **reiniciados todos a las 20:00 del 2026-11-30** con el host (E-66) |
| Releases de Helm | las cuatro `deployed` · revisiones **25 / 12 / 6 / 8** (las dos de `arq-a` son el A/B y su reversión) |
| Corpus | **76 413 230 filas**, **4,42 GiB** en disco, del 2026-09-26 al 2026-11-30 (`banco.reloj` otras 3 478 680 filas / 85,0 MiB) |
| Perillas | 25/25 en su valor inicial · unidad **10 ms** en los 25 · reservas **310 / 310 / 590 / 660m**, iguales en manifiesto y pod |
| Reloj simulado | corriendo y continuo tras el reinicio · semana 283, día 1, hora 6,7, curva **`laboral`** (`m` = 0,81) |
| **Error de línea base** | **≈ 0, no 0** · 14 filas 5xx en 23,3 M (13,7 días), que son **8 eventos** de conexión cortada en Envoy (`flags_envoy = UC`), propagados a veces como `dependencia` — **E-67**, un mecanismo que N1–N12 no contiene. El cero del **motor** sí está aislado y modelado: Fase 2 §2.5 y `16-manual-de-formulas.md` |
| Campañas ejecutadas | **1 de 68** (piloto `c-100-a-saturacion`, 2026-10-11) |
| Experimentos de caos | **0 de 9** — 23 CRDs instalados desde el 2026-08-31 |
| PSI del host | `full` = 0 en CPU, memoria y E/S · carga 1,79 de 8 · 9,4 GiB disponibles (2026-11-30, recién reiniciado) |
| **GPU** | **no está en la VM — el host es una máquina virtual KVM/QEMU; ver el aviso de abajo** |

### Tres condiciones que invalidan datos si se ignoran

**(1) El corpus tiene SEIS huecos de ingesta, no uno.** El plan solo declaraba el mayor. Medidos
sobre `banco.trazas` con cubos de 10 min:

| desde | hasta | duración |
|---|---|--:|
| 2026-09-28 23:20 | 2026-10-01 19:50 | **68,5 h** |
| 2026-10-15 11:00 | 2026-10-15 19:50 | 8,8 h |
| 2026-10-16 08:30 | 2026-10-24 03:10 | **186,7 h** |
| 2026-10-28 22:30 | 2026-10-30 03:20 | **28,8 h** |
| 2026-11-07 20:30 | 2026-11-07 21:10 | 0,7 h |
| 2026-11-30 19:57:37 | 2026-11-30 20:00:56 | 0,06 h — reinicio del host, **E-66** |

Son ≈ 293 h fuera de las ≈ 1 577 h de calendario que abarca hoy el corpus. **Los seis** deben declararse
ventanas excluidas antes de generar cualquier dataset (regla T-205, aún sin aplicar en
`ventanear.py`). Declarar solo el de 186,7 h deja tres huecos grandes dentro de los datos. Al sexto
hay que sumarle el **calentamiento** posterior: **30 min**, medido en T-235. **Regla general
(decisión del usuario, 2026-11-30): todo reinicio fortuito sale del corpus desde la caída hasta 30
min después de volver, y no alimenta ningún modelo.**

**(2) Toda ventana de redespliegue sale del corpus (E-60).** La última: **T-214a, 2026-12-01 02:23:01–02:25:53**, más su calentamiento hasta 02:55:53
(`artefactos-fase2/t214a-registro.json`). **Y la anotación en Grafana ya no es fiable:** la API
rechaza `admin:admin` y `ejecutar-campana.py` no mira la respuesta (**E-70**). Un redespliegue inyecta una ráfaga de
error de `dependencia` —medido: **4,27 % en `arq-c` y 2,21 % en `arq-d`** durante el rollout del
2026-11-10, **0 % antes y después**—, y esas dos tasas caen *dentro* de la banda 0,5–2 % que busca
D-2.3. Un lector descuidado las tomaría por la línea base.

**(3) La ventana del A/B de E-62 es una inhomogeneidad declarada de `arq-a`.** Entre las
**2026-11-17 02:19:42 y 03:43:06 UTC** (1 h 23 min ≈ 1,4 días simulados) `payments-api` corrió con
`unidadMs` **15** mientras los otros 24 nodos del banco seguían a **10**. No es un hueco ni una
ráfaga: es un tramo con **otra configuración**, y además con la latencia de sus dos llamadores
desplazada por propagación (+8,9 ms en `orders-api`, +4,2 ms en `catalog-api`). **Ese tramo sale del
corpus para cualquier dataset de `arq-a`**, igual que los huecos y los rollouts. Lo bueno es que está
fechado al segundo y registrado en `artefactos-fase2/ab-e62-registro.json` — que es exactamente para
lo que se escribió ese registro, y lo contrario de la inhomogeneidad silenciosa de **E-17**.

**(4) Coinquilinos del host.** El host no está saturado hoy, pero no está aislado (ver la tabla de
aislamiento). Ya hubo una calibración que midió al inquilino y no al banco: **E-36**. Y desde el
2026-11-30 se sabe que el «host» es **una máquina virtual** (D-K): los coinquilinos que más pueden
pesar viven en el **anfitrión**, donde `banco-metrics` no ve. El único rastro desde dentro es el
*steal* de CPU de `/proc/stat` (≈ 0,04 % ese día).

**(5) El corpus cruza una frontera de kernel (E-66).** Antes de las 19:57:37 del 2026-11-30 el banco
corrió con `7.0.0-42`; después, con `7.0.0-44`. E-62 mostró que `E[S]` depende de **dónde corta la
cuota CFS**, que es cosa del planificador del kernel. **Medido (T-235):** en conjunto, no se nota
(+0,38 %, z +0,21); nodo a nodo, el reinicio sorteó niveles nuevos, como hace **cualquier** reinicio
(**E-68**). La regla queda, ahora por las dos razones: ningún ciclo de medición de Fase 2 (T-214b/c) y
ninguna ventana de dataset cruza un reinicio; el kernel entra en las constantes de entorno (T-227).

> ### ⚠️ Aviso nuevo (2026-11-14): la GPU no está disponible
>
> `nvidia-smi` falla con «couldn't communicate with the NVIDIA driver», los módulos están compilados
> pero **sin cargar**, y `lspci` **no muestra ningún dispositivo NVIDIA** en el bus: solo una VGA
> genérica. El plan afirmaba —y **D-K** daba por resuelto el 2026-10-04— que la RTX 3060 de 12 GiB
> estaba conectada y libre. Hoy no lo está.
>
> **Qué bloquea:** la Fase 7 entrena cuatro detectores profundos (USAD, OmniAnomaly, GDN, TranAD).
> Sin GPU el entrenamiento no es imposible, pero cambia el presupuesto de tiempo del capítulo
> experimental y, con él, la variable «volumen de datos de entrenamiento» del OE7. **D-K queda reabierta.**
>
> **Respondido el 2026-11-30: el banco corre en una máquina virtual.** `systemd-detect-virt` → `kvm`,
> DMI → `QEMU`, y la «VGA genérica» es `1234:1111`, la tarjeta **emulada** de QEMU. Tras el reinicio
> con kernel nuevo sigue sin haber NVIDIA en el bus. La GPU puede existir en el anfitrión, pero **no
> se le pasa a la VM**. La decisión queda en dos opciones: **pasar la GPU a la VM** (*passthrough*
> PCI) o **entrenar la Fase 7 fuera de la VM**.

### Aislamiento — medido, no supuesto

| dimensión | ¿aislada? | mecanismo |
|---|---|---|
| CPU hasta `requests` | **sí** | reserva del planificador; 1 870m declarados por los 25 nodos de servicio |
| CPU por encima | **no** | `limits.cpu` sobrecomprometidos respecto a los 8 núcleos |
| Memoria | **sí** | límite por pod, OOM kill |
| Red | **sí** | 4 `NetworkPolicy` por zona |
| Disco — espacio | **sí** | `ephemeral-storage` declarado |
| **Disco — E/S** | **no** | `io.max` vacío en todos los cgroups |
| Host — coinquilinos | **no** | sin aislar |

Sobre 138 h de trazas (medido 2026-10-24), la correlación parcial entre la latencia de una zona y la
carga de las otras va de −0,03 a −0,24: **signo equivocado para ser contención** y tres de cuatro no
significativas al controlar la curva diurna. No hay evidencia de contaminación cruzada **a baja
ocupación**, lo que no prueba nada sobre el régimen de saturación que crean las campañas.

**La asimetría de reservas está cerrada (T-227, E-44).** Los 25 nodos declaran `cpu_requests` por
**papel**: entrada 80m · intermedio 70m · hoja 50m · pesado (techo > 200m) 110m. No se copiaron los
valores de `a`/`b` a `c`/`d` porque **el presupuesto de reserva es de la arquitectura, no del nodo**
(`ResourceQuota presupuesto-arquitectura`: `requests.cpu` 1200m): una arquitectura de 9 nodos no
puede dar a cada uno lo que una de 4. La comparabilidad que el banco sostiene es la del **papel
dentro del presupuesto** (E-58).

### El régimen de la cuota, replicado sobre 3 d 21 h

T-229 fijó el régimen con sondas de 180 s. Ahora los 25 pods tienen **la misma edad**, así que los
contadores acumulados de `cpu.stat` sí son comparables entre sí, y dan la misma ley:

- **Spearman entre la holgura `k` y el % de periodos ahogados: −0,954** (n = 25), contra −0,952 de la
  medición por deltas. Replicación independiente, y sobre casi cuatro días: **no es un transitorio**.
- **El codo sigue en `k ≈ 1`:** los **9** nodos con `k ≤ 1,11` se ahogan **≥ 8 %** —los nueve—, y
  10 de los 11 con `k > 1,5` se quedan **≤ 3 %**.
- Extremos: `payment-d` 31 % (`k` 0,53) y `price-c` 28 % (`k` 0,52); `archive-d`, `audit-c`, `auth-c`,
  `audit-d` al 0 % (`k` ≥ 2,67).
- **Y el error sigue en 0 con todo ese ahogo**, que es el contenido de **E-53**: lo que falta para que
  el error aparezca es **plazo**, no ocupación.

## 3. Estado por fase

Cifras de `contar-avance.py`, derivadas de los *checklists*.

| fase | tema | avance |
|---|---|--:|
| 1 | Comprensión del banco v1 | 100 % |
| 2 | Comportamientos dinámicos | **57 %** |
| 3 | Arquitecturas declarativas | 68 % |
| **4** | **Taxonomía de fallos** | **22 %** |
| 5 | Series temporales | 54 % |
| 6 | Tableros | 80 % |
| 7 | Metodología experimental | 0 % |
| 8 | Interfaz de control | 0 % |

**La Fase 4 manda sobre todo lo demás.** La Fase 7 no puede empezar sin corpus etiquetado, y la
Fase 5 tiene una tarea —validar el dataset contra una campaña conocida— que depende de lo mismo.

## 4. Siguiente trabajo, en orden

> **Sin decisiones pendientes.** D-2.10 eje B = S1 por cuantil (RTA del usuario, 2026-12-01), y el
> resto de E-69 —tres nodos protegidos por N10— **aceptado** el mismo día. **T-214a hecha.**

1. **T-225 → T-214a ✅ → T-214c → T-214b/d → T-226 — el camino crítico, en serie.** Es
   **prerrequisito** de las 67 campañas restantes.

   **En vivo desde 2026-12-01 02:25:53 UTC: los plazos S1.** El plazo de cada nodo es el **cuantil
   (1 − p) de su tiempo medido en el pico**, la misma `p` en sus nodos, `p` por arquitectura (A1:
   2,20 / 0,40 / 0,46 / 0,37 %), N10 como piso, *timeout* = plazo del hijo + 10 ms. Carga, cuota,
   `en_vuelo` y reservas **sin tocar**: el diff del chart renderizado fue solo `DEADLINE_MS` y los
   `timeout_ms`. Revisiones 26/13/7/9; `/perillas` de los 25 nodos igual al manifiesto. La predicción
   (repitiendo transacciones reales): e2e al pico 1,22–1,27 %, error de origen en los cuatro papeles,
   pasada 1 con una sola `p` 0,31 / 1,60 / 1,38 / 1,72 %. Antes y después de cada valor, y las
   ventanas, en `artefactos-fase2/t214a-registro.json`.

   **Siguiente: T-214c, desde 02:55:53.** Cinco días simulados como mínimo sin reinicios dentro;
   `modelo-servicio.py --plazos --desde '2026-12-01 02:55:53'` sobre datos que ya tienen los plazos
   nuevos, y la e2e **medida** contra la predicha. Tres cosas a vigilar: las hojas de 10–18 ms (el
   salto de Envoy), la e2e de un día sigue a su tráfico (0,6–2,4 % fuera de muestra), y el reinicio
   de T-214a sorteó niveles nuevos (E-68). Después T-214b (un ciclo completo), **T-226**, T-204 y T-212.

   *(De E-69 queda como lección: B17 al pie de la letra no alcanzaba la banda, N3–N5 no ven la cola,
   N12 está superada con el reloj actual.)*

2. **T-232 y T-233 — lo que abrió T-223 al decidirse en A + C.**
   - **T-232 · desplegar Prometheus y cerrar el cruce con las trazas.** Es **D-F** y la opción A de
     T-223 a la vez. Y resulta más barato de lo estimado: comprobado el 2026-11-17, el kubelet de k3s
     **ya publica** `container_cpu_cfs_throttled_periods_total` y `container_cpu_cfs_periods_total`
     por contenedor, con CPU y memoria al lado. El trabajo real es el ***join***, que es **R-3**: la
     traza dice `payments-api-1` y la métrica dice `pod=payments-api-5cb676f569-8swkx`. Va con una
     **aserción que falle si no empareja**, no con un `LEFT JOIN` que devuelva nulos en silencio.
   - **T-233 · el ahogo como metadato de verdad-terreno** por segmento de campaña en
     `banco.campanas`, igual que `fase_ciclo`. Permite excluir o estratificar al evaluar.

3. **T-235 hecha (paso 0): el kernel nuevo no movió `E[S]` en conjunto, pero los reinicios sí sortean
   nodos, y eso rebaja E-62.** `verificar-unidad.py` mide ya el **tiempo propio** —sin los hijos— y
   cuenta **un día simulado completo como una observación** (`--dias 48`): el modo por filas, puesto a
   prueba con un **control negativo** —una frontera falsa sin cambio—, daba «sesgo sistemático»
   (*p* < 0,0001) donde no había nada (**E-65**, segundo defecto). Con la prueba buena: el día posterior
   al reinicio se desplaza **+0,38 %** en conjunto (z +0,21), un día corriente. Nodo a nodo, 8 nodos
   salen de lo normal, pero el reinicio del 11-09 **con el mismo kernel** saca 4 con las mismas
   magnitudes (±10–18 %): **cada reinicio sortea el nivel de `E[S]` de cada nodo** (**E-68**).
   - **E-62 baja de probado a probable.** El A/B cambió la unidad **y reinició** `payments-api`. A su
     favor: sus dos reinicios sin cambio lo movieron +4,5 % y −0,4 %, contra el +16,9 % del A/B. Lo
     decide un ABAB con reinicios placebo, **no autorizado**. T-228 no se reabre.
   - **Para el camino crítico:** T-225 recalibra con datos **posteriores a 2026-11-30 20:30:56**; T-214c
     pasa a ser imprescindible (T-214a redespliega y sortea otra vez); y nada se redespliega entre
     T-214c y las campañas sin volver a medir. Artefacto: `artefactos-fase2/kernel-y-reinicios-2026-11-30.md`.
   - **Decisión del usuario (2026-11-30): el reinicio entra en el estudio.** El reinicio
     **planificado** pasa a ser una perilla de la metodología (**T-236**, después de T-226), con el
     ABAB de E-62 y la predicción de T-232 en el mismo montaje. El reinicio **fortuito** —host, OOM,
     desalojo— **no alimenta ningún modelo**: su hueco y sus 30 min de calentamiento salen del corpus.

4. **Segundo piloto, con un CRD de Chaos Mesh.** La rama `chaos-mesh` del ejecutor nunca se ha
   ejercitado. Recomendado `#12 fail-stop` (`PodChaos`), cuya firma —hueco de filas— es la más
   inequívoca. El primer piloto atrapó tres defectos; esa rama merece el mismo trato.

5. **T-205 en `ventanear.py`**, con los **seis** huecos de §2, la ventana del A/B de E-62 y la frontera
   de kernel de E-66, sin lo cual entran en los datasets.
   Detrás van T-211 (último resto de `scenario`) y la mitad de sellado de **T-227**, que espera a que
   exista un primer dataset: `banco.datasets` tiene 0 filas.

6. **T-234 — barrer el eje de ventana, después de T-226.** El rango está medido (**E-64**,
   `artefactos-fase5/suelo-de-ventana-2026-11-17.md`): suelo de T-038 —**condicionado a la fase del
   ciclo**, como quedó declarado el 2026-09-15— en **150 s** por servicio y **600 s** por arista o
   endpoint nominal; techo de ciclo en 900 s. **Los 300 s que ya se usaban quedan confirmados** para
   la granularidad A. El barrido es **150 / 300 / 600 s con salto 150 s**, y **600 s es el único
   ancho que sirve para las tres granularidades a la vez**. Deja dos cosas en manos de **T-205**, que
   sigue instrumentada y sin aplicar: la ventana del **valle** se **marca**, no se tira; y hace falta
   declarar **qué fracción de solape** hace «anómala» a una ventana que cruza el borde de un segmento
   de campaña.

7. **Las 68 campañas** en cuatro carriles: 10,3 h de reloj. Regeneradas y validadas el 2026-11-10
   (T-222): 68/68 aplicables, 0 fallos de alineación, dispersión de intensidad ≤ 1,07×.

## 5. Entorno y operación

k3s v1.36.2+k3s1 · un nodo · ClickHouse 25.8 · Chaos Mesh 2.8.4 · Grafana con el plugin de
ClickHouse · imágenes fijadas, ninguna etiqueta flotante · `generic-app:2.2` en los 25 pods de
servicio · `mock-traffic-generator:2.2` (con el interruptor `CICLO_SEMANAL`).

```
banco-v2/k8s/scripts/desplegar.sh              # despliega las cuatro
banco-v2/k8s/scripts/verificar-e2e.sh          # invariantes de la cadena
banco-v2/tools/banco-metrics/banco_metrics.py salud
banco-v2/tools/fase2/verificar-unidad.py --cambio 2026-11-10T04:30 --atras 72 --min-n 500
banco-v2/tools/fase2/ab-unidad.py --zona a --nodo payments-api --unidad 15   # A/B de un nodo (E-62, ya usado y revertido)
banco-v2/tools/ventaneo/barrido-ventanas.py --horas 24                       # rango de ventana (E-64)
banco-v2/tools/fase2/sondeo-ahogo.py           # régimen de cuota por nodo
banco-v2/tools/fase2/constantes-entorno.py     # constantes del corpus, leídas del banco
banco-v2/tools/campanas/validar-campana.py --autotest
banco-v2/tools/campanas/evaluar-alineacion.py  # cobertura, roles e intensidades
banco-v2/tools/campanas/ejecutar-campana.py <campana.json> [--dry-run]
```

**Siempre `--dry-run` antes de ejecutar una campaña.** Fue lo que destapó el `NameError` que habría
abortado las 68 (E-37 y siguientes en `15-registro-abierto.md §2.1`).

---

## 6. Decisiones vigentes

| id | contenido |
|---|---|
| D-3.1 | Kubernetes (k3s) + Helm; arquitecturas declaradas en `banco-v2/k8s/arquitecturas/*.json` |
| T-CD5 | ClickHouse, elegido por medición; estadísticos **exactos**, nunca aproximados |
| D-2.3 | Motor de trabajo real; latencia y error son **consecuencia**, nunca parámetro. Línea base con error **no nulo** (banda 0,5–2 % en el pico) |
| D-2.7 | La cuota CFS es **la unidad del modelo**: `1 unidad = 10 ms de CPU en el periodo de 100 ms = 100 miliCPU`; `límite(u/periodo) = umbral.cpu ÷ 100`. Verificado en vivo: `cpu.max` de un nodo de 200m da `20000 100000` |
| D-2.10 | El reparto del error: **A1 · B17 · C5**. Tasa igualada **por transacción** con un escalar por arquitectura, regla relativa al **plazo propio** de cada nodo, y el error como consecuencia del encolamiento contra el plazo |
| D-2.11 | La periodicidad del tráfico es un **parámetro declarado del motor**, no un supuesto sobre los sistemas reales. El banco no afirma que los sistemas tengan jornada laboral: afirma que *esta* simulación declara *estos* ciclos (T-231) |
| D-4.1 | Fallos L1/L2 con Chaos Mesh, L3 en código propio (híbrido) |
| D-A | No se implementa el estado de salud `h_i(t)`: la cascada es real (mecanismo D) |
| D-B | Criterio de muestreo condicionado a la fase del ciclo. **Reencuadrada por D-2.11**: el cableado existe desde el 2026-09-15 (`perfil_temporal`, `traffic_generator.py:213-214`) y **ninguna arquitectura lo declara todavía** |
| D-C | `TIME_ACCELERATION = 150` (1 día simulado = 1 h de reloj). **Ciclo semanal eliminado** (D-2.9): `CICLO_SEMANAL=0`, y **comprobado en el corpus el 2026-11-14** —`curva = laboral` en los siete días simulados, volumen por día ±4,3 % sin valle en sábado ni domingo—. Reversible con el interruptor; riesgo anotado en Fase 2 §«Riesgos y bloqueos potenciales» |
| D-D | **4 arquitecturas** de complejidad distinta; `arq-b` no se retira. Se agregan **por rangos dentro de cada bloque**, nunca por puntaje absoluto entre arquitecturas |
| D-H | *fail-slow*: **los dos mecanismos**, como fallos distintos —contención externa (`StressChaos`) y trabajo propio creciente (rampa por actuador)—, y los dos en **todas** las arquitecturas |
| R-5 | Los mecanismos de Fase 2 y 4 se definen sobre el **papel declarado** del nodo, nunca sobre su nombre ni su posición, o dejan de ser comparables entre arquitecturas |
| D-F | Prometheus entra. **Con tarea desde el 2026-11-17: T-232**, que lo une a la opción A de T-223. La sonda ya existe —cAdvisor del kubelet publica el ahogo por contenedor—; lo que falta es el *join*, que es **R-3** |
| D-2.12 | **El reloj se queda en 150** (2026-11-17). Las campañas no se aceleran, así que lo único que acortaba era la captura de ciclos. El **caudal** (T-224) espera a después de T-226. El **ancho de ventana** pasa a ser un eje que se barre: **150/300/600 s** con salto 150 s (**T-234**), con los suelos medidos en **E-64** |
| T-223 | **El ahogo de cuota es parte del instrumento, no del fenómeno** (2026-11-17, opciones A + C): se audita (T-232) y se etiqueta (T-233), pero **no entra como canal en `banco.series`**, así que el grafo de GDN y la dimensión de entrada de Fase 7 no se tocan. B queda como **ablación posterior** |
| D-I | El aislamiento es **parcial por dimensión** (tabla de §2). Las cuatro arquitecturas comparten generador, reloj, `main-api-gateway` y `global-redis`, **y eso es deliberado**: compartir el proceso de llegadas es lo que las hace comparables entre bloques |
| D-J | Resultados de Fase 7 en `banco.resultados` (se crea con el primer resultado) |

**Decisiones abiertas:** queda **D-K reabierta** (la GPU no responde: hay que comprobar si el
*host* sigue siendo la misma máquina física), y en `15-registro-abierto.md §1` D-E (diferenciación
por endpoint) y D-G (horizontes). Las tres que estaban pendientes —T-223, D-2.12 y E-62— se
resolvieron el **2026-11-17**: `artefactos-fase2/decisiones-tomadas-2026-11-17.md`.

---

## 7. Lecciones que condicionan cualquier cambio

Aprendidas a costa de defectos reales (detalle en `15-registro-abierto.md §2`).

1. **Techo interno por debajo del cgroup.** Un `limits.memory` corto no da `OOMKilled`: da quema de
   CPU indistinguible de un fallo inyectado. `BITÁCORA §12.1`, §22.1.
2. **Toda medición depende de la fase del ciclo.** Decir siempre en qué fase se midió; las
   comprobaciones de magnitudes cíclicas van sobre `VENTANA_CICLO = 24 h`. Sin emparejar por fase,
   el checkpoint de T-228 daba −6 % a −16 % **que eran el ciclo**, no el cambio. `BITÁCORA §23.4`.
3. **Un transitorio no es un sesgo.** El mismo checkpoint, medido a los 5 min del despliegue, daba
   p = 0,019; sobre 92 días simulados da p = 1,00. Era el JIT calentando (E-52).
4. **Un cambio por redespliegue, cuando el redespliegue es el instrumento.** Dos cambios en la misma
   ventana de 4 minutos dejaron un checkpoint **indecidible para siempre** en ese corpus (E-62).
5. **Verificar por la API, no por la pantalla** — un panel con la consulta mal escrita se ve igual que
   uno sin datos. Y comprobar el formato de respuesta, no solo que responda (E-27).
6. **Un cambio de esquema abre una frontera en el corpus**; se agrupan y se anotan. Y **un
   redespliegue también**: inyecta error de `dependencia` dentro de la banda buscada (E-60).
7. **Desplegar todas las arquitecturas a la vez** y forzar reinicio de pods cuando cambia la config de
   Envoy (E-18, E-19): dos revisiones del chart son dos instrumentos distintos.
8. **`maxSurge` por defecto no cabe en una cuota ajustada.** Con `replicas: 1`, el 25 % redondea a un
   pod extra, y `c`/`d` operan al 80–89 % de su `requests.cpu`: el despliegue rodante se quedaba a
   medias, con nodos nuevos y viejos **dentro del mismo bloque** (E-59).
9. **Desconfiar del número plausible**: la duplicación fantasma del 38 % (T-DUP1) y los resultados
   silenciosamente falsos de QuestDB/OpenSearch.
10. **Escribir no es haber escrito: releer la perilla.** Tres veces se dio por aplicado un cambio que
   el actuador rechazó (E-19, E-27, barridos del 2026-10-04). Toda escritura se confirma leyendo de
   vuelta y se aborta si no cambió.
11. **Un artefacto generado caduca en silencio cuando cambia su fuente.** Las 68 campañas quedaron
   obsoletas 27 minutos después de escribirse y nada avisó: lo detectó el evaluador, no el generador
   (E-37). Parametrizar en unidades del nodo, no en absolutos.
12. **Una bandera «de la primera vez» no es global si se calcula por invocación** (E-39).
13. **Un piloto antes de un lote.** La primera campaña real atrapó tres defectos —uno un `NameError`
   que habría abortado las 68 en su primera llamada— que ni el validador ni el `--autotest` veían.
14. **Una herramienta no delega la validación de sus argumentos al motor que consulta.** El error que
   llega al usuario es del motor y habla de SQL, no del argumento (E-61).
15. **La demanda solo decide la saturación cuando hay cola.** Con `en_vuelo` máximo observado = 1, el
   cuello es el de **holgura mínima**, no el de más demanda (E-57).
16. **Un criterio aplicado a la población equivocada da un número que se ve bien y es falso.** T-038
   está declarado **condicionado a la fase del ciclo**; medido sobre el día entero —valle incluido—
   daba un suelo de ventana de 900 s en vez de 150 s, y con él una conclusión alarmante que no era
   cierta (E-64). El número salía, la tabla se veía bien, y lo que estaba mal era qué se había
   medido.
17. **Una expresión copiada de otro módulo es una medición distinta esperando a ocurrir.** Copié la
   definición de entidad del catálogo de ventaneo en vez de importarla, y el barrido midió 33 338
   «aristas» de una observación cada una en lugar de las 6 del manifiesto — el aviso estaba escrito
   en el propio catálogo, en el comentario de esa granularidad (2026-11-17).

18. **Conservar la magnitud total no conserva el efecto cuando hay una frontera de por medio.** El
   checkpoint de T-228 daba por hecho que si `media × unidad` no cambia, `E[S]` no cambia. El A/B de
   E-62 mide **+15,1 %** con el trabajo idéntico: entre los dos hay la cuota CFS, y lo que paga la
   latencia es **dónde** corta, no cuánto trabajo hay. `q` = 40 ms es múltiplo de 10 y no de 15
   (2026-11-17).

19. **Una prueba de independencia sobre un grafo de llamadas mide la topología, no el efecto.** La
   prueba de signos de `verificar-unidad.py` imprimió «sesgo sistemático, no es ruido» (*p* = 0,043)
   cuando lo que había era **un** nodo tratado propagando hacia sus llamadores: contando la cadena
   como una observación, *p* = 0,093. Lo mismo vale para cualquier estadístico que trate los 25 nodos
   como 25 muestras (**E-65**, 2026-11-17).
20. **Un reinicio del host es un cambio de configuración cuando trae otro kernel, y no lo decide el
   banco.** El 2026-11-30 el host arrancó con un kernel instalado 24 días antes, a la espera de un
   reinicio; el corpus cruzó esa frontera sin que nada lo anotara. Después de E-62 —el kernel decide
   dónde corta la cuota—, un kernel distinto es otra configuración hasta que se mida lo contrario
   (**E-66**). Y la tabla de un razonamiento viejo es un punto de operación esperando a aplicarse por
   error: la de Fase 2 §2.5 seguía en la unidad, el cuello y la perilla de antes (2026-11-30).
21. **Un control negativo es lo que separa un efecto de un procedimiento.** La prueba por filas, aplicada
   a una frontera falsa donde no cambió nada, dio «sesgo sistemático» con *p* < 0,0001; sin ese control,
   «el kernel movió 7 nodos» habría entrado en el plan. Y el segundo control —un reinicio con el mismo
   kernel— mostró que lo que se movía era el **reinicio**, no el kernel (**E-65**, **E-68**, 2026-11-30).
22. **Una regla declarada se prueba contra lo alcanzable antes de calibrar sobre ella.** B17 se decidió
   por su intención —«todos igual de cerca de fallar»— y con una cota que la hacía parecer viable. Medida
   a 10 ms, las entradas no pueden acercarse a su plazo sin saturar la cuota, y la regla degenera en lo
   mismo que la descartó B10. La pregunta que lo detecta es barata: ¿qué fracción alcanza **cada** nodo
   con la ocupación que el host tolera? (**E-69**, 2026-11-30).
