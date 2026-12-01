# Changelog — Plan de Trabajo

Formato basado en [Keep a Changelog](https://keepachangelog.com/es-ES/1.1.0/). Versionamiento: ver política en `README.md §4.1`.

Este changelog registra cambios **al plan**, no al código del banco experimental (ese changelog, si se decide llevar uno, vive en el repositorio principal `Distributed-Monitoring` vía `git log`/tags).

## [0.50.0] - 2026-12-01

T-214a: los plazos S1 por cuantil, en vivo en los 25 nodos. **El banco cambió.**

### Decidido (usuario)

- **Resto de E-69 aceptado:** `catalog-api`, `auth-c` y `session-d` quedan declarados como protegidos
  por N10; C1/C2 se leen sobre los 22 nodos que pueden fallar solos. «Procede con T-214a».

### Aplicado al banco

- **T-214a, 2026-12-01 02:23:01–02:25:53 UTC**, revisiones 26/13/7/9. Los cuatro manifiestos con los
  plazos y *timeouts* de `plazos-s1-propuesta.json` y una nota en su `descripcion`. Un cambio por
  redespliegue: el diff del chart renderizado antes/después es solo `DEADLINE_MS` y los `timeout_ms`
  de `DOWNSTREAM_CALLS`; las 127 líneas de diferencia con lo desplegado eran el *hook* de ingesta, que
  `helm get manifest` no muestra. Validador de anidamiento sin avisos; host con 4,8 GiB de margen.
- **Verificado en vivo:** `/perillas` de los 25 nodos = manifiesto (plazo, *timeouts*, carga,
  `en_vuelo`); infraestructura sin reiniciar; ingesta continua; primeros `deadline` de origen en hojas
  y entradas. Ventanas fuera del corpus: rollout y calentamiento hasta 02:55:53.
- Registro con los valores de antes y después: `artefactos-fase2/t214a-registro.json`.

### Encontrado

- **E-70:** la API de Grafana rechaza `admin:admin` (401) y `ejecutar-campana.py` anota sin mirar la
  respuesta, así que las anotaciones de campaña fallarían en silencio. La de T-214a queda pendiente.

### Cambiado

- T-214a ✅ (redefinida para S1: plazos y *timeouts*, no carga ni cuota). T-214c con su procedimiento.
  Fase 2: 57 % (✅18 🟡4 ⬜13 de 35).

## [0.49.0] - 2026-12-01

S1 elegida y resuelta por cuantil: el error repartido por todo el grafo. Herramientas y documentos; el banco, sin tocar.

### Decidido (usuario)

- **D-2.10 eje B = S1** («Vamos con la S1. Validemos a detalle que las tasas de error no se concentren
  en los nodos centrales sino que también los nodos hojas y superar E-69»).

### Medido

- **S1 por media también concentra**, reproducida sobre transacciones reales: 97 % y 100 % del origen
  en los intermedios de `c` y `d`, 6 nodos sin un solo fallo propio. La simulación lo situaba en los
  pesados: se equivocaba de sitio, no de diagnóstico.
- **S1 por cuantil reparte.** Plazo = cuantil (1 − p) del tiempo en el pico, N10 como piso. Pasada 2
  (`p` por arquitectura 2,20 / 0,40 / 0,46 / 0,37 %): e2e al pico 1,25 / 1,27 / 1,22 / 1,26 %, origen
  en los cuatro papeles (hojas 5–29 %, ningún nodo > 37 %). Pasada 1 (`p` 0,528 %): 0,31 / 1,60 /
  1,38 / 1,72 %, 5,5× entre `a` y `d`.
- **Tres nodos protegidos por N10** (`catalog-api`, `auth-c`, `session-d`): relajarlo les daría
  fallos, pero en 248/248, 34/39 y 37/39 el lento es el hijo. C3 cumple; C1/C2 fallan solo por ellos.
- **Fuera de muestra**, e2e en banda en 4 de 5 pliegues; el quinto lleva el día con +30 % de tráfico.
- Cinco días simulados sin reinicios dentro (comprobado en los `startedAt`).

### Añadido

- `modelo-servicio.py --plazos`: dos pasadas, criterios C1–C3 declarados antes, origen por papel
  declarado, validación fuera de muestra; escribe `artefactos-fase2/plazos-s1-propuesta.json`.
- `artefactos-fase2/plazos-s1-2026-12-01.md`.

### Cambiado

- E-69 **superada en lo sustancial**, con el resto de los tres nodos para decidir. T-225 🟡 calculada,
  sin aplicar. D-2.10 eje B anotado como S1 por cuantil.

## [0.48.0] - 2026-11-30

T-225 sustituye `MEDIDO` y pone B17 a prueba, que no pasa. Se tocaron herramientas y documentos, no el banco.

### Decidido (usuario)

- **El reinicio entra en el estudio.** El reinicio **planificado** pasa a ser perilla de la
  metodología experimental: **T-236** (nueva, después de T-226), con el ABAB de E-62 y la predicción
  de T-232 en el mismo montaje. El reinicio **fortuito** —host, OOM, desalojo— **no alimenta ningún
  modelo**: su hueco y sus 30 min de calentamiento salen del corpus (regla añadida a T-205).
- E-62 se queda en «probable» hasta T-236; se sigue con T-225 (opción 2).

### Medido

- **El banco a 10 ms** (`modelo-servicio.py --medir` → `artefactos-fase2/medido-10ms.json`): dos días
  simulados, 2026-11-30 20:30:56–22:30:56, los 25 nodos en `UNIDAD_TRABAJO_MS` 10 verificados en vivo.
  Tiempo propio con histograma, λ por hora simulada, 5xx por causa. **Cero 5xx** en 32 751 transacciones.
- **N3–N5 aciertan la media y fallan la cola**: 11 % de error en la media, **−41 %** en el p99. Una
  simulación CFS + bucle de eventos (`tools/fase2/t225-prototipos/des.py`) con λ efectiva × 0,6
  deja el p99 en +7 % de sesgo. `cpu.max.burst` = 0 en los nodos.
- **B17 degenera en B16 con los plazos declarados (E-69).** El tiempo propio vale ≈ `1000·ρ/λ` ms sea
  cual sea la perilla: `front-c` y `edge-d` no pasan del 5 % de su plazo con ρ = 0,5 al pico. Leído
  sobre el margen propio, f = 0,2 da 0 / 0,31 / 0 / 0 %. Con plazos derivados de lo medido (S1),
  m = 2,5 da 0,33 / 8,71 / 1,20 / 0,76 %, concentrado en los cuatro pesados. Artefacto:
  `artefactos-fase2/b17-alcanzabilidad-2026-11-30.md`.
- **N12 superada** para el reloj actual: pico por hora simulada 2,6–3,0× la media, no 1,5–1,6×.

### Cambiado

- **D-2.10 eje B reabierto** (E-69); A1 y C5 no cambian. T-225 🟡 **bloqueada por decisión**.
- `modelo-servicio.py`: `--medir` escribe el JSON (antes imprimía una consulta para copiar a mano),
  con `--desde`, `--hasta`, `--datos`; se retira la consulta muerta. Del plan de T-225 se retira
  «modelar el trabajo en trozos de la unidad»: el motor quema `W` continua en rebanadas de 2 ms.
- Fase 2: 54 % (✅17 🟡4 ⬜14 de 35; entra T-236). Lección 22 en `ESTADO-ACTUAL.md`.

## [0.47.0] - 2026-11-30

Paso 0 del camino crítico (T-235), con el primer arreglo de T-225. Se tocaron herramientas, no el banco.

### Medido

- **El kernel nuevo no movió `E[S]` en conjunto** (T-235): el día simulado posterior al reinicio,
  pasados 30 min de calentamiento, se desplaza **+0,38 %** (mediana de 25 nodos) con una dispersión
  entre días de 2,11 %: **z = +0,21**. Calentamiento medido en tramos de 10 min: sesgo positivo hasta
  el minuto 20–30, desaparecido en el 30–40.
- **Cada reinicio de un pod sortea un nivel de `E[S]` que el nodo conserva días** (**E-68**). Tras el
  reinicio con kernel nuevo, 8 nodos con |z| > 2 (control: 1 por día); tras el del **2026-11-09 con el
  mismo kernel**, 4, con las mismas magnitudes (±10–18 %). `basket-c` y `price-c` salen en los dos con
  signo contrario. Artefacto: `artefactos-fase2/kernel-y-reinicios-2026-11-30.md`.
- Los cinco huecos de ingesta de E-63 coinciden uno a uno con apagados del host (`journalctl
  --list-boots`).

### Corregido

- **`verificar-unidad.py`, dos defectos (E-65).** (1) Mide por defecto el **tiempo propio** de cada
  nodo —menos sus hijos en la transacción, suma en serie y máximo en paralelo, modo leído del clúster—;
  validado con el A/B de E-62: solo `payments-api` sale fuera (+16,9 %), `orders-api` −0,1 %,
  `catalog-api` +3,1 %, signos *p* 0,043 → 0,23. (2) **El modo por filas sobreafirma**: su control
  negativo —una frontera falsa sin cambio— dio 8 nodos «fuera» y *p* < 0,0001. Nuevo `--dias N`: un
  día simulado completo por observación, z entre días y tasa de falsas alarmas calibrada. También
  `--calentamiento`, `--hasta` y `--total`.
- **E-62 rebajado de probado a probable.** El A/B cambió la unidad **y reinició** el nodo; con E-68 eso
  es un confusor. A favor de la unidad: los reinicios de `payments-api` sin cambio lo movieron +4,5 % y
  −0,4 %. Lo decide un ABAB con reinicios placebo, no autorizado. T-228 no se reabre. Nota añadida a
  `veredicto-ab-unidad-2026-11-17.md`.
- **`modelo-servicio.py` (T-225):** el cuello es el de **holgura mínima** (E-57), el mismo criterio
  que las campañas — en `arq-a` pasa de `catalog-api` a `payments-api`. El comentario que daba la
  tabla `MEDIDO` (15 ms, 2026-10-25) por válida sin volver a medir se corrige: E-62 lo refutó. El modo
  `--ventana` avisa de que está superado.

### Añadido

- **T-235** (Fase 2, ✅): el paso 0 del camino crítico. **E-68** en el registro. Lección **21** en
  `ESTADO-ACTUAL.md`. T-214c gana la razón de ser imprescindible; T-225 pasa a 🟡.
- Fase 2: **53 % → 56 %** (✅17 🟡4 ⬜13 de 34).

## [0.46.0] - 2026-11-30

Reescaneo de la Fase 2 contra el banco vivo. Solo documentación: el banco no se tocó.

### Medido

- **El host se reinició el 2026-11-30 a las 19:57:37 UTC y arrancó con otro kernel**
  (`7.0.0-42` → `7.0.0-44`, instalado el 11-06). Hueco de ingesta de 3 min 18 s, los 49 pods
  reiniciados a la vez, reloj simulado continuo. Es la **sexta exclusión** del corpus y una
  **frontera de configuración**, porque E-62 mostró que `E[S]` depende de cómo corta la cuota el
  planificador del kernel. Registrado como **E-66**.
- **El banco corre en una máquina virtual KVM/QEMU** (`systemd-detect-virt` → `kvm`; la VGA de `lspci`
  es `1234:1111`, la emulada de QEMU). Responde a la pregunta abierta de **D-K**: la GPU no falta en
  el equipo, **no se le pasa a la VM**. Opciones: *passthrough* PCI o entrenar fuera de la VM.
- **La línea base de error es ≈ 0, no 0** (**E-67**): 14 filas 5xx en 23 279 955 (13,7 días) son
  8 eventos de conexión cortada en Envoy (`flags_envoy = UC`), 3 de ellos propagados como
  `dependencia` por la cadena y uno visto solo desde el llamador. E-17b funcionó: ninguno queda sin
  atribuir. Es una cuarta clase en la mezcla de T-214d. Hipótesis sin verificar: carrera de
  *keep-alive* entre Envoy y la app.
- **El caudal por arquitectura no es igual**: 1,17 / 1,13 / 1,07 / 1,02 transacciones e2e por segundo
  en `a`/`b`/`c`/`d` (15 % entre extremos, objetivo de T-224 ±2 %). Línea de partida de T-224.
- Corpus: **76 413 230 filas**, 4,42 GiB.

### Corregido

- **Fase 2, T-227:** la celda tenía las reservas de **antes de E-58** (75/80/60m, sumas
  320/360/675/725m). Las vigentes —manifiesto y pod, verificadas— son **80/70/50/110m** por papel y
  **310/310/590/660m** por arquitectura.
- **Fase 2 §2.5, tabla de la ventana de operación: marcada como SUPERADA.** Estaba en la unidad de
  15 ms (la `carga` de hoy es ×1,5), calibraba `catalog-api` como cuello de `arq-a` cuando desde
  T-222/E-57 es `payments-api`, y buscaba la banda bajando `en_vuelo`, que D-2.7 convirtió en raíl.
  T-214a no toma valores de ella; los emite T-225. La conclusión «no hay cambio de topología
  pendiente en `arq-a`» queda **reabierta** para T-225. Los números se conservan como razonamiento
  del 2026-10-25.
- **Fase 2, Definition of Done** (congelada desde la 0.33.0): el punto 4 exigía «una sola
  `causa_error` declarada», contra **D-2.5** (cerrada el 11-10: la mezcla se mide). Reescrito, y el
  cierre ya no dice que queden decisiones de §2.7 por tomar: están todas cerradas.
- **Fase 2, T-214b:** el ciclo de medición cae entero a un lado de cualquier reinicio o cambio de
  kernel, y se descarta el calentamiento posterior.
- `ESTADO-ACTUAL.md`: «error de línea base 0» → ≈ 0 con E-67; «cinco huecos» → seis; revisiones de
  Helm 23 → 25; nueva condición (5), frontera de kernel; la condición (4) y el aviso de GPU recogen
  la VM; §4 avisa de que T-225 emite en unidades de 10 ms y sobre `payments-api`; lección **20**.
- `README.md`: el registro decía `E-1…E-64` (desfasado desde la 0.45.0) → `E-1…E-67`.
  `00-DICCIONARIO.md`: `E-1…E-65` → `E-1…E-67`.

### Verificado

- Coinciden con lo declarado: unidad 10 ms en 25/25 nodos; `/api/estado` publica la cuota leída del
  cgroup (`payments-api`: `cuota_ms` 40, `holgura_k` 0,533); `ResourceQuota` y 4 `NetworkPolicy` en
  cada arquitectura; generador `2.2` con `CICLO_SEMANAL=0` y solo curva `laboral` en `banco.reloj`;
  Prometheus sin desplegar (T-232); `banco.campanas` sin columnas de ahogo (T-233); 1 de 68 campañas;
  `banco.datasets` vacío; `ventanear.py` sin la regla de T-205.
- **T-211 posiblemente cumplida:** el chart despliega sin `scenario` y solo queda la salvaguarda de
  `manifiesto-a-values.py`, que rechaza el campo. No se cierra sin decidir si esa salvaguarda es resto
  o protección.

## [0.45.0] - 2026-11-17

### Medido

- **E-62 cerrada por su propio A/B, y el resultado es que la unidad NO es neutra.** `payments-api` de
  `arq-a` corrió a `unidadMs` 15 con `carga.media` 5,0 entre las **02:19:42 y las 03:43:06 UTC** —
  trabajo absoluto idéntico, **75 ms exactos** a los dos lados, comprobado en decimal — y el tratado
  salió **+15,1 %** (128,60 → 148,06 ms) contra un ruido de ±3,3 %. **No es calentamiento del JIT**,
  que era la hipótesis que ganó en E-52: normalizado por fase, el desvío va de **+14,3 % en el minuto
  0 a +20,8 % en el minuto 70** — un escalón plano, no la curva que baja de un transitorio —, y
  `auth-api`, el control de al lado, se queda **plano en cero** los 80 minutos, lo que descarta
  también la deriva del host. Artefacto:
  **`artefactos-fase2/veredicto-ab-unidad-2026-11-17.md`**.
- **Los otros dos nodos «fuera de banda» de `arq-a` son el mismo efecto contado tres veces.** La zona
  es una cadena pura y `time_transaction` incluye la espera aguas abajo, así que mover el tratado
  mueve a sus **llamadores**. Con las probabilidades del propio manifiesto la cuenta cierra sola:
  `orders-api` observado **+8,90 ms** contra 0,5 × 19,46 = **+9,73** esperado; `catalog-api` **+4,23**
  contra 0,4 × 8,90 = **+3,56**; y `auth-api`, el único que está **debajo** del tratado, **+0,05**
  contra **0,00**.
- **El mecanismo, y no es el que se esperaba: no es *cuánto* ahoga la cuota, es *dónde corta*.** Con
  la unidad gruesa el nodo se ahoga **menos veces** (**20,9 %** de periodos frente al **25,9 %** que
  E-45 midió a 10 ms) y cada ahogo le cuesta **más** (**50,7 ms** de espera frente a **38,0**). La
  cuota de `payments-api` es `q` = 400m ÷ 10 = **40 ms**, y **40 es múltiplo exacto de 10 y no de 15**:
  con trozos de 10 ms la cuota se agota en la **frontera** de un trozo, con trozos de 15 ms se agota
  **dentro** de uno. Es el término de cuota **discontinuo** que **E-45** ya había declarado, visto por
  primera vez en un A/B controlado.

### Corregido

- **El checkpoint de T-228 no estaba sin cumplir: era inválido.** Estaba escrito como «`E[S]` por nodo
  dentro del ±5 %, que es **la prueba de que solo cambió la unidad**», sobre la premisa de que
  conservar `media × unidad` conserva `E[S]`. **Esa implicación es falsa y ahora está medida.** El
  checkpoint se sustituye por **«unidad uniforme en los 25 nodos y `E[S]` medido»** — que es lo que
  **D-2.8** cubre y lo que de verdad hace falta para comparar arquitecturas entre sí: uniformidad, no
  neutralidad. **T-228 pasa a ✅** y nada de la calibración se cae.
- **E-65 — la prueba de signos de `verificar-unidad.py` trata un grafo de llamadas como 25 muestras
  independientes.** Imprimió «**SESGO SISTEMÁTICO: no es ruido**» (18 de 25 positivos, *p* = 0,043)
  cuando lo que había era **un** nodo tratado propagando hacia arriba. Contando la cadena de `arq-a`
  como **una** observación: **16 de 23, *p* = 0,093**, compatible con ruido; sin `arq-a` entera, 15 de
  22, *p* = 0,134. La conclusión de E-52 se sostiene por otra vía —allí los 25 pods se reiniciaron, así
  que el calentamiento era independiente en cada uno—, pero **el estadístico seguía siendo el
  equivocado**. Arreglo pendiente: descontar el tiempo aguas abajo, declarar cada cadena como una
  observación, o restringir la prueba a nodos hoja.
- **El eje de ventana estaba escrito con los números de antes de la corrección de E-64** en
  `ESTADO-ACTUAL.md §6` y en `00-DICCIONARIO.md` (D-2.12 decía «300/900/1 800 s»). Son
  **150/300/600 s**, que son los peldaños que salen de los suelos medidos.

### Añadido

- **T-232 hereda una hipótesis falsable, que es la mejor razón que ha tenido para existir.** Si lo que
  manda es la divisibilidad de `q` entre la unidad, el efecto debe **aparecer** en `pricing-api` y
  `price-c`, cuya `q` = 35 ms no es múltiplo ni de 10 ni de 15; y el estadístico que discrimina es la
  **espera por ahogo**, no el porcentaje de periodos. **cAdvisor ya publica las dos.**
- Lecciones **18** («conservar la magnitud total no conserva el efecto cuando hay una frontera de por
  medio») y **19** («una prueba de independencia sobre un grafo de llamadas mide la topología, no el
  efecto») en `ESTADO-ACTUAL.md §7`.

### Verificado

- **Línea base restaurada y homogénea:** `unidadMs` 10 y `carga.media` 7,5 en `payments-api`, **cero
  anotaciones `banco/unidad-override`** en todo el clúster, solo ese nodo rodó. `arq-a` por la revisión
  25; `b`/`c`/`d` sin tocar desde el 11-10 (7 d). Corpus **53 119 539 filas**.
- **El error de los últimos 30 min no es 0 sino 0,0048 %, y está explicado:** son **3 `503` en
  `orders-api` dentro de los 3 s del redespliegue de reversión**, o sea la ráfaga de `maxSurge: 0` que
  **E-60** ya tiene escrita. No es un cambio de régimen.
- **La ventana del A/B queda declarada como tramo excluido del corpus** (`ESTADO-ACTUAL.md §2`,
  punto (3)): entre las **02:19:42 y 03:43:06 UTC** `arq-a` tuvo un nodo a otra unidad y dos con la
  latencia desplazada por propagación. Es lo que `ab-e62-registro.json` existe para permitir, y lo
  contrario de la inhomogeneidad silenciosa de **E-17**.
- **Fase 2 al 53 %** (✅16 🟡3 ⬜14 de 33). La cifra se movió **dos veces el mismo día y en sentidos
  opuestos**: bajó a 52 al cerrar T-223 (que destapó T-232/233/234) y subió a 53 al cerrar T-228.

## [0.44.0] - 2026-11-17

### Decidido

- **T-223 — el ahogo de cuota es parte del instrumento, no del fenómeno: opciones A + C.** Se audita
  y se etiqueta, pero **no entra como canal en `banco.series`**, de modo que el grafo de GDN y la
  dimensión de entrada de Fase 7 no se tocan y la comparación entre arquitecturas sigue siendo la
  misma comparación. **B queda anotada como ablación posterior** — «¿mejoran los cuatro detectores si
  se les da el canal de ahogo?» —, que es un resultado en sí mismo en vez de un cambio de esquema a
  mitad de camino. Abre **T-232** y **T-233**.
- **La indicación del usuario sobre Prometheus no es una idea nueva: es `D-F`**, decidida hace
  tiempo y nunca desplegada. Las dos cosas se hacen una sola vez, y eso abarata la opción A:
  comprobado contra el clúster, el kubelet de k3s **ya publica** por contenedor
  `container_cpu_cfs_throttled_periods_total` y `container_cpu_cfs_periods_total`, con CPU y memoria
  al lado. O sea que el ahogo que T-223 quería instrumentar **ya se está publicando y nadie lo
  recoge**. Lo que falta es el ***join***, que es **R-3** y sigue abierta.
- **D-2.12 CERRADA: el reloj se queda en 150.** Las campañas no se aceleran —una de 1 800 s dura
  1 800 s con cualquier reloj—, así que lo único que la aceleración acortaba era la captura de
  ciclos, y eso no compensa regenerar los 68 descriptores ni empeorar el confusor de fase de D-2.9
  justo antes de calibrar. El **caudal** (T-224) espera a después de T-226. **El ancho de ventana
  pasa a ser un eje que se barre** (T-234).
- **E-62 — salida (b): A/B de un solo nodo**, aplicado el 2026-11-17 a las 02:19:42 UTC.

### Añadido

- **`artefactos-fase2/decisiones-tomadas-2026-11-17.md`** — las tres decisiones resueltas, con lo que
  cambia cada una y el trabajo que abre.
- **`artefactos-fase5/suelo-de-ventana-2026-11-17.md`** — **E-64**, el rango viable del ancho de
  ventana, medido.
- **`banco-v2/tools/fase2/ab-unidad.py`** — el A/B de un nodo de E-62: reescribe la unidad de un
  único nodo dividiendo su `carga.media` por el mismo factor, comprueba en decimal exacto que el
  trabajo absoluto no se mueve, deja el instante por escrito en
  `artefactos-fase2/ab-e62-registro.json` y revierte con `--revertir`.
- **`banco-v2/tools/ventaneo/barrido-ventanas.py`** — cuenta filas por cubo sobre `banco.trazas` y
  dice, para cada zona, granularidad y ancho, cuántas entidades pasan T-038. No ventanea ni escribe
  nada: es lo que hay que mirar **antes** de gastar una pasada de `ventanear.py`.
- **Precedencia por nodo de `UNIDAD_TRABAJO_MS`** en el chart (`10-malla.yaml`), solo para el A/B, y
  con una anotación `banco/unidad-override` que delata desde fuera a un nodo fuera de la línea base.
  Verificado que la línea base **renderiza exactamente el mismo manifiesto que ya corría** y que el
  A/B difiere en **cuatro líneas, todas del mismo nodo**.
- **T-232, T-233, T-234** en la Fase 2.

### Medido

- **E-64 — el rango viable del ancho de ventana, y por qué casi sale mal.** Suelo (T-038, `p05 ≥ 20`
  filas por ventana, **condicionado a la fase del ciclo** como quedó declarado el 2026-09-15):
  **150 s** por servicio, **600 s** por arista o por endpoint nominal. **Los 300 s que el plan ya
  usaba quedan confirmados** para la granularidad A, con `p05` de 101 a 518. Techo (amplitud del
  ciclo que sobrevive a la media móvil del ancho, medida sobre el perfil horario real): 600 s se come
  el **2 %**, 900 s el **3 %**, 1 800 s el **15 %**, 3 600 s el **100 %**. **600 s es el único ancho
  que sirve para las tres granularidades a la vez.**
- **El aviso de método que va con E-64, y vale más que las cifras.** Medido **sin** condicionar a la
  fase —valle incluido— el suelo salía en 900 y 1 800 s, la ventana del plan quedaba fuera de
  criterio en tres de las cuatro arquitecturas y la conclusión era alarmante. Era falsa: T-038 está
  declarado condicionado a la fase porque **el valle falla por diseño**, y aplanarlo le quitaría al
  experimento su parte más informativa. El número salía, la tabla se veía bien, y lo que estaba mal
  era qué población se había medido.
- **Lo que E-64 le da a T-205**, instrumentada desde el 2026-10-05 y aún sin aplicar: la ventana del
  valle **se marca, no se tira**; las **rutas malformadas** no se evalúan con T-038 —son raras por
  diseño, 24 entidades con `p05 = 1` a cualquier ancho— y van como recuento; y hace falta declarar
  **qué fracción de solape** hace «anómala» a una ventana que cruza el borde de un segmento de
  campaña, porque con 300 s buena parte de ellas lo cruzan.

### Corregido

- **Un criterio mal puesto en el artefacto del 2026-11-14:** el de «≥ 24 puntos por periodo» iba
  sobre el **ancho** de la ventana y va sobre el **salto** (`--stride`), que es quien da la
  resolución de la serie cuando las ventanas se solapan. `ventanear.py` ya lo soportaba.
- **Granularidad C medida con la expresión equivocada** en el primer barrido: copiada en vez de
  importada del catálogo, daba 33 338 «aristas» de una observación cada una en lugar de las 6 del
  manifiesto. El aviso estaba escrito en `catalogo.py`, en el comentario de esa misma granularidad.
  Corregido importando `GRANULARIDADES`.
- **Ventanas truncadas contadas como ventanas**, en el mismo barrido: al condicionar por fase estaba
  filtrando **filas** y no **ventanas**, así que los cubos del borde de la fase activa quedaban a
  medias y el `p05` medía el borde. Se notó porque el resultado no era monótono —ventanas más anchas
  con `p05` más bajo, que es imposible—. Corregido descartando la ventana truncada, que es lo que
  `ventanear.py` ya hace en su `HAVING`: una ventana a medias no es un dato malo, es que no es una
  ventana.

## [0.43.0] - 2026-11-14

### Resuelto

- **E-52 CERRADA: el sesgo sistemático de `E[S]` no existe, y con eso cae el bloqueo del camino
  crítico de la Fase 2.** La ventana tranquila que el checkpoint de T-228 pedía llegó sola: el banco
  corrió **3 d 21 h sin que nadie lo tocara** —unos 92 días simulados—. Repetida la medición con
  `--atras 72 --min-n 500` (n de 10⁵ por lado, contra 10³ antes), la prueba de signos da **p = 1,00**:
  12 de 25 desvíos positivos. Las dos medidas anteriores (p = 0,019 y p = 0,23) eran el **transitorio
  de calentamiento del JIT**, que era la hipótesis (1). **T-225 ya puede calibrar.**
- **T-230 CERRADA (✅).** Faltaba la comprobación en el corpus y ahora hay 13 semanas simuladas para
  hacerla: `banco.reloj` da `curva = laboral` en **los siete** días simulados —sábado y domingo
  incluidos—, `f_dia` promedia 1,00 en los siete, y el volumen de trazas por día simulado va de
  898 611 a 978 121, **±4,3 % sin valle en los días 5 y 6**, donde el `FACTOR_DIA` viejo dejaba −15 %
  y −25 %. El atípico `festivo` tampoco puede salir: con `CICLO_SEMANAL=0` el sorteo solo emite `pico`.
- **El régimen de cuota de T-229, replicado sobre 3 d 21 h.** Con los 25 pods de la misma edad los
  contadores acumulados de `cpu.stat` sí son comparables, y dan la misma ley: **Spearman `k` ↔ %ahogo
  = −0,954** (contra −0,952 por deltas) y el codo en `k ≈ 1` —los **9** nodos con `k ≤ 1,11` se ahogan
  ≥ 8 %, los nueve—. No era un transitorio.

### Corregido

- **E-61 — `verificar-unidad.py --cambio` solo aceptaba una forma de fecha.** `2026-11-10T04:30`
  —ISO 8601 legítimo— entraba crudo en el SQL y el error lo daba ClickHouse (`Code 41`), hablando de
  SQL y no del argumento. Añadido el normalizador `instante()`: ISO con o sin `T`, con o sin segundos,
  con `Z` o desplazamiento, o la fecha sola; y si no lo entiende **aborta la herramienta listando las
  formas válidas**. De paso el valor deja de entrar crudo en la consulta.

### Añadido

- **`artefactos-fase2/decisiones-pendientes-2026-11-14.md`** — las dos decisiones que quedan (T-223 y
  D-2.12) con sus opciones, el coste de cada una y una recomendación razonada, más la tercera pequeña
  (E-62). Incluye la corrección de un malentendido: **acelerar el reloj no acorta las campañas**, solo
  la captura de ciclos.
- **E-62 — un redespliegue entrelazó dos cambios y dejó un checkpoint indecidible.** El del 11-10
  aplicó T-228 (unidad) **y** T-227 (reservas de los 25 nodos) en la misma ventana de 4 minutos, y los
  dos mueven `E[S]`. Quedan 18 de 25 nodos dentro de ±5 % y 7 fuera **en las dos direcciones**, sin
  sesgo global, y el efecto de la unidad ya no es separable del de la reserva en este corpus. Dos
  salidas planteadas, y la regla que queda: **un cambio por redespliegue, cuando el redespliegue es el
  instrumento de medida**.

### Auditoría de la documentación (desfases encontrados y arreglados)

- **`ESTADO-ACTUAL.md` reescrito** contra el banco vivo del 2026-11-14. Cambios de fondo, no de forma:
  - **El corpus tiene CINCO huecos de ingesta, no uno (E-63).** El plan solo declaraba el de 186,7 h; hay
    además uno de **68,5 h** (09-28/10-01), uno de **28,8 h** (10-28/30), y dos menores. Son ≈ 293 h
    de las 1 150 que abarca el corpus, y **los cinco** tienen que entrar en la regla T-205.
  - **⚠️ La GPU no responde, y D-K queda reabierta.** `nvidia-smi` falla, los módulos están sin cargar y `lspci` **no muestra
    ningún dispositivo NVIDIA**. El plan daba **D-K** por resuelta desde el 2026-10-04 con la RTX 3060
    «conectada y libre». **D-K queda reabierta**, y afecta al presupuesto de la Fase 7.
  - La tabla de arquitecturas cambia de columna: «nodo más cargado» decía que su criterio era «el que
    usan las campañas», y desde **T-222** eso es falso —las campañas eligen por **holgura mínima**—.
    Ahora la tabla publica los **cuatro papeles** con la `k` del cuello.
  - Dos vectores distintos de «saltos esperados» convivían sin distinguirse: los **declarados**
    (1,760/4,000/6,006/7,077) y los **medidos** (1,74/3,97/5,90/6,94), que son los que decidieron el
    eje A. Ahora dice cuál es cuál.
- **Encabezado de la Fase 2 reescrito.** Decía «FASE 2 NO COMPLETADA, en pausa» con los cuatro
  mecanismos «no iniciados» y la pausa pendiente de H2a: contradecía el cuerpo del propio documento
  desde hacía meses. Los cuatro mecanismos existen; lo que falta es la línea base. De paso se renombran
  **M-2.0…M-2.4** para deshacer la ambigüedad de `§2.x`, que se usaba a la vez para secciones del
  fichero y para mecanismos de `PlanTrabajo.txt`.
- **Citas de `fichero:línea` que habían derivado:** `40-gateway-observabilidad.yaml:321` → `:324`,
  `values.yaml:101` → `:121` (y «hoy 15 ms» → **10 ms**, que llevaba desfasado desde T-228),
  `index.js:108-130` → `:180-190`, `ejecutar-campana.py:383` → `:462`, `10-malla.yaml:31` → `:33-45`.
- **Cuentas desfasadas:** el README anunciaba «errores conocidos (E-1…E-48)» con 61 registrados, y
  «las **once** fórmulas» con trece en el manual (N1–N12 más N2b). La evaluación archivada decía «el
  plan va por 0.30.0».
- **Herramienta nueva `sellar-cabeceras.py`** y las 17 cabeceras selladas: **todas** declaraban una
  versión del plan anterior a su última edición —la Fase 2 decía 0.17.0 (2026-09-09) habiéndose editado
  el 11-10—, que es la regla 4.1 incumplida en silencio (E-12). Ahora se sella desde el `CHANGELOG`,
  no a mano.

## [0.42.0] - 2026-11-10

### Hecho

- **T-229 ✅ completa.** Además del régimen (0.41.0), las otras dos partes:
  - **Suelo práctico de `umbral.cpu`**, medido bajando el techo de `archive-d` por escalones y
    restaurándolo (`tools/fase2/suelo-cpu.py`, ventana 03:40:32–03:45:40 UTC anotada por E-17): a
    **100m** la sonda `/api/health` ya tarda **99 ms**, a 50m **199 ms**, a 20m **799 ms** contra su
    `timeoutSeconds: 1`, y a **10m 2 000 ms** — el doble del tiempo de espera, o sea el contenedor
    moriría por su propia sonda. **Dos suelos: supervivencia ≈ 20m y MEDICIÓN ≈ 100m**, y el que manda
    es el segundo: por debajo, la latencia de la sonda deja de ser despreciable frente al `E[S]` de 5 ms
    que se mide. La rama (ii) de **E-50** —techos de ~21m— queda **un factor 5 por debajo** del suelo de
    medición: muerta con número.
  - **Codo del bucle de eventos: no existe a esta carga.** Muestreando `/api/estado` cada 250 ms
    durante 40 s en los cinco nodos más cargados: `en_vuelo` **máximo 1**, medio 0,013–0,057, contra
    umbrales de 5–26, y `rechazadas` y `deadlines` **0** en los cinco. `en_vuelo` queda como raíl con
    los valores de hoy. **Y precisa el enunciado de D-2.7:** la cola que importa es la **del kernel**,
    no la del bucle de eventos — lo que hace esperar a una petición es la cuota, no otras peticiones
    delante.
- **T-227 🟡 — reserva declarada en los 25 nodos y `E-44` cerrado.** Regla **por papel, idéntica en las
  cuatro**: entrada 80m · intermedio 70m · hoja 50m · pesado (techo > 200m) 110m → núcleo
  310/310/590/660m. Y `tools/fase2/constantes-entorno.py`, que lee del banco vivo el tramo CFS, la
  unidad, la aceleración, el origen del reloj, `CICLO_SEMANAL`, la semilla y las imágenes, y las emite
  en una línea para sellar el corpus. **Lo que queda bloqueado:** `banco.datasets` tiene **0 filas**, así
  que no hay dataset que sellar hasta que T-205/T-211 escriban el primero.
- **T-222 ✅ — y eran dos correcciones, no una.** Las **puertas** salen del bloque `trafico` (`arq-a`
  declara tres y el criterio viejo veía una). Y **el cuello estaba mal elegido (E-57)**: el criterio era
  «mayor demanda» (N11) y daba `catalog-api` en `arq-a`, con `k` = 1,67 y 2,1 % de ahogo, cuando el nodo
  que se satura es `payments-api`, con `k` = 0,53 y **25,9 %**. La demanda solo decide la saturación
  cuando hay cola, y medido **no hay**. Ahora el cuello es el de **menor holgura**: los cuatro pasan a
  `k` = 0,53 / 0,93 / 0,52 / 0,53 —dispersión **1,8×** frente a 3,2×—, o sea el rol significa lo mismo
  en las cuatro. **68 campañas regeneradas**: 18 ficheros cambian (4 por el cuello, 14 porque T-228
  reescaló los `carga.media` que los descriptores derivan), **68/68 validan APLICABLE** y
  `evaluar-alineacion.py` da **0 fallos y 0 avisos de intensidad**, dispersión ≤ 1,07×.
- **T-230: `fase_ciclo` en los dos extremos de cada segmento.** Columna `fase_ciclo_fin` en la DDL y en
  la tabla viva, captura al cerrar, y el lector extraído a `fase_simulada()` para que abrir y cerrar
  usen el mismo código. Sin esto no había forma de comprobar *a posteriori* si el confusor de fase actuó
  —una campaña de 1 800 s cruza 12 h simuladas— ni de aplicar F5/F6 sobre el corpus ya capturado.

### Corregido — tres trampas operativas, todas silenciosas

- **E-59 — con `maxSurge` al 25 %, `arq-c` y `arq-d` no pueden completar un despliegue rodante dentro
  de su propia cuota.** `replicas: 1` y el 25 % redondea a un pod extra; la quota de `requests.cpu` son
  1200m y esas dos arquitecturas operan a 955–1065m, así que el relevo da `FailedCreate` y el
  despliegue **se queda a medias**, con unos nodos nuevos y otros viejos *dentro del mismo bloque*. No
  lo causaron las reservas nuevas: con los 60m planos, `arq-d` estaba a 1090m y el relevo de 120m
  tampoco cabía. **Arreglado con `maxSurge: 0` / `maxUnavailable: 1`** en los *deployments* de nodo: se
  retira el pod viejo antes de crear el nuevo, y el presupuesto por arquitectura conserva su
  significado en vez de ensancharse.
- **E-58 — la ResourceQuota de 1200m por arquitectura es el límite real de las reservas.** Un primer
  intento de T-227 con los valores de `a`/`b` dejó `arq-d` a 110m del techo y rompió su rollout. **Lo
  que enseña y el plan no decía:** el presupuesto de reserva es **de la arquitectura**, no del nodo, así
  que una arquitectura más profunda **no puede** dar a cada nodo lo mismo que una de cuatro. La
  comparabilidad que el banco sostiene es la del **papel dentro del presupuesto**.
- **E-56 — `helm upgrade --wait --timeout 10m` se queda corto para `arq-d`** y deja la release `failed`
  aunque todo se haya aplicado. Subido a 20m en `desplegar.sh`.

### Medido / abierto

- **E-60 — cada redespliegue inyecta una ráfaga de `dependencia` en el corpus**, contrapartida de
  E-59: el nodo desaparece unos segundos y sus llamadores escriben 5xx. Medido en el redespliegue de
  las 04:26–04:28: **123 filas en `arq-c` (4,27 %) y 73 en `arq-d` (2,21 %)**, todas `dependencia`;
  **0 en las cuatro** en la ventana posterior. Las dos tasas caen **dentro** de la banda 0,5–2 % de
  D-2.3, así que se podrían confundir con la línea base que el banco busca. La ventana de todo
  redespliegue sale del corpus.
- **E-55 — las reservas son 10–60× el consumo real.** Los 25 contenedores `core` consumen **0,6–12,8
  miliCPU** cada uno, **122m en total** (0,12 de 8 núcleos); el comentario del chart que justifica los
  defectos («42m a 106m») **ya no describe el banco**. No se bajan ahora: `requests` fija el
  `cpu.weight` del cgroup, o sea el peso relativo frente a los coinquilinos cuando el host aprieta, que
  es justo lo que pasa en una campaña de saturación. Pregunta para **después de T-226**.
- **Avance de Fase 2: 45 % → 52 %** (✅13 🟡5 ⬜12 de 30 vigentes).

## [0.41.0] - 2026-11-10

### Medido — **el régimen de T-229, fijado**

- **Los dos regímenes de D-2.7 están activos ya, sin tocar nada.** Medido por deltas de `cpu.stat`
  sobre 180 s en los 25 nodos (`tools/fase2/sondeo-ahogo.py`, artefacto
  `artefactos-fase2/ahogo-y-regimen-2026-11-10.md`, fase del ciclo: martes 8,6–8,8 h simuladas,
  `laboral`, `m` 0,82; host a 2,48 de 8 núcleos):
  - **(i) `W > q`** — 7 nodos (`orders-api`, `payments-api`, `pricing-api`, `price-c`, `search-c`,
    `order-d`, `payment-d`) con **12,0 % a 34,2 %** de periodos ahogados.
  - **(ii) agregado** — **15 nodos cuya petición SÍ cabe en la cuota** se ahogan igual, del 0,3 % al
    16,5 %. **N3 no predice esto**: modela una petición contra la cuota, no la demanda agregada del
    periodo. `catalog-d` es el extremo: `W` = 19,5 contra `q` = 20 y se ahoga el 16,5 %.
  - **3 nodos sin ahogo o casi**: `archive-d` (`k` = 4,44), `audit-c` (3,33) y `auth-api` (1,90).
- **`k` es la perilla, y ahora está medido: Spearman −0,952** entre holgura y tasa de ahogo, sobre
  los 25 nodos de las cuatro arquitecturas. **Es la base empírica que a B17 le faltaba**: D-2.10
  eligió una regla única sobre `k` argumentando que el tamaño del nodo se cancela; aquí se ve que dos
  nodos de arquitecturas distintas con el mismo `k` se ahogan lo mismo.
- **El codo está en `k ≈ 1`**, la frontera que D-2.10 predijo analíticamente: una tasa de ahogo del
  10 % pide `k ≤ 1,11`; del 15 %, `k ≤ 1,03`; del 20 %, `k ≤ 0,95`.
- **E-53 — «no hay nada que se encole» era cierto en el bucle de eventos y falso en el kernel.** La
  cuota ya es restricción activa en **22 de 25 nodos**, con ocupación del **11–49 % de los periodos
  activos**. No contradice **E-50** (ahí el denominador es el reloj de pared: dos preguntas distintas)
  pero **sí corrige su conclusión**: la línea base de error es cero porque el ahogo **no agota ningún
  plazo** —decenas de ms contra `deadline_ms` de 200 a 3 300—, no porque no haya ahogo. **Consecuencia
  para T-225: no hay que subir la ocupación a 0,85**, y las dos ramas caras de E-50 —×11 de demanda, o
  límites de ~21m por nodo— **dejan de hacer falta**. Lo que falta es **plazo**, que es lo que ajusta
  C5.

### Seguimiento

- **E-52 se aclara: el sesgo sistemático desaparece con muestras grandes.** A las 03:28, tras el segundo reinicio y con 900–2 200 filas por lado, la prueba de signos da **p = 0,23** —compatible con ruido—, lo que apoya la hipótesis del **calentamiento**. Quedan 5 nodos fuera de banda y del ruido pero **en las dos direcciones**, y eso no tiene forma de efecto de la unidad; coincide con una ventana en la que la carga del host subió de 1,17 a 2,48 **por el propio sondeo de ahogo** (50 `kubectl exec`). La comprobación definitiva necesita una **ventana tranquila de un día simulado completo**.

### Corregido

- **E-54 — mi primera versión del sondeo contrastaba N3 con el test equivocado** y declaraba un
  desvío del −44 %. Exigía que la espera media por periodo ahogado valiera `P − q`, pero eso es la
  espera de una petición que agota la cuota **exactamente** en el ms `q`; si se agota más tarde la
  espera es `P − t` con `t > q`. **`P − q` es cota superior, no media**, y N3 ya promedia sobre la
  fase de llegada. Con el test corregido: ratio medio **0,52**, rango **0,25–0,74**, cota respetada
  en **20 de 20**. El modelo estaba bien; el test, mal.

### Añadido

- **`tools/fase2/sondeo-ahogo.py`** — el ahogo de cuota por **deltas** (dos muestras: los acumulados
  desde el arranque del pod no son comparables entre pods de edades distintas, y los 25 se habían
  reiniciado hacía minutos). Da tasa de ahogo, espera contra la cota `P − q`, ocupación sobre periodos
  activos y régimen por nodo, con el razonamiento del contraste escrito en la cabecera para que la
  próxima lectura no repita el error de E-54.
- `artefactos-fase2/ahogo-y-regimen-2026-11-10.md` — la tabla de los 25 nodos y las cinco
  conclusiones, con la fase del ciclo y la carga del host declaradas.

### Cambiado

- **`mock-traffic-generator:2.2` y `generic-app:2.2` reconstruidas e importadas**, y los 32
  *deployments* reiniciados. Con eso: el **fin de semana está apagado en vuelo** (la 2.1 no leía
  `CICLO_SEMANAL`, así que T-230 lo tenía anotado como pendiente) y **`/api/estado` publica las
  unidades leídas del cgroup** — verificado en `payments-api`: `cuota_ms` 40, `periodo_ms` 100,
  `limite_u_periodo` 4, `funcion_servicio_u` 7,5, **`holgura_k` 0,533**, `trabajo_ms` 75.
- **T-229 pasa a 🟡** con el régimen fijado; queda el suelo práctico de `umbral.cpu` y el codo del
  bucle de eventos, que **no** es el de la cuota: `en_vuelo` no ha rechazado nada en ningún nodo.
- **Avance de Fase 2: 43 % → 45 %** (✅11 🟡5 ⬜14 de 30 vigentes).

## [0.40.0] - 2026-11-10

### Decidido

- **D-2.5 CERRADA — (a): la mezcla de `causa_error` se mide y se registra.** RTA del usuario: «vamos
  con opción A». Lo exigible no es un valor sino la **estabilidad** entre ciclos (T-214d): si la
  proporción `shed`/`deadline`/`dependencia` cambia entre dos ciclos sin que nadie toque nada, la
  línea base no está calibrada. **(b) descartada** porque `politica_dependencia: tolerante` en todos
  los nodos apagaría la propagación en cascada, y **(c)** porque deja el *ground truth* definido a
  posteriori.
- **D-2.12 ABIERTA — la aceleración del reloj y el caudal son un solo par de perillas.** RTA del
  usuario: «déjalo como decisión abierta, permitirá acelerar los entrenamientos y la ejecución de las
  campañas». Queda abierta **a propósito**: mueve el punto de operación que T-225 va a calibrar, así
  que el orden correcto es decidirla antes de T-225 o después de T-226, nunca en medio.

### Añadido — **T-228 aplicada y en vuelo**

- **La unidad de cómputo, aplicada al banco.** `unidadMs` 15 → **10** en el chart
  (`values.yaml:121`); los **25** `carga.media` **y sus `sigma`** ×1,5 en los cuatro manifiestos, con
  el trabajo absoluto conservado **por aserción** (`media × UNIDAD` invariante nodo a nodo);
  `UNIDAD = 10` en `modelo-servicio.py`; nota de unidad en los cuatro manifiestos; `helm upgrade` en
  las cuatro arquitecturas (revisiones 21/10/3/4) con `UNIDAD_TRABAJO_MS=10` verificado en los 25
  pods.
- **Verificado EN VIVO que `limits.cpu` es la cuota CFS, y el periodo de este kernel.**
  `/sys/fs/cgroup/cpu.max` de un nodo de `200m` devuelve `20000 100000`: cuota 20 ms, periodo 100 ms
  **exactos**. El vacío de reproducibilidad de D-2.7 pasa de *declarado* a **comprobable**.
- **`/api/estado` publica límite y función de servicio en la misma unidad**, leídos del cgroup:
  `periodo_ms`, `cuota_ms`, `limite_mcpu`, `limite_u_periodo`, `funcion_servicio_u`, `holgura_k` y
  `trabajo_ms`, con respaldo para cgroup v1. *(No está en vuelo: pide reconstruir `generic-app` e
  importarla a containerd, que necesita `sudo`.)*
- **`tools/fase2/verificar-unidad.py`** — el checkpoint de T-228, **emparejando por fase del ciclo**.
  Sin eso la comparación mide el ciclo: a secas daba −6 % a −16 % porque la ventana «después» cayó en
  la tarde-noche (`m` 0,33) frente a la de «antes» (`m` 0,91). Reconstruye la hora simulada del reloj
  determinista, validado contra `banco.reloj` a 0,004 h. Imprime además el **error estándar de la
  diferencia** y una **prueba de signos**, porque desvíos no concluyentes nodo a nodo pueden ser un
  sesgo sistemático que ninguna comparación por nodo detecta.
- **N2b** en `16-manual-de-formulas.md`: límite y función de servicio en unidades, la holgura `k`, la
  equivalencia con N2 y la condición de validez verificada en vivo.

### Cambiado

- **La holgura `k` entra en la tabla de símbolos del manual, y el `k` de N3 pasa a `j`.** Las dos
  magnitudes aparecen juntas (`j ≈ ⌈1/k⌉`) y compartían nombre.
- **T-228 queda 🟡, no ✅**, y **T-225 no debe calibrar encima** hasta cerrar **E-52**.
- **Avance de Fase 2: 42 % → 43 %** (✅11 🟡4 ⬜15 de 30 vigentes).

### Medido / abierto

- **E-52 — el cambio de unidad deja un sesgo sistemático de ~+5 % en `E[S]` y el checkpoint de ±5 %
  NO se cumple.** 15 de 19 nodos con desvío positivo, **prueba de signos p = 0,019**; nodo a nodo,
  `edge-d` +11,1 %, `payment-d` +9,2 % y `order-d` +7,2 % superan banda y ruido a la vez. El trabajo
  absoluto está conservado por construcción, así que **el sesgo no viene de las entradas del motor**.
  Hipótesis por verosimilitud: calentamiento del JIT tras reiniciar los 25 pods; replanificación en el
  host; o algo del cambio sin ver, que estaría en `trabajar()`/`quemar()`. Lo que las discrimina:
  repetir sobre un **día simulado completo**. Host no saturado durante la medición: carga 1,17 de 8.

## [0.39.0] - 2026-11-10

### Decidido

- **D-2.10 CERRADA — A1 · B17 · C5, con la vía.** RTA del usuario: «vamos con la recomendación A1, con
  una vía que no renuncia al hallazgo». Se iguala la tasa **por transacción** con un escalar por
  arquitectura (**A1**), la regla única es **la misma fracción del plazo propio de cada nodo**
  (**B17**) y el error sale del **encolamiento contra el plazo** en unidades de cómputo (**C5**).
  **La vía:** la constante única se mide y se publica en la **línea base** —`a` 0,50 % · `b` 1,14 % ·
  `c` 1,69 % · `d` 1,99 %, el hallazgo de que el grafo por sí solo produce ≈ 4× más error e2e— antes
  de aplicar el escalar. Entra como **dos pasadas de T-225/T-214b**, no como campañas nuevas.
- **D-2.11 NUEVA — la periodicidad del tráfico es un parámetro declarado, no un supuesto.** RTA del
  usuario: «no podemos decir que todos los sistemas llevan las mismas tendencias … es el generador de
  tráfico el que define el comportamiento … debe haber un motor parametrizable con esos
  comportamientos, y los modelos encontrar esos patrones en su entrenamiento». **Reencuadra D-2.9 y
  D-C**: el banco no afirma que los sistemas tengan jornada laboral, afirma que *esta* simulación
  declara *estos* ciclos.

### Añadido

- **T-231 — motor de ciclos declarados.** Sustituir la estructura fija —dos curvas llamadas
  `laboral`/`finde`, semana de 7 días, `FINDE = {5, 6}`— por una **lista de ciclos**
  `[{periodo_h, forma}]` en `perfil_temporal`, de modo que día, semana y estación sean entradas del
  mismo tipo; y **declarar el perfil en los cuatro manifiestos**, con lo que **D-B queda cerrada**.
- **E-51 — el plan escribió el riesgo del ciclo semanal como si la estacionalidad fuera una propiedad
  del mundo que al banco le falta**, cuando la RTA de D-B ya había establecido lo contrario («es algo
  propio de cada arquitectura simulada»). Tercera vez que una decisión de Fase 2 se razona sobre una
  premisa del plan en vez de sobre el banco vivo y las RTA ya dadas.

### Cambiado

- **El riesgo del ciclo cambia de naturaleza, y la fila de riesgos con él.** Ya no es «al banco le
  falta estacionalidad, luego la tasa de falsos positivos es cota optimista», sino «**el corpus solo
  contiene las periodicidades que su perfil declara**», que es un **alcance** que se escribe. La cota
  real no es conceptual sino de **tiempo de captura**: **declarable no es aprendible** — aprender un
  ciclo pide 3–5 periodos, o sea **3–5 h** de reloj para el diario, **21–35 h** para el semanal y
  **≈ 90 h** para el mensual, con 1 día simulado = 1 h. Esa es la razón práctica de que el perfil por
  defecto declare solo el ciclo diario.
- **Verificado contra el banco vivo** *(y cambia lo que había que construir)*: el perfil por
  arquitectura **ya está cableado** —`perfil_temporal` se lee del manifiesto
  (`traffic_generator.py:213-214`), llega al `TemporalEngine` (`:1154`) y se aplica en
  `_base_multiplier` (`:709`)— y **ninguna de las cuatro lo declara**; y ya conviven varias escalas de
  periodicidad: ruido suave sobre periodos **inconmensurables** (5,3 / 11,9 / 27,7 / 61,1 h global y
  3,1 / 7,7 / 17,3 h por zona), factor log-normal por día, atípicos con p = 0,07 y un **ciclo
  estacional de 8 semanas**. Lo que falta no es periodicidad: es que la **estructura** sea declarable.
- **T-041 (Fase 5) cambia de pregunta:** de «¿qué ventana necesita el modelo?» a «**¿encuentra el
  modelo los ciclos que su arquitectura declara?**», que es falsable; y debe declarar, por ciclo
  barrido, cuántos periodos contiene el corpus.
- **T-225 con dos pasadas** en su checkpoint, por la vía de A1. `D-B` anotada como cerrada por T-231
  en la tabla de decisiones de `ESTADO-ACTUAL.md`. `ESTADO-ACTUAL.md §4` ítems 2 y 4 reescritos,
  `00-DICCIONARIO.md` y `15-registro-abierto.md` (D-B y D-C) anotados.
- **Avance de Fase 2: 43 % → 42 %** (✅11 🟡3 ⬜16 de 30 vigentes). Baja por denominador: entra T-231.

## [0.38.0] - 2026-11-10

### Decidido

- **D-2.10 eje B CERRADO: B17.** RTA del usuario: «B-17 me parece correcto». La regla única del
  reparto es **la misma fracción del plazo propio de cada nodo** — no del tamaño del nodo ni de su
  función de servicio. Los plazos ya son propiedad del grafo por el anidamiento de N10, así que la
  regla sigue siendo relativa al grafo y no añade nada que elegir por nodo. **Eje C: C5.** Con eso
  D-2.10 queda reducida a su **eje A**.
- **D-2.9 CORREGIDA — el fin de semana se ELIMINA.** RTA del usuario: «sobre el reloj la instrucción
  es eliminar fines de semana, en fases posteriores veremos si la agregamos de nuevo, por ahora
  anotada como riesgo». **Invierte la RTA del 2026-11-07**, que pedía simularlos. El reloj sigue sin
  tocarse (`TIME_ACCELERATION = 150`).

### Añadido

- **`CICLO_SEMANAL`, interruptor del ciclo semanal** (`traffic_generator.py:533`, declarado en
  `k8s/base/40-gateway-observabilidad.yaml:321`). Con `0` —el defecto— `FINDE = ∅`,
  `FACTOR_DIA = [1,0]×7` y el atípico `festivo` no se sortea; `CURVA_FINDE` y `FACTOR_DIA_SEMANAL`
  siguen en el código sin usarse. Con `1` se recupera exactamente el comportamiento de T-213/T-217.
  **Es interruptor y no borrado** porque la RTA dice «veremos si la agregamos de nuevo». Las dos
  ramas verificadas: con `0` los siete días dan 0,100 / 0,775 / 1,000 / 0,467 a las 3, 9, 13 y 19 h y
  `curva = "laboral"` siempre; con `1` vuelven lunes 1,05, viernes 0,92 y el finde con forma propia.
- **Comparación A1 frente a A4 con números**, en el inventario de alternativas, §«Eje A
  *(continuación)*». Con una regla única la topología impone **3,99×** de dispersión en la tasa e2e
  —cota **inferior**, porque bajo B17 un nodo profundo falla por su tiempo propio más el de sus
  hijos—, luego **la banda 0,5–2 % admite A4 en una ventana de 0,0030 pp** (`p` entre 0,2877 % y
  0,2907 %, que deja `a` 0,50 % · `b` 1,14 % · `c` 1,69 % · `d` 1,99 %). Cabe en el filo, con un error
  de modelo del 7,5 %. Para tolerar ±10 % habría que declarar la banda 0,45–2,19 %; para ±20 %,
  0,40–2,38 %. Los cuatro riesgos de A4 uno a uno, y lo que A1 cuesta a cambio.

### Cambiado

- **T-230 reescrita y pasada a 🟡**: de «anotar que el fin de semana ya está» a «eliminarlo y anotar
  el riesgo». Hecho el interruptor; queda **reconstruir la imagen del generador** —la 2.1 no lee la
  variable, así que **el generador en vuelo sigue con fin de semana**—, escribir el riesgo y
  comprobar el corte del corpus.
- **T-225 reescrita**: busca la fracción de plazo de B17, no «la holgura», y **declara la banda e2e
  con su margen antes de calibrar**; su checkpoint exige imprimir los puntos de operación
  **alcanzables** por nodo, porque el tiempo propio salta ~80 ms por periodo de cuota.
- **Riesgo nuevo en la tabla de Fase 2:** sin ciclo semanal el corpus **no contiene la clase del
  falso positivo estacional**, luego la tasa de falsos positivos de Fase 7 es **cota optimista** y no
  transferible a producción, y la escala «semana» del barrido de Fase 5 deja de tener periodo propio
  —que era el motivo de D-C—. A cambio, la normalidad queda cubierta por un día simulado en vez de
  una semana: el corpus necesario se reduce ×7.
- `ESTADO-ACTUAL.md §4` reescrito (ítems 2 y 4), `00-DICCIONARIO.md` y la tabla de decisiones de
  `ESTADO-ACTUAL.md` con D-C anotada, `06-fase5 T-041` con la consecuencia sobre la escala «semana»,
  y `15-registro-abierto.md` con el revertido parcial de D-C y la caducidad de la ventaja de F5 que
  E-49 había anotado.
- **Avance de Fase 2: 41 % → 43 %** (✅11 🟡3 ⬜15 de 29 vigentes). La tabla de `ESTADO-ACTUAL.md §3`
  seguía publicando **55 %**, de dos versiones atrás; corregido.

### Corregido

- **La fila de T-230 se había partido en tres líneas físicas** al reescribirla, con lo que
  `contar-avance.py` dejaba de verla y publicaba 28 tareas vigentes en vez de 29. Reparada.
- **Una afirmación de D-2.9 que el propio cambio invalida:** decía que el ciclo semanal «mejora F5»
  porque permitía exigir fase homóloga también en día de la semana. Con `CICLO_SEMANAL=0` todos los
  días son homólogos y F5 vuelve a exigirla solo en hora simulada. Anotado en el sitio y en E-49.

## [0.37.0] - 2026-11-07

### Decidido

- **D-2.7 CERRADA — la cuota pasa a ser la UNIDAD del modelo**, ni perilla declarada ni propiedad
  emergente. `1 unidad de cómputo = 10 ms de CPU en el periodo de 100 ms` = 100 miliCPU, con lo que
  `límite(u/periodo) = umbral.cpu ÷ 100` y `función de servicio = carga.media` quedan en la misma
  unidad. Verificado que **Kubernetes no necesita nada nuevo** —`limits.cpu` *es* la cuota CFS— y que
  el tramo, que no se puede cambiar por pod, deja de ser algo que haya que cambiar: se declara. Eso
  cierra el vacío de reproducibilidad por la vía de E5 sin el asterisco de E2. **E4 y E1 siguen en
  pie; E2, E3, E6 y E7 descartadas.**
- **`umbral.en_vuelo` cambia de papel: de perilla principal a raíl de seguridad.** Es admisión, no
  servicio; por debajo del codo de encolamiento el nodo rechaza antes de encolar, el error es todo
  `shed` y la latencia no se mueve (el vacío de C1). **Cae la propuesta de bajarlo a 1–4**: se queda
  en 5–42, y la `causa_error` dominante esperada pasa de `shed` a `deadline`.
- **D-2.9 CERRADA — el reloj no se toca.** Único cambio: simular fines de semana, anotado como
  riesgo diferencial a sistemas reales. **Y ya está implementado** (T-213/T-217): `CURVA_FINDE` con
  forma propia, `FACTOR_DIA` por día, festivos. F1, F3 y F7 descartadas; F5 y F6 siguen disponibles
  porque son decisiones de *análisis*, no de ejecución.
- **D-2.10 REPLANTEADA (sigue abierta).** El reparto nodo a nodo queda descartado por romper la
  comparabilidad —25 valores libres fuera del vector de complejidad— y también queda descartado
  volver a concentrar el error en el cuello. Se busca una **regla local única relativa al grafo**.
  Descartadas B1–B5 y B8; añadidas **B9–B16** y el mecanismo **C5**. Propuesta: **A1 · B10 · C5**.

### Añadido

- **T-228** adoptar la unidad de cómputo; **T-229** verificar el modelo contra el cgroup y fijar el
  régimen (incluye el **suelo práctico de `umbral.cpu`**, que es el dato que falta); **T-230** fin de
  semana: anotar el riesgo diferencial y comprobar que se distingue en el corpus.
- **`banco-v2/tools/fase2/sondeo-unidades.py`** — ocupación de los 25 nodos en unidades de cómputo,
  evidencia reproducible de E-50.
- **E-49** — el plan discutió D-2.9 en tres versiones sin usar el ciclo semanal que ya estaba
  implementado. Segunda vez que una decisión de Fase 2 se razona sobre una premisa desactualizada del
  plan en vez de sobre el banco vivo.
- **E-50** — **los 25 nodos operan al 1–15 % de su límite de CPU**, y esa es la razón estructural de
  que la línea base de error sea cero: no hay nada que se encole. Las cuatro arquitecturas demandan
  ≈ 440 miliCPU en el pico de 5 700 declarados. Subir la ocupación a 0,85 tiene dos extremos y
  ninguno es gratis: ×11 de demanda y 4,84 núcleos quemados, o límites de ~21m por nodo, por debajo
  de lo que sostiene un proceso Node con sondas.

### Cambiado

- **Bloque 1 de §2.6 reencuadrado**: T-228 y T-229 entran **antes** de T-225 y T-214a, porque el
  cambio de unidad reescala los 25 `carga.media` y hacerlo después invalidaría la calibración.
- Tabla de riesgos: sustituida la fila de «`en_vuelo` de 1 a 4» —premisa caída— por dos filas nuevas,
  el presupuesto de CPU del host y el reescalado de unidad.
- T-227 reencuadrada: el tramo no se registra como constante al pie, se declara como la unidad del
  modelo, con la instrucción de réplica correspondiente.
- `ESTADO-ACTUAL.md §4` reescrito y `03-fase2 §2.7` con cabecera nueva: de seis decisiones abiertas
  a **dos** (D-2.10 y D-2.5).

### Corregido

- **Aritmética del sondeo de ocupación.** La primera lectura dio «0,85 pediría 4,85 de 8 núcleos» sin
  decir que esa cifra supone **límites fijos y demanda ×11**; el otro extremo —demanda de hoy y
  límites a 0,52 núcleos— lleva a ~21m por nodo, que no es viable por el suelo del propio proceso.
  La conclusión no cambia de sentido pero sí de forma: **ningún extremo sirve**, y lo que decide es
  el suelo práctico de `umbral.cpu`, que es justo lo que T-229 tiene que medir.

### Nota

Fase 2 baja de 46 % a **41 %** por T-228, T-229 y T-230; sin regresiones.

## [0.36.1] - 2026-11-07

### Corregido

- **`ESTADO-ACTUAL.md` §4 reescrito al estado vigente.** Seguía describiendo la calibración de
  **un solo nodo** —con la tabla de ventanas de `catalog-api`, `pricing-api`, `price-c` y
  `payment-d`, `carga.media` en la «mitad baja» y «antes de aplicar hay que cerrar D-2.4 a
  D-2.8»—, todo ello superado el 2026-10-27: D-2.4, D-2.6 y D-2.8 están cerradas y la línea base se
  reparte entre los 25 nodos. El punto 3 seguía proponiendo **bajar la aceleración**, revertido en
  0.36.0 por el desajuste entrenamiento/prueba. El sello del documento decía 0.31.0.
- **Fase 2 §2.5, puntos 2 y 3.** El punto 2 mantenía la dirección del sesgo **invertida** («la
  primera pasada se pasará», `carga` a la mitad baja), contradiciendo a T-214a y a `ESTADO-ACTUAL`
  §4: con **E-48** el neto de la realimentación empuja **por debajo** de la banda y la propuesta
  apunta al **centro** de la ventana. El punto 3 seguía declarando una **única** `causa_error`
  (`shed`) para la línea base, lo que solo valía con un nodo calibrado; con el reparto la mezcla se
  mide y se registra (T-214d, D-2.5).

### Nota

Sin cambios de alcance ni de avance: Fase 2 sigue en **46 %**. Esta versión solo pone los documentos
de acuerdo entre sí.

## [0.36.0] - 2026-10-27

### Añadido

- **`artefactos-fase2/alternativas-decisiones-fase2-2026-10-27.md`** — inventario completo de las
  tres decisiones abiertas de Fase 2: **21 alternativas** (A1–A5, B1–B8, C1–C4 para el reparto;
  E1–E7 para la cuota; F1–F9 para el reloj), cada una con a favor, en contra y **el vacío
  metodológico**, entendido como la afirmación que la tesis no podría defender si se toma esa vía.
- **D-2.10 se descompone en tres ejes independientes**: qué se iguala entre arquitecturas, cómo se
  distribuye dentro, y por qué mecanismo se consigue. Confundirlos era lo que hacía la decisión
  difícil de contestar.
- **T-227** — declarar `umbral.cpu_requests` en los 17 nodos de `c` y `d` y registrar el tramo CFS
  como constante de entorno del corpus.

### Cambiado

- **D-2.9: propuesta revertida a F5 + F6 (control por fase homóloga + control simétrico), con el
  reloj sin tocar.** Frenar o congelar el reloj aplana el ciclo del corpus de campañas, y como los
  detectores se entrenan sobre un corpus **con** ritmo diario, un modelo que aprendió el ciclo
  marcaría como anómalo todo el tramo plano: no es un inconveniente, **invalida la medición**. Ese
  vacío no estaba identificado cuando se propuso frenar el reloj (0.34.0).
- **D-2.7: propuesta revisada a E4 + E5 + E1.** **E4** declarar `umbral.cpu_requests` en las cuatro
  —el campo **ya existe** y el chart ya lo cablea aparte (`10-malla.yaml:101` y `:108`), así que
  cuesta 17 números y cierra **E-44**—, con lo que reserva y techo dejan de ser el mismo número
  haciendo dos trabajos; **E5** registrar el tramo de 100 ms como constante del corpus, que cierra
  por declaración el vacío de reproducibilidad; **E1** seguir midiendo el ahogo. **E2 (declarar el
  tramo por nodo) queda descartada**: Kubernetes no lo expone por pod y aplicarlo exigiría escribir
  `cpu.max` desde un contenedor privilegiado, cuyo coste es el aislamiento.

### Nota

Fase 2 baja de 48 % a **46 %** por T-227; sin regresiones.

## [0.35.0] - 2026-10-27

### Cambiado

- **D-2.8 cerrada: la línea base de error se reparte entre TODOS los nodos** (RTA del usuario), no
  sobre el cuello declarado. Arrastra a D-2.4 (cerrada por consecuencia: ya no hay «qué nodo»), a
  D-2.5 (replanteada: la `causa_error` pasa a ser una mezcla **medida**, no declarada) y al Bloque 1
  del backlog, que pasa de calibrar 4 cuellos a resolver 25 nodos. La objeción de «punto fijo de 25
  dimensiones» con que se había argumentado en contra **era incorrecta**: declarada la forma del
  reparto, queda un escalar por arquitectura.
- **D-2.6 cerrada** (RTA: al backlog, T-224), con la forma corregida por E-48: lo que se declara es
  un **caudal objetivo en req/s** por arquitectura, no un tamaño de *pool*, y alcanzarlo exige un
  controlador de lazo cerrado.

### Añadido

- **D-2.10 — la forma del reparto**, nueva y bloqueante de T-225. `tasa_e2e = Σ λ_rel(n)·p_n`, luego
  igualar la tasa **por transacción** e igualarla **por nodo** son excluyentes: a 1,25 % e2e, `arq-a`
  necesita `p` = 0,718 % por nodo y `arq-d` 0,180 %, porque los saltos esperados son 1,74 y 6,94.
- **`artefactos-fase2/linea-base-repartida-2026-10-27.md`** — viabilidad de las tres formas sobre
  las cuatro arquitecturas. **`p` uniforme NO es viable en `arq-d`**: `inventory-d` y `order-d` no
  tienen ningún `en_vuelo` que funcione, porque a esa `p` el `E[S]` alcanzable cae por debajo de su
  propio subárbol. `p ∝ dem(n)` es viable en las cuatro, y es la propuesta.
- **T-224** (caudal declarado + controlador del generador), **T-225** (resolver el reparto y añadir
  `--reparto` a `modelo-servicio.py`) y **T-226** (verificar que la cascada no se realimenta con los
  25 nodos en su codo, riesgo que pasa de hipotético a activo).

### Nota

Fase 2 baja de 55 % a **48 %** por crecimiento del denominador: tres tareas nuevas, ninguna
regresión.

## [0.34.0] - 2026-10-25

### Corregido

- **La conversión del reloj simulado estaba mal en D-2.9 por un factor 6,25.** `TIME_ACCELERATION
  = 150` son los *segundos de reloj que dura una hora simulada*, no una razón adimensional: 1 s de
  reloj = 3600/150 = **24 s simulados**, un día simulado cuesta **1 h de reloj**. D-2.9 decía
  «9,6 min por día simulado» y «4–5 días simulados por campaña». Es la misma ambigüedad que
  `validar-campana.py:seg_sim_por_seg_reloj` documenta por haberla cometido. Corregido también el
  rótulo «150×» en Fase 4 §4.5, cuyo número sí era correcto.
- **D-2.9 reescrita con el confusor localizado y la propuesta invertida.** Lo que rompe no es la
  cuota de CPU —el reloj simulado y el periodo CFS son escalas desacopladas, y una hora simulada son
  300 tiempos de relajación de la cola, así que N8 sigue válida dentro de cada fase— sino que el
  **control** de cada campaña ocupa las horas simuladas 0–4,0 y la **meseta** las 6,0–13,6: el
  control negativo no es comparable con el segmento que controla. Y bajar la aceleración durante el
  lote **no alarga las 10,3 h**, porque el perfil de campaña va en `base_tiempo: "reloj"`; eso
  retira el único argumento con el que se había descartado esa opción.
- **El sentido del sesgo del punto de operación estaba invertido.** Con E-48 el neto empuja **por
  debajo** de la banda, no por encima, así que T-214a fija `carga.media` en el **centro** de la
  ventana y la primera pasada se lee como medición. Actualizados el riesgo, T-214a, T-214c y
  `ESTADO-ACTUAL.md §4`.

### Añadido

- **E-48 — el generador es de bucle cerrado, así que `a_n` no es exógena.** Una persona espera la
  respuesta antes de dormir su intervalo (`traffic_generator.py:441-444`), luego su tasa es
  `1/(E[S] + Z)`: subir `carga.media` para calibrar **baja** λ. Firma medida: 0,913 (a) · 0,915 (b)
  · 0,859 (c) · 0,843 (d) req/s con el mismo *pool* declarado, ordenadas inversamente con la
  profundidad. Obliga a que D-2.6 declare un **caudal objetivo en req/s** en vez de un tamaño de
  *pool*, que no es portable entre arquitecturas de distinta profundidad.

## [0.33.0] - 2026-10-25

### Añadido
- **`16-manual-de-formulas.md`** — las once fórmulas del banco (N1–N12) con propósito, términos
  definidos y rango de validez medido: trabajo propio, cuota CFS, sobrecoste de rebanado, tiempo de
  servicio hacia atrás (secuencial y `E[max]` paralelo), propagación de `λ` hacia delante,
  ocupación `M/G/∞`, Erlang-B, plazos anidados, demanda y cuello declarado, factor de pico. Con una
  tabla de límites de validez y las citas (`[Kleinrock-1975]`, `[Detti-2023-uBench]`,
  `[Gunawi-2018]`). Es la referencia de cálculo de Fases 2, 3, 4 y 7 (**T-220**).
- **`artefactos-fase2/validacion-modelo-2026-10-25.md`** — la validación sobre 26 h y los 25 nodos:
  λ y `E[S]` por nodo, el contraste del flujo, el contraste del servicio, `cpu.stat` y la ventana de
  operación de las cuatro arquitecturas.
- **`banco-v2/tools/fase2/modelo-servicio.py`** — las once fórmulas aplicadas a los manifiestos.
  `--cuellos` imprime la propuesta de punto de operación; `--medir` relee ClickHouse.
- **Fase 2 §2.6 — backlog redefinido** en tres bloques: calibrar la línea base (T-214a–d), hacer
  observable lo que el modelo descubrió (T-223 ahogo de cuota instrumentado, T-222 `entrada` desde
  `trafico`, T-205, T-204) y lo que sigue abierto de la fase original (T-209, T-212, T-211).
- **Fase 2 §2.7 — seis decisiones abiertas** con lo que está en juego, las opciones y la propuesta:
  D-2.4 qué nodo lleva la línea base · D-2.5 qué `causa_error` es la línea base · D-2.6 el *pool* de
  personas no declarado (E-41) · D-2.7 la cuota como perilla o como propiedad emergente ·
  D-2.8 cuántos nodos se calibran · D-2.9 aceleración del reloj durante las campañas.
- **E-47** en el registro: la función de servicio tenía dos términos más (rebanado y `E[max]`
  paralelo) y el de cuota había que promediarlo sobre la fase de llegada.

### Corregido
- **El término de cuota del 2026-10-24 era la forma del borde, que es el peor caso** y sobreestima
  hasta +134 % en los nodos cuyo trabajo apenas cruza la cuota —la mayoría del banco—. Sustituida por
  la esperanza sobre la fase de llegada (N3), verificada exacta contra una simulación de la
  contabilidad CFS en 45 pares `(W, q)`. Con los tres arreglos el error del modelo baja del 25 % al
  **7,5 %** sobre 25 nodos, y a **≤ 2 %** en los cuatro cuellos. Actualizadas E-45 y Fase 2 §2.5.
- **La dirección del punto fijo estaba al revés.** Se había escrito que «la primera pasada del
  barrido quedará corta»; es lo contrario: N3 supone cuota entera, así que subestima `E[S]` en el
  punto de operación y la tasa de error medida sale **por encima** de la diseñada. La propuesta
  apunta a la mitad baja de cada ventana.
- **La ventana de operación, rehecha para las cuatro arquitecturas** calibrando el cuello declarado
  por N11 con `en_vuelo = 2`: `catalog-api` 1,24–2,69 · `pricing-api` 2,81–4,87 · `price-c`
  4,74–8,93 · `payment-d` 4,50–8,52. Retirada la conclusión de que `arq-a` necesitaba un cambio de
  topología.
- Tabla de ocupación de §2.5 actualizada a la ventana de 26 h: el umbral está entre 71× y 545× por
  encima de la concurrencia media (antes se decía 38×–1 200× con cifras de otra ventana).

### Cambiado
- **Fase 2 limpiada**: el diagnóstico v1 y el diseño original (`h_i(t)` por Redis, `I(t)` sobre
  `LATENCY_BASE`/`ERROR_RATE`, descriptor con `zone`/`service`/`fault`) archivados en
  `historico/fase2-diseno-original-2026-08-15.md` con la nota de qué cambió y por qué. El fichero
  pasa de 416 a 512 líneas **con tres secciones nuevas**, retirando 105 de contenido obsoleto.
  Reescritas las tablas de riesgos, herramientas, entregables y la Definition of Done, que seguían
  fechadas en 2026-08-21 y decían que «ninguno de los 4 mecanismos existe».
- **Avance de Fase 2: 72 % → 55 %**, sin que nada retroceda: `T-214` era una celda 🟡 y ahora son
  cuatro tareas con checkpoint propio, y aparecieron `T-222` y `T-223`. El denominador creció.

## [0.32.1] - 2026-10-25

### Corregido — el *throttling* del cgroup no había desaparecido (E-45)
- **Fase 2 §2.5**: el término que faltaba en la función de servicio es la **cuota CFS**.
  `umbral.cpu` se traduce en `q = cpu ÷ 10` ms por periodo de 100 ms, y cada frontera que el
  trabajo cruza cuesta `100 − q` ms de reloj: `T(W) = W + (100 − q)·(⌈W/q⌉ − 1)`. Medido en
  `/sys/fs/cgroup/cpu.stat` de los 12 nodos de `a` y `c`: `price-c` **25,1 %** de periodos con la
  cuota agotada, `payments-api` **19,9 %**, con 0,98 y 0,81 ms de espera por ms de CPU. Subir el
  techo de 120m a 400m **redujo** el ahogo de 9,7× a 1,9×; no lo eliminó.
- **El término es discontinuo**, así que `E[S]` no crece proporcional a `carga.media` y la
  aritmética lineal con que se calcularon las cargas objetivo de T-214 queda invalidada. Rehecha
  con `T(W)` y Erlang-B, **el cuello útil de `arq-a` es `catalog-api`** (`en_vuelo` 2, carga
  1,4–4,0), el que la fórmula declarada ya señalaba: desaparece la decisión pendiente de tocar la
  topología de A, y el vector de complejidad se queda quieto.

### Añadido
- **E-45** (cuota CFS no declarada, dominante en los cuellos) y **E-46** (el rol `entrada` se
  deriva del grafo y no de `trafico`: `arq-a` tiene **tres** puertas de entrada y un modelo de una
  sola se equivoca 11 % y 36 %) en `15-registro-abierto.md §2.1`.
- **Dos diagramas en el documento publicado** (`GstnZUUXkW2hrYpyZxkxQK`): la función de servicio de
  un nodo, etapa por etapa con `payments-api` y `price-c` como casos medidos, y la función de una
  arquitectura sobre `arq-a` y `arq-c` — λ hacia delante por `λ = (I − Pᵗ)⁻¹ a`, `E[S]` hacia atrás
  en orden topológico inverso. Validación: en `arq-c` las **ocho** λ medidas coinciden con el grafo
  con menos del **1 %** de error, y el `E[S]` de `front-c` solo cuadra con la regla del máximo, con
  lo que `fanout: paralelo` queda comprobado como implementado y no solo anunciado.

## [0.32.0] - 2026-10-24

### Añadido — la causa del error de línea base 0, medida
- **Fase 2 §2.5 nueva**: el motor de comportamiento descrito contra el código, sus seis mecanismos y
  los contadores reales (**1 158 329 peticiones, 0 de *shedding*, 0 de plazo, 8 de dependencia**).
  La ocupación en vuelo es `L = λ·E[S]` = 0,0011–0,132 contra umbrales de 5–42: `P(shed)` entre
  5,9·10⁻¹¹ y ~10⁻⁴⁰. **Ningún nodo del banco pasa del 2,5 % de su `umbral.cpu`** (`kubectl top`).
  Con la ventana de `L` por umbral entero, el plazo anidado y el ciclo diario (4,4–5,1×), queda
  calculado el punto de operación: umbral 2 y `carga.media` 12,0 / 3,7 / 6,3 / 5,6, que mete en
  banda a tres de las cuatro. `arq-a` queda en el borde **por topología, no por calibración**.
- **Fase 4 §4.4 reescrita**: configuración y propósito de las 68 campañas — dos eventos por fichero,
  los tres perfiles temporales, los 17 mecanismos con actuador, rol e intensidad relativa, los tres
  actuadores, los falsadores, el mapa de roles por arquitectura y el estado 1 de 68.
- **E-40** la prosa de `arq-a.json` documenta la calibración que funcionaba (`carga` 6,0, techo
  120m) y su propio bloque de datos declara otra (5,0 y 400m) · **E-41** el generador reparte su
  *pool* entre las arquitecturas desplegadas, así que desplegar `c` y `d` cambió el punto de
  operación de `a` y `b` sin tocar un parámetro suyo · **E-43** «cuello» significa dos cosas
  distintas en el banco · **E-44** `cpu_requests` solo está declarado en `a` y `b`.

### Corregido
- **D-K cerrada en el plan**: la GPU se resolvió el 2026-10-04 y Fase 7 llevaba 20 días diciendo que
  «aún no está conectada». Revalidada: RTX 3060, 12 288 MiB, driver 595.99.02, libre.
- **Fase 4 pasa de 19 a 22 %**: se retiran del *checklist* tres ítems genéricos («implementar L1 /
  L2 / L3») que enumeraban los mismos fallos ya contados uno por uno en §4.2 y §4.4, duplicando el
  denominador del avance.
- **H6 ✅ superado** y **H5 🟡 1 de 2** en el cronograma, que seguían en «2 de 3 el 2026-08-31».
- **Fase 3**: aviso de obsolescencia en su «Diagnóstico actual» (describía Docker Compose y
  `zone-deploy`), `PISO_GLOBAL` marcado como caducado (incluía Trino, Hive y NameNode) y su
  *Definition of Done* corregido de «3 arquitecturas … verificables en Trino» a cuatro y
  `banco.trazas`.
- **Trino y OpenSearch** eliminados de todo texto **vigente** de las fases 2, 4, 6 y 8; las
  menciones que quedan están marcadas como históricas o retiradas.
- **ESTADO-ACTUAL.md**: la columna «cuello» nombraba el nodo de techo de CPU más bajo, que no es ni
  la definición que usan las campañas ni el nodo que más consume. Corregida y declarada. Se quitó
  la crónica de los porcentajes (va al changelog) y la duplicación entre §2 y D-I.

### Limpieza de contexto
- **Fase 2** de 368 a 395 líneas **con §2.5 nueva**: §2.4b (descriptor de campaña, implementado) y
  §2.0b (duplicación, cerrada con la premisa anulada) archivadas tras resumen con enlace, y la celda
  de T-214 reducida de 3 644 a 672 caracteres.
- **Fase 4** de 364 a 431 líneas **con §4.4 reescrita**: T-215, T-216 y T-219 compactadas, su
  bitácora archivada.
- **Fase 6** de 155 a 152: las cuatro capas de corrección del «Diagnóstico actual» fundidas en una.
- **Fase 7** de 229 a 225: tres notas de cabecera apiladas fundidas en una, sin las dos
  afirmaciones que dejaron de ser ciertas («el banco está congelado», «dos arquitecturas»).
- Cinco ficheros nuevos en `historico/`. **0 enlaces internos roto.**

## [0.31.0] - 2026-10-24

### Corregido — el plan iba por detrás del banco
- **T-024 (Fase 3)** pasa de ⬜ a 🟡. Hay `arq-c` y `arq-d` desplegadas desde el 2026-10-05 y
  verificadas, **pero no son las que la tarea especificaba**: ninguna usa `async-queue`,
  `stateful-service` ni réplicas. La complejidad creció por topología, no por asincronía.
- **T-025** pasa a ✅: las cuatro coexisten (40 pods), **H6 superado**. Se anota el sobrecompromiso
  de `limits.cpu` (1,91×) que la tarea original no contemplaba.
- **T-014** pasa a 🟡: recursos rederividos de medición el 2026-10-05 (chart) y el 2026-10-11
  (ClickHouse 20m→150m, Grafana 10m→50m), pero **bajo carga normal, no de campaña**, que es lo que
  la tarea pide.
- **Fase 6**: el mecanismo de anotaciones automáticas pasa a ✅ (verificado contra la API de
  Grafana); la prueba de punta a punta queda en **1 de 2 tipos de fallo**, no 0.
- **Fase 4**: T-215 y T-216 remedidos. Byzantine ✅ desplegado en `generic-app:2.2`; Chaos Mesh
  sigue en **0 experimentos 54 días después** de instalarse.
- **T-220 añadida**: piloto de extremo a extremo del ejecutor, con los tres defectos que atrapó.
- **E-16, E-24, E-33, E-34 remedidos** contra el corpus de hoy. E-24 cambia de inquilino
  (`llama-server` → `open-webui`); E-33 pierde su premisa (`consumer-test` ya no existe).
- **D-I corregida contra medición**: el aislamiento no es total sino **parcial por dimensión**, y
  lo compartido (generador, reloj, gateway) es deliberado, no una concesión.

### Añadido
- **E-37** conjunto de campañas caducado sin aviso · **E-38** el evaluador informaba mal su propio
  veredicto · **E-39** `consumer-test` encendido en dos zonas de cuatro, con ciclo de OOM.
- Cuatro lecciones en `ESTADO-ACTUAL.md §8`: releer la perilla tras escribirla; un artefacto
  generado caduca en silencio; una bandera «de la primera vez» no es global; un piloto antes de un
  lote.

### Cambiado — higiene del contexto
- `CHANGELOG.md`: versiones **0.1.0 a 0.17.0** (banco v1 y su migración) archivadas en
  `historico/`. El fichero pasa de 1 073 a 444 líneas (96 K → 32 K).
- `14-evaluacion-por-fase.md`: era una evaluación fechada contra la versión 0.21.0. Archivada en
  `historico/evaluacion-por-fase-2026-09-26.md`; queda un enlace vivo con el mapa de dónde está hoy
  cada cosa que daba.
- `ESTADO-ACTUAL.md` **reescrito** (262 → 165 líneas) con el estado verificado el 2026-10-24.

## [0.30.0] - 2026-10-05

### Añadido
- **`arq-c.json` y `arq-d.json`**, escritas y validadas sin desplegar. C añade **convergencia múltiple
  con ramas asimétricas** (el grafo informa: debería favorecer a GDN); D añade **acoplamiento por
  estado compartido entre servicios que nunca se llaman** (el grafo de llamadas es insuficiente:
  debería perjudicarlo). Así la hipótesis «la estructura aporta» queda falsable en los dos sentidos.
  Vectores: C (9, 10, prof. 4, saltos 6,01) y D (10, 13, prof. 5, saltos 7,08) **dominan** a A y B.
- **Regla de plazos derivados**, nueva: `deadline(v) = max(4 × servicio(v), timeout mayor × 1,25, 150)`
  con `servicio(v) = 25 ms de red + propio(v) + Σ p·servicio(w)`. Los 25 ms no son inventados:
  `auth-api` tiene propio 10 ms y p99 medido 47 ms. Resultado: k entre 3,9 y 11 en C y D, frente al
  **k = 93** de `pricing` en `arq-b`, que es la razón por la que opera al 76 % y da cero error.
- **T-219 ✅ `tools/campanas/evaluar-alineacion.py`** y **68 campañas** (17 × 4) generadas con
  `generar-campanas.py`. Veredicto: cobertura completa, intensidades comparables (≤ 1,33×),
  **0 desalineaciones evitables**. Las 3 campañas anteriores se archivan: sus parámetros absolutos no
  eran comparables entre arquitecturas.
- `banco.salud` + subcomando `banco_metrics.py salud` (T-205).
- 4 columnas de *ground truth* en `banco.campanas`: `rol_objetivo`, `intensidad_final`, `convergio`,
  `fase_ciclo`.
- `[Detti-2023-uBench]` en el espacio de citas.

### Corregido
- **Retractadas las conclusiones de los barridos del 10-04.** Enviaban al actuador
  `{"perilla": valor}` cuando T-216 espera `{"cambios":[{"perilla":…,"valor":…}]}`; el actuador
  contestaba `{"aplicados":0}` y el script mandaba su respuesta a `/dev/null`. **Midieron la
  configuración sin tocar.** El actuador y el ejecutor estaban bien. Tercera aparición de esta clase de
  defecto (E-19, E-27): todo barrido relee ahora la perilla y aborta si no cambió.
- `banco-metrics budget` no ve k3s: reporta «1 contenedor» y «zonas que caben: 0». Presupuesto real
  calculado a mano: **12 621 Mi libres de `requests`**, ~1 280 Mi por arquitectura → **caben nueve más**.
  La objeción de capacidad de Fase 7 §3.5 queda disuelta.

### Hallazgo que se declara, no se arregla
- 8 de los 17 mecanismos apuntan a nodos de papel **estructuralmente distinto**: `arq-b` tiene una sola
  hoja (que además converge) y `arq-a` es una cadena pura (su entrada no diverge). Igualarlo exigiría
  borrar la diferencia entre arquitecturas, que es lo que el eje de complejidad mide.

## [0.29.0] - 2026-10-04 (segunda parte)

### Cerrado
- **E-35 ✅ corregido y desplegado (frontera `2026-10-04 03:01:00`).** Eran **dos** causas: Envoy sin
  fracción de segundo **y** `parseDateTimeBestEffort`, que devuelve `DateTime` y habría truncado los
  ms igual. Transición medida: 02:57 100 % sin ms → 03:00 23 % → **03:01 0 %**. El orden causal de la
  cascada ya es reconstruible.
- **Piso mínimo de complejidad definido.** Toda arquitectura: ≥1 `entrada`, ≥1 `cuello` saturable,
  ≥1 `hoja`, profundidad ≥3 y **ambas políticas de propagación**. `arq-a/catalog-api` pasa a
  `parcial`, lo que **cierra el confusor** de que `parcial` solo existiera en `arq-b`.
  `con-estado`, `convergencia` y `divergencia` quedan **fuera por diseño**: son lo que distingue una
  arquitectura de otra. Dejar `con-estado` fuera salió gratis — la presión de memoria ya es
  inyectable en cualquier nodo.

### Añadido
- **Catálogo inicial de 19 fallos** (Fase 4 §4), cerrado por el usuario: 6 ya conseguidos, 9 de Chaos
  Mesh y 4 de actuador/código. **17 de los 19 no requieren escribir código de aplicación.**
- **Lista de comprobación dirigida de los 9 de Chaos Mesh**, cada uno con su **falsador** — qué
  observación significaría que el CRD se aplicó pero el fallo no ocurrió. Dos hallazgos al
  escribirla: *vecino-ruidoso* es el más probable que falle (el host va al 21 % y puede no haber
  escasez que disputar), y *desfase-reloj* **solo es detectable desde E-35**.
- **T-219 — evaluador de alineación de campañas**, mitigación de R-6.
- **R-6:** las campañas quedan atadas a cada arquitectura por decisión explícita del usuario (no se
  construye resolutor de roles). El riesgo mayor no es el objetivo sino **la intensidad**.
- **Sección 13 de `verificar-e2e.sh`:** 4 invariantes del régimen nuevo, todas en verde.
- Vocabulario de campañas ampliado a **17 mecanismos y 21 perillas**, con `MECANISMOS_PENDIENTES`
  que avisa cuando una campaña declara algo que el ejecutor todavía no sabe emitir.

### Nota
- Fase 4 baja de 20 % a 10 %: el catálogo hizo visible trabajo que no estaba contabilizado. El
  denominador creció de 10 a 20 tareas; no se perdió avance.

## [0.28.0] - 2026-10-04

Reactivación del banco tras un apagón del host. Verificado contra el clúster, no inferido.

### Cerrado
- **E-17 ✅ — la purga se ejecutó.** El corpus arranca en el corte `2026-09-26 03:05`: 3,64 M filas,
  206 MiB, un único régimen y ninguna frontera de esquema. `banco.series` y `banco.datasets` quedaron
  vacías, como estaba previsto.
- **D-K ✅ — la GPU funciona.** `nvidia-smi` responde: driver 595.91.07, CUDA 13.2, RTX 3060 de
  12 288 MiB al 0 %. El reinicio del host resolvió el desajuste driver/librerías, así que las
  estimaciones de entrenamiento de Fase 7 ya se pueden validar empíricamente.

### Nuevo
- **Hueco de disponibilidad en el corpus: 2026-09-28 23:24 → 2026-10-01 19:54 UTC (68,5 h)**, por el
  apagón. No es frontera de esquema —mismo instrumento a ambos lados— pero **ningún dataset de Fase 5
  debe cruzarlo**: una ventana a caballo del hueco no es una ventana de bajo tráfico, es una ventana
  sin sistema. Tramos limpios: 09-26 → 09-28 y 10-01 19:54 → hoy.

### Verificado
- `verificar-e2e.sh`: **72 OK / 1 fallo**. El fallo —«Fase 5 datasets catalogados: 0»— es la
  consecuencia esperada de la purga, no una regresión: la comprobación supone que existen datasets.
- Pods: todos `Running`, nodo `Ready`, k3s arrancó solo. Tráfico en las dos arquitecturas, reloj
  simulado sincronizado y escribiendo cada 5 s. Host limpio de coinquilinos; nodo al 15 % de CPU y
  62 % de memoria.
- La línea base sigue **sin error** (0,04 % en arq-a, 0,001 % en arq-b sobre 24 h) contra la banda
  0,5–2 % de D-2.3: **T-214 sigue abierta**, como se sabía.

## [0.27.0] - 2026-09-26 (séptima parte)

Cambio de enfoque pedido por el usuario: de diseñar la Fase 7 completa a **fijar la base metodológica
mínima para retomar las Fases 2 y 4**.

### Añadido
- **Respuesta propuesta para P-11…P-17**, con lo que las 17 quedan respondidas (4 marcadas ☑).
  Aportes de esas siete: el **piso de cuantización** del tiempo de detección (no se detecta más rápido
  que un *stride*) con dos orígenes distintos —orden y efecto—; la **ROPE anclada a la dispersión entre
  semillas** en vez de fijada a dedo; y la estratificación de instancias por fase del ciclo.
- **Artefacto visual** «Del manifiesto al dataset» (<https://claude.ai/artifact/EZGCtMt4ZkbDZ1BFQqTC2Y>),
  con cinco diagramas: bloque y rango, parametrización de `arq-a` con sus valores reales, la cadena de
  siete etapas de la que salen los sintéticos, ventana/stride con el piso de detección, y las tres
  granularidades sobre una misma transacción. Incluye las 20 estadísticas por familia y la tabla de
  adecuación de muestreo por fase del ciclo.
- **`ESTADO-ACTUAL.md §1` reescrito** como «lo mínimo para retomar Fases 2 y 4»: cuatro bloqueantes
  (banda objetivo declarada y derivada · E-35 · campañas por rol declarado · catálogo de fallos e
  instancias) y la lista explícita de lo que **no** bloquea.

### Limpieza de información superada
- `marco-comparativo-arquitecturas-2026-09-26.md`: aviso de **alcance reducido** en cabecera; **§5.1
  («gemelo de comportamiento») marcado RETIRADO** y **§6 («tres bases comparativas») marcado RESUELTA
  — ninguna de las tres**, porque su premisa (comparar puntajes entre arquitecturas) era falsa. Dos de
  las cinco preguntas de su §9 tachadas como resueltas. Queda vigente lo que sigue valiendo: la
  evidencia medida, el inventario de parámetros fuera del vector y las amenazas a la validez.
- Retirada la propuesta de `arq-b` como «réplica», que contradecía la decisión de mantener 4
  arquitecturas.

## [0.26.0] - 2026-09-26 (sexta parte)

### Cambiado
- **Nomenclatura: se retira la metáfora «escalera / peldaño»** en favor del vocabulario estándar de
  diseño experimental — **«niveles del factor complejidad»** y **«nivel»**. Aplicado en el artefacto
  de diseño, `ESTADO-ACTUAL.md`, `08-fase7`, el README y este changelog. En P-7 se renombró la
  columna «nivel» a «categoría» para evitar la colisión con el nuevo sentido del término.

### Añadido
- **§0 Glosario** en `diseno-experimental-comparacion-modelos-2026-09-26.md`: factor, nivel,
  tratamiento, bloque, celda, covariable, coordenada, separabilidad, dominancia,
  pseudo-replicación, rango, OFAT y ROPE.
- **§0.1, ejemplo numérico** de niveles «un factor por nivel» sobre `arq-a`: `N1` cambia solo las
  probabilidades (el nivel más barato: manifiesto y nada más, pero exige recalibrar) y `N2` cambia
  solo la forma (cadena→estrella con probabilidades 0,4 / 0,2 / 0,16, que son las **acumuladas** de
  la cadena, de modo que \|V\|, \|E\|, `saltos_esperados` **y la carga por nodo** quedan idénticos
  y solo cambia la forma). Se recomienda `N2` antes que `N1`.
- **Respuesta propuesta para P-1…P-10**, marcada explícitamente como propuesta no confirmada, con
  cuatro señaladas ☑ como no cerrables sin desarrollarlas antes: P-4, P-5, P-6 y P-10.
- **§8.1** reescrita como tabla de estado, más las dos consecuencias operativas que se desprenden de
  las respuestas propuestas: guardar los *scores* crudos por ventana (P-6) y los errores de
  reconstrucción por ventana (P-8), sin lo cual ninguna métrica ni función de puntuación se puede
  recalcular después.

### Hallazgo
- **La proporción *stateful* no es una coordenada limpiamente variable con el motor actual** (P-3):
  un nodo `cache` **no declara `carga` ni `umbral`** —verificado en `arq-b.json`, donde
  `catalogo-cache` los tiene vacíos—, así que sustituir un servicio por un `cache` cambia a la vez el
  tipo de nodo y todo su perfil de comportamiento, arrastrando el punto de operación. Queda declarada
  **no separable**.

## [0.25.0] - 2026-09-26 (quinta parte)

El usuario confirma **4 arquitecturas** —`arq-b` no se retira— y pide que cada pregunta abierta venga
con conceptos y anotaciones suficientes para decidirla. El estimado de experimentos frente a las
limitaciones del entorno queda **aplazado y declarado no bloqueante**.

### Corregido
- **D-D vuelve a 4 arquitecturas.** El paso intermedio de la sesión anterior («2 por ahora») queda
  superado, y con él las ediciones que lo propagaron: D-D en `15-registro-abierto.md`, B1 en
  `12-preguntas-de-orientacion.md`, el OE3 del README y la tabla de `ESTADO-ACTUAL.md`.
- La objeción que motivó aquel recorte —con pocos puntos nada es atribuible— **no se resuelve
  reduciendo arquitecturas sino cambiando la unidad de agregación**: los puntajes absolutos entre
  arquitecturas no son comparables, los **rangos dentro de cada bloque** sí. Cada arquitectura es un
  bloque; se retira la propuesta de `arq-b` como «réplica».

### Añadido
- `diseno-experimental-comparacion-modelos-2026-09-26.md` §5, **cómo conviven 4 arquitecturas con no
  comparar el mismo modelo entre ellas**, con la tabla de qué preguntas el diseño puede responder y
  cuál queda descartada.
- **§8 reescrita: las 17 preguntas pasan a P-1…P-17**, cada una con qué está en juego, los conceptos
  necesarios, opciones con su consecuencia, recomendación, reversibilidad y marcas `RTA:` /
  `PROFUNDIZAR:`. Conceptos nuevos introducidos: OFAT frente a factorial, orden parcial por
  dominancia como alternativa a ponderar un índice, pseudo-replicación, ROPE, piso de cuantización
  del tiempo de detección, y la línea base univariante como **hipótesis nula de la tesis**.
- §8.1, tabla de qué se puede decidir sin medir nada (11 de 17) y las tres cuya postergación sale
  más caro: P-10, P-14 y P-15.
- Dos citas más en `01-marco-conceptual-y-citas.md §G`, verificadas contra fuente primaria:
  `[Tatbul-2018-RangePR]` y `[Paparrizos-2022-VUS]`.

### Señalado
- **El paralelismo de captura no es gratis.** La CPU es compartida y sin `limits.cpu`, así que dos
  capturas simultáneas se interfieren y la interferencia entra en el corpus — misma clase de problema
  que E-36, con el banco como contaminante de sí mismo. P-17 propone medirla una vez; es el dato que
  falta para que el estimado aplazado sea real y no nominal.
- **Trampa de partición propia de este banco:** si el entrenamiento no contiene semanas simuladas
  completas, el modelo no aprende la curva de fin de semana y marcará todos los fines de semana como
  anómalos (P-10).

## [0.24.0] - 2026-09-26 (cuarta parte)

El usuario fija el diseño experimental: **los 4 modelos se comparan sobre una misma arquitectura y
una misma configuración de ventana y complejidad**; no se compara el mismo modelo entre
arquitecturas distintas. El vector de complejidad pasa a variable descriptiva y, refinado, a
variable paramétrica **dentro de una misma familia de arquitectura**.

### Añadido
- `artefactos-fase7/diseno-experimental-comparacion-modelos-2026-09-26.md`, **base metodológica
  vigente de la Fase 7**: el diseño por bloques (configuración = bloque, modelo = tratamiento), la
  advertencia de **pseudo-replicación** (el tamaño muestral es el número de bloques, no de
  ventanas), tres alternativas de **niveles del factor complejidad** con el problema de colinealidad entre
  coordenadas del vector, el papel de `arq-b` como **réplica** y no como punto de comparación, el
  **costo de captura** en horas de reloj, siete decisiones de protocolo pendientes, 17 preguntas
  abiertas y 6 sugerencias.
- Seis citas nuevas en `01-marco-conceptual-y-citas.md §G`, verificadas por búsqueda contra fuente
  primaria el 2026-09-26 y marcadas ⚠️ *candidatas* hasta confirmar DOI: `[Demsar-2006]`,
  `[Benavoli-2017]`, `[Audibert-2022-DoDNN]`, `[Schmidl-2022-Eval]`, `[Wenig-2022-TimeEval]`,
  `[Garg-2021-Eval]`.

### Cambiado
- **El congelamiento pasa de total a parcial.** Se liberan T-214, E-35 y las campañas como prueba
  de mecanismo; siguen bloqueadas las configuraciones de complejidad nuevas y toda captura
  definitiva.
- `marco-comparativo-arquitecturas-2026-09-26.md` **reduce su alcance**: su inventario de los diez
  parámetros fuera del vector deja de ser una amenaza entre arquitecturas y pasa a ser la lista de
  lo que debe mantenerse idéntico **entre niveles** de los niveles del factor complejidad.

### Señalado como carencia
- **No hay líneas base no profundas en el diseño.** `[Audibert-2022-DoDNN]` las vuelve obligatorias:
  sin ellas, comparar cuatro modelos profundos entre sí no distingue «los cuatro son buenos» de «el
  problema es fácil». Es la carencia de mayor impacto y menor costo del diseño actual.

## [0.23.0] - 2026-09-26 (tercera parte)

Sesión de cierre de decisiones. Termina con el **banco congelado** a petición del usuario: no se
aplican cambios de manifiesto, esquema ni calibración hasta validar la base comparativa entre
arquitecturas.

### Añadido
- `artefactos-fase7/marco-comparativo-arquitecturas-2026-09-26.md`, **base metodológica de la
  Fase 7** y pendiente de validación. Establece con medición que el vector de complejidad no
  captura las diferencias entre `arq-a` y `arq-b`, inventaría los diez parámetros del manifiesto
  que quedan fuera de él, propone separar la caracterización en **vector estructural + vector de
  comportamiento**, plantea el **gemelo de comportamiento** como vía barata a un tercer punto, y
  deja abiertas las tres bases comparativas posibles y cinco preguntas.
- **R-5** (`15-registro-abierto.md`): los mecanismos de Fase 2 y 4 deben definirse sobre el **rol
  declarado** del nodo, no sobre su nombre ni su posición. Planteado por el usuario. Mordisco ya
  presente: las tres campañas escritas nombran servicios literales.
- **E-35**: la resolución temporal del corpus es de **1 segundo**, no de 1 ms (`%START_TIME%` sin
  fracción). El orden causal de los saltos de una transacción no es reconstruible.
- **E-36**: una calibración medida sin control del host no mide el banco. El ajuste vigente de
  `payments-api` se derivó de una medición tomada con `llama-server` al 89 % de CPU.

### Decidido
- **D-H cerrada:** *fail-slow* entra con **los dos mecanismos** como fallos distintos, y ambos se
  corren en todas las arquitecturas. Se añade la obligación de medir la **fuga de `StressChaos`**
  hacia la otra arquitectura, porque `limits.cpu` no está fijado.
- **D-D revisada: 2 arquitecturas** por ahora; C y D salen de la ruta crítica. Resuelve la
  inconsistencia entre D-D (4), B1 (3) y el OE3 del README (4).
- **A1 resuelta por medición:** `id_consumer` e `id_transaccion` ya cubren lo que pedía;
  `id_correlation` se aplaza al *retry storm*, y en su lugar se arreglará E-35.
- **D-E replanteada:** se declarará en el manifiesto, pero como **un solo escalar**
  `heterogeneidad_endpoint` con el mismo valor en todas las arquitecturas, para no crear un
  confusor. Congelada hasta resolver la base comparativa.

### Medido
- Línea base **sin error**: 0,012 % en el pico laborable con el host limpio, contra la banda
  0,5–2 % de D-2.3. **T-214 se reabre**, ahora en dirección contraria. **E-21 confirmado cerrado**
  (0 abortadas).

### Pendiente y anotado
- Reescritura de **T-038** (criterio condicionado a la fase del ciclo) y de **T-037**
  (`VariabilidadLineaBase` en el perfil versionado): aplazadas para no pre-empeñar la decisión
  abierta, porque ambas tocan `densidad_muestral`.

## [0.22.0] - 2026-09-26 (segunda parte)

### Añadido
- `banco-v2/k8s/scripts/purgar-corpus.sh`: purga auditable del corpus anterior a un instante de
  corte (particiones enteras primero, mutación solo en el día del corte, y vaciado de
  `banco.series`/`banco.datasets`, que derivaban de él). No toca `banco.reloj` ni `banco.campanas`.
- Fase 2: **T-217** (variabilidad declarada de la línea base) y **T-218** (reloj consultable y
  continuo) entran al checklist como tareas cerradas — reconocen trabajo ya entregado que no estaba
  contabilizado.

### Cambiado — recálculo del avance (2026-09-26)
- **El avance deja de estimarse a mano:** `docs/plan-trabajo/contar-avance.py` lo deriva de los
  checklists (✅ = 1, 🟡 = ½, sobre tareas vigentes). Nació de una discrepancia real: el recuento
  manual del 26 excluía las `T-DUP` de Fase 2 y daba por parciales tres tareas de Fase 3 que su
  checklist marcaba abiertas.
- Resultado: F1 100 % · **F2 69 %** · **F3 64 %** · **F4 20 %** · F5 54 % · **F6 65 %** · F7 0 % ·
  F8 0 %. T-019 cerrada; T-217 y T-218 añadidas como cerradas; T-215/T-216 a medias; T-K1, T-021 y
  T-026 corregidas a medias con su evidencia; el tablero 6.5 entra al checklist de Fase 6.
- `14-evaluacion-por-fase.md` §1 recalculado y §1.1 nueva con la evidencia del 26.

### Limpieza de contexto
- `ESTADO-ACTUAL.md`: fuera la sección histórica §2b (vivía en su artefacto fechado y contradecía la
  regla «se reescribe, no crece»); el bloque de fronteras pasa a explicar la purga.
- Avisos en los artefactos cuyo corpus desaparece con la purga (revalidación del 09-15, inventario de
  series) y en el T-038 de Fase 5. El artefacto del 09-15 pasa de «construido sin desplegar» a
  «desplegado y verificado».
- Sincronizados: T-019 ✅, T-215/T-216 🟡 desplegado, E-17 🟡 (se cierra con la purga), E-22, E-25,
  E-30 y E-32 ✅, E-34 nuevo. Contadores de `verificar-e2e.sh` (49/63 → 73) en README y ESTADO.
- Entorno: eliminados los `__pycache__` del repositorio.

### Pendiente
- **Ejecutar la purga** (el clasificador de permisos bloqueó el borrado masivo desde la sesión).
- Medir el pico laborable de `payments-api` con el host limpio.

## [0.21.0] - 2026-09-26

### Verificado — el despliegue 2.1 cumple los cuatro puntos
- Desplegado por el usuario a las **03:04–03:05 UTC** (tercera frontera del corpus). `verificar-e2e.sh`:
  **73 comprobaciones, 0 fallos**; la sección 12 pasa 10/10.
- **Aislamiento (E-32, T-019 ✅):** 4 `NetworkPolicy` + `ResourceQuota` en las dos arquitecturas;
  cruce `a→b` y `b→a` **bloqueado**, tráfico interno y cableado a ClickHouse intactos.
- **Línea base variable (E-22, E-25 ✅):** `banco.reloj` registra las dos arquitecturas cada 5 s;
  `m_efectivo/m_curva` entre 0,855 y 1,141; correlación reloj ↔ llegadas **0,84**; **0 minutos sin
  tráfico** en ninguna arquitectura; el reloj simulado **siguió siendo continuo** tras el reinicio.
- **T-216:** actuador vivo en `127.0.0.1:8082`, no expuesto en 8080 ni 8081; aplicar, restaurar y
  rechazar (`umbral.cpu` → 400) probados contra el clúster.
- **Plazos anidados:** las 7 aristas desplegadas cumplen deadline(destino) < timeout < deadline(origen);
  `payments-api` con carga 5,0 y `en_vuelo` 5. **0 filas `status 0`** desde el despliegue (494 el día
  anterior), pendiente de confirmar en el primer pico laborable.
- **E-30:** `banco-metrics` en modo k3s mide los 39 contenedores y detecta el coinquilino del host.

### Corregido
- **E-34 (nuevo):** con 13,6 M de filas, tres invariantes de `verificar-e2e.sh` que agrupaban por
  `id_transaccion` sobre el corpus entero superaban `max_memory_usage` (900 Mi) y se rechazaban. Se
  acotan a `VENTANA_CICLO`; son invariantes estructurales, así que se verifican igual.
- Defecto propio: al añadir la zona al log del generador se rompió el patrón de la comprobación
  «D-C ciclo semanal activo». Corregido.

### Abierto
- **`llama-server` activo durante la validación:** CPU del host al **89 %** con el banco en el 21 %.
  Calibrar o inyectar campañas en estas condiciones mide el host, no el banco (E-24).

## [0.20.0] - 2026-09-15 (tercera parte)

### Añadido
- `00-DICCIONARIO.md`: qué significa cada identificador (T, E, D, R, H, preguntas, G, BITÁCORA §),
  las colisiones de letras (A/B/C/D en cinco sentidos), la organización de secciones y el catálogo
  completo con estados.
- **Aislamiento (E-32):** plantilla `05-aislamiento.yaml` (4 NetworkPolicy + ResourceQuota sin
  `limits.cpu`). Aplicada en `arq-b`; `arq-a` pendiente.
- **Línea base con variabilidad declarada:** `VariabilidadLineaBase` en el generador (ruido suave
  global y por zona, factor diario, días atípicos, ciclo estacional acotado; determinista por semilla).
  Amplitudes elegidas por simulación de 8 semanas: variación semanal 8,3 %, m ≤ 1,22. Pool y tasa
  **por arquitectura** (E-22), `perfil_temporal` opcional por manifiesto (D-B), `RELOJ_ORIGEN` fijo y
  tabla `banco.reloj` (E-25). Imagen `mock-traffic-generator:2.1`.
- **T-216:** actuador de perillas en caliente en `generic-app` (127.0.0.1:8082, fuera de Envoy).
  Imagen `generic-app:2.1`. Probado en local.
- **T-215:** `tools/campanas/ejecutar-campana.py` (ground truth en `banco.campanas`, anotaciones de
  Grafana, restauración garantizada) y tres campañas con control negativo: `c-010` StressChaos,
  `c-011` NetworkChaos, `c-012` rampa nativa. Vocabulario ampliado: `latencia-red`, `perdida-red`.
- **E-30:** `banco-metrics` con modo k3s, detección de coinquilinos y OOM reciente.
- `verificar-e2e.sh` §12: aislamiento y cruce bloqueado, plazos anidados, actuador, `banco.reloj`,
  `banco-metrics`.

### Cambiado
- **Plazos anidados en las 7 aristas de A y B** (deadline(v) < timeout(u→v) < deadline(u)); estaban
  invertidos y eran la causa general de E-21. Aviso en `manifiesto-a-values.py`.
- `payments-api`: carga 6,0 ± 1,5 → **5,0 ± 1,25** (T-214; pendiente de medir en el pico).
- Etiquetas de imagen `2.0` → `2.1` (sin reutilizar etiqueta con código distinto).

### Pendiente del usuario
- Importar imágenes (`sudo`) y desplegar: abre la tercera frontera del corpus. Procedimiento en
  `artefactos-fase2/aislamiento-linea-base-y-campanas-2026-09-15.md §6`.

## [0.19.0] - 2026-09-15 (segunda parte)

### Verificado — las 8 fases contra el banco en ejecución
- `verificar-e2e.sh`: **63 OK, 0 fallos** (03:12 UTC).
- `14-evaluacion-por-fase.md` §1–§2 **reescritos** con evidencia tarea por tarea; la versión del
  2026-09-11 archivada en `historico/14-evaluacion-por-fase-2026-09-11.md`. Avance: F1 100 % · F2 58 % ·
  F3 64 % · **F4 10 %** (baja: T-210 no es de Fase 4) · F5 58 % · F6 65 % · F7 0 % · F8 0 %.
- Datasets de verificación `verif-20260915-a-A-W300` y `verif-20260915-b-B-W300` (una semana simulada,
  corpus limpio): el job funciona (1–2 s); T-038 se cumple en fase activa laborable.

### Cambiado — checklists sincronizados con lo verificado
- T-213 ✅ (estaba ⬜); T-206/T-207 ⛔ retiradas por D-A; T-214 con la medida del pico
  (`payments-api` 5,01 %, `pricing-api` 2,15 %: fuera de banda); T-019 verificado en falso; versionado de
  datasets (Fase 5) y de tableros (Fase 6) ✅.

### Añadido — errores conocidos
- **E-30** `banco-metrics` mide el v1, no k3s · **E-31** granularidad B con rutas 404 como entidades ·
  **E-32** sin aislamiento de red ni cuotas entre arquitecturas (la prueba dejó 1 fila identificada en
  `arq-b`, no borrada) · **E-33** `capacidad.py` con premisas retiradas.

### Decisión del usuario
- No se reinicia el host por ahora: Fase 7 queda bloqueada también por la GPU.

## [0.18.0] - 2026-09-15

### Añadido — revalidación del corpus tras el fin de semana
- `artefactos-fase2/revalidacion-corpus-2026-09-15.md`: reloj simulado reconstruido por fila y
  contrastado con la curva (R² 0,96–0,97; picos a 12 h y 17–18 h sim). **Se cumplen los tiempos
  simulados.** El error se concentra en el pico laborable: 0 en el 100 % de las horas nocturnas y
  en el 99,6 % de las de fin de semana; 3 de 8 servicios nunca producen error.
- Diagnóstico de la uniformidad: λ(t) determinista y periódica (variación semanal 0,66 %), sin
  eventos, sin campañas. Recomendación: **variabilidad declarada de la línea base antes de Chaos
  Mesh**, que por sí solo daría anomalías triviales `[Wu-2021-Benchmark]`.

### Añadido — series temporales y consulta dinámica
- `artefactos-fase5/inventario-series-temporales.md`: las 20 columnas con su origen en Envoy/MV, el
  algoritmo de ventaneo, el catálogo con advertencias medidas, los 10 datasets existentes (todos
  exploratorios) y la evaluación de cinco formas de consulta dinámica.
- **Tablero 6.5 · Explorador de estadísticos** (`generar-paneles.py`, uid `banco-6-5-explorador`):
  ventana W y solape como variables, estadísticos del catálogo con la misma expresión SQL que
  `ventanear.py`, granularidad A/B/C, panel repetido por estadístico y comparación con el día o la
  semana simulada anterior. Verificado por `/api/ds/query`: 20/20 estadísticos, 0 errores.
- `catalogo.py`: estadístico `tasa_abortada` (E-21). El catálogo pasa de 19 a 20.

### Añadido — errores conocidos
- E-21 (timeout de arista invisible como error), E-22 (alternancia nocturna del tráfico), E-23
  (multiplicador ≈ m²), E-24 (coinquilino `llama-server`), E-25 (reloj simulado no consultable),
  E-26 (ventanas vacías no emitidas), E-27 (convenio de `format` del plugin), E-28 (`exportar.py`
  inexistente), E-29 (uid de tablero provisionado, resuelto). Mejora 14 en el registro.

### Cambiado — limpieza de contexto
- `ESTADO-ACTUAL.md` **reescrito** (1 794 → ~200 líneas) con solo el estado vigente y verificado. La
  versión anterior se archivó textualmente en
  `historico/ESTADO-ACTUAL-bitacora-2026-08-21-a-2026-09-11.md`; las referencias a sus secciones en
  todo el plan pasan a `BITÁCORA §N` para que no queden rotas.
- `README.md` del plan **reescrito** como índice; el diagnóstico del banco v1 y las rondas de
  decisión del 2026-08-21 archivadas en `historico/README-plan-v0.11-…`.
- Avisos de obsolescencia en los «Diagnóstico actual» de Fases 2, 4 y 6, en Fase 7 §3.5 (E-15) y
  nota de aceleración 150 en T-041 de Fase 5. Fase 6 documenta el tablero 6.5.
- E-11 cerrado; E-13 y E-15 parcialmente.

### Entorno
- La **RTX 3060 está conectada**; `nvidia-smi` falla por desajuste módulo 595.84 / librerías 595.91 —
  requiere reiniciar el host. `k3s-agent.service` confirmado deshabilitado.

## Versiones 0.1.0 a 0.17.0 — archivadas

Las 17 primeras versiones (2026-08-15 a 2026-09-11) cubren el **banco v1** y su migración a
`banco-v2`. Se archivaron el 2026-10-24 en
`historico/CHANGELOG-0.1.0-a-0.17.0-2026-08-15-a-2026-09-11.md` para que este fichero siga siendo
legible de una sentada. Nada de ese tramo describe el banco actual.

## [X.Y.Z] - AAAA-MM-DD
### Añadido / Cambiado / Deprecado / Eliminado / Corregido / Marco conceptual
- ...
```
