# Marco comparativo entre arquitecturas — base de la Fase 7

**Fecha:** 2026-09-26 · **Versión del plan:** 0.23.0 · **Estado: PROPUESTA, pendiente de validación**

> **Este documento es la base metodológica de la Fase 7 y está deliberadamente sin cerrar.**
> Mientras no se valide, **el banco queda congelado**: no se aplican cambios de manifiesto, de
> esquema ni de calibración (decisión del usuario, 2026-09-26). La razón es que cada cambio
> que se haga ahora fija, sin querer, una respuesta a las preguntas que este documento abre.

---

> ## ⚠️ Alcance reducido — leer con el aviso
>
> **Vigente de este documento:** §3 (la evidencia medida), §4 (el inventario de los diez parámetros
> del manifiesto fuera del vector de complejidad) y §7 (las amenazas a la validez).
>
> **Retirado:** §5.1 (el «gemelo de comportamiento») y §6 (las «tres bases comparativas»). La decisión
> del usuario del 2026-09-26 los deja sin objeto: se mantienen **4 arquitecturas**, los 4 modelos se
> comparan **dentro** de cada bloque sobre datos idénticos, y la agregación entre bloques es **por
> rangos**, no por puntaje. El diseño vigente está en
> **`diseno-experimental-comparacion-modelos-2026-09-26.md`**.
>
> El inventario de §4 **no pierde valor, cambia de papel**: ya no es una amenaza a la comparación
> entre arquitecturas, sino la lista de lo que debe mantenerse **idéntico entre niveles** del factor
> complejidad.

## 1. Por qué existe

La Fase 7 compara cuatro detectores (USAD, OmniAnomaly, GDN, TranAD) sobre **arquitecturas de
complejidad variable**. Para que esa comparación signifique algo, la diferencia entre arquitecturas
tiene que ser **atribuible**: si un detector rinde distinto en A que en B, hay que poder decir a qué.

Hasta hoy el plan asumía que el **vector de complejidad** capturaba esa diferencia. Este documento
muestra, con medición, que **no la captura**, y propone qué hacer.

El disparador fue una pregunta del usuario: *¿qué configuraciones del manifiesto, fuera del vector de
complejidad, pueden viciar la comparativa?* La respuesta corta es: **siete, y dos son graves.**

---

## 2. El problema de fondo: con dos arquitecturas hay confusión perfecta

`arq-a` y `arq-b` difieren a la vez en topología **y** en comportamiento. Con dos puntos no hay
grados de libertad: cualquier diferencia observada admite tantas explicaciones como parámetros
difieran, y ninguna es descartable con los datos.

Esto no se arregla eligiendo una base comparativa distinta. Es una propiedad del tamaño de la
muestra de arquitecturas, y **el propio plan ya se lo advierte a sí mismo** en Fase 7 §3.5 («con dos
puntos no se distingue una tendencia de una diferencia»), sin haber aplicado la advertencia al
diseño.

### 2.1 Por qué «igualar la tasa de error de línea base» tampoco es una base válida

Una salida tentadora es exigir que todas las arquitecturas operen en la misma banda de error de
línea base (0,5–2 %, D-2.3) y declarar que ésa es la condición de comparabilidad. **No sirve**, por
dos razones independientes:

1. **Elimina por construcción una dimensión que interesa.** Cuán ruidosa y cuán cerca del colapso
   está la normalidad de un sistema es una propiedad real y probablemente la más determinante para
   un detector. Una arquitectura cuya normalidad ya es caótica es un caso legítimo —y es donde los
   detectores fallan de verdad—. Igualar el punto de operación lo prohíbe por decreto.
2. **No resuelve la confusión.** Igualar el error de línea base no iguala *por qué* ese error
   aparece, ni en qué columnas es visible, ni con qué varianza. Dos arquitecturas con el mismo 1 %
   pueden tener normalidades incomparables.

---

## 3. Evidencia medida el 2026-09-26

Todo lo de esta sección se midió contra el banco corriendo, con el host limpio (`llama-server`
apagado; CPU del proceso más pesado 7,3 %).

### 3.1 El confusor grave: la política de dependencia

```
arq-a: ningún nodo declara politica_dependencia
arq-b: edge-api declara politica_dependencia = parcial
```

En B, el nodo de entrada **absorbe** el fallo de sus dependencias y responde `200` con cuerpo
degradado. En A, el fallo **se propaga** como `503` hasta la cabecera de la cadena.

Consecuencia directa: **el mismo fallo inyectado aparece en columnas distintas según la
arquitectura.** Un detector que se apoye en tasa de error rendirá sistemáticamente mejor en A; uno
que mire `resp_bytes_cv` o `tasa_degradado` rendirá mejor en B. Esa diferencia se leería como
«efecto de la complejidad arquitectónica» y no lo es: es un *flag* de una línea en un manifiesto.

Es además el confusor más difícil de detectar a posteriori, porque no produce ningún error ni
ninguna anomalía visible: produce **datos correctos que responden a otra pregunta**.

### 3.2 El segundo confusor: la distancia al codo

| | cuello de arq-a | cuello de arq-b |
|---|---|---|
| nodo | `payments-api` | `pricing-api` |
| `carga.media` | 5,0 ± 1,25 | 2,5 ± 0,6 |
| `umbral.cpu` | 120m | 150m |
| `umbral.en_vuelo` | 5 | 6 |

La distancia al codo es el **amplificador de todo fallo inyectado**: cerca del codo, un estrés
pequeño produce una respuesta violenta; lejos, el mismo estrés no produce nada. Si difiere entre
arquitecturas, el «tiempo de detección» —que es uno de los tres ejes declarados de la tesis— difiere
por una razón que no es la complejidad.

### 3.3 Lo que ya está controlado, y conviene no romper

El **coeficiente de variación de la carga es uniforme en los ocho nodos** (0,24–0,257). Es el único
parámetro de comportamiento que hoy está igualado entre arquitecturas, y fija la relación
señal-ruido que enfrenta el detector. Debe seguir declarado explícitamente, no por accidente.

### 3.4 Estado del punto de operación (T-214 reabierta)

Medido en el pico laborable (hora simulada 12, lunes), sobre 30 minutos y 25 324 filas:

| | resultado |
|---|---|
| respuestas `200` | 25 225 |
| `404` deliberados del generador | 96 |
| errores reales | **3** (2 `dependencia`, 1 `deadline`) |
| tasa de error de línea base | **0,012 %** |
| abortadas (`status 0`, E-21) | **0** |

Dos lecturas:

- **E-21 confirmado como cerrado.** Cero abortadas: los plazos anidados eliminaron el timeout de
  arista, que era el fallo dominante del cuello de arq-a.
- **D-2.3 incumplido.** La banda exigida es 0,5–2 % y hay 0,012 %. Además, la calibración del
  2026-09-15 que produjo el ajuste vigente **se midió con el host contaminado** (`llama-server` al
  89 % de CPU): aquel 5,01 % de `payments-api` no medía el banco, medía el banco más el coinquilino.
  Sobre esa lectura se bajó la carga de `payments` de 6,0 a 5,0, y al limpiar el host el margen
  desapareció entero.

**Consecuencia metodológica, más importante que el número:** una medición de calibración tomada sin
control del host no es una medición del banco. Toda calibración futura debe registrar el estado del
host como parte del resultado, no como nota al pie.

---

## 4. Inventario: parámetros del manifiesto fuera del vector de complejidad

El vector de complejidad vigente es **estructural y declarado**: |V|, |E|, profundidad, fan-in/out
máximos, tipos de nodo y de arista, proporción *stateful*, y `saltos_esperados`.

Todo lo siguiente está **fuera** de él y puede viciar la comparativa:

| parámetro | qué gobierna | cómo vicia la comparativa | gravedad |
|---|---|---|---|
| **`politica_dependencia`** | absorber vs. propagar el fallo de dependencia | cambia **en qué columnas aparece el fallo**; hoy solo B lo declara, así que A y B no son igual de observables | **crítica** |
| **`umbral.en_vuelo` + `umbral.cpu`** | distancia al codo | **amplificador** de todo fallo inyectado; afecta directamente al eje «tiempo de detección» | **crítica** |
| **`fanout: paralelo`** | si el fan-out es concurrente | cambia la composición de la latencia (máx vs. suma) y la **correlación entre servicios hermanos**, que es justo lo que GDN explota; solo B lo declara | **alta** |
| **`probability` por arista** | atenuación del tráfico | fija las **filas por ventana** de cada servicio; un servicio famélico da estadísticos ruidosos y el detector falla por falta de datos, no por complejidad. Solo entra agregada en `saltos_esperados`, no por nodo | **alta** |
| **`umbral.deadline_ms` / `timeout_ms`** | cuándo la lentitud se vuelve error | mueve el fallo **entre las columnas de latencia y las de estado**; plazos apretados convierten falla gris en error visible | **alta** |
| **`carga.sigma` (CV)** | ruido de fondo del normal | fija la **relación señal-ruido**; hoy uniforme en 0,25 — es lo único ya controlado | alta *(controlada)* |
| `red.resp_bytes_media/sigma` | distribución del tamaño de respuesta | es la línea base de `resp_bytes_cv`, el estadístico que detecta degradación | media |
| `memoria.residente_mb`, `toque_kb` | presión de memoria | alcanzabilidad del mecanismo E y contención del host | media |
| `trafico` (persona → path) | qué endpoints reciben tráfico externo | composición de entidades de la granularidad B; interactúa con D-E | media |
| `maxmemory`, `ops`, `key` (cache) | desalojo y patrón de acceso | solo existen en B; no tienen contraparte en A | media |

### 4.1 Parámetros del instrumento, hoy compartidos

Éstos **no** son propiedades de la arquitectura y deben permanecer idénticos en todas ellas:
`TIME_ACCELERATION`, `SEMILLA`, la variabilidad declarada de la línea base, `PERSONA_MIX`, el
catálogo de estadísticos, el ventaneo y el protocolo de entrenamiento.

---

## 5. Propuesta: dos vectores declarados en vez de igualdades forzadas

En lugar de obligar a que las arquitecturas se parezcan, **declarar y medir aquello en lo que se
diferencian**. La caracterización de una arquitectura pasa a tener dos partes:

**Vector estructural** (el de hoy, calculable del manifiesto sin desplegar):
|V|, |E|, profundidad, fan-in/out máximos, tipos de nodo y arista, proporción *stateful*,
`saltos_esperados`.

**Vector de comportamiento** (nuevo; declarado en el manifiesto y verificado por medición):

| coordenada | definición | cómo se mide |
|---|---|---|
| `acoplamiento` | fracción de aristas que propagan el fallo frente a las que lo absorben | del manifiesto; verificable en trazas por la razón `dependencia` / `degradado` |
| `punto_operacion` | distancia al codo del nodo cuello | tasa de error propio en fase activa laborable |
| `ruido_base` | dispersión del régimen normal | CV de la latencia por servicio en fase activa |
| `densidad_muestral` | filas por ventana del servicio más pobre | p05 de `n_filas` en fase activa (criterio de T-038) |
| `observabilidad` | fracción de fallos visibles en `status` frente a los ocultos como `200` degradado | de las trazas durante una campaña conocida |

Con esto, «una arquitectura cuya normalidad es caótica» deja de ser un accidente de configuración y
pasa a ser **una coordenada declarada** — que es exactamente lo que se quería poder expresar.

### 5.1 El diseño del gemelo — **RETIRADO**

Este apartado proponía crear una variante de una arquitectura (`A′`) que compartiera su vector
estructural y difiriera en una coordenada de comportamiento, como vía barata a un tercer punto de
comparación. **Queda sin objeto:** la decisión del 2026-09-26 mantiene 4 arquitecturas y resuelve el
problema de agregación con **rangos dentro del bloque** en vez de con más puntos. La idea de variar
paramétricamente una arquitectura sobrevive, pero como **niveles del factor complejidad** —ver
`diseno-experimental-comparacion-modelos-2026-09-26.md §4 y §0.1`—, no como sustituto de `arq-b`.

## 6. Las tres bases comparativas — **RESUELTA, ninguna de las tres**

Este apartado presentaba tres opciones («igualar comportamiento», «no igualar nada», «igualar solo la
observabilidad») partiendo de que había que comparar puntajes **entre** arquitecturas. Esa premisa era
falsa, y por eso las tres opciones eran insatisfactorias.

**La resolución del 2026-09-26** no elige entre ellas: cambia la unidad de comparación. Los 4 modelos
compiten **dentro** de un bloque sobre datos idénticos, y entre bloques se agregan **rangos**, no
puntajes. Con eso la comparabilidad entre arquitecturas deja de ser un requisito, y las 4 se
conservan. Detalle en `diseno-experimental-comparacion-modelos-2026-09-26.md §5`.

Lo único que sigue exigiendo igualdad entre arquitecturas es el **instrumento** —generador, semilla,
catálogo de estadísticos, ventaneo y catálogo de fallos inyectados—, no su configuración.

## 7. Amenazas a la validez que quedan declaradas, se elija lo que se elija

1. **La topología gobierna la varianza del proceso de llegadas, no solo su media** (registro §3.13:
   mismo cociente adimensional, 4,7× el *shedding*). Dos arquitecturas nunca son estrictamente
   intercambiables aunque compartan el punto de operación.
2. **El host es compartido y `limits.cpu` no está fijado deliberadamente.** Toda campaña de
   contención (`StressChaos`) puede alcanzar a la otra arquitectura. La fuga debe medirse por
   campaña, no suponerse nula.
3. **Todo el *ground truth* es sintético** `[Wu-2021-Benchmark]`: la línea base debe tener
   variabilidad declarada o las anomalías son triviales de detectar.
4. **La resolución temporal del corpus es de 1 segundo, no de 1 milisegundo** (E-35). El orden causal
   de los saltos dentro de una transacción no es reconstruible.
5. **Una calibración medida sin control del host no mide el banco** (§3.4).

---

## 8. Qué queda congelado hasta resolver esto

Por decisión del usuario del 2026-09-26, y porque cada uno de estos cambios fija implícitamente una
respuesta a §6:

- ⛔ Cambios de manifiesto (incluida la recalibración de T-214 y la diferenciación por endpoint D-E).
- ⛔ Cambios de esquema de traza (incluido el arreglo de E-35).
- ⛔ Ejecución de campañas de Fase 4.
- ✅ Permitido: análisis, medición de solo lectura y documentación.

---

## 9. Preguntas que este documento deja abiertas

1. ~~¿Cuál de las tres bases comparativas de §6?~~ **RESUELTA** (§6): ninguna de las tres; se agrega
   por rangos dentro del bloque.
2. **¿El vector de comportamiento entra en la tesis como variable independiente, o como covariable
   reportada?** Sigue abierta, y es P-4 del documento vigente.
3. **¿`saltos_esperados` basta para capturar la atenuación, o hace falta la tasa de llegadas por
   nodo?** Un servicio famélico rinde peor por falta de datos, no por complejidad.
4. **¿Los `deadline_ms` deben derivarse de la topología** (regla de anidamiento + margen declarado)
   en vez de escribirse a mano? Hoy son nueve números libres que difieren entre A y B.
5. ~~¿Cuántas arquitecturas exige el diseño final?~~ **RESUELTA: 4** (D-D confirmada 2026-09-26).
   La objeción de §2 se resuelve por la unidad de agregación, no por el número de arquitecturas.
