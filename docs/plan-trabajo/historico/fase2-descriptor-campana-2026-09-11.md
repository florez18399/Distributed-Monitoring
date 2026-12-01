# Fase 2 §2.4b — diseño del descriptor de campaña de fallos (2026-09-11)

> Archivado el 2026-10-24: **el diseño se implementó**. Lo vigente es el esquema en
> `banco-v2/tools/campanas/esquema-campana.json` y el conjunto de 68 campañas descrito en
> `05-fase4-taxonomia-fallos-parametrizable.md §4.4`. Se conserva por el razonamiento de por qué
> el descriptor de §2.4 (vocabulario `zone`/`service`/`fault`, del banco v1) tuvo que reescribirse.

### 2.4b El descriptor real *(T-210, 2026-09-11)*

El ejemplo de §2.4 se conserva arriba como registro de la intención, pero **no es
implementable**: sus cuatro claves (`zone`, `service`, `fault`, más el `intensity`
suelto) pertenecen al banco v1. El descriptor vigente está en
`banco-v2/tools/campanas/esquema-campana.json`, y cinco decisiones lo separan del
boceto original.

**(1) Una campaña es una declaración de *ground truth*, no una configuración.** Del
mismo fichero salen las órdenes que un actuador aplica **y** las etiquetas con que
Fase 5 marca sus ventanas. Que las dos cosas vengan de la misma fuente es el punto:
si la etiqueta se escribiera aparte, nada garantizaría que describe lo que de
verdad ocurrió.

**(2) `base_tiempo` es obligatorio, y es lo que el boceto no podía expresar.** Con
`TIME_ACCELERATION` un `start_s: 300` significa 5 minutos de reloj o 2 horas
simuladas según cómo se lea. El campo obliga a decirlo y el validador imprime las
dos. *Y el propio validador cayó en la trampa la primera vez que corrió*: multiplicó
por `TIME_ACCELERATION` tratándola como un cociente adimensional, cuando
`traffic_generator.py:504` la define como **«segundos de reloj por hora
simulada»** — un error de factor 6,25. Queda escrito en el código porque el
instrumento que iba a impedir esa ambigüedad cayó en ella.

**(3) El vocabulario de mecanismos es cerrado y trazable al motor.** Nueve valores,
cada uno correspondiente a algo que el banco sabe hacer hoy (`saturacion` = mecanismo
A, `timeout-arista` = B, `deadline-propio` = C, `propagacion` = D, `presion-memoria`
= E…). Un enum abierto dejaría declarar campañas irrealizables que solo fallan en
ejecución.

**(4) El actuador se declara aparte del mecanismo.** `endpoint-admin` (T-216),
`chaos-mesh` (T-215), `manifiesto` o `generador`. Están separados porque varios
mecanismos admiten más de uno y **la elección es una variable del experimento, no
una propiedad del fallo** — que es exactamente D-H. El validador avisa de que
`endpoint-admin` no existe todavía, pero **no lo rechaza**: una campaña tiene que
poder escribirse y revisarse antes de que su actuador esté construido, o T-210
quedaría bloqueada por T-215 y T-216, que es al revés.

**(5) La etiqueta `normal` es obligatoria en la práctica.** Declara un intervalo de
control en el que **no se inyecta nada**; toda detección ahí es un falso positivo.
Sin ventanas `normal` declaradas no hay forma de medir la tasa de falsos positivos,
que es la mitad de lo que Fase 7 compara. El validador **rechaza** una etiqueta
`normal` que además declare parámetros.

**Lo que el validador comprueba y el JSON Schema no puede.** Que el nodo exista en
*esa* arquitectura; que el mecanismo actúe sobre el tipo de objetivo correcto (un
plazo es propiedad de la arista, no del nodo); que la perilla pertenezca al
mecanismo; que el actuador pueda realizarlo (un endpoint de administración no puede
hacer desaparecer su propio pod); que un `configuration-drift` no se revierta —si se
revierte no es *drift*, es una anomalía con otro nombre.

Y una que es puramente metodológica: **el solape no es un error** —§2.4 se titula
«escenarios mixtos *simultáneos*» y superponer mecanismos es el objetivo— pero **dos
etiquetas distintas sobre el mismo objetivo al mismo tiempo sí lo es**, porque
entonces la ventana común no tiene *ground truth* y Fase 7 no puede puntuar nada
sobre ella. Esa es la única exclusión, y esa es la razón.

**Aviso, no error:** una meseta más corta que la ventana de Fase 5. Ninguna ventana
cae entera dentro del evento, así que toda ventana que lo toque mezcla anomalía y
línea base. No bloquea —puede ser deliberado— pero tiene que verse al declararlo.

```
$ validar-campana.py --linea-tiempo ejemplos/c-001-saturacion-payments.json
APLICABLE  c-001-saturacion-payments.json
  --- avisos (no bloquean) ---
  [ev-normal]  actuador 'endpoint-admin' — T-216, sin construir
  [ev-saturar] actuador 'endpoint-admin' — T-216, sin construir

  aceleracion 150 s de reloj por hora simulada  =>  1 s de reloj = 24 s simulados
  reloj [s]        simulado [h]   evento       objetivo       mecanismo    etiqueta
       0 -   1800   0.00 - 12.00  ev-normal    payments-api   saturacion   normal
    1800 -   4200  12.00 - 28.00  ev-saturar   payments-api   saturacion   anomalia
```

