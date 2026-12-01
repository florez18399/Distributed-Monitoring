# Informe de alineacion de campanas (T-219)

Arquitecturas: a, b, c, d · campanas: 68 · mecanismos usados: 17


## A. Cobertura por mecanismo

| mecanismo | a | b | c | d | veredicto |
|---|---|---|---|---|---|
| `bizantino` | si | si | si | si | completo |
| `caida` | si | si | si | si | completo |
| `cambio-de-nivel` | si | si | si | si | completo |
| `cola-pesada` | si | si | si | si | completo |
| `configuration-drift` | si | si | si | si | completo |
| `deadline-propio` | si | si | si | si | completo |
| `desfase-reloj` | si | si | si | si | completo |
| `fail-slow` | si | si | si | si | completo |
| `fallo-por-endpoint` | si | si | si | si | completo |
| `latencia-red` | si | si | si | si | completo |
| `malformadas` | si | si | si | si | completo |
| `perdida-red` | si | si | si | si | completo |
| `presion-memoria` | si | si | si | si | completo |
| `propagacion` | si | si | si | si | completo |
| `saturacion` | si | si | si | si | completo |
| `timeout-arista` | si | si | si | si | completo |
| `vecino-ruidoso` | si | si | si | si | completo |

## B. Papeles de los objetivos

| mecanismo | roles por arquitectura | veredicto |
|---|---|---|
| `bizantino` | a=entrada+cuello · b=intermedio+cuello · c=intermedio+cuello · d=intermedio+cuello | desalineado **estructural** (a: su topologia no admite `intermedio+cuello`) |
| `caida` | a=hoja · b=hoja+convergencia · c=hoja · d=hoja | desalineado **estructural** (b: su topologia no admite `hoja`) |
| `cambio-de-nivel` | a=intermedio · b=intermedio · c=intermedio · d=intermedio | alineado |
| `cola-pesada` | a=intermedio · b=intermedio · c=intermedio · d=intermedio | alineado |
| `configuration-drift` | a=intermedio · b=intermedio · c=intermedio · d=intermedio | alineado |
| `deadline-propio` | a=entrada+cuello · b=intermedio+cuello · c=intermedio+cuello · d=intermedio+cuello | desalineado **estructural** (a: su topologia no admite `intermedio+cuello`) |
| `desfase-reloj` | a=intermedio · b=intermedio · c=intermedio · d=intermedio | alineado |
| `fail-slow` | a=entrada+cuello · b=intermedio+cuello · c=intermedio+cuello · d=intermedio+cuello | desalineado **estructural** (a: su topologia no admite `intermedio+cuello`) |
| `fallo-por-endpoint` | a=entrada+cuello · b=entrada+divergencia · c=entrada+divergencia · d=entrada+divergencia | desalineado **estructural** (a: su topologia no admite `entrada+divergencia`) |
| `latencia-red` | a=hoja · b=hoja+convergencia · c=hoja · d=hoja | desalineado **estructural** (b: su topologia no admite `hoja`) |
| `malformadas` | a=entrada+cuello · b=entrada+divergencia · c=entrada+divergencia · d=entrada+divergencia | desalineado **estructural** (a: su topologia no admite `entrada+divergencia`) |
| `perdida-red` | a=hoja · b=hoja+convergencia · c=hoja · d=hoja | desalineado **estructural** (b: su topologia no admite `hoja`) |
| `presion-memoria` | a=hoja · b=hoja+convergencia · c=hoja · d=hoja | desalineado **estructural** (b: su topologia no admite `hoja`) |
| `propagacion` | a=entrada+cuello · b=entrada+divergencia · c=entrada+divergencia · d=entrada+divergencia | desalineado **estructural** (a: su topologia no admite `entrada+divergencia`) |
| `saturacion` | a=entrada+cuello · b=intermedio+cuello · c=intermedio+cuello · d=intermedio+cuello | desalineado **estructural** (a: su topologia no admite `intermedio+cuello`) |
| `timeout-arista` | a=entrada+cuello · b=entrada+divergencia · c=entrada+divergencia · d=entrada+divergencia | desalineado **estructural** (a: su topologia no admite `entrada+divergencia`) |
| `vecino-ruidoso` | a=intermedio · b=intermedio · c=intermedio · d=intermedio | alineado |

## C. Intensidades en unidades del propio nodo

Un valor absoluto igual en dos arquitecturas **no** es el mismo estimulo. Se normaliza contra la referencia del nodo objetivo y se reporta la dispersion; por encima de 1.50x el fenomeno no es el mismo.

| mecanismo · parametro | normalizado por arquitectura | disp. | veredicto |
|---|---|--:|---|
| `cambio-de-nivel` · `carga.media` | a=1.500 · b=1.500 · c=1.500 · d=1.500 | 1.00x | comparable |
| `cola-pesada` · `red.jitter_ms` | a=0.600 · b=0.600 · c=0.600 · d=0.600 | 1.00x | comparable |
| `cola-pesada` · `red.latencia_ms` | a=0.082 · b=0.080 · c=0.086 · d=0.086 | 1.07x | comparable |
| `configuration-drift` · `carga.media` | a=1.400 · b=1.400 · c=1.400 · d=1.400 | 1.00x | comparable |
| `deadline-propio` · `umbral.deadline_ms` | a=0.551 · b=0.554 · c=0.552 · d=0.548 | 1.01x | comparable |
| `desfase-reloj` · `reloj.desfase_ms` | a=0.300 · b=0.300 · c=0.300 · d=0.286 | 1.05x | comparable |
| `fail-slow` · `carga.media` | a=2.500 · b=2.500 · c=2.500 · d=2.500 | 1.00x | comparable |
| `latencia-red` · `red.jitter_ms` | a=0.100 · b=0.100 · c=0.100 · d=0.100 | 1.00x | comparable |
| `latencia-red` · `red.latencia_ms` | a=0.400 · b=0.400 · c=0.400 · d=0.400 | 1.00x | comparable |
| `presion-memoria` · `memoria.residente_mb` | a=4.000 · b=4.000 · c=4.000 · d=4.000 | 1.00x | comparable |
| `saturacion` · `carga.media` | a=1.800 · b=1.800 · c=1.800 · d=1.800 | 1.00x | comparable |

## Veredicto

- fallos de alineacion: **0**
- desalineaciones estructurales (declaradas, no corregibles): **12**
- avisos de intensidad (parametro no comparable entre arquitecturas): **0**

> Un fallo de alineacion significa que el bloque de P-15 esta incompleto: ese mecanismo no puede entrar en la agregacion por rangos entre arquitecturas.
