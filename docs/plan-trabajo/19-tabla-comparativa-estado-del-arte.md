# Tabla comparativa del estado del arte

**Versión del plan:** 0.45.0 · **Última edición:** 2026-11-17

> **Qué es.** La tabla comparativa consolidada en un único archivo: las 10 fuentes semilla, las 5 de
> la ronda de *snowballing* y el banco, más los datasets de los cuatro modelos de Fase 7.
>
> **Origen de cada celda.** Sale de las fichas de `17-estado-del-arte-bancos-y-datasets.md`, que
> guardan la cita literal, la sección y el nivel de evidencia. La redacción en prosa está en
> `18-estado-del-arte-analisis-textual.md`.

**Leyenda**
- `—`: la fuente leída no lo indica.
- `✗`: no se pudo leer.
- `n/a`: no aplica.
- **cat.**: categoría de relevancia (doc 17 §12).
  - **A**: matriz completa.
  - **B**: contraste por eje.
  - **C**: referencia de Fase 7.
  - **D**: fuera de la comparativa.
- **Clases de fuente:**
  - **C1**: corpus TSAD genérico.
  - **C2**: corpus de microservicios con fallos.
  - **C3**: generador o aplicación.
  - **C4**: arnés de evaluación.
- **Modalidades:** M = métricas · L = logs · T = trazas.
- **Banco:** **hoy** = implementado; **decl.** = declarado en el plan, sin ejecutar.

---

## 1. Matriz principal

| fuente | clase | cat. | D1 normalidad | D2 carga | D3 mecanismo | D4/D6 capas y tipos | D5 forma temporal | D7 etiqueta | D8 modalidades | D9 complejidad paramétrica | D10 inyección sobre estado | D10 efecto entre servicios que no se llaman | D11 reproducible |
|---|---|:--:|---|---|---|---|---|---|---|---|---|---|---|
| **Fang 2026** | C2 + C3 | A | banco: TrainTicket (50 servicios), K8s | máquina de estados, ~16 QPS | ChaosMesh + agentes JVM | 31 tipos (25 usados): recurso, red, HTTP, JVM, DNS, tiempo | 4 min de fallo / 4 min normal | servicio, **solo si hay síntoma en la entrada**; Tipos I/II/III | M + L + T + red | no (una topología; profundidad 7) | sí, desde el cliente MySQL | — | *framework* |
| **RCAEval** | C2 + C4 | A | banco: Online Boutique (12), Sock Shop (15), TrainTicket (64) | aleatoria, 10–200 rps | stress-ng + `tc` + cambio de código | 11 tipos: CPU, MEM, DISK, SOCKET, DELAY, LOSS, F1–F5 de código | — | servicio + indicador raíz | M (RE1); M + L + T (RE2/RE3) | no (3 sistemas fijos) | — | — | código + datos (735 casos) |
| **AnoMod** | C2 | A | banco: SocialNetwork (21), TrainTicket (41) | pruebas de EvoMaster | ChaosMesh + ChaosBlade | 12 tipos en 4 niveles: rendimiento, servicio, **BD**, código | dura toda la carga; redespliegue | carpeta por caso | M + L + T + API + cobertura | no | **sí (BD):** caché, *pool* de conexiones, transacciones | — | *scripts* |
| **Eadro** | C2 | A | banco: TrainTicket (41), SocialNetwork (21), Docker | simuladores propios, uniforme, 0,2–3 rps | ChaosBlade | CPU *hog*, retardo de red, pérdida | 10 min (TT) / 2 min (SN); intervalos de 2 / 0,5 min | **ventana** anómala si hubo inyección | M + L + T | no (grafo aprendido de trazas) | — | — | código + datos |
| **µBench** | C3 | B | aplicaciones *dummy* declaradas | exponencial o dirigida por trazas | ninguno | estrés de CPU, memoria, disco (como carga, no como fallo) | n/a | n/a | M + Jaeger | **sí (Barabási-Albert)** | no (BD *sidecar* opcional) | no | sí |
| **TrainTicket (Zhou)** | C3 | B | sistema de 41 servicios | — (no es dataset) | 22 fallos industriales replicados como ramas de código | interno / interacción / entorno | n/a | **sin corpus etiquetado** | trazas propias | no | **sí:** F11, escritura asíncrona del mismo valor en BD | — (si pago y cancelación se llaman: —) | sí (repositorio) |
| **LO2** | C2 | B | banco: Light-OAuth2 (7 + MySQL) | Locust, tareas equiprobables | mal uso de la API (sin inyección) | 53 tareas de error 4xx | 10 s de error / 60 s normal | por corrida | L + M (traza de 1 *span*) | no | no (BD reiniciada) | **pregunta abierta** | *scripts* |
| **DeathStarBench** | C3 | B | 6 aplicaciones (21–41 servicios) | usuarios reales + *open-loop* | ninguno | n/a | n/a | n/a | trazas RPC | no | no (caracterización) | no; propagación memcached → NGINX **por llamada** | sí |
| **Nezha** | C2 | B | banco: Online Boutique, TrainTicket (41), K8s | — | caos + inyectores de código por lenguaje | CPU, red, retorno erróneo, excepción | 3 min | servicio + región de código o tipo de recurso | M + L + T | no | — | — | código + datos |
| **Li 2022 (CC, reto 2020)** | C2 | B | **producción** (China Mobile Zhejiang) | producción real | stress-ng + `tc` + operaciones sobre BD | 7 tipos: BD (*close*, *session limit*), contenedor, nodo | — | instante + causa raíz | T + KPI + M | no | **sí (BD):** cierre de puerto, límite de sesiones | — | datos en GitHub; licencia — |
| **MicroServo** | C2 + C3 | D | banco: Online Boutique | — | ChaosMesh | CPU, memoria, Pod Failure, retardo, pérdida | inicio + duración | — | M + L + T | no | — | — | plataforma en línea |
| **GAIA / MicroSS** | C2 | D | banco simulado | — | inyección + comportamiento de usuario | solo `memory_anomalies` visible | 600 s (ejemplo) | log `run` (inconsistente según Fang) | M + L + T | no | — | — | no; licencia contradictoria |
| **TADBench** | C2 + C4 | D | agregado de 5 datasets | — | — | — | — | *span* y traza | T | no | — | — | no |
| **NAB** | C1 | C | real + artificial | n/a | manual / artificial | n/a | ventana | ventana manual | 1 serie | n/a | n/a | n/a | no |
| **MSDS** | C2 | C | OpenStack | secuencial / concurrente (Rally) | ✗ (*scripts* de fallo no leídos) | ✗ | ✗ | *scripts* + informe Rally | M + L + T (CEST/UTC) | — | — | — | datos, CC BY 4.0 |
| **banco** | C3 + C2 | — | banco k3s, 4 arquitecturas | **hoy:** λ(t) diaria con reloj simulado (`laboral`) | **decl.:** motor en caliente + Chaos Mesh + generador | **decl.:** L1/L2/L3, 19 tipos, 17 mecanismos | **decl.:** pico, rampa, escalón sin retorno; intensidad relativa al nodo | **decl.:** `banco.campanas` con control negativo en el mismo nodo | T (Envoy, por petición) | **sí:** vector declarado, 4 niveles, **desplegado** | **decl.:** posible sobre `cache`; ninguna campaña lo apunta | **diseñado:** `arq-d`, H = 3 | sí (manifiesto + Helm) |

*AIOps Challenge 2022 se descartó por falta de datos públicos y lo sustituye RCAEval (doc 17 §4.5).*

---

## 2. Datasets de los cuatro modelos de Fase 7 (cat. C)

| dataset | USAD | OmniAnomaly | GDN | TranAD | tipo | anomalías | nota para comparar números |
|---|:--:|:--:|:--:|:--:|---|---|---|
| SWaT | ✔ | — | ✔ | ✔ | CPS, 51 sensores y actuadores | ataques lanzados | GDN submuestrea a 10 s: 47 515 filas frente a 496 800 |
| WADI | ✔ | — | ✔ | ✔ | CPS | ataques | 123 variables (USAD, TranAD) frente a 127 (GDN) |
| SMD | ✔ | ✔ (README) | — | ✔ | servidores, 28 máquinas × 38 métricas | ✗ (origen no leído) | USAD dice m = 33 en el texto y 28×38 en su tabla |
| SMAP / MSL | ✔ | ✔ (README) | — | ✔ | telemetría NASA | reales, etiquetadas por expertos | — |
| MSDS | — | — | — | ✔ | sistema distribuido (OpenStack) | ✗ | único dataset distribuido de los cuatro modelos |
| NAB | — | — | — | ✔ | univariado | manuales + artificiales | TranAD excluye `nyc_taxi` |
| UCR, MBA | — | — | — | ✔ | univariado, ECG | — | — |
| Orange | ✔ | — | — | — | red publicitaria | etiquetadas por expertos | **no público** (cat. D) |

Métrica: USAD usa *point-adjust*; GDN y TranAD no lo mencionan; en OmniAnomaly ✗.

---

## 3. Lectura rápida por eje

| eje | quién lo cubre | el banco |
|---|---|---|
| D9 complejidad paramétrica | solo µBench, sin fallos ni etiquetas | declarada y desplegada |
| D10 estado como arista entre servicios que no se llaman | nadie. Inyectan sobre el estado AnoMod, Fang, Li 2022 y TrainTicket F11; LO2 lo deja abierto | diseñado (H = 3); sin campaña |
| D5 forma temporal variable | nadie: duraciones fijas o no indicadas | declarada; 1 de 68 campañas ejecutada |
| D7 filtro de validez | solo Fang | no existe |
| D8 multimodalidad | Fang, RCAEval, AnoMod, Eadro, Nezha | solo trazas |
| Defectos de código | RCAEval RE3, Nezha, Fang (JVM) | no |
