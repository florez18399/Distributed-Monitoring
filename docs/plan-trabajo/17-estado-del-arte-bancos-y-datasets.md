# Estado del arte: bancos y datasets de anomalías

**Versión del plan:** 0.48.0 · **Última edición:** 2026-11-30

> **Qué es.** El mapeo comparativo de los bancos y datasets con anomalías etiquetadas contra los
> que se sitúa el banco. Responde cuatro preguntas: (1) cómo obtienen la normalidad y las
> anomalías, (2) qué inyectan y cómo, (3) cómo tratan el **estado compartido**, y (4) qué tiene el
> banco que ellos no tienen, y al revés.
>
> **Estado: semilla codificada + una ronda de *snowballing* (cerrada).** Son 10 fuentes semilla
> (AIOps Challenge 2022 sustituido por RCAEval, §4.5), 5 fuentes de la ronda (§11) y un apartado
> aparte con los datasets de los cuatro modelos de Fase 7 (§6). El análisis de relevancia que
> acota la comparativa está en §12. La verificación dirigida de D5 y D10 (§13, 2026-11-30) busca
> contraejemplos a esas dos afirmaciones; no amplía el corpus de 20. Ninguna conclusión de este documento vale fuera de esas
> fuentes: «nadie hace X» significa «ninguna de las fuentes leídas aquí lo declara».
>
> **Regla de lectura.** Cada afirmación sobre una fuente lleva su nivel de evidencia (§1.4). Lo que
> no se pudo leer se marca **✗** y no se rellena con conocimiento general.

---

## 1. Método

### 1.1 Tipo de revisión

Es un **mapeo comparativo acotado**: semilla fija, codificación con un libro de códigos cerrado y,
en una segunda ronda, *snowballing* hacia atrás y hacia adelante. Al banco se le aplica **el mismo
libro de códigos** que a las fuentes, porque es la única forma de afirmar en qué se distingue sin
que la comparación quede a su favor.

*Referencias de protocolo pendientes de verificar y de añadir a `01-marco-conceptual-y-citas.md`:*
Kitchenham & Charters (2007) para las guías de revisión sistemática y Wohlin (2014) para el
*snowballing*. **No se han leído.**

### 1.2 Clases de fuente

Las fuentes no responden las mismas preguntas, así que se separan en cuatro clases:

| clase | qué es | se compara en |
|---|---|---|
| **C1** | Corpus genérico de detección de anomalías en series temporales (TSAD): series ya grabadas y etiquetadas | D1, D3, D5–D7, D11, D12 |
| **C2** | Corpus de microservicios con fallos inyectados: trazas, métricas o logs | todas |
| **C3** | Aplicación o generador de banco, sin corpus fijo | D1–D4, D8–D11 |
| **C4** | Arnés de evaluación | fuera de esta semilla, se usa como instrumento (§7) |

El banco es **C3 + C2**: genera, y además entrega un corpus.

### 1.3 Libro de códigos

| dim. | pregunta | valores |
|---|---|---|
| **D1** Origen de la normalidad | ¿de dónde sale el comportamiento sano? | producción · banco con carga sintética · serie sintética |
| **D2** Modelo de carga | ¿cómo se genera el tráfico? | usuarios reales · generador (herramienta, tasa) · curva temporal · ninguno |
| **D3** Mecanismo de anomalía | ¿con qué se produce? | herramienta de caos · fallo en el código · mal uso de la API · ataque físico · transformación posterior · espontánea |
| **D4** Capa | ¿dónde actúa? | L1 red · L2 recurso · L3 aplicación · estado / BD |
| **D5** Forma temporal e intensidad | ¿cómo evoluciona? | escalón · rampa · pico · sin retorno; parámetros de intensidad |
| **D6** Tipos | ¿qué tipos cubre? | lista literal de la fuente |
| **D7** Ground truth | ¿qué se etiqueta y cómo? | punto · ventana · corrida · servicio raíz · propagación; origen de la etiqueta |
| **D8** Modalidades | ¿qué datos entrega? | métricas · trazas · logs · otras; y qué queda invisible |
| **D9** Topología y complejidad | ¿cómo es el grafo? | nº de servicios · ¿publica el grafo? · ¿la complejidad varía **paramétricamente**? |
| **D10** Estado compartido | ¿qué hace con BD, caches y colas? | ¿existen? · ¿se inyecta sobre ellos? · ¿se etiqueta el efecto entre servicios que no se llaman? |
| **D11** Reproducibilidad | ¿se puede regenerar? | código · datos · licencia · regenerable o solo descargable |
| **D12** Críticas de `[Wu-2021-Benchmark]` | lista de chequeo | trivialidad · densidad irreal · etiquetas erróneas · sesgo *run-to-failure* |

### 1.4 Niveles de evidencia

| marca | significa |
|---|---|
| **V** | verificado en el texto primario (artículo), con sección |
| **R** | verificado solo en el README o el repositorio, no en un artículo |
| **S** | sale de un resumen automático de la página, no del texto literal: **no citable** |
| **I** | inferencia mía, declarada como tal |
| **—** | la fuente leída **no lo indica** |
| **✗** | la fuente **no se pudo leer** |

En el banco se distinguen **hoy** (implementado y verificado) y **decl.** (declarado en el plan,
sin ejecutar).

---

## 2. Registro de acceso

Leído el 2026-11-17. Las URL que fallaron se anotan para no volver a intentarlas por la misma vía.

| # | fuente | leído | no leído / fallo |
|---|---|---|---|
| 1 | NAB | arXiv 1510.03336 (PDF, extraído localmente) + README de `numenta/NAB` y `data/README.md` | carpeta `labels/`, wiki |
| 2 | DeathStarBench | PDF del artículo ASPLOS'19 (copia de Cornell, extraído localmente) + README | ACM DL: **403** |
| 3 | µBench | README + `Docs/Manual.md` de `mSvcBench/muBench` | **artículo TPDS no leído** (no hay preprint abierto localizado) |
| 4 | GAIA | README de `CloudWise-OpenSource/GAIA-DataSet` | `docs.aiops.cloudwise.com`: **DNS ENOTFOUND**; no hay artículo |
| 5 | RCAEval *(sustituye a AIOps Challenge 2022)* | arXiv 2412.17015v5 (HTML completo) | repositorio `phamquiluan/RCAEval` no abierto |
| 5′ | AIOps Challenge 2022 *(descartada)* | repo `NetManAIOps/aiops-2022-judge`, listado de la organización, portada de `aiops.cn` | `competition.aiops-challenge.com`: **socket cerrado**; **no hay repositorio público de datos 2022**; tabla del survey arXiv 2407.01710 ilegible |
| 6 | AnoMod | arXiv 2601.22881 (HTML) | — |
| 7 | TADBench | README + `data_format.py` de `nkalgo/TADBench` | no hay artículo; subcarpetas de datos no abiertas |
| 8 | LO2 | arXiv 2504.12067v1 (HTML completo) | — |
| 9 | Fang et al. (RCA, FSE'26) | arXiv 2510.04711v2 (HTML), literal hasta §6.2.2 | §6.2.3–§9 **solo como resumen (S)** |
| 10 | MicroServo (Sun et al.) | arXiv 2407.14532v1 (HTML completo) | — |
| M1 | USAD | PDF de EURECOM (extraído localmente) | ACM DL: 403 |
| M2 | OmniAnomaly / SMD | README y LICENSE de `NetManAIOps/OmniAnomaly` | **artículo KDD'19 no leído** (ACM 403, sin copia abierta localizada) |
| M3 | GDN | arXiv 2106.06947 (HTML + PDF extraído localmente) | — |
| M4 | TranAD | arXiv 2201.07284 (PDF extraído localmente) | — |
| M5 | SMAP/MSL (Hundman 2018) | arXiv 1802.04431 (HTML, literal hasta ~40k caracteres) + README de `telemanom` | resto del artículo solo como resumen |
| M6 | SWaT / WADI | páginas de datasets de iTrust (SUTD) | página de *Terms of usage*; artículos de Goh 2016 y Ahmed 2017 |
| S1 | Nezha | PDF `FSE2023_Nezha.pdf` del repo `IntelligentDDS/Nezha` (extraído localmente) + README | página del autor: **404**; ACM DL no intentado (403 previo) |
| S2 | Eadro | arXiv 2302.05092 vía ar5iv (cuerpo literal; referencias solo como resumen) | repo `BEbillionaireUSD/Eadro` no abierto |
| S3 | TrainTicket (Zhou et al.) | PDF de NSF PAR (preprint, 18 p., extraído localmente) | repositorio SMU: HTML vacío |
| S4 | MSDS (Nedelkoski 2020) | ficha de Zenodo 3549604 + README de `snedelkoski/multi-source-observability-dataset` | **artículo no leído**: HAL/IFIP bloquea con Anubis; zips y carpeta `workloads` no abiertos |
| S5 | Li et al. 2022 (AIOps Challenge 2018–2020) | arXiv 2208.03938 (HTML v1 y ar5iv, cuerpo literal §1–§6) | parte final de las referencias solo como resumen; Fig. 3 (topología) es imagen |

---

## 3. Las 10 fuentes semilla

Esta tabla tiene **más de diez filas**: las cinco claves metodológicas que ya estaban en el plan
(`[Wu-2021-Benchmark]`, `[Schmidl-2022-Eval]`, `[Wenig-2022-TimeEval]`, `[Garg-2021-Eval]` y
`[Kim-2022-PA]`) no son datasets y se usan como **instrumento** (§7), no como fuente comparada.

| # | clave propuesta | referencia | clase |
|---|---|---|---|
| 1 | `[Lavin-2015-NAB]` | Lavin, A., & Ahmad, S. (2015). *Evaluating Real-Time Anomaly Detection Algorithms — the Numenta Anomaly Benchmark*. IEEE ICMLA. arXiv:1510.03336 | C1 |
| 2 | `[DeathStarBench-2019]` | Gan, Y., Zhang, Y., Cheng, D., et al. (2019). *An Open-Source Benchmark Suite for Microservices and Their Hardware-Software Implications for Cloud & Edge Systems*. ASPLOS'19. *DOI no verificado (ACM 403)* | C3 |
| 3 | `[Detti-2023-uBench]` | Detti, A., Funari, L., & Petrucci, L. (2023). *µBench: An Open-Source Factory of Benchmark Microservice Applications*. IEEE TPDS 34(3), 968–980. doi:10.1109/TPDS.2023.3236447 *(cita tomada del README)* | C3 |
| 4 | `[GAIA-2021]` | CloudWise. *GAIA (Generic AIOps Atlas) DataSet*, subconjunto MicroSS. github.com/CloudWise-OpenSource/GAIA-DataSet. **Sin artículo**; último *changelog* V1.10, 2022-05-12 | C2 |
| 5 | `[Pham-2025-RCAEval]` | Pham, L., Zhang, H., Ha, H., Salim, F., & Zhang, X. (2025). *RCAEval: A Benchmark for Root Cause Analysis of Microservice Systems with Telemetry Data*. Companion Proceedings of the ACM Web Conference 2025 (WWW '25). doi:10.1145/3701716.3715290. arXiv:2412.17015. **Sustituye a `[AIOps-2022]`** (decisión del 2026-11-17, ver §4.5) | C2 + C4 |
| 6 | `[Ping-2026-AnoMod]` | Ping, K., Bin Mazhar, H., Wang, Y., Song, Y., & Mäntylä, M. V. (2026). *AnoMod: A Dataset for Anomaly Detection and Root Cause Analysis in Microservice Systems*. MSR 2026. doi:10.1145/3793302.3793324. Datos: doi:10.5281/zenodo.18342898 | C2 |
| 7 | `[TADBench]` | *TADBench*, github.com/nkalgo/TADBench. **Sin artículo ni licencia visibles** | C2 + C4 |
| 8 | `[Bakhtin-2025-LO2]` | Bakhtin, A., Nyyssölä, J., Wang, Y., Ahmad, N., Ping, K., Esposito, M., Mäntylä, M., & Taibi, D. (2025). *LO2: Microservice API Anomaly Dataset of Logs and Metrics*. PROMISE '25, 1–10. doi:10.1145/3727582.3728682 | C2 |
| 9 | `[Fang-2026-RCA]` | Fang, A., Zhang, S., Yang, Y., Wu, H., Xu, J., Wang, X., Wang, R., Wang, M., Lu, Q., & He, P. (2026). *Rethinking the Evaluation of Microservice RCA with a Fault Propagation-Aware Benchmark*. Proc. ACM Softw. Eng. 3 (FSE), 1605–1627. doi:10.1145/3797100. arXiv:2510.04711 | C2 + C3 |
| 10 | `[Sun-2024-MicroServo]` | Sun, Y., Wang, J., Li, Z., Nie, X., Ma, M., Zhang, S., Ji, Y., Zhang, L., Long, W., Chen, H., Luo, Y., & Pei, D. (2024). *A Scenario-Oriented Benchmark for Assessing AIOps Algorithms in Microservice Management*. arXiv:2407.14532. **Sede: el artículo no la indica** | C2 + C3 |

Nota sobre la #10: hay una herramienta relacionada del mismo primer autor, *AIOpsArena*, presentada
en la SANER 2025 (Tool Demo). Solo apareció en una búsqueda y **no se ha leído**; no es la misma
publicación.

---

## 4. Fichas

### 4.1 NAB — C1

- **D1/D3.** Mezcla de series reales y artificiales. Hay 58 ficheros de 1 000 a 22 000 instancias,
  365 551 puntos en total (**V**, artículo). Los artificiales «test anomalous behaviors not yet
  represented in the corpus's real data» (**V**). **Cómo** se generaron los artificiales: — en lo
  leído.
- **D7.** Etiquetado a mano con un procedimiento documentado y un algoritmo que combina las
  etiquetas de varios anotadores (**V**). La ventana de anomalía mide «10% the length of a data
  file, divided by the number of anomalies»; los autores dicen que el resultado no es sensible a
  ese valor entre 5 % y 20 % (**V**). La categoría `realKnownCause` no tiene etiquetado manual
  porque la causa es conocida (**R**).
- **D8.** Univariado: «single-valued metrics» (**R**).
- **D9/D10.** No aplica: no hay grafo ni estado compartido.
- **Evaluación.** Puntuación con ventanas, función de puntuación y perfiles de aplicación (*Standard*,
  *Reward Low FP*, *Reward Low FN*) (**V**/**R**).
- **D12.** TranAD excluye `nyc_taxi` porque sus etiquetas son «reportedly incorrect» (**V**, TranAD §4.1).

### 4.2 DeathStarBench — C3

- **D1/D2.** Aplicaciones de extremo a extremo. Servicios únicos según la Tabla 1 (**V**): Social
  Network 36, Movie Reviewing 38, E-commerce 41, Banking 34, Swarm Cloud 25, Swarm Edge 21. Carga
  «generated by real users of the services, and synthetic loads generated by open-loop workload
  generators» (**V**, §2).
- **D3–D7.** **No hay inyección de fallos ni anomalías etiquetadas** (— en el artículo leído). Es un
  banco para caracterizar rendimiento.
- **D8.** Trazado propio a nivel de RPC, similar a Zipkin, almacenado en Cassandra (**V**, §3.7).
- **D9.** Aplicaciones fijas; la complejidad **no se varía paramétricamente** (**I**: el artículo
  compara aplicaciones distintas).
- **D10.** Estado presente como back-ends memcached + MongoDB (y MySQL o RabbitMQ en algunas
  aplicaciones) (**V**, §3). **Es la única fuente que documenta propagación desde un componente con
  estado:** «a seemingly negligible bottleneck in memcached can cause the front-end NGINX service to
  saturate» (**V**, Fig. 17, §6), y «once the back-end service at the top experiences high tail
  latency, the hotspot propagates to its upstream services» (**V**, §6). Esa propagación ocurre **a
  lo largo de la dependencia de llamada**, no entre servicios que no se llaman. Si cada servicio
  tiene su propio memcached/MongoDB o si los comparte: las figuras sugieren pares por servicio
  (**I**), el texto no lo dice (—).

### 4.3 µBench — C3

- **D1/D2.** Aplicaciones *dummy* declaradas en `servicegraph.json` y `workmodel.json` (**R**).
  Carga estocástica con llegadas exponenciales, o dirigida por trazas, con 29 + 29 aplicaciones
  derivadas de trazas de Alibaba (**R**). El manual aclara que el *workmodel* **no** se deriva de
  esas trazas (**R**).
- **D3–D7.** **No hay inyección de fallos ni etiquetas** (— en lo leído).
- **D4 (recursos).** Funciones de estrés de CPU (`compute_pi`), memoria, disco y *sleep*; además
  `workers`, `threads`, `replicas` y `cpu/memory-requests/limits` por servicio (**R**).
- **D9. Es la única fuente con generación paramétrica de topología:** el ServiceGraphGenerator
  crea grafos aleatorios por el modelo Barabási-Albert con los parámetros `vertices`, `power`,
  `zero_appeal`, `seq_len`, `external_service_groups` y `service_probability` (**R**). La
  profundidad y la anchura **no** son parámetros directos (—).
- **D10.** Bases de datos como *sidecar* (ej. `mongo:4.4.9`) con el parámetro `dbs` en el
  generador (`nodb`, `sdb1`, `sdb2`) (**R**). La función `mongo_fun` está marcada «(TODO)» (**R**).
  Si una BD se comparte entre servicios: —.
- **D11.** El artículo TPDS no se leyó (**✗**). Todo lo anterior sale del repositorio.

### 4.4 GAIA / MicroSS — C2

- **D1/D2.** «business simulation system MicroSS», escenario de inicio de sesión con código QR
  (**R**). Número de servicios y generador de carga: —. Anomalías «by controlling the users'
  behaviors and mimicking the wrong manipulations» (**R**).
- **D6.** Único tipo visible: `[memory_anomalies]`, en un ejemplo que «lasts 600 seconds and use 1g
  memory» (**R**). Lista completa: —.
- **D7.** Carpeta `run` con «system log and anomaly injection records», campos `datetime | service
  | message` (**R**). `[Fang-2026-RCA]` excluye GAIA de su comparación por «inconsistencies in
  ground-truth annotations» (**V**, Fang §3.2.2, nota 1).
- **D8.** Métricas (Metricbeat), trazas (OpenTracing) y logs. Más de 6 500 métricas, 7 M de líneas
  de log, dos semanas (**R**).
- **D10.** El *changelog* menciona monitorización de Zookeeper, Redis y MySQL sin relacionarla con
  fallos; aparecen servicios llamados `dbservice1/2` (**R**). Inyección sobre estado: —.
- **D11.** Licencia **contradictoria**: el cuerpo del README dice Apache 2.0 y la barra lateral
  GPL-2.0 (**R**). La documentación oficial no fue accesible (**✗**).

### 4.5 RCAEval — C2 + C4 *(sustituye a AIOps Challenge 2022)*

**Por qué se sustituye.** El AIOps Challenge 2022 no se podía codificar: no hay repositorio público
de datos y el sitio de la competición no respondió. Solo el script de evaluación confirma que el
*ground truth* tiene las columnas `timestamp`, `cmdb_id` y `failure_type` (**R**). Que el sistema
fuera HipsterShop no se verificó. Se sustituye por RCAEval porque es público, inyecta fallos sobre
microservicios con trazas, y `[Fang-2026-RCA]` lo analiza (RE2/RE3, Tabla 3). El artículo del
mismo grupo que la organización pide citar, Li et al. 2022, entra en la ronda de *snowballing*
(§11.6). Quedó fuera de la semilla porque describe los retos de 2018–2020, no el de 2022.

- **D1.** Tres sistemas sobre Kubernetes: Online Boutique (12 servicios), Sock Shop (15) y Train
  Ticket (64) (**V**, §3.1, §3.3).
- **D2.** «a random load of 10–200 requests per second» (**V**, §3.3). Herramienta y variación
  temporal: —.
- **D3/D4/D6.** Once tipos (**V**, §3.2):
  - **Recurso**, con stress-ng: CPU, MEM, DISK y SOCKET.
  - **Red**, con `tc`: DELAY y LOSS (también llamada DROP).
  - **Código**, modificando el fuente: F1 parámetros incorrectos, F2 parámetros ausentes,
    F3 llamada omitida, F4 retorno incorrecto y F5 manejador de excepción ausente.

  Por dataset: RE1 tiene CPU, MEM, DISK, DELAY y LOSS; RE2 suma SOCKET; RE3 tiene F1–F5 (**V**, §3).
- **D5.** Un fallo en «a randomly selected running service». Duración, intensidad, periodo normal
  y redespliegue: — (**V**). Cinco repeticiones por par fallo–servicio en RE1 y tres en RE2 (**V**).
- **D7.** Servicio raíz más **indicador raíz**: la métrica de recurso, la latencia, la métrica de
  errores, o la traza de pila del log en RE3 (**V**, §3.2). Etiqueta temporal: —. La verificación
  de datos la hizo «a DevOps engineer» (**V**, §3.3). Filtro de validez por síntoma: —.
- **D8.** RE1 solo métricas; RE2 y RE3 métricas, logs y trazas (**V**, §3). Intervalo de muestreo: —.
- **D9.** Topologías fijas; el grafo de llamadas no se publica (—).
- **D10.** Fallos sobre BD, caches o colas: —. Lo único cercano es «resource usage of co-located
  containers» (**V**, §3.2).
- **D11.** 735 casos (375 + 270 + 90), con código y datos en GitHub y en PyPI (**V**). Licencia de
  los datos: —.
- **Inconsistencias internas (V):**
  - Rango de métricas de RE2: 77–327 en el texto, 77–376 en la Tabla 2.
  - La red se llama DROP en §3.2 y LOSS en el resto.
  - La Tabla 6 dice «eight baselines» en el título y tiene 11 filas.
  - El texto llama «best» al Avg@5 de CIRCA y RCD, pero BARO tiene un valor más alto en la misma
    tabla.

### 4.6 AnoMod — C2

- **D1/D2.** SocialNetwork (21 servicios) y TrainTicket (41) sobre Kubernetes (**V**, §2.1/§2.4).
  La carga son los «success tests» de EvoMaster, pruebas de caja negra; tasa y variación: — (**V**).
- **D3/D4/D6.** Tabla 2, cuatro niveles (**V**):
  - *Performance*: CPU Contention · Network Performance Degradation · Disk I/O Stress.
  - *Service*: Service Instance Failure · Service Communication Failure · Service Response Failure.
  - *Database*: Cache Pressure · Connection Pool Exhaustion · Transaction Issues.
  - *Code*: Manipulating Method Return Values · Method Execution Delay · Injecting Exceptions.

  Mecanismo: ChaosMesh para los tres primeros niveles y la JVM sandbox de ChaosBlade para el de
  código (**V**). Se inyecta en «services with the widest impact based on system dependency
  relationships» (**V**).
- **D5.** La anomalía se activa «before the workload starts» y se termina al acabar la carga. El
  sistema se **redespliega** entre casos (**V**). Duración e intensidad: —.
- **D7.** Cada caso va a una carpeta con el nombre de la anomalía (**V**). Servicio raíz y ventana
  como campos explícitos: —.
- **D8.** Logs, métricas, trazas, respuestas de la API y **cobertura de código** (**V**).
- **D10.** **Es la única fuente con una categoría de fallos sobre la base de datos** (Cache Pressure,
  Connection Pool Exhaustion vía retardo de red, Transaction Issues) (**V**). Qué BD es, si la
  comparten varios servicios y si se etiqueta el efecto cruzado: — (**V**).
- **Inconsistencia interna.** La §3 habla de «24 anomaly cases» y la Tabla 2 tiene 12 tipos (**V**).

### 4.7 TADBench — C2 + C4

- Agrega **cinco datasets de trazas**: TrainTicket, GAIA, AIOps2020, AIOps2022 y AIOps2023 (**R**),
  y siete métodos: Multimodal LSTM `[Nedelkoski-2019]`, TraceAnomaly, CRISP, TraceCRL, PUTraceAD,
  TraceVAE y GTrace (**R**).
- **D7.** Esquema unificado por *span* (`anomaly`, `latency`, `structure`, `root_cause`) y por traza
  (`anomaly_type`: normal, latencia, estructura o ambas) (**R**).
- Origen y mecanismo de inyección de cada dataset: — (**R**). AIOps2023 aparece en la tabla del
  README pero no en la carpeta `Datasets/` (**R**).
- **Interés para el banco:** en la práctica es la vía de acceso a los datos de los AIOps Challenge,
  incluido el de 2022.

### 4.8 LO2 — C2

- **D1.** Light-OAuth2: «7 microservices and a MySQL database» (**V**, §3.1). Los autores lo llaman
  sistema de producción, pero se ejecutó «hourly on our research server as a cronjob» (**V**, §3.3);
  es un banco (**I**).
- **D2.** Locust. Corrida normal de 60 s y corridas con error de 10 s. Las tareas se eligen «with
  equal probability» y la variación de carga **no es diseñada** (**V**, §3.3, §10).
- **D3/D6. Anomalía por mal uso de la API, no por inyección:** 53 tareas de error, una por corrida
  (Tabla 4: 400, 401 y 404 de cliente, código de autorización, PKCE, servicio, token y usuario)
  (**V**). Explícito: «We did not attempt fault injection» (**V**, §3.3).
- **D7.** Etiqueta **por corrida y por prueba**; las marcas de tiempo de Locust sirven de *ground
  truth* temporal (**V**, §4.4, §5.1). 1 740 corridas, 540 GB (**V**).
- **D8.** Logs DEBUG (≈657 000 ficheros) y 485 métricas de node-exporter. Las trazas son de un solo
  *span* y no se analizan (**V**, §4.3).
- **D10.** Un único MySQL. La BD «was reset for each test run» (**V**, §10). No hay fallos sobre la
  BD (**V**). Lo que hace **relevante** a esta fuente: plantea como **pregunta abierta** «How to
  determine the root cause when a single error causes anomalies on multiple services?» (**V**, §6).
- **Inconsistencia interna.** Muestreo de 5 s en §3.4 frente a pasos de 10 s en el Listado 2 (**V**).

### 4.9 Fang et al. 2026 — C2 + C3

- **D1/D2.** TrainTicket, 50 servicios, sobre Kubernetes (1 nodo maestro y 6 *workers*). Generador
  propio con máquina de estados («models a user workflow as a directed graph»), 16,47 QPS de media y
  37,6 de máximo (**V**, §4.2–§4.3, §6.1.2).
- **D3/D6.** 31 tipos con ChaosMesh y agentes JVM (**V**, §4.4):
  - *Resource*: PodKill, PodFailure, ContainerKill, MemoryStress, CPUStress.
  - *Network*: Delay, Loss, Duplicate, Corrupt, Bandwidth, Partition.
  - *HTTP*: ReqAbort, RespAbort, ReqDelay, RespDelay, RespReplaceBody, RespPatchBody,
    ReqReplacePath, ReqReplaceMethod, RespReplaceCode.
  - *Code (JVM)*: Latency, Return, Exception, GC, CPUStress, MemoryStress, MySQLLatency,
    MySQLException.
  - *DNS*: DNSError, DNSRandom.
  - *Time*: TimeSkew.

  Seis tipos se descartan y quedan 25. **El número de categorías es inconsistente en el texto:**
  6 en el resumen, 7 en §4.4 y §4.8 (**V**).
- **D5.** Ciclos de 4 min normales + 4 min de fallo, redespliegue tras cada inyección (**V**,
  §5.3). Espacio de parámetros discretizado de más de 10¹⁶ configuraciones, muestreo aleatorio
  estratificado (**V**, §4.4, §4.8).
- **D7. Filtro de validez:** un caso se acepta «if and only if it produces a discernible anomaly at
  the system's entry points» (**V**, §4.7). Quedan 1 430 de 9 152 inyecciones; el 84,4 % no
  produjo anomalía (**V**). La etiqueta se deriva de los parámetros de inyección, con jerarquía
  servicio > pod > contenedor, pero el estudio usa solo el nivel de servicio (**V**, §4.6).
  Etiqueta de camino de propagación: —.
- **Tipología de casos (V, §3.2.3).** Es el hallazgo más útil para el banco:
  - **Tipo I:** síntoma solo en el servicio inyectado.
  - **Tipo II:** sin síntoma pronunciado.
  - **Tipo III:** síntoma mayor en otro servicio.

  En 11 subconjuntos de datasets previos (Nezha, Eadro, AIOps-2021 y RCAEval RE2/RE3), los tipos
  I + II suman **0,86** (Tabla 3). Además, «seven datasets max out at just 2-3 hops» (**V**). El
  resumen habla de «four widely used public benchmarks» para otra comparación, y el 86 % no sale de
  esos cuatro (**V**).
- **D9.** Profundidad máxima 7 frente a 2–4 en los demás (**V**, §6.1.2). Una sola topología: la
  complejidad no se varía.
- **D10.** El estado aparece solo como **cliente**: MySQLLatency y MySQLException inyectados en la
  JVM del servicio (**V**). Caches y colas: —. Propagación por recurso compartido en vez de por
  llamada: —.
- **Limitación declarada.** Excluye a propósito los *gray failures* en favor de la «operational
  relevance» (**V**, §4.7).

### 4.10 MicroServo — C2 + C3

- **D1.** Online Boutique sobre Kubernetes (**V**, §III-B). Número de servicios: —.
- **D2.** Generador de carga: — (**V**: el artículo no lo describe).
- **D3/D6.** ChaosMesh con cinco tipos: CPU Stress, Memory Stress, Pod Failure, Network Delay y
  Network Loss (**V**, Tabla I). IO y HTTP quedan como trabajo futuro (**V**).
- **D5.** Inyección inmediata o programada, con inicio y duración (**V**, §III-A). Intensidad y
  forma: —.
- **D7.** Ground truth: —. Solo da conteos: escenario 1 con 226 casos, escenarios 2 y 3 con 12
  (**V**, §IV-A).
- **D8.** Métricas cada 15 s (17 de contenedor y 10 de servicio), logs y trazas (**V**).
- **D9.** Aquí un «escenario» es la orquestación de fallos, no la topología (**V**, §I). La
  complejidad no se varía.
- **D10.** —.
- **Aportación propia:** evaluación **en línea**, con algoritmos desplegados en contenedores e
  intercambiables en caliente, frente a datasets fuera de línea (**V**).

---

## 5. Matriz comparativa (primera pasada)

> La tabla consolidada, que incluye las fuentes de la ronda (§11) y los datasets de los modelos,
> está en `19-tabla-comparativa-estado-del-arte.md`. Esta matriz solo cubre la semilla.

`—` = la fuente no lo indica · `✗` = no accesible. La columna del banco separa **hoy** de **decl.**

| | NAB | DSB | µBench | GAIA | RCAEval | AnoMod | TADB | LO2 | Fang | MicroServo | **banco** |
|---|---|---|---|---|---|---|---|---|---|---|---|
| D1 normalidad | real + artificial | banco | banco | banco simulado | banco (3 sistemas) | banco | agregado | banco | banco | banco | banco k3s, 4 arquitecturas |
| D2 carga | n/a | usuarios reales + open-loop | exponencial / trazas | — | aleatoria 10–200 rps | EvoMaster | — | Locust uniforme | máquina de estados ~16 QPS | — | **hoy:** λ(t) diaria con reloj simulado (curva `laboral`) |
| D3 mecanismo | manual / artificial | ninguno | ninguno | inyección + comportamiento de usuario | stress-ng + `tc` + cambio de código | ChaosMesh + ChaosBlade | — | mal uso de la API | ChaosMesh + JVM | ChaosMesh | **decl.:** motor en caliente + Chaos Mesh + generador · **hoy:** 1 de 68 campañas |
| D4 capas | n/a | n/a | n/a | — | recurso, red, código | 4 niveles, con BD | — | API (L3) | 6–7 categorías | recurso + red | **decl.:** L1/L2/L3 (19 tipos, 17 mecanismos) |
| D5 forma | ventana | n/a | n/a | 600 s (ejemplo) | — | dura toda la carga | — | 10 s | 4 min | inicio + duración | **decl.:** pico, rampa y escalón sin retorno, con intensidad relativa al nodo |
| D7 etiqueta | ventana manual | n/a | n/a | log `run` (inconsistente según Fang) | servicio + indicador raíz | carpeta por caso | span y traza | corrida | servicio, filtrado por síntoma | — | **decl.:** `banco.campanas` con control negativo en el mismo nodo |
| D8 modalidades | 1 serie | trazas RPC | métricas + Jaeger | M + L + T | M (RE1); M + L + T (RE2/3) | M + L + T + API + cobertura | T | L + M | M + L + T + red | M + L + T | trazas de Envoy por petición (`banco.trazas`) |
| D9 complejidad paramétrica | n/a | no | **sí (BA)** | no | no (3 sistemas fijos) | no | no | no | no | no | **sí: vector declarado, 4 niveles** |
| D10 inyección sobre estado | n/a | no (caracterización) | no | — | — | **sí (BD)** | — | no | sí, en el cliente MySQL | — | **decl.:** posible sobre `cache`; ninguna campaña la apunta |
| D10 efecto entre servicios que no se llaman | n/a | no | no | — | — | — | — | **pregunta abierta** | — | — | **diseñado** (`arq-d`, H = 3) |
| D11 regenerable | no | sí | sí | no | código + datos | scripts | no | scripts | framework | plataforma en línea | sí (manifiesto + Helm) |

---

## 6. Apartado especial: los datasets de los cuatro modelos de Fase 7

### 6.1 Qué dataset usa cada modelo (verificado)

| dataset | USAD | OmniAnomaly | GDN | TranAD | tipo | anomalías |
|---|:--:|:--:|:--:|:--:|---|---|
| SWaT | ✔ V | — | ✔ V | ✔ V | sistema ciberfísico (CPS), 51 sensores y actuadores | **ataques lanzados** sobre el banco físico |
| WADI | ✔ V | — | ✔ V | ✔ V | CPS, 123 o 127 variables | ataques |
| SMD | ✔ V | ✔ **R** | — | ✔ V | servidores, 28 máquinas × 38 métricas | ✗ (artículo de origen no leído) |
| SMAP | ✔ V | ✔ **R** | — | ✔ V | telemetría de satélite NASA | **reales**, etiquetadas por expertos desde informes ISA |
| MSL | ✔ V | ✔ **R** | — | ✔ V | telemetría del rover Curiosity | reales |
| NAB | — | — | — | ✔ V | univariado, varios dominios | manuales + artificiales |
| UCR | — | — | — | ✔ V | univariado | — |
| MBA | — | — | — | ✔ V | ECG (MIT-BIH) | — |
| MSDS | — | — | — | ✔ V | **sistema distribuido**: trazas, logs y métricas | — |
| Orange (interno) | ✔ V | — | — | — | 33 variables de la red publicitaria de Orange | etiquetadas por expertos desde informes de incidentes; **no público** |

OmniAnomaly está marcado **R**: sale del README del repositorio oficial, porque el artículo no fue
accesible.

### 6.2 Fichas breves

- **SWaT.** «Scaled-down, high-fidelity, industry-compliant emulation of a modern water treatment
  facility». A1: 11 días, **7 normales y 4 con ataques**, 41 ataques (**R**, iTrust; USAD §4.1
  coincide en los 7 + 4 días, **V**). Acceso **por formulario** con correo institucional y
  aceptación de términos (**R**).
- **WADI.** Extensión de SWaT para distribución de agua: 16 días, **14 normales y 2 con ataques**,
  15 ataques (**R**; **V** en USAD y GDN). Mismo acceso por formulario.
- **SMD.** «5-week-long dataset from a large Internet company», 28 máquinas, mitad para
  entrenamiento y mitad para prueba, con etiqueta por punto y **etiqueta de interpretación** (qué
  dimensiones contribuyen a cada anomalía) (**R**, README; USAD §4.1, **V**). Licencia MIT (**R**).
  Si las anomalías son reales o inyectadas, y quién las etiquetó: **✗**, no se pudo leer el
  artículo de OmniAnomaly.
- **SMAP / MSL.** 55 y 27 canales. Las anomalías son **reales**, «expert-labeled» desde informes
  *Incident Surprise, Anomaly* (ISA), y se dividen en **puntuales** (62) y **contextuales** (43)
  (**V**, Hundman 2018, Tabla 1). Cada canal es una telemetría más comandos codificados *one-hot*
  (**V**).
- **MSDS.** «distributed traces, application logs, and metrics from a complex distributed system»
  (**V**, TranAD §4.1). Referencia: Nedelkoski, S., Bogatinovski, J., Mandapati, A. K., Becker, S.,
  Cardoso, J., & Kao, O. (2020). *Multi-source distributed system data for AI-powered analytics*.
  ESOCC, Springer, 161–176 (**V**, cita en TranAD). **El artículo de origen no se ha leído.** Es el
  único dataset de los cuatro modelos que viene de un sistema distribuido.

### 6.3 Inconsistencias encontradas: hay que declararlas antes de comparar números

1. **El mismo dataset tiene tamaños distintos según el artículo.** SWaT: 496 800 / 449 919 filas en
   USAD y TranAD, pero 47 515 / 44 986 en GDN, que **submuestrea a 10 s por mediana y descarta las
   primeras 2 160 muestras** (**V**, GDN §4.1). WADI: 123 variables en USAD y TranAD, 127 en GDN.
   Los números publicados de los cuatro modelos **no son comparables directamente** entre sí.
2. **USAD se contradice sobre SMD:** el texto dice «m=33 metrics» y su Tabla 1 dice «28*38» (**V**).
3. **TranAD cuenta mal sus propios datasets:** el resumen dice «six», §4.1 dice «seven» y la
   Tabla 1 tiene **nueve** filas (**V**).
4. **Punto de ajuste (*point-adjust*).** USAD lo usa y lo declara; además reporta resultados sin él
   en SWaT y WADI (**V**, §4.3). GDN y TranAD no lo mencionan (— en el texto leído). OmniAnomaly:
   **✗**. Esto choca directamente con `[Kim-2022-PA]`.
5. **GDN aprende el grafo, no lo recibe.** «the graph edges … are initially unknown, and have to be
   learned», con *top-k* sobre *embeddings* aleatorios, k = 15 en SWaT y 30 en WADI. Un grafo
   previo es opcional y en los experimentos no se dice que se use (**V**, §1, §3.3–§3.4, §4.4).
   **Esto afecta a la hipótesis de Fase 7** de que GDN «consume el grafo explícitamente»
   (`artefactos-fase7/diseno-experimental…2026-09-26.md §3`) y de que «requiere explícitamente un
   grafo de dependencias» (descripción de `[Deng-2021-GDN]` en `01-marco-conceptual-y-citas.md:44`).
   Tal como está publicado, GDN **no consume** el grafo
   de llamadas del banco salvo que se le pase como conjunto de candidatos C_i. Hay que decidir si
   se le da o no.

### 6.4 Lectura para la tesis

Ninguno de los cuatro modelos se validó en su artículo sobre una topología de microservicios
declarada. Solo TranAD usa un sistema distribuido (MSDS), sin grafo explícito. GDN, el modelo
«de grafo», se validó **solo en sistemas ciberfísicos (CPS)**. El banco sería, por tanto, el
**primer** escenario donde se les mide frente a una topología conocida. Esto vale con la reserva
de §0: «primero» respecto a lo que esos cuatro artículos declaran, no respecto a toda la literatura
posterior que los usa.

---

## 7. Instrumentos metodológicos (ya en el plan, no son fuentes comparadas)

- `[Wu-2021-Benchmark]` da la lista de chequeo D12: trivialidad, densidad irreal, etiquetas
  erróneas y sesgo *run-to-failure*. TranAD la aplica para excluir Yahoo y `nyc_taxi` (**V**, §4.1,
  cita [55]; la identidad de [55] no se verificó).
- `[Kim-2022-PA]` sirve para juzgar el punto de ajuste (§6.3.4).
- `[Schmidl-2022-Eval]`, `[Wenig-2022-TimeEval]` y `[Garg-2021-Eval]` son el arnés de Fase 7. No se
  han releído en esta sesión.

---

## 8. Estado compartido: cómo lo tratan las fuentes

| fuente | ¿hay estado? | ¿se inyecta sobre él? | ¿se etiqueta el efecto en servicios sin llamada entre sí? |
|---|---|---|---|
| DeathStarBench | memcached, MongoDB (V) | no | no; documenta propagación **por la dependencia de llamada** (V) |
| µBench | *sidecar* de BD por parámetro (R) | no | no |
| GAIA | Redis/MySQL monitorizados (R) | — | — |
| AnoMod | BD sin nombrar (V) | **sí**: caché, *pool* de conexiones, transacciones (V) | — |
| LO2 | 1 MySQL (V) | no (V) | lo deja como **pregunta abierta** (V) |
| Fang | MySQL (V) | sí, **desde el cliente** (JVM) (V) | — |
| MicroServo, TADBench, RCAEval | — | — | — |
| *ronda:* TrainTicket (Zhou) | BD y Redis (V, §4) | **sí, como defecto de código:** F11, dos servicios escriben **el mismo valor en la BD** de forma asíncrona y sin control de orden (V, §4) | el fallo existe por el estado compartido; **si payment y cancel se llaman entre sí: —** |
| *ronda:* Li 2022, dataset CC | DB (Oracle), Redis monitorizado (V, Tabla 5) | **sí:** cerrar el puerto de la BD y bajar su límite de sesiones (V, Tabla 6) | — (solo «can propagate to other components», V, §5.1) |
| *ronda:* Eadro, Nezha, MSDS | — | — | — |
| **banco** | 1 Redis por arquitectura, aristas `shared-state` declaradas | **decl.**, no ejecutado | **diseñado:** `arq-d` acopla 3 servicios que nunca se llaman (H = 3) |

**Conclusión acotada a las 15 fuentes (semilla + ronda):**
- **Cuatro fuentes inyectan sobre el estado:**
  - AnoMod, desde la BD.
  - Fang, desde el cliente.
  - Li 2022 (CC), sobre la BD.
  - TrainTicket, como carrera de escritura en código (F11).
- **Ninguna** modela el estado compartido como **arista explícita** del grafo.
- **TrainTicket F11 es lo más cercano** al mecanismo de `arq-d`: dos servicios acoplados por un
  valor compartido. Pero es un fallo funcional (valor incorrecto), no de rendimiento, y no se
  etiqueta como dataset.
- **Ninguna** construye a propósito un acoplamiento entre servicios que no se llaman, con su
  efecto etiquetado.
- LO2 formula como problema abierto justo el caso que `arq-d` instrumenta.

Mientras el banco no ejecute una campaña sobre `cache`, esta diferencia es **de diseño, no de
resultado** (ver la conversación del 2026-11-17 sobre el vector: hoy el cache es un contador sin
contención).

---

## 9. Mecanismos que la semilla sugiere añadir

Cada uno con su fuente y con el estado en el banco. **Ninguno está decidido.**

| mecanismo | visto en | en el banco hoy | nota |
|---|---|---|---|
| **Filtro de validez por síntoma en la entrada** y clasificación Tipo I/II/III de cada campaña | Fang §4.7, §3.2.3 | no existe | Ataca directamente la crítica de trivialidad de `[Wu-2021-Benchmark]` y el riesgo de fallos invisibles. **Coste bajo:** es análisis sobre `banco.trazas` |
| Fallos sobre el estado: presión de caché, agotamiento del *pool* de conexiones, transacciones | AnoMod, Tabla 2 | `cache` sin campaña | Encaja con la arista `shared-state` y con H |
| Latencia o excepción **en el cliente** del estado | Fang (MySQLLatency/Exception) | no | Distingue «el cache está lento» de «el cliente lo ve lento» |
| Red: duplicado, corrupción, ancho de banda, partición | Fang | delay, pérdida y abort declarados | Chaos Mesh ya lo soporta |
| HTTP: reemplazo de cuerpo o código, *patch* | Fang | abort por endpoint (c-109) | Tiene firma bizantina; comparar con c-116 |
| DNS | Fang | no | — |
| Estrés de disco (E/S) | AnoMod, µBench | no; `io.max` no está aislado (`ESTADO-ACTUAL §2`) | **Riesgo:** contaminaría a las otras arquitecturas |
| Mal uso de la API (pruebas negativas) | LO2 | 4xx malformadas (c-104) | LO2 da un catálogo de 53 casos como referencia |
| Concurrencia del servidor (`workers`/`threads`) y réplicas | µBench | no | Ya anotado en `[Detti-2023-uBench]` |
| Evaluación en línea | MicroServo | no | Fuera del alcance actual; anotar como trabajo futuro |
| Modalidades adicionales (logs, métricas de contenedor) | AnoMod, Fang, GAIA | trazas de Envoy | Afecta a qué entra a los modelos, no a la generación |
| *Ronda:* defectos de código (retorno erróneo, excepción, parámetro omitido) | Nezha, RCAEval RE3 | no | Nezha muestra que no se ven en la latencia (§11.2) |
| *Ronda:* agotamiento de un *pool* compartido entre tipos de petición | TrainTicket F5 | no | Interferencia por recurso compartido **dentro** de un servicio: complementa H, que mide el acoplamiento **entre** servicios |
| *Ronda:* escrituras concurrentes sin orden sobre el mismo valor | TrainTicket F11 | no; el cache solo hace INCR/GET | Es la versión funcional del acoplamiento de `arq-d` |
| *Ronda:* cerrar el puerto del estado o bajar su límite de sesiones | Li 2022 (CC) | no | Aplicable al Redis del banco |
| *Verificación §13:* **intervalo de efecto extendido** (EEI) además de la ventana de inyección; termina cuando las métricas vuelven a la normalidad o queda nulo si no vuelven | Exathlon, App. B.3 | no; la etiqueta es la ventana de la campaña | Da etiqueta propia al escalón sin retorno y a los efectos retardados a través del cache |
| *Verificación §13:* publicar los **rangos** de duración e intensidad junto a las campañas | AIOps2025, §4.1 | parámetros en el YAML de cada campaña | Coste casi nulo; hace comparable la intensidad |

---

## 10. Pendientes

1. ~~AIOps Challenge 2022~~ **Resuelto el 2026-11-17:** se sustituye por RCAEval (§4.5).
2. **Artículos no leídos:**
   - OmniAnomaly KDD'19: origen y etiquetado de SMD.
   - µBench, artículo TPDS.
   - MSDS (Nedelkoski 2020): solo se leyó la ficha de Zenodo (§11.5).
   - Goh 2016 (SWaT) y Ahmed 2017 (WADI).
   - Fang §6.2.3–§9 en texto literal.
   - De la verificación dirigida (§13): GAMMA (Somashekar et al., WWW'24), la única pista abierta
     sobre D5; LEMMA-RCA App. B.3 y J y CausalRCA §IV, leídos solo como resumen (**S**).
3. ~~Ronda de *snowballing*~~ **Hecha (§11). Fue la única ronda:** no habrá una segunda.
4. **Decisión sobre GDN, aplazada a Fase 7:** ¿se le da el grafo declarado como candidatos C_i, o
   aprende el suyo? (§6.3.5).
5. Pasar las claves nuevas a `01-marco-conceptual-y-citas.md` cuando se den por buenas.

---

## 11. Ronda única de *snowballing*

### 11.1 Selección

De la lista de candidatos del §10 original, RCAEval pasó a la semilla y tres entraron a la ronda
(Nezha, Eadro y TrainTicket). Los otros dos puestos los ocupan MSDS, que estaba en la lista de
artículos sin leer, y Li et al. 2022, que citaba la ficha del AIOps Challenge:

| candidato | decisión | motivo |
|---|---|---|
| RCAEval | **a la semilla** (sustituye a AIOps 2022) | — |
| Nezha | **S1** | inyecta defectos de código además de recursos; usa trazas |
| Eadro | **S2** | es la única que evalúa **detección** por ventana, no solo RCA |
| TrainTicket (Zhou et al.) | **S3** | es el sistema sobre el que trabajan AnoMod, Fang, RCAEval, Eadro y Nezha; trae una taxonomía de fallos industriales |
| MSDS | **S4** | estaba pendiente (§10.2); es el único dataset de los cuatro modelos que viene de un sistema distribuido |
| Li et al. 2022 | **S5** | es el artículo que la organización del AIOps Challenge pide citar; mantiene esa línea tras descartar 2022 |
| Online Boutique | descartado | es una aplicación de demostración sin artículo; ya está cubierta como sistema en RCAEval, Nezha y MicroServo |
| AIOpsArena | descartado | es del mismo primer autor que MicroServo y se solaparía; no se leyó |
| timeseriesbench | descartado | no se localizó su origen en lo leído |

Referencias:
- **S1** `[Yu-2023-Nezha]` Yu, G., Chen, P., Li, Y., Chen, H., Li, X., & Zheng, Z. (2023).
  *Nezha: Interpretable Fine-Grained Root Causes Analysis for Microservices on Multi-modal
  Observability Data*. ESEC/FSE '23, 553–565. doi:10.1145/3611643.3616249 (DOI y páginas tomados
  de unpaywall y researchr; la cabecera ESEC/FSE '23 se verificó en el PDF).
- **S2** `[Lee-2023-Eadro]` Lee, C., Yang, T., Chen, Z., Su, Y., & Lyu, M. R. (2023). *Eadro: An
  End-to-End Troubleshooting Framework for Microservices on Multi-source Data*. ICSE 2023.
  arXiv:2302.05092. *La sede no aparece en la versión leída; viene de la página de arXiv.*
- **S3** `[Zhou-2021-TrainTicket]` Zhou, X., Peng, X., Xie, T., Sun, J., Ji, C., Li, W., & Ding, D.
  (2021). *Fault Analysis and Debugging of Microservice Systems: Industrial Survey, Benchmark
  System, and Empirical Study*. IEEE TSE 47(2), 243–260. doi:10.1109/TSE.2018.2887384. *El volumen
  y el DOI vienen de resultados de búsqueda; el PDF leído es un preprint con la cabecera de plantilla
  «VOL. 14, NO. 8, AUGUST 2018».*
- **S4** `[Nedelkoski-2020-MSDS]` Nedelkoski, S., Bogatinovski, J., Mandapati, A. K., Becker, S.,
  Cardoso, J., & Kao, O. (2020). *Multi-source Distributed System Data for AI-Powered Analytics*.
  ESOCC 2020, Springer, 161–176. Datos: doi:10.5281/zenodo.3549604, CC BY 4.0.
- **S5** `[Li-2022-AIOpsData]` Li, Z., Zhao, N., Zhang, S., Sun, Y., Chen, P., Wen, X., Ma, M., &
  Pei, D. (2022). *Constructing Large-Scale Real-World Benchmark Datasets for AIOps*.
  arXiv:2208.03938.

### 11.2 S1 — Nezha (C2)

- **D1.** OnlineBoutique y TrainTicket sobre Kubernetes, en 12 VM (**V**, §5.1). TrainTicket con
  41 microservicios (**V**, §5.3.1).
- **D2.** Generador de carga: —.
- **D3/D6.** CPU contention y network jam, más defectos de código «error return» y «exception»
  inyectados con *fault injectors* específicos por lenguaje (Java, Go, Python), sin reiniciar el
  servicio (**V**, §5.1).
- **D5.** «each fault duration to 3 minutes», un fallo por microservicio (**V**). En total 56 fallos
  en OnlineBoutique (42 de recurso y 14 de código) y 45 en TrainTicket (20 y 25) (**V**).
- **D7.** Servicio inyectado; a nivel interno, la región de código o el tipo de recurso
  (**V**, §5.3.1–§5.3.2).
- **D8.** Trazas con OpenTelemetry y Tempo, logs con Promtail y Loki, métricas con cAdvisor, Istio y
  Prometheus (**V**).
- **Hallazgo relevante para el banco (V, §5.3.1):** «the error return and exception faults do not
  manifest as anomalies in latency». Los métodos basados solo en latencia de trazas no los ven. Esto
  aplica a las campañas del banco con firma de error (c-104, c-109, c-116): habrá que mirar el
  código de estado de Envoy, no solo la latencia (**I**).
- **D10.** —.

### 11.3 S2 — Eadro (C2)

- **D1.** TrainTicket (41 microservicios) y SocialNetwork (21), en contenedores Docker (**V**, §V-A1).
- **D2.** Dos «request simulators» propios a tasa uniforme: 0,2–0,5 rps en TT y 2–3 rps en SN
  (**V**, §V-A2).
- **D3/D6.** ChaosBlade: CPU *hog*, retardo de red y pérdida de paquetes (**V**, §V-A2).
- **D5.** Es el calendario mejor documentado de la ronda (**V**, §V-A2):
  - Periodo normal: 7 h en TT y 1,2 h en SN.
  - Fallos de 10 min en TT y 2 min en SN.
  - Intervalo entre inyecciones: 2 min en TT y 0,5 min en SN.
  - Inyecciones: 162 en TT y 72 en SN.
- **D7.** «if a fault is injected, then the current observation window is abnormal» (**V**, §V-E):
  **etiqueta por ventana derivada de la inyección**, el mismo principio que `banco.campanas`.
- **D8.** Jaeger, cAdvisor + Prometheus por segundo, y EFK para logs (**V**). Advierte que
  «Trace-based methods can only detect anomalies yielding an enormous impact on invocations»
  (**V**, §V-E).
- **D9.** El grafo se construye a partir de las trazas y no se publica (**V**).
- **D10.** —. La propagación se trata solo a lo largo de dependencias entre servicios (**V**, §III).

### 11.4 S3 — TrainTicket, Zhou et al. (C3)

- **D1.** 41 microservicios de negocio «without counting all database and infrastructure
  microservices». Cuatro lenguajes (Java, Python, Node.js y Go). Usa invocaciones síncronas,
  asíncronas y colas de mensajes (**V**, §4).
- **D3/D6.** 22 fallos industriales **replicados** a partir de una encuesta a 16 participantes,
  transfiriendo «the fault mechanisms from the original systems to the benchmark system» (**V**,
  §3–§4). Taxonomía por causa raíz: *Internal*, *Interaction* y *Environment*; y por efecto:
  *Functional* y *Non-Functional*. La mayoría son funcionales: 9 de interacción funcional, 6
  internos funcionales (**V**, Tabla 3).
- **Fallos ligados a estado o recurso compartido (V, §4):**
  - **F11:** «two microservices (payment service and cancel service) that asynchronously set the
    same value in the database. Due to the missing of sequence control, the two microservices may
    set the value in a wrong sequence».
  - **F5:** un *thread pool* compartido por dos tipos de petición. La carga alta de uno hace que el
    otro falle por *timeout*. Es **interferencia entre flujos a través de un recurso compartido**.
  - **F12:** estado interno de una instancia (`admDepStation`) que hace fallar peticiones que pasan
    por instancias con y sin estado.
  - **F1:** mensajes asíncronos sin control de orden.
- **D7/D8.** **No es un dataset etiquetado.** Es un sistema con ramas de código por fallo, para
  estudios de depuración. Usa una herramienta propia de trazado de ejecución (**V**, §5).
- **Inconsistencia entre fuentes:** el número de servicios de TrainTicket es 41 aquí y en
  AnoMod, Eadro y Nezha, 50 en Fang y 64 en RCAEval (**V** en cada una). Son versiones o conteos
  distintos del mismo sistema, así que al citarlo hay que dar la versión.

### 11.5 S4 — MSDS (C2), solo ficha de datos

- **D1/D2.** OpenStack bajo dos cargas: peticiones secuenciales y concurrentes (**R**, README). Se
  menciona Rally (**R**).
- **D3/D7.** «workload and fault scripts together with the Rally report which can serve as ground
  truth» (**R**). **Qué fallos se inyectan, dónde y con qué forma: ✗** (no se leyó el artículo).
- **D8.** Trazas, logs y métricas. Logs y métricas en CEST, trazas en UTC (**R**): eso es un riesgo
  de desalineación temporal para quien lo use. Unos 650 MB comprimidos (**R**, Zenodo).
- **D10.** —.
- **Consecuencia para §6:** el único dataset «de sistema distribuido» que usa TranAD sigue sin
  mecanismo de fallo verificado.

### 11.6 S5 — Li et al. 2022, AIOps Challenge 2018–2020 (C1 + C2)

- **Tres datasets (V, §3–§5):**
  - **AA** (2018): detección de anomalías en KPI. 27 KPI de empresas de Internet, anomalías
    **reales** etiquetadas a mano por ingenieros.
  - **BB** (2019): localización multidimensional. 400 fallos **sintéticos** sobre datos de Suning,
    generados con *generalized ripple effect* y magnitud aleatoria, más ruido gaussiano.
  - **CC** (2020): diagnóstico. 169 fallos **inyectados** en un sistema de producción de China
    Mobile Zhejiang, con «ground-truth time points and root causes».
- **D3/D6 en CC (V, Tabla 6).** Siete tipos:
  - BD: *close* (cerrar el puerto de escucha) y *session limit* (bajar el límite de sesiones).
  - Contenedor: CPU con stress-ng; delay y loss con `tc`.
  - Nodo físico: delay y loss.
- **D8.** CC entrega trazas, KPI y métricas (Docker, Linux, Oracle, Redis) (**V**, Tablas 4–5).
- **D9.** Componentes de cinco clases (OSB, service, DB, Docker y OS). La figura de topología no se
  leyó (es imagen) (**V** / ✗).
- **Inconsistencia interna (V):** las empresas de AA se listan distinto en §1 y §3.2.
- **Justificación declarada de la inyección:** «it is hard to collect so many real-world failures
  with ground-truth root causes» (**V**, §5.2). Es el mismo argumento que sostiene el banco.

---

## 12. Análisis de relevancia para acotar la comparativa

### 12.1 Criterios

Se juzga cada fuente contra lo que la tesis afirma del banco: generar anomalías **etiquetadas** en
**trazas** de microservicios cuya **complejidad varía de forma declarada**, con **estado
compartido** y **formas temporales** distintas, para comparar cuatro detectores en Fase 7.

| criterio | pregunta |
|---|---|
| **R1** objeto | ¿microservicios con fallos inyectados **y** un corpus etiquetado? |
| **R2** modalidad | ¿entrega trazas por petición, la única modalidad del banco? |
| **R3** eje distintivo | ¿aporta evidencia a D5 (forma), D9 (complejidad), D10 (estado) o D7/D12 (validez de la etiqueta)? |
| **R4** Fase 7 | ¿es un dataset donde se publicaron los cuatro modelos? |
| **R5** evidencia | ¿se leyó en el texto primario (V), o solo en el repositorio (R) o no se leyó (✗)? |

Categorías resultantes:
- **A, núcleo:** entra en la matriz comparativa de la tesis.
- **B, contraste por eje:** se cita solo contra una dimensión.
- **C, referencia de Fase 7:** sirve para leer los números publicados de los modelos, no para
  comparar la generación.
- **D, contexto o excluida.**

### 12.2 Clasificación de las 20

Las 20 son 10 de la semilla, 5 de la ronda y 5 datasets de los modelos; SMAP y MSL cuentan como uno.

| fuente | R1 | R2 | R3 | R4 | R5 | cat. | papel en la tesis |
|---|:--:|:--:|---|:--:|:--:|:--:|---|
| Fang 2026 | ✔ | ✔ | D7/D12 (filtro, Tipos I–III), D9 (profundidad) | — | V* | **A** | referencia principal de **validez de etiqueta**; el banco debería pasar su filtro |
| RCAEval | ✔ | ✔ (RE2/3) | D7 (indicador raíz) | — | V | **A** | corpus público más usado; tres sistemas fijos frente al vector del banco |
| AnoMod | ✔ | ✔ | **D10** (fallos de BD) | — | V | **A** | única con categoría de BD; contraste directo del eje de estado |
| Eadro | ✔ | ✔ | D5 (calendario), D7 (ventana) | — | V | **A** | única que evalúa **detección por ventana**, la misma tarea que Fase 7 |
| µBench | ✗ (sin fallos) | ✔ | **D9** (Barabási-Albert) | — | R | **B** | único precedente de complejidad paramétrica |
| TrainTicket (Zhou) | parcial (sin corpus) | propio | **D10** (F11, F5) | — | V | **B** | sustrato de las cuatro A; fallo de estado compartido más cercano a `arq-d` |
| LO2 | ✔ (sin inyección) | ✗ (1 *span*) | **D10** (pregunta abierta) | — | V | **B** | formula el problema que `arq-d` instrumenta |
| DeathStarBench | ✗ | ✔ | D10 (propagación por llamada) | — | V | **B** | propagación desde memcached; sustrato de SocialNetwork |
| Nezha | ✔ | ✔ | D8 (fallos invisibles en latencia) | — | V | **B** | justifica mirar el código de estado y no solo la latencia |
| Li 2022 (CC) | ✔ | ✔ | D10 (BD) | — | V | **B** | producción real + inyección sobre BD; línea AIOps Challenge |
| SWaT | — | ✗ | — | ✔ | R/V | **C** | GDN, USAD y TranAD; tamaños distintos por submuestreo (§6.3) |
| WADI | — | ✗ | — | ✔ | R/V | **C** | ídem |
| SMD | — | ✗ | — | ✔ | R | **C** | USAD, OmniAnomaly y TranAD; origen de las anomalías ✗ |
| SMAP / MSL | — | ✗ | — | ✔ | V | **C** | anomalías reales; USAD, OmniAnomaly y TranAD |
| MSDS | ✔? | ✔ | — | ✔ | R | **C** | único dataset distribuido de TranAD; mecanismo de fallo ✗ |
| NAB | — | ✗ | D12 (etiquetas erróneas) | ✔ | V | **C** | TranAD; ejemplo de la crítica de Wu & Keogh |
| MicroServo | ✔ | ✔ | — | — | V | **D** | *ground truth* no declarado; su aporte (evaluación en línea) está fuera del alcance |
| GAIA | ✔ | ✔ | — | — | R/✗ | **D** | etiquetas inconsistentes según Fang, licencia contradictoria, documentación inaccesible |
| TADBench | agregador | ✔ | — | — | R | **D** | sin artículo; solo como vía de acceso a datos de AIOps |
| Orange (USAD) | — | — | — | ✔ | V | **D** | no es público: no se puede reproducir |

*V\* en Fang: literal hasta §6.2.2; el resto, solo como resumen.*

### 12.3 Comparativa acotada que se propone

1. **Matriz completa (cat. A): Fang, RCAEval, AnoMod y Eadro frente al banco.** Las cuatro usan
   TrainTicket, SocialNetwork u Online Boutique, que son **topologías fijas**. Ese es el contraste
   central con el vector de complejidad del banco.
2. **Contraste por eje (cat. B):**
   - **Complejidad:** solo µBench.
   - **Estado compartido:** AnoMod, Li 2022, TrainTicket F11/F5, LO2 y DeathStarBench.
   - **Visibilidad en trazas:** Nezha y Eadro.
3. **Fase 7 (cat. C):** se cita aparte, para explicar por qué los números publicados de los cuatro
   modelos no son comparables entre sí ni con el banco (§6.3).
4. **Fuera (cat. D):** MicroServo, GAIA, TADBench y Orange. Se mencionan como contexto en una frase.

### 12.4 Qué queda como distintivo del banco tras la ronda

Esto vale para estas 20 fuentes, con los matices de la verificación dirigida (§13). **Ninguno de
los tres ejes está ejecutado todavía.**

| eje | lo que dicen las fuentes | estado en el banco |
|---|---|---|
| **D9** complejidad declarada y variable | solo µBench genera topologías, sin fallos ni etiquetas | vector declarado, 4 niveles, **desplegado** |
| **D10** estado compartido como arista, entre servicios que no se llaman | cuatro fuentes inyectan sobre el estado; **ninguna** lo modela como arista; TrainTicket F11 es la más cercana; LO2 lo deja abierto. §13: hay interferencia por **coubicación** (recurso físico) y fallos sobre almacenamiento compartido, sin etiqueta del efecto sobre terceros | aristas declaradas, H = 3 en `arq-d`; **ninguna campaña apunta al cache** |
| **D5** forma temporal (pico, rampa, escalón sin retorno) | **ninguna** fuente trata el perfil como variable experimental: todas usan una duración fija (Eadro 2–10 min, Nezha 3 min, Fang 4 min) o no la indican. §13: hay formas no rectangulares **sueltas** (crecimiento hasta la caída en Exathlon, fuga continua en CausalRCA) e intensidad **aleatoria** en rangos (AIOps2025) | perfiles declarados en las 68 campañas; **1 ejecutada** |

En lo que el banco **no** destaca:
- **Modalidades:** solo trazas, cuando las A entregan métricas, logs y trazas.
- **Defectos de código:** Nezha y RCAEval (RE3) los inyectan; el banco no.
- **Validez:** no tiene el filtro de validez de Fang.
- **Volumen ejecutado:** 1 campaña frente a cientos de casos.

---

## 13. Verificación dirigida de D5 y D10

*Hecha el 2026-11-30.* No es una segunda ronda de *snowballing* (§10.3) ni amplía el corpus de 20.
Su objetivo es **intentar refutar** las dos afirmaciones distintivas de §12.4 que dependen de que
«ninguna fuente lo haga»: D5 (forma temporal) y D10 (estado compartido como arista). Si aparece un
contraejemplo, se corrige la afirmación; si no, gana solidez.

### 13.1 Procedimiento

- **Buscador web,** 7 consultas. Para D5: *gradual degradation / ramp / fault intensity profile*,
  *gradual memory leak*, *software aging*, *anomaly profile spike ramp step*. Para D10: *shared
  database contention between services that do not call each other*, *noisy neighbor /
  interference + shared cache*. Más una consulta directa sobre Exathlon.
- **Criterio de lectura:** se leyó todo candidato que, según el resultado de búsqueda, pudiera
  inyectar perfiles no rectangulares o etiquetar efectos entre servicios que comparten un recurso.
- **Evidencia:** misma escala que §1.4. En varias fuentes el texto literal se cortó y el resto llegó
  solo como resumen automático: eso se marca **S** y **no es citable** sin releer.

### 13.2 Fuentes leídas

| fuente | clase | D5 forma temporal | D10 estado / recurso compartido | evidencia |
|---|---|---|---|---|
| **Exathlon** (Jacob et al., arXiv 2010.05073) · Spark, 4 nodos, 10 aplicaciones, solo métricas (2 283 por segundo) | C1 | 6 tipos de evento. *Bursty input* sube la tasa «by a given factor» durante 15–30 min; el factor varía, pero no se da. *Bursty input until crash* mantiene la tasa «until the application eventually crashed»: **sin retorno**. *Stalled input*: tasa 0 durante ~15 min, repetido cada pocas horas | contención de CPU con programas externos en un nodo que comparten varias aplicaciones; **el efecto sobre las aplicaciones no inyectadas no se etiqueta** | **V** §3.1–3.2, App. B.1–B.3 |
| **LEMMA-RCA** (Zheng et al., CIKM '26, arXiv 2406.05375) · Product Review (OpenShift) y Cloud Computing (AWS), métricas y logs | C2 | faltas de al menos ~49 h (V, §3.1). Según el resumen, el DDoS «gradually increased the request rate» y la *silent pod degradation* tiene latencia creciente | escenario *Noisy Neighbor*: un pod coubicado carga la CPU del nodo (**S**). Si se etiqueta el efecto sobre el vecino: — | **V** §3.1 / **S** App. B.3, J; licencia contradictoria (by-nc-nd frente a CC BY-ND 4.0) |
| **AIOps2025** (Cai et al., arXiv 2606.29193, CCF AIOps Challenge 2025) · HipsterShop + TiDB + Redis en Kubernetes, métricas, logs y trazas; 400 casos | C2 | «durations, magnitudes … randomized within fixed ranges», con los rangos publicados con el dataset; ningún perfil temporal | inyecta sobre TiDB y sobre el pod de Redis («storage tier»). Qué servicios usan el almacenamiento y si se llaman: —. Etiqueta solo la causa raíz; el esquema no tiene camino de propagación | **V** §3.2, §4.1, §4.3 |
| **KIMetrix** (Singal et al., arXiv 2501.03547) · QoTD (OpenShift) y DeathStarBench Social Network | C2 | QoTD: ciclos de 1–10 min de anomalía y 10–30 min sanos (rectángulo). DeathStarBench: «varying bottleneck intensities and durations», datos de **GAMMA** (WWW'24), sin valores | interferencia a nivel de host (CPU, memoria) en DeathStarBench; nada sobre BD o cache | **V** §V-A; GAMMA **✗** |
| **CausalRCA** (Xin, Chen y Zhao, arXiv 2209.02500; DOI de Elsevier, JSS 2023 sin confirmar) · Sock Shop en Kubernetes, solo métricas | C2 | fuga de memoria con «allocate memory continuously»: una rampa implícita, sin tasa ni límite. 5 min de fallo y 10 de enfriamiento | — | **S** §IV-A2 |
| arXiv 2610.14230 | ? | el resultado de búsqueda describe rampas de CPU y memoria en pasos de 60 s; parece IoT o edge | — | **✗** (PDF no extraíble; título no identificado) |

Descartados sin lectura: FastFI y FC-ADL (otro objeto), un artículo de ResearchGate sobre una caída
parcial de Redis compartida por seis servicios (anecdótico y sin dataset) y una tesis de DiVA sobre
*noisy neighbors* (sin artículo revisado). Apareció también arXiv 2510.04711, «Fault
Propagation-Aware Benchmark» (1 430 casos), que **parece** ser Fang 2026; no se compararon los textos.

### 13.3 Resultado para D5

**La afirmación se sostiene, pero hay que reformularla.** Ninguna fuente nueva trata el perfil
temporal como **variable experimental controlada** con intensidad relativa a la capacidad. Sí hay
formas no rectangulares **sueltas**, ligadas al tipo de fallo y no a un parámetro:
- crecimiento hasta la caída en Exathlon (*bursty input until crash*, **V**);
- fuga de memoria continua en CausalRCA (**S**);
- aumento gradual de la tasa o de la latencia en LEMMA-RCA (**S**).

También hay intensidad **aleatoria dentro de rangos** (AIOps2025, **V**) y una pista sin leer
(GAMMA). Exathlon es la que más se acerca, pero no es de microservicios ni entrega trazas.

Redacción propuesta para la tesis: «Ninguna fuente revisada trata el perfil temporal (pico, rampa,
escalón sin retorno) como variable experimental con intensidad relativa a la capacidad; las formas no
rectangulares que aparecen son propias de un tipo de fallo concreto (Exathlon, CausalRCA) y la
intensidad, cuando varía, se sortea dentro de rangos (AIOps2025)».

### 13.4 Resultado para D10

**La afirmación se sostiene.** Aparecen dos fenómenos cercanos que **no** son el del banco:
1. **Interferencia por coubicación sobre un recurso físico:** CPU del nodo en LEMMA-RCA (**S**),
   Exathlon (**V**) y KIMetrix (**V**). En ninguna se dice que se etiquete el efecto sobre el
   servicio o la aplicación vecina.
2. **Fallos sobre un almacenamiento compartido:** TiDB y Redis en AIOps2025 (**V**). Se etiqueta solo
   la causa raíz, y no se dice qué servicios comparten el almacenamiento.

Matiz para la tesis: hay que separar la **interferencia por recurso físico compartido** (existe en la
literatura, sin etiqueta del efecto) del **acoplamiento por estado lógico compartido** entre servicios
que no se llaman, que es lo que mide H. La segunda sigue sin aparecer. Conviene decir explícitamente
que H no es *noisy neighbor*.

### 13.5 Ideas que deja

Se añadieron a §9 dos mecanismos: el **intervalo de efecto extendido** de Exathlon y la
**publicación de rangos** de AIOps2025. Ninguno está decidido.

### 13.6 Límites

- Son 7 consultas y 6 lecturas. No sustituye una búsqueda sistemática en bases bibliográficas.
- Las tres afirmaciones marcadas **S** (LEMMA-RCA B.3, CausalRCA §IV y el detalle de AIOps2025 a
  partir de §4.5) hay que releerlas en texto literal antes de citarlas.
- Las fuentes de §13 **no** entran en la clasificación A–D de §12 ni en la matriz: sirven como
  verificación de las afirmaciones. Si alguna se cita en la tesis, se le crea ficha.

Referencias de la verificación (claves propuestas, pendientes de `01-marco-conceptual-y-citas.md`):
- `[Jacob-2021-Exathlon]` Jacob, V., Song, F., Stiegler, A., Rad, B., Diao, Y., & Tatbul, N.
  *Exathlon: A Benchmark for Explainable Anomaly Detection over Time Series*. arXiv:2010.05073.
  *Autores y sede (PVLDB 2021) **no verificados** en lo leído: hay que confirmarlos en la página
  de arXiv.*
- `[Zheng-2026-LEMMA]` Zheng, L., Chen, Z., Wang, D., Deng, C., Matsuoka, R., & Chen, H. *LEMMA-RCA:
  A Large Multi-modal Multi-domain Dataset for Root Cause Analysis*. CIKM '26.
  doi:10.1145/3799682.3840176. arXiv:2406.05375.
- `[Cai-2026-AIOps2025]` Cai, Y., Nie, X., Yin, K., Pei, C., Sun, Y., Zhang, S., Liu, H., Liu, G.,
  Wen, X., Situ, F., & Pei, D. *A Multi-Dataset Benchmark for Evaluating LLM Agents in Microservice
  Failure Diagnosis*. arXiv:2606.29193.
- `[Singal-2025-KIMetrix]` Singal, A., Pathak, D., Ray, K., George, F., Verma, M., & Moogi, P.
  *Metric Criticality Identification for Cloud Microservices*. arXiv:2501.03547.
- `[Xin-2023-CausalRCA]` Xin, R., Chen, P., & Zhao, Z. *CausalRCA: Causal Inference based Precise
  Fine-grained Root Cause Localization for Microservice Applications*. arXiv:2209.02500;
  doi:10.1016/j.jss.2023.111724.
