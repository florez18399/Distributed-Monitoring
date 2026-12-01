# 01 — Marco Conceptual y Espacio de Citas

**Versión del plan:** 0.30.0 · **Última edición:** 2026-10-05

Este archivo centraliza todas las fuentes usadas para fundamentar decisiones en las fases 1-7. Cada fase referencia estas claves como `[Clave-AAAA]`. Se agrupan por dominio conceptual. Cuando `PlanTrabajo.txt` ya proveyó la fuente verificada para una brecha de fallo, se preserva tal cual (marcado ✅ *verificada por el usuario*); las demás son propuestas de esta sesión de planeación y deben tratarse como **candidatas a validar** por el ejecutor (verificar DOI/existencia real antes de citarlas en un documento final de tesis).

---

## A. Taxonomía de fallos en sistemas distribuidos (fundamento de Fase 4)

| Clave | Referencia | Uso en el plan |
|---|---|---|
| `[Avizienis-2004]` ✅ | Avizienis, A., Laprie, J-C., Randell, B., & Landwehr, C. (2004). *Basic Concepts and Taxonomy of Dependable and Secure Computing*. IEEE TDSC 1(1). | Taxonomía madre: fail-stop, omission, timing, Byzantine/corruption. Vocabulario base de toda la Fase 4. |
| `[Cristian-1991]` ✅ | Cristian, F. (1991). *Understanding Fault-Tolerant Distributed Systems*. Communications of the ACM 34(2). | Modelo de fallos fail-stop como caso idealizado de referencia. |
| `[Lamport-1982]` ✅ | Lamport, L., Shostak, R., & Pease, M. (1982). *The Byzantine Generals Problem*. ACM TOPLAS 4(3). | Formalización de fallos Byzantine — base para modelar corrupción de contenido con status code veraz. |
| `[Gunawi-2018]` ✅ | Gunawi, H. S., et al. (2018). *Fail-Slow at Scale: Evidence, Root Causes, and Impact*. FAST'18 / ACM ToS. (proyecto UCARE, U. Chicago) | Fail-slow gradual y oscilante; caso empírico de disco SATA con autocorrelación — fundamenta la necesidad de rampas y memoria temporal (no Bernoulli sin memoria). |
| `[Do-2013]` ✅ | Do, T., Hao, M., Leesatapornwongsa, T., Patana-anake, T., & Gunawi, H. S. (2013). *Limplock: Understanding the Impact of Limpware on Scale-Out Cloud Systems*. SoCC'13. | Limplock — cola pesada con p50 estable y p99 creciente. |
| `[Huang-2017]` ✅ | Huang, P., Guo, C., Lloyd, J. R., Ren, Y., Zhou, L., & Lorch, J. R. (2017). *Gray Failure: The Achilles' Heel of Cloud-Scale Systems*. HotOS'17, Microsoft Research. | Gray failure / observabilidad diferencial; caso de incidente Office 365 (Nov. 2013) para configuration drift. |
| `[Lou-2020]` ✅ | Lou, C., Huang, P., & Smith, S. (2020). *Understanding, Detecting and Localizing Partial Failures in Large System Software*. NSDI'20. | Fallos parciales por endpoint dentro del mismo servicio. |
| `[Dean-Barroso-2013]` ✅ | Dean, J., & Barroso, L. A. (2013). *The Tail at Scale*. Communications of the ACM 56(2). | Heavy-tail latency; p50/p99 desacoplados; base de la noción "el ruido no es uniforme". |
| `[Liu-2024-Erms]` ✅ | Liu et al. (2024). *Erms* — modelo M/M/c aplicado a contención de recursos. ACM Transactions on Computer Systems. | Curva de rodilla (*knee curve*) latencia-throughput; base matemática (teoría de colas M/M/c) para saturación. |
| `[RDT-Intel]` ✅ | Intel. *Resource Director Technology (RDT) documentation*. | Mecanismo real (cache/memory bandwidth allocation) para *noisy neighbor* — referencia técnica de cómo aislar/asignar recursos compartidos en Linux. |
| `[CausalNoisyNeighbor-2026]` ✅ | *Causal Inference for Noisy Neighbor Detection*, arXiv:2604.03145 (2026). | Relaciones causales de contención de recursos compartidos entre servicios colocados. |
| `[Azure-RetryStorm]` ✅ | Microsoft Azure Architecture Center. *Retry Storm Antipattern*. | Retry storm / thundering herd — antipatrón y mitigación con jitter. |
| `[AWS-Jitter]` ✅ | AWS Architecture Blog. *Timeouts, retries and backoff with jitter*. | Backoff con jitter — referencia de implementación para el cliente que reintenta. |
| `[Aonnis-2026]` ✅ | Aonnis (2026). Análisis del incidente AWS US-East-1 (octubre 2025). | Post-recovery overload — caso real de carga acumulada tras recuperación. |
| `[Sigelman-2010-Dapper]` ✅ | Sigelman, B. H., et al. (2010). *Dapper, a Large-Scale Distributed Systems Tracing Infrastructure*. Google Technical Report. | Fundamento de trazabilidad distribuida — modelo de grafo de llamadas usado para propagación en cascada. |
| `[Janssens-2026-TNSM]` ✅ | Janssens et al. (2026). Grafos de conocimiento dinámicos para sistemas distribuidos. IEEE TNSM. | Propagación en cascada modelada sobre grafos dinámicos — referencia para el diseño del "blast radius" en Fase 2/4. |
| `[Liu-2021-ResourceContention]` ✅ | Liu et al. (2021). Estudio de contención de recursos en sistemas colocados. | Anti-correlación entre servicios que compiten por el mismo recurso. |
| `[Chandola-2009]` ✅ | Chandola, V., Banerjee, A., & Kumar, V. (2009). *Anomaly Detection: A Survey*. ACM Computing Surveys 41(3). | Definición canónica de anomalía contextual vs. puntual vs. colectiva. |
| `[Blazquez-2021]` ✅ | Blázquez-García, A., Conde, A., Mori, U., & Lozano, J. A. (2021). *A Review on Outlier/Anomaly Detection in Time Series Data*. ACM Computing Surveys 54(3). | Taxonomía de anomalías por *forma* (point, contextual, collective, changepoint, shapelet) — vocabulario formal para Fase 4 y Fase 5. |
| `[Lu-2019-ConceptDrift]` ✅ | Lu, J., Liu, A., Dong, F., Gu, F., Gama, J., & Zhang, G. (2019). *Learning under Concept Drift: A Review*. IEEE TKDE 31(12). | Concept drift de secuencia completa. |
| `[Aminikhanghahi-2017]` ✅ | Aminikhanghahi, S., & Cook, D. J. (2017). *A Survey of Methods for Time Series Change Point Detection*. Knowledge and Information Systems (KAIS). | Changepoint / level shift — vocabulario y métodos de detección usados luego en Fase 7 como referencia de evaluación. |
| `[Wang-2025-Shapelet]` ✅ | Wang et al. (2025). Detección de anomalías de tipo *shapelet*. Sensors. | Alteración de la forma local de la serie (no solo magnitud). |
| `[TSAD-Foundations-2025]` ✅ | *Foundations of Time Series Anomaly Detection*, arXiv:2509.21190 (2025). | Anomalías de frecuencia/fase; marco unificado reciente de TSAD. |
| `[ARMO-2026]` ✅ | ARMO (2026). *Baseline drift in cloud configurations*. | Configuration drift — cambio silencioso de firma sin error visible. |

## B. Modelos de aprendizaje profundo objetivo (fundamento de Fase 5 y Fase 7)

| Clave | Referencia | Uso en el plan |
|---|---|---|
| `[Audibert-2020-USAD]` ✅ *validada 2026-08-21* | Audibert, J., Michiardi, P., Guyard, F., Marti, S., & Zuluaga, M. A. (2020). *USAD: UnSupervised Anomaly Detection on Multivariate Time Series*. KDD'20. | Arquitectura UAE-AD (dos autoencoders adversariales acoplados); define requisitos de entrada (matriz plana multivariada, ventanas deslizantes). |
| `[Su-2019-OmniAnomaly]` ✅ *validada 2026-08-21* | Su, Y., Zhao, Y., Niu, C., Liu, R., Sun, W., & Pei, D. (2019). *Robust Anomaly Detection for Multivariate Time Series through Stochastic Recurrent Neural Network*. KDD'19. | VAE secuencial + GRU estocástico + normalizing flows; sensible a dependencia temporal — motiva incluir degradación gradual con memoria (no solo Bernoulli). |
| `[Deng-2021-GDN]` ✅ *validada 2026-08-21* | Deng, A., & Hooi, B. (2021). *Graph Neural Network-Based Anomaly Detection in Multivariate Time Series*. AAAI'21. | GNN + atención entre servicios; requiere explícitamente un grafo de dependencias — fundamenta que la Fase 3 debe producir el grafo de topología como artefacto de primera clase, no solo como manifiesto de despliegue. |
| `[Tuli-2022-TranAD]` ✅ *validada 2026-08-21* | Tuli, S., Casale, G., & Jennings, N. R. (2022). *TranAD: Deep Transformer Networks for Anomaly Detection in Multivariate Time Series Data*. VLDB'22. | Encoder-decoder + auto-condicionamiento + adversarial + MAML; el componente MAML motiva evaluar few-shot entre las 3 arquitecturas de Fase 3 (meta-aprendizaje entre topologías). |

## C. Construcción de series temporales desde trazas (fundamento de Fase 5)

| Clave | Referencia | Uso en el plan |
|---|---|---|
| `[Nedelkoski-2019]` ✅ *validada 2026-08-21* | Nedelkoski, S., Cardoso, J., & Kao, O. (2019). *Anomaly Detection from System Tracing Data Using Multimodal Deep Learning*. IEEE CLOUD. | Granularidad por endpoint (Opción B del Eje 1). |
| `[Zhang-2019-MSCRED]` ✅ *validada 2026-08-21 (nota: AAAI'19, no '19 genérico)* | Zhang, C., et al. (2019). *A Deep Neural Network for Unsupervised Anomaly Detection and Diagnosis in Multivariate Time Series Data*. AAAI'19 (MSCRED). | Granularidad por arista origen-destino (Opción C) y Estructura 3 (matrices de correlación cruzada multi-escala). |
| `[Christ-2018-tsfresh]` ✅ *validada 2026-08-21* | Christ, M., Braun, N., Neuffer, J., & Kempa-Liehr, A. W. (2018). *Time Series FeatuRe Extraction on basis of Scalable Hypothesis tests (tsfresh)*. Neurocomputing 307. | Catálogo de estadísticos (nivel/dispersión/forma/calidad) para el Eje 2; herramienta candidata de implementación. |
| `[Lavin-2015-NAB]` ✅ *validada 2026-08-21* | Lavin, A., & Ahmad, S. (2015). *Evaluating Real-Time Anomaly Detection Algorithms — the Numenta Anomaly Benchmark*. IEEE ICMLA. | Convenciones de formato y evaluación de benchmarks de series temporales con ground truth etiquetado — referencia para el formato de metadatos del dataset. |

## D. Teoría de colas y modelado de carga (fundamento de Fase 2)

| Clave | Referencia | Uso en el plan |
|---|---|---|
| `[Kingman-1961]` ✅ *validada 2026-08-21* | Kingman, J. F. C. (1961). *The Single Server Queue in Heavy Traffic*. Math. Proc. Cambridge Phil. Soc. | Fundamento de colas G/G/1 — referencia teórica para saturación bajo carga variable. |
| `[MMc-classic]` ✅ (ya referenciado junto a `[Liu-2024-Erms]`) | Teoría clásica de colas M/M/c. | Modelo de saturación con múltiples servidores — base matemática de la curva de rodilla. |
| `[Arlitt-1997]` ✅ *validada 2026-08-21* | Arlitt, M. F., & Williamson, C. L. (1997). *Internet Web Servers: Workload Characterization and Performance Implications*. IEEE/ACM ToN 5(5). | Caracterización empírica de carga web diaria — referencia para calibrar `TemporalEngine` con datos reales en vez de una curva sintética arbitraria. |
| `[NHPP-Reliability]` ⚠️ *revisada 2026-08-21 — no es una cita puntual verificable* | Literatura clásica de procesos de Poisson no homogéneos (NHPP) en ingeniería de confiabilidad (p. ej. modelos tipo Musa de confiabilidad de software). | Formalización de λ(t) como tasa variable en el tiempo — el mecanismo matemático detrás del punto "carga horaria variable / Poisson λ(t)" del plan de trabajo. |
| `[Basiri-2016-ChaosEngineering]` ✅ *validada 2026-08-21* | Basiri, A., et al. (2016). *Chaos Engineering*. IEEE Software 33(3) (Netflix). | Principios de experimentación de fallos en producción — fundamenta el diseño de "escenarios mixtos simultáneos" como campañas controladas, no ruido no dirigido. |

## E. Complejidad de arquitecturas distribuidas (fundamento de Fase 3)

| Clave | Referencia | Uso en el plan |
|---|---|---|
| `[McCabe-1976]` ✅ *validada 2026-08-21* | McCabe, T. J. (1976). *A Complexity Measure*. IEEE TSE 2(4). | Complejidad ciclomática — adaptada de grafo de flujo de control a grafo de llamadas entre servicios. |
| `[Bogner-2017]` ✅ *validada 2026-08-21* | Bogner, J., Wagner, S., & Zimmermann, A. (2017). *Automatically Measuring the Maintainability of Service- and Microservice-Based Systems*. IWSM Mensura. | Métricas de complejidad específicas para arquitecturas de microservicios (acoplamiento, número de servicios, profundidad de llamadas). |
| `[Lehman-1980]` ✅ *validada 2026-08-21* | Lehman, M. M. (1980). *Programs, Life Cycles, and Laws of Software Evolution*. Proceedings of the IEEE 68(9). | Fundamento conceptual de que la complejidad de un sistema crece con su evolución — usado para justificar la escala progresiva (baja→media→alta) de las 3 arquitecturas piloto. |
| `[Newman-2010-Networks]` ✅ *validada 2026-08-21* | Newman, M. E. J. (2010). *Networks: An Introduction*. Oxford University Press. | Métricas de teoría de grafos aplicables al grafo de dependencias de servicios: grado, centralidad, diámetro, densidad, componentes fuertemente conexos (ciclos). |
| `[DeathStarBench-2019]` ✅ *validada 2026-08-21* | Gan, Y., et al. (2019). *An Open-Source Benchmark Suite for Microservices and Their Hardware-Software Implications for Cloud & Edge Systems*. ASPLOS'19. | Referencia de un benchmark real de microservicios con topologías de distinta complejidad — precedente directo para diseñar las 3 arquitecturas piloto de Fase 3. |
| `[Detti-2023-uBench]` ⚠️ *candidata, verificada por búsqueda 2026-10-05* | Detti, A., Funari, L., & Petrucci, L. (2023). *µBench: An Open-Source Factory of Benchmark Microservice Applications*. IEEE TPDS 34(3), 968–980. Código: `github.com/mSvcBench/muBench`. | **Precedente directo del banco**: fábrica de aplicaciones de microservicios *dummy* declaradas en manifiesto y desplegadas en Kubernetes, con una **cartera de funciones de estrés** (CPU, memoria, I/O, red) por nodo y `cpu-requests`/`cpu-limits` por microservicio. Valida el enfoque de D-2.3 —comportamiento por trabajo real y declarado, no por escenario— y aporta tres piezas que el banco no tiene: `workers`/`threads` (concurrencia del servidor), `replicas` y **estrés de disco**. No resuelve la calibración: su manual **no** documenta ningún paso que mapee intensidad de estrés a milisegundos ni a `cpu-requests`. |
| `[OAM-CNCF]` ✅ *validada 2026-08-21* | Open Application Model (CNCF). | Precedente de formato declarativo de aplicaciones distribuidas desacoplado de la plataforma de despliegue — candidato de inspiración para ampliar el manifiesto JSON actual más allá de "microservicio en un mesh". |

## F. Observabilidad y visualización (fundamento de Fase 6)

| Clave | Referencia | Uso en el plan |
|---|---|---|
| `[Beyer-2016-SRE]` ✅ *validada 2026-08-21* | Beyer, B., Jones, C., Petoff, J., & Murphy, N. R. (2016). *Site Reliability Engineering*. O'Reilly (Google). | "Golden signals" (latencia, tráfico, errores, saturación) — estructura base de los dashboards operativos de Fase 6. |
| `[Grafana-Annotations]` ✅ *validada 2026-08-21* | Documentación oficial de Grafana — Annotations API. | Mecanismo técnico concreto para superponer las ventanas de ground truth de fallos inyectados sobre los paneles. |

## G. Metodología de evaluación de detección de anomalías (fundamento de Fase 7)

| Clave | Referencia | Uso en el plan |
|---|---|---|
| `[Kim-2022-PA]` ✅ *validada 2026-08-21* | Kim, S., Choi, K., Choi, H-S., Lee, B., & Yoon, S. (2022). *Towards a Rigorous Evaluation of Time-Series Anomaly Detection*. AAAI'22. | Crítica al *point-adjustment* como métrica inflada — obliga a definir en Fase 7 qué métrica de evaluación se usa y por qué. |
| `[Huet-2022-Affiliation]` ✅ *validada 2026-08-21* | Huet, A., Navarro, J. M., & Rossi, D. (2022). *Local Evaluation of Time Series Anomaly Detection Algorithms*. KDD'22. | Métricas de afiliación temporal (alternativa rigurosa a precision/recall puntual) — candidata para Fase 7. |
| `[Wu-2021-Benchmark]` ✅ *validada 2026-08-21* | Wu, R., & Keogh, E. (2021). *Current Time Series Anomaly Detection Benchmarks are Flawed and are Creating the Illusion of Progress*. IEEE TKDE. | Advertencia metodológica: evitar fugas triviales de información en el ground truth sintético — aplica directamente al diseño de la Fase 4 (que las anomalías inyectadas no sean "demasiado fáciles" de detectar por artefactos del generador). |
| `[Demsar-2006]` ⚠️ *candidata, verificada por búsqueda 2026-09-26* | Demšar, J. (2006). *Statistical Comparisons of Classifiers over Multiple Data Sets*. JMLR 7, 1–30. | **Protocolo central de la comparación de Fase 7**: Wilcoxon de rangos con signo para dos algoritmos; **Friedman + post-hoc de Nemenyi** para varios sobre múltiples conjuntos, con diagrama de diferencia crítica. Fija además el tamaño muestral del contraste: el número de **bloques**, no de ventanas. |
| `[Benavoli-2017]` ⚠️ *candidata, verificada por búsqueda 2026-09-26* | Benavoli, A., Corani, G., Demšar, J., & Zaffalon, M. (2017). *Time for a Change: a Tutorial for Comparing Multiple Classifiers Through Bayesian Analysis*. JMLR 18, 1–36. | Alternativa bayesiana al contraste de hipótesis nula; permite afirmar **equivalencia práctica** entre modelos, desenlace probable con cuatro modelos del mismo linaje. |
| `[Audibert-2022-DoDNN]` ⚠️ *candidata, verificada por búsqueda 2026-09-26* | Audibert, J., Michiardi, P., Guyard, F., Marti, S., & Zuluaga, M. A. (2022). *Do deep neural networks contribute to multivariate time series anomaly detection?* Pattern Recognition 132, 108945. | **Obliga a incluir líneas base no profundas**: compara 16 métodos convencionales, de ML y profundos sobre 5 conjuntos reales y los profundos no dominan. Mismos autores que `[Audibert-2020-USAD]`. |
| `[Schmidl-2022-Eval]` ⚠️ *candidata, verificada por búsqueda 2026-09-26* | Schmidl, S., Wenig, P., & Papenbrock, T. (2022). *Anomaly Detection in Time Series: A Comprehensive Evaluation*. PVLDB 15(9), 1779–1797. | Evaluación sistemática de ~71 algoritmos; trata eficacia, **eficiencia y robustez** como dimensiones separadas de la comparación. |
| `[Wenig-2022-TimeEval]` ⚠️ *candidata, verificada por búsqueda 2026-09-26* | Wenig, P., Schmidl, S., & Papenbrock, T. (2022). *TimeEval: A Benchmarking Toolkit for Time Series Anomaly Detection Algorithms*. PVLDB 15(12), 3678–3681. | Precedente de arnés de *benchmarking* reproducible; referencia para el formato de resultados de Fase 7 y el panel 6.4. |
| `[Garg-2021-Eval]` ⚠️ *candidata, verificada por búsqueda 2026-09-26* | Garg, A., Zhang, W., Samaran, J., Savitha, R., & Foo, C.-S. (2021). *An Evaluation of Anomaly Detection and Diagnosis in Multivariate Time Series*. IEEE TNNLS 33(6), 2508–2517. | **Separa el modelo de la función de puntuación** y los varía en rejilla independiente: buena parte de la diferencia atribuida al modelo viene del post-procesado del error. |
| `[Tatbul-2018-RangePR]` ⚠️ *candidata, verificada por búsqueda 2026-09-26* | Tatbul, N., Lee, T. J., Zdonik, S., Alam, M., & Gottschlich, J. (2018). *Precision and Recall for Time Series*. NeurIPS 2018 (arXiv:1803.03639). | Precisión y recuerdo **por rango** en vez de por punto, con términos separados para tamaño del solape, su **posición** y su **cardinalidad**. Candidata a métrica primaria de Fase 7 por ser sensible al retardo. |
| `[Paparrizos-2022-VUS]` ⚠️ *candidata, verificada por búsqueda 2026-09-26* | Paparrizos, J., Boniol, P., Palpanas, T., Tsay, R., Elmore, A., & Franklin, M. (2022). *Volume Under the Surface: A New Accuracy Evaluation Measure for Time-Series Anomaly Detection*. PVLDB 15(11), 2774–2787. | Integra la curva sobre un rango de **tolerancias temporales**, de modo que el resultado no depende de elegir una tolerancia. Tercera candidata de métrica. |

---

## H. Orquestación y chaos engineering nativo de Kubernetes (fundamento de Fase 3 y Fase 4, añadido v0.2.0)

| Clave | Referencia | Uso en el plan |
|---|---|---|
| `[Burns-2016-Borg]` ✅ *validada 2026-08-21* | Burns, B., Grant, B., Oppenheimer, D., Brewer, E., & Wilkes, J. (2016). *Borg, Omega, and Kubernetes*. ACM Queue / CACM 59(5). | Fundamento histórico/conceptual de por qué se elige Kubernetes como sucesor de Docker Compose para la Fase 3 (pregunta abierta #2, resuelta en `historico/README-plan-v0.11-diagnostico-y-rondas-de-decision.md §6`) — declarativo, reconciliación continua, primitivas nativas para réplica/estado (`StatefulSet`) que la Arquitectura C piloto necesita. |
| `[Kubernetes-Docs]` ✅ *validada 2026-08-21* | Documentación oficial de Kubernetes — `Deployment`, `StatefulSet`, `Service`, `ConfigMap`, `NetworkPolicy`. | Referencia técnica directa para el nuevo mecanismo de empaquetado de Fase 3 §3.0/§3.2 (sucesor de `deploy-zone.sh`). |
| `[Chaos-Mesh-CNCF]` ✅ *validada 2026-08-21 (corregido: Incubating, no Graduated)* | Chaos Mesh (CNCF, proyecto en fase **Incubating** desde 2022-02-16 — corrección respecto a v0.2.0, que decía "graduado" incorrectamente). Documentación oficial — `NetworkChaos`, `StressChaos`, `PodChaos`, `IOChaos`. | Herramienta concreta que resuelve la pregunta abierta #1 (enfoque híbrido confirmado): implementación nativa de Kubernetes para L1 (red, vía `NetworkChaos`) y L2 (CPU/memoria/I-O, vía `StressChaos`/`IOChaos`) de la Fase 4, sin requerir mantener `tc/netem`/`stress-ng` invocados a mano. |

**Nota:** estas 3 fuentes son documentación técnica de proyectos reales verificables por instalación directa, no literatura académica — su "validación" en Fase 1 §1.4 fue confirmar versión/estado del proyecto, no existencia bibliográfica. Se corrigió un error de hecho: `[Chaos-Mesh-CNCF]` se describía como "proyecto graduado" en v0.2.0; en realidad está en fase **Incubating** desde 2022-02-16 (verificado 2026-08-21 contra `cncf.io/projects/`), no ha alcanzado Graduated.

## 1.4 — Validación bibliográfica (ejecutada 2026-08-21, Fase 1)

Las 26 fuentes no marcadas ✅ en v0.2.0 (dominios B-H completos) fueron verificadas una por una vía búsqueda web contra fuentes primarias (ACM DL, IEEE Xplore, AAAI proceedings, VLDB, arXiv, sitios oficiales de los proyectos) el 2026-08-21. **Resultado: 25/26 confirmadas como existentes con venue/año/DOI correctos** (ahora marcadas ✅ *validada 2026-08-21* en sus tablas respectivas) **y 1 hallazgo de precisión corregido** (`[Chaos-Mesh-CNCF]`, graduación incorrecta, ver arriba).

**Un caso queda marcado ⚠️ en vez de ✅:** `[NHPP-Reliability]` (dominio D) no es una cita puntual — el propio texto original la describe como "literatura clásica... p. ej. modelos tipo Musa" sin un autor/año/venue específico verificable. **Recomendación para quien redacte el documento final de tesis:** reemplazar por una cita puntual real, p. ej. Musa, J. D. (1975). *A Theory of Software Reliability and Its Application*. IEEE TSE 1(3) — no verificado en esta sesión, queda como sugerencia a confirmar antes de citarse formalmente.

Las fuentes del dominio A ya venían marcadas ✅ por el usuario desde `PlanTrabajo.txt` y no se re-verificaron en esta pasada (fuera de alcance de esta auditoría, ya validadas por la fuente original del trabajo de grado).

## Cómo se usa este espacio de citas

- Cada fase cita únicamente las claves relevantes a sus decisiones, evitando redundancia.
- Las claves marcadas ✅ están verificadas (por el usuario en el caso de dominio A vía `PlanTrabajo.txt`, o por esta sesión de Fase 1 el 2026-08-21 para B-H). Solo `[NHPP-Reliability]` queda pendiente de reemplazo por una cita puntual real (ver §1.4 arriba).
- Si el ejecutor descarta una fuente o encuentra una mejor, debe registrar el cambio en `CHANGELOG.md` bajo la sección `Marco conceptual`.

---
*Última edición: 2026-09-26 · Versión del plan: 0.27.0*
