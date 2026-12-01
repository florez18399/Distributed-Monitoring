# Diccionario del plan — nomenclatura y organización

**Versión del plan:** 0.50.0 · **Fecha:** 2026-12-01 · Estados verificados contra el banco el 2026-09-26.

> Para qué sirve: leer cualquier documento del plan sin tener que adivinar qué es un `T-214`, un
> `E-21`, un `D-B`, un `§19.2` o una «B». Tres partes: **(1)** cómo se lee un identificador,
> **(2)** cómo están organizados los documentos y sus secciones, **(3)** el catálogo completo.
>
> Símbolos de estado: ✅ hecho · 🟡 a medias · ⬜ pendiente · ⛔ retirado o anulado · 🔄 absorbido por otra tarea.

---

## 1. Cómo leer un identificador

| prefijo | qué es | dónde se define | cómo se numera | ejemplo |
|---|---|---|---|---|
| **`T-nnn`** | **Tarea**: algo que hay que hacer y se marca como hecho | tablas o checklists de cada fase | por orden de aparición; **el número NO indica la fase** (ver §1.1) | `T-216` actuador de campañas |
| **`T-XXn`** | Tarea de un **bloque temático** | el documento del bloque | prefijo = bloque | `T-CD5` elegir motor de datos |
| **`E-n`** | **Error conocido**: defecto verificado del banco, del instrumento o de la documentación | `15-registro-abierto.md §2` | correlativo, nunca se reutiliza | `E-21` timeout invisible como error |
| **`D-f.n`** | **Decisión** tomada dentro de una fase (`f` = fase) | sección «Decisiones» de la fase | por fase | `D-2.3` motor de trabajo real |
| **`D-X`** (letra) | **Decisión abierta** planteada al usuario; lleva su respuesta `RTA:` | `15-registro-abierto.md §1` | letras A…K | `D-I` aislamiento total |
| **`R-n`** | **Riesgo** registrado, sin resolver | `BITÁCORA §19.4` | 1…4 | `R-1` sin diferenciación por endpoint |
| **`Hn`** | **Hito**: condición verificable que cierra una etapa | `09-cronograma-y-dependencias.md` | H1…H9, más `H2a` | `H6` arquitecturas simultáneas |
| **`A1`…`E2`** | **Pregunta de orientación** de diseño experimental | `12-preguntas-de-orientacion.md` | letra = tema, número = orden | `C1` ¿se recorta el catálogo de fallos? |
| **`G1`…`G8`** | **Consulta dorada**: consulta con resultado exacto congelado, criterio de aceptación de la capa de datos | `artefactos-capa-datos/consultas-doradas.sql` | 1…8 | `G2` identidad de fila |
| **`OE n`** | **Objetivo específico** (de la tesis o del plan) | `../TESIS.md` y `README.md §2` | OE 1.2.x en la tesis; OE1…OE8 en el plan | `OE 1.2.3` volumen de datos |
| **`BITÁCORA §N`** | **Sección N de la bitácora archivada** (el antiguo `ESTADO-ACTUAL.md`, 2026-08-21 → 09-11) | `historico/ESTADO-ACTUAL-bitacora-2026-08-21-a-2026-09-11.md` | §1…§24 | `BITÁCORA §19.2` los dos umbrales |
| **`§N`** a secas | Sección N **del documento en que aparece** | el mismo documento | — | `§3.4` en Fase 7 |
| **`L1` `L2` `L3`** | **Capa de inyección de fallos**: red/protocolo · recurso del contenedor · estado de la aplicación | `05-fase4 §1` | 1…3 | `L2` → `StressChaos` |

### 1.1 Por qué los números de tarea no coinciden con las fases

Las tareas se numeraron **cuando aparecieron**, no por fase. La regla aproximada:

| rango | fase donde vive hoy | excepciones |
|---|---|---|
| `T-001` … `T-041` | **Fase 3** (arquitecturas, clúster, dimensionamiento) | `T-038`, `T-039`, `T-041` viven en **Fase 5** |
| `T-201` … `T-216` | **Fase 2** (dinámica y motor) | `T-215` y `T-216` viven en **Fase 4** |
| `T-708` | Fase 7 | — |
| `T-801` … `T-807` | Fase 8 | — |
| `T-CD1` … `T-CD10` | Capa de datos (`11-capa-datos…`) | — |
| `T-DUP1` … `T-DUP7` | Fase 2 §2.0b (duplicación) | `T-DUP7` reaparece como pregunta `A1` |
| `T-K1` `T-B1` `T-S1` `T-D1` | Fase 3 (dimensionamiento de **K**afka, **B** = Trino, **S**park, **D** = verificación externa) | — |

### 1.2 ⚠️ Colisiones de letras — la fuente principal de confusión

Las letras A, B, C, D y E significan cosas distintas según el contexto. **Siempre desambiguar con el
contexto indicado:**

| si ves… | y el contexto es… | significa |
|---|---|---|
| **A / B / C / D** | `arq-a`, «arquitectura B», `zona = 'b'` | **Arquitectura** desplegada: A cadena lineal · B DAG fan-out/fan-in · C multi-tier asíncrona (sin construir) · D la más compleja (sin construir) |
| **A / B / C** | «granularidad», `--granularidad`, Eje 1 | **Granularidad de columna** (Fase 5): A por servicio · B por endpoint · C por arista |
| **A … G, 4xx** | «mecanismo», motor, `causa_error` | **Mecanismo de error** del motor (§3.6) |
| **A1 … E2** | letra + número | **Pregunta de orientación** (doc 12) |
| **D-A … D-K** | con prefijo `D-` | **Decisión abierta** (doc 15) |
| **B** | `BITÁCORA §N` | la **bitácora** archivada |
| **B1** | «B1» sin `T-` | **pregunta** B1 (número de arquitecturas); **`T-B1`** es otra cosa (dimensionar Trino, retirada) |
| **1 / 2 / 3** | «Estructura 1/2/3» | **forma de la matriz** de Fase 5: plana · tensor 3D · correlaciones |
| **1 / 2 / 3** | «Eje 1/2/3» | **eje de Fase 5**: granularidad · estadístico · estructura |

---

## 2. Cómo están organizados los documentos

### 2.1 Orden de lectura

```
00-DICCIONARIO.md          ← este documento
ESTADO-ACTUAL.md           ← qué es el banco hoy y qué sigue (se reescribe, no crece)
15-registro-abierto.md     ← decisiones abiertas (D-X), errores (E-n), mejoras
14-evaluacion-por-fase.md  ← avance verificado de cada fase con evidencia
0N-faseK-*.md              ← el plan de cada fase (qué hay que hacer)
artefactos-*/              ← mediciones, informes, páginas (lo que se hizo y midió)
CHANGELOG.md · VERSION     ← historia de cambios del plan
historico/                 ← documentos superados: registro, NUNCA estado
```

### 2.2 Secciones de los documentos vivos

| documento | secciones |
|---|---|
| **`ESTADO-ACTUAL.md`** | §1 qué es el banco hoy · §2 medido en la última sesión · §3 estado por fase · §4 siguiente trabajo · §5 entorno · §6 operación (comandos) · §7 decisiones vigentes · §8 lecciones |
| **`15-registro-abierto.md`** | §1 decisiones abiertas `D-A…D-K` · §2 errores E-1…E-70: §2.1 contaminan el dato · §2.2 operativos · §2.3 del instrumento de verificación · §2.4 deuda documental · §3 mejoras: §3.1 baratas · §3.2 estructurales · §3.3 de método · §4 mediciones de la sesión del 09-09 · §5 lo que no cubre |
| **`14-evaluacion-por-fase.md`** | §1 cuadro de avance (verificado 09-15) · §2 fase por fase con evidencia · §3 relectura: qué quedó obsoleto en el plan (09-11) · §4 cómo continuar (09-11) |
| **`README.md`** | §0 mapa · §1 objetivo general · §2 objetivos específicos · §3 dependencias entre fases · §4 gobernanza (versionado, decisiones, higiene del contexto, ciclo de vida) |

### 2.3 Estructura común de un documento de fase (`02`…`10`)

Todos siguen la misma plantilla, aunque algunos añaden secciones numeradas propias:

| sección | contenido | advertencia |
|---|---|---|
| Objetivo | qué debe lograr la fase | estable |
| Diagnóstico actual | estado **cuando se escribió la fase** | en Fases 2, 4 y 6 **describe el banco v1** y lleva aviso ⚠️ |
| Marco conceptual aplicable | citas `[Autor-Año]` de `01-marco-conceptual…` | estable |
| §N diseño propio de la fase | p. ej. Fase 3 §3.0–§3.4, Fase 4 §0–§3, Fase 7 §1–§5 | ver tabla siguiente |
| **Checklist** | tareas `T-…` con estado | **la fuente de verdad del avance** |
| Entregables · Herramientas · Riesgos · Dependencias | | |
| Decisiones | `D-f.n` | |
| Definition of Done | cuándo se da por cerrada | |

| documento | secciones de diseño propias |
|---|---|
| `03-fase2` Dinámica | §2.0 instrumentación del host · §2.0b duplicación · §2.1 cascada · §2.2 degradación gradual · §2.3 carga λ(t) · §2.4 campañas mixtas · §2.4b descriptor real de campaña |
| `04-fase3` Arquitecturas | §3.0 migración a Kubernetes (H2a) · §3.1 vector de complejidad · §3.2 tipos de nodo y arista · §3.3 empaquetado · §3.4 modelo de capacidad y topología variable |
| `05-fase4` Fallos | §0 alcance y relación con Fase 2 · §1 capas L1/L2/L3 · §2 matriz de priorización · §3 taxonomía fallo → recurso → mecanismo |
| `06-fase5` Series | Eje 1 granularidad · Eje 2 estadísticos · Eje 3 estructura |
| `07-fase6` Tableros | 6.1 operativo · 6.2 *ground truth* · 6.3 series · 6.4 comparativo de modelos · 6.5 explorador |
| `08-fase7` Metodología | §1 hipótesis por modelo · §2 protocolo · §3 ejes de comparación (§3.1 complejidad · §3.2 ventana · §3.3 tiempo de detección · §3.4 volumen · §3.5 RAM) · §4 métricas · §5 comparación final |
| `10-fase8` Interfaz | 8.1 topología y complejidad · 8.2 control de comportamientos · 8.3 registro de intervenciones |

### 2.4 Artefactos

| carpeta | qué contiene |
|---|---|
| `artefactos-fase1/` | inventario y reporte de garantías del banco **v1** |
| `artefactos-fase2/` | línea base de recursos (v1) · análisis de duplicación · revalidación del corpus 2026-09-15 · **aislamiento, línea base variable y campañas 2026-09-15** |
| `artefactos-fase3/` | dimensionamiento de recursos · preparación de la migración · páginas HTML (marco de complejidad, mecanismos de error, preguntas) |
| `artefactos-fase5/` | **inventario de series temporales y formas de consulta** |
| `artefactos-fase7/` | **base metodológica de la Fase 7**: diseño experimental de la comparación de modelos (vigente) y marco comparativo entre arquitecturas (alcance reducido) |
| `artefactos-capa-datos/` | arquitectura v3 · consultas doradas `G1…G8` · comparativa de motores |
| `historico/` | bitácora (`BITÁCORA §N`), README v0.11, evaluación del 09-11 |

---

## 3. Catálogo

### 3.1 Tareas `T-…`

#### Fase 2 — Comportamientos dinámicos

| id | tarea | estado |
|---|---|---|
| T-201 | Herramienta de medición del host (`banco-metrics`) | ✅ (modo k3s desde 2026-09-15) |
| T-202 | Línea base de recursos del banco v1 | ✅ |
| T-203 | Bloque de medición de GPU | ✅ |
| T-204 | Consumo pico por contenedor **bajo campaña** | ⬜ |
| T-205 | Regla de validez de ventanas de experimento (swap, OOM, caídas) | ⬜ |
| T-206 · T-207 | Estado de salud `h_i(t)` y su propagación | ⛔ D-A |
| T-208 | Motor de trabajo real por recurso (sustituye a los escenarios) | ✅ |
| T-209 | `TemporalEngine` como proceso de Poisson no homogéneo (NHPP) explícito | ⬜ |
| T-210 | Esquema JSON de campaña de fallos + validador | ✅ |
| T-211 | Retirar `scenario` y aceptar campañas en el intérprete | 🟡 |
| T-212 | Prueba de integración cascada + gradual + Poisson | ⬜ |
| T-213 | Ciclo semanal y base de tiempo | ✅ |
| T-217 | Variabilidad declarada de la línea base | ✅ 2026-09-26 |
| T-218 | Reloj simulado consultable y continuo (`banco.reloj`) | ✅ 2026-09-26 |
| T-214 | Calibrar el punto de operación (banda de error 0,5–2 % en el pico) | 🟡 recalibrado y desplegado; falta medir el pico |
| T-DUP1…6 | Investigación de duplicación de filas | ✅ no había duplicación · resto ⛔ |
| T-DUP7 | Transacción o salto como unidad de análisis | → pregunta A1 |

#### Fase 3 — Arquitecturas declarativas

| id | tarea | estado |
|---|---|---|
| T-001…T-010 | Apagar v1, referencia de reposo, SIGTERM, k3s, Helm, sondas, importar imágenes, overhead | ✅ |
| T-011 | Instalar y medir Chaos Mesh | ✅ |
| T-012 · T-013 | Derivar `requests/limits` · separar piso global de costo por arquitectura | ✅ |
| T-014 · T-033 | Re-derivar recursos **bajo carga de campaña** · revisar `limits` | ⬜ |
| T-015 | Validar el vector de complejidad contra literatura | ⬜ |
| T-016 | Chart de Helm base | ✅ |
| T-017 | JSON Schema del manifiesto | ⬜ |
| T-018 | Vector de complejidad como módulo y artefacto propio | ⬜ |
| T-019 | Aislamiento entre arquitecturas (`NetworkPolicy` + cuota) | ✅ 2026-09-26, verificado en las dos |
| T-020 | Kafka/Redis: charts de comunidad o manifiestos propios | ⬜ |
| T-021 | Documentar la arquitectura Kubernetes | 🟡 |
| T-022 · T-023 | Arquitectura A · Arquitectura B | ✅ |
| T-024 · T-040 | Arquitectura C · Arquitectura D | ⬜ |
| T-025 | Arquitecturas coexistiendo (H6) | 🟡 2 de 4 |
| T-026 | Vector de complejidad documentado por arquitectura | 🟡 |
| T-027 | Costo unitario real de `stateful-service`, `cache`, `queue` | 🟡 |
| T-028 · T-032 | Nombres a mano en Spark · DataNode | ⛔ componentes retirados |
| T-029 | Generador libre de la convención `zoneN` | ✅ |
| T-030 | Despliegue v2 extremo a extremo | ✅ |
| T-031 · T-034 | Grafana estable · *datasources* | ✅ |
| T-035 | `saltos_esperados` en el vector de complejidad | ⬜ |
| T-036 | Versiones de imagen fijadas | ✅ |
| T-037 | Perfil de tráfico como artefacto versionado | ⬜ |
| T-K1 | Dimensionar Kafka | 🟡 |
| T-B1 · T-S1 | Dimensionar Trino · Spark | ⛔ retirados |
| T-D1 | Sustituto de la verificación externa de trazas | ⬜ |

#### Fase 4 — Fallos

| id | tarea | estado |
|---|---|---|
| T-215 | Primeras campañas de Chaos Mesh con comprobación dirigida (mecanismo F) | 🟡 ejecutor y 3 campañas listos; **0 inyecciones** |
| T-216 | Endpoint de administración / actuador de campañas (mecanismo G) | 🟡 desplegado y probado; Byzantine pendiente |

#### Fase 5 — Series temporales

| id | tarea | estado |
|---|---|---|
| T-038 | Adecuación de muestreo (p05 ≥ 20 filas/ventana, condicionado a la fase del ciclo) | 🟡 |
| T-039 | Purga de ancho W en cada corte y partición de tres vías | ⬜ |
| T-041 | Barrido de ventanas a escala de sistema IT (hora, jornada, día, semana) | ⬜ |

#### Fases 7 y 8, capa de datos

| id | tarea | estado |
|---|---|---|
| T-708 | Restricción de RAM del host para el diseño experimental | ⬜ |
| T-801…T-807 | Interfaz: decisiones, contrato de lectura, topología, presupuesto, registro, control, no interferencia | ⬜ |
| T-CD1…T-CD9 | Evaluación y migración a ClickHouse (doradas, corpus, bake-off, ingesta, decisión, capa B, consultas, retirada, comparabilidad) | ✅ |
| T-CD10 | Documentar `tracer_api` | ⛔ decisión del usuario |

### 3.2 Errores conocidos `E-n`

| id | defecto | estado |
|---|---|---|
| E-1 | `endpoint` con cardinalidad sin acotar | ✅ |
| E-2 | Los tres `503` indistinguibles → columna `causa_error` | ✅ |
| E-3 | El catálogo no veía la falla gris | ✅ |
| E-4 | Columnas muertas (`tipo_operacion`, `query_params`) | ✅ |
| E-5 | Kafka con heap de 1 G dentro de 656 Mi | ✅ |
| E-6 | `hostPath` absoluto del repositorio | ✅ |
| E-7 | `inotify` del kernel en 128 | ✅ |
| E-8 | `main-api-gateway` muere si se usa para generar carga | abierto (con rodeo) |
| E-9 | Desfase entre pods de `metrics-server` | abierto |
| E-10 | Saltos/transacción impreso sobre ventana corta | ✅ |
| E-11 | `ESTADO-ACTUAL` rancio | ✅ |
| E-12 | Versiones distintas en cabeceras del plan | 🟡 |
| E-13 | «Diagnóstico actual» describe el v1 | 🟡 avisos puestos |
| E-14 | Tableros versionados en ruta v1 | ✅ |
| E-15 | Fase 7 §3.5 razona sobre Spark/HDFS | 🟡 |
| E-16 | `source_service` lleva el id de sesión | abierto (mitigado en el ventaneo) |
| E-17 | Discontinuidad del corpus (fronteras 09-09, 09-11 y 09-26) | ✅ purga ejecutada; un único régimen desde el 09-26 |
| E-17b | `503` de Envoy sin atribuir → `flags_envoy` | ✅ |
| E-18 | `desplegar.sh` solo desplegaba `arq-a` | ✅ |
| E-19 | Cambio de config de Envoy no reiniciaba pods | ✅ |
| E-20 | Comprobación de «mismo chart» mal planteada | ✅ |
| E-21 | Timeout de arista invisible como error (`status 0`) | ✅ causa corregida en manifiestos |
| E-22 | De noche el tráfico alterna entre arquitecturas | ✅ |
| E-23 | Multiplicador temporal ≈ m² | abierto |
| E-24 | `llama-server` coinquilino del host | abierto |
| E-25 | Fase del ciclo simulado no consultable | ✅ `banco.reloj` |
| E-26 | Ventanas vacías no emitidas | abierto |
| E-27 | Convenio de `format` del plugin en 6.1/6.3 | abierto |
| E-28 | `exportar.py` inexistente (Estructuras 1/2) | abierto |
| E-29 | Cambiar `uid` de tablero provisionado lo duplica | ✅ |
| E-30 | `banco-metrics` mide el v1, no k3s | ✅ |
| E-31 | Granularidad B con rutas 404 como entidades | abierto |
| E-32 | Sin aislamiento de red ni cuotas entre arquitecturas | ✅ |
| E-33 | `capacidad.py` con premisas retiradas | abierto |
| E-34 | El corpus superó el presupuesto por consulta de ClickHouse | ✅ invariantes acotadas a 24 h |
| E-35 | Resolución temporal de 1 s, no de 1 ms (`%START_TIME%` sin fracción) | abierto · congelado |
| E-36 | Una calibración medida sin control del host no mide el banco | abierto · reabre T-214 |

### 3.3 Decisiones

**Tomadas dentro de las fases (`D-f.n`)**

| id | decisión |
|---|---|
| D-2.1 | Instrumentación propia del host en vez de exportadores estándar |
| D-2.2 | Los mecanismos de Fase 2 se construyen sobre el banco v2 |
| D-2.3 | Motor de trabajo real: latencia y error son consecuencia, no parámetro |
| D-2.4 | Qué nodo lleva la línea base de error — cerrada por consecuencia (2026-10-27) |
| D-2.5 | Qué `causa_error` es la línea base — cerrada (2026-11-10) en (a): **se mide**, y se le exige estabilidad |
| D-2.6 | El caudal del generador no está declarado — cerrada (2026-10-27) |
| D-2.7 | La cuota CFS es **la unidad del modelo** (1 unidad = 10 ms = 100 mCPU) — cerrada (2026-11-10) |
| D-2.8 | Cuántos nodos se calibran en banda: **todos** — cerrada (2026-10-27) |
| D-2.9 | Fase del ciclo durante las campañas; **fin de semana eliminado** — cerrada (2026-11-10) |
| D-2.10 | Forma del reparto del error: **A1 · B17 · C5** — cerrada (2026-11-10) |
| D-2.11 | La periodicidad del tráfico es **parámetro declarado del motor**, no supuesto sobre los sistemas reales — reencuadre (2026-11-10) |
| **D-2.12** | **Cuánto acelerar el reloj, y con qué caudal — CERRADA el 2026-11-17: el reloj se queda en 150.** Las campañas no se aceleran (una de 1 800 s dura 1 800 s), así que lo único que acortaba era la captura de ciclos. El caudal (T-224) espera a después de T-226. **El ancho de ventana pasa a ser un eje que se barre** —**150/300/600 s** con salto 150 s, T-234— con los suelos medidos en **E-64**. `artefactos-fase2/decisiones-tomadas-2026-11-17.md` |
| D-3.1 | Kubernetes (k3s) + Helm |
| D-4.1 | Chaos Mesh para L1/L2, código propio para L3 (híbrido) |
| D-8.1 · D-8.2 · D-8.3 | Tecnología, forma de aplicar cambios y alcance mínimo de la interfaz (abiertas) |

**Planteadas al usuario (`D-X`, en `15-registro-abierto.md §1`)**

| id | pregunta | respuesta |
|---|---|---|
| D-A | ¿Implementar el estado de salud `h_i(t)`? | **No** |
| D-B | ¿El valle del ciclo es problema de muestreo o del fenómeno? | Criterio condicionado a la fase; el perfil de tráfico debe llegar a ser **propio de cada arquitectura** |
| D-C | Base de tiempo y ciclo semanal | 1 día simulado = 1 h. **Sin fines de semana desde el 2026-11-10** (D-2.9): `CICLO_SEMANAL=0`, los siete días son laborables. Reversible con el interruptor. **Reencuadrada por D-2.11**: la periodicidad es un **parámetro declarado del motor de tráfico**, no un supuesto sobre los sistemas reales (T-231) |
| D-D | ¿Cuántas arquitecturas y cómo? | 4, simultáneas |
| D-E | Diferenciación por endpoint | Indefinida: evaluar alternativas |
| D-F | ¿Prometheus? | Sí, y reconciliar el cruce con trazas. **Con tarea desde el 2026-11-17: T-232**, que lo une a la opción A de T-223. La sonda ya existe (cAdvisor del kubelet publica el ahogo por contenedor); lo que falta es el *join*, que es **R-3** |
| D-G | Niveles de horizonte de entrenamiento | Cuando el banco esté listo |
| D-H | *Fail-slow* con Chaos Mesh o nativo | **Los dos mecanismos**, como fallos distintos, y los dos en las cuatro arquitecturas |
| D-I | Presupuesto y aislamiento por arquitectura | **Corregida contra medición (2026-10-24): el aislamiento es parcial por dimensión.** Comparten además generador, reloj, `main-api-gateway` y `global-redis`, y eso es **deliberado** |
| D-J | Tabla de resultados de Fase 7 | `banco.resultados` en ClickHouse |
| D-K | GPU | ⚠️ **REABIERTA el 2026-11-14:** `nvidia-smi` falla, los módulos están sin cargar y `lspci` no muestra ningún dispositivo NVIDIA. Afecta al presupuesto de la Fase 7 |

### 3.4 Riesgos `R-n`

| id | riesgo |
|---|---|
| R-1 | Sin coste por endpoint: el *partial failure* por endpoint y la granularidad B no tienen señal |
| R-2 | Métricas por pod desfasadas entre sí |
| R-3 | `id_recurso` (`pricing-api-1`) no coincide con la etiqueta del pod (`pricing-api`) |
| R-4 | Con saturación por cgroup, el error aparece en el llamador y no en el pod saturado |
| R-5 | Los mecanismos de Fase 2 y 4 deben definirse sobre el **rol declarado** del nodo, no sobre su nombre ni su posición, o dejan de ser comparables entre arquitecturas |

### 3.5 Hitos `Hn`

| id | hito | estado |
|---|---|---|
| H1 | Banco v1 de punta a punta, congelado | ✅ |
| H2a | Clúster Kubernetes + Chaos Mesh operativos | ✅ |
| H2 | Arquitectura A sobre Kubernetes | ✅ |
| H3 | Un fallo de prioridad 1 inyectado y verificado con campaña | ⬜ |
| H4 | Primer dataset validado contra H3, con cortes de horizonte | ⬜ |
| H5 | Tablero 6.2 anota el fallo de H3 | ⬜ |
| H6 | Arquitecturas piloto simultáneas | 🟡 2 de 4 |
| H7 | Los 4 modelos entrenan sobre la Arquitectura A | ⬜ |
| H8 | Resultados exportados y visibles en 6.4 | ⬜ |
| H9 | Interfaz muestra arquitecturas, complejidad y presupuesto | ⬜ |

### 3.6 Mecanismos de error del motor (letras A–G)

| mecanismo | qué es | cómo se ve en la traza |
|---|---|---|
| **A** shedding | el nodo rechaza por exceso de peticiones en vuelo (`en_vuelo`) | `503`, `causa_error = shed` |
| **B** timeout de arista | el llamador aborta tras `timeout_ms` | en el llamado: `status 0`, `flags_envoy = DC` |
| **C** deadline propio | el nodo corta su propio trabajo | `503`, `causa_error = deadline` |
| **D** propagación | fallo de una dependencia: `estricta` → `503 dependencia`; `parcial` → `200` con cuerpo recortado | `dependencia` / `degradado` |
| **E** memoria residente | presión contra `limits.memory` | latencia, OOM |
| **F** Chaos Mesh | fallos inyectados desde fuera (red, CPU, memoria, caída) vía `ejecutar-campana.py` | según el CRD; registrado en `banco.campanas` — **sin correr aún** |
| **G** estado de aplicación | deriva de configuración y rampas por el actuador `127.0.0.1:8082` (T-216); Byzantine pendiente | actuador construido, sin desplegar |
| **4xx** | peticiones malformadas del generador (1 %) | `404` |

### 3.7 Preguntas de orientación (doc 12)

| id | pregunta |
|---|---|
| A1 | ¿La serie cuenta transacciones o saltos? |
| A2 | ¿Saltos por transacción entra en el vector de complejidad? |
| A3 | ¿Qué se etiqueta como anómalo: ventana, transacción o servicio? |
| B1 | ¿Cuántas arquitecturas entran en el estudio? |
| B2 | ¿El vector de complejidad es artefacto por despliegue? |
| B3 | ¿Se miden los costos reales de `stateful`, `cache` y `queue`? |
| C1 | ¿Catálogo de fallos entero o recortado? |
| C2 | ¿*Ground truth* por inyección o por observación? |
| C3 | ¿Sustituto de la verificación externa de trazas? |
| D1 | ¿Ventana y stride fijos o barrido? |
| D2 | ¿`train/test` por tiempo o por campaña? |
| E1 | ¿Prometheus para el panel 6.1? |
| E2 | ¿Tabla propia para el panel 6.4? |

### 3.8 Consultas doradas `G1…G8`

| id | qué comprueba |
|---|---|
| G1 | Volumen y rango temporal |
| G2 | Identidad de fila (cero duplicados sobre la clave de salto) |
| G3 | Distribución de saltos por transacción |
| G4 | Tasa de transacciones multi-salto |
| G5 | *Golden signals* por servicio |
| G6 | Cardinalidades |
| G7 | Prueba de esfuerzo (agrupación por todas las columnas) |
| G8 | Encadenamiento causal de trazas de 4 saltos |

### 3.9 Tablas de ClickHouse

| tabla | qué guarda | quién escribe |
|---|---|---|
| `banco.trazas` | una fila por salto de cada transacción | Envoy → Fluent Bit → Kafka → vista `mv_<id>` |
| `banco.series` · `banco.datasets` | series ventaneadas (formato largo) y su catálogo | `ventanear.py` |
| `banco.reloj` *(2026-09-26)* | reloj simulado y factores de variabilidad declarada, por arquitectura, cada 5 s | generador 2.1 |
| `banco.campanas` *(creada al correr la primera campaña)* | *ground truth* de cada evento inyectado, con inicio y fin reales | `ejecutar-campana.py` |
