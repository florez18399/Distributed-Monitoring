# 09 — Cronograma Tentativo y Dependencias entre Fases

**Versión del plan:** 0.32.0 · **Última edición:** 2026-10-24

Este archivo no fija fechas (el usuario no definió un plazo en `PlanTrabajo.txt`); define **orden de ejecución, paralelismo posible, y qué bloquea a qué**, para que el agente ejecutor pueda planificar sprints/hitos concretos una vez se le asigne un calendario real.

## 1. Orden recomendado

```
Semana/Sprint 1        Fase 1 (comprensión arquitectónica) — bloqueante para todo lo demás
                       ✅ cerrada 2026-08-21

                       Fase 2 §2.0 (instrumentación de recursos del host) — insertada
                       ✅ cerrada 2026-08-21; el resto de Fase 2 se pospone (ver abajo)

Semana/Sprint 2         Fase 3 §3.0 (migración a Kubernetes, "banco v2") — sub-hito H2a,
                        bloqueante para Fase 3 (resto), Fase 4 (Chaos Mesh depende del
                        clúster) y —desde v0.6.0, por D-2.2— también para Fase 2 §2.1-§2.4
                        ▶ EN EJECUCIÓN desde 2026-08-21 (banco v1 apagado para liberar host)

Semana/Sprint 3-5       Fase 3 (arquitecturas piloto A/B/C) ┐
                        Fase 2 §2.1-§2.4 (comportamientos)   ├─ en paralelo, con
                        Fase 4 (taxonomía de fallos)          ┘  sincronización frecuente
                                                                  (comparten el "motor de
                                                                   comportamiento", ver
                                                                   README §4; Fase 4 no puede
                                                                   avanzar en L1/L2 hasta que
                                                                   H2a esté completo)

Semana/Sprint 6-7       Fase 5 (series temporales) — requiere que 3/2/4 tengan al menos
                        un entregable mínimo (Arquitectura A + un fallo implementado); incluye
                        generar los cortes de dataset por horizonte de entrenamiento (Fase 7 §3.4)

Semana/Sprint 7-8       Fase 6 (dashboards) — 6.1/6.2 pueden empezar en paralelo a Fase 5;
                        6.3/6.4 dependen de Fase 5/7 respectivamente

Semana/Sprint 8-12      Fase 7 (metodología experimental) — la más costosa en cómputo (1×
                        GPU RTX 3060 12GB, sin paralelismo multi-GPU — ver `08-fase7...`
                        Diagnóstico), depende de que Fase 5 entregue datasets estables
                        para los 4 ejes (arquitectura, ventana, horizonte, fallo)

Transversal, al final       Fase 8 (interfaz de control y visualización) — nueva en v0.8.0.
                        Requiere el banco ya definido (Fase 3 + Fase 2). 8.1 (vista de
                        topología y complejidad) es el entregable comprometido; 8.2
                        (control de comportamientos) es opcional y sujeto a que el
                        trabajo experimental esté encaminado
```

## 2. Justificación del paralelismo Fase 2/3/4

Aunque el `README.md §3` presenta las fases en cadena para fines de lectura, en ejecución real:

- **Fase 3** puede avanzar de forma independiente en la definición del manifiesto ampliado y el marco de complejidad sin esperar a que Fase 2/4 estén terminadas — solo necesita que el *tipo* de nodo/arista contemple los ganchos que Fase 2/4 van a necesitar (estado de salud compartido, campaña de fallos por nodo).
- **Fase 2 y Fase 4 comparten implementación** (nota de fusión, `README.md §3`) y deben coordinarse como un solo equipo/sprint, no como dos entregables separados que luego se integran.
- El primer punto de sincronización real entre las tres es: Fase 3 debe tener la Arquitectura A (cadena lineal, retrocompatible) desplegable **antes** de que Fase 2/4 empiecen a probar sus mecanismos de comportamiento — de lo contrario no hay dónde inyectar los fallos.
- **Añadido v0.2.0:** con la migración a Kubernetes decidida (Fase 3 §3.0), este paralelismo tiene una precondición dura que no existía en v0.1.0: el clúster + Chaos Mesh deben estar operativos (H2a) antes de que Fase 4 pueda implementar cualquier fallo L1/L2, porque D-4.1 ató esos mecanismos a Chaos Mesh. Fase 2 (que no depende de Chaos Mesh, solo de Redis) sí puede avanzar en paralelo a H2a sin bloquearse.
- **Corregido v0.6.0 — el paralelismo de Fase 2 con H2a queda anulado en la práctica.** Aunque conceptualmente Fase 2 sigue sin depender de Chaos Mesh, el usuario decidió (D-2.2, `03-fase2...`) posponer §2.1-§2.4 hasta después de H2a: implementarlos sobre el banco v1 obligaría a validarlos dos veces y a escribir cableado de campañas que Helm reemplazaría. Se suma una restricción física medida en Fase 2 §2.0: **el host no sostiene el banco v1 y un clúster Kubernetes simultáneamente**, de modo que el paralelismo no era realizable en este hardware aunque se hubiera querido. Secuencia efectiva: **H2a → Fase 2 (§2.1-§2.4) sobre el banco v2**, con Fase 3 (resto) y Fase 4 en paralelo a partir de ahí.

## 3. Hitos de validación cruzada (checkpoints obligatorios, no solo checklist interno de cada fase)

| Hito | Condición de paso | Fases involucradas |
|---|---|---|
| H1 ✅ *cumplido 2026-08-21* | Banco actual corre de punta a punta sin intervención manual no documentada; congelado como "banco v1" | Fase 1 |
| H2a ✅ *cumplido 2026-08-31* | Clúster Kubernetes operativo con Chaos Mesh instalado y validado; arquitectura documentada (§3.0). **Condición añadida v0.5.0:** `requests`/`limits` de cada pod derivados del consumo *medido* (`banco-metrics`), no estimados, y overhead del clúster vacío medido contra el margen real del host. **Condición añadida v0.8.0:** el presupuesto expresado como modelo de capacidad (piso vs. arquitecturas) y no como suma fija, con los tamaños arbitrarios medidos *(T-B1 se cerró sin ejecutar: Trino fue retirado; T-S1 decayó con Spark)* | Fase 3 |
| H2 ✅ *cumplido 2026-08-31* | Arquitectura A (retrocompatible) desplegada sobre Kubernetes con el manifiesto ampliado | Fase 3 |
| H3 | Al menos 1 fallo de Prioridad 1 (Fase 4 §2) implementado vía Chaos Mesh y verificado sobre la Arquitectura A, con campaña mixta básica (Fase 2) funcionando | Fase 2, Fase 3, Fase 4 |
| H4 | Primer dataset de Estructura 1/Granularidad A generado y validado contra H3; incluye al menos 2 cortes de horizonte de entrenamiento (Fase 7 §3.4) | Fase 5 |
| H5 🟡 **1 de 2 tipos de fallo, 2026-10-11** | El mecanismo de anotación está verificado contra la API de Grafana (2 anotaciones del piloto, etiquetas `c-100-a-saturacion`/`arq-a`/`anomalia`/`saturacion`), pero con **un solo mecanismo**. Depende de H3, que sigue abierto | Fase 6 |
| H6 ✅ **superado el 2026-10-05** — son **4 de 4**, no 3 de 3: `arq-a`, `arq-b`, `arq-c` y `arq-d` coexisten en 40 pods, con el 1,91× de sobrecompromiso de `limits.cpu` declarado en `ESTADO-ACTUAL.md §2`. *(Antes: 🟡 2 de 3 el 2026-08-31.)* | Las arquitecturas piloto desplegadas simultáneamente sobre Kubernetes, con `topology-metrics.json` calculado para cada una | Fase 3 |
| H7 | Los 4 modelos entrenan y evalúan correctamente sobre la Arquitectura A (mínimo), incluyendo al menos 2 horizontes de entrenamiento distintos (§3.4) | Fase 7 |
| H8 | Matriz de resultados exportada en el formato acordado y consumida por el dashboard comparativo (6.4) | Fase 6, Fase 7 |
| H9 *(nuevo v0.8.0)* | La interfaz visual muestra las arquitecturas desplegadas con su vector de complejidad y la ocupación del presupuesto (Fase 8 §8.1) | Fase 8 |

Ningún hito debe darse por cumplido sin que su Definition of Done (definido en el archivo de la fase correspondiente) esté satisfecho — este archivo solo secuencia, no redefine los criterios de aceptación.

**Precisión de prioridad (seguimiento 2026-08-21):** el usuario confirmó que la prioridad de ejecución inmediata es Fases 1-3 (banco robusto y parametrizable) — Fase 4 y Fase 6 no deben tratarse como comprometidas a un alcance fijo desde el inicio, sino refinarse experimentalmente una vez esa base exista. Esto no cambia el orden de este cronograma (Fase 4 ya corría en paralelo a Fase 3, no antes), pero sí implica que su checklist completo no es una meta a cumplir en el primer paso por esa fase, sino un catálogo que se va cerrando con la experiencia.

## 4. Bloqueos cruzados a vigilar activamente

- **Resuelto 2026-08-31: H2a deja de estar en la ruta crítica.** Chaos Mesh instalado y medido (T-011). El bloqueo se traslada: lo que hoy condiciona más trabajo aguas abajo no es un hito de infraestructura sino **dos decisiones sin tomar** — A1 (unidad de análisis) y C1 (qué fallos se implementan), en `12-preguntas-de-orientacion.md`. Fase 5 no puede ventanear sin A1; Fase 4 puede empezar sin C1, pero arriesga implementar fallos que luego no se usen.
- **Resuelto 2026-08-21:** las 5 preguntas abiertas de v0.1.0 tienen respuesta (`historico/README-plan-v0.11-diagnostico-y-rondas-de-decision.md §6`). El bloqueo de mayor impacto identificado en v0.1.0 (Compose vs. Kubernetes sin resolver) queda cerrado a favor de Kubernetes — pero introduce H2a como nuevo prerrequisito duro, que no existía antes: si H2a se retrasa, todo lo demás se retrasa en cascada (Fase 3 resto, Fase 4 completa, **y desde v0.6.0 también Fase 2 §2.1-§2.4 por D-2.2**, y transitivamente Fase 5-7). H2a es ahora el único hito en la ruta crítica de absolutamente todo lo pendiente.
- **Corregido v0.8.0 — el bloqueante de H2a no era de permisos, era un proceso huérfano.** El apagado ordenado de los 4 servicios propios quedó corregido y verificado (`04-fase3...§3.0`, bitácora §5), y Helm quedó instalado (v3.21.4). Lo que impide arrancar k3s es un **`k3s agent` huérfano corriendo desde el 2026-08-08** que retiene `127.0.0.1:6444`, el puerto del `kube-apiserver`; el servicio lleva 306 reintentos en bucle. Se resuelve con un `sudo kill` que debe teclear el usuario. Diagnóstico completo y comandos en `BITÁCORA §2`.
- **Nuevo v0.8.0 — la topología dejó de ser una constante del presupuesto.** Las 3 zonas × 4 aplicaciones eran una definición arbitraria del banco v1, no el objeto de estudio: la tesis compara **arquitecturas diversas declaradas de forma escalable** (`04-fase3...§3.4`). El presupuesto se expresa ahora como `PISO_INFRA + Σ COSTO_ARQUITECTURA(i)`, con herramienta de medida (`capacidad.py`). Consecuencia para el cronograma: **H6 (3 arquitecturas simultáneas) pasa de inviable a alcanzable** si se recorta el piso, porque la malla de aplicaciones solo cuesta el 14 % del presupuesto.
- **Nuevo v0.8.0 — restricción de disco levantada.** El host pasó de 98 GiB a **342 GiB (290 libres)**. La proyección de ~186 días de captura sube a ~320 días: el horizonte largo de entrenamiento de Fase 7 §3.4 deja de estar limitado por el almacenamiento. La RAM sigue siendo el recurso escaso.
- La priorización de fallos (antes pregunta abierta #5) está confirmada a favor de profundidad, con el criterio adicional de realismo (`05-fase4...§2`) — vigilar que el ejecutor no relaje este criterio por presión de tiempo sin documentarlo explícitamente.
- El experimento de transferencia few-shot de TranAD (Fase 7 §1) requiere que **al menos 2** arquitecturas piloto existan — es el único punto donde Fase 7 depende de H6 completo y no solo de H2.
- **Nuevo v0.5.0 — el recurso escaso inmediato no es la GPU, es la RAM del host.** Medido con `banco-metrics` (Fase 2 §2.0): el host (8 vCPU / 15 GiB) corre con swap permanente al ~50% con solo el banco v1 de 3 zonas, y cabe **una** zona más, no dos. Esto afecta a H2a (el clúster local suma su propio overhead sobre un host sin margen → planear con la v1 apagada) y a cualquier experimento de Fase 2/4 que componga varios mecanismos simultáneos. Además, la GPU RTX 3060 **aún no está conectada** a este host, así que todas las estimaciones de tiempo de cómputo de Fase 7 siguen sin validación empírica.
- **Nuevo v0.2.0:** el cómputo de Fase 7 es una sola GPU (RTX 3060 12GB) sin paralelismo — la matriz de 5 dimensiones (§5 de `08-fase7...`) es el recurso más escaso de todo el plan; vigilar que Fase 5 no genere más cortes de horizonte/ventana de los que Fase 7 puede razonablemente entrenar en el tiempo disponible.

---
*Última edición: 2026-08-23 · Versión del plan: 0.8.0*
