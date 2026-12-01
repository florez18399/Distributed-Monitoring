# Fase 7 — notas de cabecera originales (2026-09-26)

> Archivado el 2026-10-24. La cabecera tenía tres notas apiladas en orden inverso, y dos de sus
> afirmaciones dejaron de ser ciertas: «el banco está congelado» y «el diseño actual tiene exactamente
> dos arquitecturas desplegadas». Estado vigente: la cabecera de
> `08-fase7-metodologia-experimental.md`.

> ## ⚠️ Base metodológica: leer primero (dos documentos, en este orden)
>
> **1 · `artefactos-fase7/diseno-experimental-comparacion-modelos-2026-09-26.md` — VIGENTE.**
> Fija el diseño tras la decisión del usuario del 2026-09-26: **los 4 modelos se comparan sobre una
> misma arquitectura y una misma configuración** (la configuración es el *bloque*, el modelo es el
> *tratamiento*), y **nunca** el mismo modelo entre arquitecturas distintas. El vector de
> complejidad pasa a ser variable **descriptiva** y, si se refina, **paramétrica dentro de una misma
> familia de arquitectura**. Trae el protocolo de `[Demsar-2006]`, la advertencia de
> pseudo-replicación, tres alternativas de niveles del factor complejidad, el costo de captura y 17
> preguntas abiertas.
>
> **2 · `artefactos-fase7/marco-comparativo-arquitecturas-2026-09-26.md` — ALCANCE REDUCIDO.**
> Planteó el problema de comparar *entre* arquitecturas; la decisión de arriba lo disuelve en su
> mayor parte. **Sigue vigente** su inventario de los diez parámetros del manifiesto fuera del
> vector de complejidad: ya no como amenaza entre arquitecturas, sino como **lo que debe mantenerse
> idéntico entre niveles** de la niveles del factor complejidad.
>
> ## Nota anterior (2026-09-26, primera versión)
>
> **`artefactos-fase7/marco-comparativo-arquitecturas-2026-09-26.md`** es la base de esta fase y
> está **pendiente de validación**. Establece, con medición contra el banco, que el vector de
> complejidad **no captura** las diferencias que hoy existen entre `arq-a` y `arq-b`: siete
> parámetros del manifiesto quedan fuera de él y dos son confusores graves —`politica_dependencia`
> (que decide en qué columnas aparece un fallo) y la distancia al codo (que amplifica todo fallo
> inyectado y afecta directamente al eje «tiempo de detección»)—.
>
> Ese documento deja abierta la decisión de **qué base comparativa adopta la tesis** (sus tres
> opciones en §6), y mientras no se resuelva **el banco está congelado**: nada de cambios de
> manifiesto, de esquema ni de calibración. Todo lo que esta fase diga sobre comparabilidad entre
> arquitecturas queda subordinado a esa decisión.
>
> Nota relacionada: la advertencia de §3.5 de este mismo documento —«con dos puntos no se distingue
> una tendencia de una diferencia»— **se aplica al diseño actual**, que tiene exactamente dos
> arquitecturas desplegadas.

