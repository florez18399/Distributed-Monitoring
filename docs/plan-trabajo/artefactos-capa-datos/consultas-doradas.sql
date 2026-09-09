-- ============================================================================
-- CONSULTAS DORADAS — criterio de aceptacion de la capa de datos (T-CD1)
--
-- Un motor candidato SOLO es admisible si reproduce EXACTAMENTE estos ocho
-- resultados sobre el corpus congelado `trazas_corpus.parquet`.
-- Se fijan ANTES de medir ningun motor, deliberadamente: es lo que impide que
-- la eleccion se justifique a posteriori.
--
-- El arbitro neutral es DuckDB sobre el Parquet. Trino es un candidato mas,
-- no la referencia.
--
-- Dialecto: los percentiles y `count_if` cambian por motor. Las desviaciones
-- permitidas estan anotadas en cada consulta; cualquier otra invalida el
-- resultado.
-- ============================================================================

-- G1 — Volumen y ventana temporal.
--      Verifica que el motor ingirio TODAS las filas y no perdio ninguna.
SELECT count(*)               AS filas,
       min(event_timestamp)   AS desde,
       max(event_timestamp)   AS hasta
FROM trazas;

-- G2 — IDENTIDAD DE FILA. La consulta que cierra T-DUP1.
--      La clave real es (id_transaccion, id_recurso) = un salto.
--      `sobrantes` DEBE ser 0. Si no lo es, el motor duplico en la ingesta.
SELECT count(*)          AS saltos,
       sum(n)            AS filas,
       sum(n) - count(*) AS sobrantes,
       max(n)            AS max_repeticiones
FROM (SELECT id_transaccion, id_recurso, count(*) AS n
      FROM trazas GROUP BY id_transaccion, id_recurso) h;

-- G3 — Distribucion de saltos por transaccion.
--      El maximo DEBE ser 4: los 4 servicios de la malla. Un maximo mayor
--      significa duplicacion; uno menor, perdida de filas.
SELECT saltos, count(*) AS transacciones
FROM (SELECT id_transaccion, count(*) AS saltos FROM trazas GROUP BY id_transaccion) t
GROUP BY saltos ORDER BY saltos;

-- G4 — Tasa de transacciones multi-salto, global y por hora.
--      Fue el "38,4 % de duplicacion" de Fase 1. Es una propiedad estable del
--      trafico, no un defecto. CAST a DOUBLE obligatorio: con DECIMAL la
--      division trunca y produce una uniformidad falsa (ver duplicacion-analisis.md).
SELECT CAST(count(*) - count(DISTINCT id_transaccion) AS DOUBLE)
       / CAST(count(*) AS DOUBLE) * 100 AS pct_multisalto
FROM trazas;

-- G5 — GOLDEN SIGNALS por servicio. Es literalmente el panel 6.1 de Fase 6:
--      si un motor no puede con esto, no sirve para el trabajo.
--      Percentiles: DuckDB/Trino `approx_percentile`; ClickHouse `quantile`;
--      PostgreSQL/Timescale `percentile_cont`; QuestDB `approx_percentile`;
--      OpenSearch agregacion `percentiles`. Tolerancia: +-1 ms.
SELECT id_recurso,
       count(*)                                              AS peticiones,
       avg(time_transaction)                                 AS media_ms,
       approx_percentile(time_transaction, 0.50)             AS p50,
       approx_percentile(time_transaction, 0.95)             AS p95,
       approx_percentile(time_transaction, 0.99)             AS p99,
       100.0 * count(*) FILTER (WHERE status_response >= 500) / count(*) AS pct_5xx,
       100.0 * count(*) FILTER (WHERE status_response BETWEEN 400 AND 499) / count(*) AS pct_4xx
FROM trazas GROUP BY id_recurso ORDER BY id_recurso;

-- G6 — Cardinalidad. Es la prueba del analisis de §4 del documento 11: el motor
--      debe seguir siendo consultable sobre columnas de cardinalidad ilimitada.
SELECT count(DISTINCT id_transaccion) AS c_transaccion,
       count(DISTINCT id_consumer)    AS c_consumer,
       count(DISTINCT source_service) AS c_source_service,
       count(DISTINCT ip_consumer)    AS c_ip_consumer,
       count(DISTINCT id_recurso)     AS c_recurso,
       count(DISTINCT endpoint)       AS c_endpoint
FROM trazas;

-- G7 — PRUEBA DE ESFUERZO. Agregacion por las 17 columnas de la tabla.
--      Esta consulta mato a los dos workers de Trino con limits.memory=1184Mi.
--      Aqui deja de ser un accidente y pasa a ser criterio: un motor que no la
--      sobreviva dentro de su presupuesto de memoria queda descartado.
SELECT count(*) AS grupos FROM (
  SELECT date_transaction, endpoint, id_consumer, id_recurso, id_transaccion,
         ip_consumer, ip_transaccion, req_body_size, resp_body_size,
         status_response, time_transaction, tipo_operacion, query_params,
         event_timestamp, consumer_type, source_zone, source_service
  FROM trazas
  GROUP BY date_transaction, endpoint, id_consumer, id_recurso, id_transaccion,
           ip_consumer, ip_transaccion, req_body_size, resp_body_size,
           status_response, time_transaction, tipo_operacion, query_params,
           event_timestamp, consumer_type, source_zone, source_service) g;

-- G8 — ENCADENAMIENTO CAUSAL. El criterio de descarte mas importante.
--      Recupera una traza completa de 4 saltos con su cadena source_service ->
--      id_recurso. Sin esto no hay cascada (Fase 2 §2.1), ni granularidad C
--      (Fase 5), ni hipotesis de GDN (Fase 7 §1).
SELECT count(*) AS trazas_de_4_saltos_con_cadena_completa
FROM (SELECT id_transaccion
      FROM trazas
      GROUP BY id_transaccion
      HAVING count(*) = 4 AND count(DISTINCT id_recurso) = 4
         AND count(DISTINCT source_service) >= 2) x;
