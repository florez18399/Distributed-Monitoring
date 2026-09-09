-- =============================================================================
-- OBSOLETO desde 2026-08-26 (T-CD5). NO EJECUTAR.
--
-- Esta tabla vivia en Hive sobre ficheros Parquet en HDFS, consultada por Trino.
-- Los tres motores se retiraron. El esquema vigente esta declarado en:
--     k8s/base/30-clickhouse.yaml   (ConfigMap `clickhouse-esquema`)
--
-- Dos diferencias con lo de abajo, ambas deliberadas:
--   1. 18 columnas en vez de 22. year/month/day/hour existian SOLO porque Hive
--      necesitaba particiones fisicas en el arbol de directorios; ClickHouse
--      particiona por toYYYYMMDD(event_timestamp).
--   2. id_consumer es Nullable. Aqui era `varchar` sin mas, y 123 de las 497 813
--      filas del corpus lo tienen NULL: declararlo no-nullable las convertia en
--      cadena vacia sin aviso. Lo detecto la consulta dorada G6.
--
-- Se conserva porque es el esquema con el que se produjeron los resultados de
-- Fase 1 y la linea base.
-- =============================================================================

-- ============================================================
-- Tabla principal de trazas - Sistema Distribuido por Zonas
-- ============================================================
-- Ejecutar en Trino contra el catálogo Hive:
--   trino --execute "$(cat create-tables.sql)"
--
-- Prerequisitos:
--   - Hive Metastore corriendo y accesible
--   - HDFS con namenode accesible en hdfs://namenode:9000
--   - Directorio /data/trazas_v5 existente en HDFS
-- ============================================================

CREATE TABLE IF NOT EXISTS hive.default.trazas_logs_v5 (
   date_transaction varchar,
   endpoint varchar,
   id_consumer varchar,
   id_recurso varchar,
   id_transaccion varchar,
   ip_consumer varchar,
   ip_transaccion varchar,
   req_body_size bigint,
   resp_body_size bigint,
   status_response integer,
   time_transaction bigint,
   tipo_operacion varchar,
   query_params varchar,
   event_timestamp timestamp(3),
   consumer_type varchar,
   source_zone varchar,
   source_service varchar,
   zona varchar,
   year integer,
   month integer,
   day integer,
   hour integer
)
WITH (
   external_location = 'hdfs://namenode:9000/data/trazas_v5',
   format = 'PARQUET',
   partitioned_by = ARRAY['zona','year','month','day','hour']
);

-- Sincronizar particiones existentes en HDFS
CALL system.sync_partition_metadata('default', 'trazas_logs_v5', 'FULL');
