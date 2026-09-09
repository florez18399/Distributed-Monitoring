#!/usr/bin/env python3
"""Calcula los resultados de referencia de las consultas doradas con DuckDB
sobre el corpus congelado. DuckDB es el arbitro neutral: no es candidato a
motor en vivo (no es servidor), asi que no puede favorecerse a si mismo."""
import duckdb, json, sys, time

CORPUS = "capa-datos/corpus/trazas_corpus.parquet"
con = duckdb.connect()
con.execute(f"CREATE VIEW trazas AS SELECT * FROM read_parquet('{CORPUS}')")

def q(sql):
    t = time.perf_counter()
    rows = con.execute(sql).fetchall()
    cols = [d[0] for d in con.description]
    return {"ms": round((time.perf_counter()-t)*1000, 1),
            "cols": cols,
            "rows": [[str(v) for v in r] for r in rows]}

G = {}
G["G1_volumen"] = q("SELECT count(*) AS filas, min(event_timestamp) AS desde, max(event_timestamp) AS hasta FROM trazas")
G["G2_identidad_fila"] = q("""
SELECT count(*) AS saltos, sum(n) AS filas, sum(n)-count(*) AS sobrantes, max(n) AS max_rep
FROM (SELECT id_transaccion, id_recurso, count(*) AS n FROM trazas GROUP BY 1,2) h""")
G["G3_saltos_por_transaccion"] = q("""
SELECT saltos, count(*) AS transacciones
FROM (SELECT id_transaccion, count(*) AS saltos FROM trazas GROUP BY 1) t
GROUP BY 1 ORDER BY 1""")
G["G4_pct_multisalto"] = q("""
SELECT round(CAST(count(*)-count(DISTINCT id_transaccion) AS DOUBLE)/CAST(count(*) AS DOUBLE)*100, 2) AS pct
FROM trazas""")
G["G5_golden_signals"] = q("""
SELECT id_recurso, count(*) AS peticiones,
       round(avg(time_transaction),1) AS media_ms,
       CAST(quantile_cont(time_transaction,0.50) AS BIGINT) AS p50,
       CAST(quantile_cont(time_transaction,0.95) AS BIGINT) AS p95,
       CAST(quantile_cont(time_transaction,0.99) AS BIGINT) AS p99,
       round(100.0*count(*) FILTER (WHERE status_response>=500)/count(*),2) AS pct_5xx,
       round(100.0*count(*) FILTER (WHERE status_response BETWEEN 400 AND 499)/count(*),2) AS pct_4xx
FROM trazas GROUP BY 1 ORDER BY 1""")
G["G6_cardinalidad"] = q("""
SELECT count(DISTINCT id_transaccion) AS c_transaccion, count(DISTINCT id_consumer) AS c_consumer,
       count(DISTINCT source_service) AS c_source_service, count(DISTINCT ip_consumer) AS c_ip_consumer,
       count(DISTINCT id_recurso) AS c_recurso, count(DISTINCT endpoint) AS c_endpoint
FROM trazas""")
G["G7_esfuerzo_17_columnas"] = q("""
SELECT count(*) AS grupos FROM (
  SELECT date_transaction,endpoint,id_consumer,id_recurso,id_transaccion,ip_consumer,
         ip_transaccion,req_body_size,resp_body_size,status_response,time_transaction,
         tipo_operacion,query_params,event_timestamp,consumer_type,source_zone,source_service
  FROM trazas GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17) g""")
G["G8_cadena_causal"] = q("""
SELECT count(*) AS trazas_4_saltos FROM (
  SELECT id_transaccion FROM trazas GROUP BY 1
  HAVING count(*)=4 AND count(DISTINCT id_recurso)=4 AND count(DISTINCT source_service)>=2) x""")

json.dump(G, open("capa-datos/resultados/referencia.json","w"), indent=1, ensure_ascii=False)
for k,v in G.items():
    print(f"\n### {k}  ({v['ms']} ms)")
    print("  " + " | ".join(v["cols"]))
    for r in v["rows"][:8]:
        print("  " + " | ".join(r))
