#!/usr/bin/env bash
run(){ echo "### $1"; S=$(date +%s%N); docker exec bo-ts psql -U postgres -d banco -P pager=off -c "$2" 2>&1 | head -12; E=$(date +%s%N); echo "-- $(( (E-S)/1000000 )) ms"; echo; }
run G1 "SELECT count(*) AS filas, min(event_timestamp) AS desde, max(event_timestamp) AS hasta FROM trazas"
run G2 "SELECT count(*) AS saltos, sum(n) AS filas, sum(n)-count(*) AS sobrantes, max(n) AS max_rep FROM (SELECT id_transaccion,id_recurso,count(*) AS n FROM trazas GROUP BY 1,2) h"
run G3 "SELECT saltos, count(*) AS transacciones FROM (SELECT id_transaccion,count(*) AS saltos FROM trazas GROUP BY 1) t GROUP BY 1 ORDER BY 1"
run G4 "SELECT round((count(*)-count(DISTINCT id_transaccion))::numeric*100/count(*),2) AS pct FROM trazas"
run G5 "SELECT id_recurso, count(*) AS peticiones, round(avg(time_transaction),1) AS media_ms,
        percentile_cont(0.50) WITHIN GROUP (ORDER BY time_transaction)::bigint AS p50,
        percentile_cont(0.95) WITHIN GROUP (ORDER BY time_transaction)::bigint AS p95,
        percentile_cont(0.99) WITHIN GROUP (ORDER BY time_transaction)::bigint AS p99,
        round(100.0*count(*) FILTER (WHERE status_response>=500)/count(*),2) AS pct_5xx,
        round(100.0*count(*) FILTER (WHERE status_response BETWEEN 400 AND 499)/count(*),2) AS pct_4xx
        FROM trazas GROUP BY 1 ORDER BY 1"
run G6 "SELECT count(DISTINCT id_transaccion) AS c_tx, count(DISTINCT id_consumer) AS c_cons, count(DISTINCT source_service) AS c_src, count(DISTINCT ip_consumer) AS c_ip, count(DISTINCT id_recurso) AS c_rec, count(DISTINCT endpoint) AS c_ep FROM trazas"
run G7 "SELECT count(*) AS grupos FROM (SELECT date_transaction,endpoint,id_consumer,id_recurso,id_transaccion,ip_consumer,ip_transaccion,req_body_size,resp_body_size,status_response,time_transaction,tipo_operacion,query_params,event_timestamp,consumer_type,source_zone,source_service FROM trazas GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17) g"
run G8 "SELECT count(*) AS trazas_4 FROM (SELECT id_transaccion FROM trazas GROUP BY 1 HAVING count(*)=4 AND count(DISTINCT id_recurso)=4 AND count(DISTINCT source_service)>=2) x"
