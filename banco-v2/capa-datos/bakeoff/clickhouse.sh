#!/usr/bin/env bash
# Consultas doradas en dialecto ClickHouse.
run(){ echo "### $1"; S=$(date +%s%N); docker exec bo-ch clickhouse-client -q "$2"; E=$(date +%s%N); echo "-- $(( (E-S)/1000000 )) ms"; echo; }

run G1 "SELECT count() AS filas, min(event_timestamp) AS desde, max(event_timestamp) AS hasta FROM trazas"
run G2 "SELECT count() AS saltos, sum(n) AS filas, sum(n)-count() AS sobrantes, max(n) AS max_rep FROM (SELECT id_transaccion,id_recurso,count() AS n FROM trazas GROUP BY 1,2)"
run G3 "SELECT saltos, count() AS transacciones FROM (SELECT id_transaccion,count() AS saltos FROM trazas GROUP BY 1) GROUP BY saltos ORDER BY saltos"
run G4 "SELECT round((count()-uniqExact(id_transaccion))/count()*100,2) AS pct FROM trazas"
run G5 "SELECT id_recurso, count() AS peticiones, round(avg(time_transaction),1) AS media_ms,
        toInt64(quantileExact(0.50)(time_transaction)) AS p50,
        toInt64(quantileExact(0.95)(time_transaction)) AS p95,
        toInt64(quantileExact(0.99)(time_transaction)) AS p99,
        round(100.0*countIf(status_response>=500)/count(),2) AS pct_5xx,
        round(100.0*countIf(status_response BETWEEN 400 AND 499)/count(),2) AS pct_4xx
        FROM trazas GROUP BY 1 ORDER BY 1"
run G6 "SELECT uniqExact(id_transaccion) AS c_transaccion, uniqExact(id_consumer) AS c_consumer,
        uniqExact(source_service) AS c_source_service, uniqExact(ip_consumer) AS c_ip_consumer,
        uniqExact(id_recurso) AS c_recurso, uniqExact(endpoint) AS c_endpoint FROM trazas"
run G7 "SELECT count() AS grupos FROM (SELECT date_transaction,endpoint,id_consumer,id_recurso,id_transaccion,ip_consumer,ip_transaccion,req_body_size,resp_body_size,status_response,time_transaction,tipo_operacion,query_params,event_timestamp,consumer_type,source_zone,source_service FROM trazas GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17)"
run G8 "SELECT count() AS trazas_4_saltos FROM (SELECT id_transaccion FROM trazas GROUP BY 1 HAVING count()=4 AND uniqExact(id_recurso)=4 AND uniqExact(source_service)>=2)"
