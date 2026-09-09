#!/usr/bin/env bash
Q(){ curl -s -G "http://localhost:19000/exec" --data-urlencode "query=$1"; }
run(){ echo "### $1"; S=$(date +%s%N); R=$(Q "$2"); E=$(date +%s%N)
  echo "$R" | python3 -c "
import sys,json
try:
    d=json.load(sys.stdin)
    if 'error' in d: print('  ERROR:', d.get('error'), d.get('query','')[:90]); raise SystemExit
    print('  '+' | '.join(c['name'] for c in d['columns']))
    for r in d['dataset'][:8]: print('  '+' | '.join(str(v) for v in r))
except Exception as e: print('  no-json:', e)"
  echo "-- $(( (E-S)/1000000 )) ms"; echo; }

run G1 "SELECT count() AS filas, min(event_timestamp) AS desde, max(event_timestamp) AS hasta FROM trazas"
run G2 "SELECT count() AS saltos, sum(n) AS filas, sum(n)-count() AS sobrantes, max(n) AS max_rep FROM (SELECT id_transaccion, id_recurso, count() AS n FROM trazas)"
run G3 "SELECT saltos, count() AS transacciones FROM (SELECT id_transaccion, count() AS saltos FROM trazas) ORDER BY saltos"
run G4 "SELECT round((count()-count_distinct(id_transaccion))*100.0/count(),2) AS pct FROM trazas"
run G5 "SELECT id_recurso, count() AS peticiones, round(avg(time_transaction),1) AS media_ms,
        approx_percentile(time_transaction,0.50,5) AS p50, approx_percentile(time_transaction,0.95,5) AS p95,
        approx_percentile(time_transaction,0.99,5) AS p99,
        round(100.0*sum(case when status_response>=500 then 1 else 0 end)/count(),2) AS pct_5xx,
        round(100.0*sum(case when status_response>=400 and status_response<=499 then 1 else 0 end)/count(),2) AS pct_4xx
        FROM trazas ORDER BY id_recurso"
run G6 "SELECT count_distinct(id_transaccion) AS c_tx, count_distinct(id_consumer) AS c_cons, count_distinct(source_service) AS c_src, count_distinct(ip_consumer) AS c_ip, count_distinct(id_recurso) AS c_rec, count_distinct(endpoint) AS c_ep FROM trazas"
run G7 "SELECT count() AS grupos FROM (SELECT date_transaction,endpoint,id_consumer,id_recurso,id_transaccion,ip_consumer,ip_transaccion,req_body_size,resp_body_size,status_response,time_transaction,tipo_operacion,query_params,event_timestamp,consumer_type,source_zone,source_service, count() AS n FROM trazas)"
run G8 "SELECT count() AS trazas_4 FROM (SELECT id_transaccion, count() AS n, count_distinct(id_recurso) AS nr, count_distinct(source_service) AS ns FROM trazas) WHERE n=4 AND nr=4 AND ns>=2"
