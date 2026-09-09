#!/usr/bin/env bash
run(){ echo "### $1"; S=$(date +%s%N)
  curl -s -X POST "http://localhost:19200/_plugins/_sql" -H 'Content-Type: application/json' \
    -d "$(python3 -c "import json,sys;print(json.dumps({'query':sys.argv[1]}))" "$2")" | python3 -c "
import sys,json
d=json.load(sys.stdin)
if d.get('status',200)>=400 or 'error' in d:
    e=d.get('error',{}); print('  ERROR:', str(e.get('type',''))[:40], str(e.get('reason',''))[:150])
else:
    print('  '+' | '.join(c['name'] for c in d['schema']))
    for r in d['datarows'][:8]: print('  '+' | '.join(str(v) for v in r))
    if d.get('total',0)>8: print('  ... total filas:', d['total'])"
  E=$(date +%s%N); echo "-- $(( (E-S)/1000000 )) ms"; echo; }

run G1 "SELECT count(*) AS filas, min(event_timestamp) AS desde, max(event_timestamp) AS hasta FROM trazas"
run G3 "SELECT id_transaccion, count(*) AS saltos FROM trazas GROUP BY id_transaccion"
run G4 "SELECT count(*) - count(DISTINCT id_transaccion) FROM trazas"
run G5 "SELECT id_recurso, count(*) AS peticiones, avg(time_transaction) AS media_ms, percentile(time_transaction, 50) AS p50, percentile(time_transaction, 95) AS p95, percentile(time_transaction, 99) AS p99 FROM trazas GROUP BY id_recurso ORDER BY id_recurso"
run G6 "SELECT count(DISTINCT id_transaccion) AS c_tx, count(DISTINCT id_consumer) AS c_cons, count(DISTINCT source_service) AS c_src, count(DISTINCT ip_consumer) AS c_ip, count(DISTINCT id_recurso) AS c_rec, count(DISTINCT endpoint) AS c_ep FROM trazas"
run G8 "SELECT id_transaccion FROM trazas GROUP BY id_transaccion HAVING count(*) = 4"
