import duckdb, json, urllib.request, time, sys
con = duckdb.connect()
con.execute("CREATE VIEW t AS SELECT * FROM read_parquet('capa-datos/corpus/trazas_18col.parquet')")
rows = con.execute("SELECT * FROM t").fetchall()
cols = [d[0] for d in con.description]
print("filas a cargar:", len(rows)); sys.stdout.flush()
URL = "http://localhost:19200/_bulk"
meta = json.dumps({"index": {"_index": "trazas"}})
t0 = time.time(); B = 10000; enviados = 0
for i in range(0, len(rows), B):
    buf = []
    for r in rows[i:i+B]:
        d = {}
        for c, v in zip(cols, r):
            if v is None: continue
            d[c] = v.isoformat() if c == "event_timestamp" else v
        buf.append(meta); buf.append(json.dumps(d, default=str))
    body = ("\n".join(buf) + "\n").encode()
    req = urllib.request.Request(URL, data=body, headers={"Content-Type": "application/x-ndjson"})
    resp = json.loads(urllib.request.urlopen(req).read())
    if resp.get("errors"): print("ERRORES en el lote", i); break
    enviados += len(rows[i:i+B])
print("ingesta: %.1fs para %d documentos" % (time.time()-t0, enviados))
