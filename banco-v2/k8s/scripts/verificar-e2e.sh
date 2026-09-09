#!/usr/bin/env bash
# Verificacion extremo a extremo del banco v3 (ClickHouse).
# Recorre la cadena entera: HTTP -> Envoy -> Fluent Bit -> Kafka -> ClickHouse -> Grafana.
set -uo pipefail
RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"; cd "$RAIZ"
# CORREGIDO 2026-08-31. Antes era `2>/dev/null`, y eso convertia un error del
# motor en una cadena vacia: la comprobacion fallaba con un `?` sin decir por
# que. Justo el modo de fallo silencioso que el banco existe para evitar (T-031).
# Ahora un error se reporta COMO ERROR, distinto de una asercion incumplida.
errores_ch=0
CH() {
  local salida
  if salida=$(kubectl exec -n banco-base deploy/clickhouse -- clickhouse-client -q "$1" 2>&1); then
    printf '%s' "$salida"
  else
    printf '\033[33m  AVISO\033[0m ClickHouse rechazo una consulta: %s\n' \
      "$(sed -n 's/.*\(Code: [0-9]*\)\. \(.\{0,90\}\).*/\1 \2/p' <<<"$salida" | head -1)" >&2
    errores_ch=$((errores_ch+1))
    printf ''
  fi
}
ok=0; fallo=0
comprobar(){ # nombre, valor_obtenido, condicion_esperada
  if eval "$3"; then printf '  \033[32mOK\033[0m   %-42s %s\n' "$1" "$2"; ok=$((ok+1))
  else printf '  \033[31mFALLO\033[0m %-42s %s\n' "$1" "$2"; fallo=$((fallo+1)); fi; }

echo "== 1. HTTP por el gateway =="
# OJO: NO se exige 200. Desde D-2.3 un 503 puede ser shedding por saturacion,
# deadline propio o propagacion de dependencia — los tres son el motor
# funcionando, no un fallo del banco. Lo que se verifica es que el gateway
# ENRUTA y el servicio RESPONDE: un 000 seria un fallo de conexion, que si es
# un defecto.
for ep in catalog-api/products orders-api/checkout auth-api/validate; do
  C=$(kubectl exec -n banco-base deploy/main-api-gateway -- curl -s -o /dev/null -w '%{http_code}' \
      "http://api-gateway.arq-a.svc.cluster.local/$ep" 2>/dev/null)
  comprobar "$ep responde" "HTTP $C" '[ -n "$C" ] && [ "$C" != "000" ] && [ "$C" -ge 200 ]'
done
# D-2.3: la tasa de error ya NO es una constante declarada. Es consecuencia de
# la saturacion y de la propagacion, asi que varia con el ciclo diario. La banda
# de aceptacion es ancha a proposito hasta que T-CAL fije el punto de operacion;
# lo que NO puede pasar es que sea exactamente 0 (ver §19.3: una linea base sin
# error hace que un solo umbral detecte todo y arruina la comparacion entre
# modelos) ni que se dispare por encima del 40 %.
E=$(CH "SELECT toUInt8(round(100.0*countIf(status_response>=500)/count())) FROM banco.trazas WHERE event_timestamp > now() - INTERVAL 30 MINUTE")
comprobar "tasa global de 5xx en banda operativa" "${E:-?}%" '[ "${E:-99}" -le 40 ]'
# Mecanismo 4xx: rasgo independiente del estado del servidor. Antes de D-2.3
# esta columna era 0,00 en los ocho servicios; ahora debe estar viva.
# Sobre el corpus COMPLETO, no sobre una ventana: en el valle del ciclo diario
# (multiplicador 0,10) 30 minutos pueden no contener ninguna peticion malformada
# —al 1 % sobre ~130 entradas, sacar cero tiene un 27 % de probabilidad— y la
# comprobacion fallaria por falta de datos y no por defecto. Esta comprobacion
# confirma que el mecanismo esta VIVO, no mide su tasa.
Q=$(CH "SELECT count() FROM banco.trazas WHERE status_response >= 400 AND status_response < 500")
comprobar "4xx del cliente presentes (mecanismo nuevo)" "${Q:-0}" '[ "${Q:-0}" -gt 0 ]'

echo "== 2. Envoy escribe el access.log con los 12 campos =="
N=$(kubectl exec -n arq-a deploy/catalog-api -c envoy -- tail -1 /var/log/envoy/access.log 2>/dev/null \
    | python3 -c 'import sys,json;print(len(json.load(sys.stdin)))' 2>/dev/null)
comprobar "campos del access.log" "${N:-0}" '[ "${N:-0}" -ge 12 ]'

echo "== 3. Kafka -> ClickHouse: el consumidor tiene particion asignada =="
A=$(CH "SELECT length(assignments.partition_id) FROM system.kafka_consumers WHERE table LIKE 'kafka_%' LIMIT 1")
M=$(CH "SELECT sum(num_messages_read) FROM system.kafka_consumers")
comprobar "particiones asignadas" "${A:-0}" '[ "${A:-0}" -ge 1 ]'
comprobar "mensajes leidos" "${M:-0}" '[ "${M:-0}" -gt 0 ]'

echo "== 4. El dato llega y es fresco =="
F=$(CH "SELECT count() FROM banco.trazas WHERE event_timestamp > now() - INTERVAL 3 MINUTE")
T=$(CH "SELECT count() FROM banco.trazas")
comprobar "filas en los ultimos 3 min" "${F:-0}" '[ "${F:-0}" -gt 0 ]'
comprobar "filas totales" "${T:-0}" '[ "${T:-0}" -gt 0 ]'

echo "== 5. Invariantes de las consultas doradas =="
# G2 — CORREGIDA 2026-08-31 al desplegar la arquitectura B. T-DUP1 establecio
# que la identidad de fila era (id_transaccion, id_recurso), y era cierto
# MIENTRAS TODA TOPOLOGIA FUERA UN ARBOL: con una sola arista de entrada por
# nodo, un servicio no puede aparecer dos veces en la misma transaccion. En una
# DAG si: en la arquitectura B, ledger-api es llamado por inventory-api Y por
# pricing-api dentro de la misma transaccion, y esas dos filas NO son un
# duplicado — son dos saltos distintos hacia el mismo destino.
# La identidad correcta para una topologia arbitraria incluye al llamador.
S=$(CH "SELECT sum(n)-count() FROM (SELECT id_transaccion,id_recurso,id_consumer,count() n FROM banco.trazas GROUP BY 1,2,3)")
comprobar "G2 duplicados sobre la clave de salto" "${S:-?}" '[ "${S:-1}" = "0" ]'
# La clave vieja se conserva como invariante DE LA ARQUITECTURA A, que es donde
# nacio: es la prueba de regresion contra el banco v1.
SA=$(CH "SELECT sum(n)-count() FROM (SELECT id_transaccion,id_recurso,count() n FROM banco.trazas WHERE zona='a' GROUP BY 1,2)")
comprobar "sin repeticion de nodo en a (arbol)" "${SA:-?}" '[ "${SA:-1}" = "0" ]'
# G3 — el techo de saltos deja de ser la constante 4 (que era |V| de la cadena
# de la A) y se deriva del manifiesto: una transaccion no puede recorrer mas
# aristas sincronas de las que la arquitectura declara, mas el salto de entrada.
for Z in $(CH "SELECT DISTINCT zona FROM banco.trazas ORDER BY zona"); do
  MAN="k8s/arquitecturas/arq-${Z}.json"
  [ -f "$MAN" ] || continue
  TOPE=$(python3 -c "import json,sys; d=json.load(open('$MAN')); print(1+sum(1 for e in d.get('edges',[]) if e.get('kind','sync-http')=='sync-http'))")
  MX=$(CH "SELECT max(s) FROM (SELECT id_transaccion,count() s FROM banco.trazas WHERE zona='$Z' GROUP BY 1)")
  comprobar "G3 saltos maximos en ${Z} (tope ${TOPE})" "${MX:-?}" '[ "${MX:-0}" -le "${TOPE}" ] && [ "${MX:-0}" -ge 1 ]'
C4=$(CH "SELECT count() FROM (SELECT id_transaccion FROM banco.trazas GROUP BY 1 HAVING count()=4 AND uniqExact(id_recurso)=4 AND uniqExact(source_service)>=2)")
done
comprobar "G8 trazas de 4 saltos con cadena causal" "${C4:-0}" '[ "${C4:-0}" -gt 0 ]'
G7=$(CH "SELECT count() FROM (SELECT date_transaction,endpoint,id_consumer,id_recurso,id_transaccion,ip_consumer,ip_transaccion,req_body_size,resp_body_size,status_response,time_transaction,tipo_operacion,query_params,event_timestamp,consumer_type,source_zone,source_service FROM banco.trazas GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17)")
comprobar "G7 prueba de esfuerzo (17 columnas)" "${G7:-0} grupos" '[ "${G7:-0}" -gt 0 ]'

echo "== 6. Columnas derivadas (lo que hacia Spark) =="
D=$(CH "SELECT count() FROM banco.trazas WHERE consumer_type NOT IN ('internal','external') OR source_zone='' OR source_service=''")
comprobar "filas con derivadas invalidas" "${D:-?}" '[ "${D:-1}" = "0" ]'

echo "== 7. Grafana =="
P=$(kubectl get pod -n banco-base -l app=grafana -o name | head -1)
H=$(kubectl exec -n banco-base $P -- curl -s -u admin:admin http://localhost:3000/api/datasources/uid/clickhouse-uid/health 2>/dev/null | grep -o '"status":"[A-Z]*"')
comprobar "datasource ClickHouse" "${H:-sin respuesta}" '[ "$H" = "\"status\":\"OK\"" ]'

echo "== 8. No quedan restos de la capa anterior =="
R=$(kubectl get all -A --no-headers 2>/dev/null | grep -ciE 'trino|hive|namenode|datanode|metastore|spark' || true)
comprobar "componentes retirados aun vivos" "${R:-?}" '[ "${R:-1}" = "0" ]'

echo "== 9. Aislamiento por zona y capa B =="
# La zona tiene que ser una FRONTERA FISICA, no solo un valor de columna: cada
# arquitectura en sus propias partes, borrables sin tocar a las demas.
Z=$(CH "SELECT count() FROM system.tables WHERE database='banco' AND name='trazas' AND partition_key LIKE '%zona%'")
comprobar "la zona encabeza la clave de particion" "${Z:-0}" '[ "${Z:-0}" = "1" ]'
# Ninguna parte puede mezclar zonas. Si alguna lo hace, DROP PARTITION por
# arquitectura deja de ser seguro y el aislamiento es ficticio.
MZ=$(CH "SELECT countIf(z>1) FROM (SELECT _partition_id, uniqExact(zona) AS z FROM banco.trazas GROUP BY _partition_id)" )
comprobar "partes que mezclan zonas" "${MZ:-?}" '[ "${MZ:-1}" = "0" ]'
# Cada namespace arq-* con su propio broker: el transporte no se comparte.
NS=$(kubectl get ns -o name 2>/dev/null | grep -c 'namespace/arq-' || true)
BR=$(kubectl get statefulset -A --no-headers 2>/dev/null | grep -c ' broker ' || true)
comprobar "un broker por arquitectura desplegada" "${NS:-0} zonas / ${BR:-0} brokers" '[ "${NS:-0}" -eq "${BR:-9}" ]'
# Capa B (T-CD6): las tablas existen aunque Fase 5 aun no las llene.
CB=$(CH "SELECT count() FROM system.tables WHERE database='banco' AND name IN ('series','datasets')")
comprobar "tablas de la capa B (series, datasets)" "${CB:-0}/2" '[ "${CB:-0}" = "2" ]'
# Reproducibilidad: ninguna etiqueta flotante en lo desplegado (T-036).
FL=$(kubectl get pods -A -o jsonpath='{range .items[*]}{range .spec.containers[*]}{.image}{"\n"}{end}{end}' 2>/dev/null \
     | grep -v '^$' | grep -cE ':(latest|alpine|stable)$' || true)
comprobar "imagenes con etiqueta flotante" "${FL:-?}" '[ "${FL:-1}" = "0" ]'

echo "== 10. Arquitectura B: fan-out, fan-in y estado compartido =="
# B no puede ser A con otros nombres: tiene que exhibir los tres fenomenos que
# la A es estructuralmente incapaz de producir.
ZN=$(CH "SELECT uniqExact(zona) FROM banco.trazas WHERE event_timestamp > now() - INTERVAL 15 MINUTE")
comprobar "arquitecturas escribiendo a la vez" "${ZN:-0}" '[ "${ZN:-0}" -ge 2 ]'
# Fan-out con join: si edge-api llamara en secuencia, seguiria tocando las dos
# ramas; lo que se comprueba aqui es que la topologia en DIAMANTE existe, no
# solo que hay dos hijos.
FO=$(CH "SELECT round(100.0*countIf(ambos)/count()) FROM (SELECT id_transaccion, (countIf(id_recurso LIKE 'inventory%')>0 AND countIf(id_recurso LIKE 'pricing%')>0) AS ambos FROM banco.trazas WHERE zona='b' GROUP BY id_transaccion)")
comprobar "transacciones de b con las dos ramas" "${FO:-?}%" '[ "${FO:-0}" -ge 80 ]'
# Fan-in: ledger-api es destino de dos nodos distintos. En la arquitectura A
# ningun nodo tuvo nunca grado de entrada mayor que 1.
FI=$(CH "SELECT uniqExact(id_consumer) FROM banco.trazas WHERE zona='b' AND id_recurso LIKE 'ledger%'")
comprobar "llamadores distintos de ledger-api" "${FI:-0}" '[ "${FI:-0}" -ge 2 ]'
# Estado compartido: la arista shared-state no aparece en las trazas a proposito
# (no es un salto HTTP), asi que se comprueba en su destino.
EC=$(kubectl exec -n arq-b deploy/catalogo-cache -- redis-cli --no-raw GET inventario 2>/dev/null | tr -dc '0-9')
comprobar "contador del nodo cache de b" "${EC:-vacio}" '[ -n "${EC:-}" ] && [ "${EC:-0}" -gt 0 ]'
# El cache es de b y solo de b: si lo compartiera con el piso global, un fallo
# inyectado sobre el alcanzaria a todas las arquitecturas (mismo argumento que
# el broker, T-708).
CA=$(kubectl get deploy -A --no-headers 2>/dev/null | grep -c 'catalogo-cache' || true)
comprobar "el nodo cache vive dentro de su arquitectura" "${CA:-0} en arq-b" '[ "${CA:-0}" = "1" ]'
# Las dos arquitecturas tienen que diferir en forma, no solo en nombre: si los
# saltos por transaccion coincidieran, B seria A re-etiquetada.
SA=$(CH "SELECT toUInt32(round(100*count()/uniqExact(id_transaccion))) FROM banco.trazas WHERE zona='a' AND event_timestamp > now() - INTERVAL 15 MINUTE")
SB=$(CH "SELECT toUInt32(round(100*count()/uniqExact(id_transaccion))) FROM banco.trazas WHERE zona='b' AND event_timestamp > now() - INTERVAL 15 MINUTE")
comprobar "saltos/transaccion difieren entre a y b" "a=$(echo ${SA:-0} | sed 's/..$/,&/') b=$(echo ${SB:-0} | sed 's/..$/,&/')" '[ $(( ${SB:-0} - ${SA:-0} )) -ge 100 ]'
# T-029: el descubrimiento ya no depende de la convencion de nombres de la v1.
# grep -c cuenta LINEAS y jsonpath devuelve todo en una: hay que contar
# ocurrencias, no lineas.
CFG=$(kubectl get cm -n banco-base main-gateway-zonas -o jsonpath='{.data}' 2>/dev/null)
MC=$(grep -o 'arquitectura:' <<<"$CFG" | wc -l)
ZC=$(grep -o 'zone[0-9]' <<<"$CFG" | wc -l)
comprobar "confs con marcador declarativo (T-029)" "${MC:-0} marcados / ${ZC:-0} con nombre zoneN" '[ "${MC:-0}" -ge 2 ] && [ "${ZC:-1}" = "0" ]'
# T-011: Chaos Mesh operativo. Es la condicion que faltaba para cerrar H2a.
CM=$(kubectl get pods -n chaos-mesh --no-headers 2>/dev/null | grep -c Running || true)
comprobar "Chaos Mesh operativo (T-011)" "${CM:-0} pods" '[ "${CM:-0}" -ge 4 ]'

echo "== 11. D-2.3: el motor de comportamiento =="
# Los escenarios uniformes se retiraron. Que no quede ninguno es la primera
# comprobacion: si reapareciera, el requisito no negociable de Fase 4 §0 estaria
# roto y la latencia volveria a ser configuracion en vez de consecuencia.
SC=$(kubectl get deploy -n arq-a -o jsonpath='{range .items[*]}{.spec.template.spec.containers[*].env[*].name}{"\n"}{end}' 2>/dev/null | grep -o 'SCENARIO' | wc -l)
comprobar "ningun SCENARIO en la malla" "${SC:-?} encontrados" '[ "${SC:-1}" = "0" ]'
# Sin techo de CPU no hay contencion que emerja: un pod con 8 nucleos libres
# nunca encola. limits.cpu deja de omitirse (era la nota de values.yaml:53).
LC=$(kubectl get deploy -n arq-a -o jsonpath='{range .items[*]}{.spec.template.spec.containers[0].resources.limits.cpu}{"\n"}{end}' 2>/dev/null | grep -c 'm$' || true)
comprobar "limits.cpu declarado en la malla" "${LC:-0} contenedores core" '[ "${LC:-0}" -ge 4 ]'
# El endpoint de calibracion tiene que responder CON EL POD SATURADO: por eso
# esta en PROBE_PATHS, fuera del middleware de shedding.
ES=$(kubectl exec -n arq-b deploy/pricing-api -c core -- \
     wget -qO- http://127.0.0.1:8081/pricing-api/api/estado 2>/dev/null \
     | python3 -c 'import sys,json;d=json.load(sys.stdin);print(d["carga"]["media"],d["politica"],d["max_en_vuelo"])' 2>/dev/null)
comprobar "/api/estado expone el motor" "${ES:-vacio}" '[ -n "${ES:-}" ]'
# "Un componente individual no se definira con estado uniforme": los nodos
# tienen que diferir en carga declarada, no solo en nombre.
CGS=$(python3 -c "
import json,glob
v=set()
for f in glob.glob('k8s/arquitecturas/arq-*.json'):
    for n in json.load(open(f)).get('nodes',[]):
        if 'carga' in n: v.add(n['carga']['media'])
print(len(v))" 2>/dev/null)
comprobar "cargas declaradas distintas entre nodos" "${CGS:-0} valores" '[ "${CGS:-0}" -ge 4 ]'
# Red: resp_body_size se sortea de una normal. Antes era casi constante.
RB=$(CH "SELECT uniqExact(resp_body_size) FROM banco.trazas WHERE zona='b' AND status_response=200 AND event_timestamp > now() - INTERVAL 30 MINUTE")
comprobar "tamano de respuesta con dispersion real" "${RB:-0} valores distintos" '[ "${RB:-0}" -ge 30 ]'
# La invariante que valida el motor entero: si la latencia es CONSECUENCIA del
# trabajo declarado, el orden de latencias tiene que seguir al orden de cargas.
# pricing-api declara 2,5 y ledger-api 0,6.
LP=$(CH "SELECT toUInt32(avg(time_transaction)) FROM banco.trazas WHERE id_recurso LIKE 'pricing%' AND status_response=200 AND event_timestamp > now() - INTERVAL 30 MINUTE")
LL=$(CH "SELECT toUInt32(avg(time_transaction)) FROM banco.trazas WHERE id_recurso LIKE 'ledger%' AND status_response=200 AND event_timestamp > now() - INTERVAL 30 MINUTE")
comprobar "latencia sigue a la carga declarada" "pricing ${LP:-?}ms > ledger ${LL:-?}ms" '[ "${LP:-0}" -gt "${LL:-999999}" ]'
# Mecanismo D: la politica de propagacion se declara por nodo y no es uniforme.
PD=$(python3 -c "
import json,glob
v=set()
for f in glob.glob('k8s/arquitecturas/arq-*.json'):
    for n in json.load(open(f)).get('nodes',[]):
        v.add(n.get('politica_dependencia','estricta'))
print(len(v))" 2>/dev/null)
comprobar "politicas de propagacion diferenciadas" "${PD:-0} distintas" '[ "${PD:-0}" -ge 2 ]'

echo
echo "RESULTADO: $ok comprobaciones OK, $fallo fallos"
[ "$errores_ch" -gt 0 ] && echo "  ATENCION: $errores_ch consulta(s) rechazadas por ClickHouse — los fallos de arriba pueden ser eso y no una invariante rota"
kubectl top node --no-headers 2>/dev/null | awk '{print "  nodo: CPU "$2" ("$3") · memoria "$4" ("$5")"}'
exit $fallo
