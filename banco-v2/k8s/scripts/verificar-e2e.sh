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
# ===========================================================================
# LA VENTANA DE UNA COMPROBACION NO ES UN DETALLE (2026-09-11)
# ===========================================================================
# Cuatro defectos distintos de este script han sido el mismo defecto: medir
# sobre una ventana corta una magnitud que VARIA CON EL CICLO. Con
# TIME_ACCELERATION=150 un dia simulado dura 1 h de reloj y una semana 7 h, asi
# que veinte minutos son un punto del ciclo, no "el banco". En el valle el
# trafico cae a una persona y la saturacion desaparece: una comprobacion de
# shedding sobre 20 minutos falla de madrugada sin que nada este roto, y un
# fallo por escasez de datos es indistinguible de un fallo real — que es
# exactamente lo que este banco existe para evitar.
#
# REGLA: toda comprobacion sobre una magnitud dependiente del ciclo va sobre
# VENTANA_CICLO (24 h de reloj = ~3,4 semanas simuladas). Solo las pruebas de
# VIDA usan ventana corta, porque su objeto es justamente el instante.
VENTANA_CICLO="INTERVAL 24 HOUR"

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
E=$(CH "SELECT toUInt8(round(100.0*countIf(status_response>=500)/count())) FROM banco.trazas WHERE event_timestamp > now() - $VENTANA_CICLO")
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
# ACOTADAS A LA VENTANA DE CICLO (2026-09-26). Con 13,6 M de filas, un GROUP BY
# por `id_transaccion` sobre el corpus ENTERO supera el presupuesto por consulta
# (900 Mi) y ClickHouse la rechaza: la comprobacion fallaba por tamano del corpus,
# no por invariante rota — el mismo modo de fallo que el script existe para evitar.
# Son invariantes estructurales: se cumplen en cualquier subconjunto, asi que
# comprobarlas sobre 24 h las verifica igual y el coste deja de crecer con el
# historico. Verificado el 2026-09-26: las tres dan el resultado correcto acotadas.
SA=$(CH "SELECT sum(n)-count() FROM (SELECT id_transaccion,id_recurso,count() n FROM banco.trazas WHERE zona='a' AND event_timestamp > now() - $VENTANA_CICLO GROUP BY 1,2)")
comprobar "sin repeticion de nodo en a (arbol)" "${SA:-?}" '[ "${SA:-1}" = "0" ]'
# G3 — el techo de saltos deja de ser la constante 4 (que era |V| de la cadena
# de la A) y se deriva del manifiesto: una transaccion no puede recorrer mas
# aristas sincronas de las que la arquitectura declara, mas el salto de entrada.
for Z in $(CH "SELECT DISTINCT zona FROM banco.trazas ORDER BY zona"); do
  MAN="k8s/arquitecturas/arq-${Z}.json"
  [ -f "$MAN" ] || continue
  TOPE=$(python3 -c "import json,sys; d=json.load(open('$MAN')); print(1+sum(1 for e in d.get('edges',[]) if e.get('kind','sync-http')=='sync-http'))")
  MX=$(CH "SELECT max(s) FROM (SELECT id_transaccion,count() s FROM banco.trazas WHERE zona='$Z' AND event_timestamp > now() - $VENTANA_CICLO GROUP BY 1)")
  comprobar "G3 saltos maximos en ${Z} (tope ${TOPE})" "${MX:-?}" '[ "${MX:-0}" -le "${TOPE}" ] && [ "${MX:-0}" -ge 1 ]'
C4=$(CH "SELECT count() FROM (SELECT id_transaccion FROM banco.trazas WHERE event_timestamp > now() - $VENTANA_CICLO GROUP BY 1 HAVING count()=4 AND uniqExact(id_recurso)=4 AND uniqExact(source_service)>=2)")
done
comprobar "G8 trazas de 4 saltos con cadena causal" "${C4:-0}" '[ "${C4:-0}" -gt 0 ]'
G7=$(CH "SELECT count() FROM (SELECT date_transaction,endpoint,id_consumer,id_recurso,id_transaccion,ip_consumer,ip_transaccion,req_body_size,resp_body_size,status_response,time_transaction,tipo_operacion,query_params,event_timestamp,consumer_type,source_zone,source_service FROM banco.trazas WHERE event_timestamp > now() - $VENTANA_CICLO GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17)")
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
ZN=$(CH "SELECT uniqExact(zona) FROM banco.trazas WHERE event_timestamp > now() - $VENTANA_CICLO")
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
#
# E-10 (2026-09-09). La ventana era de 15 MINUTOS. La ASERCION es robusta —solo
# exige b - a >= 1,00— pero el NUMERO IMPRESO no era citable: en el valle del
# ciclo diario 15 minutos no dan para un cociente estable, y el 2026-09-09
# imprimio a=1,86 cuando el corpus completo daba 1,73. Es la tercera vez que
# aparece esta clase de defecto en este mismo script: un fallo por escasez de
# datos que se ve igual que un fallo real.
#
# El cociente es una propiedad de la TOPOLOGIA, no del trafico: no tiene ninguna
# razon para calcularse sobre una ventana corta. Ahora va sobre las ultimas 24 h,
# y se imprime junto al numero de transacciones que lo sostienen — sin eso, un
# cociente de 1,73 sobre 12 transacciones se lee igual que uno sobre 300 000.
VENT_SALTOS="$VENTANA_CICLO"
SA=$(CH "SELECT toUInt32(round(100*count()/uniqExact(id_transaccion))) FROM banco.trazas WHERE zona='a' AND event_timestamp > now() - $VENT_SALTOS")
SB=$(CH "SELECT toUInt32(round(100*count()/uniqExact(id_transaccion))) FROM banco.trazas WHERE zona='b' AND event_timestamp > now() - $VENT_SALTOS")
NT=$(CH "SELECT uniqExact(id_transaccion) FROM banco.trazas WHERE event_timestamp > now() - $VENT_SALTOS")
comprobar "saltos/transaccion difieren entre a y b" "a=$(echo ${SA:-0} | sed 's/..$/,&/') b=$(echo ${SB:-0} | sed 's/..$/,&/') sobre ${NT:-0} transacciones/24h" '[ $(( ${SB:-0} - ${SA:-0} )) -ge 100 ]'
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
RB=$(CH "SELECT uniqExact(resp_body_size) FROM banco.trazas WHERE zona='b' AND status_response=200 AND event_timestamp > now() - $VENTANA_CICLO")
comprobar "tamano de respuesta con dispersion real" "${RB:-0} valores distintos" '[ "${RB:-0}" -ge 30 ]'
# La invariante que valida el motor entero: si la latencia es CONSECUENCIA del
# trabajo declarado, el orden de latencias tiene que seguir al orden de cargas.
# pricing-api declara 2,5 y ledger-api 0,6.
LP=$(CH "SELECT toUInt32(avg(time_transaction)) FROM banco.trazas WHERE id_recurso LIKE 'pricing%' AND status_response=200 AND event_timestamp > now() - $VENTANA_CICLO")
LL=$(CH "SELECT toUInt32(avg(time_transaction)) FROM banco.trazas WHERE id_recurso LIKE 'ledger%' AND status_response=200 AND event_timestamp > now() - $VENTANA_CICLO")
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

# ---------------------------------------------------------------------------
echo
echo "== 8. Correcciones de 2026-09-09 =="
# Cada una de estas comprueba un defecto CONCRETO que ya mordio. Una suite que
# solo verifica lo que se diseno bien no sirve de nada: lo que hay que vigilar
# es lo que ya fallo una vez.

# E-1 — cardinalidad de endpoint. Los reales son 16; el resto eran paths
# malformados con un UUID. La comprobacion va sobre la ventana RECIENTE a
# proposito: el historico conserva los 9 200 valores viejos para siempre.
# CORREGIDO 2026-09-11, y es MI defecto: la version del 09 medía sobre 20
# MINUTOS con tope 24. Las rutas malformadas son el 0,36 % del trafico, asi que
# en 20 minutos de valle apenas aparecen dos o tres y la comprobacion pasaba;
# en el pico habrian salido las 16 y habria fallado sin que nada estuviera roto.
# Es la MISMA clase de defecto que E-10, cometida al arreglar E-10.
#
# El tope ahora se DERIVA del diseno en vez de estimarse: 4 rutas malformadas x
# los nodos de entrada de cada arquitectura (3 en arq-a, 1 en arq-b) = 16, mas
# 10 reales = 26 medidos sobre 42 h. 48 deja sitio a cuatro arquitecturas y
# sigue a dos ordenes de magnitud del regimen roto (9 212).
EP=$(CH "SELECT uniqExact(endpoint) FROM banco.trazas WHERE event_timestamp > now() - $VENTANA_CICLO")
comprobar "E-1 cardinalidad de endpoint acotada" "${EP:-?} distintos en 24h (tope 48)" '[ "${EP:-999}" -le 48 ] && [ "${EP:-0}" -ge 4 ]'

# E-2 — la causa del 503 viaja en la traza. Sin esto, shedding, deadline y
# dependencia son el mismo dato.
CE=$(CH "SELECT uniqExactIf(causa_error, causa_error != '') FROM banco.trazas WHERE event_timestamp > now() - $VENTANA_CICLO")
comprobar "E-2 causas de error distinguibles" "${CE:-0} causas nombradas" '[ "${CE:-0}" -ge 2 ]'

# E-3 — la falla gris tiene ahora marca propia. Es un 200: si se cuenta como
# error se pierde, y si no se marca es invisible.
DG=$(CH "SELECT countIf(causa_error='degradado' AND status_response=200) FROM banco.trazas WHERE event_timestamp > now() - $VENTANA_CICLO")
comprobar "E-3 falla gris marcada (200 degradado)" "${DG:-0} en 24h" '[ "${DG:-0}" -gt 0 ]'

# E-4 — las dos columnas que llevaban 2,5 millones de filas muertas.
TO=$(CH "SELECT uniqExact(tipo_operacion) FROM banco.trazas WHERE event_timestamp > now() - $VENTANA_CICLO")
comprobar "E-4 tipo_operacion no es constante" "${TO:-0} metodos" '[ "${TO:-0}" -ge 2 ]'
QP=$(CH "SELECT countIf(query_params IS NOT NULL) FROM banco.trazas WHERE event_timestamp > now() - $VENTANA_CICLO")
comprobar "E-4 query_params poblado" "${QP:-0} filas con parametros" '[ "${QP:-0}" -gt 0 ]'

# E-5 — el broker vivia al 93 % de su limite porque la JVM arrancaba con
# -Xmx1G dentro de un cgroup de 656 Mi. Se comprueba el techo declarado, no el
# consumo: el consumo depende del momento del ciclo, el techo no.
XMX=$(kubectl exec -n arq-a broker-0 -- bash -c 'ps -o args= -p 1' 2>/dev/null | grep -o '\-Xmx[0-9]*[mMgG]' | head -1)
comprobar "E-5 heap de Kafka por debajo del cgroup" "${XMX:-sin fijar}" '[ "${XMX:-}" = "-Xmx320m" ]'

# E-6 — el cluster ya no sabe donde esta el repositorio.
HP=$(kubectl get deploy mock-traffic-generator -n banco-base -o jsonpath='{.spec.template.spec.volumes[*].hostPath.path}' 2>/dev/null)
comprobar "E-6 sin hostPath absoluto en el generador" "${HP:-ninguno}" '[ -z "${HP:-}" ]'

# D-C — ciclo semanal. Se comprueba en el generador, no en las trazas: la
# semana simulada dura 7 h de reloj y una corrida corta no la contiene entera.
SEM=$(kubectl logs -n banco-base deploy/mock-traffic-generator --tail=200 2>/dev/null | grep -cE 'TEMPORAL\].* Sim (lun|mar|mie|jue|vie|sab|dom)')
comprobar "D-C ciclo semanal activo" "${SEM:-0} lineas con dia de la semana" '[ "${SEM:-0}" -gt 0 ]'

# Fase 6 — el panel esta provisionado Y en solo lectura.
PAN=$(kubectl get cm grafana-paneles -n banco-base -o jsonpath='{.data}' 2>/dev/null | grep -o 'banco-6-1-vista-general' | head -1)
comprobar "Fase 6 panel 6.1 provisionado" "${PAN:-ausente}" '[ "${PAN:-}" = "banco-6-1-vista-general" ]'

# Fase 5 — el job de ventaneo ha producido algo y esta catalogado. Sin la
# entrada en banco.datasets, una serie es un numero sin procedencia.
DS=$(CH "SELECT count() FROM banco.datasets")
SE=$(CH "SELECT count() FROM banco.series")
comprobar "Fase 5 datasets catalogados" "${DS:-0} datasets / ${SE:-0} filas de serie" '[ "${DS:-0}" -gt 0 ] && [ "${SE:-0}" -gt 0 ]'

# ---------------------------------------------------------------------------
echo
echo "== 9. Superficie expuesta (2026-09-11) =="
# El banco publica UNA cosa y solo una. Estas dos comprobaciones son simetricas
# y hay que leerlas juntas: la primera exige que Grafana SI se alcance, la
# segunda que las arquitecturas NO. La segunda es la que importa — cualquier
# peticion que llegue a un Envoy escribe una fila en banco.trazas, asi que una
# puerta abierta de mas no es un problema de seguridad: es CONTAMINACION DEL
# CORPUS, y del tipo que no deja constancia de que ocurrio.
GI=$(curl -s -o /dev/null -m 8 -w '%{http_code}' http://localhost/grafana/login 2>/dev/null)
comprobar "Grafana publicado por el Ingress" "HTTP ${GI:-000} en /grafana/" '[ "${GI:-000}" = "200" ]'

expuestas=0
for ruta in arq-a/catalog-api/products arq-b/edge-api/products; do
  C=$(curl -s -o /dev/null -m 8 -w '%{http_code}' "http://localhost/$ruta" 2>/dev/null)
  [ "${C:-000}" != "404" ] && expuestas=$((expuestas+1))
done
comprobar "arquitecturas NO alcanzables desde fuera" "${expuestas} de 2 expuestas" '[ "${expuestas}" = "0" ]'

# El Ingress apunta a Grafana y a nada mas. Si alguien lo repunta al gateway
# principal —que tiene `location /arq-a/`— la comprobacion de arriba lo cazaria,
# pero esta dice POR QUE antes de que pase.
IB=$(kubectl get ingress -n banco-base grafana -o jsonpath='{.spec.rules[*].http.paths[*].backend.service.name}' 2>/dev/null)
comprobar "el Ingress solo sirve a Grafana" "${IB:-ninguno}" '[ "${IB:-}" = "monitoring-grafana" ]'

# =============================================================================
echo
echo "== 10. Cambios de 2026-09-11 =="
# =============================================================================

# --- E-17b. flags_envoy ------------------------------------------------------
# El par (causa_error, flags_envoy) tiene que PARTICIONAR el 503: o lo explica el
# motor, o lo explica Envoy. Un 503 sin ninguna de las dos es un agujero del
# instrumento, no un fallo del banco.
NC=$(CH "SELECT count() FROM system.columns WHERE database='banco' AND table='trazas' AND name='flags_envoy'")
comprobar "columna flags_envoy en banco.trazas" "${NC:-0}" '[ "${NC:-0}" = "1" ]'

# Que la columna exista no prueba que Envoy la escriba: comprobamos que el campo
# viaja en el log, que es donde fallo silenciosamente la primera vez (el
# ConfigMap tenia el campo y los pods seguian con la config vieja).
EF=$(kubectl exec -n arq-a deploy/payments-api -c envoy -- tail -1 /var/log/envoy/access.log 2>/dev/null | grep -c flags_envoy)
comprobar "Envoy emite flags_envoy en el access.log" "${EF:-0}" '[ "${EF:-0}" = "1" ]'

# La alineacion POSICIONAL de la vista materializada. Si el SELECT y la tabla se
# descuadran, `causa_error` recibe lo de `flags_envoy` y viceversa — y el sintoma
# es dato plausible en la columna equivocada, no un error. Los dos vocabularios
# son disjuntos, asi que cruzarlos lo detecta.
MAL=$(CH "SELECT count() FROM banco.trazas WHERE event_timestamp >= now() - $VENTANA_CICLO AND (causa_error IN ('UF','UT','UO','NR','DC','URX') OR flags_envoy IN ('shed','deadline','dependencia','degradado','interno'))")
comprobar "vista materializada alineada (no hay cruce de vocabularios)" "${MAL:-?} filas cruzadas" '[ "${MAL:-1}" = "0" ]'

# --- T-038 / T-214. La arquitectura a produce variable dependiente -----------
# La comprobacion que habria cazado el hallazgo de hoy: durante 42 h las cuatro
# columnas de arq-a dieron shed, deadline, dependencia y degradado EXACTAMENTE
# cero, y nada lo dijo. Un banco donde media muestra no tiene senal no permite
# comparar detectores: compara "detectar algo" con "detectar nada".
for z in a b; do
  SZ=$(CH "SELECT round(100*countIf(causa_error != '')/count(), 3) FROM banco.trazas WHERE zona='$z' AND event_timestamp >= now() - $VENTANA_CICLO")
  comprobar "arq-$z produce variable dependiente (24 h)" "${SZ:-0}% no-normal" '[ "$(echo "${SZ:-0} > 0" | bc -l)" = "1" ]'
done

# La banda de T-214: 0,5-2 % en el PICO del ciclo. Fuera de la fase activa el
# numerador es cero por diseno (D-B), asi que se mide sobre el ciclo entero y se
# exige solo que exista senal y no sea desbocada. La banda estricta se verifica a
# mano en el pico, no aqui: automatizarla obligaria a esperar al pico.
TEch=$(CH "SELECT round(100*countIf(causa_error='shed')/count(), 3) FROM banco.trazas WHERE event_timestamp >= now() - $VENTANA_CICLO")
comprobar "shedding global por debajo del techo (no desbocado)" "${TEch:-0}%" '[ "$(echo "${TEch:-0} < 10" | bc -l)" = "1" ]'

# --- Despliegue: las dos arquitecturas en la MISMA revision del chart --------
# Dos arquitecturas en charts distintos son dos instrumentos distintos midiendo
# el mismo experimento. Paso hoy: el defecto de desplegar.sh era `arqs=(a)`.
# El checksum NO sirve para esto y conviene decir por que: el ConfigMap de Envoy
# se renderiza por arquitectura (lleva su id, sus rutas, sus clusters), asi que
# su hash difiere por construccion. Comparar hashes daba un fallo permanente que
# no significaba nada.
# La invariante que si importa es que las dos arquitecturas escriban el MISMO
# ESQUEMA DE TRAZA: si una emite un campo que la otra no, las filas de las dos
# zonas dejan de ser comparables y el eje principal de la tesis queda sesgado
# por el instrumento. Se comparan los NOMBRES DE CAMPO del json_format.
campos_de(){ kubectl get cm -n "arq-$1" envoy-config -o yaml 2>/dev/null \
  | sed -n '/json_format:/,/^ *[a-z_]*:[^ ]*$/p' | grep -o '^ *[a-z_]*:' \
  | tr -d ' :' | grep -v json_format | sort | tr '\n' ',' ; }
FA=$(campos_de a); FB=$(campos_de b)
comprobar "a y b escriben el mismo esquema de traza" "$(echo "$FA" | tr ',' '\n' | grep -c .) campos, iguales=$([ "$FA" = "$FB" ] && echo si || echo NO)" '[ -n "${FA:-}" ] && [ "${FA:-x}" = "${FB:-y}" ]'
comprobar "el esquema comun incluye flags_envoy" "$(echo "$FA" | grep -c flags_envoy)" '[ "$(echo "${FA:-}" | grep -c flags_envoy)" = "1" ]'

# --- T-210. El validador de campanas ----------------------------------------
# Se corre su propio autotest: es el unico entregable de hoy que puede
# verificarse sin el banco, y sus casos NEGATIVOS son la mitad que importa.
CV=$(./tools/campanas/validar-campana.py --autotest 2>&1 | tail -1)
comprobar "autotest del validador de campanas (T-210)" "${CV:-sin salida}" '[ "${CV#*, }" = "0 fallos" ]'

# --- Fase 6. El panel 6.3 ----------------------------------------------------
P63=$(kubectl get cm -n banco-base grafana-paneles -o jsonpath='{.data}' 2>/dev/null | grep -c "6.3-series-fase5.json")
comprobar "panel 6.3 provisionado" "${P63:-0}" '[ "${P63:-0}" = "1" ]'
D63=$(curl -s -u admin:admin -m 10 "http://localhost/grafana/api/dashboards/uid/banco-6-3-series-fase5" 2>/dev/null | grep -o '"title":"6.3[^"]*"' | head -1)
comprobar "Grafana sirve el panel 6.3" "${D63:-no encontrado}" '[ -n "${D63:-}" ]'

# =============================================================================
echo "== 12. Cambios de 2026-09-15 =="
# =============================================================================
# --- E-32 / D-I. Aislamiento entre arquitecturas ------------------------------
for id in $(kubectl get ns -o name | sed -n 's#namespace/arq-##p'); do
  NP=$(kubectl get networkpolicy -n "arq-$id" -l kind=aislamiento --no-headers 2>/dev/null | wc -l)
  RQ=$(kubectl get resourcequota -n "arq-$id" presupuesto-arquitectura --no-headers 2>/dev/null | wc -l)
  comprobar "arq-$id: politicas de aislamiento y cuota" "$NP politicas, $RQ cuota" '[ "$NP" -ge 4 ] && [ "$RQ" = "1" ]'
done
# La prueba que importa es NEGATIVA: desde una arquitectura, la otra no responde.
# Se usa /api/health, que sale del motor sin trabajo; si la politica fallara,
# esta peticion escribiria UNA fila en el corpus de la otra arquitectura (y es
# por eso que se hace una sola vez, contra una ruta de sonda).
CRUCE=$(kubectl exec -n arq-a deploy/catalog-api -c core -- sh -c \
  'wget -qO- -T 4 http://pricing-api.arq-b.svc.cluster.local:8080/pricing-api/api/health >/dev/null 2>&1 && echo abierto || echo bloqueado' 2>/dev/null)
comprobar "arq-a NO alcanza a arq-b por red" "${CRUCE:-?}" '[ "${CRUCE:-}" = "bloqueado" ]'
FILAS_B=$(CH "SELECT count() FROM banco.trazas WHERE zona='b' AND event_timestamp > now() - INTERVAL 3 MINUTE")
comprobar "arq-b sigue ingiriendo con la politica puesta" "${FILAS_B:-?} filas/3 min" '[ "${FILAS_B:-0}" -gt 0 ]'

# --- Anidamiento de plazos (E-21) -------------------------------------------
AVP=$(for f in k8s/arquitecturas/arq-*.json; do ./k8s/scripts/manifiesto-a-values.py "$f" --id x 2>&1 >/dev/null; done | grep -c "AVISO plazos")
comprobar "plazos anidados en todos los manifiestos" "$AVP aristas fuera de regla" '[ "$AVP" = "0" ]'

# --- T-216. Actuador de campanas ---------------------------------------------
ACT=$(kubectl exec -n arq-b deploy/ledger-api -c core -- wget -qO- -T 4 http://127.0.0.1:8082/perillas 2>/dev/null | grep -o '"carga.media":[0-9.]*' | head -1)
comprobar "actuador T-216 responde dentro del pod" "${ACT:-sin respuesta}" '[ -n "${ACT:-}" ]'
ACTPUB=$(kubectl exec -n arq-b deploy/ledger-api -c core -- sh -c 'wget -qO- -T 3 http://127.0.0.1:8080/perillas >/dev/null 2>&1 && echo expuesto || echo no' 2>/dev/null)
comprobar "actuador NO expuesto por Envoy" "${ACTPUB:-?}" '[ "${ACTPUB:-}" = "no" ]'

# --- E-25. Reloj simulado y variabilidad declarada -----------------------------
RELOJ=$(CH "SELECT uniqExact(zona) FROM banco.reloj WHERE ts > now() - INTERVAL 3 MINUTE")
comprobar "banco.reloj registra todas las arquitecturas" "${RELOJ:-0} zonas en 3 min" '[ "${RELOJ:-0}" -ge 2 ]'
POOLN=$(CH "SELECT min(pool) FROM banco.reloj WHERE ts > now() - $VENTANA_CICLO")
comprobar "pool minimo por arquitectura >= 1 (E-22)" "${POOLN:-?}" '[ "${POOLN:-0}" -ge 1 ]'

# --- E-30. banco-metrics ve el banco v2 ----------------------------------------
BM=$(timeout 90 ./tools/banco-metrics/banco_metrics.py snapshot 2>/dev/null | grep -o 'BANCO \[k8s\]' | head -1)
comprobar "banco-metrics mide los pods de k3s" "${BM:-no}" '[ -n "${BM:-}" ]'

echo "== 13. Cambios de 2026-10-04 (E-35 y piso minimo) =="

# --- E-35. Resolucion temporal real de 1 ms -----------------------------------
# Dos causas se corrigieron a la vez: el formato de Envoy y parseDateTimeBestEffort,
# que devolvia DateTime y truncaba igual. Si cualquiera de las dos se revierte, el
# milisegundo vuelve a ser 000 en el 100 % de las filas y esta comprobacion lo ve.
MSCERO=$(CH "SELECT round(100*countIf(toUnixTimestamp64Milli(event_timestamp)%1000=0)/count()) FROM banco.trazas WHERE event_timestamp > now() - INTERVAL 10 MINUTE")
comprobar "E-35 la traza lleva milisegundos reales" "${MSCERO:-100}% de filas en .000" '[ "${MSCERO:-100}" -le 5 ]'

# Lo que E-35 desbloquea: dentro de una transaccion los saltos se ordenan en el
# tiempo. Si la resolucion volviera a 1 s, todos caerian en el mismo instante.
ORD=$(CH "SELECT countIf(d > 0) FROM (SELECT dateDiff('millisecond', min(event_timestamp), max(event_timestamp)) AS d FROM banco.trazas WHERE event_timestamp > now() - INTERVAL 10 MINUTE GROUP BY id_transaccion HAVING count() >= 3 LIMIT 200)")
comprobar "E-35 los saltos de una transaccion se ordenan" "${ORD:-0} transacciones con orden resoluble" '[ "${ORD:-0}" -gt 0 ]'

# --- Piso minimo de complejidad ------------------------------------------------
# Toda arquitectura debe declarar AMBAS politicas de propagacion. Si una sola
# existe, el mismo fallo aparece en columnas distintas segun la arquitectura y la
# comparacion entre detectores deja de ser valida (confusor del 2026-09-26).
PISO=0
for f in k8s/arquitecturas/arq-*.json; do
  P=$(python3 -c "
import json,sys
m=json.load(open('$f'))
pol={n.get('politica_dependencia','estricta') for n in m['nodes'] if n.get('kind','stateless-service')=='stateless-service'}
print('ok' if {'estricta','parcial'} <= pol else 'falta')")
  [ "$P" = "ok" ] || PISO=$((PISO+1))
done
comprobar "piso minimo: ambas politicas en cada arquitectura" "$PISO arquitecturas incompletas" '[ "$PISO" = "0" ]'

# Las dos politicas tienen que MORDER, no solo estar declaradas: si nunca aparece
# un degradado, la politica parcial esta puesta donde no la alcanza ningun fallo.
CAUSAS=$(CH "SELECT uniqExact(causa_error) FROM banco.trazas WHERE event_timestamp > now() - $VENTANA_CICLO AND causa_error != ''")
comprobar "causas de error distinguibles en 24 h" "${CAUSAS:-0} causas distintas" '[ "${CAUSAS:-0}" -ge 2 ]'

echo
echo "RESULTADO: $ok comprobaciones OK, $fallo fallos"
[ "$errores_ch" -gt 0 ] && echo "  ATENCION: $errores_ch consulta(s) rechazadas por ClickHouse — los fallos de arriba pueden ser eso y no una invariante rota"
kubectl top node --no-headers 2>/dev/null | awk '{print "  nodo: CPU "$2" ("$3") · memoria "$4" ("$5")"}'
exit $fallo
