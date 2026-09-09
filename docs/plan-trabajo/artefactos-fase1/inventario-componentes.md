# Inventario de Contratos de Interfaz — "banco v1 (Docker Compose)"

**Congelado:** 2026-08-21 · **Verificado contra:** código real + ejecución end-to-end en este host (no contra `README.md`/`Arch_Diagram.md` previos)
**Corresponde a:** `02-fase1-comprension-arquitectonica.md` checklist 1.2 · **Propósito:** línea base "contrato v1" contra la que se compara "contrato v2" (Kubernetes, Fase 3 §3.0)

Este documento es el resultado de levantar el banco completo (infraestructura base + 3 zonas + generador de tráfico + 1 perfil de `AnomalyEngine` + `recover.sh`) en un host de 8 vCPU / 15GB RAM, y verificar cada afirmación contra el comportamiento observado, no solo contra el código estático.

## 1. Infraestructura base (fuera de zona)

| Componente | Contenedor | Redes | Puertos host | Variables de entorno relevantes |
|---|---|---|---|---|
| HDFS NameNode | `namenode` | `hdfs-backbone` | 9000 (RPC), 9870 (UI) | definidas en `hadoop-cluster/docker-compose.yml` |
| Main Gateway | `main-api-gateway` | `main_gateway_net` | 81 | ninguna (nginx puro, confs montadas desde `main-gateway/confs/`) |
| Redis Global | `global-redis` | `hdfs-backbone` | 6379 | — |
| Trino Coordinator | `trino` | — | 8080 (interno, no expuesto en compose actual) | — |
| Trino Workers (×2) | `trino-worker-1/2` | — | — | — |
| Hive Metastore | `hive-metastore` | — | — | backend: `metastore-db` (Postgres) |
| Hive sync cron | `hive-sync-service` | — | — | corre `CALL system.sync_partition_metadata` cada 60s **con** `--catalog hive --schema default` (contraste con el bug de `recover.sh`, ver reporte) |
| Grafana | `monitoring-grafana` | `hdfs-backbone`, `main_gateway_net` | 3000 | `GF_INSTALL_PLUGINS=trino-datasource,redis-datasource`, `GF_SERVER_ROOT_URL` fijo a un dominio externo (`api.wandanauta.work`) — no afecta el acceso local en `:3000` pero no es genérico para otro despliegue |

**Orden de arranque real (verificado, difiere del orden documentado):** `main-api-gateway` falla al iniciar (`nginx: [emerg] host not found in upstream "monitoring-grafana"`) si `monitoring` no está arriba primero — el `grafana.conf` de nginx resuelve el upstream de forma estática al boot, no vía DNS dinámico de Docker. El README documenta el orden `hadoop-cluster → main-gateway → redis → trino → monitoring`; el orden que realmente funciona sin reintentos es `monitoring` antes (o simultáneo, con reintento manual) que `main-gateway`.

## 2. Por zona (× 3, `zone1`/`zone2`/`zone3`) — ~17 contenedores/zona, confirmado (61 totales + 1 generador = 62)

| Componente | Contenedor | Redes | Variables de entorno (origen) |
|---|---|---|---|
| App core | `{zone}-{app}-core` | `{zone}-{app}_internal_net` | `APP_NAME`, `ZONE_ID`, `APP_PATH=/{app}`, `PORT=8080`, `SCENARIO` (del manifiesto `zone*.json`), `DOWNSTREAM_CALLS` (JSON del manifiesto), `EGRESS_HOST=envoy`, `EGRESS_PORT=9001` |
| Envoy sidecar | `{zone}-{app}-envoy` | `{zone}-{app}_internal_net`, `zone_N_net` | `SERVICE_NAME`, `INSTANCE_ID=1`, `ZONE_ID`; puerto host `${HOST_PORT}` = `18000 + Z_NUM*100 + i` (offset secuencial por índice de app en el manifiesto, no fijo por nombre de app) |
| Fluent Bit | `{zone}-{app}-fluentd` | `zone_N_net` | `KAFKA_BROKER={zone}-broker` |
| Kafka broker | `{zone}-broker` | `zone_N_net` | puerto host `9090 + Z_NUM*2`; `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1`, retención 2h, single-broker (sin HA) |
| Kafka consumer de debug | `{zone}-consumer-test` | `zone_N_net` | consumidor de consola `--from-beginning`, solo para verificación manual — no es parte del pipeline de datos |
| DataNode HDFS | `{zone}-datanode` | `zone_N_net`, `hdfs-backbone` | `HADOOP_CONF_DIR=/etc/hadoop/custom`; rack `/rack/{zone}` (registrado en `hadoop-config/topology-mapping.csv` por `deploy-zone.sh`) |
| Spark Structured Streaming | `{zone}-spark-processor` | `zone_N_net`, `hdfs-backbone` | `ZONA_ID`; límite 768M memoria; checkpoint en `hdfs://namenode:9000/checkpoints/trazas_v5/{zone}/{hdfs,redis}` |
| Zone gateway | `{zone}-api-gateway` | `zone_N_net`, `main_gateway_net` | nginx generado dinámicamente por `deploy-zone.sh` (rutas `/​{app}` → envoy de cada app) |

**Esquema de puertos confirmado:** apps `18000 + Z_NUM*100`, incrementando secuencialmente por cada app del manifiesto (no hay hueco reservado por nombre de app — si Fase 3 añade arquitecturas piloto con manifiestos de distinto tamaño, dos zonas pueden colisionar en el mismo puerto si no se coordina `Z_NUM` explícitamente). Kafka: `9090 + Z_NUM*2`.

## 3. Redes Docker (confirmadas por inspección, no solo por código)

| Red | Tipo | Conecta |
|---|---|---|
| `hdfs-backbone` | bridge, persistente, externa | NameNode, DataNodes de cada zona, Spark, Trino (implícito vía hive-metastore), Redis Global, Grafana |
| `main_gateway_net` | bridge, persistente, externa | main-gateway, zone-gateways, traffic-generator, Grafana |
| `zone_N_net` | bridge, por zona, creada por `deploy-zone.sh` | apps/envoy, Kafka, Spark, DataNode, zone-gateway de esa zona |
| `{zone}-{app}_internal_net` | bridge, por app (pod), creada por `docker-compose.yml` de `server-mesh` | App core + Envoy (aislamiento del "pod") |

## 4. Contrato del manifiesto de zona (`zona-deploy/zones/zone*.json`)

```json
{ "apps": [ { "name": "string", "scenario": "NORMAL|DEGRADED|CHAOS|BURSTY",
              "downstream_calls": [ { "target": "string", "path": "string", "probability": 0.0-1.0 } ] } ] }
```

- Un solo tipo de nodo ("app HTTP tras sidecar Envoy") y un solo tipo de arista ("llamada HTTP downstream con probabilidad fija") — confirmado, es la brecha que cierra Fase 3.
- `scenario` es estático por app durante todo el ciclo de vida del contenedor — confirmado, es la brecha que cierra Fase 2.

## 5. Prerrequisito no documentado en el `README.md` del proyecto

`zona-deploy/deploy-zone.sh` exige la existencia de un archivo `.env` en `zona-deploy/` (`if [ -f .env ]; then ... else exit 1; fi`), pero:
- Ningún `docker-compose.yml` del árbol de zona declara `env_file` ni consume variables no exportadas ya por el propio script — la comprobación es puramente un gate de existencia, no de contenido.
- El archivo está en `.gitignore` (correctamente, como buena práctica) pero no hay `.env.example` en el repositorio, y el `README.md` del proyecto (sección "Prerrequisitos"/"Como Empezar") no lo menciona.
- **Impacto:** un despliegue desde cero siguiendo únicamente el `README.md` falla en el primer `./deploy-zone.sh` con `"No se encontro archivo .env"` sin explicación. Se creó un `.env` vacío para esta auditoría (documentado aquí, no oculto).

## 6. Prerrequisito no documentado: creación manual de la tabla Hive

`sql/create-tables.sql` no se ejecuta en ningún paso de `README.md`/`deploy-zone.sh`/`recover.sh` (salvo el sync de particiones, que asume la tabla ya existe). Sin ejecutarlo manualmente antes de generar tráfico, Trino nunca ve datos y `hive-sync-service` registra `ERR - Table 'default.trazas_logs_v5' not found` en bucle indefinidamente (confirmado: se mantuvo así ~6 minutos en esta sesión hasta ejecutar el script manualmente). Además, el comentario del propio `create-tables.sql` (`trino --execute "$(cat create-tables.sql)"`) **no funciona tal como está documentado**: el segundo `CALL system.sync_partition_metadata(...)` falla con `Catalog must be specified when session catalog is not set` porque el CLI de Trino no mantiene contexto de catálogo entre sentencias pasadas en un solo `--execute` multilinea; requiere `trino --catalog hive --schema default --execute "..."` como invocación separada.

## 7. Estado de congelamiento

Este inventario congela **"banco v1 (Docker Compose)"** tal como se comporta realmente en 2026-08-21, verificado por ejecución completa (no por lectura de código únicamente). Es la base de comparación para "banco v2" (Kubernetes, Fase 3 §3.0). Los hallazgos de comportamiento (no solo de contrato) están en `reporte-garantias-banco-v1.md`.

---
*Generado durante la ejecución de Fase 1, 2026-08-21.*
