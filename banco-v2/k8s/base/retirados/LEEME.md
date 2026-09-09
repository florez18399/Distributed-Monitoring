# Manifiestos retirados — capa de datos anterior (2026-08-26, T-CD5/T-CD8)

`10-hdfs.yaml`, `20-hive.yaml` y `30-trino.yaml` ya **no se aplican**: los
sustituye `../30-clickhouse.yaml`.

Se conservan aquí, fuera del directorio que `desplegar.sh` aplica, porque son la
descripción exacta del banco con el que se produjeron los resultados de la Fase 1
y de la línea base. Borrarlos haría irreproducible esa parte del trabajo.

Lo que costaban, medido el 2026-08-26 antes de retirarlos:

| componente | memoria |
|---|--:|
| `trino` (coordinador) | 891 Mi |
| `trino-worker-0` | 905 Mi |
| `trino-worker-1` | 892 Mi |
| `namenode-0` | 468 Mi |
| `hive-metastore` | 423 Mi |
| `datanode-0` | 245 Mi |
| `metastore-db-0` | 81 Mi |
| `hive-sync-service` | 5 Mi |
| **total** | **3 910 Mi** |

Gestionaban 29,8 MB de datos repartidos en 1 516 ficheros de ~20 KB, y tres de
los ocho murieron por `OOMKilled` durante la última semana de operación.
