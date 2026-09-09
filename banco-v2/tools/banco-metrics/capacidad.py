#!/usr/bin/env python3
"""
capacidad.py - Modelo de capacidad del banco: cuantas arquitecturas caben y de que tamano.

Separa el costo del banco en dos terminos que la tesis necesita distinguir:

  COSTO = PISO_GLOBAL + suma_i( INFRA_POR_ZONA + COSTO_ARQUITECTURA(i) )

  - PISO_GLOBAL: existe una sola vez sea cual sea el numero de arquitecturas
    (NameNode, Hive, Trino, Redis global, Grafana, gateway principal,
    generador de trafico).
  - INFRA_POR_ZONA: el pipeline de ingesta que cada arquitectura necesita para
    si misma (su broker Kafka, su procesador Spark, su datanode, su consumidor
    de prueba). ESCALA con el numero de arquitecturas desplegadas.
  - COSTO_ARQUITECTURA(i): la malla de aplicaciones declarada en el manifiesto.
    Depende del numero y tipo de nodos, y es lo que la tesis hace variar.

Validado: con 3 arquitecturas reproduce exactamente el total derivado por
medicion (11856 Mi) y el conteo real de contenedores del banco v1 (62).

Los costos unitarios NO son estimados: salen de la derivacion por medicion de
`derivar_recursos.py` sobre la corrida 2026-08-21 (ver
docs/plan-trabajo/artefactos-fase3/dimensionamiento-recursos.md).

Uso:
    ./capacidad.py                              # solo el piso y el presupuesto
    ./capacidad.py k8s/arquitecturas/arq-*.json  # piso + esas arquitecturas
    ./capacidad.py --perfil B+D  arch/*.json    # con un recorte de infra aplicado
    ./capacidad.py --cabe-cuanto --perfil B+D   # cuantas apps caben aun

Salida: tabla de costos, vector de complejidad por arquitectura (Fase 3 §3.1)
y veredicto de si cabe en el presupuesto medido del host.
"""

import argparse
import json
import sys
from pathlib import Path

# --- Costos unitarios medidos (Mi de requests.memory, m de requests.cpu) ---
# Fuente: dimensionamiento-recursos.md §2. Un cambio aqui debe venir de una
# nueva medicion, nunca de una estimacion a ojo.

# --- PISO_GLOBAL: existe una sola vez, sea cual sea el numero de arquitecturas ---
# ACTUALIZADO 2026-08-26 (T-CD5/T-CD8). Se retiran CINCO componentes —
# trino-coordinator, 2x trino-worker, namenode, hive-metastore, metastore-db y
# hive-sync-service — y los sustituye UN solo ClickHouse.
#
# Medido antes de retirarlos: los ocho componentes de la capa analitica
# consumian 3 910 Mi reales para gestionar 29,8 MB de datos. ClickHouse hace
# lo mismo con 338 Mi medidos.
PISO_GLOBAL = {
    # componente: (replicas, mem_Mi_c/u, cpu_m_c/u)
    "clickhouse":             (1, 384, 20),   # MEDIDO 2026-08-26 (T-CD3): 336 Mi en reposo,
                                              # 580 Mi de pico con la agregacion de 17 columnas.
                                              # Sustituye a Trino + Hive + HDFS + PostgreSQL.
    "monitoring-grafana":     (1, 416, 10),   # MEDIDO 2026-08-25 (T-031): era 160, y ese limite
                                              # causaba GC continuo (~1,7 nucleos). Real: 374 Mi
    "global-redis":           (1, 32, 10),    # Ya NO esta en la ruta de trazas: queda como
                                              # implementacion del `kind: cache` de Fase 3 §3.2
    "main-api-gateway":       (1, 32, 10),
    "mock-traffic-generator": (1, 32, 10),
}

# --- INFRA_POR_ZONA: se replica por cada arquitectura desplegada ---
# En el bancov1 cada zona tiene su propio broker, su propio procesador Spark,
# su propio datanode y su consumidor de prueba. NO son parte del piso global:
# escalan con el numero de arquitecturas, y por eso el modelo necesita este
# tercer termino. Ignorarlo sobreestimaba el costo de una sola arquitectura.
# ACTUALIZADO 2026-08-26 (T-CD4). Desaparecen `spark-processor` y el
# `datanode`: 1 264 Mi POR ARQUITECTURA. Es el termino que multiplica con el
# numero de arquitecturas, o sea el que decide si H6 es alcanzable.
# El cableado Kafka->ClickHouse cuesta 0 Mi en regimen: es una vista
# materializada dentro del ClickHouse del piso global, no un proceso aparte.
INFRA_POR_ZONA = {
    "broker (kafka)":         (1, 656, 20),
    "consumer-test":          (1, 128, 10),
}

# Recortes de infraestructura evaluados (dimensionamiento-recursos.md §7).
# Costo por nodo de la malla declarada, por `kind` de nodo (Fase 3 §3.2).
# Un `stateless-service` es hoy core + sidecar Envoy + sidecar Fluent Bit.
NODO = {
    "stateless-service": {"mem": 64 + 32 + 32, "cpu": 10 + 10 + 10, "medido": True},
    "gateway":           {"mem": 32,           "cpu": 10,           "medido": True},
    # Aun no medidos: se declaran explicitamente como proyeccion, no como dato.
    "stateful-service":  {"mem": 128 + 64,     "cpu": 30,           "medido": False},
    "cache":             {"mem": 32,           "cpu": 10,           "medido": False},
    "queue":             {"mem": 656,          "cpu": 20,           "medido": False},
}

# Recortes evaluados. Las claves de INFRA_POR_ZONA se aplican por zona.
PERFILES = {
    "A":        {},
    # D (aprobado 2026-08-23): un solo consumer-test en TODO el banco, no uno
    # por zona. Conserva una via de verificacion de trazas independiente de los
    # logs de Spark sin pagarla tres veces.
    "D":        {"consumer-test-solo-primera-zona": True},
    "B":        {"trino-worker": 0},
    "B+D":      {"trino-worker": 0, "consumer-test-solo-primera-zona": True},
    # Perfil con el que se desbloquea H2a: una sola arquitectura.
    "arranque": {"consumer-test-solo-primera-zona": True},
}

# Presupuesto del host, medido (bitacora preparacion-migracion.md §2).
HOST_MEM_MI = 12994      # medido: corridas/2026-08-21-host-reposo.json (v1 apagada)
HOST_CPU_M = 8000
# MEDIDO 2026-08-23 (T-010): delta de RAM disponible entre el host en reposo y
# el clusterk3s vacio con sus pods de sistema. Era un supuesto de 700 Mi.
OVERHEAD_K3S_MI = 910
# MEDIDO 2026-08-31 (T-011). Chaos Mesh 2.8.4 instalado sobre este mismo k3s,
# en reposo, 8 muestras a 25 s: 73-75 Mi y 5-7m, repartidos entre
# chaos-controller-manager (24 Mi), chaos-dashboard (28 Mi), chaos-dns-server
# (11 Mi) y chaos-daemon (9 Mi). El supuesto anterior era de 500 Mi: se
# reservaba 6,7 veces lo que consume.
# La reserva se fija en 128 y no en 75 porque la medida es EN REPOSO: durante
# una inyeccion activa el chaos-daemon hace trabajo real. La cifra bajo carga
# de campana pertenece a T-014, no a T-011.
CHAOS_MESH_MI = 128      # medido 75 Mi en reposo + margen para inyeccion activa


def piso_global(perfil="A"):
    """Costo del piso global, que no depende del numero de arquitecturas."""
    ajustes = PERFILES.get(perfil, {})
    mem = cpu = 0
    detalle = []
    for nombre, (rep, m, c) in PISO_GLOBAL.items():
        rep = ajustes.get(nombre, rep)
        if rep == 0:
            continue
        mem += rep * m
        cpu += rep * c
        detalle.append((nombre, rep, rep * m, rep * c))
    return mem, cpu, detalle


def infra_zona(perfil="A", primera=True):
    """Costo del pipeline de ingesta que cada arquitectura necesita para si."""
    ajustes = PERFILES.get(perfil, {})
    solo_primera = ajustes.get("consumer-test-solo-primera-zona", False)
    mem = cpu = 0
    detalle = []
    for nombre, (rep, m, c) in INFRA_POR_ZONA.items():
        rep = ajustes.get(nombre, rep)
        if nombre == "consumer-test" and solo_primera and not primera:
            rep = 0
        if rep == 0:
            continue
        mem += rep * m
        cpu += rep * c
        detalle.append((nombre, rep, rep * m, rep * c))
    return mem, cpu, detalle


def leer_arquitectura(ruta):
    """Lee un manifiesto y devuelve (nombre, nodos, aristas).

    Acepta el formato v1 (`{"apps": [...]}`, todo stateless + un gateway de
    zona implicito) y el formato ampliado de Fase 3 §3.2 (`{"nodes": [...],
    "edges": [...]}`), para que la herramienta siga sirviendo tras la migracion.
    """
    datos = json.loads(Path(ruta).read_text())
    nombre = Path(ruta).stem

    if "nodes" in datos:
        nodos = [(n["name"], n.get("kind", "stateless-service")) for n in datos["nodes"]]
        aristas = [(e["from"], e["to"], e.get("kind", "sync-http"))
                   for e in datos.get("edges", [])]
        # El gateway de la arquitectura se declara como objeto `gateway`, no
        # como nodo — igual que en el formato v1, donde era implicito. Si no se
        # sintetiza aqui, su costo (32 Mi) desaparece del presupuesto y el
        # vector de complejidad pierde el tipo de nodo `gateway`.
        if datos.get("gateway") and not any(k == "gateway" for _, k in nodos):
            gw = datos["gateway"].get("nombre", "api-gateway")
            nodos.insert(0, (gw, "gateway"))
        return nombre, nodos, aristas

    # Formato v1: cada zona lleva su gateway, no declarado en el JSON.
    nodos = [(f"{nombre}-gateway", "gateway")]
    aristas = []
    for app in datos.get("apps", []):
        nodos.append((app["name"], "stateless-service"))
        for dc in app.get("downstream_calls", []):
            aristas.append((app["name"], dc["target"], "sync-http"))
    return nombre, nodos, aristas


def costo_arquitectura(nodos):
    mem = cpu = 0
    proyectado = False
    for _, kind in nodos:
        spec = NODO.get(kind)
        if spec is None:
            print(f"  aviso: kind desconocido '{kind}', se ignora", file=sys.stderr)
            continue
        mem += spec["mem"]
        cpu += spec["cpu"]
        proyectado |= not spec["medido"]
    return mem, cpu, proyectado


def complejidad(nodos, aristas):
    """Vector de complejidad de Fase 3 §3.1, sobre el grafo declarado."""
    V = [n for n, _ in nodos]
    grados_out = {v: 0 for v in V}
    grados_in = {v: 0 for v in V}
    for a, b, _ in aristas:
        if a in grados_out:
            grados_out[a] += 1
        if b in grados_in:
            grados_in[b] += 1

    ady = {v: [] for v in V}
    for a, b, _ in aristas:
        if a in ady and b in ady:
            ady[a].append(b)

    # Profundidad del camino mas largo; detecta ciclos por el camino.
    ciclico = False

    def prof(v, visto):
        nonlocal ciclico
        if v in visto:
            ciclico = True
            return 0
        return 1 + max((prof(w, visto | {v}) for w in ady[v]), default=0)

    profundidad = max((prof(v, frozenset()) for v in V), default=0)
    tipos = sorted({k for _, _, k in aristas})
    kinds = sorted({k for _, k in nodos})
    stateful = sum(1 for _, k in nodos if k in ("stateful-service", "cache", "queue"))

    return {
        "|V|": len(V),
        "|E|": len(aristas),
        "grado_out_max": max(grados_out.values(), default=0),
        "grado_in_max": max(grados_in.values(), default=0),
        "profundidad": profundidad,
        "ciclico": ciclico,
        "tipos_arista": tipos or ["-"],
        "tipos_nodo": kinds,
        "prop_stateful": round(stateful / len(V), 2) if V else 0.0,
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("manifiestos", nargs="*", help="manifiestos de arquitectura (JSON)")
    ap.add_argument("--perfil", default="A", choices=sorted(PERFILES),
                    help="recorte de infraestructura aplicado (por defecto A = sin recorte)")
    ap.add_argument("--sin-chaos-mesh", action="store_true",
                    help="no reservar el presupuesto de Chaos Mesh")
    ap.add_argument("--cabe-cuanto", action="store_true",
                    help="reportar cuantas arquitecturas mas caben en el margen")
    args = ap.parse_args()

    mem_g, cpu_g, det_g = piso_global(args.perfil)

    print(f"\n=== PISO GLOBAL (perfil {args.perfil}) — una sola vez ===")
    print(f"{'componente':<24}{'rep':>4}{'mem Mi':>9}{'cpu m':>7}")
    for nombre, rep, m, c in sorted(det_g, key=lambda x: -x[2]):
        print(f"{nombre:<24}{rep:>4}{m:>9}{c:>7}")
    print(f"{'TOTAL PISO GLOBAL':<24}{'':>4}{mem_g:>9}{cpu_g:>7}   ({mem_g/1024:.2f} GiB)")

    mem_z = cpu_z = mem_m = cpu_m = 0
    if args.manifiestos:
        print("\n=== POR ARQUITECTURA ===")
        for k, ruta in enumerate(args.manifiestos):
            nombre, nodos, aristas = leer_arquitectura(ruta)
            iz_m, iz_c, iz_det = infra_zona(args.perfil, primera=(k == 0))
            m, c, proyectado = costo_arquitectura(nodos)
            mem_z += iz_m; cpu_z += iz_c
            mem_m += m; cpu_m += c
            cx = complejidad(nodos, aristas)
            marca = "  [incluye costos proyectados, no medidos]" if proyectado else ""
            print(f"\n{nombre}:  infra de ingesta {iz_m} Mi  +  malla {m} Mi  "
                  f"=  {iz_m + m} Mi / {iz_c + c}m{marca}")
            print(f"  ingesta: {', '.join(n for n, _, _, _ in iz_det)}")
            print(f"  complejidad: |V|={cx['|V|']} |E|={cx['|E|']} "
                  f"prof={cx['profundidad']} fan-out_max={cx['grado_out_max']} "
                  f"fan-in_max={cx['grado_in_max']} ciclico={cx['ciclico']}")
            print(f"  nodos={','.join(cx['tipos_nodo'])} "
                  f"aristas={','.join(cx['tipos_arista'])} "
                  f"stateful={cx['prop_stateful']}")

    reserva_chaos = 0 if args.sin_chaos_mesh else CHAOS_MESH_MI
    disponible = HOST_MEM_MI - OVERHEAD_K3S_MI - reserva_chaos
    total = mem_g + mem_z + mem_m
    margen = disponible - total

    print("\n=== PRESUPUESTO ===")
    print(f"host en reposo (medido)          {HOST_MEM_MI:>7} Mi")
    print(f"- overhead k3s vacio             {-OVERHEAD_K3S_MI:>7} Mi   (medido 2026-08-23)")
    print(f"- reserva Chaos Mesh             {-reserva_chaos:>7} Mi   (medido 2026-08-31: 75 Mi en reposo)")
    print(f"= disponible                     {disponible:>7} Mi   ({disponible/1024:.2f} GiB)")
    if total:
        print(f"  piso global                    {-mem_g:>7} Mi   ({100*mem_g/total:.0f}% del uso)")
        print(f"  infra de ingesta por arq.      {-mem_z:>7} Mi   ({100*mem_z/total:.0f}% del uso)")
        print(f"  malla de aplicaciones          {-mem_m:>7} Mi   ({100*mem_m/total:.0f}% del uso)")
    print(f"= MARGEN                         {margen:>7} Mi   ({margen/1024:.2f} GiB)")
    print(f"\ncpu: {(cpu_g + cpu_z + cpu_m)}m de {HOST_CPU_M}m "
          f"({100*(cpu_g+cpu_z+cpu_m)/HOST_CPU_M:.1f}%)")

    if args.cabe_cuanto:
        iz_m, _, _ = infra_zona(args.perfil, primera=False)
        u4 = iz_m + 32 + 4 * NODO["stateless-service"]["mem"]
        print(f"\ncabe {max(0, margen // u4)} arquitectura(s) mas de 4 nodos "
              f"({u4} Mi c/u: {iz_m} de ingesta + {u4-iz_m} de malla)")
        print(f"si compartieran la infra de ingesta, cabrian "
              f"{max(0, margen // (32 + 4*NODO['stateless-service']['mem']))} "
              f"— pero eso acopla las arquitecturas entre si (ver nota)")

    print()
    if margen < 0:
        print(f"NO CABE: faltan {-margen} Mi. Recortar infraestructura (--perfil) "
              f"o reducir el numero de arquitecturas.")
        return 1
    print(f"CABE con {margen} Mi de margen.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
