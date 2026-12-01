#!/usr/bin/env python3
"""
banco-metrics — Instrumentacion de recursos del host para el banco experimental.

Mide CPU / memoria / almacenamiento del HOST y los correlaciona con el estado
real del banco (contenedores por zona, HDFS, Kafka, Redis, Spark), para poder
responder con evidencia:

  - Cuanto cuesta en recursos una zona del banco?
  - Cuantas zonas / cuanta carga aguanta este host antes de degradarse?
  - Un fallo observado en las trazas es del escenario simulado o del host?

Sin dependencias externas: solo stdlib + los binarios `docker` y `df`.
El bloque de GPU esta implementado pero se reporta como ausente mientras
`nvidia-smi` no exista (la GPU aun no esta conectada a este host).

Uso:
    banco_metrics.py snapshot [--deep] [--json] [--out F]
    banco_metrics.py watch --duration 300 --interval 10 --out run.jsonl [--label X]
    banco_metrics.py report run.jsonl [--md salida.md]
    banco_metrics.py budget [--json]

Ver README.md junto a este archivo para la interpretacion de umbrales.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import statistics
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone

# ---------------------------------------------------------------------------
# Umbrales de interpretacion. Estan aqui, en un solo sitio, para que se puedan
# recalibrar cuando el banco cambie de tamano (mas zonas, migracion a K8s).
# ---------------------------------------------------------------------------
THRESHOLDS = {
    "mem_available_pct_warn": 20.0,   # < 20% de RAM disponible -> atencion
    "mem_available_pct_crit": 10.0,   # < 10% -> el host esta al borde
    "swap_used_pct_warn": 10.0,       # swap en uso = ya se paso de RAM
    "swap_used_pct_crit": 40.0,
    # Paginado ACTIVO, medido en paginas/s (4 KiB por pagina). Unas pocas
    # decenas de paginas/s son ruido tolerable; miles son thrashing y hacen
    # inservible cualquier latencia medida en esa ventana.
    "swap_pages_per_s_warn": 1.0,
    "swap_pages_per_s_crit": 500.0,
    "cpu_pct_warn": 80.0,
    "cpu_pct_crit": 95.0,
    "loadavg_per_cpu_warn": 1.0,      # load1 / nproc
    "loadavg_per_cpu_crit": 2.0,
    "psi_some_avg60_warn": 10.0,      # % de tiempo con alguna tarea estancada
    "psi_some_avg60_crit": 30.0,
    "psi_full_avg60_warn": 5.0,       # % de tiempo con TODO estancado
    "disk_used_pct_warn": 75.0,
    "disk_used_pct_crit": 88.0,
    "container_mem_pct_warn": 85.0,   # % del limite propio del contenedor
    "container_mem_pct_crit": 95.0,
    "hdfs_used_pct_warn": 70.0,
    "hdfs_days_to_full_warn": 30.0,
}

# Roles reconocidos por sufijo/nombre de contenedor (banco v1, Docker Compose).
ROLE_PATTERNS = [
    (re.compile(r"-envoy$"), "envoy-sidecar"),
    (re.compile(r"-core$"), "app-core"),
    (re.compile(r"-fluentd$"), "fluent-bit"),
    (re.compile(r"-broker$"), "kafka-broker"),
    (re.compile(r"-spark-processor$"), "spark-streaming"),
    (re.compile(r"-datanode$"), "hdfs-datanode"),
    (re.compile(r"-api-gateway$"), "nginx-gateway"),
    (re.compile(r"-consumer-test$"), "kafka-consumer"),
    (re.compile(r"^namenode$"), "hdfs-namenode"),
    (re.compile(r"^trino"), "trino"),
    (re.compile(r"^hive-"), "hive"),
    (re.compile(r"^metastore-db$"), "hive"),
    (re.compile(r"^global-redis$"), "redis"),
    (re.compile(r"^monitoring-"), "observabilidad"),
    (re.compile(r"^mock-traffic-generator$"), "generador-trafico"),
    (re.compile(r"^main-api-gateway$"), "nginx-gateway"),
]

ZONE_RE = re.compile(r"^(zone\d+)-")


def now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def sh(cmd: list[str] | str, timeout: int = 30) -> str:
    """Ejecuta un comando y devuelve stdout; cadena vacia si falla."""
    try:
        res = subprocess.run(
            cmd,
            shell=isinstance(cmd, str),
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        return res.stdout if res.returncode == 0 else ""
    except (subprocess.TimeoutExpired, FileNotFoundError, OSError):
        return ""


def read_file(path: str) -> str:
    try:
        with open(path) as fh:
            return fh.read()
    except OSError:
        return ""


# ---------------------------------------------------------------------------
# HOST
# ---------------------------------------------------------------------------

def _cpu_jiffies() -> tuple[int, int]:
    """(total, idle) de la linea agregada de /proc/stat."""
    for line in read_file("/proc/stat").splitlines():
        if line.startswith("cpu "):
            vals = [int(v) for v in line.split()[1:]]
            idle = vals[3] + (vals[4] if len(vals) > 4 else 0)  # idle + iowait
            return sum(vals), idle
    return 0, 0


def _percpu_jiffies() -> dict[str, tuple[int, int]]:
    out = {}
    for line in read_file("/proc/stat").splitlines():
        if re.match(r"^cpu\d+ ", line):
            parts = line.split()
            vals = [int(v) for v in parts[1:]]
            idle = vals[3] + (vals[4] if len(vals) > 4 else 0)
            out[parts[0]] = (sum(vals), idle)
    return out


def _meminfo() -> dict[str, int]:
    out = {}
    for line in read_file("/proc/meminfo").splitlines():
        k, _, rest = line.partition(":")
        parts = rest.split()
        if parts:
            out[k] = int(parts[0]) * 1024  # kB -> bytes
    return out


def _vmstat() -> dict[str, int]:
    out = {}
    for line in read_file("/proc/vmstat").splitlines():
        parts = line.split()
        if len(parts) == 2:
            out[parts[0]] = int(parts[1])
    return out


def _psi(resource: str) -> dict:
    """Pressure Stall Information: cuanto tiempo hay tareas bloqueadas por
    falta de este recurso. Es la senal temprana mas fiable de saturacion."""
    txt = read_file(f"/proc/pressure/{resource}")
    out = {}
    for line in txt.splitlines():
        parts = line.split()
        if not parts:
            continue
        kind = parts[0]  # some | full
        entry = {}
        for kv in parts[1:]:
            k, _, v = kv.partition("=")
            entry[k] = float(v)
        out[kind] = entry
    return out


def _disk(path: str) -> dict | None:
    try:
        st = os.statvfs(path)
    except OSError:
        return None
    total = st.f_blocks * st.f_frsize
    free = st.f_bfree * st.f_frsize
    avail = st.f_bavail * st.f_frsize
    used = total - free
    return {
        "path": path,
        "total_bytes": total,
        "used_bytes": used,
        "avail_bytes": avail,
        "used_pct": round(used / total * 100, 2) if total else 0.0,
    }


def _gpu() -> dict:
    """Bloque listo para cuando la GPU se conecte. Hoy reporta ausencia."""
    out = sh(
        "nvidia-smi --query-gpu=name,memory.total,memory.used,utilization.gpu,"
        "temperature.gpu --format=csv,noheader,nounits",
        timeout=10,
    )
    if not out.strip():
        return {
            "present": False,
            "reason": "nvidia-smi no disponible en el host (GPU aun no conectada)",
        }
    gpus = []
    for line in out.strip().splitlines():
        f = [x.strip() for x in line.split(",")]
        if len(f) >= 5:
            gpus.append({
                "name": f[0],
                "mem_total_mib": float(f[1]),
                "mem_used_mib": float(f[2]),
                "util_pct": float(f[3]),
                "temp_c": float(f[4]),
            })
    return {"present": True, "gpus": gpus}


def sample_host(interval: float = 0.4) -> dict:
    """Muestra el host. Toma un delta real de CPU (no loadavg) en `interval`."""
    t0, i0 = _cpu_jiffies()
    p0 = _percpu_jiffies()
    v0 = _vmstat()
    time.sleep(interval)
    t1, i1 = _cpu_jiffies()
    p1 = _percpu_jiffies()
    v1 = _vmstat()

    dt, di = t1 - t0, i1 - i0
    cpu_pct = round((1 - di / dt) * 100, 2) if dt > 0 else 0.0

    per_cpu = {}
    for k in sorted(p1, key=lambda s: int(s[3:])):
        if k in p0:
            d, dd = p1[k][0] - p0[k][0], p1[k][1] - p0[k][1]
            per_cpu[k] = round((1 - dd / d) * 100, 2) if d > 0 else 0.0

    mi = _meminfo()
    mem_total = mi.get("MemTotal", 0)
    mem_avail = mi.get("MemAvailable", 0)
    swap_total = mi.get("SwapTotal", 0)
    swap_free = mi.get("SwapFree", 0)
    swap_used = swap_total - swap_free

    load = read_file("/proc/loadavg").split()
    ncpu = os.cpu_count() or 1

    return {
        "ncpu": ncpu,
        "cpu_pct": cpu_pct,
        "cpu_per_core_pct": per_cpu,
        "cpu_cores_saturados": sum(1 for v in per_cpu.values() if v >= 90.0),
        "loadavg": {
            "1m": float(load[0]) if load else 0.0,
            "5m": float(load[1]) if len(load) > 1 else 0.0,
            "15m": float(load[2]) if len(load) > 2 else 0.0,
            "por_cpu_1m": round(float(load[0]) / ncpu, 2) if load else 0.0,
        },
        "mem": {
            "total_bytes": mem_total,
            "available_bytes": mem_avail,
            "available_pct": round(mem_avail / mem_total * 100, 2) if mem_total else 0.0,
            "used_bytes": mem_total - mem_avail,
            "cached_bytes": mi.get("Cached", 0),
            "dirty_bytes": mi.get("Dirty", 0),
        },
        "swap": {
            "total_bytes": swap_total,
            "used_bytes": swap_used,
            "used_pct": round(swap_used / swap_total * 100, 2) if swap_total else 0.0,
            # Deltas reales de paginado: distinguen "swap ocupado" (inocuo) de
            # "swap activo / thrashing" (danino para las latencias medidas).
            "pswpin_delta": v1.get("pswpin", 0) - v0.get("pswpin", 0),
            "pswpout_delta": v1.get("pswpout", 0) - v0.get("pswpout", 0),
            "pgmajfault_delta": v1.get("pgmajfault", 0) - v0.get("pgmajfault", 0),
            "interval_s": interval,
        },
        "psi": {r: _psi(r) for r in ("cpu", "memory", "io")},
        "disk": [d for d in (_disk("/"), _disk(docker_root_dir())) if d],
        "gpu": _gpu(),
        "uptime_s": int(float(read_file("/proc/uptime").split()[0] or 0)),
    }


_DOCKER_ROOT_CACHE: str | None = None


def docker_root_dir() -> str:
    global _DOCKER_ROOT_CACHE
    if _DOCKER_ROOT_CACHE is None:
        _DOCKER_ROOT_CACHE = sh(
            ["docker", "info", "--format", "{{.DockerRootDir}}"], timeout=20
        ).strip() or "/var/lib/docker"
    return _DOCKER_ROOT_CACHE


# ---------------------------------------------------------------------------
# DOCKER / BANCO
# ---------------------------------------------------------------------------

_UNITS = {
    "b": 1, "kb": 10**3, "mb": 10**6, "gb": 10**9, "tb": 10**12,
    "kib": 2**10, "mib": 2**20, "gib": 2**30, "tib": 2**40,
}


def parse_size(text: str) -> float:
    m = re.match(r"^\s*([\d.]+)\s*([a-zA-Z]+)\s*$", text or "")
    if not m:
        return 0.0
    return float(m.group(1)) * _UNITS.get(m.group(2).lower(), 1)


def parse_pct(text: str) -> float:
    try:
        return float((text or "").strip().rstrip("%"))
    except ValueError:
        return 0.0


def classify(name: str) -> tuple[str, str]:
    """(grupo, rol) -> grupo es 'zoneN' o 'infra-base'."""
    zm = ZONE_RE.match(name)
    group = zm.group(1) if zm else "infra-base"
    role = "otro"
    for pat, r in ROLE_PATTERNS:
        if pat.search(name):
            role = r
            break
    return group, role


def sample_docker() -> dict:
    """Estado + consumo por contenedor, agregado por zona y por rol."""
    stats_raw = sh(
        ["docker", "stats", "--no-stream", "--format",
         "{{.Name}};{{.CPUPerc}};{{.MemUsage}};{{.MemPerc}};{{.NetIO}};{{.BlockIO}};{{.PIDs}}"],
        timeout=90,
    )
    ps_raw = sh(
        ["docker", "ps", "-a", "--format", "{{.Names}};{{.State}};{{.Status}}"],
        timeout=30,
    )
    ids = sh(["docker", "ps", "-aq"], timeout=30).split()
    insp_raw = sh(
        ["docker", "inspect", "--format",
         "{{.Name}};{{.RestartCount}};{{.State.OOMKilled}};{{.State.ExitCode}};"
         "{{.HostConfig.Memory}};{{.HostConfig.NanoCpus}}"] + ids,
        timeout=60,
    ) if ids else ""

    state, insp = {}, {}
    for line in ps_raw.strip().splitlines():
        f = line.split(";")
        if len(f) >= 3:
            state[f[0]] = {"state": f[1], "status": f[2]}
    for line in insp_raw.strip().splitlines():
        f = line.split(";")
        if len(f) >= 6:
            insp[f[0].lstrip("/")] = {
                "restart_count": int(f[1] or 0),
                "oom_killed": f[2].strip().lower() == "true",
                "exit_code": int(f[3] or 0),
                "mem_limit_bytes": int(f[4] or 0),
                "nano_cpus": int(f[5] or 0),
            }

    containers = []
    for line in stats_raw.strip().splitlines():
        f = line.split(";")
        if len(f) < 7:
            continue
        name = f[0]
        used_s, _, limit_s = f[2].partition("/")
        net_rx, _, net_tx = f[4].partition("/")
        blk_r, _, blk_w = f[5].partition("/")
        group, role = classify(name)
        meta = insp.get(name, {})
        mem_used = parse_size(used_s)
        hard_limit = meta.get("mem_limit_bytes", 0)
        # MemPerc de docker stats es contra la RAM del host cuando no hay
        # limite; solo es interpretable como "presion propia" si hay limite.
        own_pct = round(mem_used / hard_limit * 100, 2) if hard_limit else None
        containers.append({
            "name": name,
            "group": group,
            "role": role,
            "cpu_pct": parse_pct(f[1]),
            "mem_bytes": mem_used,
            "mem_pct_host": parse_pct(f[3]),
            "mem_limit_bytes": hard_limit,
            "mem_pct_limite_propio": own_pct,
            "net_rx_bytes": parse_size(net_rx),
            "net_tx_bytes": parse_size(net_tx),
            "blk_read_bytes": parse_size(blk_r),
            "blk_write_bytes": parse_size(blk_w),
            "pids": int(f[6]) if f[6].isdigit() else 0,
            **{k: v for k, v in meta.items() if k in
               ("restart_count", "oom_killed", "exit_code", "nano_cpus")},
        })

    running = {c["name"] for c in containers}
    caidos = [
        {"name": n, **s, **insp.get(n, {})}
        for n, s in state.items() if n not in running
    ]

    def agg(pred):
        sel = [c for c in containers if pred(c)]
        return {
            "n": len(sel),
            "cpu_pct": round(sum(c["cpu_pct"] for c in sel), 2),
            "mem_bytes": int(sum(c["mem_bytes"] for c in sel)),
        }

    groups = {g: agg(lambda c, g=g: c["group"] == g)
              for g in sorted({c["group"] for c in containers})}
    roles = {r: agg(lambda c, r=r: c["role"] == r)
             for r in sorted({c["role"] for c in containers})}

    return {
        "n_total": len(state),
        "n_corriendo": len(containers),
        "caidos": caidos,
        "containers": containers,
        "por_grupo": groups,
        "por_rol": roles,
        "totales": agg(lambda c: True),
        "sin_limite_memoria": sorted(
            c["name"] for c in containers if not c["mem_limit_bytes"]
        ),
    }


# ---------------------------------------------------------------------------
# E-30 (2026-09-15) — MODO k3s
# ---------------------------------------------------------------------------
# Hasta hoy esta herramienta solo sabia leer `docker`: sobre el banco v2 daba
# CRIT por los 50 contenedores del v1 parados y no veia NINGUN pod. Es el control
# experimental que distingue saturacion del host de fallo inyectado, asi que un
# instrumento ciego al banco que se somete a campanas no controla nada.
#
# `sample_k8s()` devuelve la MISMA forma que `sample_docker()` — contenedores con
# consumo, limite, reinicios y OOM, agregados por grupo (namespace) y por rol
# (nodo) — para que `evaluar()` y `render_snapshot()` funcionen sin cambios.

NS_BANCO_RE = re.compile(r"^(arq-[a-z0-9]+|banco-base|chaos-mesh)$")


def _kube(args: list[str], timeout: int = 60) -> str:
    env_cfg = os.environ.get("KUBECONFIG") or "/etc/rancher/k3s/k3s.yaml"
    return sh(["kubectl", "--kubeconfig", env_cfg] + args, timeout=timeout)


def _q_mem(v: str | None) -> int:
    if not v:
        return 0
    m = re.match(r"^(\d+(?:\.\d+)?)([KMGT]i?)?$", v)
    if not m:
        return 0
    mult = {"Ki": 1024, "Mi": 1024**2, "Gi": 1024**3, "Ti": 1024**4,
            "K": 1000, "M": 1000**2, "G": 1000**3, "T": 1000**4, None: 1}[m.group(2)]
    return int(float(m.group(1)) * mult)


def _q_cpu_m(v: str | None) -> float:
    if not v:
        return 0.0
    return float(v[:-1]) if v.endswith("m") else float(v) * 1000


def _reciente(ts: str | None, segundos: int = 3600) -> bool:
    if not ts:
        return False
    try:
        t = time.mktime(time.strptime(ts, "%Y-%m-%dT%H:%M:%SZ")) - time.timezone
    except ValueError:
        return False
    return time.time() - t <= segundos


def hay_banco_k8s() -> bool:
    out = _kube(["get", "ns", "-o", "name"], timeout=20)
    return any(NS_BANCO_RE.match(l.split("/")[-1]) and l.split("/")[-1].startswith("arq-")
               for l in out.split())


def sample_k8s() -> dict:
    raw = _kube(["get", "pods", "-A", "-o", "json"], timeout=60)
    try:
        pods = json.loads(raw).get("items", []) if raw else []
    except json.JSONDecodeError:
        pods = []
    # kubectl top: millicores y MiB por CONTENEDOR (metrics-server).
    top = {}
    for line in _kube(["top", "pods", "-A", "--containers", "--no-headers"], timeout=60).splitlines():
        f = line.split()
        if len(f) >= 5:
            top[(f[0], f[1], f[2])] = (_q_cpu_m(f[3]), _q_mem(f[4]))

    containers, caidos, n_total = [], [], 0
    for p in pods:
        ns = p["metadata"]["namespace"]
        if not NS_BANCO_RE.match(ns):
            continue
        pod = p["metadata"]["name"]
        fase = p.get("status", {}).get("phase", "?")
        if fase == "Succeeded":          # Jobs terminados (cableado): no son caidas
            continue
        nodo = p["metadata"].get("labels", {}).get("nodo") or \
            p["metadata"].get("labels", {}).get("app") or pod.rsplit("-", 2)[0]
        est = {c["name"]: c for c in p.get("status", {}).get("containerStatuses", [])}
        for c in p["spec"]["containers"]:
            n_total += 1
            name = f"{ns}/{pod}/{c['name']}"
            st = est.get(c["name"], {})
            lim = _q_mem(c.get("resources", {}).get("limits", {}).get("memory"))
            cpu_m, mem = top.get((ns, pod, c["name"]), (0.0, 0))
            last = st.get("lastState", {}).get("terminated", {}) or {}
            running = "running" in st.get("state", {}) and fase == "Running"
            fila = {
                "name": name, "group": ns, "role": f"{nodo}/{c['name']}",
                # misma escala que `docker stats`: 100 % = un nucleo
                "cpu_pct": round(cpu_m / 10.0, 2),
                "mem_bytes": mem, "mem_pct_host": None,
                "mem_limit_bytes": lim,
                "mem_pct_limite_propio": round(mem / lim * 100, 2) if lim else None,
                "restart_count": int(st.get("restartCount", 0)),
                # Solo cuenta como OOM si el ultimo reinicio fue por OOMKilled
                # en la ULTIMA HORA: un OOM de hace dias no explica un hueco de
                # la ventana que se esta midiendo (se reporta como reinicio).
                "oom_killed": last.get("reason") == "OOMKilled" and _reciente(last.get("finishedAt")),
                "exit_code": last.get("exitCode", 0),
                "pids": 0,
            }
            if running:
                containers.append(fila)
            else:
                caidos.append({"name": name, "state": fase,
                               "status": next(iter(st.get("state", {}) or {"?": 0})),
                               **{k: fila[k] for k in ("restart_count", "oom_killed")}})

    def agg(pred):
        sel = [c for c in containers if pred(c)]
        return {"n": len(sel), "cpu_pct": round(sum(c["cpu_pct"] for c in sel), 2),
                "mem_bytes": int(sum(c["mem_bytes"] for c in sel))}

    return {
        "fuente": "k8s",
        "n_total": n_total,
        "n_corriendo": len(containers),
        "caidos": caidos,
        "containers": containers,
        "por_grupo": {g: agg(lambda c, g=g: c["group"] == g)
                      for g in sorted({c["group"] for c in containers})},
        "por_rol": {r: agg(lambda c, r=r: c["role"].split("/")[1] == r)
                    for r in sorted({c["role"].split("/")[1] for c in containers})},
        "totales": agg(lambda c: True),
        "sin_limite_memoria": sorted(c["name"] for c in containers if not c["mem_limit_bytes"]),
    }


# E-24. Procesos del host FUERA del banco con memoria relevante. Su actividad no
# aparece en ninguna traza, asi que durante una campana son un confusor.
COINQUILINO_MIN_BYTES = 300 * 1024 * 1024


def coinquilinos() -> list[dict]:
    out = []
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        cg = read_file(f"/proc/{pid}/cgroup")
        if "kubepods" in cg or not cg:
            continue
        st = read_file(f"/proc/{pid}/status")
        rss = re.search(r"VmRSS:\s+(\d+) kB", st)
        swp = re.search(r"VmSwap:\s+(\d+) kB", st)
        nombre = re.search(r"Name:\s+(\S+)", st)
        total = (int(rss.group(1)) if rss else 0) * 1024 + (int(swp.group(1)) if swp else 0) * 1024
        if nombre and total >= COINQUILINO_MIN_BYTES and nombre.group(1) not in (
                "k3s-server", "containerd", "dockerd", "k3s"):
            out.append({"pid": int(pid), "nombre": nombre.group(1),
                        "rss_bytes": (int(rss.group(1)) if rss else 0) * 1024,
                        "swap_bytes": (int(swp.group(1)) if swp else 0) * 1024})
    return sorted(out, key=lambda x: -(x["rss_bytes"] + x["swap_bytes"]))


def muestrear_banco(modo: str) -> dict:
    if modo == "k8s" or (modo == "auto" and shutil.which("kubectl") and hay_banco_k8s()):
        return sample_k8s()
    return sample_docker()


def sample_banco_deep() -> dict:
    """Sondas caras del pipeline (HDFS/Kafka/Redis). Solo en snapshot --deep."""
    out: dict = {}

    rep = sh(["docker", "exec", "namenode", "hdfs", "dfsadmin", "-report"], timeout=90)
    if rep:
        def grab(pat, cast=int, default=0):
            m = re.search(pat, rep)
            return cast(m.group(1)) if m else default
        cap = grab(r"Configured Capacity:\s+(\d+)")
        used = grab(r"DFS Used:\s+(\d+)")
        rem = grab(r"DFS Remaining:\s+(\d+)")
        out["hdfs"] = {
            "capacidad_configurada_bytes": cap,
            "usado_bytes": used,
            "restante_bytes": rem,
            "usado_pct": round(used / cap * 100, 4) if cap else 0.0,
            "datanodes_vivos": grab(r"Live datanodes \((\d+)\)"),
            "datanodes_muertos": grab(r"Dead datanodes \((\d+)\)"),
            "bloques_corruptos": grab(r"Blocks with corrupt replicas:\s+(\d+)"),
            "bloques_faltantes": grab(r"Missing blocks:\s+(\d+)"),
            "sub_replicados": grab(r"Under replicated blocks:\s+(\d+)"),
            "baja_redundancia_prioritarios": grab(
                r"Low redundancy blocks with highest priority to recover:\s+(\d+)"),
            # La capacidad "configurada" suma los 3 DataNodes, pero los 3 viven
            # sobre el MISMO disco fisico -> el limite real es el disco del host
            # dividido por el factor de replicacion.
            "nota": "capacidad_configurada = suma de DataNodes sobre un unico disco fisico",
        }

    du = sh(["docker", "exec", "namenode", "hdfs", "dfs", "-du", "-s",
             "/data/trazas_v5", "/checkpoints"], timeout=90)
    dirs = {}
    for line in du.strip().splitlines():
        f = line.split()
        if len(f) >= 3:
            dirs[f[-1]] = {"bytes": int(f[0]), "bytes_con_replicacion": int(f[1])}
    if dirs:
        out.setdefault("hdfs", {})["directorios"] = dirs

    kafka = {}
    for z in detect_zones():
        mb = sh(["docker", "exec", f"{z}-broker", "du", "-sm", "/var/lib/kafka/data"],
                timeout=60)
        if mb.strip():
            kafka[z] = {"log_dir_mb": int(mb.split()[0])}
    if kafka:
        out["kafka"] = kafka

    info = sh(["docker", "exec", "global-redis", "redis-cli", "info", "memory"], timeout=30)
    if info:
        r = {}
        for line in info.splitlines():
            k, _, v = line.partition(":")
            if k in ("used_memory", "maxmemory"):
                r[k + "_bytes"] = int(v.strip() or 0)
        streams = {}
        for z in detect_zones():
            n = sh(["docker", "exec", "global-redis", "redis-cli", "XLEN",
                    f"trazas:stream:{z}"], timeout=30).strip()
            if n.isdigit():
                streams[z] = int(n)
        r["streams_len"] = streams
        out["redis"] = r

    df = sh(["docker", "system", "df", "--format",
             "{{.Type}};{{.Size}};{{.Reclaimable}}"], timeout=60)
    if df:
        out["docker_disk"] = {
            f[0]: {"size_bytes": parse_size(f[1]),
                   "reclaimable_bytes": parse_size(f[2].split("(")[0])}
            for f in (l.split(";") for l in df.strip().splitlines()) if len(f) >= 3
        }
    return out


_ZONES_CACHE: list[str] | None = None


def detect_zones() -> list[str]:
    global _ZONES_CACHE
    if _ZONES_CACHE is None:
        names = sh(["docker", "ps", "--format", "{{.Names}}"], timeout=30).split()
        _ZONES_CACHE = sorted({m.group(1) for m in
                               (ZONE_RE.match(n) for n in names) if m})
    return _ZONES_CACHE


# ---------------------------------------------------------------------------
# VEREDICTOS — la parte que relaciona metricas del host con estado del banco
# ---------------------------------------------------------------------------

def _v(sev, code, msg, **ev):
    return {"sev": sev, "code": code, "msg": msg, "evidencia": ev}


def evaluar(snap: dict) -> list[dict]:
    h, d = snap.get("host", {}), snap.get("docker", {})
    b = snap.get("banco", {})
    out: list[dict] = []
    T = THRESHOLDS

    # --- memoria del host
    ap = h.get("mem", {}).get("available_pct", 100.0)
    if ap < T["mem_available_pct_crit"]:
        out.append(_v("CRIT", "mem-host",
                      f"RAM disponible {ap}% (< {T['mem_available_pct_crit']}%): el host "
                      "esta al borde; cualquier zona/carga adicional entra en swap o mata "
                      "contenedores", available_pct=ap))
    elif ap < T["mem_available_pct_warn"]:
        out.append(_v("WARN", "mem-host",
                      f"RAM disponible {ap}%: sin margen para una zona mas ni para "
                      "picos del generador de trafico", available_pct=ap))

    sw = h.get("swap", {})
    if sw.get("used_pct", 0) >= T["swap_used_pct_crit"]:
        out.append(_v("CRIT", "swap-ocupado",
                      f"Swap al {sw['used_pct']}%: el conjunto de trabajo del banco no "
                      "cabe en RAM", used_pct=sw["used_pct"]))
    elif sw.get("used_pct", 0) >= T["swap_used_pct_warn"]:
        out.append(_v("WARN", "swap-ocupado",
                      f"Swap al {sw['used_pct']}%: hubo presion de memoria (aunque ahora "
                      "no se este paginando activamente)", used_pct=sw["used_pct"]))
    paginas = sw.get("pswpin_delta", 0) + sw.get("pswpout_delta", 0)
    tasa = paginas / max(sw.get("interval_s", 1) or 1, 1e-6)
    if tasa >= T["swap_pages_per_s_crit"]:
        out.append(_v("CRIT", "swap-thrashing",
                      f"Paginado ACTIVO a {tasa:.0f} paginas/s "
                      f"(~{fmt_bytes(tasa * 4096)}/s): las latencias medidas por el banco "
                      "en esta ventana estan contaminadas por el host, no por el escenario "
                      "simulado; la ventana no es utilizable",
                      pswpin=sw["pswpin_delta"], pswpout=sw["pswpout_delta"],
                      paginas_por_s=round(tasa, 1)))
    elif tasa >= T["swap_pages_per_s_warn"]:
        out.append(_v("WARN", "swap-activo",
                      f"Paginado activo leve: {paginas} paginas en "
                      f"{sw.get('interval_s')}s ({tasa:.0f}/s, "
                      f"~{fmt_bytes(tasa * 4096)}/s). No es thrashing, pero confirma que el "
                      "conjunto de trabajo excede la RAM y hay fallos de pagina mayores "
                      "durante la operacion normal",
                      pswpin=sw["pswpin_delta"], pswpout=sw["pswpout_delta"],
                      paginas_por_s=round(tasa, 1)))

    # --- CPU
    cpu = h.get("cpu_pct", 0.0)
    if cpu >= T["cpu_pct_crit"]:
        out.append(_v("CRIT", "cpu-host", f"CPU del host al {cpu}%", cpu_pct=cpu))
    elif cpu >= T["cpu_pct_warn"]:
        out.append(_v("WARN", "cpu-host", f"CPU del host al {cpu}%", cpu_pct=cpu))
    lpc = h.get("loadavg", {}).get("por_cpu_1m", 0.0)
    if lpc >= T["loadavg_per_cpu_crit"]:
        out.append(_v("CRIT", "load", f"Load average por CPU = {lpc} (cola de ejecucion "
                                      "sostenida)", load_por_cpu=lpc))
    elif lpc >= T["loadavg_per_cpu_warn"]:
        out.append(_v("WARN", "load", f"Load average por CPU = {lpc}", load_por_cpu=lpc))

    # --- PSI: senal temprana, antes de que CPU%/RAM% se vean mal
    for res, label in (("cpu", "CPU"), ("memory", "memoria"), ("io", "E/S")):
        psi = h.get("psi", {}).get(res, {})
        some = psi.get("some", {}).get("avg60", 0.0)
        full = psi.get("full", {}).get("avg60", 0.0)
        if some >= T["psi_some_avg60_crit"]:
            out.append(_v("CRIT", f"psi-{res}",
                          f"PSI {label}: {some}% del ultimo minuto con tareas estancadas "
                          "esperando este recurso", psi_some_avg60=some))
        elif some >= T["psi_some_avg60_warn"]:
            out.append(_v("WARN", f"psi-{res}",
                          f"PSI {label}: {some}% del ultimo minuto con tareas estancadas",
                          psi_some_avg60=some))
        if full >= T["psi_full_avg60_warn"]:
            out.append(_v("CRIT", f"psi-{res}-full",
                          f"PSI {label} (full): {full}% del ultimo minuto con TODO el host "
                          "detenido por este recurso", psi_full_avg60=full))

    # --- disco
    for disk in h.get("disk", []):
        up = disk["used_pct"]
        if up >= T["disk_used_pct_crit"]:
            out.append(_v("CRIT", "disco", f"{disk['path']} al {up}% de uso", **disk))
        elif up >= T["disk_used_pct_warn"]:
            out.append(_v("WARN", "disco", f"{disk['path']} al {up}% de uso", **disk))

    # --- contenedores contra su propio limite (el que muere primero)
    for c in d.get("containers", []):
        p = c.get("mem_pct_limite_propio")
        if p is None:
            continue
        if p >= T["container_mem_pct_crit"]:
            out.append(_v("CRIT", "contenedor-mem",
                          f"{c['name']} al {p}% de SU limite "
                          f"({fmt_bytes(c['mem_limit_bytes'])}): candidato a OOM kill; si "
                          "muere, se corta la ingesta de su zona",
                          contenedor=c["name"], rol=c["role"], pct_limite=p))
        elif p >= T["container_mem_pct_warn"]:
            out.append(_v("WARN", "contenedor-mem",
                          f"{c['name']} al {p}% de su limite "
                          f"({fmt_bytes(c['mem_limit_bytes'])})",
                          contenedor=c["name"], rol=c["role"], pct_limite=p))

    # --- reinicios / OOM: correlacion directa host <-> banco
    for c in d.get("containers", []):
        if c.get("oom_killed"):
            out.append(_v("CRIT", "oom-kill",
                          f"{c['name']} fue matado por OOM: cualquier hueco en las trazas "
                          "de esta ventana es del host, no del escenario",
                          contenedor=c["name"]))
        elif c.get("restart_count", 0) > 0:
            out.append(_v("WARN", "reinicios",
                          f"{c['name']} acumula {c['restart_count']} reinicios",
                          contenedor=c["name"], reinicios=c["restart_count"]))
    # Contenedores caidos. Un banco apagado a proposito (nada corriendo) no es
    # un incidente: se reporta como un solo hecho, no como N fallos. Con parte
    # del banco arriba, cada caida si es una anomalia — pero se acota el ruido.
    caidos = d.get("caidos", [])
    if caidos and d.get("n_corriendo", 0) == 0:
        out.append(_v("OK", "banco-apagado",
                      f"Banco apagado: {len(caidos)} contenedores detenidos, ninguno "
                      "corriendo. Los datos y volumenes siguen presentes (stop, no destroy)",
                      detenidos=len(caidos)))
    else:
        for c in caidos[:8]:
            out.append(_v("CRIT", "contenedor-caido",
                          f"{c['name']} no esta corriendo ({c.get('status','?')})",
                          contenedor=c["name"]))
        if len(caidos) > 8:
            out.append(_v("CRIT", "contenedor-caido",
                          f"...y {len(caidos) - 8} contenedores mas detenidos",
                          detenidos=len(caidos)))

    # --- HDFS
    hd = b.get("hdfs", {})
    if hd:
        if hd.get("bloques_faltantes", 0) or hd.get("bloques_corruptos", 0):
            out.append(_v("CRIT", "hdfs-integridad",
                          f"HDFS: {hd.get('bloques_faltantes',0)} bloques faltantes, "
                          f"{hd.get('bloques_corruptos',0)} corruptos",
                          **{k: hd[k] for k in ("bloques_faltantes", "bloques_corruptos")
                             if k in hd}))
        if hd.get("baja_redundancia_prioritarios", 0):
            out.append(_v("WARN", "hdfs-replicacion",
                          f"HDFS: {hd['baja_redundancia_prioritarios']} bloques de baja "
                          "redundancia pendientes de recuperar (replicacion 3 sobre un "
                          "unico disco fisico)",
                          bloques=hd["baja_redundancia_prioritarios"]))
        if hd.get("datanodes_muertos", 0):
            out.append(_v("CRIT", "hdfs-datanodes",
                          f"HDFS: {hd['datanodes_muertos']} DataNodes muertos",
                          muertos=hd["datanodes_muertos"]))

    for c in snap.get("coinquilinos", [])[:5]:
        out.append(_v("WARN", "coinquilino",
                      f"{c['nombre']} (pid {c['pid']}) fuera del banco ocupa "
                      f"{fmt_bytes(c['rss_bytes'])} RAM + {fmt_bytes(c['swap_bytes'])} swap: "
                      "su actividad no esta en ninguna traza (E-24)", **c))

    if not out:
        out.append(_v("OK", "sin-hallazgos",
                      "Ningun umbral superado: el host no esta condicionando el "
                      "comportamiento del banco en este instante"))
    return out


# ---------------------------------------------------------------------------
# SALIDA
# ---------------------------------------------------------------------------

def fmt_bytes(n: float | int | None) -> str:
    if not n:
        return "0B"
    n = float(n)
    for u in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(n) < 1024 or u == "TiB":
            return f"{n:.1f}{u}" if u != "B" else f"{int(n)}B"
        n /= 1024
    return f"{n:.1f}TiB"


SEV_MARK = {"CRIT": "[CRIT]", "WARN": "[WARN]", "OK": "[ OK ]"}


def render_snapshot(snap: dict) -> str:
    h, d, b = snap["host"], snap["docker"], snap.get("banco", {})
    L = []
    L.append(f"=== banco-metrics · {snap['ts']} ===")
    if snap.get("label"):
        L.append(f"etiqueta: {snap['label']}")
    L.append("")

    L.append("--- HOST ---")
    L.append(f"CPU      {h['cpu_pct']:>6.1f}%  ({h['ncpu']} vCPU, "
             f"{h['cpu_cores_saturados']} nucleos >=90%)  "
             f"load {h['loadavg']['1m']}/{h['loadavg']['5m']}/{h['loadavg']['15m']} "
             f"({h['loadavg']['por_cpu_1m']} por CPU)")
    m = h["mem"]
    L.append(f"RAM      {fmt_bytes(m['used_bytes'])} usados de {fmt_bytes(m['total_bytes'])}"
             f"  ·  disponible {fmt_bytes(m['available_bytes'])} ({m['available_pct']}%)"
             f"  ·  cache {fmt_bytes(m['cached_bytes'])}")
    s = h["swap"]
    L.append(f"Swap     {fmt_bytes(s['used_bytes'])} de {fmt_bytes(s['total_bytes'])} "
             f"({s['used_pct']}%)  ·  paginado en la muestra: "
             f"in={s['pswpin_delta']} out={s['pswpout_delta']} majflt={s['pgmajfault_delta']}")
    for r in ("cpu", "memory", "io"):
        p = h["psi"].get(r, {})
        L.append(f"PSI {r:<7}some avg10={p.get('some',{}).get('avg10',0)} "
                 f"avg60={p.get('some',{}).get('avg60',0)}  |  "
                 f"full avg60={p.get('full',{}).get('avg60',0)}")
    for disk in h["disk"]:
        L.append(f"Disco    {disk['path']:<18} {fmt_bytes(disk['used_bytes'])} / "
                 f"{fmt_bytes(disk['total_bytes'])} ({disk['used_pct']}%)  ·  "
                 f"libre {fmt_bytes(disk['avail_bytes'])}")
    g = h["gpu"]
    L.append(f"GPU      {'ausente — ' + g['reason'] if not g['present'] else ''}")
    if g["present"]:
        for gpu in g["gpus"]:
            L.append(f"         {gpu['name']}: {gpu['mem_used_mib']:.0f}/"
                     f"{gpu['mem_total_mib']:.0f} MiB, util {gpu['util_pct']}%, "
                     f"{gpu['temp_c']}C")
    L.append("")

    L.append(f"--- BANCO [{d.get('fuente', 'docker')}] ({d['n_corriendo']}/{d['n_total']} contenedores corriendo) ---")
    L.append(f"{'grupo':<14}{'n':>4}{'CPU%':>9}{'RAM':>12}")
    for gname, gv in d["por_grupo"].items():
        L.append(f"{gname:<14}{gv['n']:>4}{gv['cpu_pct']:>9.1f}{fmt_bytes(gv['mem_bytes']):>12}")
    t = d["totales"]
    L.append(f"{'TOTAL':<14}{t['n']:>4}{t['cpu_pct']:>9.1f}{fmt_bytes(t['mem_bytes']):>12}")
    L.append("")
    L.append(f"{'rol':<20}{'n':>4}{'CPU%':>9}{'RAM':>12}")
    for rname, rv in sorted(d["por_rol"].items(), key=lambda kv: -kv[1]["mem_bytes"]):
        L.append(f"{rname:<20}{rv['n']:>4}{rv['cpu_pct']:>9.1f}{fmt_bytes(rv['mem_bytes']):>12}")
    L.append("")

    top = sorted(d["containers"], key=lambda c: -c["mem_bytes"])[:8]
    L.append("Top 8 por RAM:")
    for c in top:
        lim = (f" ({c['mem_pct_limite_propio']}% de su limite "
               f"{fmt_bytes(c['mem_limit_bytes'])})" if c["mem_limit_bytes"] else
               " (sin limite)")
        L.append(f"  {c['name']:<28}{fmt_bytes(c['mem_bytes']):>10}"
                 f"  cpu {c['cpu_pct']:>5.1f}%{lim}")
    L.append("")

    if b:
        L.append("--- PIPELINE ---")
        hd = b.get("hdfs", {})
        if hd:
            L.append(f"HDFS     usado {fmt_bytes(hd.get('usado_bytes'))} de "
                     f"{fmt_bytes(hd.get('capacidad_configurada_bytes'))} configurados "
                     f"({hd.get('usado_pct')}%)  ·  DataNodes vivos "
                     f"{hd.get('datanodes_vivos')} / muertos {hd.get('datanodes_muertos')}")
            L.append(f"         bloques: faltantes {hd.get('bloques_faltantes')}, "
                     f"corruptos {hd.get('bloques_corruptos')}, baja redundancia "
                     f"{hd.get('baja_redundancia_prioritarios')}")
            for path, v in hd.get("directorios", {}).items():
                L.append(f"         {path:<24}{fmt_bytes(v['bytes']):>10} "
                         f"(con replicacion {fmt_bytes(v['bytes_con_replicacion'])})")
        if b.get("kafka"):
            L.append("Kafka    " + "  ".join(
                f"{z}={v['log_dir_mb']}MB" for z, v in b["kafka"].items()))
        if b.get("redis"):
            r = b["redis"]
            L.append(f"Redis    {fmt_bytes(r.get('used_memory_bytes'))} de "
                     f"{fmt_bytes(r.get('maxmemory_bytes'))}  ·  streams " +
                     ", ".join(f"{z}={n}" for z, n in r.get("streams_len", {}).items()))
        if b.get("docker_disk"):
            L.append("Docker   " + "  ".join(
                f"{k}={fmt_bytes(v['size_bytes'])}" for k, v in b["docker_disk"].items()))
        L.append("")

    L.append("--- VEREDICTOS ---")
    for v in snap["veredictos"]:
        L.append(f"{SEV_MARK[v['sev']]} {v['msg']}")
    return "\n".join(L)


# ---------------------------------------------------------------------------
# COMANDOS
# ---------------------------------------------------------------------------

def cmd_snapshot(args) -> int:
    snap = {
        "ts": now_iso(),
        "tipo": "snapshot",
        "label": args.label,
        "host": sample_host(interval=args.cpu_interval),
        "docker": muestrear_banco(args.modo),
        "coinquilinos": coinquilinos(),
    }
    if args.deep and snap["docker"].get("fuente") != "k8s":
        snap["banco"] = sample_banco_deep()
    snap["veredictos"] = evaluar(snap)

    if args.out:
        with open(args.out, "w") as fh:
            json.dump(snap, fh, indent=2, ensure_ascii=False)
    print(json.dumps(snap, indent=2, ensure_ascii=False) if args.json
          else render_snapshot(snap))
    return 2 if any(v["sev"] == "CRIT" for v in snap["veredictos"]) else 0


def cmd_watch(args) -> int:
    """Muestreo periodico a JSONL. Ligero: sin sondas profundas salvo al
    inicio y al final, para no perturbar lo que se esta midiendo."""
    t_end = time.time() + args.duration
    n = 0
    with open(args.out, "w") as fh:
        while True:
            first, last = n == 0, time.time() + args.interval > t_end
            snap = {
                "ts": now_iso(),
                "tipo": "muestra",
                "label": args.label,
                "n": n,
                "host": sample_host(interval=args.cpu_interval),
                "docker": muestrear_banco(args.modo),
                "coinquilinos": coinquilinos(),
            }
            if args.deep and (first or last) and snap["docker"].get("fuente") != "k8s":
                snap["banco"] = sample_banco_deep()
            snap["veredictos"] = evaluar(snap)
            fh.write(json.dumps(snap, ensure_ascii=False) + "\n")
            fh.flush()
            crit = [v for v in snap["veredictos"] if v["sev"] == "CRIT"]
            print(f"[{snap['ts']}] #{n} cpu={snap['host']['cpu_pct']}% "
                  f"ram_disp={snap['host']['mem']['available_pct']}% "
                  f"swap={snap['host']['swap']['used_pct']}% "
                  f"cont={snap['docker']['n_corriendo']}/{snap['docker']['n_total']}"
                  + (f"  CRIT: {crit[0]['code']}" if crit else ""), flush=True)
            n += 1
            if time.time() + args.interval > t_end:
                break
            time.sleep(args.interval)
    print(f"\n{n} muestras -> {args.out}\nAhora: banco_metrics.py report {args.out}")
    return 0


def _stat(vals: list[float]) -> dict:
    if not vals:
        return {"min": 0, "p50": 0, "p95": 0, "max": 0}
    sv = sorted(vals)
    idx = min(len(sv) - 1, int(round(0.95 * (len(sv) - 1))))
    return {
        "min": round(sv[0], 2),
        "p50": round(statistics.median(sv), 2),
        "p95": round(sv[idx], 2),
        "max": round(sv[-1], 2),
    }


def cmd_report(args) -> int:
    samples = []
    with open(args.jsonl) as fh:
        for line in fh:
            line = line.strip()
            if line:
                samples.append(json.loads(line))
    if not samples:
        print("Archivo sin muestras.", file=sys.stderr)
        return 1

    first, last = samples[0], samples[-1]
    series = {
        "cpu_pct": [s["host"]["cpu_pct"] for s in samples],
        "ram_disponible_pct": [s["host"]["mem"]["available_pct"] for s in samples],
        "swap_usado_pct": [s["host"]["swap"]["used_pct"] for s in samples],
        "load_por_cpu": [s["host"]["loadavg"]["por_cpu_1m"] for s in samples],
        "psi_cpu_some_avg10": [s["host"]["psi"]["cpu"]["some"]["avg10"] for s in samples],
        "psi_mem_some_avg10": [s["host"]["psi"]["memory"]["some"]["avg10"] for s in samples],
        "psi_io_some_avg10": [s["host"]["psi"]["io"]["some"]["avg10"] for s in samples],
        "contenedores_corriendo": [float(s["docker"]["n_corriendo"]) for s in samples],
    }
    resumen = {k: _stat(v) for k, v in series.items()}

    # Consumo acumulado por contenedor a lo largo de la ventana.
    per_c: dict[str, dict] = {}
    for s in samples:
        for c in s["docker"]["containers"]:
            e = per_c.setdefault(c["name"], {
                "group": c["group"], "role": c["role"], "cpu": [], "mem": [],
                "limite": c["mem_limit_bytes"], "pct_limite": [],
            })
            e["cpu"].append(c["cpu_pct"])
            e["mem"].append(c["mem_bytes"])
            if c.get("mem_pct_limite_propio") is not None:
                e["pct_limite"].append(c["mem_pct_limite_propio"])

    top_cpu = sorted(per_c.items(), key=lambda kv: -statistics.mean(kv[1]["cpu"]))[:10]
    top_mem = sorted(per_c.items(), key=lambda kv: -max(kv[1]["mem"]))[:10]
    en_riesgo = sorted(
        ((n, max(e["pct_limite"])) for n, e in per_c.items() if e["pct_limite"]),
        key=lambda kv: -kv[1],
    )[:10]

    # Eventos por codigo. Los veredictos se RECALCULAN sobre los datos crudos en
    # vez de leer los que quedaron guardados: asi un recalibrado de THRESHOLDS
    # se aplica retroactivamente a corridas ya capturadas.
    eventos: dict[str, dict] = {}
    avisos: dict[str, dict] = {}
    for s in samples:
        for v in evaluar(s):
            if v["sev"] == "OK":
                continue
            destino = eventos if v["sev"] == "CRIT" else avisos
            e = destino.setdefault(v["code"], {"n": 0, "primero": s["ts"],
                                               "ultimo": s["ts"], "msg": v["msg"]})
            e["n"] += 1
            e["ultimo"] = s["ts"]

    # Crecimiento de almacenamiento -> proyeccion (si hubo sondas profundas).
    crecimiento = None
    if "banco" in first and "banco" in last and first is not last:
        hu0 = first["banco"].get("hdfs", {}).get("usado_bytes")
        hu1 = last["banco"].get("hdfs", {}).get("usado_bytes")
        t0 = datetime.fromisoformat(first["ts"])
        t1 = datetime.fromisoformat(last["ts"])
        secs = max((t1 - t0).total_seconds(), 1)
        if hu0 is not None and hu1 is not None:
            per_day = (hu1 - hu0) / secs * 86400
            disco = last["host"]["disk"][0]
            crecimiento = {
                "ventana_s": round(secs),
                "hdfs_delta_bytes": hu1 - hu0,
                "hdfs_bytes_por_dia": round(per_day),
                "dias_hasta_llenar_disco": (round(disco["avail_bytes"] / per_day, 1)
                                            if per_day > 0 else None),
            }

    rep = {
        "archivo": args.jsonl,
        "label": first.get("label"),
        "muestras": len(samples),
        "desde": first["ts"],
        "hasta": last["ts"],
        "resumen_host": resumen,
        "top_cpu": [{"name": n, "cpu_medio_pct": round(statistics.mean(e["cpu"]), 2),
                     "cpu_max_pct": round(max(e["cpu"]), 2), "grupo": e["group"],
                     "rol": e["role"]} for n, e in top_cpu],
        "top_mem": [{"name": n, "mem_max_bytes": max(e["mem"]),
                     "mem_max": fmt_bytes(max(e["mem"])), "grupo": e["group"],
                     "rol": e["role"]} for n, e in top_mem],
        "cerca_de_su_limite": [{"name": n, "pct_limite_max": p} for n, p in en_riesgo],
        "eventos_criticos": eventos,
        "avisos": avisos,
        "crecimiento_almacenamiento": crecimiento,
    }

    if args.json:
        print(json.dumps(rep, indent=2, ensure_ascii=False))
    else:
        print(render_report(rep))
    if args.md:
        with open(args.md, "w") as fh:
            fh.write(render_report_md(rep))
        print(f"\nMarkdown -> {args.md}", file=sys.stderr)
    return 0


def render_report(rep: dict) -> str:
    L = [f"=== reporte banco-metrics · {rep['muestras']} muestras "
         f"({rep['desde']} → {rep['hasta']}) ===",
         f"etiqueta: {rep.get('label') or '(sin etiqueta)'}", ""]
    L.append(f"{'metrica':<26}{'min':>9}{'p50':>9}{'p95':>9}{'max':>9}")
    for k, v in rep["resumen_host"].items():
        L.append(f"{k:<26}{v['min']:>9}{v['p50']:>9}{v['p95']:>9}{v['max']:>9}")
    L.append("")
    L.append("Top CPU (medio / pico):")
    for c in rep["top_cpu"]:
        L.append(f"  {c['name']:<28}{c['cpu_medio_pct']:>7.1f}% /{c['cpu_max_pct']:>7.1f}%"
                 f"   [{c['rol']}]")
    L.append("")
    L.append("Top RAM (pico):")
    for c in rep["top_mem"]:
        L.append(f"  {c['name']:<28}{c['mem_max']:>10}   [{c['rol']}]")
    if rep["cerca_de_su_limite"]:
        L.append("")
        L.append("Cerca de su propio limite de memoria (pico %):")
        for c in rep["cerca_de_su_limite"]:
            L.append(f"  {c['name']:<28}{c['pct_limite_max']:>7.1f}%")
    L.append("")
    if rep["eventos_criticos"]:
        L.append("Eventos criticos durante la ventana:")
        for code, e in rep["eventos_criticos"].items():
            L.append(f"  [{code}] x{e['n']}  ({e['primero']} → {e['ultimo']})")
            L.append(f"      {e['msg']}")
    else:
        L.append("Eventos criticos: ninguno.")
    if rep.get("avisos"):
        L.append("")
        L.append("Avisos:")
        for code, e in rep["avisos"].items():
            L.append(f"  [{code}] x{e['n']}  ({e['primero']} → {e['ultimo']})")
    if rep["crecimiento_almacenamiento"]:
        g = rep["crecimiento_almacenamiento"]
        L.append("")
        L.append(f"Almacenamiento: HDFS crecio {fmt_bytes(g['hdfs_delta_bytes'])} en "
                 f"{g['ventana_s']}s → {fmt_bytes(g['hdfs_bytes_por_dia'])}/dia"
                 + (f"; disco lleno en ~{g['dias_hasta_llenar_disco']} dias a este ritmo"
                    if g["dias_hasta_llenar_disco"] else ""))
    return "\n".join(L)


def render_report_md(rep: dict) -> str:
    L = [f"# Reporte de recursos — {rep.get('label') or 'sin etiqueta'}", "",
         f"**Muestras:** {rep['muestras']} · **Ventana:** {rep['desde']} → {rep['hasta']}",
         "", "## Host", "",
         "| Métrica | min | p50 | p95 | max |", "|---|---|---|---|---|"]
    for k, v in rep["resumen_host"].items():
        L.append(f"| `{k}` | {v['min']} | {v['p50']} | {v['p95']} | {v['max']} |")
    L += ["", "## Top consumidores", "",
          "| Contenedor | Rol | CPU medio | CPU pico |", "|---|---|---|---|"]
    for c in rep["top_cpu"]:
        L.append(f"| `{c['name']}` | {c['rol']} | {c['cpu_medio_pct']}% | {c['cpu_max_pct']}% |")
    L += ["", "| Contenedor | Rol | RAM pico |", "|---|---|---|"]
    for c in rep["top_mem"]:
        L.append(f"| `{c['name']}` | {c['rol']} | {c['mem_max']} |")
    if rep["cerca_de_su_limite"]:
        L += ["", "### Contenedores cerca de su propio límite", "",
              "| Contenedor | % de su límite (pico) |", "|---|---|"]
        for c in rep["cerca_de_su_limite"]:
            L.append(f"| `{c['name']}` | {c['pct_limite_max']}% |")
    L += ["", "## Eventos críticos", ""]
    if rep["eventos_criticos"]:
        for code, e in rep["eventos_criticos"].items():
            L.append(f"- **`{code}`** ×{e['n']} ({e['primero']} → {e['ultimo']}): {e['msg']}")
    else:
        L.append("Ninguno.")
    if rep.get("avisos"):
        L += ["", "## Avisos", ""]
        for code, e in rep["avisos"].items():
            L.append(f"- **`{code}`** ×{e['n']} ({e['primero']} → {e['ultimo']}): {e['msg']}")
    if rep["crecimiento_almacenamiento"]:
        g = rep["crecimiento_almacenamiento"]
        L += ["", "## Almacenamiento", "",
              f"- HDFS creció {fmt_bytes(g['hdfs_delta_bytes'])} en {g['ventana_s']}s "
              f"→ **{fmt_bytes(g['hdfs_bytes_por_dia'])}/día**",
              f"- Días hasta llenar el disco a ese ritmo: "
              f"**{g['dias_hasta_llenar_disco'] or 'n/d'}**"]
    L += ["", "---", f"*Generado por `tools/banco-metrics` desde `{rep['archivo']}`*"]
    return "\n".join(L)


def cmd_budget(args) -> int:
    """Presupuesto de recursos: cuanto cuesta el banco, cuanto cuesta una zona,
    y cuanto margen queda. Es el insumo directo para dimensionar el clster de
    Kubernetes (Fase 3 §3.0) y para decidir cuantas zonas son viables."""
    host = sample_host(interval=0.3)
    d = sample_docker()

    zonas = sorted(g for g in d["por_grupo"] if g.startswith("zone"))
    zg = [d["por_grupo"][z] for z in zonas]
    mem_por_zona = statistics.mean([z["mem_bytes"] for z in zg]) if zg else 0
    cpu_por_zona = statistics.mean([z["cpu_pct"] for z in zg]) if zg else 0
    infra = d["por_grupo"].get("infra-base", {"mem_bytes": 0, "cpu_pct": 0, "n": 0})

    total_ram = host["mem"]["total_bytes"]
    disp = host["mem"]["available_bytes"]
    zonas_extra = int(disp // mem_por_zona) if mem_por_zona else 0
    ncpu = host["ncpu"]

    limites = sum(c["mem_limit_bytes"] for c in d["containers"] if c["mem_limit_bytes"])
    sin_lim = d["sin_limite_memoria"]

    rep = {
        "ts": now_iso(),
        "host": {"ncpu": ncpu, "ram_total": fmt_bytes(total_ram),
                 "ram_disponible": fmt_bytes(disp),
                 "ram_disponible_pct": host["mem"]["available_pct"],
                 "swap_usado": fmt_bytes(host["swap"]["used_bytes"])},
        "zonas_desplegadas": zonas,
        "costo_infra_base": {"n_contenedores": infra["n"],
                             "ram": fmt_bytes(infra["mem_bytes"]),
                             "cpu_pct_hostwide": infra["cpu_pct"]},
        "costo_por_zona_promedio": {
            "n_contenedores": zg[0]["n"] if zg else 0,
            "ram": fmt_bytes(mem_por_zona),
            "ram_bytes": int(mem_por_zona),
            "cpu_pct_hostwide": round(cpu_por_zona, 2),
        },
        "margen": {
            "zonas_adicionales_por_ram": zonas_extra,
            "nota_cpu": f"CPU total del banco ahora: {d['totales']['cpu_pct']}% "
                        f"de {ncpu*100}% disponibles ({ncpu} vCPU)",
        },
        "limites_declarados": {
            "suma_limites_memoria": fmt_bytes(limites),
            "contenedores_con_limite": len(d["containers"]) - len(sin_lim),
            "contenedores_sin_limite": len(sin_lim),
            "nota_kubernetes": "Kubernetes exige requests/limits por pod; los "
                               f"{len(sin_lim)} contenedores sin limite necesitan un "
                               "valor derivado de su consumo medido antes de migrar "
                               "(Fase 3 §3.0)",
        },
        "sin_limite": sin_lim,
    }

    if args.json:
        print(json.dumps(rep, indent=2, ensure_ascii=False))
        return 0

    L = [f"=== presupuesto de recursos · {rep['ts']} ===", "",
         f"Host: {ncpu} vCPU · RAM {rep['host']['ram_total']} "
         f"(disponible {rep['host']['ram_disponible']} = "
         f"{rep['host']['ram_disponible_pct']}%) · swap usado "
         f"{rep['host']['swap_usado']}", "",
         f"Infra base ({infra['n']} contenedores): {fmt_bytes(infra['mem_bytes'])} RAM, "
         f"{infra['cpu_pct']}% CPU", ""]
    L.append(f"{'zona':<12}{'n':>4}{'CPU%':>9}{'RAM':>12}")
    for z in zonas:
        v = d["por_grupo"][z]
        L.append(f"{z:<12}{v['n']:>4}{v['cpu_pct']:>9.1f}{fmt_bytes(v['mem_bytes']):>12}")
    L += ["",
          f"Costo medio de UNA zona: {fmt_bytes(mem_por_zona)} RAM, "
          f"{cpu_por_zona:.1f}% CPU, {zg[0]['n'] if zg else 0} contenedores",
          f"Zonas adicionales que caben en la RAM disponible: {zonas_extra}",
          f"{rep['margen']['nota_cpu']}", "",
          f"Limites de memoria declarados: {len(d['containers'])-len(sin_lim)} de "
          f"{len(d['containers'])} contenedores (suma {fmt_bytes(limites)})",
          f"Sin limite declarado: {len(sin_lim)} contenedores — "
          f"{rep['limites_declarados']['nota_kubernetes']}"]
    print("\n".join(L))
    return 0


DDL_SALUD = """
CREATE TABLE IF NOT EXISTS banco.salud
(
  ts        DateTime64(3),
  severidad LowCardinality(String),
  veredicto LowCardinality(String),
  mensaje   String,
  evidencia String
)
ENGINE = MergeTree ORDER BY ts
TTL toDateTime(ts) + INTERVAL 400 DAY
"""


def cmd_salud(args) -> int:
    """T-205 — persiste el estado del host para poder juzgar ventanas DESPUES.

    POR QUE EXISTE. `evaluar()` ya emitia estos veredictos, pero solo a pantalla.
    Un veredicto que no se guarda no sirve para la regla de validez: cuando se
    construye un dataset, dias despues de la captura, no hay forma de saber si
    una ventana coincidio con `oom-kill` o con `swap-thrashing`. Y una ventana
    capturada mientras el host se asfixiaba NO es una observacion del fenomeno:
    es una observacion del host, indistinguible de un fallo inyectado. Esa
    confusion es exactamente la que T-205 existe para impedir.

    REGLA (Fase 2, T-205):
      descartar o repetir  -> swap-thrashing | oom-kill | contenedor-caido
      registrar como condicion -> swap-activo | contenedor-mem
    """
    snap = muestrear_banco(getattr(args, "modo", "auto"))
    snap["veredictos"] = evaluar(snap)
    # Estrangulamiento CFS por nodo. Medido el 2026-10-05: los dos cuellos
    # pasaban el 62 % de los periodos estrangulados EN REGIMEN NORMAL, y eso no
    # aparecia en ninguna parte. Es covariable de primer orden: con el nodo ya al
    # tope de su cuota, un fallo de CPU inyectado casi no lo empeora, y la
    # latencia que se mide es la de la cuota, no la de la funcion de servicio.
    for v in _throttling():
        snap["veredictos"].append(v)
    filas = []
    for v in snap["veredictos"]:
        filas.append(json.dumps({
            "ts": _iso_ms(), "severidad": v["sev"], "veredicto": v["code"],
            "mensaje": v["msg"][:500],
            "evidencia": json.dumps(v.get("evidencia", {}), ensure_ascii=False)[:1000],
        }, ensure_ascii=False))
    if not filas:
        # Sin veredictos el host esta sano, y eso TAMBIEN hay que registrarlo:
        # la ausencia de fila no se puede distinguir de "nadie midio".
        filas.append(json.dumps({"ts": _iso_ms(), "severidad": "OK",
                                 "veredicto": "sano", "mensaje": "sin veredictos",
                                 "evidencia": "{}"}))
    _ch(DDL_SALUD)
    _ch("INSERT INTO banco.salud FORMAT JSONEachRow", "\n".join(filas) + "\n")
    if getattr(args, "json", False):
        print(json.dumps(snap["veredictos"], ensure_ascii=False, indent=1))
    else:
        print("banco.salud: %d veredicto(s) registrado(s)" % len(filas))
        for v in snap["veredictos"]:
            print("  [%s] %s — %s" % (v["sev"], v["code"], v["msg"][:90]))
    return 2 if any(v["sev"] == "CRIT" for v in snap["veredictos"]) else 0


def _throttling():
    """Lee cpu.stat del cgroup de cada contenedor `core` del banco."""
    import subprocess
    env = dict(os.environ); env.setdefault("KUBECONFIG", "/etc/rancher/k3s/k3s.yaml")
    out = []
    try:
        ns = subprocess.run(["kubectl", "get", "ns", "-o",
                             "jsonpath={range .items[*]}{.metadata.name}{\"\\n\"}{end}"],
                            capture_output=True, text=True, timeout=30, env=env).stdout.split()
    except Exception:
        return out
    for n in [x for x in ns if x.startswith("arq-")]:
        deps = subprocess.run(["kubectl", "-n", n, "get", "deploy", "-o",
                               "jsonpath={range .items[*]}{.metadata.name}{\"\\n\"}{end}"],
                              capture_output=True, text=True, timeout=30, env=env).stdout.split()
        for d in deps:
            r = subprocess.run(["kubectl", "-n", n, "exec", "deploy/" + d, "-c", "core", "--",
                                "cat", "/sys/fs/cgroup/cpu.stat"],
                               capture_output=True, text=True, timeout=30, env=env).stdout
            g = lambda k: next((int(l.split()[1]) for l in r.splitlines() if l.startswith(k)), 0)
            per, thr, tu, us = g("nr_periods"), g("nr_throttled"), g("throttled_usec"), g("usage_usec")
            if not per:
                continue
            pct = 100.0 * thr / per
            sev = "CRIT" if pct >= 50 else ("WARN" if pct >= 10 else "OK")
            out.append(_v(sev, "cpu-estrangulado",
                          "%s/%s: %.0f%% de periodos CFS estrangulados "
                          "(espera %.0f s de cuota contra %.0f s de CPU usada)"
                          % (n, d, pct, tu / 1e6, us / 1e6),
                          ns=n, deploy=d, pct=round(pct, 1),
                          throttled_s=round(tu / 1e6), usage_s=round(us / 1e6)))
    return out


def _iso_ms():
    import datetime
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def _ch(consulta, entrada=None):
    import subprocess
    args = ["kubectl", "-n", "banco-base", "exec", "-i", "deploy/clickhouse", "--",
            "clickhouse-client", "-q", consulta]
    env = dict(os.environ)
    env.setdefault("KUBECONFIG", "/etc/rancher/k3s/k3s.yaml")
    return subprocess.run(args, input=entrada, capture_output=True, text=True,
                          timeout=60, env=env).stdout


def main() -> int:
    p = argparse.ArgumentParser(
        prog="banco_metrics.py", description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)

    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--modo", choices=["auto", "k8s", "docker"], default="auto",
                        help="fuente del estado del banco: k3s (v2) o docker (v1). "
                             "auto = k8s si hay namespaces arq-*")
    common.add_argument("--label", default=None,
                        help="Etiqueta del experimento (queda en el JSON)")
    common.add_argument("--cpu-interval", type=float, default=0.4,
                        help="Ventana del delta de CPU en segundos (def. 0.4)")

    s = sub.add_parser("snapshot", parents=[common], help="Foto instantanea")
    s.add_argument("--deep", action="store_true",
                   help="Incluye sondas de HDFS/Kafka/Redis (mas lento)")
    s.add_argument("--json", action="store_true")
    s.add_argument("--out", default=None, help="Guarda el JSON completo aqui")
    s.set_defaults(func=cmd_snapshot)

    w = sub.add_parser("watch", parents=[common], help="Muestreo periodico a JSONL")
    w.add_argument("--duration", type=int, default=300, help="Segundos totales")
    w.add_argument("--interval", type=int, default=10, help="Segundos entre muestras")
    w.add_argument("--out", required=True, help="Archivo .jsonl de salida")
    w.add_argument("--deep", action="store_true",
                   help="Sondas profundas al inicio y al final (para medir crecimiento)")
    w.set_defaults(func=cmd_watch)

    r = sub.add_parser("report", help="Agrega un .jsonl de watch")
    r.add_argument("jsonl")
    r.add_argument("--md", default=None, help="Tambien escribe un reporte Markdown")
    r.add_argument("--json", action="store_true")
    r.set_defaults(func=cmd_report)

    v = sub.add_parser("salud", parents=[common],
                       help="Persiste los veredictos del host en banco.salud (T-205)")
    v.add_argument("--json", action="store_true")
    v.set_defaults(func=cmd_salud)

    b = sub.add_parser("budget", help="Presupuesto: costo por zona y margen restante")
    b.add_argument("--json", action="store_true")
    b.set_defaults(func=cmd_budget)

    args = p.parse_args()
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
