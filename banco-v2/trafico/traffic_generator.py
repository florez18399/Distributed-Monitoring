import asyncio
import aiohttp
import random
import time
import os
import glob
import json
import re
import logging
import signal
import uuid
from enum import Enum

# --- Logging ---
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
log = logging.getLogger("traffic-gen")

# --- Configuration ---
GATEWAY_URL = os.getenv("GATEWAY_URL", "http://main-api-gateway:81")
CONF_DIR = os.getenv("CONF_DIR", "/confs")
ZONE_MANIFEST_DIR = os.getenv("ZONE_MANIFEST_DIR", "/zones")
# T-029. Lista explicita de arquitecturas, separadas por comas. Gana sobre
# cualquier descubrimiento: es la via para dirigir el trafico a un subconjunto
# durante una campana sin tocar el gateway.
ARQUITECTURAS = [z.strip() for z in os.getenv("ARQUITECTURAS", "").split(",") if z.strip()]
# Mecanismo 4xx (D-2.3). Hasta 2026-09-05 `pct_4xx` era 0,00 en los ocho
# servicios del banco: la columna existia en el esquema, Fase 5 la separa de los
# 5xx en la familia "calidad" y el panel 6.1 quiere distinguirlas, y no habia ni
# un 4xx en 3,2 millones de filas.
# Es un rasgo INDEPENDIENTE del estado del servidor, que es lo que lo hace
# valioso: las demas columnas de calidad se mueven juntas cuando el servicio se
# degrada, y esta no. Con el ciclo diario deberia mantenerse plana mientras la
# de 5xx sube y baja.
TASA_MALFORMADAS = float(os.getenv("TASA_MALFORMADAS", "0.01"))
# E-1 (2026-09-09). El path malformado llevaba un UUID nuevo en cada peticion:
# 9 196 de los 9 212 valores distintos de `endpoint` del corpus eran basura
# irrepetible, sobre una columna LowCardinality, y la granularidad B de Fase 5
# (una serie por endpoint) quedaba inservible — 9 212 series de una sola
# observacion. El 404 no necesita que la ruta sea UNICA, necesita que NO EXISTA.
# Con un conjunto fijo el 4xx sigue siendo observable y ademas es agregable.
# Las cuatro son sub-paths inertes sobre un nodo VALIDO: nginx las proxya sin
# tocarlas (nada de `..` ni de %00, que el gateway rechazaria antes de Envoy y
# dejarian el 4xx sin fila de traza).
RUTAS_MALFORMADAS = [r.strip() for r in os.getenv(
    "RUTAS_MALFORMADAS",
    "/no-existe,/v9/products,/orders/9999999,/products/undefined"
).split(",") if r.strip()]
REQUEST_INTERVAL = float(os.getenv("REQUEST_INTERVAL", "0.5"))
MODES = [m.strip() for m in os.getenv("MODES", "personas").split(",")]
PERSONA_POOL_SIZE = int(os.getenv("PERSONA_POOL_SIZE", "10"))
# D-C (2026-09-09). Segundos de reloj por hora simulada. 150 => un dia
# simulado dura 1 h de reloj y una semana simulada 7 h. Antes eran 300 (dia = 2 h,
# semana = 14 h): con ciclo semanal, 14 h por periodo dejaba menos de dos semanas
# completas por dia de captura, que no basta para que el ventaneo de Fase 5 tenga
# repeticiones del periodo largo.
TIME_ACCELERATION = float(os.getenv("TIME_ACCELERATION", "150"))

# E-25 (2026-09-15). ORIGEN DEL RELOJ SIMULADO. Hasta hoy era el arranque del
# proceso: cada reinicio del pod volvia a "lunes 00:00" y la fase del ciclo de
# una fila solo podia reconstruirse conociendo el startTime del pod. Con un origen
# fijo el reloj simulado es CONTINUO a traves de reinicios y redespliegues.
# Acepta ISO-8601 ('2026-09-09T05:57:52Z') o epoch en segundos.
_origen = os.getenv("RELOJ_ORIGEN", "").strip()
if not _origen:
    RELOJ_ORIGEN = time.time()
elif re.match(r"^\d+(\.\d+)?$", _origen):
    RELOJ_ORIGEN = float(_origen)
else:
    from datetime import datetime as _dt
    RELOJ_ORIGEN = _dt.fromisoformat(_origen.replace("Z", "+00:00")).timestamp()

# Variabilidad declarada de la linea base (2026-09-15, revalidacion §5). Semilla
# fija => la MISMA secuencia de "normalidad" se reproduce en otro despliegue.
SEMILLA = int(os.getenv("SEMILLA", "20260915"))
try:
    VARIABILIDAD = json.loads(os.getenv("VARIABILIDAD", "{}"))
except json.JSONDecodeError:
    VARIABILIDAD = {}

# E-25. Destino del registro del reloj (`banco.reloj`). Vacio = no se registra.
CLICKHOUSE_URL = os.getenv("CLICKHOUSE_URL", "").rstrip("/")

# Parse persona mix: "casual:0.5,power:0.2,window:0.3"
_mix_raw = os.getenv("PERSONA_MIX", "casual:0.5,power:0.2,window:0.3")
PERSONA_MIX = {}
for part in _mix_raw.split(","):
    k, v = part.strip().split(":")
    PERSONA_MIX[k.strip()] = float(v.strip())

# Parse JSON env vars
try:
    TEMPORAL_EVENTS = json.loads(os.getenv("TEMPORAL_EVENTS", "[]"))
except json.JSONDecodeError:
    TEMPORAL_EVENTS = []

try:
    ANOMALY_PROFILES = json.loads(os.getenv("ANOMALY_PROFILES", "[]"))
except json.JSONDecodeError:
    ANOMALY_PROFILES = []


# ============================================================
# Endpoint Discovery
# ============================================================

class EndpointDiscovery:
    """Discovers zones and apps from nginx confs and zone manifests."""

    def __init__(self, conf_dir, manifest_dir):
        self.conf_dir = conf_dir
        self.manifest_dir = manifest_dir
        self.zone_map = {}  # { "arq-a": ["catalog-api", "orders-api", ...] }
        # { "arq-a": {"BROWSING": ("catalog-api", "/products"), ...} }
        self.entradas = {}
        # { "arq-a": {"curva_laboral": [...], "curva_finde": [...], ...} }
        # D-B (RTA del usuario): el perfil de trafico debe poder ser PROPIO de cada
        # arquitectura (p. ej. una con cargas nocturnas). Sin declararlo, la
        # arquitectura usa el perfil comun.
        self.perfiles = {}

    def discover(self):
        zones = self._discover_zones_from_confs()
        if not zones:
            return {}

        for zone_id in zones:
            apps = self._discover_apps_from_manifest(zone_id)
            if apps:
                self.zone_map[zone_id] = apps
            else:
                # Fallback: parse nginx conf for location blocks
                apps = self._discover_apps_from_conf(zone_id)
                if apps:
                    self.zone_map[zone_id] = apps

        return self.zone_map

    def _discover_zones_from_confs(self):
        """Descubre las arquitecturas desplegadas SIN convencion de nombres.

        T-029. Hasta 2026-08-31 esto exigia que el conf casara con `^zone\\d+`,
        lo que ataba el nombre de una arquitectura a una convencion heredada de
        la v1 y hacia imposible llamarla `arq-b` — es decir, chocaba de frente
        con §3.4, donde la topologia (y su nombre) es una VARIABLE del
        experimento. El discriminante deja de ser el nombre del fichero y pasa
        a ser una declaracion dentro de el.

        Tres fuentes, de mas fuerte a mas debil:
          1. la variable ARQUITECTURAS, si esta puesta;
          2. el marcador `# arquitectura: <ruta>` en la primera linea del conf,
             que es como el gateway declara cuales de sus locations son
             arquitecturas y cuales no (grafana.conf, por ejemplo, no lo lleva);
          3. el patron `^zone\\d+` del banco v1, para que un despliegue viejo
             siga funcionando sin migrar nada.
        """
        if ARQUITECTURAS:
            log.info("Arquitecturas fijadas por entorno: %s", ARQUITECTURAS)
            return sorted(ARQUITECTURAS)

        conf_files = sorted(glob.glob(os.path.join(self.conf_dir, "*.conf")))
        marcadas = []
        for f in conf_files:
            try:
                with open(f) as fh:
                    for linea in fh:
                        m = re.match(r"\s*#\s*arquitectura:\s*(\S+)", linea)
                        if m:
                            marcadas.append(m.group(1))
                            break
                        if linea.strip() and not linea.lstrip().startswith("#"):
                            break   # el marcador va arriba o no va
            except OSError:
                continue
        if marcadas:
            return sorted(set(marcadas))

        legado = [os.path.basename(f)[:-5] for f in conf_files
                  if re.match(r"zone\d+", os.path.basename(f)[:-5])]
        if legado:
            log.warning("Sin marcador `# arquitectura:`; usando la convencion "
                        "zoneN del banco v1 (deuda T-029 en el gateway)")
        return sorted(legado)

    def _discover_apps_from_manifest(self, zone_id):
        """Lista los nodos y, de paso, registra por donde entra el trafico.

        Acepta el formato ampliado de §3.2 (`nodes`/`edges`) y el v1 (`apps`).
        Los nodos `cache` se excluyen: no hablan HTTP, no estan publicados en el
        gateway y una persona no puede llamarlos.
        """
        manifest_path = os.path.join(self.manifest_dir, f"{zone_id}.json")
        if not os.path.exists(manifest_path):
            return []
        try:
            with open(manifest_path) as f:
                data = json.load(f)
        except (json.JSONDecodeError, OSError):
            return []

        if "nodes" in data:
            apps = [n["name"] for n in data["nodes"]
                    if n.get("kind", "stateless-service") != "cache"]
        else:
            apps = [app["name"] for app in data.get("apps", [])]

        # `trafico` traduce estado de persona -> (nodo, path). Sin el, el
        # generador tendria que saber que existe un `catalog-api` — que es
        # exactamente el acoplamiento con la arquitectura A que T-029 elimina.
        if isinstance(data.get("perfil_temporal"), dict):
            self.perfiles[zone_id] = data["perfil_temporal"]
        trafico = data.get("trafico")
        if trafico:
            self.entradas[zone_id] = {
                estado: (d["nodo"], d["path"]) for estado, d in trafico.items()
            }
        return apps

    def _discover_apps_from_conf(self, zone_id):
        conf_path = os.path.join(self.conf_dir, f"{zone_id}.conf")
        if not os.path.exists(conf_path):
            return []
        apps = []
        with open(conf_path) as f:
            for line in f:
                m = re.search(r"proxy_pass\s+http://[^/]+/(\S+?)-envoy", line)
                if m:
                    # Extract app name from container name pattern: zoneN-appname-envoy
                    full = m.group(0)
                    container_match = re.search(rf"{zone_id}-(.+?)-envoy", full)
                    if container_match:
                        apps.append(container_match.group(1))
        return apps


# ============================================================
# Rate Controller
# ============================================================

class RateController:
    """Shared rate multiplier between modes."""

    def __init__(self, base_interval):
        self.base_interval = base_interval
        self.multiplier = 1.0

    @property
    def current_interval(self):
        if self.multiplier <= 0.01:
            return self.base_interval * 100
        return self.base_interval / self.multiplier

    def current_pool_size(self, base_pool):
        # Redondeo al entero mas cercano (antes `int`, que truncaba): con el pool
        # repartido por arquitectura, 10 x 0,5 / 2 = 2,5 debe dar 3, no 2.
        return max(1, int(base_pool * self.multiplier + 0.5))


# ============================================================
# Mode 1: State Machine Personas
# ============================================================

class State(Enum):
    IDLE = "IDLE"
    BROWSING = "BROWSING"
    SELECTING = "SELECTING"
    CHECKOUT = "CHECKOUT"
    VALIDATING = "VALIDATING"
    DONE = "DONE"


# Transition matrices: from_state -> [(to_state, probability), ...]
TRANSITION_MATRICES = {
    "casual": {
        State.IDLE:       [(State.BROWSING, 1.0)],
        State.BROWSING:   [(State.BROWSING, 0.6), (State.SELECTING, 0.2), (State.DONE, 0.2)],
        State.SELECTING:  [(State.BROWSING, 0.3), (State.SELECTING, 0.3), (State.CHECKOUT, 0.1), (State.DONE, 0.3)],
        State.CHECKOUT:   [(State.VALIDATING, 0.7), (State.DONE, 0.3)],
        State.VALIDATING: [(State.DONE, 1.0)],
    },
    "power": {
        State.IDLE:       [(State.BROWSING, 1.0)],
        State.BROWSING:   [(State.BROWSING, 0.1), (State.SELECTING, 0.7), (State.DONE, 0.2)],
        State.SELECTING:  [(State.SELECTING, 0.1), (State.CHECKOUT, 0.8), (State.DONE, 0.1)],
        State.CHECKOUT:   [(State.VALIDATING, 0.95), (State.DONE, 0.05)],
        State.VALIDATING: [(State.DONE, 1.0)],
    },
    "window": {
        State.IDLE:       [(State.BROWSING, 1.0)],
        State.BROWSING:   [(State.BROWSING, 0.7), (State.SELECTING, 0.1), (State.DONE, 0.2)],
        State.SELECTING:  [(State.BROWSING, 0.4), (State.SELECTING, 0.2), (State.CHECKOUT, 0.02), (State.DONE, 0.38)],
        State.CHECKOUT:   [(State.VALIDATING, 0.5), (State.DONE, 0.5)],
        State.VALIDATING: [(State.DONE, 1.0)],
    },
}

# State -> (app_name, endpoint_path)
# Reparto por defecto, heredado del banco v1: es el de la arquitectura A y se
# aplica solo cuando el manifiesto NO declara su bloque `trafico`. Que este
# mapa fuera la unica fuente era la otra mitad de T-029, mas profunda que la del
# nombre: ataba al generador no ya a la CONVENCION de la v1, sino a su
# TOPOLOGIA concreta — con estos nombres de servicio escritos a mano, una
# arquitectura que no tuviera un `catalog-api` no recibia trafico.
STATE_ENDPOINTS = {
    State.BROWSING:   ("catalog-api", "/products"),
    State.SELECTING:  ("catalog-api", "/products"),
    State.CHECKOUT:   ("orders-api", "/checkout"),
    State.VALIDATING: ("auth-api", "/validate"),
}

# Speed factor per persona type (lower = faster)
PERSONA_SPEED = {"casual": 1.5, "power": 0.5, "window": 2.0}

# E-4 (2026-09-09). Dos columnas del esquema estaban MUERTAS en las 2 565 153
# filas del corpus: `tipo_operacion` tenia un unico valor (GET) y `query_params`
# era NULL en todas. No es un detalle cosmetico — son dos de las 18 columnas, y
# Fase 5 no puede construir ningun estadistico sobre una constante.
#
# El checkout pasa a POST con cuerpo: da un segundo valor a `tipo_operacion` y,
# de paso, hace de `req_body_size` una variable en vez de una constante.
METODO_POR_ESTADO = {State.CHECKOUT: "POST"}

# El listado lleva parametros de consulta. La vista materializada ya los separa
# del path (`splitByChar('?', ...)`), asi que esto NO ensucia `endpoint`: llena
# `query_params` sin tocar la cardinalidad que E-1 acaba de acotar. Conjunto
# fijo y pequeno por la misma razon.
QUERY_POR_ESTADO = {
    State.BROWSING:  ["cat=electronics&page=1", "cat=homeware&page=1",
                      "cat=apparel&page=2", "page=1&sort=price"],
    State.SELECTING: ["id=1", "id=2", "id=3"],
}


class Persona:
    """A single user session following a state machine."""

    def __init__(self, persona_type, zone, session_id=None, entradas=None):
        self.persona_type = persona_type
        self.zone = zone
        # Mapa estado -> (nodo, path) de ESTA arquitectura. Si es None se usa el
        # reparto por defecto de la v1.
        self.entradas = entradas
        self.session_id = session_id or uuid.uuid4().hex[:8]
        self.state = State.IDLE
        self.request_count = 0
        self.start_time = time.time()
        self.consumer_id = f"external/user-{persona_type}-{self.session_id}"

    def transition(self):
        matrix = TRANSITION_MATRICES[self.persona_type]
        transitions = matrix.get(self.state, [(State.DONE, 1.0)])
        states = [t[0] for t in transitions]
        weights = [t[1] for t in transitions]
        self.state = random.choices(states, weights=weights)[0]
        return self.state

    def get_endpoint(self):
        # Fraccion declarada de peticiones con un path inexistente -> 404. No
        # toca la app: Express devuelve el 404 por si solo, y Envoy lo registra.
        malformada = TASA_MALFORMADAS > 0 and random.random() < TASA_MALFORMADAS
        if self.entradas:
            destino = self.entradas.get(self.state.name)
            if destino is None:
                return None
            app, path = destino
        else:
            if self.state not in STATE_ENDPOINTS:
                return None
            app, path = STATE_ENDPOINTS[self.state]
        # El sub-path invalido va sobre un nodo VALIDO: si el nodo no existiera,
        # el gateway lo rechazaria y la peticion no llegaria a Envoy — no habria
        # fila de traza y el 4xx seria invisible, que es justo lo contrario de
        # lo que se busca.
        if malformada and RUTAS_MALFORMADAS:
            return f"/{self.zone}/{app}{random.choice(RUTAS_MALFORMADAS)}"
        qs = QUERY_POR_ESTADO.get(self.state)
        if qs:
            return f"/{self.zone}/{app}{path}?{random.choice(qs)}"
        return f"/{self.zone}/{app}{path}"

    def get_method(self):
        return METODO_POR_ESTADO.get(self.state, "GET")

    @property
    def speed_factor(self):
        return PERSONA_SPEED.get(self.persona_type, 1.0)


class PersonaEngine:
    """Spawns and manages persona state machine coroutines."""

    def __init__(self, zone_map, rate_controllers, gateway_url, entradas=None):
        self.zone_map = zone_map
        self.zones = list(zone_map.keys())
        # Por arquitectura: estado de persona -> (nodo, path). Ver T-029.
        self.entradas = entradas or {}
        # E-22 (2026-09-15). UN controlador de tasa y UN pool por arquitectura.
        # Con un pool comun, de noche (m ~ 0,1) habia UNA persona para todo el
        # banco, que elegia arquitectura por sesion: la otra se quedaba sin trafico
        # hasta 530 s y A y B no se observaban a la vez. Ahora cada arquitectura
        # tiene como minimo una persona, y su multiplicador propio.
        self.rate_controllers = rate_controllers
        self.gateway_url = gateway_url
        self.stats = RequestStats()

    async def run(self):
        log.info("[PERSONA-ENGINE] Starting with base pool=%d repartido en %d arquitectura(s)",
                 PERSONA_POOL_SIZE, len(self.zones))
        activas = {z: set() for z in self.zones}
        base_por_zona = PERSONA_POOL_SIZE / max(1, len(self.zones))

        while True:
            for zone in self.zones:
                objetivo = self.rate_controllers[zone].current_pool_size(base_por_zona)
                while len(activas[zone]) < objetivo:
                    task = asyncio.create_task(self._run_persona(zone))
                    activas[zone].add(task)
                    task.add_done_callback(activas[zone].discard)

            await asyncio.sleep(0.5)

    async def _run_persona(self, zone):
        ptype = random.choices(
            list(PERSONA_MIX.keys()),
            weights=list(PERSONA_MIX.values())
        )[0]
        rate_controller = self.rate_controllers[zone]
        persona = Persona(ptype, zone, entradas=self.entradas.get(zone))

        log.info("[PERSONA %s-%s] %s | IDLE -> BROWSING", ptype, persona.session_id, zone)
        persona.transition()  # IDLE -> BROWSING

        async with aiohttp.ClientSession() as session:
            while persona.state != State.DONE:
                endpoint = persona.get_endpoint()
                if endpoint:
                    await self._make_request(session, endpoint, persona)

                sleep_time = rate_controller.current_interval * persona.speed_factor
                sleep_time *= random.uniform(0.7, 1.3)
                await asyncio.sleep(sleep_time)

                old_state = persona.state
                persona.transition()
                if persona.state != old_state:
                    log.info(
                        "[PERSONA %s-%s] %s | %s -> %s",
                        ptype, persona.session_id, zone,
                        old_state.value, persona.state.value
                    )

        duration = time.time() - persona.start_time
        log.info(
            "[PERSONA %s-%s] %s | SESSION DONE (%d requests, %.1fs)",
            ptype, persona.session_id, zone,
            persona.request_count, duration
        )

    async def _make_request(self, session, endpoint, persona):
        url = f"{self.gateway_url}{endpoint}"
        headers = {"X-CONSUMER-ID": persona.consumer_id}
        metodo = persona.get_method()
        cuerpo = None
        if metodo == "POST":
            cuerpo = {"session": persona.session_id, "persona": persona.persona_type,
                      "items": [{"id": i, "qty": random.randint(1, 4)}
                                for i in random.sample([1, 2, 3], random.randint(1, 3))]}
        start = time.time()
        try:
            async with session.request(metodo, url, json=cuerpo, headers=headers,
                                       timeout=aiohttp.ClientTimeout(total=10)) as resp:
                await resp.read()
                duration_ms = (time.time() - start) * 1000
                persona.request_count += 1
                self.stats.record(resp.status, duration_ms)
                log.debug("[PERSONA %s-%s] %s %s -> %d (%.0fms)",
                          persona.persona_type, persona.session_id, metodo, endpoint,
                          resp.status, duration_ms)
        except Exception as e:
            duration_ms = (time.time() - start) * 1000
            self.stats.record("ERR", duration_ms)
            log.debug("[PERSONA %s-%s] %s %s -> ERROR: %s",
                      persona.persona_type, persona.session_id, metodo, endpoint, str(e))


# ============================================================
# Mode 2: Temporal Workload Patterns
# ============================================================

# =============================================================================
# CICLO TEMPORAL — dia y semana (D-C, 2026-09-09)
# =============================================================================
# Hasta hoy solo existia el ciclo diario y `% 24` lo hacia estrictamente
# periodico: todos los dias simulados eran el mismo dia. Las escalas "jornada" y
# "semana" del barrido de ventanas de Fase 5 no tenian nada que medir, porque no
# habia ninguna estructura de periodo mayor que el dia en los datos.
#
# Ahora el tiempo simulado avanza sin envolver en 24 h: se descompone en
# (dia_de_la_semana, hora), y el multiplicador es el producto de dos factores.
# Un detector que aprenda solo el ciclo diario debe fallar el lunes y el sabado
# — que es justamente la clase de falso positivo estacional que la tesis quiere
# poder distinguir de una anomalia real.

# Laborable: valle nocturno, rampa de manana, meseta de mediodia, caida de tarde.
CURVA_LABORAL = [
    (0, 0.10), (5, 0.10), (8, 0.70), (12, 1.00),
    (13, 1.00), (17, 0.80), (20, 0.30), (24, 0.10)
]
# Fin de semana: NO es el laborable escalado. Arranca mas tarde, no tiene el
# pico de mediodia de oficina y su maximo cae por la tarde-noche. Un factor
# multiplicativo por dia no produce este cambio de FORMA, y es el cambio de
# forma —no el de nivel— lo que separa a los modelos.
CURVA_FINDE = [
    (0, 0.18), (7, 0.12), (11, 0.45), (14, 0.60),
    (18, 0.75), (21, 0.55), (24, 0.18)
]
# -----------------------------------------------------------------------------
# D-2.9 (RTA del usuario, 2026-11-10): el FIN DE SEMANA SE ELIMINA del banco.
# No se borra el codigo: queda un solo interruptor, porque la RTA dice
# explicitamente «en fases posteriores veremos si la agregamos de nuevo».
#   CICLO_SEMANAL=0 (por defecto)  los siete dias son laborables, mismo nivel;
#                                  `CURVA_FINDE` queda sin usar y el atipico
#                                  'festivo' no se sortea.
#   CICLO_SEMANAL=1                comportamiento de T-213/T-217: sabado y
#                                  domingo con forma propia y nivel por dia.
# Riesgo anotado en 03-fase2, §Riesgos: sin estacionalidad semanal el corpus no
# contiene el falso positivo estacional, luego la tasa de falsos positivos que
# se mida aqui es COTA OPTIMISTA frente a un sistema real, y la escala «semana»
# del barrido de Fase 5 no tiene estructura propia que medir hasta que vuelva.
CICLO_SEMANAL = os.getenv("CICLO_SEMANAL", "0").strip().lower() in ("1", "true", "si", "yes")

# Nivel por dia (lunes=0 ... domingo=6). El lunes carga la cola del fin de
# semana y el viernes decae; no son iguales entre si a proposito.
FACTOR_DIA_SEMANAL = [1.05, 1.00, 1.00, 1.00, 0.92, 0.85, 0.75]
DIAS = ["lun", "mar", "mie", "jue", "vie", "sab", "dom"]

FACTOR_DIA = FACTOR_DIA_SEMANAL if CICLO_SEMANAL else [1.0] * 7
FINDE = {5, 6} if CICLO_SEMANAL else set()

# Compatibilidad: el nombre viejo sigue existiendo y apunta a la curva laboral.
DAILY_CURVE = CURVA_LABORAL


def _interpolar(curva, hour):
    for i in range(len(curva) - 1):
        h0, m0 = curva[i]
        h1, m1 = curva[i + 1]
        if h0 <= hour < h1:
            t = (hour - h0) / (h1 - h0)
            return m0 + t * (m1 - m0)
    return curva[-1][1]


class VariabilidadLineaBase:
    """Variabilidad DECLARADA de la linea base (2026-09-15).

    Por que existe. Medido el 2026-09-15 (artefactos-fase2/revalidacion-corpus-
    2026-09-15.md): la intensidad era una funcion determinista y estrictamente
    periodica del reloj — el total semanal variaba un 0,66 % entre semanas y el
    error era 0 en todas las noches. Sobre un "normal" asi, cualquier fallo
    inyectado es trivial de detectar y los cuatro modelos empatan
    [Wu-2021-Benchmark]. Todo lo que produce esta clase es NORMAL: se registra
    en `banco.reloj` para poder usarlo como covariable, nunca como etiqueta.

    Cuatro componentes multiplicativos sobre la curva, todos deterministas dada la
    SEMILLA y el instante simulado — un reinicio del generador reproduce
    exactamente la misma secuencia, sin estado que perder:

      suave      ruido de baja frecuencia: exp(suma de sinusoides de periodos
                 inconmensurables y fases sorteadas). Comun a todo el banco
                 (la demanda del "mundo") + una parte propia por arquitectura.
                 Rompe la identidad entre semanas sin romper el ciclo.
      dia        factor log-normal por dia simulado: un martes no es igual al
                 anterior.
      atipico    con probabilidad p por dia: 'festivo' (dia laborable con curva
                 de fin de semana) o 'pico' (cierre de mes). Anomalias
                 CONTEXTUALES benignas [Chandola-2009]: normales por declaracion.
      estacional ciclo largo de varias semanas: deriva lenta y ACOTADA del nivel
                 (concept drift benigno [Blazquez-2021]) que no desplaza el
                 punto de operacion calibrado de forma permanente.
    """

    # Amplitudes elegidas por simulacion (8 semanas, 2026-09-15): variacion
    # semanal de la carga ~6-8 % y m acotado a 1,25. Con la carga ~ m^2 (E-23),
    # m = 1,25 ya es 1,56x el pico calibrado; mas arriba el error de linea base
    # saldria de la banda 0,5-2 % de T-214 y el "normal" dejaria de serlo.
    DEFECTOS = {
        "suave_global_sigma": 0.07, "suave_global_periodos_h": [5.3, 11.9, 27.7, 61.1],
        "suave_zona_sigma": 0.03, "suave_zona_periodos_h": [3.1, 7.7, 17.3],
        "dia_sigma": 0.04,
        "atipico_prob": 0.07, "pico_factor": 1.15, "festivo_factor": 0.85,
        "estacional_amplitud": 0.04, "estacional_semanas": 8,
        "m_max": 1.25,
    }

    def __init__(self, semilla, cfg=None):
        import math
        self.math = math
        self.semilla = semilla
        self.cfg = dict(self.DEFECTOS, **(cfg or {}))
        self._zonas = {}
        self.global_ = self._componentes("global", self.cfg["suave_global_sigma"],
                                         self.cfg["suave_global_periodos_h"])

    def _componentes(self, clave, sigma, periodos):
        rng = random.Random("%s:suave:%s" % (self.semilla, clave))
        # K sinusoides de amplitud a tienen varianza K*a^2/2: a = sigma*sqrt(2/K)
        a = sigma * (2.0 / max(1, len(periodos))) ** 0.5
        return [(a, p, rng.uniform(0, 2 * self.math.pi)) for p in periodos]

    def _suave(self, comps, horas):
        return sum(a * self.math.sin(2 * self.math.pi * horas / p + f) for a, p, f in comps)

    def dia(self, dia_absoluto):
        rng = random.Random("%s:dia:%d" % (self.semilla, dia_absoluto))
        f = self.math.exp(rng.gauss(0.0, self.cfg["dia_sigma"]))
        atipico = ""
        if rng.random() < self.cfg["atipico_prob"]:
            # Sin ciclo semanal no hay 'festivo': es un dia con FORMA de fin de
            # semana, y esa forma deja de existir (D-2.9, 2026-11-10).
            otro = "festivo" if CICLO_SEMANAL else "pico"
            atipico = "pico" if rng.random() < 0.5 else otro
        return f, atipico

    def factores(self, zona, horas_totales, dia_semana):
        if zona not in self._zonas:
            self._zonas[zona] = self._componentes("zona:" + zona, self.cfg["suave_zona_sigma"],
                                                  self.cfg["suave_zona_periodos_h"])
        f_dia, atipico = self.dia(int(horas_totales // 24))
        if dia_semana in FINDE and atipico == "festivo":
            atipico = ""                       # un festivo en sabado no es atipico
        semanas = horas_totales / 168.0
        return {
            "f_suave_global": self.math.exp(self._suave(self.global_, horas_totales)),
            "f_suave_zona": self.math.exp(self._suave(self._zonas[zona], horas_totales)),
            "f_dia": f_dia,
            "f_estacional": 1.0 + self.cfg["estacional_amplitud"] * self.math.sin(
                2 * self.math.pi * semanas / self.cfg["estacional_semanas"]),
            "atipico": atipico,
        }


class TemporalEngine:
    """Modula UN RateController por arquitectura segun el reloj simulado.

    m_efectivo = curva(dia, hora) x FACTOR_DIA x variabilidad declarada, acotado.
    Cada arquitectura puede declarar su `perfil_temporal` en el manifiesto
    (curva_laboral, curva_finde, factor_dia, escala); si no, usa el comun.
    """

    def __init__(self, rate_controllers, acceleration=150, events=None, perfiles=None,
                 variabilidad=None, origen=None):
        self.rate_controllers = rate_controllers
        self.acceleration = acceleration  # real seconds per simulated hour
        self.events = events or []
        self.start_time = origen if origen is not None else time.time()
        self.perfiles = perfiles or {}
        self.variabilidad = variabilidad
        self._buffer = []

    def _simulated_time(self):
        """(dia_semana 0-6, hora 0-24). El reloj NO envuelve en 24 h."""
        horas_totales = (time.time() - self.start_time) / self.acceleration
        dia = int(horas_totales // 24) % 7
        return dia, horas_totales % 24

    def _simulated_hour(self):
        return self._simulated_time()[1]

    def _base_multiplier(self, hour, dia=0, perfil=None, atipico=""):
        perfil = perfil or {}
        laboral = perfil.get("curva_laboral", CURVA_LABORAL)
        finde = perfil.get("curva_finde", CURVA_FINDE)
        factor_dia = perfil.get("factor_dia", FACTOR_DIA)
        usa_finde = dia in FINDE or atipico == "festivo"
        curva = finde if usa_finde else laboral
        nombre = "finde" if dia in FINDE else ("festivo" if usa_finde else "laboral")
        return _interpolar(curva, hour) * factor_dia[dia] * float(perfil.get("escala", 1.0)), nombre

    def _active_event(self, hour):
        for evt in self.events:
            at = evt.get("at_hour", 0)
            dur = evt.get("duration_hours", 0)
            if at <= hour < at + dur:
                return evt
        return None

    def _phase_name(self, hour):
        if hour < 5: return "night"
        if hour < 8: return "morning_ramp"
        if hour < 12: return "morning_peak"
        if hour < 13: return "midday_peak"
        if hour < 17: return "afternoon"
        if hour < 20: return "evening_decline"
        return "night"

    def calcular(self, zona, ahora=None):
        """Todo lo que decide el multiplicador de `zona` en un instante. Puro:
        se puede llamar fuera del bucle (pruebas, reconstruccion del corpus)."""
        t = time.time() if ahora is None else ahora
        horas_totales = (t - self.start_time) / self.acceleration
        dia, hour = int(horas_totales // 24) % 7, horas_totales % 24
        v = (self.variabilidad.factores(zona, horas_totales, dia) if self.variabilidad
             else {"f_suave_global": 1.0, "f_suave_zona": 1.0, "f_dia": 1.0,
                   "f_estacional": 1.0, "atipico": ""})
        m_curva, curva = self._base_multiplier(hour, dia, self.perfiles.get(zona), v["atipico"])
        if v["atipico"] == "pico":
            m_curva *= self.variabilidad.cfg["pico_factor"]
        elif v["atipico"] == "festivo":
            # curva de fin de semana con el nivel de un festivo, no el del sabado
            m_curva *= self.variabilidad.cfg["festivo_factor"] / FACTOR_DIA[dia]
        m = m_curva * v["f_suave_global"] * v["f_suave_zona"] * v["f_dia"] * v["f_estacional"]
        evento = self._active_event(hour)
        if evento:
            m = evento.get("multiplier", m)
        if self.variabilidad:
            m = min(m, self.variabilidad.cfg["m_max"])
        return {"ts": t, "zona": zona, "horas_totales": horas_totales, "dia": dia, "hora": hour,
                "curva": curva, "m_curva": m_curva, "m": m,
                "evento": evento["type"] if evento else "", **v}

    async def _registrar(self, session, forzar=False):
        """E-25. Vuelca el reloj a banco.reloj en lotes. Un fallo NO detiene el
        trafico: se avisa y el lote se descarta."""
        if not CLICKHOUSE_URL or not self._buffer or (len(self._buffer) < 12 and not forzar):
            return
        lote, self._buffer = self._buffer, []
        cuerpo = "\n".join(json.dumps(f) for f in lote)
        try:
            async with session.post(CLICKHOUSE_URL + "/", params={
                    "query": "INSERT INTO banco.reloj FORMAT JSONEachRow"},
                    data=cuerpo.encode(), timeout=aiohttp.ClientTimeout(total=10)) as r:
                if r.status != 200:
                    log.warning("[RELOJ] ClickHouse respondio %d: %s", r.status, (await r.text())[:200])
        except Exception as e:  # noqa: BLE001
            log.warning("[RELOJ] no se pudo registrar el lote (%d filas): %s", len(lote), e)

    async def _crear_tabla(self, session):
        if not CLICKHOUSE_URL:
            return
        try:
            async with session.post(CLICKHOUSE_URL + "/", data=DDL_RELOJ.encode(),
                                    timeout=aiohttp.ClientTimeout(total=15)) as r:
                if r.status != 200:
                    log.warning("[RELOJ] no se pudo crear banco.reloj: %s", (await r.text())[:200])
        except Exception as e:  # noqa: BLE001
            log.warning("[RELOJ] ClickHouse inalcanzable al arrancar: %s", e)

    def _fila(self, e, pool):
        return {
            "ts": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(e["ts"])) + ".%03d" % int(e["ts"] % 1 * 1000),
            "zona": e["zona"].replace("arq-", ""), "semilla": SEMILLA,
            "semana_sim": int(e["horas_totales"] // 168), "dia_semana": e["dia"],
            "hora_sim": round(e["hora"], 4), "curva": e["curva"],
            "m_curva": round(e["m_curva"], 5), "f_suave_global": round(e["f_suave_global"], 5),
            "f_suave_zona": round(e["f_suave_zona"], 5), "f_dia": round(e["f_dia"], 5),
            "f_estacional": round(e["f_estacional"], 5), "atipico": e["atipico"],
            "m_efectivo": round(e["m"], 5), "pool": pool, "evento": e["evento"]}

    async def run(self):
        log.info("[TEMPORAL] Starting (acceleration=%ds/sim-hour, dia=%.2fh reloj, "
                 "semana=%.1fh reloj, origen=%s, semilla=%s, variabilidad=%s)",
                 int(self.acceleration), self.acceleration * 24 / 3600.0,
                 self.acceleration * 24 * 7 / 3600.0,
                 time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(self.start_time)), SEMILLA,
                 "si" if self.variabilidad else "no")
        base = PERSONA_POOL_SIZE / max(1, len(self.rate_controllers))
        async with aiohttp.ClientSession() as session:
            await self._crear_tabla(session)
            while True:
                for zona, rc in self.rate_controllers.items():
                    e = self.calcular(zona)
                    rc.multiplier = e["m"]
                    pool = rc.current_pool_size(base)
                    log.info(
                        "[TEMPORAL] %s Sim %s %02d:%02d | %s%s%s | m_curva %.2f -> m %.2f | Pool: %d",
                        zona, DIAS[e["dia"]], int(e["hora"]), int((e["hora"] % 1) * 60),
                        self._phase_name(e["hora"]),
                        " (%s)" % e["curva"] if e["curva"] != "laboral" else "",
                        " [%s]" % e["atipico"] if e["atipico"] else "", e["m_curva"], e["m"], pool)
                    self._buffer.append(self._fila(e, pool))
                await self._registrar(session)
                await asyncio.sleep(5)


DDL_RELOJ = """
CREATE TABLE IF NOT EXISTS banco.reloj
(
  ts             DateTime64(3),
  zona           LowCardinality(String),
  semilla        UInt64,
  semana_sim     UInt32,
  dia_semana     UInt8,
  hora_sim       Float32,
  curva          LowCardinality(String),
  m_curva        Float32,
  f_suave_global Float32,
  f_suave_zona   Float32,
  f_dia          Float32,
  f_estacional   Float32,
  atipico        LowCardinality(String),
  m_efectivo     Float32,
  pool           UInt16,
  evento         LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(ts)
ORDER BY (zona, ts)
TTL toDateTime(ts) + INTERVAL 400 DAY
"""


# ============================================================
# Mode 3: Anomaly Injection Profiles
# ============================================================

class AnomalyEngine:
    """Runs targeted anomaly profiles independently."""

    def __init__(self, profiles, gateway_url):
        self.profiles = profiles
        self.gateway_url = gateway_url

    async def run(self):
        if not self.profiles:
            log.info("[ANOMALY] No profiles configured")
            return

        log.info("[ANOMALY] Starting %d profile(s)", len(self.profiles))
        tasks = []
        for profile in self.profiles:
            tasks.append(asyncio.create_task(self._run_profile(profile)))
        await asyncio.gather(*tasks)
        log.info("[ANOMALY] All profiles completed")

    async def _run_profile(self, profile):
        ptype = profile.get("type", "unknown")
        delay = profile.get("start_delay_seconds", 0)
        if delay > 0:
            log.info("[ANOMALY %s] Waiting %ds before start", ptype, delay)
            await asyncio.sleep(delay)

        handler = {
            "cascade_failure": self._cascade_failure,
            "zone_brownout": self._zone_brownout,
            "scanner_attack": self._scanner_attack,
            "ddos": self._ddos,
        }.get(ptype)

        if handler:
            await handler(profile)
        else:
            log.warning("[ANOMALY] Unknown profile type: %s", ptype)

    async def _cascade_failure(self, profile):
        zone = profile.get("target_zone", "zone1")
        app = profile.get("target_app", "catalog-api")
        endpoint = profile.get("endpoint", "/products")
        concurrency = profile.get("concurrency", 50)
        duration = profile.get("duration_seconds", 120)

        url = f"{self.gateway_url}/{zone}/{app}{endpoint}"
        log.info("[ANOMALY cascade_failure] START %s/%s%s (%d concurrent, %ds)",
                 zone, app, endpoint, concurrency, duration)

        stats = {"total": 0, "ok": 0, "fail": 0}
        end_time = time.time() + duration

        async def worker():
            connector = aiohttp.TCPConnector(limit=0)
            async with aiohttp.ClientSession(connector=connector) as session:
                while time.time() < end_time:
                    try:
                        async with session.get(
                            url,
                            headers={"X-CONSUMER-ID": "external/anomaly-cascade"},
                            timeout=aiohttp.ClientTimeout(total=10)
                        ) as resp:
                            await resp.read()
                            stats["total"] += 1
                            if resp.status < 500:
                                stats["ok"] += 1
                            else:
                                stats["fail"] += 1
                    except Exception:
                        stats["total"] += 1
                        stats["fail"] += 1

        tasks = [asyncio.create_task(worker()) for _ in range(concurrency)]
        await asyncio.gather(*tasks)
        log.info("[ANOMALY cascade_failure] COMPLETE (%d total, %d failures)",
                 stats["total"], stats["fail"])

    async def _zone_brownout(self, profile):
        zone = profile.get("target_zone", "zone1")
        ramp_seconds = profile.get("ramp_seconds", 180)
        peak_rps = profile.get("peak_rps", 100)
        hold_seconds = profile.get("hold_seconds", 60)

        log.info("[ANOMALY zone_brownout] START %s (ramp %ds, peak %d rps, hold %ds)",
                 zone, ramp_seconds, peak_rps, hold_seconds)

        apps = ["catalog-api", "orders-api", "payments-api", "auth-api"]
        endpoints = ["/products", "/checkout", "/checkout", "/validate"]
        stats = {"total": 0}

        # Ramp phase
        start = time.time()
        active_workers = []

        async def burst_worker(rps, until):
            connector = aiohttp.TCPConnector(limit=0)
            async with aiohttp.ClientSession(connector=connector) as session:
                while time.time() < until:
                    idx = random.randrange(len(apps))
                    url = f"{self.gateway_url}/{zone}/{apps[idx]}{endpoints[idx]}"
                    try:
                        async with session.get(
                            url,
                            headers={"X-CONSUMER-ID": "external/anomaly-brownout"},
                            timeout=aiohttp.ClientTimeout(total=10)
                        ) as resp:
                            await resp.read()
                            stats["total"] += 1
                    except Exception:
                        stats["total"] += 1
                    await asyncio.sleep(1.0 / max(rps, 1))

        # Ramp: increase concurrency linearly
        ramp_end = start + ramp_seconds
        hold_end = ramp_end + hold_seconds
        step_interval = 5
        steps = max(1, ramp_seconds // step_interval)

        for step in range(steps):
            current_rps = max(1, int(peak_rps * (step + 1) / steps))
            step_end = min(start + (step + 1) * step_interval, hold_end)
            task = asyncio.create_task(burst_worker(current_rps, step_end))
            active_workers.append(task)
            await asyncio.sleep(step_interval)

        # Hold phase
        if time.time() < hold_end:
            task = asyncio.create_task(burst_worker(peak_rps, hold_end))
            active_workers.append(task)
            remaining = hold_end - time.time()
            if remaining > 0:
                await asyncio.sleep(remaining)

        for t in active_workers:
            t.cancel()

        log.info("[ANOMALY zone_brownout] COMPLETE (%d total requests)", stats["total"])

    async def _scanner_attack(self, profile):
        zone = profile.get("target_zone", "zone1")
        rps = profile.get("rps", 20)
        duration = profile.get("duration_seconds", 90)

        log.info("[ANOMALY scanner_attack] START %s (%d rps, %ds)", zone, rps, duration)

        scan_paths = [
            "/admin", "/wp-admin", "/login", "/.env", "/config.json",
            "/api/v1/users", "/debug", "/phpinfo", "/backup.sql",
            "/actuator/health", "/.git/config", "/server-status",
        ]
        apps = ["catalog-api", "orders-api", "payments-api", "auth-api"]
        stats = {"total": 0, "status_404": 0}
        end_time = time.time() + duration

        connector = aiohttp.TCPConnector(limit=0)
        async with aiohttp.ClientSession(connector=connector) as session:
            while time.time() < end_time:
                app = random.choice(apps)
                path = random.choice(scan_paths)
                url = f"{self.gateway_url}/{zone}/{app}{path}"
                try:
                    async with session.get(
                        url,
                        headers={"X-CONSUMER-ID": "external/anomaly-scanner"},
                        timeout=aiohttp.ClientTimeout(total=5)
                    ) as resp:
                        await resp.read()
                        stats["total"] += 1
                        if resp.status == 404:
                            stats["status_404"] += 1
                except Exception:
                    stats["total"] += 1
                await asyncio.sleep(1.0 / rps)

        log.info("[ANOMALY scanner_attack] COMPLETE (%d total, %d 404s)",
                 stats["total"], stats["status_404"])

    async def _ddos(self, profile):
        zone = profile.get("target_zone", "zone1")
        app = profile.get("target_app", "auth-api")
        endpoint = profile.get("endpoint", "/validate")
        concurrency = profile.get("concurrency", 200)
        duration = profile.get("duration_seconds", 60)

        url = f"{self.gateway_url}/{zone}/{app}{endpoint}"
        log.info("[ANOMALY ddos] START %s/%s%s (%d concurrent, %ds)",
                 zone, app, endpoint, concurrency, duration)

        stats = {"total": 0, "ok": 0, "fail": 0}
        end_time = time.time() + duration

        async def worker():
            connector = aiohttp.TCPConnector(limit=0)
            async with aiohttp.ClientSession(connector=connector) as session:
                while time.time() < end_time:
                    try:
                        async with session.get(
                            url,
                            headers={"X-CONSUMER-ID": "external/anomaly-ddos"},
                            timeout=aiohttp.ClientTimeout(total=10)
                        ) as resp:
                            await resp.read()
                            stats["total"] += 1
                            if resp.status < 500:
                                stats["ok"] += 1
                            else:
                                stats["fail"] += 1
                    except Exception:
                        stats["total"] += 1
                        stats["fail"] += 1

        tasks = [asyncio.create_task(worker()) for _ in range(concurrency)]
        await asyncio.gather(*tasks)
        log.info("[ANOMALY ddos] COMPLETE (%d total, %d ok, %d fail)",
                 stats["total"], stats["ok"], stats["fail"])


# ============================================================
# Request Stats
# ============================================================

class RequestStats:
    """Aggregates request statistics for periodic reporting."""

    def __init__(self):
        self.reset()
        self.last_report = time.time()

    def reset(self):
        self.counts = {"2xx": 0, "4xx": 0, "5xx": 0, "err": 0}
        self.total = 0
        self.total_ms = 0.0

    def record(self, status, duration_ms):
        self.total += 1
        self.total_ms += duration_ms
        if status == "ERR":
            self.counts["err"] += 1
        elif isinstance(status, int):
            if status < 300:
                self.counts["2xx"] += 1
            elif status < 500:
                self.counts["4xx"] += 1
            else:
                self.counts["5xx"] += 1

    def should_report(self, interval=30):
        return time.time() - self.last_report >= interval

    def report(self):
        if self.total == 0:
            return
        avg_ms = self.total_ms / self.total
        log.info(
            "[STATS] Last 30s: %d req | 2xx: %d (%.1f%%) | 4xx: %d | 5xx: %d (%.1f%%) | err: %d (%.1f%%) | avg: %.0fms",
            self.total,
            self.counts["2xx"], 100 * self.counts["2xx"] / self.total,
            self.counts["4xx"],
            self.counts["5xx"], 100 * self.counts["5xx"] / self.total,
            self.counts["err"], 100 * self.counts["err"] / self.total,
            avg_ms
        )
        self.reset()
        self.last_report = time.time()


# ============================================================
# Traffic Orchestrator
# ============================================================

class TrafficOrchestrator:
    """Main entry point. Discovers endpoints, starts enabled modes."""

    def __init__(self):
        self.discovery = EndpointDiscovery(CONF_DIR, ZONE_MANIFEST_DIR)

    async def run(self):
        # Apagado ordenado: en un contenedor este proceso es PID 1, y el kernel
        # NO aplica la accion por defecto de SIGTERM a PID 1 -- si nadie instala
        # un manejador, la senal se descarta y el runtime acaba matando el
        # proceso con SIGKILL (salida 137, que es lo que se observo al apagar el
        # banco v1). Con Kubernetes eso significa cortar peticiones en vuelo en
        # cada reinicio del pod y contaminar las trazas con errores no simulados.
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, stop.set)
            except NotImplementedError:  # plataformas sin soporte (no-Linux)
                signal.signal(sig, lambda *_: stop.set())

        # Discovery with retry
        zone_map = {}
        for attempt in range(12):
            if stop.is_set():
                log.info("[ORCHESTRATOR] senal de apagado durante el descubrimiento, saliendo.")
                return
            zone_map = self.discovery.discover()
            if zone_map:
                break
            wait = min(5 * (attempt + 1), 30)
            log.warning("[DISCOVERY] No zones found (attempt %d/12), retrying in %ds...", attempt + 1, wait)
            try:
                await asyncio.wait_for(stop.wait(), timeout=wait)
            except asyncio.TimeoutError:
                pass

        if not zone_map:
            log.error("[DISCOVERY] No zones found after retries. Exiting.")
            return

        zone_summary = ", ".join(
            f"{z} ({len(a)} nodos, entrada {'declarada' if z in self.discovery.entradas else 'por defecto v1'})"
            for z, a in zone_map.items())
        log.info("[DISCOVERY] %d arquitectura(s): %s", len(zone_map), zone_summary)
        log.info("[ORCHESTRATOR] Active modes: %s", ", ".join(MODES))

        tasks = []
        rate_controllers = {z: RateController(REQUEST_INTERVAL) for z in zone_map}
        if self.discovery.perfiles:
            log.info("[ORCHESTRATOR] perfil temporal propio: %s", ", ".join(sorted(self.discovery.perfiles)))

        # Stats reporter
        stats = None
        if "personas" in MODES:
            engine = PersonaEngine(zone_map, rate_controllers, GATEWAY_URL,
                                   entradas=self.discovery.entradas)
            stats = engine.stats
            tasks.append(asyncio.create_task(engine.run()))

        if "temporal" in MODES:
            variabilidad = (None if VARIABILIDAD.get("desactivada")
                            else VariabilidadLineaBase(SEMILLA, VARIABILIDAD))
            engine = TemporalEngine(rate_controllers, TIME_ACCELERATION, TEMPORAL_EVENTS,
                                    perfiles=self.discovery.perfiles, variabilidad=variabilidad,
                                    origen=RELOJ_ORIGEN)
            tasks.append(asyncio.create_task(engine.run()))

        if "anomaly" in MODES:
            engine = AnomalyEngine(ANOMALY_PROFILES, GATEWAY_URL)
            tasks.append(asyncio.create_task(engine.run()))

        # Stats reporter coroutine
        if stats:
            tasks.append(asyncio.create_task(self._stats_reporter(stats)))

        # Corre hasta que los generadores terminen o llegue una senal de apagado.
        runner = asyncio.gather(*tasks)
        stopper = asyncio.create_task(stop.wait())
        await asyncio.wait({runner, stopper}, return_when=asyncio.FIRST_COMPLETED)

        if stopper.done():
            log.info("[ORCHESTRATOR] senal de apagado recibida: deteniendo generadores...")
            runner.cancel()
            try:
                await runner
            except asyncio.CancelledError:
                pass
            if stats:
                stats.report()
            log.info("[ORCHESTRATOR] apagado limpio.")
        else:
            stopper.cancel()

    async def _stats_reporter(self, stats):
        while True:
            await asyncio.sleep(30)
            stats.report()


# ============================================================
# Main
# ============================================================

if __name__ == "__main__":
    try:
        orchestrator = TrafficOrchestrator()
        asyncio.run(orchestrator.run())
    except KeyboardInterrupt:
        log.info("Traffic generator stopped.")
