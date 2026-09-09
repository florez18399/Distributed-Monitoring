const express = require('express');
const app = express();
const PORT = process.env.PORT || 8080;
const APP_NAME = process.env.APP_NAME || 'mock-app';
const ZONE_ID = process.env.ZONE_ID || 'unknown-zone';
const EGRESS_HOST = process.env.EGRESS_HOST || 'envoy';
const EGRESS_PORT = process.env.EGRESS_PORT || '9001';

app.use(express.json());

// ===========================================================================
// D-2.3 — El motor de comportamiento
// ===========================================================================
// Ya NO hay `SCENARIO`, ni `ERROR_RATE`, ni `setTimeout` de latencia. Un
// componente no tiene un estado uniforme: tiene un umbral y una carga variable.
// La latencia es CONSECUENCIA del trabajo real contra ese umbral, y el error es
// consecuencia de la saturacion o de una dependencia caida. Chaos Mesh actua
// reduciendo capacidad efectiva hasta que el pod satura y encola.
//
// El manifiesto NO declara uso de CPU: declara un peso adimensional. La unidad
// absoluta es una constante del banco (UNIDAD_TRABAJO_MS), igual para todos los
// nodos, para que `carga.media` sea comparable entre servicios y arquitecturas.

const UNIDAD_MS    = parseFloat(process.env.UNIDAD_TRABAJO_MS || '15');
const CARGA_MEDIA  = parseFloat(process.env.CARGA_MEDIA  || '1.0');
const CARGA_SIGMA  = parseFloat(process.env.CARGA_SIGMA  || '0.25');
const REBANADA_MS  = parseFloat(process.env.REBANADA_MS  || '2');

// Mecanismo A — shedding. `let` a proposito: el fallo `configuration drift` de
// Fase 4 consiste en moverlo en caliente (ver G, pendiente).
let MAX_EN_VUELO   = parseInt(process.env.MAX_EN_VUELO || '64');
// Mecanismo C — deadline propio. Generoso a proposito: asi el servicio que
// falla escribe SU fila de error, y el timeout del llamador (B) solo actua
// cuando ni siquiera este plazo se respeta, que es un fallo mas grave.
let DEADLINE_MS    = parseInt(process.env.DEADLINE_MS || '4000');
// Mecanismo D — politica de propagacion: estricta | parcial | tolerante.
const POLITICA     = (process.env.POLITICA_DEPENDENCIA || 'estricta').toLowerCase();

// Mecanismo E — conjunto residente. Se asigna AL ARRANCAR y por peticion solo
// se TOCA una porcion: asignar por peticion es lo unico que puede tumbar el
// banco (la memoria del host va al 66 %).
const RESIDENTE_MB   = parseFloat(process.env.RESIDENTE_MB || '0');
const TOQUE_KB_MEDIA = parseFloat(process.env.TOQUE_KB_MEDIA || '0');
const TOQUE_KB_SIGMA = parseFloat(process.env.TOQUE_KB_SIGMA || '0');

// Red: el tamano de respuesta tambien se sortea de una normal.
const RESP_BYTES_MEDIA = parseInt(process.env.RESP_BYTES_MEDIA || '0');
const RESP_BYTES_SIGMA = parseInt(process.env.RESP_BYTES_SIGMA || '0');

// --- Apagado ordenado (SIGTERM) ---
const SHUTDOWN_DRAIN_DELAY_MS = parseInt(process.env.SHUTDOWN_DRAIN_DELAY_MS || '5000');
const SHUTDOWN_TIMEOUT_MS = parseInt(process.env.SHUTDOWN_TIMEOUT_MS || '20000');

// Rutas que quedan FUERA del motor de comportamiento. Si las sondas pasaran por
// el, un pod saturado fallaria su probe, el kubelet lo reiniciaria, y el
// orquestador estaria inyectando un fallo indistinguible en la traza del que se
// queria simular. Con shedding real este riesgo es MAYOR, no menor.
// `/api/estado` entra aqui para poder leer los contadores con el pod saturado.
const PROBE_PATHS = ['/api/health', '/api/ready', '/api/estado'];

let DOWNSTREAM_CALLS = [];
try {
  DOWNSTREAM_CALLS = JSON.parse(process.env.DOWNSTREAM_CALLS || '[]');
} catch (e) {
  console.error(`[${APP_NAME}] DOWNSTREAM_CALLS ilegible:`, e.message);
}

const DOWNSTREAM_MODE = (process.env.DOWNSTREAM_MODE || 'secuencial').toLowerCase();

let SHARED_STATE = null;
try {
  SHARED_STATE = JSON.parse(process.env.SHARED_STATE || 'null');
} catch (e) {
  console.error(`[${APP_NAME}] SHARED_STATE ilegible:`, e.message);
}
const SHARED_STATE_TIMEOUT_MS = parseInt(process.env.SHARED_STATE_TIMEOUT_MS || '1000');

// --- Contadores (para calibracion y para /api/estado) ---
let enVuelo = 0;
let atendidas = 0;
let rechazadas = 0;
let deadlines = 0;
let porDependencia = 0;

// ===========================================================================
// Nucleo de trabajo real
// ===========================================================================

// Normal truncada en 0 (Box-Muller). Truncar importa: una carga negativa no
// significa nada y un sigma grande la produciria.
function normal(media, sigma) {
  if (sigma <= 0) return Math.max(0, media);
  let u = 0, v = 0;
  while (u === 0) u = Math.random();
  while (v === 0) v = Math.random();
  const z = Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * v);
  return Math.max(0, media + sigma * z);
}

// Sumidero global: sin el, V8 puede eliminar el bucle por no usarse su
// resultado, y el "trabajo real" dejaria de serlo en silencio.
let _sumidero = 1;
function quemar(ms) {
  const fin = Date.now() + ms;
  let x = _sumidero;
  while (Date.now() < fin) {
    for (let i = 0; i < 4096; i++) x = (x * 31 + i) & 0x7fffffff;
  }
  _sumidero = x;
}

// El trabajo se parte en rebanadas cediendo el bucle de eventos entre ellas.
// Sin esto, una peticion CPU-bound bloquea el proceso entero: `enVuelo` no
// contaria bien, las sondas no responderian y no habria encolamiento
// observable. Con rebanadas las peticiones compiten de verdad por el unico
// hilo de Node — que es exactamente la contencion que se quiere medir.
async function trabajar(ms, signal) {
  let restante = ms;
  while (restante > 0) {
    if (signal && signal.aborted) return;
    const r = Math.min(REBANADA_MS, restante);
    quemar(r);
    restante -= r;
    await new Promise((r2) => setImmediate(r2));
  }
}

const RESIDENTE = RESIDENTE_MB > 0
  ? Buffer.alloc(Math.round(RESIDENTE_MB * 1024 * 1024))
  : null;

// Toca paginas ya residentes, no asigna. Salta de 4 KiB en 4 KiB para forzar
// una pagina distinta en cada paso.
function tocarMemoria(kb) {
  if (!RESIDENTE || kb <= 0) return;
  const bytes = Math.min(Math.round(kb * 1024), RESIDENTE.length - 1);
  const pasos = Math.max(1, Math.floor(bytes / 4096));
  const base = Math.floor(Math.random() * Math.max(1, RESIDENTE.length - bytes));
  for (let i = 0; i < pasos; i++) {
    const off = base + i * 4096;
    if (off < RESIDENTE.length) RESIDENTE[off] = (RESIDENTE[off] + 1) & 0xff;
  }
}

// Ajusta el tamano de la respuesta al objetivo sorteado. Es la dimension de RED
// del perfil: `resp_body_size` ya se captura en la traza y hasta ahora era una
// columna casi constante.
function relleno(objeto) {
  if (RESP_BYTES_MEDIA <= 0) return objeto;
  const objetivo = Math.round(normal(RESP_BYTES_MEDIA, RESP_BYTES_SIGMA));
  const actual = Buffer.byteLength(JSON.stringify(objeto));
  const hueco = objetivo - actual - 15;          // coste de ,"_r":"" en JSON
  if (hueco > 0) objeto._r = 'x'.repeat(hueco);
  return objeto;
}

// ===========================================================================
// Llamadas aguas abajo
// ===========================================================================

// Node 18 no tiene AbortSignal.any (llego en 20.3).
function combinarSenales(a, b) {
  const ac = new AbortController();
  const pasar = () => ac.abort();
  for (const s of [a, b]) {
    if (!s) continue;
    if (s.aborted) { ac.abort(); break; }
    s.addEventListener('abort', pasar, { once: true });
  }
  return ac.signal;
}

// Mecanismo B — el plazo es propiedad de la ARISTA, no constante del codigo.
// Asi se puede declarar un llamador impaciente y otro paciente sobre el mismo
// destino, que es lo que produce firmas distintas ante la misma degradacion.
async function unaLlamada(call, reqId, signal) {
  const url = `http://${EGRESS_HOST}:${EGRESS_PORT}${call.path}`;
  const tms = parseInt(call.timeout_ms || 5000);
  const start = Date.now();
  try {
    const resp = await fetch(url, {
      headers: {
        'X-REQUEST-ID': reqId || '',
        'X-CONSUMER-ID': `${ZONE_ID}/${APP_NAME}-1`
      },
      signal: combinarSenales(signal, AbortSignal.timeout(tms))
    });
    return { target: call.target, status: resp.status, duration_ms: Date.now() - start };
  } catch (e) {
    return { target: call.target, status: 'ERROR', error: e.name || e.message,
             duration_ms: Date.now() - start };
  }
}

async function callDownstream(reqId, signal) {
  // El sorteo se hace UNA vez, antes de decidir el modo: ambos modos ven el
  // mismo conjunto de llamadas y la unica variable entre A y B es la
  // concurrencia. Y se hacen TODAS las elegidas aunque alguna falle, para que
  // `saltos_esperados` siga siendo el del manifiesto.
  const elegidas = DOWNSTREAM_CALLS.filter((c) => Math.random() < c.probability);
  if (elegidas.length === 0) return [];

  if (DOWNSTREAM_MODE === 'paralelo') {
    return await Promise.all(elegidas.map((c) => unaLlamada(c, reqId, signal)));
  }
  const results = [];
  for (const call of elegidas) results.push(await unaLlamada(call, reqId, signal));
  return results;
}

// ===========================================================================
// Estado compartido: cliente RESP minimo
// ===========================================================================
// Se habla RESP a pelo sobre `net` en vez de anadir el paquete `redis`: las
// unicas operaciones que la arista `shared-state` necesita son GET/SET/INCR, y
// meter una dependencia npm en la imagen del objeto de estudio anade codigo que
// no controlamos justo donde vamos a inyectar fallos.
const net = require('net');

function respDecodificada(buf) {
  const corte = buf.indexOf('\r\n');
  if (corte < 0) return undefined;
  const cabecera = buf.slice(0, corte);
  if (buf[0] === '+' || buf[0] === '-' || buf[0] === ':') return cabecera.slice(1);
  if (buf[0] === '$') {
    const len = parseInt(cabecera.slice(1), 10);
    if (len === -1) return null;
    const fin = corte + 2 + len + 2;
    if (buf.length < fin) return undefined;
    return buf.slice(corte + 2, corte + 2 + len);
  }
  return cabecera;
}

function redisCmd(host, port, args, signal) {
  return new Promise((resolve, reject) => {
    const sock = net.createConnection({ host, port });
    let buf = '';
    let cerrado = false;
    const fin = (fn, v) => { if (cerrado) return; cerrado = true; sock.destroy(); fn(v); };
    sock.setTimeout(SHARED_STATE_TIMEOUT_MS, () => fin(reject, new Error('timeout')));
    sock.on('error', (e) => fin(reject, e));
    sock.on('close', () => fin(reject, new Error('conexion cerrada sin respuesta')));
    if (signal) {
      if (signal.aborted) return fin(reject, new Error('abortado'));
      signal.addEventListener('abort', () => fin(reject, new Error('abortado')), { once: true });
    }
    sock.on('connect', () => {
      sock.write(`*${args.length}\r\n`
        + args.map((a) => `$${Buffer.byteLength(String(a))}\r\n${a}\r\n`).join(''));
    });
    sock.on('data', (d) => {
      buf += d.toString();
      const v = respDecodificada(buf);
      if (v !== undefined) fin(resolve, v);
    });
  });
}

async function tocarEstadoCompartido(signal) {
  if (!SHARED_STATE) return null;
  const { host, port = 6379, clave = 'estado', ops = ['incr'] } = SHARED_STATE;
  const start = Date.now();
  try {
    const salida = [];
    for (const op of ops) {
      if (op === 'incr')      salida.push(await redisCmd(host, port, ['INCR', clave], signal));
      else if (op === 'get')  salida.push(await redisCmd(host, port, ['GET', clave], signal));
      else if (op === 'set')  salida.push(await redisCmd(host, port, ['SET', clave, String(Date.now())], signal));
    }
    return { nodo: host, ops, duration_ms: Date.now() - start, ok: true };
  } catch (e) {
    // Un cache caido DEGRADA, no tumba: si tumbara, un fallo inyectado sobre el
    // nodo `cache` se veria en la traza como un 500 del servicio y no como lo
    // que es — perdida de estado compartido.
    return { nodo: host, ops, duration_ms: Date.now() - start, ok: false, error: e.message };
  }
}

// ===========================================================================
// Mecanismo A — shedding por saturacion
// ===========================================================================
// Rechazo rapido contra el limite de peticiones en vuelo. Es la pieza que
// produce la linea base de error NO NULA sin declarar ninguna probabilidad: con
// la carga sorteada de una normal y el limite justo sobre el codo, alguna
// rafaga lo cruza, y la tasa resultante sube y baja con el ciclo diario.
// La cabecera X-Shed distingue este 503 del de dependencia y del de deadline:
// sin ella son tres fallos distintos indistinguibles en la traza.
app.use((req, res, next) => {
  if (PROBE_PATHS.some((p) => req.path.endsWith(p))) return next();
  if (enVuelo >= MAX_EN_VUELO) {
    rechazadas++;
    res.set('Retry-After', '1');
    res.set('X-Shed', '1');
    return res.status(503).json({ error: 'sobrecarga', en_vuelo: enVuelo, max: MAX_EN_VUELO });
  }
  enVuelo++;
  let liberado = false;
  const liberar = () => { if (!liberado) { liberado = true; enVuelo--; } };
  res.on('finish', liberar);
  res.on('close', liberar);
  next();
});

// ===========================================================================
// Atencion de una peticion: trabajo -> estado -> aguas abajo -> politica
// ===========================================================================
async function atender(req, res, cuerpoBase) {
  const ac = new AbortController();
  const plazo = setTimeout(() => ac.abort(), DEADLINE_MS);
  const t0 = Date.now();
  try {
    await trabajar(normal(CARGA_MEDIA, CARGA_SIGMA) * UNIDAD_MS, ac.signal);
    tocarMemoria(normal(TOQUE_KB_MEDIA, TOQUE_KB_SIGMA));
    if (ac.signal.aborted) throw new Error('deadline');

    const estado = await tocarEstadoCompartido(ac.signal);
    // El catch de tocarEstadoCompartido absorbe el abort (un cache caido
    // DEGRADA, no tumba), asi que hay que volver a mirar la senal aqui: sin
    // esto un deadline vencido durante el estado compartido se registraria como
    // fallo de dependencia, que es otra causa.
    if (ac.signal.aborted) throw new Error('deadline');
    const downstream = await callDownstream(req.headers['x-request-id'], ac.signal);
    if (ac.signal.aborted) throw new Error('deadline');

    // Mecanismo D — propagacion. Hasta 2026-09-05 este resultado se serializaba
    // en el cuerpo y se respondia 200: el banco producia gray failure por
    // accidente y `cascading propagation` no tenia mecanismo.
    const fallidas = downstream.filter(
      (d) => d.status === 'ERROR' || (typeof d.status === 'number' && d.status >= 500));

    if (fallidas.length) {
      porDependencia++;
      if (POLITICA === 'estricta') {
        return res.status(503).json({ error: 'dependencia',
          fallidas: fallidas.map((f) => f.target) });
      }
      if (POLITICA === 'parcial') {
        // Gray failure DECLARADO: el status dice 200 y el tamano de respuesta
        // cae. Un modelo que solo mire la tasa de error no lo ve; uno que mire
        // resp_body_size si.
        res.set('X-Degradado', String(fallidas.length));
        return res.json({ parcial: true, degradado: fallidas.length });
      }
      // 'tolerante': sigue como si nada (el comportamiento de antes, ahora a proposito)
    }

    atendidas++;
    return res.json(relleno(Object.assign({}, cuerpoBase,
      { downstream_calls: downstream, shared_state: estado })));
  } catch (e) {
    if (ac.signal.aborted || e.message === 'deadline') {
      deadlines++;
      return res.status(503).json({ error: 'deadline', deadline_ms: DEADLINE_MS,
        transcurrido_ms: Date.now() - t0 });
    }
    console.log(`[${ZONE_ID}/${APP_NAME}] error no previsto: ${e.message}`);
    return res.status(500).json({ error: e.message });
  } finally {
    clearTimeout(plazo);
  }
}

// --- Datos de ejemplo ---
const mockProducts = [
  { id: 1, name: `${APP_NAME} Item A`, category: 'Electronics', price: 100 },
  { id: 2, name: `${APP_NAME} Item B`, category: 'Homeware', price: 20 },
  { id: 3, name: `${APP_NAME} Item C`, category: 'Apparel', price: 50 }
];
const mockOrders = [
  { id: 'ORD-001', product: `${APP_NAME} Item A`, qty: 2, status: 'confirmed' },
  { id: 'ORD-002', product: `${APP_NAME} Item C`, qty: 1, status: 'pending' }
];

// --- Rutas ---
const router = express.Router();

router.get('/', (req, res) => res.json({ message: `Welcome to ${APP_NAME}`, zone: ZONE_ID }));
router.get('/products', (req, res) => atender(req, res, { products: mockProducts }));
router.get('/checkout', (req, res) => atender(req, res, { orders: mockOrders, status: 'processed' }));
router.get('/validate', (req, res) =>
  atender(req, res, { valid: true, user: req.headers['x-consumer-id'] || 'anonymous' }));

router.get('/api/health', (req, res) => res.json({ status: 'UP', app: APP_NAME, zone: ZONE_ID }));

// Readiness: pasa a 503 en cuanto llega SIGTERM, para que el Service retire
// este endpoint ANTES de que dejemos de aceptar conexiones.
router.get('/api/ready', (req, res) => {
  if (shuttingDown) return res.status(503).json({ status: 'SHUTTING_DOWN', app: APP_NAME });
  res.json({ status: 'READY', app: APP_NAME, zone: ZONE_ID });
});

// Contadores para la calibracion (paso 6). Fuera del motor de comportamiento a
// proposito: hay que poder leerlo con el pod saturado.
router.get('/api/estado', (req, res) => res.json({
  app: APP_NAME, zona: ZONE_ID,
  en_vuelo: enVuelo, max_en_vuelo: MAX_EN_VUELO,
  atendidas, rechazadas, deadlines, por_dependencia: porDependencia,
  carga: { media: CARGA_MEDIA, sigma: CARGA_SIGMA, unidad_ms: UNIDAD_MS },
  deadline_ms: DEADLINE_MS, politica: POLITICA,
  residente_mb: RESIDENTE_MB, resp_bytes_media: RESP_BYTES_MEDIA
}));

const APP_PATH = process.env.APP_PATH || `/${APP_NAME}`;
app.use(APP_PATH, router);

// --- Arranque ---
let shuttingDown = false;

const server = app.listen(PORT, () => {
  console.log(`${APP_NAME} escuchando en ${PORT}, path ${APP_PATH}`);
  console.log(`  carga: media=${CARGA_MEDIA} sigma=${CARGA_SIGMA} unidad=${UNIDAD_MS}ms`
    + ` | max_en_vuelo=${MAX_EN_VUELO} deadline=${DEADLINE_MS}ms politica=${POLITICA}`);
  console.log(`  residente=${RESIDENTE_MB}MB toque=${TOQUE_KB_MEDIA}KB`
    + ` resp=${RESP_BYTES_MEDIA}±${RESP_BYTES_SIGMA}B`);
  console.log(`  aguas abajo (${DOWNSTREAM_MODE}): ${JSON.stringify(DOWNSTREAM_CALLS)}`);
});

// Detras de un sidecar Envoy las conexiones son keep-alive: si el servidor las
// cierra antes que el cliente, el proxy puede reintentar sobre un socket muerto
// y registrar un 503 que no corresponde a ningun fallo real.
server.keepAliveTimeout = parseInt(process.env.KEEPALIVE_TIMEOUT_MS || '65000');
server.headersTimeout = server.keepAliveTimeout + 5000;

// --- Apagado ordenado ---
// readiness a 503 -> espera de propagacion -> cierre del listener y drenado ->
// exit 0. Sin esto, cada rollout o desalojo cortaria peticiones a medio camino
// y esos errores entrarian en las trazas como si fueran fallos inyectados.
function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log(`[${ZONE_ID}/${APP_NAME}] ${signal}: readiness -> 503, drenando...`);

  const guard = setTimeout(() => {
    console.error(`[${ZONE_ID}/${APP_NAME}] drenado incompleto en ${SHUTDOWN_TIMEOUT_MS} ms`);
    if (typeof server.closeAllConnections === 'function') server.closeAllConnections();
    process.exit(0);
  }, SHUTDOWN_TIMEOUT_MS);
  guard.unref();

  setTimeout(() => {
    server.close(() => {
      console.log(`[${ZONE_ID}/${APP_NAME}] drenado completo, saliendo`);
      process.exit(0);
    });
  }, SHUTDOWN_DRAIN_DELAY_MS);
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
