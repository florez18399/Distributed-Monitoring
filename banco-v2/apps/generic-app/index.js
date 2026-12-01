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

const UNIDAD_MS    = parseFloat(process.env.UNIDAD_TRABAJO_MS || '10');

// ---------------------------------------------------------------------------
// D-2.7 / T-228 (2026-11-10) — LA UNIDAD DE COMPUTO
// ---------------------------------------------------------------------------
// `UNIDAD_TRABAJO_MS` ya no es una constante arbitraria: son 10 ms, la decima
// parte del periodo CFS de 100 ms con que el kernel reparte la cuota. Con eso
//
//     1 unidad            = 10 ms de CPU en el periodo = 100 miliCPU
//     limite(u/periodo)   = cuota del cgroup / 10 ms   = umbral.cpu / 100
//     funcion servicio(u) = carga.media
//
// quedan en LA MISMA unidad, que es lo que el modelo necesitaba para que
// "limite" y "lo que cuesta atender" sean comparables. El proceso NO conoce su
// `umbral.cpu` —es el limite del cgroup, no una perilla suya— asi que lo LEE
// del cgroup: es la fuente de verdad y ademas comprueba en vivo la afirmacion
// de D-2.7 de que `limits.cpu` ES la cuota CFS.
//
// cgroup v2:  /sys/fs/cgroup/cpu.max  ->  "<cuota_us|max> <periodo_us>"
// cgroup v1:  cpu.cfs_quota_us / cpu.cfs_period_us  (-1 = sin limite)
// Se lee UNA VEZ al arrancar: la cuota no cambia en caliente sin recrear el pod.
function leerCuotaCgroup() {
  const fs = require('fs');
  try {
    const txt = fs.readFileSync('/sys/fs/cgroup/cpu.max', 'utf8').trim().split(/\s+/);
    const periodo_us = parseInt(txt[1]);
    if (txt[0] === 'max') return { periodo_ms: periodo_us / 1000, cuota_ms: null, cgroup: 'v2' };
    return { periodo_ms: periodo_us / 1000, cuota_ms: parseInt(txt[0]) / 1000, cgroup: 'v2' };
  } catch (e) { /* no es v2; se prueba v1 */ }
  try {
    const q = parseInt(fs.readFileSync('/sys/fs/cgroup/cpu/cpu.cfs_quota_us', 'utf8'));
    const p = parseInt(fs.readFileSync('/sys/fs/cgroup/cpu/cpu.cfs_period_us', 'utf8'));
    return { periodo_ms: p / 1000, cuota_ms: q < 0 ? null : q / 1000, cgroup: 'v1' };
  } catch (e) {
    return { periodo_ms: null, cuota_ms: null, cgroup: 'desconocido' };
  }
}
const CUOTA = leerCuotaCgroup();

// Limite y funcion de servicio en unidades, mas la holgura `k` que las relaciona.
// `k` es la magnitud de B17: los periodos que tarda una peticion son 1/k, y el
// TAMANO del nodo se cancela, asi que es comparable entre nodos y arquitecturas.
// k >= 1  -> la peticion termina en su periodo y no hay ahogo ni latencia extra.
// k <  1  -> se queda a medias y espera el periodo siguiente: ahi empieza la senal.
function unidades() {
  const lim_u = CUOTA.cuota_ms === null ? null : CUOTA.cuota_ms / UNIDAD_MS;
  return {
    unidad_ms: UNIDAD_MS,
    periodo_ms: CUOTA.periodo_ms,
    cuota_ms: CUOTA.cuota_ms,
    cgroup: CUOTA.cgroup,
    limite_mcpu: CUOTA.cuota_ms === null || !CUOTA.periodo_ms
      ? null : Math.round(1000 * CUOTA.cuota_ms / CUOTA.periodo_ms),
    limite_u_periodo: lim_u,
    funcion_servicio_u: CARGA_MEDIA,
    holgura_k: lim_u === null || CARGA_MEDIA <= 0 ? null : lim_u / CARGA_MEDIA,
    trabajo_ms: CARGA_MEDIA * UNIDAD_MS
  };
}
// `let`: T-216 las mueve en caliente desde el actuador de campanas.
let CARGA_MEDIA    = parseFloat(process.env.CARGA_MEDIA  || '1.0');
let CARGA_SIGMA    = parseFloat(process.env.CARGA_SIGMA  || '0.25');
const REBANADA_MS  = parseFloat(process.env.REBANADA_MS  || '2');

// Mecanismo A — shedding. `let` a proposito: el fallo `configuration drift` de
// Fase 4 consiste en moverlo en caliente (T-216, actuador al final del fichero).
let MAX_EN_VUELO   = parseInt(process.env.MAX_EN_VUELO || '64');
// Mecanismo C — deadline propio. Generoso a proposito: asi el servicio que
// falla escribe SU fila de error, y el timeout del llamador (B) solo actua
// cuando ni siquiera este plazo se respeta, que es un fallo mas grave.
let DEADLINE_MS    = parseInt(process.env.DEADLINE_MS || '4000');
// Mecanismo D — politica de propagacion: estricta | parcial | tolerante.
let POLITICA       = (process.env.POLITICA_DEPENDENCIA || 'estricta').toLowerCase();

// Mecanismo E — conjunto residente. Se asigna AL ARRANCAR y por peticion solo
// se TOCA una porcion: asignar por peticion es lo unico que puede tumbar el
// banco (la memoria del host va al 66 %).
let RESIDENTE_MB     = parseFloat(process.env.RESIDENTE_MB || '0');
const TOQUE_KB_MEDIA = parseFloat(process.env.TOQUE_KB_MEDIA || '0');
const TOQUE_KB_SIGMA = parseFloat(process.env.TOQUE_KB_SIGMA || '0');

// Red: el tamano de respuesta tambien se sortea de una normal.
let RESP_BYTES_MEDIA   = parseInt(process.env.RESP_BYTES_MEDIA || '0');
// T-216(b) — BIZANTINO [Lamport-1982]. Porcentaje de respuestas correctas en todo
// salvo en su CONTENIDO. Arranca en 0: no es un comportamiento de linea base, es
// un fallo que una campana enciende.
let BIZANTINO_PCT      = parseFloat(process.env.BIZANTINO_PCT || '0');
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

let RESIDENTE = RESIDENTE_MB > 0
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

// T-216(b) — Corrupcion bizantina del CONTENIDO [Lamport-1982], [Avizienis-2004].
//
// POR QUE PRESERVA LA LONGITUD EN BYTES. Es el requisito de diseno, no un detalle
// de implementacion: si la corrupcion cambiara el tamano del cuerpo, la columna
// `resp_body_size` se moveria y el estadistico `resp_bytes_cv` del catalogo lo
// detectaria. Byzantine dejaria de ser lo que lo hace valioso para la tesis — el
// UNICO fallo que ningun estadistico de latencia, de error ni de tamano puede ver.
// Alterar digitos en sitio mantiene el JSON valido y el byte count identico.
//
// NO emite cabecera X-Causa, a proposito. Desde la traza es una respuesta sana:
// status 200, longitud normal, latencia normal. El unico ground truth es la
// ventana declarada por la campana y el contador interno de aqui abajo.
function bizantinizar(objeto) {
  if (BIZANTINO_PCT <= 0 || Math.random() * 100 >= BIZANTINO_PCT) return null;
  const s = JSON.stringify(objeto);
  const m = s.match(/:(\d+)([,}])/);
  if (!m) return null;                       // nada numerico que corromper
  const alterado = m[1].split('').map((d) => String((Number(d) + 7) % 10)).join('');
  if (alterado === m[1]) return null;
  bizantinos++;
  return s.replace(':' + m[1] + m[2], ':' + alterado + m[2]);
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
//
// E-2 (2026-09-09). X-Shed solo marcaba UNO de los tres. En la traza los tres
// llegaban como `status_response = 503` sin nada que los separase, asi que el
// estadistico "tasa de timeout/omission" del Eje 2 de Fase 5 no era calculable y
// el ground truth de Fase 4 quedaba ambiguo (R-4): un 503 por shedding es
// saturacion, uno por deadline es lentitud propia y uno por dependencia es
// propagacion — tres fenomenos distintos con la misma firma.
// Ahora TODA respuesta no-normal lleva `X-Causa`, que Envoy registra en la
// columna `causa_error`. Cinco valores: shed | deadline | dependencia |
// degradado | interno. Vacio = respuesta normal.
app.use((req, res, next) => {
  if (PROBE_PATHS.some((p) => req.path.endsWith(p))) return next();
  if (enVuelo >= MAX_EN_VUELO) {
    rechazadas++;
    res.set('Retry-After', '1');
    res.set('X-Shed', '1');
    res.set('X-Causa', 'shed');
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
        res.set('X-Causa', 'dependencia');
        return res.status(503).json({ error: 'dependencia',
          fallidas: fallidas.map((f) => f.target) });
      }
      if (POLITICA === 'parcial') {
        // Gray failure DECLARADO: el status dice 200 y el tamano de respuesta
        // cae. Un modelo que solo mire la tasa de error no lo ve; uno que mire
        // resp_body_size si.
        res.set('X-Degradado', String(fallidas.length));
        // `degradado` es la falla GRIS: status 200 y cuerpo recortado. Marcarla
        // en la traza es lo que permite construir el ground truth del mecanismo
        // D sin depender de un umbral sobre resp_body_size.
        res.set('X-Causa', 'degradado');
        return res.json({ parcial: true, degradado: fallidas.length });
      }
      // 'tolerante': sigue como si nada (el comportamiento de antes, ahora a proposito)
    }

    atendidas++;
    const cuerpo = relleno(Object.assign({}, cuerpoBase,
      { downstream_calls: downstream, shared_state: estado }));
    const corrupto = bizantinizar(cuerpo);
    if (corrupto !== null) return res.type('application/json').send(corrupto);
    return res.json(cuerpo);
  } catch (e) {
    if (ac.signal.aborted || e.message === 'deadline') {
      deadlines++;
      res.set('X-Causa', 'deadline');
      return res.status(503).json({ error: 'deadline', deadline_ms: DEADLINE_MS,
        transcurrido_ms: Date.now() - t0 });
    }
    console.log(`[${ZONE_ID}/${APP_NAME}] error no previsto: ${e.message}`);
    res.set('X-Causa', 'interno');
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
// E-4. El generador manda POST en el estado CHECKOUT: da un segundo valor a
// `tipo_operacion`, que llevaba 2,5 millones de filas siendo constante, y hace
// de `req_body_size` una variable. El cuerpo se descarta a proposito — el objeto
// de estudio es la traza, no la logica de negocio.
router.post('/checkout', (req, res) => atender(req, res, { orders: mockOrders, status: 'processed' }));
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
  bizantinos,   // T-216(b): invisible en la traza; aqui esta la unica cuenta
  carga: { media: CARGA_MEDIA, sigma: CARGA_SIGMA, unidad_ms: UNIDAD_MS },
  // T-228: limite y funcion de servicio EN LA MISMA UNIDAD, con la cuota leida
  // del cgroup. `holgura_k` es la magnitud que B17 declara (D-2.10).
  unidades: unidades(),
  deadline_ms: DEADLINE_MS, politica: POLITICA,
  residente_mb: RESIDENTE_MB, resp_bytes_media: RESP_BYTES_MEDIA,
  bizantino_pct: BIZANTINO_PCT,
  aristas: DOWNSTREAM_CALLS.map((c) => ({ target: c.target, probability: c.probability,
    timeout_ms: c.timeout_ms })),
  perillas_modificadas: historial.length > 0
}));


// ===========================================================================
// T-216 — Actuador de campanas (mecanismo G): perillas del motor en caliente
// ===========================================================================
// Un solo mecanismo para tres usos que el plan trataba por separado:
// configuration drift (Fase 4), rampa de I(t) (Fase 2 §2.2) y control de
// escritura de la interfaz (Fase 8 §8.2).
//
// POR QUE UN LISTENER APARTE EN 127.0.0.1. Si las perillas colgaran del router
// principal, cada orden del actuador pasaria por Envoy y escribiria una fila en
// banco.trazas: el instrumento contaminaria el objeto de estudio (la leccion de
// la superficie expuesta, BITACORA §23.5). Ligado a 127.0.0.1 y a un puerto que
// ni Envoy ni el Service publican, solo es alcanzable con `kubectl exec` dentro
// del pod — que es exactamente lo que hace `tools/campanas/ejecutar-campana.py`.
//
// Vocabulario CERRADO, el mismo que valida `esquema-campana.json`. `umbral.cpu`
// no es una perilla del proceso sino del cgroup: se rechaza con la alternativa.
const ADMIN_PORT = parseInt(process.env.ADMIN_PORT || '8082');
let bizantinos = 0;
const historial = [];
const INICIAL = {
  'carga.media': CARGA_MEDIA, 'carga.sigma': CARGA_SIGMA,
  'umbral.en_vuelo': MAX_EN_VUELO, 'umbral.deadline_ms': DEADLINE_MS,
  'memoria.residente_mb': RESIDENTE_MB, 'red.resp_bytes_media': RESP_BYTES_MEDIA,
  'politica_dependencia': POLITICA, 'bizantino.pct': BIZANTINO_PCT,
  aristas: DOWNSTREAM_CALLS.map((c) => ({ target: c.target, probability: c.probability,
    timeout_ms: c.timeout_ms }))
};

function perillasActuales() {
  return {
    'carga.media': CARGA_MEDIA, 'carga.sigma': CARGA_SIGMA,
    'umbral.en_vuelo': MAX_EN_VUELO, 'umbral.deadline_ms': DEADLINE_MS,
    'memoria.residente_mb': RESIDENTE_MB, 'red.resp_bytes_media': RESP_BYTES_MEDIA,
    'politica_dependencia': POLITICA, 'bizantino.pct': BIZANTINO_PCT,
    aristas: DOWNSTREAM_CALLS.map((c) => ({ target: c.target, probability: c.probability,
      timeout_ms: c.timeout_ms }))
  };
}

function numero(v, min, max, entero) {
  const x = Number(v);
  if (!Number.isFinite(x) || x < min || x > max) throw new Error(`fuera de rango [${min}, ${max}]: ${v}`);
  return entero ? Math.round(x) : x;
}

function arista(destino) {
  const c = DOWNSTREAM_CALLS.find((d) => d.target === destino);
  if (!c) throw new Error(`${APP_NAME} no tiene arista hacia '${destino}'`);
  return c;
}

// Devuelve [antes, despues]. Lanza con un mensaje legible si la orden no aplica.
function aplicarPerilla(perilla, valor, destino) {
  switch (perilla) {
    case 'carga.media': { const a = CARGA_MEDIA; CARGA_MEDIA = numero(valor, 0, 100); return [a, CARGA_MEDIA]; }
    case 'carga.sigma': { const a = CARGA_SIGMA; CARGA_SIGMA = numero(valor, 0, 100); return [a, CARGA_SIGMA]; }
    case 'umbral.en_vuelo': { const a = MAX_EN_VUELO; MAX_EN_VUELO = numero(valor, 1, 10000, true); return [a, MAX_EN_VUELO]; }
    case 'bizantino.pct': { const a = BIZANTINO_PCT; BIZANTINO_PCT = numero(valor, 0, 100, false); return [a, BIZANTINO_PCT]; }
    case 'umbral.deadline_ms': { const a = DEADLINE_MS; DEADLINE_MS = numero(valor, 50, 600000, true); return [a, DEADLINE_MS]; }
    case 'red.resp_bytes_media': { const a = RESP_BYTES_MEDIA; RESP_BYTES_MEDIA = numero(valor, 0, 10 * 1024 * 1024, true); return [a, RESP_BYTES_MEDIA]; }
    case 'politica_dependencia': {
      const v = String(valor).toLowerCase();
      if (!['estricta', 'parcial', 'tolerante'].includes(v)) throw new Error(`politica invalida: ${valor}`);
      const a = POLITICA; POLITICA = v; return [a, POLITICA];
    }
    case 'memoria.residente_mb': {
      const a = RESIDENTE_MB; RESIDENTE_MB = numero(valor, 0, 4096);
      // Reasignar (no crecer en sitio): el conjunto residente nuevo sustituye al
      // viejo y el GC libera el anterior. Contra `limits.memory` es mecanismo E.
      RESIDENTE = RESIDENTE_MB > 0 ? Buffer.alloc(Math.round(RESIDENTE_MB * 1024 * 1024), 1) : null;
      return [a, RESIDENTE_MB];
    }
    case 'arista.timeout_ms': { const c = arista(destino); const a = c.timeout_ms; c.timeout_ms = numero(valor, 50, 600000, true); return [a, c.timeout_ms]; }
    case 'arista.probability': { const c = arista(destino); const a = c.probability; c.probability = numero(valor, 0, 1); return [a, c.probability]; }
    case 'umbral.cpu':
      throw new Error("umbral.cpu es el limite del cgroup, no una perilla del proceso: usar actuador 'chaos-mesh' (StressChaos) o 'manifiesto'");
    default:
      throw new Error(`perilla desconocida: ${perilla}`);
  }
}

const admin = express();
admin.use(express.json());
admin.get('/perillas', (req, res) => res.json({
  app: APP_NAME, zona: ZONE_ID, actuales: perillasActuales(), iniciales: INICIAL,
  historial: historial.slice(-50)
}));
// Cuerpo: { campana, evento, cambios: [ { perilla, valor, destino? } ] }. Todo o
// nada: si un cambio no aplica, se deshacen los anteriores de la misma orden.
admin.post('/perillas', (req, res) => {
  const { campana = '', evento = '', cambios = [] } = req.body || {};
  const hechos = [];
  try {
    for (const c of cambios) {
      const [antes, despues] = aplicarPerilla(c.perilla, c.valor, c.destino);
      hechos.push({ perilla: c.perilla, destino: c.destino, antes, despues });
    }
  } catch (e) {
    for (const h of hechos.reverse()) {
      try { aplicarPerilla(h.perilla, h.antes, h.destino); } catch (_) { /* ya validado */ }
    }
    return res.status(400).json({ error: e.message, aplicados: 0 });
  }
  const t = new Date().toISOString();
  for (const h of hechos) historial.push({ t, campana, evento, ...h });
  console.log(`[${ZONE_ID}/${APP_NAME}] T-216 ${campana}/${evento}: ${JSON.stringify(hechos)}`);
  res.json({ aplicados: hechos.length, cambios: hechos, actuales: perillasActuales() });
});
// Vuelve al estado del manifiesto. Es lo que el ejecutor llama al terminar un
// evento y, pase lo que pase, al terminar la campana.
admin.post('/restaurar', (req, res) => {
  const { campana = '', evento = '' } = req.body || {};
  const orden = [
    ['carga.media', INICIAL['carga.media']], ['carga.sigma', INICIAL['carga.sigma']],
    ['umbral.en_vuelo', INICIAL['umbral.en_vuelo']], ['umbral.deadline_ms', INICIAL['umbral.deadline_ms']],
    ['red.resp_bytes_media', INICIAL['red.resp_bytes_media']], ['politica_dependencia', INICIAL['politica_dependencia']],
    ['bizantino.pct', INICIAL['bizantino.pct']]
  ];
  if (RESIDENTE_MB !== INICIAL['memoria.residente_mb']) orden.push(['memoria.residente_mb', INICIAL['memoria.residente_mb']]);
  const hechos = [];
  for (const [p, v] of orden) {
    const [antes, despues] = aplicarPerilla(p, v);
    if (antes !== despues) hechos.push({ perilla: p, antes, despues });
  }
  for (const ini of INICIAL.aristas) {
    for (const [p, campo] of [['arista.timeout_ms', 'timeout_ms'], ['arista.probability', 'probability']]) {
      if (ini[campo] === undefined) continue;
      const [antes, despues] = aplicarPerilla(p, ini[campo], ini.target);
      if (antes !== despues) hechos.push({ perilla: p, destino: ini.target, antes, despues });
    }
  }
  const t = new Date().toISOString();
  for (const h of hechos) historial.push({ t, campana, evento, restaurado: true, ...h });
  res.json({ restaurados: hechos.length, cambios: hechos, actuales: perillasActuales() });
});
const adminServer = admin.listen(ADMIN_PORT, '127.0.0.1', () =>
  console.log(`  actuador T-216 en 127.0.0.1:${ADMIN_PORT} (no publicado, fuera de Envoy)`));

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

  adminServer.close();
  setTimeout(() => {
    server.close(() => {
      console.log(`[${ZONE_ID}/${APP_NAME}] drenado completo, saliendo`);
      process.exit(0);
    });
  }, SHUTDOWN_DRAIN_DELAY_MS);
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
