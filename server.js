const express = require('express');
const cors = require('cors');
const WebSocket = require('ws');

const app = express();

const PORT       = process.argv[2] || 4000;
const PUBLIC_URL = process.argv[3];

if (!PUBLIC_URL) {
    console.log('uso: node index.js {PUERTO} {URL_NGROK}');
    process.exit(1);
}

const WORKER_ID = 'worker-duban-55223048';

const CAPABILITIES = ['vector_distance', 'http_latency', 'math_compute'];

const PULSE_INTERVAL = 3000;  
const PULSE_TIMEOUT  = 8000;   
const RECONNECT_DELAY = 3000;

let coordinators        = [];  
let currentLeader       = null; 
let ws                  = null;
let pulseInterval       = null;
let isReconnecting      = false;
let coordinatorStatus   = 'Desconectado';
let lastHeartbeat       = null;
let missedPulses        = 0;
let taskHistory         = [];    

app.use(cors());
app.use(express.json());


function send(socket, type, data) {
    if (!socket || socket.readyState !== WebSocket.OPEN) return;
    socket.send(JSON.stringify({ type, data }));
}


function execVectorDistance(payload) {
    const { a, b } = payload;
    if (!Array.isArray(a) || !Array.isArray(b)) throw new Error('Se requieren vectores a y b');
    const distance = Math.sqrt(Math.pow(b[0] - a[0], 2) + Math.pow(b[1] - a[1], 2));
    return { distance };
}

async function execHttpLatency(payload) {
    const { url } = payload;
    if (!url) throw new Error('Se requiere url');
    const start = Date.now();
    await fetch(url, { method: 'HEAD' }).catch(() => fetch(url));
    const ms = Date.now() - start;
    return { ms };
}

 function execMathCompute(payload) {
    const { operation, a, b } = payload;
    let result;
    if (operation === 'add') result = a + b;
    else if (operation === 'sub') result = a - b;
    else if (operation === 'mul') result = a * b;
    else if (operation === 'div') {
        if (b === 0) throw new Error('División por cero');
        result = a / b;
    } else throw new Error('Operación no soportada: ' + operation);
    return { result };
}

async function executeTask(type, payload) {
    if (type === 'vector_distance') return execVectorDistance(payload);
    if (type === 'http_latency')    return execHttpLatency(payload);
    if (type === 'math_compute')    return execMathCompute(payload);
    throw new Error('Capacidad no soportada: ' + type);
} 
async function handleMessage(msg) {
    let parsed;
    try {
        parsed = JSON.parse(msg.toString());
    } catch (e) {
        console.error('Error parseando mensaje:', e.message);
        return;
    }

    const { type, data } = parsed;
    console.log(`[MSG] type=${type}`, data);

    switch (type) {

         case 'welcome': {
            if (data.leader) {
                currentLeader = data.leader;
                console.log(`[LEADER] líder actual: ${currentLeader.id} → ${currentLeader.url}`);
            }
             if (Array.isArray(data.knownPeers)) {
                data.knownPeers.forEach(peer => {
                    if (peer.url && !coordinators.find(c => c.url === peer.url)) {
                        coordinators.push({ id: peer.id, url: peer.url });
                        console.log(`[PEER] aprendido: ${peer.id} → ${peer.url}`);
                    }
                });
            }
            break;
        }

         case 'redirect': {
            console.log(`[REDIRECT] líder real: ${data.leaderId} → ${data.leaderUrl}`);
            currentLeader = { id: data.leaderId, url: data.leaderUrl, priority: data.priority };

             const leaderWs = data.leaderUrl.replace(/^http/, 'ws');
            if (!coordinators.find(c => c.url === leaderWs)) {
                coordinators.push({ id: data.leaderId, url: leaderWs });
            }

             if (ws) ws.terminate();
            isReconnecting = false;
            connectTo(leaderWs);
            break;
        }

         case 'task-assign': {
            const { taskId, type: taskType, payload } = data;
            console.log(`[TASK] recibida: ${taskId} tipo=${taskType}`);

            try {
                const result = await executeTask(taskType, payload);
                console.log(`[TASK] completada: ${taskId}`, result);

                taskHistory.unshift({
                    taskId, type: taskType, status: 'ok',
                    result, time: new Date().toLocaleTimeString('es-CO')
                });
                if (taskHistory.length > 50) taskHistory.pop();

                send(ws, 'task-result', { taskId, status: 'ok', result });
            } catch (err) {
                console.error(`[TASK] error en ${taskId}:`, err.message);

                taskHistory.unshift({
                    taskId, type: taskType, status: 'error',
                    error: err.message, time: new Date().toLocaleTimeString('es-CO')
                });
                if (taskHistory.length > 50) taskHistory.pop();

                send(ws, 'task-result', { taskId, status: 'error', error: err.message });
            }
            break;
        }

         case 'leader-announce': {
            currentLeader = { id: data.leaderId, url: data.leaderUrl, priority: data.priority };
            console.log(`[LEADER] nuevo líder: ${currentLeader.id}`);
            break;
        }

         case 'backups-update': {
            if (Array.isArray(data.backups)) {
                data.backups.forEach(b => {
                    const url = (b.url || '').replace(/^http/, 'ws');
                    if (url && !coordinators.find(c => c.url === url)) {
                        coordinators.push({ id: b.id || 'unknown', url });
                        console.log(`[BACKUP] aprendido: ${url}`);
                    }
                });
            }
            break;
        }

         case 'register': {
            if (Array.isArray(data.coordinators)) {
                data.coordinators.forEach(c => {
                    const url = (c.url || '').replace(/^https:\/\//, 'wss://').replace(/^http:\/\//, 'ws://');
                    if (url && !coordinators.find(x => x.url === url)) {
                        coordinators.push({ id: c.id || 'unknown', url });
                        console.log(`[REGISTER-RESP] coordinador aprendido: ${url}`);
                    }
                });
            }
            break;
        }

         case 'dashboard_data': {
             if (Array.isArray(data.peers)) {
                data.peers.forEach(p => {
                    const url = (p.url || '').replace(/^https:\/\//, 'wss://').replace(/^http:\/\//, 'ws://');
                    if (url && !coordinators.find(x => x.url === url)) {
                        coordinators.push({ id: p.id || 'unknown', url });
                        console.log(`[PEER] backup aprendido de dashboard_data: ${url}`);
                    }
                });
            }
             if (data.leader) {
                const leaderUrl = (data.leader.url || '').replace(/^https:\/\//, 'wss://').replace(/^http:\/\//, 'ws://');
                currentLeader = { id: data.leader.id, url: leaderUrl, priority: data.leader.priority };
            }
            break;
        }

        case 'error': {
            console.error(`[ERROR del coordinador]`, data.message);
            break;
        }

        default:
            console.log(`[MSG ignorado] type=${type}`);
    }
}

 
function register() {
    send(ws, 'register', {
        id: WORKER_ID,
        url: PUBLIC_URL,
        capabilities: CAPABILITIES
    });
    console.log(`[REGISTER] enviado a ${getCurrentCoordinatorUrl()}`);
}

function sendPulse() {
    if (!ws || ws.readyState !== WebSocket.OPEN) {
        missedPulses++;
        console.warn(`[PULSE] fallo #${missedPulses}`);
        if (missedPulses >= 3) {
            console.log('[PULSE] 3 pulsos perdidos → failover');
            missedPulses = 0;
            if (pulseInterval) { clearInterval(pulseInterval); pulseInterval = null; }
            handleFailover();
        }
        return;
    }

     const load = parseFloat((Math.random() * 0.5).toFixed(2));
    send(ws, 'pulse', { id: WORKER_ID, load });
    lastHeartbeat = Date.now();
    missedPulses = 0;
}

 
function getCurrentCoordinatorUrl() {
    if (ws && ws._url) return ws._url;
    return coordinators[0]?.url || '—';
}

function connectTo(url) {
    if (isReconnecting) return;

     const wsUrl = url.replace(/^https:\/\//, 'wss://').replace(/^http:\/\//, 'ws://');

    console.log(`[CONNECT] conectando a ${wsUrl}`);
    coordinatorStatus = 'Conectando';

    const socket = new WebSocket(wsUrl);
    socket._url = wsUrl;

    socket.on('open', () => {
        console.log(`[CONNECT] ✓ conectado a ${wsUrl}`);
        ws = socket;
        coordinatorStatus = 'Conectado';
        isReconnecting = false;
        missedPulses = 0;

        register();

        if (pulseInterval) clearInterval(pulseInterval);
        pulseInterval = setInterval(sendPulse, PULSE_INTERVAL);
    });

    socket.on('message', handleMessage);

    socket.on('close', () => {
        console.log(`[CONNECT] ✗ desconectado de ${wsUrl}`);
        if (ws === socket) {
            ws = null;
            coordinatorStatus = 'Desconectado';
            if (pulseInterval) { clearInterval(pulseInterval); pulseInterval = null; }
            handleFailover();
        }
    });

    socket.on('error', (err) => {
        console.error(`[CONNECT] error en ${wsUrl} →`, err.message);
    });
}
 
function handleFailover() {
    if (isReconnecting) return;
    isReconnecting = true;

    const snapshot = [...coordinators];
    let attempts = 0;

    console.log(`[FAILOVER] iniciando. Coordinadores conocidos: ${snapshot.length}`);
    coordinatorStatus = 'Failover';

    function tryNext() {
        if (attempts >= snapshot.length) {
            console.log(`[FAILOVER] todos fallaron. Esperando ${RECONNECT_DELAY}ms...`);
            coordinatorStatus = 'Sin coordinador';
            isReconnecting = false;
            setTimeout(() => {
                if (coordinators.length > 0) connectTo(coordinators[0].url);
            }, RECONNECT_DELAY);
            return;
        }

        const candidate = snapshot[attempts];
        attempts++;

         if (ws && ws._url === candidate.url) { tryNext(); return; }

        console.log(`[FAILOVER] probando (${attempts}/${snapshot.length}) → ${candidate.url}`);

        const wsUrl = candidate.url.replace(/^https:\/\//, 'wss://').replace(/^http:\/\//, 'ws://');
        const testWs = new WebSocket(wsUrl);
        testWs._url = wsUrl;

        const timeout = setTimeout(() => {
            testWs.terminate();
            console.log(`[FAILOVER] timeout → ${wsUrl}`);
            tryNext();
        }, 3000);

        testWs.on('open', () => {
            clearTimeout(timeout);
            console.log(`[FAILOVER] ✓ exitoso → ${wsUrl}`);

            ws = testWs;
            ws._url = wsUrl;
            isReconnecting = false;
            coordinatorStatus = 'Conectado';
            missedPulses = 0;

            register();

            if (pulseInterval) clearInterval(pulseInterval);
            pulseInterval = setInterval(sendPulse, PULSE_INTERVAL);

            ws.on('message', handleMessage);

            ws.on('close', () => {
                console.log(`[FAILOVER] ✗ desconectado de ${wsUrl}`);
                if (ws === testWs) {
                    ws = null;
                    coordinatorStatus = 'Desconectado';
                    if (pulseInterval) { clearInterval(pulseInterval); pulseInterval = null; }
                    handleFailover();
                }
            });

            ws.on('error', (err) => {
                console.error(`[FAILOVER] error en ${wsUrl} →`, err.message);
            });
        });

        testWs.on('error', () => {
            clearTimeout(timeout);
            console.log(`[FAILOVER] no disponible → ${wsUrl}`);
            tryNext();
        });
    }

    tryNext();
}
 
app.post('/add-coordinator', (req, res) => {
    const { url, id: coordId } = req.body;
    if (!url) return res.status(400).json({ error: 'URL requerida' });
    const wsUrl = url.replace(/^https:\/\//, 'wss://').replace(/^http:\/\//, 'ws://');
    if (!coordinators.find(c => c.url === wsUrl)) {
        coordinators.push({ id: coordId || 'manual', url: wsUrl });
        console.log(`[API] coordinador agregado manualmente: ${wsUrl}`);
    }
    res.json({ message: 'Coordinador agregado', coordinators });
});

app.post('/connect', (req, res) => {
    const { url } = req.body;
    if (!url) return res.status(400).json({ error: 'URL requerida' });
    if (ws) ws.terminate();
    isReconnecting = false;
    connectTo(url);
    res.json({ message: 'Conectando a ' + url });
});

app.post('/disconnect', (req, res) => {
     if (pulseInterval) { clearInterval(pulseInterval); pulseInterval = null; }
     isReconnecting = true;
     if (ws) { ws.terminate(); ws = null; }
    coordinatorStatus = 'Desconectado';
    console.log('[DISCONNECT] worker desconectado manualmente. Reconexión bloqueada.');
    res.json({ message: 'Desconectado correctamente' });
});

app.get('/status', (req, res) => {
    res.json({
        worker: {
            id: WORKER_ID,
            port: PORT,
            publicUrl: PUBLIC_URL,
            capabilities: CAPABILITIES
        },
        coordinator: {
            current: ws?._url || null,
            status: coordinatorStatus,
            lastHeartbeat,
            leader: currentLeader,
            knownCoordinators: coordinators
        },
        tasks: taskHistory
    });
});

 
app.get('/', (req, res) => {
    res.send(`<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1.0"/>
<title>Worker · duban-55223048</title>
<link href="https://fonts.googleapis.com/css2?family=DM+Mono:wght@400;500&family=Fraunces:ital,wght@0,300;0,600;1,300&display=swap" rel="stylesheet"/>
<style>
*,*::before,*::after{box-sizing:border-box;margin:0;padding:0}
:root{
  --bg:#f5f3ee;--surface:#fff;--surface2:#faf9f6;--border:#e8e4dc;
  --text:#1a1814;--text-s:#6b6560;--text-m:#a09890;
  --accent:#2d6a4f;--accent-l:#e8f5ef;--green:#52b788;
  --warn:#bc4749;--warn-l:#fdf0f0;
  --yellow:#e9c46a;--yellow-l:#fdf8e8;
  --radius:12px;--rsm:8px;
  --shadow:0 1px 3px rgba(0,0,0,.06),0 4px 16px rgba(0,0,0,.04);
}
body{font-family:'DM Mono',monospace;background:var(--bg);color:var(--text);min-height:100vh}

 header{background:var(--surface);border-bottom:1px solid var(--border);padding:16px 36px;display:flex;align-items:center;justify-content:space-between;position:sticky;top:0;z-index:100}
.hl{display:flex;align-items:baseline;gap:12px}
header h1{font-family:'Fraunces',serif;font-weight:600;font-size:21px;letter-spacing:-.5px}
header h1 span{font-style:italic;font-weight:300;color:var(--accent)}
.wid{font-size:11px;color:var(--text-m);background:var(--surface2);border:1px solid var(--border);padding:3px 10px;border-radius:20px}
.live{display:flex;align-items:center;gap:7px;font-size:11px;color:var(--text-s)}
.ldot{width:7px;height:7px;border-radius:50%;background:var(--green);animation:ldot 2s ease-in-out infinite}
@keyframes ldot{0%,100%{opacity:1;transform:scale(1)}50%{opacity:.3;transform:scale(.6)}}

 main{max-width:1240px;margin:0 auto;padding:28px 36px;display:grid;grid-template-columns:1fr 1fr 340px;grid-template-rows:auto auto auto;gap:16px}

 .card{background:var(--surface);border:1px solid var(--border);border-radius:var(--radius);box-shadow:var(--shadow);overflow:hidden}
.ch{padding:14px 20px 12px;border-bottom:1px solid var(--border);display:flex;align-items:center;justify-content:space-between}
.ct{font-family:'Fraunces',serif;font-size:13px;font-weight:600}
.cb{padding:16px 20px}

 .sb{display:inline-flex;align-items:center;gap:5px;padding:4px 11px;border-radius:20px;font-size:11px;font-weight:500;transition:all .3s}
.sb.connected{background:var(--accent-l);color:var(--accent);border:1px solid #b7e0c9}
.sb.disconnected{background:var(--warn-l);color:var(--warn);border:1px solid #f5c0c0}
.sb.connecting{background:var(--yellow-l);color:#8a6200;border:1px solid #f0d88a}
.sb.failover{background:#fff3e0;color:#e65100;border:1px solid #ffcc80}
.sd{width:6px;height:6px;border-radius:50%;background:currentColor}

 .stat-grid{display:grid;gap:12px}
.stat-grid.c2{grid-template-columns:1fr 1fr}
.stat-grid.c3{grid-template-columns:1fr 1fr 1fr}
.sb-block{padding:12px 14px;background:var(--surface2);border:1px solid var(--border);border-radius:var(--rsm)}
.sl{font-size:10px;text-transform:uppercase;letter-spacing:1.1px;color:var(--text-m);margin-bottom:6px}
.sv{font-size:12px;font-weight:500;word-break:break-all;line-height:1.4}

 .hb-card{grid-column:3/4;grid-row:1/4}
.hb-card .cb{display:flex;flex-direction:column;gap:14px}
.hb-disp{background:var(--surface2);border:1px solid var(--border);border-radius:var(--rsm);padding:18px;text-align:center}
.hb-t{font-family:'Fraunces',serif;font-size:36px;font-weight:300;color:var(--accent);letter-spacing:-1px;line-height:1;margin-bottom:3px}
.hb-l{font-size:10px;text-transform:uppercase;letter-spacing:1.4px;color:var(--text-m)}
.pt-wrap{display:flex;flex-direction:column;gap:5px}
.pt-label{display:flex;justify-content:space-between;font-size:10px;color:var(--text-m)}
.pt-track{height:3px;background:var(--border);border-radius:2px;overflow:hidden}
.pt-fill{height:100%;background:var(--green);border-radius:2px;width:0%;transition:width .1s linear}
.ph{display:flex;gap:2px;align-items:flex-end;height:40px}
.pb{flex:1;background:var(--border);border-radius:2px;min-height:3px;transition:all .3s}
.pb.ok{background:var(--green)}
.pb.fail{background:var(--warn)}
.hb-el{padding:9px 12px;background:var(--surface2);border:1px solid var(--border);border-radius:var(--rsm);font-size:11px;display:flex;justify-content:space-between;align-items:center}

 .coord-card{grid-column:1/2;grid-row:2/3}
.cl{display:flex;flex-direction:column;gap:7px}
.ci{display:flex;align-items:center;gap:10px;padding:10px 12px;background:var(--surface2);border:1px solid var(--border);border-radius:var(--rsm);transition:all .2s;font-size:11px}
.ci.active{background:var(--accent-l);border-color:#b7e0c9}
.ci.leader{background:#fff8e8;border-color:#f0d88a}
.ci-idx{font-size:10px;color:var(--text-m);min-width:18px}
.ci-url{flex:1;word-break:break-all;font-size:11px}
.ci-tag{font-size:10px;padding:2px 7px;border-radius:8px;white-space:nowrap}
.ci-tag.activo{background:var(--accent);color:white}
.ci-tag.lider{background:var(--yellow);color:#333}
.ci-tag.backup{background:var(--border);color:var(--text-s)}

.task-card{grid-column:2/3;grid-row:2/3}
.tl{display:flex;flex-direction:column;gap:7px;max-height:220px;overflow-y:auto}
.ti{padding:10px 12px;border-radius:var(--rsm);border:1px solid var(--border);background:var(--surface2);font-size:11px;animation:fs .25s ease}
.ti.ok{border-color:#b7e0c9;background:var(--accent-l)}
.ti.error{border-color:#f5c0c0;background:var(--warn-l)}
.ti-header{display:flex;justify-content:space-between;margin-bottom:4px}
.ti-id{font-weight:500}
.ti-time{color:var(--text-m)}
.ti-detail{color:var(--text-s)}

.log-card{grid-column:1/3;grid-row:3/4}
.log-tabs{display:flex;border-bottom:1px solid var(--border)}
.tab{padding:9px 18px;font-family:'DM Mono',monospace;font-size:11px;cursor:pointer;border:none;background:transparent;color:var(--text-m);border-bottom:2px solid transparent;margin-bottom:-1px;transition:all .2s}
.tab.active{color:var(--accent);border-bottom-color:var(--accent)}
.tp{display:none}
.tp.active{display:block}
.lc{height:210px;overflow-y:auto;padding:9px;background:var(--surface2);border-radius:var(--rsm);border:1px solid var(--border)}
.lc::-webkit-scrollbar{width:3px}
.lc::-webkit-scrollbar-thumb{background:var(--border);border-radius:2px}
.le{display:flex;gap:9px;padding:4px 0;border-bottom:1px solid var(--border);animation:fs .25s ease;font-size:11px;line-height:1.5}
.le:last-child{border-bottom:none}
@keyframes fs{from{opacity:0;transform:translateY(-3px)}to{opacity:1;transform:translateY(0)}}
.lt{color:var(--text-m);min-width:68px}
.lty{min-width:55px;font-size:10px;font-weight:500;padding:1px 5px;border-radius:4px;text-align:center;align-self:flex-start;margin-top:1px}
.lty.info{background:#e8f4fd;color:#1565c0}
.lty.ok{background:var(--accent-l);color:var(--accent)}
.lty.error{background:var(--warn-l);color:var(--warn)}
.lty.warn{background:var(--yellow-l);color:#8a6200}
.lm{flex:1}

.fi{padding:10px;background:var(--warn-l);border:1px solid #f5c0c0;border-radius:var(--rsm);margin-bottom:7px;font-size:11px}
.fh{display:flex;justify-content:space-between;margin-bottom:5px}
.fn{font-weight:500;color:var(--warn)}
.ft{color:var(--text-m)}
.fd{color:var(--text-s);line-height:1.6}

.act-card{grid-column:3/4;grid-row:4/5}
.act-card .cb{display:flex;flex-direction:column;gap:9px}
.ir{display:flex;gap:7px}
.inf{flex:1;padding:9px 12px;font-family:'DM Mono',monospace;font-size:11px;background:var(--surface2);border:1px solid var(--border);border-radius:var(--rsm);color:var(--text);outline:none;transition:border-color .2s}
.inf:focus{border-color:var(--green)}
.inf::placeholder{color:var(--text-m)}
.btn{padding:9px 14px;font-family:'DM Mono',monospace;font-size:11px;font-weight:500;border:none;border-radius:var(--rsm);cursor:pointer;transition:all .15s;white-space:nowrap}
.btn-p{background:var(--accent);color:white}
.btn-p:hover{background:#235c42;transform:translateY(-1px)}
.btn-s{background:var(--surface2);color:var(--text);border:1px solid var(--border)}
.btn-s:hover{background:var(--border)}
.toast{font-size:11px;padding:7px 11px;border-radius:var(--rsm);background:var(--accent-l);color:var(--accent);border:1px solid #b7e0c9;opacity:0;transform:translateY(3px);transition:all .3s;display:none}
.toast.show{display:block;opacity:1;transform:translateY(0)}
.caps{display:flex;gap:6px;flex-wrap:wrap;margin-top:4px}
.cap{font-size:10px;padding:3px 8px;border-radius:8px;background:var(--accent-l);color:var(--accent);border:1px solid #b7e0c9}
.empty{text-align:center;padding:24px;color:var(--text-m);font-size:11px}

@media(max-width:1000px){
  main{grid-template-columns:1fr 1fr;grid-template-rows:auto}
  .hb-card{grid-column:1/3;grid-row:auto}
  .coord-card,.task-card,.log-card,.act-card{grid-column:1/3;grid-row:auto}
}
</style>
</head>
<body>
<header>
  <div class="hl">
    <h1>Worker <span>Dashboard</span></h1>
    <span class="wid">worker-duban-55223048</span>
  </div>
  <div class="live"><div class="ldot"></div>live · 2s</div>
</header>
<main>

  <div class="card" style="grid-column:1/3;grid-row:1/2">
    <div class="ch">
      <span class="ct">▸ Estado del sistema</span>
      <span id="statusBadge" class="sb connecting"><span class="sd"></span><span id="statusText">Conectando</span></span>
    </div>
    <div class="cb">
      <div class="stat-grid c3">
        <div class="sb-block"><div class="sl">Coordinador actual</div><div class="sv" id="curCoord">—</div></div>
        <div class="sb-block"><div class="sl">Líder conocido</div><div class="sv" id="curLeader">—</div></div>
        <div class="sb-block"><div class="sl">URL pública</div><div class="sv" id="pubUrl">—</div></div>
      </div>
      <div style="margin-top:12px">
        <div class="sl">Capacidades</div>
        <div class="caps">
          <span class="cap">vector_distance</span>
          <span class="cap">http_latency</span>
          <span class="cap">math_compute</span>
        </div>
      </div>
    </div>
  </div>

  <div class="card hb-card">
    <div class="ch"><span class="ct">♡ Heartbeat</span></div>
    <div class="cb">
      <div class="hb-disp">
        <div class="hb-t" id="hbTime">--:--:--</div>
        <div class="hb-l">último pulse</div>
      </div>
      <div class="pt-wrap">
        <div class="pt-label"><span>próximo pulse</span><span id="pcd">3.0s</span></div>
        <div class="pt-track"><div class="pt-fill" id="ptf"></div></div>
      </div>
      <div>
        <div class="pt-label" style="margin-bottom:5px"><span>últimos 20 pulses</span><span id="pokc" style="color:var(--accent)">0 ok</span></div>
        <div class="ph" id="ph"></div>
      </div>
      <div class="hb-el">
        <span style="font-size:10px;color:var(--text-m)">tiempo desde heartbeat</span>
        <span id="hbEl" style="font-weight:500">—</span>
      </div>
    </div>
  </div>

  <div class="card coord-card">
    <div class="ch">
      <span class="ct">⇄ Coordinadores conocidos</span>
      <span id="ccnt" style="font-size:10px;color:var(--text-m)">0</span>
    </div>
    <div class="cb">
      <div class="cl" id="cl"><div class="empty">sin coordinadores</div></div>
    </div>
  </div>

  <div class="card task-card">
    <div class="ch">
      <span class="ct">⚡ Tareas ejecutadas</span>
      <span id="tcnt" style="font-size:10px;color:var(--text-m)">0</span>
    </div>
    <div class="cb">
      <div class="tl" id="tl"><div class="empty">sin tareas aún</div></div>
    </div>
  </div>

  <div class="card log-card">
    <div class="log-tabs">
      <button class="tab active" onclick="sw(event,'logs')">Logs en vivo</button>
      <button class="tab" onclick="sw(event,'failover')">Historial failovers</button>
    </div>
    <div class="cb" style="padding-top:12px">
      <div id="pane-logs" class="tp active"><div class="lc" id="lc"><div class="empty">esperando eventos...</div></div></div>
      <div id="pane-failover" class="tp"><div class="lc" id="fc"><div class="empty">sin failovers</div></div></div>
    </div>
  </div>

  <div class="card" style="grid-column:3/4;grid-row:4/5">
    <div class="ch"><span class="ct">+ Gestión</span></div>
    <div class="cb" style="display:flex;flex-direction:column;gap:9px">
      <div class="sl">Agregar coordinador</div>
      <div class="ir">
        <input class="inf" id="addUrl" placeholder="wss://coordinador-url"/>
        <button class="btn btn-p" onclick="addCoord()">Agregar</button>
      </div>
      <div class="sl">Conectar a coordinador</div>
      <div class="ir">
        <input class="inf" id="connUrl" placeholder="wss://coordinador-url"/>
        <button class="btn btn-s" onclick="doConnect()">Conectar</button>
      </div>
      <button id="discBtn" onclick="doDisconnect()" style="width:100%;padding:10px;font-family:'DM Mono',monospace;font-size:11px;font-weight:500;border:none;border-radius:8px;cursor:pointer;background:#bc4749;color:white;margin-top:2px;transition:all .15s">⏹ Desconectarse de coordinadores</button>
      <div class="toast" id="toast"></div>
    </div>
  </div>

</main>
<script>
var logs=[], failovers=[], pulseHist=[], lastStatus=null, lastHB=null, lastCoord=null, failoverCount=0;
var pcdMs=3000;

function ft(ts){ return ts ? new Date(ts).toLocaleTimeString('es-CO',{hour12:false}) : '--:--:--'; }
function ns(){ return new Date().toLocaleTimeString('es-CO',{hour12:false}); }

function addLog(t,m){ logs.unshift({time:ns(),type:t,msg:m}); if(logs.length>120)logs.pop(); renderLogs(); }
function renderLogs(){
  var c=document.getElementById('lc');
  if(!logs.length){c.innerHTML='<div class="empty">esperando eventos...</div>';return;}
  c.innerHTML=logs.map(function(l){
    return '<div class="le"><span class="lt">'+l.time+'</span><span class="lty '+l.type+'">'+l.type+'</span><span class="lm">'+l.msg+'</span></div>';
  }).join('');
}

function addFailover(from,to){ failoverCount++; failovers.unshift({n:failoverCount,time:ns(),from:from,to:to}); renderFailovers(); }
function renderFailovers(){
  var c=document.getElementById('fc');
  if(!failovers.length){c.innerHTML='<div class="empty">sin failovers</div>';return;}
  c.innerHTML=failovers.map(function(f){
    return '<div class="fi"><div class="fh"><span class="fn">Failover #'+f.n+'</span><span class="ft">'+f.time+'</span></div><div class="fd">Desde: <b>'+(f.from||'—')+'</b><br/>Hacia: <b>'+(f.to||'buscando...')+'</b></div></div>';
  }).join('');
}

function renderCoords(coords, current, leader){
  var cnt=document.getElementById('ccnt'); cnt.textContent=coords.length;
  var list=document.getElementById('cl');
  if(!coords.length){list.innerHTML='<div class="empty">sin coordinadores</div>';return;}
  list.innerHTML=coords.map(function(c,i){
    var url=c.url||c;
    var isActive=(url===current);
    var isLeader=leader && (url===leader.url || (leader.url&&leader.url.replace(/^https/,'wss')===url));
    var tag=isActive?'<span class="ci-tag activo">activo</span>':(isLeader?'<span class="ci-tag lider">líder</span>':'<span class="ci-tag backup">backup</span>');
    var cls=isActive?'active':(isLeader?'leader':'');
    return '<div class="ci '+cls+'"><span class="ci-idx">#'+(i+1)+'</span><span class="ci-url">'+url+'</span>'+tag+'</div>';
  }).join('');
}

function renderTasks(tasks){
  var cnt=document.getElementById('tcnt'); cnt.textContent=tasks.length;
  var tl=document.getElementById('tl');
  if(!tasks.length){tl.innerHTML='<div class="empty">sin tareas aún</div>';return;}
  tl.innerHTML=tasks.map(function(t){
    var detail=t.status==='ok'?JSON.stringify(t.result):'Error: '+t.error;
    return '<div class="ti '+t.status+'"><div class="ti-header"><span class="ti-id">'+t.taskId+'</span><span class="ti-time">'+t.time+'</span></div><div class="ti-detail">'+t.type+' → '+detail+'</div></div>';
  }).join('');
}

function updateBadge(status){
  var b=document.getElementById('statusBadge'), tx=document.getElementById('statusText');
  var map={'Conectado':['connected','Conectado'],'Desconectado':['disconnected','Desconectado'],'Conectando':['connecting','Conectando'],'Failover':['failover','Failover'],'Sin coordinador':['disconnected','Sin coordinador']};
  var p=map[status]||['connecting',status];
  b.className='sb '+p[0]; tx.textContent=p[1];
}

function pushPulse(t){
  pulseHist.push(t); if(pulseHist.length>20)pulseHist.shift();
  var ok=pulseHist.filter(function(p){return p==='ok';}).length;
  document.getElementById('pokc').textContent=ok+' ok';
  var w=document.getElementById('ph');
  w.innerHTML=pulseHist.map(function(p){
    var h=10+Math.round(Math.random()*(p==='ok'?30:8));
    return '<div class="pb '+p+'" style="height:'+h+'px"></div>';
  }).join('');
}

setInterval(function(){
  pcdMs-=100; if(pcdMs<=0)pcdMs=3000;
  var pct=((3000-pcdMs)/3000)*100;
  document.getElementById('ptf').style.width=pct+'%';
  document.getElementById('pcd').textContent=(pcdMs/1000).toFixed(1)+'s';
},100);

setInterval(function(){
  if(!lastHB)return;
  var el=Date.now()-lastHB;
  var span=document.getElementById('hbEl');
  span.textContent='hace '+(el/1000).toFixed(1)+'s';
  span.style.color=el>8000?'var(--warn)':'var(--accent)';
},500);

async function update(){
  try{
    var res=await fetch('/status');
    var d=await res.json();
    var coord=d.coordinator;

    document.getElementById('pubUrl').textContent=d.worker.publicUrl||'—';
    document.getElementById('curCoord').textContent=coord.current||'—';
    document.getElementById('curLeader').textContent=coord.leader?(coord.leader.id||coord.leader.url):'—';

    renderCoords(coord.knownCoordinators||[], coord.current, coord.leader);
    updateBadge(coord.status);
    renderTasks(d.tasks||[]);

    if(lastStatus!==null && lastStatus!==coord.status){
      if(coord.status==='Conectado'){addLog('ok','Conectado a '+coord.current);pushPulse('ok');}
      else if(coord.status==='Desconectado'){addLog('error','Desconectado de '+(lastCoord||'—'));pushPulse('fail');}
      else if(coord.status==='Failover'){addLog('warn','Failover iniciado desde '+(lastCoord||'—'));addFailover(lastCoord,coord.current);pushPulse('fail');}
      else if(coord.status==='Sin coordinador'){addLog('error','Sin coordinadores. Reintentando...');pushPulse('fail');}
      else if(coord.status==='Conectando'){addLog('info','Conectando a '+(coord.current||'...'));}
    }
    var btn=document.getElementById('discBtn');
    if(btn && coord.status==='Conectado'){
      btn.textContent='⏹ Desconectarse de coordinadores';
      btn.style.background='#bc4749';
    }

    if(lastStatus===null){
      addLog('info','Dashboard iniciado — worker-duban-55223048');
      if(coord.status==='Conectado')addLog('ok','Conectado a '+coord.current);
    }

    if(coord.lastHeartbeat && coord.lastHeartbeat!==lastHB){
      lastHB=coord.lastHeartbeat;
      document.getElementById('hbTime').textContent=ft(lastHB);
      pushPulse('ok');
    }

    lastStatus=coord.status; lastCoord=coord.current;
  }catch(e){
    addLog('error','No se pudo contactar al worker: '+e.message);
    updateBadge('Desconectado');
  }
}

async function addCoord(){
  var url=document.getElementById('addUrl').value.trim(); if(!url)return;
  try{
    await fetch('/add-coordinator',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({url:url})});
    addLog('ok','Coordinador agregado: '+url); showToast('Coordinador agregado');
    document.getElementById('addUrl').value=''; update();
  }catch(e){addLog('error','Error: '+e.message);}
}

async function doDisconnect(){
  try{
    await fetch('/disconnect',{method:'POST'});
    addLog('warn','Worker desconectado manualmente. Reconexión bloqueada.');
    showToast('Desconectado');
    var btn=document.getElementById('discBtn');
    btn.textContent='✓ Desconectado';
    btn.style.background='#6b6560';
    update();
  }catch(e){addLog('error','Error al desconectar: '+e.message);}
}

async function doConnect(){
  var url=document.getElementById('connUrl').value.trim(); if(!url)return;
  try{
    await fetch('/connect',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({url:url})});
    addLog('info','Conectando a: '+url); showToast('Conectando...');
    document.getElementById('connUrl').value=''; update();
  }catch(e){addLog('error','Error: '+e.message);}
}

function showToast(m){
  var t=document.getElementById('toast'); t.textContent='✓ '+m; t.classList.add('show');
  setTimeout(function(){t.classList.remove('show');},3000);
}

function sw(e,name){
  document.querySelectorAll('.tab').forEach(function(t){t.classList.remove('active');});
  document.querySelectorAll('.tp').forEach(function(p){p.classList.remove('active');});
  e.target.classList.add('active');
  document.getElementById('pane-'+name).classList.add('active');
}

update(); setInterval(update,2000);
</script>
</body>
</html>`);
});


app.listen(PORT, () => {
    console.log(`[WORKER] worker-duban-55223048 corriendo en http://localhost:${PORT}`);
    console.log(`[WORKER] URL pública: ${PUBLIC_URL}`);
    console.log(`[WORKER] Capacidades: ${CAPABILITIES.join(', ')}`);
    console.log(`[WORKER] Esperando URL de coordinador via dashboard o /connect`);
});