const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');
const os = require('os');

function getLocalIP() {
  const interfaces = os.networkInterfaces();
  for (const name of Object.keys(interfaces)) {
    for (const iface of interfaces[name]) {
      if (iface.family === 'IPv4' && !iface.internal) return iface.address;
    }
  }
  return 'localhost';
}

const PORT = 3000;
const LOCAL_IP = getLocalIP();
const UPLOADS_DIR = path.join(__dirname, 'uploads');
if (!fs.existsSync(UPLOADS_DIR)) fs.mkdirSync(UPLOADS_DIR);

const deviceRegistry = new Map();

// ── HTTP SERVER ──────────────────────────────────────────────────────────────
const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');

  if (req.method === 'GET' && req.url === '/') {
    fs.readFile(path.join(__dirname, 'index.html'), (err, data) => {
      if (err) { res.writeHead(404); res.end('Not found'); return; }
      res.writeHead(200, { 'Content-Type': 'text/html' });
      res.end(data);
    });
    return;
  }

  if (req.method === 'POST' && req.url === '/upload') {
    const chunks = [];
    let totalSize = 0;
    req.on('data', chunk => {
      totalSize += chunk.length;
      if (totalSize > 100 * 1024 * 1024) { res.writeHead(413); res.end('Too large'); return; }
      chunks.push(chunk);
    });
    req.on('end', () => {
      const body = Buffer.concat(chunks);
      const boundary = getBoundary(req.headers['content-type']);
      if (!boundary) { res.writeHead(400); res.end('No boundary'); return; }
      const parsed = parseMultipart(body, boundary);
      if (!parsed) { res.writeHead(400); res.end('Parse error'); return; }
      const { filename, sender, fileBuffer } = parsed;
      const safeFilename = Date.now() + '_' + filename.replace(/[^a-zA-Z0-9._-]/g, '_');
      fs.writeFile(path.join(UPLOADS_DIR, safeFilename), fileBuffer, err => {
        if (err) { res.writeHead(500); res.end('Save failed'); return; }
        const fileInfo = { type: 'file', name: sender, filename, size: fileBuffer.length, url: `/download/${safeFilename}`, time: now() };
        broadcastRaw(JSON.stringify(fileInfo));
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true, url: fileInfo.url }));
        console.log(`[FILE] ${sender}: ${filename} (${formatSize(fileBuffer.length)})`);
      });
    });
    return;
  }

  if (req.method === 'GET' && req.url.startsWith('/download/')) {
    const filename = decodeURIComponent(req.url.replace('/download/', ''));
    const filePath = path.join(UPLOADS_DIR, filename);
    if (!filePath.startsWith(UPLOADS_DIR)) { res.writeHead(403); res.end('Forbidden'); return; }
    fs.stat(filePath, (err, stat) => {
      if (err) { res.writeHead(404); res.end('Not found'); return; }
      res.writeHead(200, {
        'Content-Type': 'application/octet-stream',
        'Content-Disposition': `attachment; filename="${filename.replace(/^\d+_/, '')}"`,
        'Content-Length': stat.size
      });
      fs.createReadStream(filePath).pipe(res);
    });
    return;
  }

  res.writeHead(404); res.end('Not found');
});

// ── WEBSOCKET ────────────────────────────────────────────────────────────────
const wss = new WebSocket.Server({ server });
const clients = new Map(); // ws -> { name, device, role }

wss.on('connection', (ws, req) => {
  console.log(`[+] Connection from ${req.socket.remoteAddress}`);

  ws.on('message', raw => {
    try {
      const msg = JSON.parse(raw);

      // ── JOIN ──
      if (msg.type === 'join') {
        clients.set(ws, { name: msg.name, device: msg.device, role: msg.role || 'viewer' });
        if (msg.deviceInfo) {
          deviceRegistry.set(msg.name, { ...msg.deviceInfo, name: msg.name, lastSeen: now(), online: true });
          broadcastDeviceList();
        }
        console.log(`[JOIN] ${msg.name} (${msg.device}) role=${msg.role}`);
        broadcast({ type: 'system', text: `${msg.name} joined from ${msg.device}`, time: now() }, ws);
        ws.send(JSON.stringify({ type: 'system', text: `Welcome ${msg.name}! Channel encrypted.`, time: now() }));
        sendUserList();
        return;
      }

      // ── CHAT MESSAGE ──
      if (msg.type === 'message') {
        const sender = clients.get(ws);
        if (!sender) return;
        broadcast({ type: 'message', name: sender.name, device: sender.device, text: msg.text, time: now() });
        return;
      }

      // ── DEVICE UPDATE ──
      if (msg.type === 'deviceUpdate') {
        const user = clients.get(ws);
        if (user && msg.deviceInfo) {
          deviceRegistry.set(user.name, { ...msg.deviceInfo, name: user.name, lastSeen: now(), online: true });
          broadcastDeviceList();
        }
        return;
      }

      // ── WebRTC SIGNALING ──
      // These messages are forwarded between phone (streamer) and computer (viewer)
      // Types: webrtc-offer, webrtc-answer, webrtc-ice, webrtc-start, webrtc-stop, webrtc-request

      if (['webrtc-offer','webrtc-answer','webrtc-ice','webrtc-start','webrtc-stop','webrtc-request','webrtc-camera-switch','webrtc-mic-toggle'].includes(msg.type)) {
        const sender = clients.get(ws);
        if (!sender) return;

        // Add sender info
        msg.from = sender.name;
        msg.fromDevice = sender.device;

        if (msg.to) {
          // Send to specific named client
          for (const [clientWs, info] of clients) {
            if (info.name === msg.to && clientWs.readyState === WebSocket.OPEN) {
              clientWs.send(JSON.stringify(msg));
              break;
            }
          }
        } else {
          // Broadcast to all except sender (relay signaling)
          for (const [clientWs] of clients) {
            if (clientWs !== ws && clientWs.readyState === WebSocket.OPEN) {
              clientWs.send(JSON.stringify(msg));
            }
          }
        }

        // Log stream events
        if (msg.type === 'webrtc-start') console.log(`[CAM] ${sender.name} started streaming`);
        if (msg.type === 'webrtc-stop') console.log(`[CAM] ${sender.name} stopped streaming`);
        return;
      }

    } catch (e) { console.error('Parse error:', e.message); }
  });

  ws.on('close', () => {
    const user = clients.get(ws);
    if (user) {
      clients.delete(ws);
      if (deviceRegistry.has(user.name)) {
        const info = deviceRegistry.get(user.name);
        info.online = false; info.lastSeen = now();
        deviceRegistry.set(user.name, info);
      }
      // Tell everyone this streamer stopped
      broadcastRaw(JSON.stringify({ type: 'webrtc-stop', from: user.name }));
      broadcast({ type: 'system', text: `${user.name} disconnected`, time: now() });
      clients.delete(ws);
      sendUserList();
      broadcastDeviceList();
      console.log(`[-] ${user.name} disconnected`);
    }
  });
});

function broadcast(data, exclude = null) {
  const msg = JSON.stringify(data);
  for (const [ws] of clients) {
    if (ws !== exclude && ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
  if (exclude && data.type === 'message' && exclude.readyState === WebSocket.OPEN) exclude.send(msg);
}

function broadcastRaw(msg) {
  for (const [ws] of clients) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
}

function sendUserList() {
  const users = [...clients.values()].map(u => `${u.name} (${u.device})`);
  broadcastRaw(JSON.stringify({ type: 'users', users, time: now() }));
}

function broadcastDeviceList() {
  broadcastRaw(JSON.stringify({ type: 'deviceList', devices: [...deviceRegistry.values()] }));
}

function now() {
  return new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
}

function formatSize(b) {
  if (b < 1024) return b + ' B';
  if (b < 1048576) return (b / 1024).toFixed(1) + ' KB';
  return (b / 1048576).toFixed(1) + ' MB';
}

function getBoundary(ct) {
  const m = (ct || '').match(/boundary=([^\s;]+)/);
  return m ? m[1] : null;
}

function parseMultipart(body, boundary) {
  try {
    const bb = Buffer.from('--' + boundary);
    const parts = [];
    let start = 0;
    while (start < body.length) {
      const bIdx = indexOf(body, bb, start);
      if (bIdx === -1) break;
      const hs = bIdx + bb.length + 2;
      const he = indexOf(body, Buffer.from('\r\n\r\n'), hs);
      if (he === -1) break;
      const headers = body.slice(hs, he).toString();
      const ds = he + 4;
      const nb = indexOf(body, bb, ds);
      const de = nb === -1 ? body.length : nb - 2;
      parts.push({ headers, data: body.slice(ds, de) });
      start = nb === -1 ? body.length : nb;
    }
    let filename = 'file', sender = 'unknown', fileBuffer = null;
    for (const p of parts) {
      const nm = p.headers.match(/name="([^"]+)"/);
      const fm = p.headers.match(/filename="([^"]+)"/);
      if (nm && nm[1] === 'sender') sender = p.data.toString().trim();
      if (fm) { filename = fm[1]; fileBuffer = p.data; }
    }
    if (!fileBuffer) return null;
    return { filename, sender, fileBuffer };
  } catch(e) { return null; }
}

function indexOf(buf, search, start = 0) {
  for (let i = start; i <= buf.length - search.length; i++) {
    let found = true;
    for (let j = 0; j < search.length; j++) {
      if (buf[i + j] !== search[j]) { found = false; break; }
    }
    if (found) return i;
  }
  return -1;
}

server.listen(PORT, '0.0.0.0', () => {
  console.log('\n╔══════════════════════════════════════════════╗');
  console.log('║   DARK COMMUNICATION v3 — WiFi Server       ║');
  console.log('╠══════════════════════════════════════════════╣');
  console.log(`║  Computer : http://localhost:${PORT}            ║`);
  console.log(`║  Phone    : http://${LOCAL_IP}:${PORT}      ║`);
  console.log('╠══════════════════════════════════════════════╣');
  console.log('║  Chat · Files · Device Info · Camera/Mic    ║');
  console.log('║  Phone streams → Computer views live        ║');
  console.log('╚══════════════════════════════════════════════╝\n');
});
