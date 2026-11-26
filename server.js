// Blitz.cloud Node.js Web Service: VLESS + WebSocket relay
// GET / -> blitz-proxy ok
// GET /generate_204 -> 204
// GET /flclash.yaml -> FlClash subscription (host from request header, never hardcoded)
// WS path /vless, node name 德国-法尔肯施泰因
// Blitz sets $PORT (8080), bind 0.0.0.0. Edge gateway blocks HTTP CONNECT and
// absolute-path GET, so only VLESS-WS works here, not HTTP CONNECT.
// VLESS UUID: 5ae7db40-7cfd-43cb-b90a-2be9b2f074e2 (dedicated to this node)
const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const UUID = '5ae7db40-7cfd-43cb-b90a-2be9b2f074e2';
const WS_PATH = '/vless';
const NODE_NAME = '德国-法尔肯施泰因';
const PORT = parseInt(process.env.PORT || '3000', 10);

function uuidBytes() {
  return Buffer.from(UUID.replace(/-/g, ''), 'hex');
}
const UUID_BUF = uuidBytes();

function flclashYaml(host) {
  const h = (host || '').split(':')[0];
  return [
    'port: 7890',
    'socks-port: 7891',
    'allow-lan: false',
    'mode: rule',
    'log-level: info',
    'external-controller: 127.0.0.1:9090',
    'proxies:',
    '  - name: ' + NODE_NAME,
    '    type: vless',
    '    server: ' + h,
    '    port: 443',
    '    uuid: ' + UUID,
    '    tls: true',
    '    servername: ' + h,
    '    network: ws',
    '    ws-opts:',
    '      path: /vless',
    '      headers:',
    '        Host: ' + h,
    '    udp: false',
    'proxy-groups:',
    '  - name: PROXY',
    '    type: select',
    '    proxies:',
    '      - ' + NODE_NAME,
    'rules:',
    '  - MATCH,PROXY',
    ''
  ].join('\n');
}

const server = http.createServer((req, res) => {
  let pathname = '/';
  try { pathname = new URL(req.url, 'http://localhost').pathname; } catch (e) {}
  if (pathname === '/' || pathname === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('blitz-proxy ok');
  } else if (pathname === '/generate_204') {
    res.writeHead(204);
    res.end();
  } else if (pathname === '/flclash.yaml') {
    res.writeHead(200, { 'Content-Type': 'text/yaml; charset=utf-8' });
    res.end(flclashYaml(req.headers.host));
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('not found');
  }
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  let pathname = '/';
  try { pathname = new URL(req.url, 'http://localhost').pathname; } catch (e) {}
  if (pathname !== WS_PATH) { socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, (ws) => {
    wss.emit('connection', ws, req);
  });
});

wss.on('connection', (ws) => {
  let remote = null;
  let headerParsed = false;
  let version = 0;

  ws.on('message', (data) => {
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (!headerParsed) {
      try {
        if (buf.length < 19) throw new Error('short header');
        version = buf[0];
        if (!buf.slice(1, 17).equals(UUID_BUF)) throw new Error('bad uuid');
        const addonLen = buf[17];
        let offset = 18 + addonLen;
        const command = buf[offset]; offset += 1;
        if (command !== 1) throw new Error('only TCP supported');
        const port = buf.readUInt16BE(offset); offset += 2;
        const addrType = buf[offset]; offset += 1;
        let address = '';
        if (addrType === 1) {
          address = Array.from(buf.slice(offset, offset + 4)).join('.');
          offset += 4;
        } else if (addrType === 2) {
          const len = buf[offset]; offset += 1;
          address = buf.slice(offset, offset + len).toString('utf8');
          offset += len;
        } else if (addrType === 3) {
          const parts = [];
          for (let i = 0; i < 8; i++) parts.push(buf.readUInt16BE(offset + i * 2).toString(16));
          address = parts.join(':');
          offset += 16;
        } else {
          throw new Error('bad addr type');
        }
        headerParsed = true;
        ws.send(Buffer.from([version, 0]));
        remote = net.connect(port, address, () => {
          const rest = buf.slice(offset);
          if (rest.length) remote.write(rest);
        });
        remote.on('data', (chunk) => {
          if (ws.readyState === 1) ws.send(chunk);
        });
        remote.on('error', () => { try { ws.close(); } catch (e) {} });
        remote.on('close', () => { try { ws.close(); } catch (e) {} });
      } catch (e) {
        try { ws.close(); } catch (_) {}
      }
      return;
    }
    if (remote && !remote.destroyed) remote.write(buf);
  });

  ws.on('close', () => { if (remote) remote.destroy(); });
  ws.on('error', () => { if (remote) remote.destroy(); });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log('listening on ' + PORT);
});
