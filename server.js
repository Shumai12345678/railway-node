const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const UUID = (process.env.UUID || '').toLowerCase();
const NODES = process.env.NODES || ''; // "备注|域名,备注|域名"

function uuidBytes(u) {
  return Buffer.from(u.replace(/-/g, ''), 'hex');
}

const server = http.createServer((req, res) => {
  if (req.url === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
  } else if (req.url === '/sub') {
    const lines = NODES.split(',').filter(Boolean).map((entry) => {
      const [name, host] = entry.split('|');
      return `vless://${UUID}@${host}:443?encryption=none&security=tls&type=ws&host=${host}&path=%2Fws#${encodeURIComponent(name)}`;
    });
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end(Buffer.from(lines.join('\n')).toString('base64'));
  } else {
    res.writeHead(404);
    res.end('not found');
  }
});

const wss = new WebSocketServer({ noServer: true });
server.on('upgrade', (req, socket, head) => {
  if (req.url === '/ws') {
    wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
  } else {
    socket.destroy();
  }
});

wss.on('connection', (ws) => {
  let target = null;
  let headerDone = false;
  ws.on('message', (data) => {
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (!headerDone) {
      headerDone = true;
      try {
        if (buf.length < 24) throw new Error('short');
        const id = buf.subarray(1, 17);
        if (!id.equals(uuidBytes(UUID))) throw new Error('bad uuid');
        let off = 17;
        const addonLen = buf[off]; off += 1 + addonLen;
        const cmd = buf[off]; off += 1;
        if (cmd !== 1) throw new Error('only tcp');
        const port = buf.readUInt16BE(off); off += 2;
        const atyp = buf[off]; off += 1;
        let host;
        if (atyp === 1) { host = [...buf.subarray(off, off + 4)].join('.'); off += 4; }
        else if (atyp === 2) { const len = buf[off]; off += 1; host = buf.subarray(off, off + len).toString(); off += len; }
        else if (atyp === 3) {
          const parts = [];
          for (let i = 0; i < 8; i++) parts.push(buf.readUInt16BE(off + i * 2).toString(16));
          host = parts.join(':'); off += 16;
        } else throw new Error('bad atyp');
        const payload = buf.subarray(off);
        target = net.connect(port, host, () => {
          ws.send(Buffer.from([buf[0], 0]));
          if (payload.length) target.write(payload);
        });
        target.on('data', (chunk) => { if (ws.readyState === 1) ws.send(chunk); });
        target.on('error', () => ws.close());
        target.on('close', () => ws.close());
      } catch (e) {
        ws.close();
      }
    } else if (target) {
      target.write(buf);
    }
  });
  ws.on('close', () => { if (target) target.destroy(); });
  ws.on('error', () => { if (target) target.destroy(); });
});

server.listen(PORT, () => console.log('listening on ' + PORT));
