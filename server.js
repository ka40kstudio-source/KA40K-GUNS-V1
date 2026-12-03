// KA40K GUNS online lobby server (Node.js 20+)
// WebSocket matchmaking, private rooms and bounded peer-event relay.
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer, WebSocket } = require('ws');
const PORT = Number(process.env.PORT || 3000);
const HOST = '0.0.0.0';
const MAX_MSG = 4096;
const clients = new Set(), queues = { duel: [], '2v2': [] }, rooms = new Map();
const server = http.createServer((req,res)=>{
  const pathname = new URL(req.url, 'http://localhost').pathname;
  if (pathname === '/health' || pathname === '/healthz') {res.writeHead(200,{'Content-Type':'application/json; charset=utf-8','Cache-Control':'no-store'});return res.end(JSON.stringify({ok:true,service:'ka40k-guns-online',websocket:'/ws',online:clients.size}));}
  const p = pathname === '/' ? '/index.html' : pathname;
  const file = path.join(__dirname, p.replace(/^\/+/,''));
  if (!file.startsWith(__dirname) || !fs.existsSync(file) || !fs.statSync(file).isFile()) {res.writeHead(404);return res.end('Not found');}
  const ext=path.extname(file);res.writeHead(200,{'Content-Type':ext==='.html'?'text/html; charset=utf-8':'application/octet-stream','Cache-Control':'no-store'});fs.createReadStream(file).pipe(res);
});
const wss = new WebSocketServer({noServer:true,maxPayload:MAX_MSG});
server.on('upgrade',(req,socket,head)=>{let pathname='/';try{pathname=new URL(req.url,'http://localhost').pathname}catch{}if(pathname!=='/ws'){socket.destroy();return;}wss.handleUpgrade(req,socket,head,ws=>wss.emit('connection',ws,req));});
const send=(ws,o)=>{if(ws.readyState===WebSocket.OPEN)ws.send(JSON.stringify(o));};
const broadcast=(room,o)=>room.members.forEach(c=>send(c.ws,o));
const cleanName=s=>String(s||'PLAYER').replace(/[<>\u0000-\u001f]/g,'').trim().slice(0,18)||'PLAYER';
const needed=m=>m==='2v2'?4:2;
function removeFromQueues(c){for(const mode of Object.keys(queues)){queues[mode]=queues[mode].filter(x=>x!==c);}}
function leaveRoom(c){if(!c.room)return;const r=rooms.get(c.room);if(r){r.members=r.members.filter(x=>x!==c);broadcast(r,{type:'room_update',code:r.code,players:r.members.length,needed:needed(r.mode)});if(!r.members.length)rooms.delete(r.code);}c.room=null;}
function startMatch(members,mode,code){const players=members.map((c,i)=>({id:c.id,name:c.name,team:mode==='duel'?i:i<2?0:1,slot:i}));const msg={type:'match_found',mode,code,players};members.forEach(c=>{c.match=code;send(c.ws,msg)});}
function tryQueue(mode){const q=queues[mode];while(q.length>=needed(mode)){const group=q.splice(0,needed(mode));const code=Math.random().toString(36).slice(2,8).toUpperCase();startMatch(group,mode,code);}}
function roomCode(){let s;do{s=Math.random().toString(36).slice(2,8).toUpperCase()}while(rooms.has(s));return s;}
wss.on('connection',ws=>{
 const c={ws,id:Math.random().toString(36).slice(2,12),name:'PLAYER',mode:'duel',room:null,match:null,last:0};clients.add(c);
 ws.on('message',raw=>{if(raw.length>MAX_MSG)return ws.close(1009,'message too large');let m;try{m=JSON.parse(raw.toString())}catch{return send(ws,{type:'error',message:'Некорректный запрос'})}if(!m||typeof m.type!=='string')return;
  c.name=cleanName(m.name||c.name);const mode=m.mode==='2v2'?'2v2':'duel';
  if(m.type==='hello'){send(ws,{type:'hello_ok',online:clients.size});return;}
  if(m.type==='queue'){leaveRoom(c);removeFromQueues(c);c.mode=mode;queues[mode].push(c);send(ws,{type:'queue_status',players:queues[mode].length,needed:needed(mode)});tryQueue(mode);queues[mode].forEach(x=>send(x.ws,{type:'queue_status',players:queues[mode].length,needed:needed(mode)}));return;}
  if(m.type==='cancel_queue'){removeFromQueues(c);send(ws,{type:'queue_cancelled'});return;}
  if(m.type==='create_room'){removeFromQueues(c);leaveRoom(c);const code=roomCode();const r={code,mode,members:[c]};rooms.set(code,r);c.room=code;c.mode=mode;send(ws,{type:'room_created',code,players:1,needed:needed(mode)});return;}
  if(m.type==='join_room'){const code=String(m.code||'').toUpperCase().replace(/[^A-Z0-9]/g,'').slice(0,6);const r=rooms.get(code);if(!r)return send(ws,{type:'error',message:'Комната не найдена'});if(r.members.length>=needed(r.mode))return send(ws,{type:'error',message:'Комната заполнена'});removeFromQueues(c);leaveRoom(c);r.members.push(c);c.room=code;c.mode=r.mode;broadcast(r,{type:'room_update',code,players:r.members.length,needed:needed(r.mode)});send(ws,{type:'room_joined',code,players:r.members.length,needed:needed(r.mode)});if(r.members.length===needed(r.mode))startMatch(r.members,r.mode,code);return;}
  // Small, rate-limited event relay for future in-game state synchronization.
  if(m.type==='peer_event'){const now=Date.now();if(now-c.last<25)return;c.last=now;if(!c.match)return;const payload=m.payload;if(!payload||typeof payload!=='object')return;const safe={};for(const k of ['x','y','z','yaw','pitch','hp','action'])if(typeof payload[k]==='number'&&Number.isFinite(payload[k]))safe[k]=Math.max(-10000,Math.min(10000,payload[k]));else if(k==='action'&&typeof payload[k]==='string')safe[k]=payload[k].slice(0,24);for(const other of clients)if(other!==c&&other.match===c.match)send(other.ws,{type:'peer_event',from:c.id,payload:safe});return;}
 });
 ws.on('close',()=>{clients.delete(c);removeFromQueues(c);leaveRoom(c);if(c.match){for(const other of clients)if(other.match===c.match)send(other.ws,{type:'peer_left',id:c.id});}});
});
server.listen(PORT,HOST,()=>console.log(`KA40K server listening on ${HOST}:${PORT}`));
