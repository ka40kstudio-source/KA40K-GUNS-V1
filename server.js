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
const DATA_DIR = process.env.DATA_DIR || __dirname;
const CODE_FILE = path.join(__dirname, 'secret-codes', 'codes.json');
const USAGE_FILE = path.join(DATA_DIR, 'secret-codes-usage.json');
function readJson(file, fallback){ try{return JSON.parse(fs.readFileSync(file,'utf8'));}catch{return fallback;} }
function writeJson(file, value){ fs.mkdirSync(path.dirname(file),{recursive:true}); fs.writeFileSync(file,JSON.stringify(value,null,2)); }
function loadCodes(){ const d=readJson(CODE_FILE,{codes:[]}); return Array.isArray(d.codes)?d.codes:[]; }
const server = http.createServer((req,res)=>{
  const sendJson=(status,obj)=>{res.writeHead(status,{'Content-Type':'application/json; charset=utf-8','Cache-Control':'no-store','Access-Control-Allow-Origin':'*'});res.end(JSON.stringify(obj));};
  if(req.method==='GET' && req.url==='/health') return sendJson(200,{ok:true,service:'ka40k-guns-online',websocket:'/ws'});
  if(req.method==='GET' && req.url==='/api/codes') {
    const codes=loadCodes().map(x=>typeof x==='string'?{code:x,maxUses:null}:{code:x.code,maxUses:x.maxUses??null});
    return sendJson(200,{codes});
  }
  if(req.method==='POST' && req.url==='/api/codes/redeem') {
    let body=''; req.on('data',c=>{body+=c;if(body.length>2048)req.destroy();});
    req.on('end',()=>{
      let data;try{data=JSON.parse(body||'{}')}catch{return sendJson(400,{ok:false,message:'Некорректный запрос'});}
      const code=String(data.code||'').trim().toUpperCase().slice(0,40);
      if(!code)return sendJson(400,{ok:false,message:'Введи промокод'});
      const entry=loadCodes().find(x=>(typeof x==='string'?x:x.code)?.toUpperCase()===code);
      if(!entry)return sendJson(404,{ok:false,message:'Такого промокода нет'});
      const cfg=typeof entry==='string'?{code:entry,maxUses:null,rewardMin:500,rewardMax:3000}:entry;
      const usage=readJson(USAGE_FILE,{});
      const used=Number(usage[code]||0), limit=cfg.maxUses===null||cfg.maxUses===undefined?null:Math.max(0,Number(cfg.maxUses)||0);
      if(limit!==null && used>=limit)return sendJson(409,{ok:false,message:'Лимит активаций этого кода исчерпан'});
      const min=Math.max(0,Number(cfg.rewardMin??500)||0), max=Math.max(min,Number(cfg.rewardMax??3000)||min);
      const reward=min+Math.floor(Math.random()*(max-min+1));
      usage[code]=used+1;try{writeJson(USAGE_FILE,usage)}catch(e){return sendJson(500,{ok:false,message:'Не удалось сохранить активацию на сервере'});}
      return sendJson(200,{ok:true,reward,remaining:limit===null?null:Math.max(0,limit-usage[code])});
    }); return;
  }
  const p = req.url === '/' ? '/index.html' : req.url.split('?')[0];
  const file = path.join(__dirname, p.replace(/^\/+/,''));
  if (!file.startsWith(__dirname) || !fs.existsSync(file) || !fs.statSync(file).isFile()) {res.writeHead(404);return res.end('Not found');}
  const ext=path.extname(file);res.writeHead(200,{'Content-Type':ext==='.html'?'text/html; charset=utf-8':'application/octet-stream','Cache-Control':'no-store'});fs.createReadStream(file).pipe(res);
});
const wss = new WebSocketServer({noServer:true,maxPayload:MAX_MSG});
server.on('upgrade',(req,socket,head)=>{if(req.url!=='/ws'){socket.destroy();return;}wss.handleUpgrade(req,socket,head,ws=>wss.emit('connection',ws,req));});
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
