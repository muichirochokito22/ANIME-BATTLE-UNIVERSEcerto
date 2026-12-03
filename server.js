// Servidor online do Anime Battle Universe — sem dependências (só Node 16+).
// Faz 2 coisas: serve o jogo (index.html) e cria salas por código de 4 letras.
const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const PORT=process.env.PORT||8080;
const GAME=path.join(__dirname,'index.html');
const STATIC={'/manifest.json':'application/manifest+json','/sw.js':'text/javascript','/icon-192.png':'image/png','/icon-512.png':'image/png','/icon-maskable-512.png':'image/png','/apple-touch-icon.png':'image/png','/favicon.png':'image/png'};
const server=http.createServer((req,res)=>{
 const u=req.url.split('?')[0];
 if(u==='/health'){res.writeHead(200);return res.end('ok')}
 if(STATIC[u]){return fs.readFile(path.join(__dirname,u),(e,d)=>{if(e){res.writeHead(404);return res.end()}res.writeHead(200,{'Content-Type':STATIC[u],'Cache-Control':'no-cache'});res.end(d)})}
 if(req.url==='/'||req.url.startsWith('/?')||req.url==='/index.html'){
  fs.readFile(GAME,(e,d)=>{if(e){res.writeHead(404);return res.end('Coloque o jogo aqui como index.html')}
   res.writeHead(200,{'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-cache'});res.end(d)});return}
 res.writeHead(404);res.end('not found');
});
/* ---------- WebSocket mínimo (RFC 6455) ---------- */
const GUID='258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const clients=new Set(),rooms=new Map();let queue=null;
function frame(op,buf){const n=buf.length;let h;
 if(n<126)h=Buffer.from([0x80|op,n]);else if(n<65536){h=Buffer.alloc(4);h[0]=0x80|op;h[1]=126;h.writeUInt16BE(n,2)}
 else{h=Buffer.alloc(10);h[0]=0x80|op;h[1]=127;h.writeBigUInt64BE(BigInt(n),2)}
 return Buffer.concat([h,buf])}
class Peer{
 constructor(sock){this.sock=sock;this.buf=Buffer.alloc(0);this.partner=null;this.room=null;this.alive=true;this.msgs=0;this.t0=Date.now();this.frag=[];this.fragOp=0;
  sock.on('data',d=>this.onData(d));sock.on('close',()=>this.close());sock.on('error',()=>this.close())}
 send(o){if(this.sock.destroyed)return;try{this.sock.write(frame(1,Buffer.from(JSON.stringify(o))))}catch(_){}}
 onData(d){
  this.buf=Buffer.concat([this.buf,d]);if(this.buf.length>20000){return this.kill()}
  for(;;){const b=this.buf;if(b.length<2)return;const fin=!!(b[0]&0x80),op=b[0]&15,masked=!!(b[1]&0x80);let len=b[1]&127,off=2;
   if(len===126){if(b.length<4)return;len=b.readUInt16BE(2);off=4}else if(len===127){if(b.length<10)return;len=Number(b.readBigUInt64BE(2));off=10}
   if(len>8192)return this.kill();
   const mlen=masked?4:0;if(b.length<off+mlen+len)return;
   let p=b.subarray(off+mlen,off+mlen+len);
   if(masked){const m=b.subarray(off,off+4);p=Buffer.from(p);for(let i=0;i<p.length;i++)p[i]^=m[i&3]}
   this.buf=b.subarray(off+mlen+len);
   if(op===8){this.kill();return}
   if(op===9){this.sock.write(frame(10,p));continue}
   if(op===10){this.alive=true;continue}
   if(op===1||op===2||op===0){
    if(op!==0){this.frag=[];this.fragOp=op}
    this.frag.push(p);if(fin){const full=Buffer.concat(this.frag);this.frag=[];if(this.fragOp===1)this.onText(full.toString('utf8'))}
   }
  }
 }
 onText(txt){
  if(++this.msgs>40&&(Date.now()-this.t0)/1000<2){return this.kill()}  // flood
  let m;try{m=JSON.parse(txt)}catch(_){return}
  if(!m||typeof m.t!=='string')return;
  switch(m.t){
   case 'create':return createRoom(this);
   case 'join':return joinRoom(this,String(m.code||'').toUpperCase().trim());
   case 'cancel':return leaveWaiting(this);
   case 'ping':return this.send({t:'pong'});
   default:if(this.partner)this.partner.send(m); // relaya jogadas ao adversário
  }
 }
 kill(){try{this.sock.destroy()}catch(_){}this.close()}
 close(){if(this.closed)return;this.closed=true;clients.delete(this);leaveWaiting(this);
  if(this.partner){const o=this.partner;this.partner=null;o.partner=null;o.send({t:'peer_left'})}}
}
function leaveWaiting(p){if(queue===p)queue=null;if(p.room&&rooms.get(p.room)===p){rooms.delete(p.room)}p.room=null}
function code(){const A='ABCDEFGHJKLMNPQRSTUVWXYZ23456789';let c;do{c='';for(let i=0;i<4;i++)c+=A[crypto.randomInt(A.length)]}while(rooms.has(c));return c}
function createRoom(p){if(p.partner)return;leaveWaiting(p);const c=code();rooms.set(c,p);p.room=c;p.send({t:'room',code:c})}
function joinRoom(p,c){if(p.partner)return;const h=rooms.get(c);
 if(!h||h===p||h.partner){return p.send({t:'error',msg:'Sala não encontrada ou já cheia.'})}
 rooms.delete(c);h.room=null;pair(h,p)}
function pair(host,guest){host.partner=guest;guest.partner=host;host.send({t:'paired',host:true});guest.send({t:'paired',host:false})}
server.on('upgrade',(req,sock)=>{
 const key=req.headers['sec-websocket-key'];if(!key||req.headers.upgrade?.toLowerCase()!=='websocket'){return sock.destroy()}
 if(clients.size>2000){return sock.destroy()}
 const acc=crypto.createHash('sha1').update(key+GUID).digest('base64');
 sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+acc+'\r\n\r\n');
 sock.setNoDelay(true);const p=new Peer(sock);clients.add(p);p.send({t:'hi'});
});
setInterval(()=>{for(const p of clients){if(!p.alive){p.kill();continue}p.alive=false;try{p.sock.write(frame(9,Buffer.alloc(0)))}catch(_){}}},25000);
server.listen(PORT,()=>console.log('Anime Battle Universe online na porta '+PORT));
