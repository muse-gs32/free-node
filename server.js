const http=require('http'),net=require('net'),crypto=require('crypto');
const {WebSocketServer}=require('ws');
const PORT=process.env.PORT||8080;
const UUID=(process.env.UUID||'').toLowerCase();
function uuidBytes(u){return Buffer.from(u.replace(/-/g,''),'hex')}
const server=http.createServer((req,res)=>{
 if(req.url==='/'){res.writeHead(200,{'Content-Type':'text/plain'});return res.end('ok')}
 if(req.url==='/sub'){
   const nodes=(process.env.SUB_NODES||'').split(';').filter(Boolean).map(s=>{const[h,r]=s.split('|');return `vless://${UUID}@${h}:443?encryption=none&security=tls&type=ws&host=${h}&path=%2Fws#${encodeURIComponent(r||h)}`});
   res.writeHead(200,{'Content-Type':'text/plain'});return res.end(Buffer.from(nodes.join('\n')).toString('base64'));
 }
 res.writeHead(404);res.end('not found');
});
const wss=new WebSocketServer({server,path:'/ws'});
wss.on('connection',ws=>{
 let tcp=null,buf=Buffer.alloc(0),ready=false;
 ws.on('message',data=>{
  if(ready){if(tcp&&!tcp.destroyed)tcp.write(data);return}
  buf=Buffer.concat([buf,Buffer.from(data)]);
  if(buf.length<24)return;
  const ver=buf[0],id=buf.subarray(1,17);
  if(!UUID||!id.equals(uuidBytes(UUID))){ws.close();return}
  const addon=buf[17];let off=18+addon;
  if(buf.length<off+4)return;
  const cmd=buf[off];off+=1;
  const port=buf.readUInt16BE(off);off+=2;
  const atyp=buf[off];off+=1;let host;
  if(atyp===1){if(buf.length<off+4)return;host=[...buf.subarray(off,off+4)].join('.');off+=4}
  else if(atyp===2){const len=buf[off];off+=1;if(buf.length<off+len)return;host=buf.subarray(off,off+len).toString();off+=len}
  else if(atyp===3){if(buf.length<off+16)return;const p=[];for(let i=0;i<16;i+=2)p.push(buf.readUInt16BE(off+i).toString(16));host=p.join(':');off+=16}
  else{ws.close();return}
  if(cmd!==1){ws.close();return}
  ready=true;const rest=buf.subarray(off);
  tcp=net.connect(port,host,()=>{ws.send(Buffer.from([ver,0]));if(rest.length)tcp.write(rest)});
  tcp.on('data',d=>{if(ws.readyState===1)ws.send(d)});
  tcp.on('error',()=>ws.close());tcp.on('close',()=>ws.close());
 });
 ws.on('close',()=>{if(tcp)tcp.destroy()});
});
server.listen(PORT,()=>console.log('listening',PORT));
