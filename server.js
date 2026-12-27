const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto'),{WebSocketServer}=require('ws');
const DB=path.join(__dirname,'accounts.json');
const SECRET=process.env.SECRET||crypto.randomBytes(32).toString('hex');
const MAX={o1:100,o2:100,c1:50,m1:50},rooms=new Map(Object.keys(MAX).map(k=>[k,new Map()]));
const db=Object.create(null);try{Object.assign(db,JSON.parse(fs.readFileSync(DB)))}catch{}
const sign=n=>n+'.'+crypto.createHmac('sha256',SECRET).update(n).digest('hex');
const check=t=>{const n=String(t).split('.')[0],a=Buffer.from(String(t)),b=Buffer.from(sign(n));return n&&a.length==b.length&&crypto.timingSafeEqual(a,b)?n:null};
const hash=(p,s)=>crypto.scryptSync(p,s,32).toString('hex');
const json=(res,o,c=200)=>{res.writeHead(c,{'content-type':'application/json; charset=utf-8','cache-control':'no-store'});res.end(JSON.stringify(o))};

const server=http.createServer((req,res)=>{
  const url=new URL(req.url,'http://x').pathname;
  if(url=='/api/status')return json(res,{counts:Object.fromEntries([...rooms].map(([k,r])=>[k,r.size]))});
  if(req.method=='POST'&&(url=='/api/register'||url=='/api/login')){
    let body='';req.on('data',d=>{body+=d;if(body.length>1000)req.destroy()});
    return req.on('end',()=>{try{
      const{nick,pass}=JSON.parse(body),key=nick.toLowerCase(),bad={error:'Неверный ник или пароль'};
      if(!/^[a-zA-Zа-яА-ЯёЁ0-9_]{3,16}$/.test(nick)||typeof pass!='string'||pass.length<4)return json(res,bad);
      let u=db[key];
      if(url=='/api/register'){
        if(u)return json(res,{error:'Ник занят'});
        const salt=crypto.randomBytes(16).toString('hex');u=db[key]={nick,salt,hash:hash(pass,salt)};
        fs.writeFile(DB,JSON.stringify(db),()=>{});
      }else if(!u||u.hash!=hash(pass,u.salt))return json(res,bad);
      json(res,{nick:u.nick,token:sign(u.nick)});
    }catch{json(res,{error:'Ошибка запроса'},400)}});
  }
  const page=url=='/'?'index.html':url.slice(1);
  if(!/^(index\.html|data\d+\.js)$/.test(page))return json(res,{error:'not found'},404);
  const file=path.join(__dirname,page);
  fs.stat(file,(err,st)=>{
    if(err||!st.isFile())return json(res,{error:'not found'},404);
    const etag=`"${st.size}-${Math.round(st.mtimeMs)}"`;
    if(req.headers['if-none-match']==etag){res.writeHead(304);return res.end()}
    res.writeHead(200,{'content-type':(file.endsWith('.js')?'text/javascript':'text/html')+'; charset=utf-8','content-length':st.size,'cache-control':'no-cache',etag});
    fs.createReadStream(file).pipe(res);
  });
});

const wss=new WebSocketServer({server,path:'/ws',maxPayload:1024});
let seq=0;
const word=v=>/^[a-z]{1,8}$/.test(v)?v:'';
wss.on('connection',(ws,req)=>{
  ws.on('error',()=>{});
  ws.alive=true;ws.on('pong',()=>ws.alive=true);
  const q=new URL(req.url,'http://x').searchParams,room=rooms.get(q.get('room')),name=check(q.get('token'));
  if(!name)return ws.close(4001);
  if(!room||room.size>=MAX[q.get('room')])return ws.close(4002);
  const id=++seq,send=(p,s)=>p.readyState==1&&p.send(s);
  const others=m=>{const s=JSON.stringify(m);for(const p of room.values())if(p!==ws)send(p,s)};
  for(const p of room.values())if(p.state)send(ws,JSON.stringify(p.state));
  room.set(id,ws);
  ws.on('message',raw=>{
    let m;try{m=JSON.parse(raw)}catch{return}
    if(!m)return;
    if(m.t=='s'){ws.state={t:'s',id,name,x:+m.x,y:+m.y,z:+m.z,yaw:+m.yaw,w:word(m.w),down:!!m.down,dead:!!m.dead};others(ws.state)}
    else if(m.t=='shot')others({t:'shot',id,k:word(m.k)});
    else if(m.t=='hit'){const p=room.get(m.to);if(p&&p!==ws&&m.d>0)send(p,JSON.stringify({t:'hit',from:id,name,d:Math.min(+m.d,500),w:word(m.w)}))}
    else if(m.t=='killed'){const s=JSON.stringify({t:'msg',m:`${String(m.by).slice(0,16)} убил ${name}`});for(const p of room.values())send(p,s)}
  });
  ws.on('close',()=>{room.delete(id);others({t:'bye',id})});
});
setInterval(()=>wss.clients.forEach(w=>{if(!w.alive)return w.terminate();w.alive=false;w.ping()}),30000);
server.listen(process.env.PORT||3000,'0.0.0.0',()=>console.log('CRUST server started'));
