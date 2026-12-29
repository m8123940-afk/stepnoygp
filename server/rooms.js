// Онлайн «Степного Гран-при»: комнаты и общая площадь через этот же сервер, без прямых соединений между игроками
import {WebSocketServer} from 'ws';import crypto from 'node:crypto';
export const SQ=24,ROOM=8;// игроков на площади и в комнате
const HEAVY=['g','l','bd','dm','bk'],rooms=new Map(),ips=new Map(),ban=new Map();let total=0;
const J=(m,o)=>{if(m.ws.readyState==1)m.ws.send(typeof o=='string'?o:JSON.stringify(o))};
const vis=R=>[...R.M.values()].filter(m=>!m.gh),pubs=()=>[...rooms.values()].filter(r=>r.pub);
export const onlineN=()=>pubs().reduce((a,r)=>a+vis(r).length,0);
// команда хозяина доходит сразу, а не при следующем опросе
export const pushCmd=(c,who)=>{for(const R of pubs())for(const m of R.M.values()){if(who?m.sid!==who:m.adm)continue;J(m,{cmd:[c]});if(c.k=='mute')m.mute=Date.now()+Math.min(3600,Math.max(10,+c.v||60))*1000;if(c.k=='kick'){ban.set(m.sid||m.ip,Date.now()+6e5);setTimeout(()=>m.ws.close(4003,'kick'),1500)}}};
export const pushHub=()=>{for(const R of pubs())for(const m of R.M.values())J(m,{hub:1})};
const slotOf=R=>{const u=new Set([...R.M.values()].map(m=>m.slot));let i=0;while(u.has(i))i++;return i<SQ?i:-1};
const drop=(R,m)=>{if(R.M.get(m.id)!==m)return;R.M.delete(m.id);if(!m.gh)for(const o of R.M.values())J(o,{l:m.id});if(!R.M.size){clearInterval(R.tm);rooms.delete(R.code);return}elect(R)};
const elect=R=>{const h=R.M.get(R.host);if(h&&!h.gh)return;const n=vis(R)[0];R.host=n?.id||'';if(n)J(n,{host:1})};
function room(code,pub){let R=rooms.get(code);if(!R){R={code,pub,M:new Map(),host:'',n:0};rooms.set(code,R);let last=0;R.tm=setInterval(()=>{const t=Date.now();if(t-last<(R.M.size>10?125:85))return;last=t;tick(R)},30)}return R}
function tick(R){R.n++;const L=[];for(const m of R.M.values()){if(m.gh||!m.last){m.str='';continue}if(m.dirty||R.M.size&&!m.str){const o={...m.last,...m.hv,id:m.id,x:m.ix,h:m.id===R.host?1:0};if(R.pub){o.hb=m.slot+1;o.ad=m.adm?1:0;if(m.sid)o.id2=m.sid}else delete o.ad;m.big=!!m.hv||!!o.e;m.str=JSON.stringify(o)}if(m.dirty)L.push(m)}
 for(const r of R.M.values()){if(r.ws.bufferedAmount>3e5){if(r.ws.bufferedAmount>3e6)r.ws.terminate();continue}let s='';
  if(r.need){r.need=0;for(const m of R.M.values())if(m!==r&&!m.gh&&m.last)s+=(s?',':'')+JSON.stringify({...JSON.parse(m.str||'{}'),...m.full})}
  else for(const m of L){if(m===r)continue;/* далёких на площади достаточно обновлять реже */if(R.pub&&!m.big&&m.at&&r.at&&m.last.sc==1&&(m.at[0]-r.at[0])**2+(m.at[1]-r.at[1])**2>9e4&&(R.n+m.ix)%4)continue;s+=(s?',':'')+m.str}
  if(s)J(r,'{"p":['+s+']}')}
 for(const m of L){m.dirty=0;m.hv=null}}
export function attach(srv,{idOf,isAdm,hub}){const wss=new WebSocketServer({server:srv,path:'/ws',maxPayload:40_000,perMessageDeflate:false});
 wss.on('connection',(ws,q)=>{const ip=String(q.headers['x-forwarded-for']||q.socket.remoteAddress).split(',')[0],nI=(ips.get(ip)||0)+1;if(total>400||nI>60)return ws.close(4008,'много');ips.set(ip,nI);total++;let R=null,m=null,cnt=0,bad=0,live=1,seen=Date.now();
  const sec=setInterval(()=>{cnt=0},1000),png=setInterval(()=>{if(!live||Date.now()-seen>9e4)return ws.close(4000,'idle'),setTimeout(()=>ws.terminate(),2000);live=0;ws.ping()},25_000),jt=setTimeout(()=>{if(!m)ws.close(4001,'join')},10_000);
  ws.on('pong',()=>live=1);ws.on('error',()=>{});ws.on('close',()=>{clearInterval(sec);clearInterval(png);clearTimeout(jt);total--;const k=ips.get(ip)-1;k>0?ips.set(ip,k):ips.delete(ip);if(R&&m)drop(R,m)});
  const fail=c=>{ws.send(JSON.stringify({err:c}));ws.close(4002,c)};
  ws.on('message',(d,bin)=>{if(++cnt>50){if(++bad>400)ws.terminate();return}seen=Date.now();
   if(bin){/* голос: слышат те, кто рядом */if(!m||m.gh||d.length>1500||m.mute>seen)return;const b=Buffer.concat([Buffer.from([m.ix]),d]);for(const o of R.M.values())if(o!==m&&o.ws.readyState==1&&o.ws.bufferedAmount<6e4&&(!R.pub||!m.at||!o.at||(m.at[0]-o.at[0])**2+(m.at[1]-o.at[1])**2<1e4))o.ws.send(b,{binary:true});return}
   let o;try{o=JSON.parse(d)}catch{return}if(!o||typeof o!='object')return;
   if(!m){let code=String(o.j||'').toUpperCase();if(!/^[A-Z0-9]{3,8}$/.test(code))return fail('code');const key=/^[\w-]{12,64}$/.test(o.key||'')?o.key:'',sid=key?idOf(key):'',adm=!!key&&isAdm(key),pub=!!o.pub;
    if(pub){if((ban.get(sid||ip)||0)>seen)return fail('ban');for(let i=1;;i++){code=i<2?'HUB':'HUB'+i;const r=rooms.get(code);if(!r||vis(r).length<SQ||[...r.M.values()].some(x=>sid&&x.sid===sid))break}}
    else{if(/^HUB/.test(code))return fail('code');const r=rooms.get(code);if(o.host&&r)return fail('busy');if(!o.host&&!r&&!o.re)return fail('none');if(r&&r.M.size>=ROOM)return fail('full')}
    clearTimeout(jt);R=room(code,pub);if(sid)for(const x of[...R.M.values()])if(x.sid===sid){drop(R,x);x.ws.close(4004,'twice');if(!rooms.has(code))R=room(code,pub)}
    const ux=new Set([...R.M.values()].map(x=>x.ix));let ix=1;while(ux.has(ix))ix++;m={ws,ip,sid,adm,ix,id:crypto.randomBytes(5).toString('hex').slice(0,9),slot:-1,gh:adm&&!!o.gh,full:{},hv:null,last:null,dirty:0,need:1,at:null,mute:0};if(pub&&!m.gh)m.slot=slotOf(R);const n=vis(R).length;R.M.set(m.id,m);if(!m.gh&&!R.M.get(R.host))R.host=m.id;elect(R);J(m,{w:m.id,code,slot:m.slot,n,host:R.host===m.id?1:0});return}
   // призрак: сервер верит только ключу хозяина, остальным о нём не сообщается ничего
   if(o.gh&&m.adm){if(Array.isArray(o.at))m.at=[+o.at[0]||0,+o.at[1]||0];if(!m.gh){m.gh=true;m.last=null;m.slot=-1;m.full={};m.hv=null;m.dirty=0;for(const x of R.M.values())if(x!==m)J(x,{l:m.id});elect(R)}return}
   if(m.gh){m.gh=false;if(R.pub){m.slot=slotOf(R);J(m,{slot:m.slot})}elect(R)}
   for(const k of['id','x','h','hb','id2','ad','gh','pi'])delete o[k];if(m.mute>seen&&Array.isArray(o.e))o.e=o.e.filter(e=>e?.[1]!='ch');
   for(const k of HEAVY)if(o[k]!==undefined){m.full[k]=o[k];(m.hv||(m.hv={}))[k]=o[k];delete o[k]}
   /* пешеход может быть далеко от своей машины */if(Array.isArray(o.ft))m.at=[+o.ft[1]||0,+o.ft[3]||0];else if(Array.isArray(o.s))m.at=[+o.s[0]||0,+o.s[2]||0];m.last=o;m.dirty=1})});
 setInterval(()=>{const t=Date.now();for(const[k,v]of ban)if(v<t)ban.delete(k)},60_000).unref();return wss}
