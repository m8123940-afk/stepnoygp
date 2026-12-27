// Сохранения «Степного Гран-при»: маленький сервер для Render + Postgres (Neon)
import http from 'node:http';import crypto from 'node:crypto';import pg from 'pg';
const url=process.env.DATABASE_URL;if(!url){console.error('Нет переменной DATABASE_URL');process.exit(1)}
const db=new pg.Pool({connectionString:url,max:4,ssl:/localhost|127\.0\.0\.1/.test(url)?false:{rejectUnauthorized:true}});
await db.query('create table if not exists saves(key char(64) primary key,at bigint not null,data text not null,updated timestamptz not null default now())');
const MAX=400_000,hits=new Map();setInterval(()=>hits.clear(),60_000).unref();
// панель хозяина: в коде только отпечаток ключа, сам ключ знает лишь его владелец
const ADM=Buffer.from(process.env.ADMIN_HASH||'0e2161eb191fd17a1924e2a8c52d344f6668f2fd21336261ecb8df9aaf3a6258','hex'),isAdm=q=>{const k=/^Bearer ([\w-]{12,64})$/.exec(q.headers.authorization||'');return!!k&&crypto.timingSafeEqual(crypto.createHash('sha256').update('adm1:'+k[1]).digest(),ADM)};
await db.query('create table if not exists meta(k text primary key,v text not null)');let news={id:0,msg:'',mul:1,gift:0};{const n=await db.query("select v from meta where k='news'");if(n.rows[0])news=JSON.parse(n.rows[0].v)}
const body=async(q,max)=>{let b='';for await(const c of q){b+=c;if(b.length>max)return null}return b};
const H={'access-control-allow-origin':'*','access-control-allow-methods':'GET,PUT,POST,OPTIONS','access-control-allow-headers':'content-type,authorization','access-control-max-age':'86400','content-type':'application/json; charset=utf-8','cache-control':'no-store'};
const out=(r,c,o)=>{r.writeHead(c,H);r.end(o?JSON.stringify(o):'')};
export const app=http.createServer(async(q,r)=>{try{
 if(q.method=='OPTIONS')return out(r,204);if(q.url=='/'||q.url=='/health')return out(r,200,{ok:true});
 const ip=String(q.headers['x-forwarded-for']||q.socket.remoteAddress).split(',')[0],n=(hits.get(ip)||0)+1;hits.set(ip,n);if(n>120)return out(r,429,{error:'Слишком часто'});
 if(q.url=='/news'&&q.method=='GET')return out(r,200,news);
 if(q.url=='/admin'&&q.method=='POST'){if(!isAdm(q))return out(r,403,{error:'Нет доступа'});const b=await body(q,4000);let o;try{o=JSON.parse(b)}catch{return out(r,400,{error:'Не JSON'})}
  if(o.do=='news'){const gift=Math.min(1e6,Math.max(0,Math.round(+o.gift||0)));news={id:gift?Date.now():news.id,msg:String(o.msg||'').slice(0,140),mul:[1,2,3].includes(+o.mul)?+o.mul:1,gift:gift||news.gift};await db.query("insert into meta(k,v) values('news',$1) on conflict(k) do update set v=excluded.v",[JSON.stringify(news)]);return out(r,200,{news})}
  if(o.do=='stats'){const c=await db.query("select count(*)::int total,count(*) filter(where updated>now()-interval '1 day')::int as day,count(*) filter(where updated>now()-interval '7 days')::int as week from saves"),t=await db.query("select extract(epoch from updated)*1000 as at,left(data::json->>'name',16) as name,(data::json->>'money')::float8 as money,(data::json#>>'{stat,races}')::float8 as races from saves order by updated desc limit 60");return out(r,200,{...c.rows[0],top:t.rows.map(x=>({at:Math.round(x.at),name:x.name,money:x.money||0,races:x.races||0}))})}
  return out(r,400,{error:'Неизвестная команда'})}
 const m=/^\/save\/([\w-]{12,64})$/.exec(q.url);if(!m)return out(r,404,{error:'Нет такого адреса'});
 const key=crypto.createHash('sha256').update(m[1]).digest('hex');// сам ключ в базе не хранится
 if(q.method=='GET'){const s=await db.query('select at,data from saves where key=$1',[key]);return s.rows[0]?out(r,200,{at:Number(s.rows[0].at),data:s.rows[0].data}):out(r,404,{error:'Пусто'})}
 if(q.method=='PUT'){let b='';for await(const c of q){b+=c;if(b.length>MAX)return out(r,413,{error:'Слишком большое сохранение'})}let o;try{o=JSON.parse(b);JSON.parse(o.data)}catch{return out(r,400,{error:'Не JSON'})}if(!Number.isFinite(o.at)||typeof o.data!='string')return out(r,400,{error:'Неверный формат'});
  await db.query('insert into saves(key,at,data) values($1,$2,$3) on conflict(key) do update set at=excluded.at,data=excluded.data,updated=now() where saves.at<=excluded.at',[key,Math.round(o.at),o.data]);return out(r,200,{ok:true})}
 out(r,405,{error:'Метод не поддерживается'})}catch(e){console.error(e);out(r,500,{error:'Ошибка сервера'})}});
app.listen(process.env.PORT||3000,()=>console.log('Сервер сохранений запущен'));
