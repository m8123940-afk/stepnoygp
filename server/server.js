// Сохранения «Степного Гран-при»: маленький сервер для Render + Postgres (Neon)
import http from 'node:http';import crypto from 'node:crypto';import pg from 'pg';
const url=process.env.DATABASE_URL;if(!url){console.error('Нет переменной DATABASE_URL');process.exit(1)}
const db=new pg.Pool({connectionString:url,max:4,ssl:/localhost|127\.0\.0\.1/.test(url)?false:{rejectUnauthorized:true}});
await db.query('create table if not exists saves(key char(64) primary key,at bigint not null,data text not null,updated timestamptz not null default now())');
const MAX=400_000,hits=new Map();setInterval(()=>hits.clear(),60_000).unref();
const H={'access-control-allow-origin':'*','access-control-allow-methods':'GET,PUT,OPTIONS','access-control-allow-headers':'content-type','content-type':'application/json; charset=utf-8','cache-control':'no-store'};
const out=(r,c,o)=>{r.writeHead(c,H);r.end(o?JSON.stringify(o):'')};
export const app=http.createServer(async(q,r)=>{try{
 if(q.method=='OPTIONS')return out(r,204);if(q.url=='/'||q.url=='/health')return out(r,200,{ok:true});
 const ip=String(q.headers['x-forwarded-for']||q.socket.remoteAddress).split(',')[0],n=(hits.get(ip)||0)+1;hits.set(ip,n);if(n>120)return out(r,429,{error:'Слишком часто'});
 const m=/^\/save\/([\w-]{12,64})$/.exec(q.url);if(!m)return out(r,404,{error:'Нет такого адреса'});
 const key=crypto.createHash('sha256').update(m[1]).digest('hex');// сам ключ в базе не хранится
 if(q.method=='GET'){const s=await db.query('select at,data from saves where key=$1',[key]);return s.rows[0]?out(r,200,{at:Number(s.rows[0].at),data:s.rows[0].data}):out(r,404,{error:'Пусто'})}
 if(q.method=='PUT'){let b='';for await(const c of q){b+=c;if(b.length>MAX)return out(r,413,{error:'Слишком большое сохранение'})}let o;try{o=JSON.parse(b);JSON.parse(o.data)}catch{return out(r,400,{error:'Не JSON'})}if(!Number.isFinite(o.at)||typeof o.data!='string')return out(r,400,{error:'Неверный формат'});
  await db.query('insert into saves(key,at,data) values($1,$2,$3) on conflict(key) do update set at=excluded.at,data=excluded.data,updated=now() where saves.at<=excluded.at',[key,Math.round(o.at),o.data]);return out(r,200,{ok:true})}
 out(r,405,{error:'Метод не поддерживается'})}catch(e){console.error(e);out(r,500,{error:'Ошибка сервера'})}});
app.listen(process.env.PORT||3000,()=>console.log('Сервер сохранений запущен'));
