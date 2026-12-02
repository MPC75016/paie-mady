/* ===== Couche de synchronisation MADY PROCLEAN (Supabase + hors ligne) =====
   Remplace window.claude.use('db' | 'downloads' | 'user' | 'desktop') de la version Claude. */
(function(){
const SUPA_URL_DEFAUT='https://okdxjoiknlaysqcynrbv.supabase.co';   // ← peut être rempli pour éviter la saisie au 1er lancement
const SUPA_KEY_DEFAUT='eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6Im9rZHhqb2lrbmxheXNxY3lucmJ2Iiwicm9sZSI6ImFub24iLCJpYXQiOjE3OTYwMTkzMDIsImV4cCI6MjExMTU5NTMwMn0.0La-TwUE1cgeXtDIKdP4vILwON56PFWL9iLXMch6vSI';
const $=s=>document.querySelector(s);
const ls={get(k){try{return localStorage.getItem(k)}catch(e){return null}},set(k,v){try{localStorage.setItem(k,v);return true}catch(e){return false}},del(k){try{localStorage.removeItem(k)}catch(e){}}};
let cfg=null;try{cfg=JSON.parse(ls.get('paieSupaCfg')||'null')}catch(e){}
if(!cfg&&SUPA_URL_DEFAUT&&SUPA_KEY_DEFAUT)cfg={url:SUPA_URL_DEFAUT,key:SUPA_KEY_DEFAUT};
let sb=null,session=null,readyRes,ready=new Promise(r=>readyRes=r);
const KEY=()=>'paieData:'+(cfg?.url||'').replace(/^https?:\/\//,'').split('.')[0]+':'+(session?.user?.id||'');
// ---------- stockage local
let rows={},outbox={},last='',seq=0,saveT=null;
function loadLocal(){try{const j=JSON.parse(ls.get(KEY())||'null');if(j){rows=j.rows||{};outbox=j.outbox||{};last=j.last||''}}catch(e){}}
function saveLocal(){clearTimeout(saveT);saveT=setTimeout(()=>{if(!ls.set(KEY(),JSON.stringify({rows,outbox,last})))status('err','Stockage local plein')},250)}
// ---------- écouteurs
const listeners=new Set();let notT=null;
function notify(){if(notT)return;notT=setTimeout(()=>{notT=null;listeners.forEach(l=>{try{l.fire()}catch(e){console.error(e)}})},0)}
const segs=p=>p.split('/');
const mkDoc=(path)=>{const r=rows[path];const ok=!!r&&!r.x;return{id:segs(path).pop(),exists:ok,data:()=>ok?JSON.parse(JSON.stringify(r.d)):undefined,metadata:{fromCache:!navigator.onLine,hasPendingWrites:!!outbox[path]}}};
function runQuery(coll,filters,ord,lim){const n=segs(coll).length+1;let out=[];
  for(const p in rows){const r=rows[p];if(r.x||!p.startsWith(coll+'/')||segs(p).length!==n)continue;
    if(filters.every(([f,op,v])=>{const x=r.d?.[f];return op==='=='?x===v:op==='!='?x!==v:op==='<'?x<v:op==='<='?x<=v:op==='>'?x>v:op==='>='?x>=v:op==='in'?v.includes(x):op==='not-in'?!v.includes(x):op==='array-contains'?Array.isArray(x)&&x.includes(v):true}))out.push(p)}
  out.sort();if(ord){const[f,d]=ord;out.sort((a,b)=>{const x=rows[a].d?.[f],y=rows[b].d?.[f];return(x>y?1:x<y?-1:0)*(d==='desc'?-1:1)})}
  if(lim)out=out.slice(0,lim);const docs=out.map(mkDoc);return{docs,size:docs.length,empty:!docs.length,docChanges:()=>[],metadata:{fromCache:!navigator.onLine,hasPendingWrites:false}}}
function write(path,data,del){const s=segs(path);if(s.length%2)throw new TypeError('chemin de document invalide');const old=rows[path];
  rows[path]={d:del?(old?.d||{}):JSON.parse(JSON.stringify(data)),x:!!del,u:old?.u||'',v:(old?.v||0)+1};
  outbox[path]={path,coll:s.slice(0,-1).join('/'),data:rows[path].d,deleted:!!del,s:++seq};saveLocal();notify();schedFlush();return Promise.resolve()}
const merge=(a,b)=>{const o={...a};for(const k in b){o[k]=b[k]&&typeof b[k]==='object'&&!Array.isArray(b[k])&&o[k]&&typeof o[k]==='object'&&!Array.isArray(o[k])?merge(o[k],b[k]):b[k]}return o};
function docRef(path){return{id:segs(path).pop(),path,
  get:async()=>mkDoc(path),set:d=>write(path,d),
  update:async d=>{const r=rows[path];if(!r||r.x)throw{code:'invalid_argument',message:'document absent'};return write(path,merge(r.d,d))},
  delete:()=>write(path,null,true),acquire:async()=>({acquired:true}),
  onSnapshot(next,err){let sig=null;const l={fire(){const r=rows[path];const s=r?r.v+':'+r.x:'-';if(s===sig)return;sig=s;next(mkDoc(path))}};listeners.add(l);setTimeout(()=>l.fire(),0);return()=>listeners.delete(l)},
  collection:c=>collRef(path+'/'+c)}}
function query(coll,filters=[],ord=null,lim=0){const q={
  where:(f,op,v)=>query(coll,[...filters,[f,op,v]],ord,lim),orderBy:(f,d)=>query(coll,filters,[f,d],lim),limit:n=>query(coll,filters,ord,n),
  get:async()=>runQuery(coll,filters,ord,lim),
  onSnapshot(next,err){let sig=null;const l={fire(){const s=runQuery(coll,filters,ord,lim);const g=s.docs.map(d=>d.id+':'+rows[coll+'/'+d.id].v).join('|');if(g===sig)return;sig=g;next(s)}};listeners.add(l);setTimeout(()=>l.fire(),0);return()=>listeners.delete(l)}};return q}
function collRef(coll){if(segs(coll).length%2===0)throw new TypeError('chemin de collection invalide');const q=query(coll);
  const gid=()=>Date.now().toString(36)+Math.random().toString(36).slice(2,10);
  return{...q,path:coll,doc:id=>docRef(coll+'/'+(id||gid())),add:async d=>{const r=docRef(coll+'/'+gid());await r.set(d);return r}}}
const DB={doc:docRef,collection:collRef};
// ---------- synchronisation
let flushing=false,flushT=null,lastErr='';
function pendingCount(){return Object.keys(outbox).length}
function status(kind,msg){const e=$('#syncSt');if(!e)return;const n=pendingCount();
  if(!navigator.onLine){e.className='chip abs';e.textContent='Hors ligne'+(n?' · '+n+' modif. en attente':'');return}
  if(kind==='err'){e.className='chip abs';e.textContent='Synchro en erreur'+(n?' · '+n+' en attente':'');e.title=msg||lastErr;return}
  e.className='chip '+(n?'rep':'ok');e.textContent=n?'Synchronisation… ('+n+')':'Synchronisé';e.title=''}
function schedFlush(ms=300){clearTimeout(flushT);flushT=setTimeout(flush,ms);status()}
async function flush(){if(flushing||!sb||!session||!navigator.onLine)return status();const batch=Object.values(outbox).slice(0,300);if(!batch.length)return status();
  flushing=true;try{const{data,error}=await sb.from('docs').upsert(batch.map(({path,coll,data,deleted})=>({path,coll,data,deleted}))).select('*');if(error)throw error;
    const up={},em={};(data||[]).forEach(r=>{up[r.path]=r.updated_at;em[r.path]=r.updated_email||session?.user?.email||''});
    batch.forEach(b=>{if(outbox[b.path]?.s===b.s){delete outbox[b.path];if(rows[b.path]&&up[b.path]){rows[b.path].u=up[b.path];rows[b.path].e=em[b.path]}}});saveLocal();lastErr='';flushing=false;
    if(pendingCount())return flush();status()}catch(e){flushing=false;lastErr=e.message||String(e);status('err',lastErr);flushT=setTimeout(flush,15000)}}
function apply(r){if(!r?.path)return;if(r.updated_at>last)last=r.updated_at;if(outbox[r.path])return;const o=rows[r.path];
  if(o&&o.u&&o.u>=r.updated_at)return;rows[r.path]={d:r.data||{},x:!!r.deleted,u:r.updated_at,e:r.updated_email||'',v:(o?.v||0)+1};changed=true}
let changed=false;
async function pull(){if(!sb||!session||!navigator.onLine)return;try{let more=true;while(more){
  let q=sb.from('docs').select('*').order('updated_at',{ascending:true}).limit(1000);if(last)q=q.gte('updated_at',last);
  const{data,error}=await q;if(error)throw error;const before=last;changed=false;(data||[]).forEach(apply);more=(data||[]).length===1000&&last!==before}
  saveLocal();notify();status()}catch(e){lastErr=e.message||String(e);status('err',lastErr)}}
let chan=null;
function realtime(){if(chan)return;chan=sb.channel('docs-paie').on('postgres_changes',{event:'*',schema:'public',table:'docs'},p=>{if(p.new&&p.new.path){changed=false;apply(p.new);if(changed){saveLocal();notify()}}}).subscribe(s=>{if(s==='SUBSCRIBED')pull()})}
addEventListener('online',()=>{status();pull().then(flush)});addEventListener('offline',()=>status());
setInterval(()=>{if(navigator.onLine){pull();flush()}},5*60*1000);
// ---------- écrans de configuration et de connexion
function showGate(mode,msg){document.body.classList.add('locked');const f=$('#gateForm');$('#gateErr').textContent='';
  $('#gateMsg').textContent=msg||(mode==='setup'?'Première configuration : collez l\'adresse et la clé publique de votre projet Supabase.':'Connectez-vous avec votre e-mail et votre mot de passe.');
  f.dataset.mode=mode;$('#gSetup').hidden=mode!=='setup';$('#gLogin').hidden=mode!=='login';$('#gWait').hidden=mode!=='wait';$('#gateBtn').hidden=mode==='wait';
  $('#gateBtn').textContent=mode==='setup'?'Enregistrer':'Se connecter';$('#gReset').hidden=mode!=='login';
  document.getElementById('gateScr').style.display='grid';setTimeout(()=>(mode==='setup'?$('#gUrl'):$('#gEmail'))?.focus(),50)}
function hideGate(){document.getElementById('gateScr').style.display='none'}
async function start(){
  if(!cfg){showGate('setup');return}
  if(!window.supabase){showGate('wait','Impossible de charger le module de synchronisation. Vérifiez votre connexion internet puis rechargez la page.');return}
  sb=window.supabase.createClient(cfg.url,cfg.key,{auth:{persistSession:true,autoRefreshToken:true,storageKey:'paieAuth'}});
  sb.auth.onAuthStateChange((ev,s)=>{session=s||session;if(ev==='SIGNED_OUT'){session=null;location.reload()}});
  const{data}=await sb.auth.getSession();session=data?.session||null;
  if(!session){showGate('login');return}
  await openData()}
async function openData(){loadLocal();if(!last&&!Object.keys(rows).length){showGate('wait','Téléchargement des données…');await pull();if(!last&&navigator.onLine&&lastErr){showGate('wait','Erreur de synchronisation : '+lastErr);return}}
  hideGate();readyRes(DB);status();realtime();pull().then(flush);
  window.__paieMail=session.user.email;const e=$('#acctMail');if(e)e.textContent=session.user.email}
document.addEventListener('submit',async e=>{if(e.target.id!=='gateForm')return;e.preventDefault();const f=e.target,b=$('#gateBtn');$('#gateErr').textContent='';
  if(f.dataset.mode==='setup'){const url=$('#gUrl').value.trim().replace(/\/rest\/v1\/?$/,'').replace(/\/+$/,''),key=$('#gKey').value.trim();
    if(!/^https:\/\/[a-z0-9-]+\.supabase\.co$/i.test(url)){$('#gateErr').textContent='Adresse attendue : https://xxxx.supabase.co';return}if(key.length<40){$('#gateErr').textContent='Clé publique (anon) incomplète';return}
    cfg={url,key};ls.set('paieSupaCfg',JSON.stringify(cfg));start();return}
  b.disabled=true;try{const{data,error}=await sb.auth.signInWithPassword({email:$('#gEmail').value.trim(),password:$('#gPw').value});if(error)throw error;session=data.session;await openData()}
  catch(er){$('#gateErr').textContent=/invalid/i.test(er.message||'')?'E-mail ou mot de passe incorrect.':(navigator.onLine?er.message:'Pas de connexion internet : la première connexion doit se faire en ligne.')}b.disabled=false});
document.addEventListener('click',e=>{if(e.target.id==='gReset'){ls.del('paieSupaCfg');location.reload()}if(e.target.closest('[data-a=logout]')&&sb){sb.auth.signOut()}});
// ---------- installation (PWA)
let deferred=null;addEventListener('beforeinstallprompt',e=>{e.preventDefault();deferred=e});
if('serviceWorker'in navigator)addEventListener('load',()=>navigator.serviceWorker.register('sw.js',{updateViaCache:'none'}).then(r=>r.update()).catch(()=>{}));
// ---------- API utilisée par l'application
window.claude={use:async k=>{
  if(k==='db')return ready;
  if(k==='user')return{id:async()=>(await ready,session?.user?.id||null)};
  if(k==='downloads')return{save:async({filename,data})=>{const blob=data instanceof Blob?data:new Blob([data]);const a=document.createElement('a');a.href=URL.createObjectURL(blob);a.download=filename;document.body.appendChild(a);a.click();setTimeout(()=>{URL.revokeObjectURL(a.href);a.remove()},4000);return{status:'saved'}}};
  if(k==='desktop')return{install:{state:async()=>{await new Promise(r=>setTimeout(r,1500));return deferred?'available':'unavailable'},request:async()=>{if(deferred){deferred.prompt();await deferred.userChoice;deferred=null}}}};
  return null}};
const meta=path=>{const r=rows[path];if(!r)return null;if(outbox[path])return{email:session?.user?.email||'',at:'',pending:true};return{email:r.e||'',at:r.u||''}};
async function history(path,limit=100){if(!sb||!navigator.onLine)throw new Error('hors ligne');let q=sb.from('docs_history').select('*').order('changed_at',{ascending:false}).limit(limit);if(path)q=q.eq('path',path);const{data,error}=await q;if(error)throw error;return data||[]}
window.__paieSync={flush,pull,pendingCount,meta,history,me:()=>session?.user?.email||''};
document.readyState==='loading'?document.addEventListener('DOMContentLoaded',start):start();
})();
