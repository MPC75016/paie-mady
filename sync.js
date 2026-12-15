/* ===== Couche de synchronisation MADY PROCLEAN (Supabase + hors ligne) — connexion unique via le portail =====
   Remplace window.claude.use('db' | 'downloads' | 'user' | 'desktop') de la version Claude.
   La connexion est partagée avec le portail (même adresse mpc75016.github.io, même clé de session « mpcAuth ») :
   une seule connexion, sur le portail, ouvre toutes les applications autorisées. */
(function(){
const APP={code:'paie',table:'docs',prefix:'paie',titre:'Gestion de paie',history:'docs_history',sw:true,unlockOnOpen:false};
const SUPA_URL='https://okdxjoiknlaysqcynrbv.supabase.co';
const SUPA_KEY='eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6Im9rZHhqb2lrbmxheXNxY3lucmJ2Iiwicm9sZSI6ImFub24iLCJpYXQiOjE3OTYwMTkzMDIsImV4cCI6MjExMTU5NTMwMn0.0La-TwUE1cgeXtDIKdP4vILwON56PFWL9iLXMch6vSI';
const PORTAIL='https://mpc75016.github.io/portail/';
const INACTIVITE_MIN=30;
const $=s=>document.querySelector(s);
const ls={get(k){try{return localStorage.getItem(k)}catch(e){return null}},set(k,v){try{localStorage.setItem(k,v);return true}catch(e){return false}},del(k){try{localStorage.removeItem(k)}catch(e){}}};
let sb=null,session=null,readyRes,ready=new Promise(r=>readyRes=r);
const KEY=()=>APP.prefix+'Data:okdxjoiknlaysqcynrbv:'+(session?.user?.id||'');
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
  if(lim)out=out.slice(0,lim);const docs=out.map(mkDoc);return{docs,size:docs.length,empty:!docs.length,docChanges:()=>[],metadata:{fromCache:!navigator.onLine,hasPendingWrites:docs.some(d=>d.metadata.hasPendingWrites)}}}
function write(path,data,del){const s=segs(path);if(s.length%2)throw new TypeError('chemin de document invalide');const old=rows[path];
  rows[path]={d:del?(old?.d||{}):JSON.parse(JSON.stringify(data)),x:!!del,u:old?.u||'',v:(old?.v||0)+1};
  outbox[path]={path,coll:s.slice(0,-1).join('/'),data:rows[path].d,deleted:!!del,s:++seq};saveLocal();notify();schedFlush();return Promise.resolve()}
const merge=(a,b)=>{const o={...a};for(const k in b){o[k]=b[k]&&typeof b[k]==='object'&&!Array.isArray(b[k])&&o[k]&&typeof o[k]==='object'&&!Array.isArray(o[k])?merge(o[k],b[k]):b[k]}return o};
function docRef(path){return{id:segs(path).pop(),path,
  get:async()=>mkDoc(path),set:d=>write(path,d),
  update:async d=>{const r=rows[path];if(!r||r.x)throw{code:'invalid_argument',message:'document absent'};return write(path,merge(r.d,d))},
  delete:()=>write(path,null,true),acquire:async()=>({acquired:true}),
  onSnapshot(next,err){let sig=null;const l={fire(){const r=rows[path];const s=r?r.v+':'+r.x+':'+!!outbox[path]:'-';if(s===sig)return;sig=s;next(mkDoc(path))}};listeners.add(l);setTimeout(()=>l.fire(),0);return()=>listeners.delete(l)},
  collection:c=>collRef(path+'/'+c)}}
function query(coll,filters=[],ord=null,lim=0){const q={
  where:(f,op,v)=>query(coll,[...filters,[f,op,v]],ord,lim),orderBy:(f,d)=>query(coll,filters,[f,d],lim),limit:n=>query(coll,filters,ord,n),
  get:async()=>runQuery(coll,filters,ord,lim),
  onSnapshot(next,err){let sig=null;const l={fire(){const s=runQuery(coll,filters,ord,lim);const g=s.docs.map(d=>d.id+':'+rows[coll+'/'+d.id].v).join('|')+'#'+s.metadata.hasPendingWrites;if(g===sig)return;sig=g;next(s)}};listeners.add(l);setTimeout(()=>l.fire(),0);return()=>listeners.delete(l)}};return q}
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
  flushing=true;try{const{data,error}=await sb.from(APP.table).upsert(batch.map(({path,coll,data,deleted})=>({path,coll,data,deleted}))).select('*');if(error)throw error;
    const up={},em={};(data||[]).forEach(r=>{up[r.path]=r.updated_at;em[r.path]=r.updated_email||session?.user?.email||''});
    batch.forEach(b=>{if(outbox[b.path]?.s===b.s){delete outbox[b.path];if(rows[b.path]&&up[b.path]){rows[b.path].u=up[b.path];rows[b.path].e=em[b.path];rows[b.path].v++}}});saveLocal();notify();lastErr='';flushing=false;
    if(pendingCount())return flush();status()}catch(e){flushing=false;lastErr=e.message||String(e);status('err',lastErr);flushT=setTimeout(flush,15000)}}
function apply(r){if(!r?.path)return;if(r.updated_at>last)last=r.updated_at;if(outbox[r.path])return;const o=rows[r.path];
  if(o&&o.u&&o.u>=r.updated_at)return;rows[r.path]={d:r.data||{},x:!!r.deleted,u:r.updated_at,e:r.updated_email||'',v:(o?.v||0)+1};changed=true}
let changed=false;
let freshRes,freshOk=false;const freshP=new Promise(r=>freshRes=r);
async function pull(){if(!sb||!session||!navigator.onLine)return false;try{let more=true;while(more){
  let q=sb.from(APP.table).select('*').order('updated_at',{ascending:true}).limit(1000);if(last)q=q.gte('updated_at',last);
  const{data,error}=await q;if(error)throw error;const before=last;changed=false;(data||[]).forEach(apply);more=(data||[]).length===1000&&last!==before}
  saveLocal();notify();status();freshOk=true;freshRes(true);return true}catch(e){lastErr=e.message||String(e);status('err',lastErr);return false}}
let chan=null;
function realtime(){if(chan)return;chan=sb.channel('docs-'+APP.code).on('postgres_changes',{event:'*',schema:'public',table:APP.table},p=>{if(p.new&&p.new.path){changed=false;apply(p.new);if(changed){saveLocal();notify()}}}).subscribe(s=>{if(s==='SUBSCRIBED')pull()})}
addEventListener('online',()=>{status();pull().then(flush)});addEventListener('offline',()=>status());
setInterval(()=>{if(navigator.onLine){pull();flush()}},5*60*1000);
// ---------- connexion unique (portail)
function versPortail(){location.href=PORTAIL+'?retour='+encodeURIComponent(location.href.split('#')[0])}
function showGate(msg,actions){document.body.classList.add('locked');const g=$('#gateScr');if(!g)return;
  const m=$('#gateMsg');if(m)m.textContent=msg||'';['#gSetup','#gLogin','#gateBtn','#gReset'].forEach(s=>{const e=$(s);if(e)e.hidden=true});const er=$('#gateErr');if(er)er.textContent='';
  const w=$('#gWait');if(w){w.replaceChildren(...(actions||[]).map(([t,f])=>{const b=document.createElement('button');b.type='button';b.className='btn pri';b.textContent=t;b.style.margin='6px 4px 0';b.onclick=f;return b}));w.hidden=!(actions&&actions.length)}
  g.style.display='grid'}
function hideGate(){const g=$('#gateScr');if(g)g.style.display='none';if(APP.unlockOnOpen)document.body.classList.remove('locked')}
const BTN_PORTAIL=['Se connecter via le portail',versPortail];
// déconnexion automatique après 30 min sans activité, sur toutes les applis à la fois
let lastMark=0;
function marque(){const n=Date.now();if(n-lastMark<10000)return;lastMark=n;ls.set('mpcActivite',String(n))}
const inactif=()=>{const t=+ls.get('mpcActivite')||0;return t&&Date.now()-t>INACTIVITE_MIN*60000};
['click','keydown','touchstart','scroll','pointermove'].forEach(ev=>addEventListener(ev,marque,{passive:true,capture:true}));
setInterval(()=>{if(session&&inactif()){sb.auth.signOut({scope:'local'})}},60000);
async function start(){
  if(!document.getElementById('gateScr')){await new Promise(r=>document.addEventListener('DOMContentLoaded',r,{once:true}))}
  if(!window.supabase){showGate('Impossible de charger le module de connexion. Vérifiez votre connexion internet puis rechargez la page.');return}
  sb=window.supabase.createClient(SUPA_URL,SUPA_KEY,{auth:{persistSession:true,autoRefreshToken:true,detectSessionInUrl:false,storageKey:'mpcAuth'}});
  sb.auth.onAuthStateChange((ev,s)=>{if(ev==='SIGNED_OUT'){const had=!!session;session=null;if(had)showGate('Vous avez été déconnecté(e).',[BTN_PORTAIL])}else if(s)session=s});
  const{data}=await sb.auth.getSession();session=data?.session||null;
  if(session&&inactif()){await sb.auth.signOut({scope:'local'});session=null}
  if(!session){if(navigator.onLine)versPortail();else showGate('Connexion internet nécessaire pour vous connecter (via le portail).',[BTN_PORTAIL]);return}
  marque();lastMark=0;marque();
  await openData()}
let profil=null;
async function loadProfil(){if(!navigator.onLine)return null;try{const{data,error}=await sb.from('portail_profils').select('role,applis,actif,nom').eq('user_id',session.user.id).maybeSingle();if(error)return null;profil=data||{actif:false,role:'',applis:[]}}catch(e){profil=null}return profil}
async function openData(){await loadProfil();
  if(profil&&(!profil.actif||!(profil.role==='direction'||(profil.applis||[]).includes(APP.code)))){
    showGate("Votre compte n'a pas accès à l'application « "+APP.titre+" ». Demandez à la direction de l'ajouter dans le portail.",[['Retour au portail',()=>location.href=PORTAIL],['Se déconnecter',()=>sb.auth.signOut({scope:'local'}).then(()=>location.href=PORTAIL)]]);return}
  loadLocal();if(!last&&!Object.keys(rows).length){showGate('Téléchargement des données…');await pull();if(!last&&navigator.onLine&&lastErr){showGate('Erreur de synchronisation : '+lastErr,[['Réessayer',()=>location.reload()]]);return}}
  hideGate();readyRes(DB);status();realtime();pull().then(flush);
  window['__'+APP.prefix+'Mail']=session.user.email;const e=$('#acctMail');if(e)e.textContent=session.user.email}
document.addEventListener('submit',e=>{if(e.target.id==='gateForm')e.preventDefault()});
document.addEventListener('click',e=>{if(e.target.closest('[data-a=logout]')&&sb){sb.auth.signOut({scope:'local'}).then(()=>location.href=PORTAIL)}if(e.target.closest('[data-a=portail]'))location.href=PORTAIL});
// ---------- installation (PWA)
let deferred=null;addEventListener('beforeinstallprompt',e=>{e.preventDefault();deferred=e});
if('serviceWorker'in navigator&&APP.sw)addEventListener('load',()=>navigator.serviceWorker.register('sw.js',{updateViaCache:'none'}).then(r=>r.update()).catch(()=>{}));
// ---------- API utilisée par l'application
const dir=()=>profil?.role==='direction';
// lecture seule de l'appli « Gestion des salaires » (aucune écriture possible depuis ici)
window.lireSalaires=async()=>{await ready;if(!sb||!session)throw new Error('non connecté');
  const{data,error}=await sb.from('salaires_docs').select('data').eq('path','etat/main').maybeSingle();
  if(error)throw error;return data?.data||null};
window.claude={use:async k=>{
  if(k==='db')return ready;
  if(k==='user')return{id:async()=>(await ready,session?.user?.id||null),email:async()=>(await ready,session?.user?.email||''),canEdit:async()=>(await ready,dir()),isOwner:async()=>(await ready,dir()),can:async()=>true};
  if(k==='downloads')return{save:async({filename,data})=>{const blob=data instanceof Blob?data:new Blob([data]);const a=document.createElement('a');a.href=URL.createObjectURL(blob);a.download=filename;document.body.appendChild(a);a.click();setTimeout(()=>{URL.revokeObjectURL(a.href);a.remove()},4000);return{status:'saved'}}};
  if(k==='desktop')return{install:{state:async()=>{await new Promise(r=>setTimeout(r,1500));return deferred?'available':'unavailable'},request:async()=>{if(deferred){deferred.prompt();await deferred.userChoice;deferred=null}}}};
  return null}};
const meta=path=>{const r=rows[path];if(!r)return null;if(outbox[path])return{email:session?.user?.email||'',at:'',pending:true};return{email:r.e||'',at:r.u||''}};
async function history(path,limit=100){if(!APP.history)throw new Error('historique indisponible');if(!sb||!navigator.onLine)throw new Error('hors ligne');let q=sb.from(APP.history).select('*').order('changed_at',{ascending:false}).limit(limit);if(path)q=q.eq('path',path);const{data,error}=await q;if(error)throw error;return data||[]}
window['__'+APP.prefix+'Sync']={flush,pull,pendingCount,meta,history,me:()=>session?.user?.email||'',whenFresh:()=>freshP,isFresh:()=>freshOk};
start();
})();
