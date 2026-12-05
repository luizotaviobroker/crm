// guarda o app e a base de empresas no aparelho; o banco (Firebase) não passa por aqui
const SHELL='crm-shell-v10', DATA='crm-mtb-v1', LIB='crm-lib-v1';
const FILES=['./','index.html','bridge.js','firebase-config.js','manifest.webmanifest','icon-192.png','icon-512.png','icon-180.png'];
self.addEventListener('install',e=>{e.waitUntil(caches.open(SHELL).then(c=>Promise.all(FILES.map(f=>fetch(f,{cache:'no-store'}).then(r=>r.ok&&c.put(f,r)).catch(()=>{})))).then(()=>self.skipWaiting()))});
self.addEventListener('activate',e=>{e.waitUntil(caches.keys().then(ks=>Promise.all(ks.filter(k=>k!==SHELL&&k!==DATA&&k!==LIB).map(k=>caches.delete(k)))).then(()=>self.clients.claim()))});
let UPD=null;
// a página pergunta depois de abrir se chegou versão nova
self.addEventListener('message',e=>{if(e.data&&e.data.t==='ask'&&e.source)(UPD||Promise.resolve(false)).then(c=>{if(c)e.source.postMessage({t:'crm-upd'})})});
self.addEventListener('fetch',e=>{const u=new URL(e.request.url);
  // bibliotecas do Firebase (endereço com versão fixa = nunca mudam): ficam guardadas no aparelho, o app não precisa baixar de novo
  if(e.request.method==='GET'&&u.host==='www.gstatic.com'&&u.pathname.startsWith('/firebasejs/')){e.respondWith(caches.open(LIB).then(async c=>{const hit=await c.match(e.request.url);if(hit)return hit;const r=await fetch(e.request);if(r.ok)c.put(e.request.url,r.clone());return r}));return}
  // fontes do Google: a folha de estilo trava a primeira pintura da tela se tiver que ir buscar na internet; guardadas, abrem na hora
  if(e.request.method==='GET'&&(u.host==='fonts.googleapis.com'||u.host==='fonts.gstatic.com')){e.respondWith(caches.open(LIB).then(async c=>{const hit=await c.match(e.request.url);
    const net=fetch(e.request).then(r=>{if(r.ok||r.type==='opaque')c.put(e.request.url,r.clone());return r});if(hit){if(u.host==='fonts.googleapis.com')e.waitUntil(net.catch(()=>{}));return hit}return net}));return}
  if(e.request.method!=='GET'||u.origin!==location.origin)return;
  if(u.pathname.includes('/mtb/')){e.respondWith(caches.open(DATA).then(async c=>{const hit=await c.match(e.request);if(hit)return hit;const r=await fetch(e.request);if(r.ok)c.put(e.request,r.clone());return r}));return}
  // app: abre na hora com a cópia guardada e baixa a nova em segundo plano; se mudou, avisa a página
  if(e.request.mode==='navigate'||/\/(index\.html)?$/.test(u.pathname)||/\.(js|webmanifest|png)$/.test(u.pathname)){
    const nav=e.request.mode==='navigate',key=nav?'index.html':e.request;
    const pair=caches.open(SHELL).then(c=>c.match(key,{ignoreSearch:true})).then(h=>h?[h,h.clone()]:[null,null]);
    const netP=fetch(nav?e.request.url:e.request,{cache:'no-store'});
    const updP=Promise.all([pair,netP]).then(async([[,hit],r])=>{if(!r.ok)return false;const c=await caches.open(SHELL);
      if(!nav){await c.put(key,r.clone());return false}
      const t=await r.clone().text(),old=hit?await hit.text():null;await c.put(key,r);return old!==null&&old!==t}).catch(()=>false);
    if(nav)UPD=updP;
    e.waitUntil(updP);
    e.respondWith(pair.then(([hit])=>hit?hit:netP.then(r=>r.clone()).catch(()=>caches.match('index.html'))));return}
  e.respondWith(fetch(e.request,{cache:'no-store'}).catch(()=>caches.match(e.request,{ignoreSearch:true})))});
