const CACHE_NAME = 'medflow-full-v20-13-pro-all-word-1click-elite-deepen-versions';
const SHELL_ASSETS = ['/', '/index.html', '/manifest.json', '/icon.svg'];

self.addEventListener('install', (event) => {
  event.waitUntil(
    caches.open(CACHE_NAME).then((cache) => cache.addAll(SHELL_ASSETS)).then(() => self.skipWaiting())
  );
});

self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches.keys()
      .then((keys) => Promise.all(keys.filter((k) => k !== CACHE_NAME).map((k) => caches.delete(k))))
      .then(() => self.clients.claim())
  );
});

self.addEventListener('fetch', (event) => {
  const req = event.request;
  if (req.method !== 'GET') return;
  const u = req.url || '';
  // Tuyet doi khong cache cac API dong (Apps Script, Gemini, PubMed, FDA, cdnjs)
  if (u.indexOf('gas_config.json') !== -1 || u.indexOf('script.google.com') !== -1 || u.indexOf('googleapis.com') !== -1 || u.indexOf('ncbi.nlm.nih.gov') !== -1 || u.indexOf('api.fda.gov') !== -1) return;
  // Network-first cho trang chinh de luon nhan ban cap nhat moi nhat tren Vercel, fallback cache khi mat wifi!
  event.respondWith(
    fetch(new Request(req, { cache: 'no-cache' })).then((resp) => {
      if (resp && resp.status === 200 && resp.type === 'basic') {
        const clone = resp.clone();
        caches.open(CACHE_NAME).then((c) => c.put(req, clone));
      }
      return resp;
    }).catch(() => caches.match(req).then((c) => c || caches.match('/index.html')))
  );
});
