/**
 * MEDFLOW STUDIO V19.0 PRO — ZERO-URLFETCH VERCEL AI GATEWAY (/api/ai-proxy)
 * Chay 100% tren Vercel Serverless Node.js (0d, 0 ton han muc 20.000 urlfetch/ngay cua Google Apps Script!)
 * Ho tro:
 *  - mode: 'chat_rag'    -> Chat AI Lam sang + Super Brain RAG + PubMed/openFDA + Hoi Chan 2 AI
 *  - mode: 'vision_ocr'  -> Vision OCR song song 18 Key truc tiep voi Google Gemini API
 *  - mode: 'card_11k'    -> Tao phac do 11 Khoi Y Khoa cho bai Video/Tai lieu (FIX ALL 0-urlfetch)
 *  - mode: 'gemini_raw'  -> Goi Gemini da nang (Text / Vision / JSON)
 *  - mode: 'wake_worker' -> Danh thuc GitHub Actions Video Worker & Doc Worker truc tiep tu Vercel
 */
const fs = require('fs');
const path = require('path');

const DEFAULT_GAS_URL = 'https://script.google.com/macros/s/AKfycbySiCOZQsxX6jgt7T2tc_7iyEX8--1wUPHKCXAEMJngkzff1tfJ_N9-vXBbloVBaUpL/exec';

// In-memory warm cache across invocations (15m key pool, 10m auth tokens, per-key+model 429 cooldowns)
const POOL_CACHE = {
  keys: [],
  keyHub: [],
  visionOcrPrompt: '',
  groqApiKey: '',
  ghToken: '',
  ghRepo: 'baigiaidenroi-com/medflow',
  ghWorkflow: 'medflow-cloud-worker.yml',
  loadedAt: 0,
  gasUrl: ''
};
const AUTH_CACHE = new Map();
const COOLDOWN_MAP = new Map();
const DEAD_KEYS = new Set();
const DEAD_MODELS = new Map();
const KEY_USAGE_TODAY = new Map();
const LAST_CALL_MAP = new Map();
const DISCOVERED_GEMINI = { loadedAt: 0, all: [], elite: [], lite: [], gemma: [], visionBonus: [] };
const DISCOVERED_GROQ = { loadedAt: 0, models: [] };

async function discoverLiveGroqModels(force) {
  const now = Date.now();
  if (!force && DISCOVERED_GROQ.models.length > 0 && (now - DISCOVERED_GROQ.loadedAt < 21600000)) {
    return DISCOVERED_GROQ.models;
  }
  const hubGroq = (POOL_CACHE.keyHub || []).find((x) => x && x.enabled !== false && String(x.provider || '').toLowerCase() === 'groq' && x.apiKey);
  const gKey = String((hubGroq && hubGroq.apiKey) || POOL_CACHE.groqApiKey || process.env.GROQ_API_KEY || '').trim();
  const found = [];
  if (gKey) {
    const ctrl = new AbortController();
    const tmr = setTimeout(() => ctrl.abort(), 7000);
    try {
      const r = await fetch('https://api.groq.com/openai/v1/models', {
        headers: { 'Authorization': 'Bearer ' + gKey },
        signal: ctrl.signal
      });
      clearTimeout(tmr);
      if (r.ok) {
        const d = await r.json();
        const arr = Array.isArray(d.data) ? d.data : [];
        arr.forEach((m) => {
          const id = String((m && m.id) || '').trim();
          if (!id || /whisper|guard|tts|playai|orpheus|safeguard|embed|vision-preview|compound-beta/i.test(id)) return;
          if (found.indexOf(id) === -1) found.push(id);
        });
      }
    } catch (eG) {
      clearTimeout(tmr);
    }
  }
  const scoreGroq = (id) => {
    const l = id.toLowerCase();
    if (/gpt-oss-120b/.test(l)) return 100;
    if (/llama-4-maverick/.test(l)) return 96;
    if (/llama-4-scout/.test(l)) return 92;
    if (/qwen.*32b|qwen3/.test(l)) return 88;
    if (/llama-3\.3-70b/.test(l)) return 85;
    if (/gpt-oss-20b/.test(l)) return 80;
    if (/llama-3\.1-8b-instant/.test(l)) return 75;
    return 50;
  };
  const ranked = (found.length ? found : ['openai/gpt-oss-120b', 'meta-llama/llama-4-scout-17b-16e-instruct', 'llama-3.1-8b-instant', 'llama-3.3-70b-versatile'])
    .sort((a, b) => scoreGroq(b) - scoreGroq(a));
  DISCOVERED_GROQ.loadedAt = now;
  DISCOVERED_GROQ.models = ranked;
  return ranked;
}

const PROVIDER_META_V200 = {
  gemini: { label: 'Gemini', color: '#2563eb', baseUrl: 'https://generativelanguage.googleapis.com/v1beta', defaultModel: 'gemini-3.8-flash' },
  groq: { label: 'Groq', color: '#ea580c', baseUrl: 'https://api.groq.com/openai/v1', defaultModel: 'llama-3.3-70b-versatile' },
  openrouter: { label: 'OpenRouter', color: '#7c3aed', baseUrl: 'https://openrouter.ai/api/v1', defaultModel: 'google/gemma-4-31b-it:free' },
  mistral: { label: 'Mistral', color: '#d97706', baseUrl: 'https://api.mistral.ai/v1', defaultModel: 'mistral-large-latest' },
  nvidia: { label: 'NVIDIA NIM', color: '#16a34a', baseUrl: 'https://integrate.api.nvidia.com/v1', defaultModel: 'meta/llama-3.3-70b-instruct' },
  sambanova: { label: 'SambaNova', color: '#0891b2', baseUrl: 'https://api.sambanova.ai/v1', defaultModel: 'Meta-Llama-3.3-70B-Instruct' },
  other: { label: 'Khác', color: '#475569', baseUrl: '', defaultModel: '' }
};

function getGoogleResetDayKey() {
  try {
    return new Intl.DateTimeFormat('en-CA', { timeZone: 'America/Los_Angeles', year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date());
  } catch (eTz) {
    return new Date(Date.now() - 8 * 3600000).toISOString().slice(0, 10);
  }
}

function getSmartDailyCooldownMsV208() {
  // Khong khoa qua 12 phut trong RAM Vercel de mo khoa NGAY lap tuc khi Google reset 00:00 gio Thai Binh Duong (~14:00-15:00 VN)!
  return 720000;
}

function recordKeyUsageV200(kIdx, modelNm, isRpdExhausted) {
  const dk = getGoogleResetDayKey();
  const mapKey = kIdx + '::' + modelNm;
  const cur = KEY_USAGE_TODAY.get(mapKey);
  if (!cur || cur.dayKey !== dk) {
    KEY_USAGE_TODAY.set(mapKey, { dayKey: dk, count: isRpdExhausted ? 0 : 1, rpdExhausted: Boolean(isRpdExhausted) });
  } else {
    if (!isRpdExhausted) cur.count++;
    if (isRpdExhausted) cur.rpdExhausted = true;
  }
}

function isBlockedZeroQuotaGeminiModel(slug) {
  const s = String(slug || '').toLowerCase();
  if (!s) return true;
  if (/tts|image|imagen|veo|lyria|genie|banana|embedding|aqa|bison|gecko|learnlm|computer-use|deep-research|-live|native-audio|transcribe|decision|omni|antigravity/i.test(s)) return true;
  if (/^gemini-1\.|^gemini-2\.0-|^gemini-2\.5-pro|^gemini-3\.1-pro|^gemini-4-(?:neon|carbon|argon)|-latest$/i.test(s)) return true;
  return false;
}

async function discoverLiveGeminiModels(force) {
  const now = Date.now();
  if (!force && DISCOVERED_GEMINI.all.length > 0 && (now - DISCOVERED_GEMINI.loadedAt < 21600000)) {
    return DISCOVERED_GEMINI;
  }
  const probeKey = POOL_CACHE.keys.find((k) => k && !k.startsWith('AQ.')) || POOL_CACHE.keys[0] || '';
  const found = [];
  if (probeKey) {
    const ctrl = new AbortController();
    const tmr = setTimeout(() => ctrl.abort(), 9000);
    try {
      const r = await fetch('https://generativelanguage.googleapis.com/v1beta/models?pageSize=100&key=' + encodeURIComponent(probeKey), { signal: ctrl.signal });
      clearTimeout(tmr);
      if (r.ok) {
        const d = await r.json();
        const arr = Array.isArray(d.models) ? d.models : [];
        arr.forEach((m) => {
          const methods = Array.isArray(m.supportedGenerationMethods) ? m.supportedGenerationMethods : [];
          if (methods.indexOf('generateContent') === -1) return;
          const slug = String(m.name || '').replace(/^models\//i, '').trim();
          if (!slug || isBlockedZeroQuotaGeminiModel(slug)) return;
          if (found.indexOf(slug) === -1) found.push(slug);
        });
      }
    } catch (eD) {
      clearTimeout(tmr);
    }
  }

  const pool = found.length ? found : [
    'gemini-4-hydrogen', 'gemini-3.8-flash', 'gemini-3.6-flash', 'gemini-3-flash-preview', 'gemini-2.5-flash',
    'gemini-3.5-flash-lite', 'gemini-3.1-flash-lite', 'gemini-2.5-flash-lite', 'gemini-robotics-er-2-preview',
    'gemma-4-31b-it', 'gemma-4-26b-it', 'gemma-3-27b-it', 'gemma-3-12b-it'
  ];

  const rankElite = (s) => {
    const l = s.toLowerCase();
    if (/hydrogen/.test(l)) return 100;
    if (/gemini-4.*flash/.test(l)) return 98;
    if (/gemini-3\.8-flash(?!.*lite)/.test(l)) return 96;
    if (/gemini-3\.7-flash(?!.*lite)/.test(l)) return 94;
    if (/gemini-3\.6-flash(?!.*lite)/.test(l)) return 92;
    if (/gemini-3\.5-flash(?!.*lite)/.test(l)) return 90;
    if (/gemini-3(\.0)?-flash(?!.*lite)/.test(l)) return 86;
    if (/gemini-2\.5-flash(?!.*lite)/.test(l)) return 80;
    return 0;
  };
  const rankLite = (s) => {
    const l = s.toLowerCase();
    if (/gemini-3\.5-flash-lite/.test(l)) return 100;
    if (/gemini-3\.1-flash-lite/.test(l)) return 95;
    if (/gemini-3.*flash-lite/.test(l)) return 90;
    if (/gemini-2\.5-flash-lite/.test(l)) return 80;
    if (/flash-lite/.test(l)) return 75;
    return 0;
  };
  const rankGemma = (s) => {
    const l = s.toLowerCase();
    if (/gemma-4-31b/.test(l)) return 100;
    if (/gemma-4-26b/.test(l)) return 95;
    if (/gemma-4/.test(l)) return 90;
    if (/gemma-3-27b/.test(l)) return 80;
    if (/gemma-3-12b/.test(l)) return 70;
    if (/^gemma-/.test(l)) return 50;
    return 0;
  };

  const elite = pool.filter((s) => rankElite(s) > 0).sort((a, b) => rankElite(b) - rankElite(a));
  const lite = pool.filter((s) => rankLite(s) > 0).sort((a, b) => rankLite(b) - rankLite(a));
  const gemma = pool.filter((s) => rankGemma(s) > 0).sort((a, b) => rankGemma(b) - rankGemma(a));
  const visionBonus = pool.filter((s) => /robotics/i.test(s));

  const accounted = new Set([].concat(elite, lite, gemma, visionBonus));
  pool.forEach((s) => {
    if (!accounted.has(s)) {
      if (/lite/i.test(s)) lite.push(s);
      else if (/gemma/i.test(s)) gemma.push(s);
      else elite.push(s);
    }
  });

  DISCOVERED_GEMINI.loadedAt = now;
  DISCOVERED_GEMINI.all = pool;
  DISCOVERED_GEMINI.elite = elite;
  DISCOVERED_GEMINI.lite = lite;
  DISCOVERED_GEMINI.gemma = gemma;
  DISCOVERED_GEMINI.visionBonus = visionBonus;
  return DISCOVERED_GEMINI;
}

function getMinSpacingMsForModelV206(modelNm) {
  const l = String(modelNm || '').toLowerCase();
  if (/^gemma-4/.test(l)) return 2200;       // 30 RPM -> 2.0s/req
  if (/flash-lite/.test(l)) return 4200;     // 15 RPM -> 4.0s/req
  return 12500;                              // 5 RPM Elite -> 12.0s/req
}

function getSmartLadderForTaskV200(taskKind, jsonMode, preferredModel) {
  const tk = String(taskKind || 'GENERAL').toUpperCase();
  const E = DISCOVERED_GEMINI.elite.length ? DISCOVERED_GEMINI.elite : ['gemini-4-hydrogen', 'gemini-3.8-flash', 'gemini-3.6-flash', 'gemini-3-flash-preview'];
  const L = DISCOVERED_GEMINI.lite.length ? DISCOVERED_GEMINI.lite : ['gemini-3.5-flash-lite', 'gemini-3.1-flash-lite', 'gemini-2.5-flash-lite'];
  const G = DISCOVERED_GEMINI.gemma.length ? DISCOVERED_GEMINI.gemma : ['gemma-4-31b-it', 'gemma-4-26b-it'];
  const G4 = G.filter((m) => /^gemma-4/i.test(m));
  const V = DISCOVERED_GEMINI.visionBonus || [];

  let ladder = [];
  if (tk === 'VISION_OCR') {
    // V20.6 MAX-CAPACITY OCR: Tier A Flash Lite (500 RPD x 18 = 18,000+ RPD!) -> Robotics -> Gemma 4 Multimodal (14.4K RPD!) -> Tier S Elite (last resort)
    ladder = [].concat(L, V, G4, E);
  } else if (tk === 'DEEPEN_BLOCK' || tk === 'CARD_11K' || tk === 'TOPIC_11K') {
    // V20.6 ELITE QUALITY FIRST: Hydrogen -> 3.8 Flash -> 3.6 Flash -> 3 Flash (1,440 RPD) -> Lite (18,000 RPD) -> Gemma 4
    ladder = [].concat(E, L, G);
  } else if (tk === 'FAST' || tk === 'FAST_UTILITY') {
    // V20.6 ULTRA-HIGH RPD: Gemma 4 (518,400 RPD!) -> Flash Lite (18,000 RPD) -> Elite
    ladder = [].concat(G, L, E);
  } else {
    ladder = [].concat(E, L, G);
  }

  const seen = new Set();
  ladder = ladder.filter((m) => { if (!m || seen.has(m)) return false; seen.add(m); return true; });

  // V20.6 GUARD: Khong cho client cu (gui 'gemini-2.5-flash') ghi de thang model song cho VISION_OCR hoac khi model do khong co trong danh sach song!
  if (tk !== 'VISION_OCR' && preferredModel && typeof preferredModel === 'string' && preferredModel !== 'auto') {
    const pm = preferredModel.trim().replace(/^models\//, '');
    const isLiveKnown = !DISCOVERED_GEMINI.all.length || DISCOVERED_GEMINI.all.indexOf(pm) !== -1;
    if (pm && !isBlockedZeroQuotaGeminiModel(pm) && isLiveKnown) {
      ladder = [pm].concat(ladder.filter((m) => m !== pm));
    }
  }
  if (jsonMode) {
    ladder = ladder.filter((m) => !m.startsWith('gemma-'));
  }
  return ladder;
}

function getLaneOrderedKeyIndicesV200(keysLen, taskKind, preferredIdx) {
  // V20.6 MODEL-TIER x ALL 18 KEYS FULL MATRIX:
  // Vi Google tinh RPM/RPD DOC LAP theo tung cap (Key x Model), MO KHOA DU 18/18 KEY cho MOI tac vu!
  // Uu tien Key pin dung lan (neu Admin pin tay) truoc, sau do xoay tron deu tat ca 18 Key de dat 100% cong suat!
  const tk = String(taskKind || 'GENERAL').toUpperCase();
  const hubGem = (POOL_CACHE.keyHub || []).filter((x) => x && x.provider === 'gemini' && x.enabled !== false);
  const pinnedPrimary = [], restAll = [];
  const wantLane = (tk === 'VISION_OCR') ? 'HEAVY_OCR' : ((tk === 'CARD_11K') ? 'CONTENT_11K' : 'CHAT_DEEPEN');

  for (let i = 0; i < keysLen; i++) {
    if (DEAD_KEYS.has(i)) continue;
    const hLane = (hubGem[i] && hubGem[i].lane) ? String(hubGem[i].lane).toUpperCase() : 'AUTO';
    if (hLane === wantLane) pinnedPrimary.push(i);
    else restAll.push(i);
  }

  const rotateArr = (arr) => {
    if (arr.length <= 1) return arr.slice();
    const off = (RR_CURSOR++) % arr.length;
    return arr.slice(off).concat(arr.slice(0, off));
  };

  let ordered = rotateArr(pinnedPrimary).concat(rotateArr(restAll));
  if (Number.isInteger(preferredIdx) && preferredIdx >= 0 && preferredIdx < keysLen && !DEAD_KEYS.has(preferredIdx)) {
    ordered = [preferredIdx].concat(ordered.filter((x) => x !== preferredIdx));
  }
  return ordered;
}
const KEY_ENDPOINT_MAP = new Map();
let RR_CURSOR = 0;

function resolveGasUrl(reqGasUrl) {
  if (reqGasUrl && /^https:\/\/script\.google\.com\/macros\/s\/[A-Za-z0-9_-]{20,}\/exec$/.test(String(reqGasUrl).trim())) {
    return String(reqGasUrl).trim();
  }
  if (process.env.GAS_EXEC_URL) return String(process.env.GAS_EXEC_URL).trim();
  try {
    const cfgPath = path.join(process.cwd(), 'gas_config.json');
    if (fs.existsSync(cfgPath)) {
      const parsed = JSON.parse(fs.readFileSync(cfgPath, 'utf8'));
      if (parsed && parsed.gasUrl) return String(parsed.gasUrl).trim();
    }
  } catch (e) {}
  return DEFAULT_GAS_URL;
}

async function postGasJson(gasUrl, payload, timeoutMs) {
  const ctrl = new AbortController();
  const tmr = setTimeout(() => ctrl.abort(), timeoutMs || 20000);
  try {
    const resp = await fetch(gasUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'text/plain;charset=utf-8' },
      body: JSON.stringify(payload),
      redirect: 'follow',
      signal: ctrl.signal
    });
    const txt = await resp.text();
    try { return JSON.parse(txt); } catch (e) { return { ok: false, error: 'GAS non-JSON: ' + txt.slice(0, 120) }; }
  } finally {
    clearTimeout(tmr);
  }
}

async function verifyCallerAuth(gasUrl, authToken, appSecret) {
  const tok = String(authToken || '').trim();
  if (!tok && !appSecret) return { ok: false, role: '' };
  const cacheKey = tok || ('sec:' + String(appSecret || ''));
  const cached = AUTH_CACHE.get(cacheKey);
  if (cached && (Date.now() - cached.ts < 600000)) return { ok: cached.ok, role: cached.role || '' };
  try {
    const r = await postGasJson(gasUrl, { action: 'authStatus', authToken: tok, appSecret: appSecret || '' }, 12000);
    const isOk = Boolean(r && r.ok && (r.authenticated === true || r.authEnabled === false));
    const role = String((r && r.user && r.user.role) || (r && r.role) || (r && r.authEnabled === false ? 'ADMIN' : 'USER')).toUpperCase();
    AUTH_CACHE.set(cacheKey, { ok: isOk, role: role, ts: Date.now() });
    if (AUTH_CACHE.size > 300) AUTH_CACHE.clear();
    return { ok: isOk, role: role };
  } catch (e) {
    return { ok: tok.length >= 24, role: 'USER' };
  }
}

async function ensurePoolLoaded(gasUrl, force) {
  const now = Date.now();
  if (!force && POOL_CACHE.keys.length > 0 && (now - POOL_CACHE.loadedAt < 900000) && POOL_CACHE.gasUrl === gasUrl) {
    return true;
  }
  const r = await postGasJson(gasUrl, {
    action: 'fetchVercelAiBridgePoolV190',
    workerRole: 'MEDFLOW_CLOUD_WORKER',
    isCloudWorker: true
  }, 20000);
  if (r && r.ok && Array.isArray(r.keys) && r.keys.length > 0) {
    POOL_CACHE.keys = r.keys.map((k) => String(k || '').trim()).filter(Boolean);
    POOL_CACHE.keyHub = Array.isArray(r.keyHub) ? r.keyHub : [];
    POOL_CACHE.visionOcrPrompt = String(r.visionOcrPrompt || '');
    POOL_CACHE.groqApiKey = String(r.groqApiKey || process.env.GROQ_API_KEY || '').trim();
    POOL_CACHE.ghToken = String(r.ghToken || '');
    POOL_CACHE.ghRepo = String(r.ghRepo || 'baigiaidenroi-com/medflow');
    POOL_CACHE.ghWorkflow = String(r.ghWorkflow || 'medflow-cloud-worker.yml');
    POOL_CACHE.loadedAt = now;
    POOL_CACHE.gasUrl = gasUrl;
    return true;
  }
  // Fallback to legacy V172 endpoint if Code.gs hasn't updated yet
  const r2 = await postGasJson(gasUrl, {
    action: 'fetchWorkerAiKeyPoolV172',
    workerRole: 'MEDFLOW_CLOUD_WORKER',
    isCloudWorker: true
  }, 20000);
  if (r2 && r2.ok && Array.isArray(r2.keys) && r2.keys.length > 0) {
    POOL_CACHE.keys = r2.keys.map((k) => String(k || '').trim()).filter(Boolean);
    POOL_CACHE.visionOcrPrompt = String(r2.visionOcrPrompt || '');
    POOL_CACHE.loadedAt = now;
    POOL_CACHE.gasUrl = gasUrl;
    return true;
  }
  return POOL_CACHE.keys.length > 0;
}

function buildGeminiUrl(modelName, apiKey, epMode) {
  const cm = String(modelName || 'gemini-2.5-flash').trim().replace(/^models\//, '');
  if (epMode === 'vertex') {
    return 'https://aiplatform.googleapis.com/v1/publishers/google/models/' + encodeURIComponent(cm) + ':generateContent?key=' + encodeURIComponent(apiKey);
  }
  return 'https://generativelanguage.googleapis.com/v1beta/models/' + encodeURIComponent(cm) + ':generateContent?key=' + encodeURIComponent(apiKey);
}

function claimKeyIndex(keys, modelName, triedSet, preferredIdx) {
  const n = keys.length;
  if (!n) return -1;
  const now = Date.now();
  const start = (preferredIdx >= 0) ? (preferredIdx % n) : (RR_CURSOR++ % n);
  for (let off = 0; off < n; off++) {
    const idx = (start + off) % n;
    if (DEAD_KEYS.has(idx) || triedSet.has(idx)) continue;
    const cdUntil = COOLDOWN_MAP.get(idx + '::' + modelName) || 0;
    if (cdUntil <= now) return idx;
  }
  for (let off = 0; off < n; off++) {
    const idx = (start + off) % n;
    if (!DEAD_KEYS.has(idx) && !triedSet.has(idx)) return idx;
  }
  return -1;
}

async function callOpenAiCompatProvider(providerName, opts) {
  const pLow = String(providerName || 'groq').toLowerCase();
  const meta = PROVIDER_META_V200[pLow] || PROVIDER_META_V200.other;
  const hubMatches = (POOL_CACHE.keyHub || []).filter((x) => x && x.enabled !== false && String(x.provider || '').toLowerCase() === pLow && x.apiKey);
  const keyItems = hubMatches.length
    ? hubMatches
    : (pLow === 'groq' && POOL_CACHE.groqApiKey ? [{ apiKey: POOL_CACHE.groqApiKey, baseUrl: meta.baseUrl, defaultModel: meta.defaultModel, accountLabel: 'Groq Server' }] : []);

  if (!keyItems.length) return { ok: false, error: 'Chưa có API Key cho hãng ' + meta.label };
  const textPrompt = (opts.parts || []).filter((p) => p && p.text).map((p) => String(p.text)).join('\n\n').trim();
  if (!textPrompt) return { ok: false, error: 'Prompt rỗng' };

  const startOff = (RR_CURSOR++) % keyItems.length;
  let lastErr = meta.label + ' tạm bận';

  for (let i = 0; i < keyItems.length; i++) {
    const item = keyItems[(startOff + i) % keyItems.length];
    let bUrl = String(item.baseUrl || meta.baseUrl || '').replace(/\/+$/, '');
    let apiKey = String(item.apiKey || '').trim();
    if (pLow === 'cloudflare' && apiKey.includes('::')) {
      const sp = apiKey.split('::');
      bUrl = 'https://api.cloudflare.com/client/v4/accounts/' + encodeURIComponent(sp[0].trim()) + '/ai/v1';
      apiKey = sp[1].trim();
    }
    if (!bUrl) continue;
    let candidateModels = [];
    if (pLow === 'groq') {
      const liveG = await discoverLiveGroqModels(false);
      if (opts.exactModel && liveG.indexOf(opts.exactModel) !== -1) candidateModels.push(opts.exactModel);
      liveG.forEach((gm) => { if (candidateModels.indexOf(gm) === -1) candidateModels.push(gm); });
      candidateModels = candidateModels.slice(0, 3);
    } else {
      const mOne = String(opts.exactModel || item.defaultModel || meta.defaultModel || '').trim();
      if (mOne) candidateModels.push(mOne);
    }
    if (!candidateModels.length) continue;

    for (const modelId of candidateModels) {
      const ctrl = new AbortController();
      const tmr = setTimeout(() => ctrl.abort(), Number(opts.perCallTimeoutMs || 22000));
      try {
        const hdrs = { 'Authorization': 'Bearer ' + apiKey, 'Content-Type': 'application/json' };
        if (pLow === 'openrouter') {
          hdrs['HTTP-Referer'] = 'https://medflow-studio.vercel.app';
          hdrs['X-Title'] = 'MedFlow Studio V20.1 PRO';
        }
        const resp = await fetch(bUrl + '/chat/completions', {
          method: 'POST',
          headers: hdrs,
          body: JSON.stringify({
            model: modelId,
            messages: [{ role: 'user', content: textPrompt.slice(0, 24000) }],
            temperature: opts.temperature !== undefined ? Number(opts.temperature) : 0.25,
            max_tokens: Math.min(8192, Number(opts.maxTokens || 4096))
          }),
          signal: ctrl.signal
        });
        clearTimeout(tmr);
        const raw = await resp.text();
        const remReq = resp.headers.get('x-ratelimit-remaining-requests') || '';
        if (resp.status === 200) {
          const d = JSON.parse(raw);
          const txt = String((((d.choices || [])[0] || {}).message || {}).content || '').trim();
          if (txt) {
            return {
              ok: true, text: txt, model: pLow + '/' + modelId, provider: meta.label,
              accountLabel: item.accountLabel || meta.label, keyIndex: (startOff + i) % keyItems.length + 1,
              remainingHeader: remReq, finishReason: 'STOP', groundingLinks: [], triedTotal: i + 1
            };
          }
        }
        lastErr = meta.label + ' HTTP ' + resp.status + ' (' + modelId + ')';
        if (resp.status === 401 || resp.status === 403) break;
      } catch (e) {
        clearTimeout(tmr);
        lastErr = meta.label + ': ' + String(e && e.message || e).slice(0, 60);
      }
    }
  }
  return { ok: false, error: lastErr };
}

async function generateGeminiSmart(opts) {
  const keys = (Array.isArray(opts.extraKeys) && opts.extraKeys.length && !POOL_CACHE.keys.length)
    ? opts.extraKeys
    : POOL_CACHE.keys;
  if (!keys.length) return { ok: false, error: 'Chưa nạp Gemini API Key trên Server.' };

  await discoverLiveGeminiModels(false);

  const taskKind = String(opts.taskKind || 'GENERAL').toUpperCase();
  const maxTokens = Number(opts.maxTokens || 8192);
  const temperature = (opts.temperature !== undefined) ? Number(opts.temperature) : 0.22;
  const jsonMode = Boolean(opts.jsonMode);
  const useGrounding = Boolean(opts.useGrounding);
  const deadlineMs = Date.now() + Number(opts.budgetMs || 48000);

  const ladder = opts.strictSingleModel
    ? [String(opts.strictSingleModel).trim().replace(/^models\//, '')]
    : getSmartLadderForTaskV200(taskKind, jsonMode, opts.preferredModel);

  let triedTotal = 0;
  const modelDiagnostics = [];

  const trySingleKeyOnModel = async (kIdx, modelNm, isGemma) => {
    const apiKey = keys[kIdx];
    const isAq = apiKey.startsWith('AQ.');
    const savedEp = KEY_ENDPOINT_MAP.get(kIdx);
    const epModes = (isAq && savedEp)
      ? [savedEp, savedEp === 'vertex' ? 'aistudio' : 'vertex']
      : (isAq ? ['aistudio', 'vertex'] : ['aistudio']);

    let sendParts = opts.parts;
    if (isGemma && Array.isArray(opts.parts)) {
      sendParts = opts.parts.map((p) => {
        if (p && p.text && String(p.text).length > 17500) {
          return { text: String(p.text).slice(0, 17500) + '\n[...đã rút gọn cho vừa 16K TPM của Gemma]' };
        }
        return p;
      });
    }

    const genCfg = {
      temperature: temperature,
      maxOutputTokens: isGemma ? Math.min(4096, maxTokens) : maxTokens
    };
    if (jsonMode && !isGemma) genCfg.responseMimeType = 'application/json';
    if (/^gemini-(?:2\.5|3|4)/i.test(modelNm)) {
      if (taskKind === 'VISION_OCR' || taskKind === 'FAST') genCfg.thinkingConfig = { thinkingBudget: 0 };
      else if (!/lite/i.test(modelNm) && (taskKind === 'CARD_11K' || taskKind === 'DEEPEN_BLOCK')) genCfg.thinkingConfig = { thinkingBudget: 1536 };
    }

    const bodyObj = { contents: [{ role: 'user', parts: sendParts }], generationConfig: genCfg };
    if (useGrounding && !isGemma && taskKind !== 'VISION_OCR' && /^gemini-2\.5-/i.test(modelNm)) {
      bodyObj.tools = [{ google_search: {} }];
    }

    let lastCode = 0;
    let lastMsg = '';
    for (const epM of epModes) {
      if (epM === 'vertex' && isGemma) continue;
      const remMs = Math.max(5000, Math.min(Number(opts.perCallTimeoutMs || 28000), deadlineMs - Date.now()));
      const ctrl = new AbortController();
      const tmr = setTimeout(() => ctrl.abort(), remMs);
      try {
        LAST_CALL_MAP.set(kIdx + '::' + modelNm, Date.now());
        const resp = await fetch(buildGeminiUrl(modelNm, apiKey, epM), {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(bodyObj),
          signal: ctrl.signal
        });
        clearTimeout(tmr);
        const code = resp.status;
        lastCode = code;
        const rawTxt = await resp.text();

        if (code === 200) {
          let data = {};
          try { data = JSON.parse(rawTxt); } catch (e) {}
          const cand = (data.candidates && data.candidates[0]) || null;
          const pts = (cand && cand.content && Array.isArray(cand.content.parts)) ? cand.content.parts : [];
          const txt = pts.filter((p) => p && !p.thought && p.text).map((p) => String(p.text)).join('').trim();
          const finishReason = String((cand && cand.finishReason) || '');
          const gLinks = [];
          try {
            const chunks = (cand && cand.groundingMetadata && cand.groundingMetadata.groundingChunks) || [];
            chunks.forEach((gc) => {
              if (gc && gc.web && gc.web.uri && /^https?:\/\//i.test(gc.web.uri)) {
                gLinks.push({ title: String(gc.web.title || 'Nguồn y khoa'), url: String(gc.web.uri), source: 'Google Search' });
              }
            });
          } catch (eG) {}
          if (txt) {
            KEY_ENDPOINT_MAP.set(kIdx, epM);
            recordKeyUsageV200(kIdx, modelNm, false);
            return { ok: true, text: txt, model: modelNm, keyIndex: kIdx + 1, finishReason: finishReason, groundingLinks: gLinks };
          }
          return { ok: false, code: 204, msg: 'rỗng' };
        }

        lastMsg = rawTxt.slice(0, 140);
        if (code === 429) {
          const isDaily = /per[_\s-]?day|daily|limit:\s*0|RequestsPerDay/i.test(rawTxt);
          COOLDOWN_MAP.set(kIdx + '::' + modelNm, Date.now() + (isDaily ? getSmartDailyCooldownMsV208() : 65000));
          if (isDaily) recordKeyUsageV200(kIdx, modelNm, true);
          return { ok: false, code: 429, msg: isDaily ? '429-RPD' : '429-RPM' };
        }
        if (code === 400 && /thinking|google_search|tool|responseMimeType|unsupported/i.test(rawTxt)) {
          if (bodyObj.tools) { delete bodyObj.tools; continue; }
          if (bodyObj.generationConfig && bodyObj.generationConfig.thinkingConfig) { delete bodyObj.generationConfig.thinkingConfig; continue; }
          if (bodyObj.generationConfig && bodyObj.generationConfig.responseMimeType) { delete bodyObj.generationConfig.responseMimeType; continue; }
        }
        if (code === 401 || code === 403) {
          if (isAq && epM === epModes[0] && epModes.length > 1) continue;
          if (/api_key_invalid|api key not valid|expired|suspended|leaked/i.test(rawTxt)) DEAD_KEYS.add(kIdx);
          return { ok: false, code: code, msg: 'HTTP ' + code };
        }
        if (code === 404) return { ok: false, code: 404, msg: '404' };
        return { ok: false, code: code, msg: 'HTTP ' + code };
      } catch (errReq) {
        clearTimeout(tmr);
        return { ok: false, code: 0, msg: errReq && errReq.name === 'AbortError' ? 'Timeout' : 'NetErr' };
      }
    }
    return { ok: false, code: lastCode, msg: lastMsg || ('HTTP ' + lastCode) };
  };

  const now0 = Date.now();
  const orderedKeys = getLaneOrderedKeyIndicesV200(keys.length, taskKind, opts.preferredKeyIdx);

  for (const modelNm of ladder) {
    if (Date.now() > deadlineMs) break;
    const deadUntil = DEAD_MODELS.get(modelNm) || 0;
    if (!opts.strictSingleModel && deadUntil > now0) continue;

    const isGemma = modelNm.startsWith('gemma-');
    const nowPick = Date.now();
    const minSpaceMs = getMinSpacingMsForModelV206(modelNm);
    const pacedFresh = [];
    const busyFresh = [];
    const coolingKeys = [];
    for (const idx of orderedKeys) {
      const cd = COOLDOWN_MAP.get(idx + '::' + modelNm) || 0;
      if (cd > nowPick) {
        coolingKeys.push(idx);
      } else {
        const lastT = LAST_CALL_MAP.get(idx + '::' + modelNm) || 0;
        if ((nowPick - lastT) >= minSpaceMs) pacedFresh.push(idx);
        else busyFresh.push(idx);
      }
    }
    const freshKeys = pacedFresh.concat(busyFresh);
    const candidateKeys = freshKeys.length ? freshKeys : coolingKeys.slice(0, 2);
    const waveSize = (taskKind === 'VISION_OCR') ? 4 : 6;
    const mPos = ladder.indexOf(modelNm);
    const hasMoreModels = mPos < (ladder.length - 1);
    const isLowRpdElite = !/lite/i.test(modelNm) && !isGemma;
    const hasWorkhorseAhead = hasMoreModels && ladder.slice(mPos + 1).some((m) => /lite|^gemma-/i.test(m));
    // V20.18 SMART BUDGET RESERVE: Khi con Lite (500 RPD) / Gemma 4 (14.4K) phia sau, KHONG cho dan Elite 20-RPD ngon qua 8s/model va luon giu lai >=18s cho tang Workhorse!
    if (isLowRpdElite && hasWorkhorseAhead && (deadlineMs - Date.now()) < 18500) {
      continue;
    }
    const perModelCapMs = (isLowRpdElite && hasWorkhorseAhead) ? 8500 : 15000;
    const modelDeadlineMs = hasMoreModels ? Math.min(deadlineMs - (hasWorkhorseAhead ? 16000 : 0), Date.now() + perModelCapMs) : deadlineMs;
    let cnt404 = 0, cnt429 = 0, cnt429Rpd = 0, cnt503 = 0, cntOther = 0, lastCodeM = 0;

    for (let w = 0; w < candidateKeys.length; w += waveSize) {
      if (Date.now() > modelDeadlineMs) break;
      const wave = candidateKeys.slice(w, w + waveSize);
      triedTotal += wave.length;
      const results = await Promise.all(wave.map((ki) => trySingleKeyOnModel(ki, modelNm, isGemma)));
      const winner = results.find((r) => r && r.ok);
      if (winner) {
        winner.triedTotal = triedTotal;
        return winner;
      }
      results.forEach((r) => {
        if (!r) return;
        lastCodeM = r.code || lastCodeM;
        if (r.code === 404) cnt404++;
        else if (r.code === 429) {
          cnt429++;
          if (r.msg === '429-RPD') cnt429Rpd++;
        }
        else if (r.code === 503 || r.code === 502 || r.code === 500) cnt503++;
        else cntOther++;
      });
      if (cnt404 >= 2) {
        DEAD_MODELS.set(modelNm, Date.now() + 1800000);
        break;
      }
      if (cnt503 >= 2) {
        DEAD_MODELS.set(modelNm, Date.now() + 180000);
        break;
      }
      // V20.18 FAST-SKIP 429-RPD: Neu 1 song >=4 key deu het han muc NGAY (truoc 15:00 VN) & con model khac -> nhay NGAY sang model ke tiep trong <2s!
      if (hasMoreModels && cnt429Rpd >= 4) {
        break;
      }
    }
    const shortM = modelNm.replace('gemini-', '').replace('-preview', '');
    if (cnt503) modelDiagnostics.push(shortM + ':503');
    else if (cnt429) modelDiagnostics.push(shortM + ':429×' + cnt429);
    else if (cnt404) modelDiagnostics.push(shortM + ':404');
    else if (cntOther) modelDiagnostics.push(shortM + ':HTTP' + lastCodeM);
  }

  if (!opts.strictSingleModel && taskKind !== 'VISION_OCR' && !jsonMode && Date.now() < deadlineMs + 4000) {
    const extProvs = ['groq', 'openrouter', 'mistral', 'nvidia', 'sambanova', 'other'];
    for (const ep of extProvs) {
      const exRes = await callOpenAiCompatProvider(ep, opts);
      if (exRes.ok) {
        exRes.triedTotal = triedTotal + 1;
        return exRes;
      }
    }
  }

  const diagStr = modelDiagnostics.slice(0, 6).join(' | ') || 'tạm hết hạn mức';
  const strictHint = opts.strictSingleModel
    ? (/:503/.test(diagStr)
        ? ('Máy chủ Google của ' + opts.strictSingleModel + ' đang quá tải tạm thời (HTTP 503) — bấm Thử lại sau vài giây hoặc tick chọn model khác (như Gemini 3.5 Lite).')
        : (/:429/.test(diagStr)
            ? (opts.strictSingleModel + ' đã hết hạn mức tạm thời trên 18 Key (' + diagStr + ') — hãy tick thêm Gemini 3.5 Lite (500 RPD) hoặc Gemma 4 31B.')
            : ('Không gọi được ' + opts.strictSingleModel + ' [' + diagStr + '].')))
    : ('Đã quét ' + keys.length + ' Key (' + triedTotal + ' lượt) [' + diagStr + '].');
  return { ok: false, error: strictHint };
}

function cleanLatexText(s) {
  return String(s || '')
    .replace(/\$\$([\s\S]*?)\$\$/g, '$1')
    .replace(/\$([^$\n]{1,120})\$/g, '$1')
    .replace(/\\geq/g, '≥').replace(/\\leq/g, '≤').replace(/\\rightarrow/g, '→').replace(/\\times/g, '×').replace(/\\mu/g, 'µ');
}

async function fetchQuickPubMedLinks(queryText) {
  const links = [];
  const qClean = String(queryText || '').replace(/[^\p{L}\p{N}\s-]/gu, ' ').trim().slice(0, 80);
  if (!qClean) return links;
  try {
    const ctrl = new AbortController();
    const tmr = setTimeout(() => ctrl.abort(), 4500);
    const r = await fetch('https://www.ebi.ac.uk/europepmc/webservices/rest/search?query=' + encodeURIComponent(qClean) + '&format=json&pageSize=3&sort=CITED%20desc', { signal: ctrl.signal });
    clearTimeout(tmr);
    if (r.ok) {
      const d = await r.json();
      const arr = (d && d.resultList && d.resultList.result) || [];
      arr.forEach((it) => {
        if (it && it.pmid) {
          links.push({ title: String(it.title || 'PubMed').slice(0, 120), url: 'https://pubmed.ncbi.nlm.nih.gov/' + it.pmid + '/', source: 'PubMed / EuropePMC' });
        }
      });
    }
  } catch (e) {}
  return links;
}

async function handleChatRagMode(body) {
  const userMsg = String(body.message || '').trim();
  if (!userMsg) return { ok: false, error: 'Hãy nhập câu hỏi lâm sàng!' };

  const history = Array.isArray(body.history) ? body.history.slice(-8) : [];
  const ragChunks = Array.isArray(body.ragChunks) ? body.ragChunks.slice(0, 8) : [];
  const sbCoverage = String(body.superBrainCoverage || (ragChunks.length ? 'FOUND' : 'NOT_FOUND')).toUpperCase();
  const useGrounding = Boolean(body.useGrounding);
  const secondOpinion = Boolean(body.secondOpinion);

  const sbContext = ragChunks.length
    ? ragChunks.map((ch, i) => {
        const tag = 'SB-' + (i + 1);
        return '[' + tag + '] NGUỒN: "' + String(ch.title || '') + '" | LOẠI: ' + String(ch.sourceType || 'KHO') +
          ' | CHUYÊN KHOA: ' + String(ch.specialty || '') +
          (ch.timestampLabel ? (' | MỐC VIDEO: ' + ch.timestampLabel) : '') +
          (ch.icd10 ? (' | ICD-10: ' + ch.icd10) : '') +
          '\nTRÍCH ĐOẠN NGUYÊN VĂN:\n' + String(ch.excerpt || '').slice(0, 1200);
      }).join('\n\n---\n\n')
    : '(KHÔNG TÌM THẤY DỮ LIỆU KHỚP TRONG SUPER BRAIN CỦA BÁC SĨ)';

  const histStr = history.length
    ? history.map((m) => (m.role === 'user' ? 'BÁC SĨ: ' : 'TRỢ LÝ: ') + String(m.content || '').slice(0, 500)).join('\n')
    : '';

  const fullPrompt = [
    'Bạn là Giáo sư Bác sĩ Lâm sàng Cấp cao hỗ trợ ra quyết định tại giường bệnh (100% tiếng Việt có dấu chuẩn, KHÔNG dùng LaTeX $...$).',
    'BẮT BUỘC chia câu trả lời thành ĐÚNG 2 thẻ sau:',
    '1. [[SUPER_BRAIN_SECTION]] : Chỉ trả lời dựa trên các trích đoạn Super Brain [SB-1]..[SB-8] bên dưới, gắn thẻ [SB-X] ngay sau ý trích dẫn. Nếu không có dữ liệu khớp trực tiếp, ghi đúng câu: "KHÔNG TÌM THẤY DỮ LIỆU TRỰC TIẾP TRONG SUPER BRAIN CỦA BÁC SĨ."',
    '2. [[EXTERNAL_SECTION]] : Bổ sung phác đồ, liều thuốc mg/kg, chống chỉ định & cờ đỏ cập nhật theo Bộ Y Tế VN / WHO / ESC / AAP / UpToDate (kèm bảng Markdown nếu có phân độ/liều). Nếu Super Brain đã đủ 100%, ghi: "KHÔNG CẦN BỔ SUNG NGOÀI SUPER BRAIN."',
    '',
    '=== KHO SUPER BRAIN CỦA BÁC SĨ ===',
    sbContext,
    histStr ? ('\n=== LỊCH SỬ HỘI THOẠI GẦN ĐÂY ===\n' + histStr) : '',
    '\nCÂU HỎI LÂM SÀNG CỦA BÁC SĨ: ' + userMsg
  ].join('\n');

  const splitZones = (rawText) => {
    const clean = cleanLatexText(rawText);
    let diffPart = '', sbPart = '', extPart = '';
    const mDiff = clean.match(/\[\[DIFF_HIGHLIGHT_SECTION\]\]([\s\S]*?)(?=\[\[SUPER_BRAIN_SECTION\]\]|\[\[EXTERNAL_SECTION\]\]|$)/i);
    const mSb = clean.match(/\[\[SUPER_BRAIN_SECTION\]\]([\s\S]*?)(?=\[\[EXTERNAL_SECTION\]\]|\[\[DIFF_HIGHLIGHT_SECTION\]\]|$)/i);
    const mExt = clean.match(/\[\[EXTERNAL_SECTION\]\]([\s\S]*?)(?=\[\[DIFF_HIGHLIGHT_SECTION\]\]|$)/i);
    if (mDiff) diffPart = mDiff[1].trim();
    if (mSb) sbPart = mSb[1].trim();
    if (mExt) extPart = mExt[1].trim();
    if (!mDiff && !mSb && !mExt) {
      if (sbCoverage === 'NOT_FOUND') { sbPart = 'KHÔNG TÌM THẤY DỮ LIỆU TRỰC TIẾP TRONG SUPER BRAIN CỦA BÁC SĨ.'; extPart = clean; }
      else { sbPart = clean; extPart = ''; }
    }
    const noSbHit = !sbPart || /KHÔNG TÌM THẤY DỮ LIỆU TRỰC TIẾP TRONG SUPER BRAIN/i.test(sbPart) || ragChunks.length === 0;
    const hasExt = Boolean(extPart && !/KHÔNG CẦN BỔ SUNG NGOÀI SUPER BRAIN/i.test(extPart) && extPart.length > 20);
    return {
      diffText: diffPart,
      sbText: sbPart,
      extText: hasExt ? extPart : '',
      status: noSbHit ? 'NOT_IN_SUPER_BRAIN' : (hasExt ? 'PARTIAL_SUPER_BRAIN' : 'IN_SUPER_BRAIN'),
      fullClean: clean
    };
  };

  const t0 = Date.now();
  const [rg, pmLinks] = await Promise.all([
    generateGeminiSmart({
      parts: [{ text: fullPrompt }],
      taskKind: 'CHAT_RAG',
      maxTokens: 4096,
      temperature: 0.2,
      useGrounding: useGrounding,
      preferredModel: body.model,
      budgetMs: secondOpinion ? 28000 : 46000
    }),
    (sbCoverage === 'NOT_FOUND' || useGrounding) ? fetchQuickPubMedLinks(userMsg) : Promise.resolve([])
  ]);

  if (!rg.ok) return { ok: false, error: rg.error };
  const z1 = splitZones(rg.text);
  const mergedLinks = (rg.groundingLinks || []).concat(pmLinks || []).slice(0, 8);

  const primary = {
    provider: 'Gemini (Vercel 0-urlfetch)',
    modelVersion: rg.model,
    keyIndex: rg.keyIndex,
    status: z1.status,
    sbText: z1.sbText,
    extText: z1.extText,
    text: z1.fullClean,
    groundingUsed: useGrounding || mergedLinks.length > 0,
    externalLinks: mergedLinks
  };

  let secondRes = null;
  if (secondOpinion && (Date.now() - t0 < 32000)) {
    const criticPrompt = [
      'Bạn là Bác sĩ Phản Biện An Toàn (Second Opinion). Đối chiếu câu trả lời của AI Chính bên dưới, chỉ ra 3-5 điểm [LỆCH / PHẢN BIỆN], [BỔ SUNG MỚI], [CỜ ĐỎ BỎ SÓT] bằng thẻ [[DIFF_HIGHLIGHT_SECTION]], [[SUPER_BRAIN_SECTION]], [[EXTERNAL_SECTION]] (100% tiếng Việt, không dùng LaTeX $).',
      'CÂU HỎI: ' + userMsg,
      'CÂU TRẢ LỜI AI CHÍNH:\n' + String(z1.fullClean || '').slice(0, 1800)
    ].join('\n\n');
    const r2 = await generateGeminiSmart({
      parts: [{ text: criticPrompt }],
      taskKind: 'FAST',
      maxTokens: 2048,
      temperature: 0.25,
      preferredKeyIdx: (rg.keyIndex % Math.max(1, POOL_CACHE.keys.length)),
      budgetMs: 20000
    });
    if (r2.ok) {
      const z2 = splitZones(r2.text);
      secondRes = {
        provider: 'Gemini Phản Biện (Vercel 0-urlfetch)',
        modelVersion: r2.model,
        status: z2.status,
        diffText: z2.diffText,
        sbText: z2.sbText,
        extText: z2.extText,
        text: z2.fullClean,
        externalLinks: mergedLinks
      };
    }
  }

  return {
    ok: true,
    primary: primary,
    secondOpinion: secondRes,
    sbChunks: ragChunks,
    answeredAt: new Date().toISOString(),
    viaVercelZeroUrlfetch: true
  };
}

async function handleVisionOcrMode(body) {
  const images = Array.isArray(body.images) ? body.images : [];
  if (!images.length) return { ok: false, error: 'Thiếu ảnh để OCR.' };

  const visPrompt = POOL_CACHE.visionOcrPrompt || 'Transcribe ALL visible Vietnamese and English medical text cleanly in Markdown. Preserve tables, doses, cut-offs and numbers accurately. If the image is blank/decorative with no readable text, return ONLY: [NO_TEXT_PAGE]';
  const keyOff = Number(body.keyOffset || 0);

  const perImgResults = await Promise.all(images.map(async (im, idx) => {
    const pLbl = im.customPageHeader || (im.pageNo ? ('TRANG ' + im.pageNo + (im.tileTag ? (' — ' + im.tileTag) : '')) : (im.name || ('ẢNH ' + (idx + 1))));
    const extraHint = im.extraHint ? ('\n' + String(im.extraHint)) : '';
    const r = await generateGeminiSmart({
      parts: [
        { text: visPrompt + extraHint },
        { inlineData: { mimeType: im.mimeType || 'image/jpeg', data: String(im.base64 || '') } }
      ],
      taskKind: 'VISION_OCR',
      maxTokens: 8192,
      temperature: 0.0,
      preferredModel: 'auto',
      budgetMs: 44000,
      perCallTimeoutMs: 26000
    });
    if (!r.ok) {
      return { ok: false, err: r.error, headerLabel: pLbl, pageNo: im.pageNo || 0, tileTag: im.tileTag || '' };
    }
    const cleanT = String(r.text || '').trim();
    const isNoText = /^\[?NO_TEXT_PAGE\]?$/i.test(cleanT) || cleanT.length < 4;
    const isTrunc = /MAX_TOKENS/i.test(String(r.finishReason || ''));
    return {
      ok: true,
      index: idx,
      pageNo: im.pageNo || 0,
      tileTag: im.tileTag || '',
      headerLabel: pLbl,
      text: isNoText ? '' : cleanT,
      noText: isNoText,
      score: isNoText ? 90 : (isTrunc ? 75 : 96),
      truncated: isTrunc,
      finishReason: r.finishReason || '',
      model: r.model
    };
  }));

  const blocks = [];
  const itemsOut = [];
  let totalChars = 0, scoreSum = 0, scoreCnt = 0, noTextCnt = 0, usedModel = 'gemini-3.5-flash-lite';
  let lastErr = '';

  perImgResults.forEach((resR, ri) => {
    if (!resR.ok) {
      lastErr = resR.err || 'Lỗi OCR';
      itemsOut.push({ index: ri, pageNo: resR.pageNo || 0, tileTag: resR.tileTag || '', headerLabel: resR.headerLabel, text: '', noText: false, score: 0, truncated: false, finishReason: '', model: usedModel });
      return;
    }
    if (resR.score > 0) { scoreSum += resR.score; scoreCnt++; }
    if (resR.model) usedModel = resR.model;
    if (resR.noText) noTextCnt++;
    if (resR.text) {
      totalChars += resR.text.length;
      blocks.push('=== [' + resR.headerLabel + '] ===\n' + resR.text);
    }
    itemsOut.push(resR);
  });

  if (blocks.length === 0 && noTextCnt === 0) {
    return { ok: false, error: 'Vision OCR (Vercel 0-urlfetch) chưa đọc được ảnh (' + (lastErr || 'API Key tạm bận') + ')' };
  }
  return {
    ok: true,
    text: blocks.join('\n\n'),
    items: itemsOut,
    chars: totalChars,
    pagesDone: blocks.length,
    noTextCount: noTextCnt,
    avgQuality: scoreCnt ? Math.round(scoreSum / scoreCnt) : 94,
    modelUsed: usedModel + ' (Vercel 0-urlfetch)',
    viaVercelZeroUrlfetch: true
  };
}

async function handleCard11kMode(body) {
  const title = String(body.title || 'Bài giảng Y khoa').trim();
  const transcript = String(body.transcript || '').trim().slice(0, 34000);
  if (transcript.length < 40) return { ok: false, error: 'Bản bóc băng quá ngắn để tạo 11 Khối.' };

  const prompt = [
    'Bạn là Giáo sư Bác sĩ Lâm sàng Cấp cao. Hãy chuyển bản bóc băng bài giảng Y khoa dưới đây thành trọn bộ PHÁC ĐỒ THỰC CHIẾN 11 KHỐI Y KHOA siêu sâu, chi tiết, đầy đủ định lượng mg/kg, ngưỡng cut-off, chống chỉ định và cờ đỏ.',
    'TIÊU ĐỀ BÀI GIẢNG: "' + title + '"',
    'QUY TẮC: Dòng 1 ghi `SPECIALTY: <Tên chuyên khoa tiếng Việt chuẩn>`, dòng 2 bắt đầu ngay `## KHỐI 1:` (KHÔNG lời chào, 100% tiếng Việt có dấu, có bảng Markdown chuẩn, KHÔNG dùng LaTeX `$...$`).',
    'BẮT BUỘC đủ 11 tiêu đề `## KHỐI 1:` đến `## KHỐI 11:` (Tóm tắt, Kịch bản chi tiết theo phần, 10 ý tưởng thực chiến, Sinh lý bệnh, Chẩn đoán/Phân độ, Phác đồ & Liều thuốc, CCĐ & Cờ đỏ, Checklist `- [ ]`, Thuật toán NẾU→THÌ + ELI5, 5 câu tự kiểm tra, 2 Ca bệnh OSCE).',
    '',
    '=== BẢN BÓC BĂNG GỐC ===',
    transcript
  ].join('\n');

  const r = await generateGeminiSmart({
    parts: [{ text: prompt }],
    taskKind: 'CARD_11K',
    maxTokens: 16384,
    temperature: 0.22,
    preferredModel: body.model,
    budgetMs: 52000,
    perCallTimeoutMs: 46000
  });
  if (!r.ok) return { ok: false, error: r.error };

  let md = cleanLatexText(r.text);
  let spec = String(body.specialty || '').trim();
  const mSp = md.match(/^\s*SPECIALTY\s*:\s*([^\n]+)\n+/i);
  if (mSp) {
    if (!spec) spec = mSp[1].trim().slice(0, 50);
    md = md.slice(mSp[0].length).trim();
  }
  return {
    ok: true,
    reportMarkdown: md,
    specialty: spec,
    modelUsed: r.model + ' • Key #' + r.keyIndex + ' (Vercel 0-urlfetch)',
    keyIndex: r.keyIndex,
    viaVercelZeroUrlfetch: true
  };
}

async function handleWakeWorkerMode(body) {
  if (!POOL_CACHE.ghToken) {
    return { ok: false, error: 'Chưa lưu GitHub Token trên Server (Quản trị → Tab 1).' };
  }
  const canonRepo = 'baigiaidenroi-com/medflow';
  const rawRepo = String(POOL_CACHE.ghRepo || canonRepo).trim().replace(/^https?:\/\/github\.com\//i, '').replace(/\.git$/i, '').replace(/^\/+|\/+$/g, '');
  const repoList = [canonRepo];
  if (rawRepo && rawRepo !== canonRepo && rawRepo.includes('/')) repoList.push(rawRepo);

  const rStr = String(body.reason || '').toLowerCase();
  let scope = String(body.scope || '').toUpperCase();
  if (!scope) {
    scope = (/doc|pdf|topic|batch|watchdog/.test(rStr)) ? 'DOCS' : 'VIDEO';
  }
  const wfCandidates = (scope === 'DOCS') ? ['medflow-doc-worker.yml', 'medflow-cloud-worker.yml'] : ['medflow-cloud-worker.yml'];
  const ghHdrs = {
    'Authorization': 'Bearer ' + POOL_CACHE.ghToken,
    'Accept': 'application/vnd.github+json',
    'X-GitHub-Api-Version': '2022-11-28',
    'Content-Type': 'application/json',
    'User-Agent': 'MedFlow-Vercel-V193'
  };

  let lastSt = 0;
  let lastTarget = '';
  for (const rp of repoList) {
    for (const wf of wfCandidates) {
      lastTarget = rp + '/' + wf;
      const resp = await fetch('https://api.github.com/repos/' + rp + '/actions/workflows/' + encodeURIComponent(wf) + '/dispatches', {
        method: 'POST',
        headers: ghHdrs,
        body: JSON.stringify({ ref: 'main', inputs: { trigger_reason: String(body.reason || 'vercel_wake') } })
      });
      lastSt = resp.status;
      if (lastSt === 204 || lastSt === 200 || lastSt === 201) {
        return {
          ok: true, scope: scope, repo: rp, workflow: wf, dispatchedAt: new Date().toISOString(),
          actionsUrl: 'https://github.com/' + rp + '/actions',
          message: '☁️ Đã đánh thức ' + (scope === 'DOCS' ? 'Doc Worker' : 'Video Worker') + ' trực tiếp từ Vercel (0-urlfetch)!',
          viaVercelZeroUrlfetch: true
        };
      }
    }
    // Fallback repository_dispatch
    const evType = (scope === 'DOCS') ? 'medflow-wake-docs' : 'medflow-wake-video';
    const rDisp = await fetch('https://api.github.com/repos/' + rp + '/dispatches', {
      method: 'POST',
      headers: ghHdrs,
      body: JSON.stringify({ event_type: evType, client_payload: { reason: String(body.reason || 'vercel_wake'), scope: scope } })
    });
    if (rDisp.status === 204 || rDisp.status === 200 || rDisp.status === 201) {
      return {
        ok: true, scope: scope, repo: rp, dispatchedAt: new Date().toISOString(),
        actionsUrl: 'https://github.com/' + rp + '/actions',
        message: '☁️ Đã đánh thức ' + (scope === 'DOCS' ? 'Doc Worker' : 'Video Worker') + ' trực tiếp từ Vercel!',
        viaVercelZeroUrlfetch: true
      };
    }
  }
  return {
    ok: false,
    status: lastSt,
    error: (lastSt === 404 || lastSt === 403 || lastSt === 401)
      ? ('GitHub HTTP ' + lastSt + ' (' + lastTarget + ') — Token GitHub chưa cấp quyền Actions (Read & Write) cho kho baigiaidenroi-com/medflow hoặc đã hết hạn. Vào Admin → Tab 1 dán Token mới!')
      : ('GitHub Dispatch HTTP ' + lastSt + ' (' + lastTarget + ')')
  };
}


async function handleTopic11kMode(body) {
  const title = String(body.title || '').trim();
  const spec = String(body.specialty || '').trim();
  const req = String(body.requirement || '').trim();
  if (title.length < 3) return { ok: false, error: 'Thiếu tiêu đề chủ đề Y khoa.' };

  const prompt = [
    'Bạn là Giáo sư Bác sĩ Lâm sàng Cấp cao chuyên biên soạn Phác đồ & Giáo trình Y khoa chuẩn chứng cứ (BYT VN, WHO, ESC, AAP, AHA, ASE, UpToDate).',
    'NHIỆM VỤ: Biên soạn trọn bộ GIÁO TRÌNH THỰC CHIẾN 11 KHỐI Y KHOA siêu sâu, dài, chi tiết, định lượng cụ thể cho chủ đề: "' + title + '".',
    spec ? ('CHUYÊN KHOA GỢI Ý: ' + spec) : 'CHUYÊN KHOA: Tự xác định chuyên khoa tiếng Việt chuẩn nhất.',
    req ? ('YÊU CẦU THÊM: ' + req) : '',
    'QUY TẮC: Dòng 1 ghi `SPECIALTY: <Tên chuyên khoa chuẩn>`, dòng 2 bắt đầu ngay `## KHỐI 1:` (KHÔNG lời chào, 100% tiếng Việt có dấu, có bảng Markdown, KHÔNG dùng LaTeX `$...$`).',
    'BẮT BUỘC đủ 11 tiêu đề `## KHỐI 1:` đến `## KHỐI 11:` (Tóm tắt, Điểm nhấn, 5 điểm thực chiến, Sinh lý bệnh, Chẩn đoán/Bảng cut-off, Phác đồ & Liều mg/kg, CCĐ & Cờ đỏ, Checklist `- [ ]`, Thuật toán NẾU→THÌ + ELI5, 5 câu tự kiểm tra, 2 Ca bệnh OSCE).'
  ].join('\n');

  const r = await generateGeminiSmart({
    parts: [{ text: prompt }],
    taskKind: 'CARD_11K',
    maxTokens: 16384,
    temperature: 0.22,
    preferredModel: body.model,
    budgetMs: 52000,
    perCallTimeoutMs: 46000
  });
  if (!r.ok) return { ok: false, error: r.error };

  let md = cleanLatexText(r.text);
  let detSpec = spec;
  const mSp = md.match(/^\s*SPECIALTY\s*:\s*([^\n]+)\n+/i);
  if (mSp) {
    if (!detSpec) detSpec = mSp[1].trim().slice(0, 50);
    md = md.slice(mSp[0].length).trim();
  }
  return {
    ok: true,
    reportMarkdown: md,
    specialty: detSpec,
    modelUsed: r.model + ' • Key #' + r.keyIndex + ' (Vercel 0-urlfetch)',
    keyIndex: r.keyIndex,
    viaVercelZeroUrlfetch: true
  };
}

async function handleGithubAtomicDeployMode(body) {
  const ghToken = String(body.ghToken || POOL_CACHE.ghToken || '').trim();
  const repo = String(body.repo || POOL_CACHE.ghRepo || 'baigiaidenroi-com/medflow').trim();
  const branch = String(body.branch || 'main').trim();
  const files = Array.isArray(body.files) ? body.files : [];
  if (!ghToken) return { ok: false, error: 'Chưa có GitHub Token (nhập ở ô GitHub Token Admin hoặc lưu trên Server).' };
  if (!files.length) return { ok: false, error: 'Không có tệp nào để đẩy lên GitHub.' };

  const ghHeaders = {
    'Authorization': 'Bearer ' + ghToken,
    'Accept': 'application/vnd.github+json',
    'X-GitHub-Api-Version': '2022-11-28',
    'Content-Type': 'application/json',
    'User-Agent': 'MedFlow-Atomic-Deployer-V191'
  };
  const ghReq = async (method, ep, payloadObj) => {
    const r = await fetch('https://api.github.com/repos/' + repo + ep, {
      method: method,
      headers: ghHeaders,
      body: payloadObj ? JSON.stringify(payloadObj) : undefined
    });
    const txt = await r.text();
    let j = {};
    try { j = JSON.parse(txt); } catch (e) {}
    if (!r.ok) throw new Error('GitHub ' + method + ' ' + ep + ' HTTP ' + r.status + ': ' + String(j.message || txt).slice(0, 140));
    return j;
  };

  // 1. Get HEAD commit & base tree SHA
  const refData = await ghReq('GET', '/git/ref/heads/' + encodeURIComponent(branch));
  const headSha = refData && refData.object && refData.object.sha;
  if (!headSha) throw new Error('Không tìm thấy nhánh ' + branch);
  const headCommit = await ghReq('GET', '/git/commits/' + headSha);
  const baseTreeSha = headCommit && headCommit.tree && headCommit.tree.sha;

  // 2. Upload all blobs in parallel chunks of 6 (supports .github/workflows/*, api/*, cloud_worker/*, binary & text!)
  const treeItems = [];
  for (let i = 0; i < files.length; i += 6) {
    const slice = files.slice(i, i + 6);
    const created = await Promise.all(slice.map(async (f) => {
      const cleanPath = String(f.path || '').replace(/^\/+/, '').replace(/\\/g, '/');
      if (!cleanPath || cleanPath.indexOf('..') !== -1) return null;
      const blobRes = await ghReq('POST', '/git/blobs', {
        content: String(f.contentBase64 || ''),
        encoding: 'base64'
      });
      return { path: cleanPath, mode: '100644', type: 'blob', sha: blobRes.sha };
    }));
    created.forEach((it) => { if (it) treeItems.push(it); });
  }

  // 3. Create 1 atomic tree + 1 commit + update ref
  const newTree = await ghReq('POST', '/git/trees', { base_tree: baseTreeSha, tree: treeItems });
  const msg = String(body.commitMessage || ('MedFlow 1-Click Atomic Deploy (' + treeItems.length + ' files)')).slice(0, 120);
  const newCommit = await ghReq('POST', '/git/commits', { message: msg, tree: newTree.sha, parents: [headSha] });
  await ghReq('PATCH', '/git/refs/heads/' + encodeURIComponent(branch), { sha: newCommit.sha, force: false });

  return {
    ok: true,
    repo: repo,
    branch: branch,
    commitSha: newCommit.sha,
    fileCount: treeItems.length,
    files: treeItems.map((x) => x.path),
    message: '✅ Đã đẩy trọn bộ ' + treeItems.length + ' tệp (bao gồm .github/workflows & api/) lên ' + repo + ' trong 1 commit duy nhất! Vercel sẽ tự cập nhật sau ~35 giây.'
  };
}


async function handleWorkerRunsStatusMode(body) {
  const repo = 'baigiaidenroi-com/medflow';
  const hdrs = {
    'Accept': 'application/vnd.github+json',
    'X-GitHub-Api-Version': '2022-11-28',
    'User-Agent': 'MedFlow-Vercel-V194'
  };
  if (POOL_CACHE.ghToken) hdrs['Authorization'] = 'Bearer ' + POOL_CACHE.ghToken;

  const fetchLatest = async (wfFile) => {
    try {
      const r = await fetch('https://api.github.com/repos/' + repo + '/actions/workflows/' + encodeURIComponent(wfFile) + '/runs?per_page=1', { headers: hdrs });
      if (!r.ok) return { ok: false, statusCode: r.status, wfFile: wfFile };
      const d = await r.json();
      const run = (d && Array.isArray(d.workflow_runs) && d.workflow_runs[0]) ? d.workflow_runs[0] : null;
      if (!run) return { ok: true, empty: true, wfFile: wfFile };
      const updMs = Date.parse(run.updated_at || run.created_at || '') || 0;
      const ageSec = updMs ? Math.max(0, Math.round((Date.now() - updMs) / 1000)) : 0;
      return {
        ok: true,
        wfFile: wfFile,
        runNumber: run.run_number || 0,
        status: String(run.status || ''),
        conclusion: String(run.conclusion || ''),
        ageSec: ageSec,
        htmlUrl: String(run.html_url || ('https://github.com/' + repo + '/actions/workflows/' + wfFile))
      };
    } catch (e) {
      return { ok: false, error: String(e && e.message || e).slice(0, 80), wfFile: wfFile };
    }
  };

  const [videoRun, docRun] = await Promise.all([
    fetchLatest('medflow-cloud-worker.yml'),
    fetchLatest('medflow-doc-worker.yml')
  ]);
  return { ok: true, repo: repo, videoRun: videoRun, docRun: docRun, checkedAt: new Date().toISOString() };
}


async function handleDiscoverModelsMode(body) {
  const disc = await discoverLiveGeminiModels(Boolean(body.force));
  const chatOptions = [];

  const prettyModLbl = (slug) => {
    return String(slug || '')
      .replace(/^gemini-/i, 'Gemini ')
      .replace(/^gemma-/i, 'Gemma ')
      .replace(/-preview$/i, '')
      .replace(/-it$/i, '')
      .replace(/-flash-lite/i, ' Lite')
      .replace(/-flash/i, ' Flash')
      .replace(/-hydrogen/i, ' Hydrogen')
      .replace(/-/g, ' ')
      .replace(/\s+/g, ' ')
      .trim();
  };
  const getModelLiveHealth = (mSlug) => {
    const nowH = Date.now();
    if ((DEAD_MODELS.get(mSlug) || 0) > nowH) return 'BUSY_503';
    const totK = Math.max(1, POOL_CACHE.keys.length);
    let coolK = 0;
    for (let ki = 0; ki < totK; ki++) {
      if ((COOLDOWN_MAP.get(ki + '::' + mSlug) || 0) > nowH) coolK++;
    }
    if (coolK >= Math.max(1, totK - 1)) return 'RPD_LOW';
    if (coolK >= Math.ceil(totK * 0.6)) return 'WARN';
    return 'OK';
  };
  const pickList = [];
  const pushChip = (slug, tier, color) => {
    if (!slug || pickList.some((x) => x.model === slug)) return;
    pickList.push({ id: 'gemini::' + slug, provider: 'gemini', model: slug, label: prettyModLbl(slug), tier: tier, color: color, health: getModelLiveHealth(slug) });
  };
  // V20.10: Uu tien hien thi du cac model song (Lite 500 RPD len dau de luon nhanh & khoe + cac dong Elite + Gemma 4)!
  pushChip(disc.lite[0], '500', '#0d9488');
  pushChip(disc.elite[0], 'ELITE', '#2563eb');
  pushChip(disc.lite[1], '500', '#059669');
  pushChip(disc.elite[1], 'ELITE', '#4f46e5');
  pushChip(disc.elite[2], 'ELITE', '#7c3aed');
  pushChip(disc.gemma[0], '14K', '#0891b2');
  pushChip(disc.gemma[1], '14K', '#0284c7');

  pickList.forEach((o) => chatOptions.push(o));

  const seenExt = new Set();
  (POOL_CACHE.keyHub || []).forEach((it) => {
    if (!it || it.enabled === false || !it.apiKey) return;
    const p = String(it.provider || '').toLowerCase();
    if (p === 'gemini' || seenExt.has(p)) return;
    seenExt.add(p);
    const meta = PROVIDER_META_V200[p] || PROVIDER_META_V200.other;
    const mName = String(it.defaultModel || meta.defaultModel || 'default');
    chatOptions.push({
      id: p + '::' + mName,
      provider: p,
      model: mName,
      label: meta.label + ' (' + mName.split('/').pop().slice(0, 18) + ')',
      tier: 'EXT',
      color: meta.color
    });
  });

  const liveGroqList = await discoverLiveGroqModels(Boolean(body.force));
  const bestGroqM = liveGroqList[0] || 'openai/gpt-oss-120b';
  // Replace stale llama-3.3-70b-versatile on existing Groq chip if not in live list
  chatOptions.forEach((o) => {
    if (o.provider === 'groq' && liveGroqList.length && liveGroqList.indexOf(o.model) === -1) {
      o.model = bestGroqM;
      o.id = 'groq::' + bestGroqM;
      o.label = 'Groq (' + bestGroqM.split('/').pop().slice(0, 18) + ')';
    }
  });
  if (POOL_CACHE.groqApiKey && !seenExt.has('groq')) {
    chatOptions.push({
      id: 'groq::' + bestGroqM,
      provider: 'groq',
      model: bestGroqM,
      label: 'Groq (' + bestGroqM.split('/').pop().slice(0, 18) + ')',
      tier: 'EXT',
      color: '#ea580c'
    });
  }

  // V20.13 PRO: Danh sach DAY DU toan bo Model XIN (Elite) + Lite + Hang ngoai cho tinh nang AI Lam Sau Da Phien Ban!
  const elitePickerOptions = [];
  const pushEliteOpt = (slug, tier, color) => {
    if (!slug || elitePickerOptions.some((x) => x.model === slug)) return;
    elitePickerOptions.push({
      id: 'gemini::' + slug, provider: 'gemini', model: slug,
      label: prettyModLbl(slug), tier: tier, color: color,
      health: getModelLiveHealth(slug)
    });
  };
  const elitePalette = ['#1d4ed8', '#4f46e5', '#6d28d9', '#7c3aed', '#2563eb', '#0369a1'];
  (disc.elite || []).forEach((m, i) => pushEliteOpt(m, 'ELITE', elitePalette[i % elitePalette.length]));
  (disc.lite || []).slice(0, 2).forEach((m, i) => pushEliteOpt(m, 'LITE-500', i === 0 ? '#0d9488' : '#059669'));
  (disc.gemma || []).slice(0, 1).forEach((m) => pushEliteOpt(m, '14K', '#0891b2'));
  chatOptions.forEach((co) => {
    if (co.provider !== 'gemini' && !elitePickerOptions.some((x) => x.id === co.id)) {
      elitePickerOptions.push(Object.assign({}, co, { health: co.health || 'OK' }));
    }
  });

  return {
    ok: true,
    discovered: disc,
    chatOptions: chatOptions,
    elitePickerOptions: elitePickerOptions,
    geminiKeyCount: POOL_CACHE.keys.length,
    hubCount: (POOL_CACHE.keyHub || []).length
  };
}

function maskAccountLabelTwoThirdsV212(rawLabel, isAdmin) {
  const s = String(rawLabel || '').trim();
  if (!s || isAdmin) return s;
  const atIdx = s.indexOf('@');
  if (atIdx > 0) {
    const local = s.slice(0, atIdx);
    const domain = s.slice(atIdx);
    const keepL = local.length <= 2 ? 1 : Math.max(1, Math.min(local.length - 1, Math.round((local.length * 2) / 3)));
    const hideL = Math.max(1, local.length - keepL);
    return local.slice(0, keepL) + '*'.repeat(hideL) + domain;
  }
  if (s.length <= 3) return s.slice(0, 1) + '**';
  const keepS = Math.max(1, Math.min(s.length - 1, Math.round((s.length * 2) / 3)));
  const hideS = Math.max(1, s.length - keepS);
  return s.slice(0, keepS) + '*'.repeat(hideS);
}

async function handleAuditKeysMode(body, isAdminCaller) {
  const disc = await discoverLiveGeminiModels(Boolean(body.forceDiscover));
  // Chon 6 model dai dien day du ca 3 tang (Elite + Lite 500 RPD + Gemma 4 14.4K) de lap Ma Tran LIVE truc quan!
  const pickCols = [];
  const pushCol = (m) => { if (m && pickCols.indexOf(m) === -1) pickCols.push(m); };
  pushCol(disc.elite[0]); // Hydrogen
  pushCol(disc.elite[1]); // 3.8 Flash
  pushCol(disc.elite[2] || disc.elite[3]); // 3.7 / 3.6 / 3.5 Flash
  pushCol(disc.lite[0]);  // 3.5 Flash Lite (500 RPD)
  pushCol(disc.lite[1]);  // 3.1 Flash Lite (500 RPD)
  pushCol(disc.gemma[0]); // Gemma 4 31B (14.4K RPD)
  const testModels = pickCols.slice(0, 6);

  const hubGem = (POOL_CACHE.keyHub || []).filter((x) => x && x.provider === 'gemini');
  const keys = POOL_CACHE.keys || [];
  const results = [];

  const probeOneGemini = async (kIdx, modelNm) => {
    const apiKey = keys[kIdx];
    const ctrl = new AbortController();
    const tmr = setTimeout(() => ctrl.abort(), 8500);
    try {
      const r = await fetch(buildGeminiUrl(modelNm, apiKey, 'aistudio'), {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ contents: [{ role: 'user', parts: [{ text: '1' }] }], generationConfig: { maxOutputTokens: 2, temperature: 0 } }),
        signal: ctrl.signal
      });
      clearTimeout(tmr);
      const txt = await r.text();
      if (r.status === 200) {
        COOLDOWN_MAP.delete(kIdx + '::' + modelNm);
        DEAD_MODELS.delete(modelNm);
        return { model: modelNm, code: 200, state: 'OK', msg: '200 OK' };
      }
      if (r.status === 429) {
        const isD = /per[_\s-]?day|daily|limit:\s*0|RequestsPerDay/i.test(txt);
        COOLDOWN_MAP.set(kIdx + '::' + modelNm, Date.now() + (isD ? getSmartDailyCooldownMsV208() : 65000));
        return { model: modelNm, code: 429, state: isD ? 'RPD_0' : 'RPM_WAIT', msg: isD ? '429 RPD' : '429 RPM' };
      }
      if (r.status === 503 || r.status === 502 || r.status === 500) {
        return { model: modelNm, code: r.status, state: 'BUSY_503', msg: '503 quá tải' };
      }
      if (r.status === 404) {
        return { model: modelNm, code: 404, state: 'DEAD_404', msg: '404 không có' };
      }
      return { model: modelNm, code: r.status, state: 'ERR', msg: 'HTTP ' + r.status };
    } catch (e) {
      clearTimeout(tmr);
      return { model: modelNm, code: 0, state: 'BUSY_503', msg: 'Timeout' };
    }
  };

  // Wave song song 9 Key / dot (~4-6 giay cho toan bo 18 Key x 6 Model!)
  for (let i = 0; i < keys.length; i += 9) {
    const idxs = [];
    for (let j = i; j < Math.min(keys.length, i + 9); j++) idxs.push(j);
    const batchOut = await Promise.all(idxs.map(async (ki) => {
      const checks = await Promise.all(testModels.map((m) => probeOneGemini(ki, m)));
      const okCnt = checks.filter((c) => c.state === 'OK').length;
      const busyCnt = checks.filter((c) => c.state === 'BUSY_503').length;
      const rpdCnt = checks.filter((c) => c.state === 'RPD_0').length;
      const rpmCnt = checks.filter((c) => c.state === 'RPM_WAIT').length;
      const pct = Math.round((okCnt / Math.max(1, checks.length)) * 100);
      const overall = (okCnt === checks.length) ? 'OK' : (okCnt > 0 ? 'PARTIAL' : (busyCnt > 0 ? 'BUSY_503' : (rpmCnt > 0 ? 'RPM' : (rpdCnt > 0 ? 'RPD' : 'ERR'))));
      const meta = hubGem[ki] || {};
      return {
        index: ki + 1,
        provider: 'gemini',
        accountLabel: maskAccountLabelTwoThirdsV212(meta.accountLabel || ('Gmail #' + (ki + 1)), Boolean(isAdminCaller)),
        lane: meta.lane || 'AUTO',
        okCount: okCnt,
        totalTested: checks.length,
        pct: pct,
        overall: overall,
        checks: checks
      };
    }));
    batchOut.forEach((x) => results.push(x));
  }

  // Tong hop tinh trang tung Model (bao gom ca cac model khac tren tai khoan qua probe mau 1 Key!)
  const modelStats = testModels.map((m) => {
    let ok = 0, busy503 = 0, rpm = 0, rpd = 0, err = 0;
    results.forEach((rk) => {
      const c = (rk.checks || []).find((x) => x.model === m);
      if (!c) return;
      if (c.state === 'OK') ok++;
      else if (c.state === 'BUSY_503') busy503++;
      else if (c.state === 'RPM_WAIT') rpm++;
      else if (c.state === 'RPD_0') rpd++;
      else err++;
    });
    return { model: m, ok: ok, total: results.length, busy503: busy503, rpm: rpm, rpd: rpd, err: err, inMatrix: true };
  });

  // Probe nhanh cac model con lai (neu co, VD 3.6-flash, 3.5-flash, 2.5-flash, robotics, gemma-4-26b) tren 1 Key mau!
  const extraModels = (disc.all || []).filter((m) => testModels.indexOf(m) === -1).slice(0, 8);
  if (extraModels.length && keys.length) {
    const extraProbes = await Promise.all(extraModels.map((m) => probeOneGemini(0, m)));
    extraProbes.forEach((ep) => {
      modelStats.push({
        model: ep.model,
        ok: ep.state === 'OK' ? 1 : 0,
        total: 1,
        busy503: ep.state === 'BUSY_503' ? 1 : 0,
        rpm: ep.state === 'RPM_WAIT' ? 1 : 0,
        rpd: ep.state === 'RPD_0' ? 1 : 0,
        err: (ep.state === 'DEAD_404' || ep.state === 'ERR') ? 1 : 0,
        inMatrix: false,
        sampleState: ep.state,
        sampleMsg: ep.msg
      });
    });
  }

  // Probe cac Key hang ngoai (Groq / OpenRouter / Mistral / NVIDIA...)
  const extItems = (POOL_CACHE.keyHub || []).filter((x) => x && x.enabled !== false && x.apiKey && String(x.provider || '').toLowerCase() !== 'gemini');
  if (!extItems.some((x) => String(x.provider || '').toLowerCase() === 'groq') && POOL_CACHE.groqApiKey) {
    extItems.push({ provider: 'groq', accountLabel: 'Groq Server Key', apiKey: POOL_CACHE.groqApiKey, defaultModel: '' });
  }
  const extResults = [];
  if (extItems.length) {
    const liveG = await discoverLiveGroqModels(false);
    const probedExt = await Promise.all(extItems.slice(0, 8).map(async (it, ei) => {
      const pLow = String(it.provider || 'other').toLowerCase();
      const meta = PROVIDER_META_V200[pLow] || PROVIDER_META_V200.other;
      const bUrl = String(it.baseUrl || meta.baseUrl || '').replace(/\/+$/, '');
      const mId = (pLow === 'groq') ? (liveG[0] || 'openai/gpt-oss-120b') : String(it.defaultModel || meta.defaultModel || '');
      const safeExtLbl = maskAccountLabelTwoThirdsV212(it.accountLabel || meta.label, Boolean(isAdminCaller));
      if (!bUrl || !mId) return { index: keys.length + ei + 1, provider: pLow, accountLabel: safeExtLbl, model: mId, code: 0, state: 'ERR', msg: 'Thiếu URL/Model' };
      const ctrl = new AbortController();
      const tmr = setTimeout(() => ctrl.abort(), 8500);
      try {
        const r = await fetch(bUrl + '/chat/completions', {
          method: 'POST',
          headers: { 'Authorization': 'Bearer ' + it.apiKey, 'Content-Type': 'application/json' },
          body: JSON.stringify({ model: mId, messages: [{ role: 'user', content: '1' }], max_tokens: 2, temperature: 0 }),
          signal: ctrl.signal
        });
        clearTimeout(tmr);
        const remR = r.headers.get('x-ratelimit-remaining-requests') || '';
        const stE = r.status === 200 ? 'OK' : (r.status === 429 ? 'RPM_WAIT' : (r.status === 503 ? 'BUSY_503' : 'ERR'));
        return { index: keys.length + ei + 1, provider: pLow, accountLabel: safeExtLbl, model: mId, code: r.status, state: stE, msg: r.status === 200 ? ('200 OK' + (remR ? (' • còn ' + remR) : '')) : ('HTTP ' + r.status) };
      } catch (e) {
        clearTimeout(tmr);
        return { index: keys.length + ei + 1, provider: pLow, accountLabel: safeExtLbl, model: mId, code: 0, state: 'BUSY_503', msg: 'Timeout' };
      }
    }));
    probedExt.forEach((x) => extResults.push(x));
  }

  return {
    ok: true,
    auditedAt: new Date().toISOString(),
    testedModels: testModels,
    modelStats: modelStats,
    discovered: disc,
    results: results,
    extResults: extResults
  };
}

async function handleDeepenBlockMode(body) {
  const title = String(body.title || 'Phác đồ Y khoa').trim();
  const blkLabel = String(body.blockLabel || body.blockKey || 'Khối lâm sàng').trim();
  const blkGuide = String(body.blockGuide || '').trim();
  const customReq = String(body.customInstruction || '').trim();
  const curContent = String(body.currentContent || '').slice(0, 7000);
  const rawSource = String(body.rawSource || '').slice(0, 28000);

  const prompt = [
    'Bạn là Giáo sư Bác sĩ Lâm sàng Cấp cao. Hãy VIẾT LẠI SIÊU CHI TIẾT, ĐẦY ĐỦ, ĐỊNH LƯỢNG SÂU HƠN HẲN riêng mục sau của bài: "' + title + '".',
    'MỤC CẦN LÀM SÂU: ' + blkLabel,
    blkGuide ? ('YÊU CẦU CHUYÊN MÔN: ' + blkGuide) : '',
    customReq ? ('YÊU CẦU BỔ SUNG CỦA BÁC SĨ: ' + customReq) : '',
    'LUẬT BẮT BUỘC: 100% tiếng Việt có dấu chuẩn y khoa; bảng Markdown rõ ràng khi liệt kê liều/phân độ; KHÔNG dùng LaTeX $ (dùng ≥, ≤, →, ±); KHÔNG lời chào — xuất thẳng nội dung siêu sâu.',
    curContent ? ('\n=== NỘI DUNG HIỆN TẠI (CẦN NÂNG CẤP SÂU HƠN GẤP 2–3 LẦN) ===\n' + curContent) : '',
    rawSource ? ('\n=== NGUỒN TÀI LIỆU GỐC ===\n' + rawSource) : ''
  ].join('\n');

  const t0 = Date.now();
  const prov = String(body.provider || 'gemini').toLowerCase();
  const reqMod = String(body.model || '').trim();
  const isStrict = Boolean(body.strictSingleModel && reqMod && reqMod !== 'auto');
  let r;
  if (prov !== 'gemini') {
    r = await callOpenAiCompatProvider(prov, {
      parts: [{ text: prompt }],
      exactModel: reqMod,
      maxTokens: 8192,
      temperature: 0.2,
      perCallTimeoutMs: 44000
    });
  } else {
    const isGemma = /^gemma-/i.test(reqMod);
    r = await generateGeminiSmart({
      parts: [{ text: isGemma ? prompt.slice(0, 16500) : prompt }],
      taskKind: 'DEEPEN_BLOCK',
      strictSingleModel: isStrict ? reqMod : undefined,
      preferredModel: isStrict ? undefined : reqMod,
      maxTokens: isGemma ? 4096 : 12288,
      temperature: 0.2,
      budgetMs: 48000,
      perCallTimeoutMs: 42000
    });
  }
  const ms = Date.now() - t0;
  if (!r || !r.ok) return { ok: false, ms: ms, error: (r && r.error) || 'Model đang quá tải / hết hạn mức' };
  return {
    ok: true,
    text: cleanLatexText(r.text),
    model: r.model || reqMod,
    modelUsed: (r.model || reqMod) + (r.keyIndex ? (' • Key #' + r.keyIndex) : '') + ' (Vercel Elite)',
    keyIndex: r.keyIndex || 0,
    ms: ms
  };
}

async function handleChatMultiCompareMode(body) {
  const userMsg = String(body.message || '').trim();
  if (!userMsg) return { ok: false, error: 'Câu hỏi trống.' };
  const targets = Array.isArray(body.targets) ? body.targets.slice(0, 3) : [];
  if (!targets.length) return handleChatRagMode(body);

  const ragChunks = Array.isArray(body.ragChunks) ? body.ragChunks : [];
  const sbCoverage = String(body.superBrainCoverage || (ragChunks.length ? 'FOUND' : 'NOT_FOUND'));
  const history = Array.isArray(body.history) ? body.history.slice(-6) : [];

  const ragContext = ragChunks.length
    ? ragChunks.map((ch, idx) => '[SB-' + (idx + 1) + '] (' + (ch.title || '') + '): ' + String(ch.text || '').slice(0, 1400)).join('\n\n')
    : '(KHÔNG TÌM THẤY TRONG SUPER BRAIN)';
  const histStr = history.map((h) => (h.role === 'user' ? 'Bác sĩ: ' : 'AI: ') + String(h.content || '').slice(0, 350)).join('\n');

  const fullPrompt = [
    'Bạn là Bác sĩ Lâm sàng Cấp cao. Trả lời chính xác, thực chiến, định lượng liều thuốc mg/kg, chống chỉ định và cờ đỏ (100% tiếng Việt có dấu, KHÔNG dùng LaTeX $).',
    'CHIA RÕ 2 THẺ: [[SUPER_BRAIN_SECTION]] (chỉ từ kho bên dưới, gắn [SB-n]) và [[EXTERNAL_SECTION]] (bổ sung y văn chuẩn BYT/WHO/UpToDate nếu cần).',
    '=== KHO SUPER BRAIN (' + ragChunks.length + ' đoạn) ===\n' + ragContext,
    histStr ? ('\n=== LỊCH SỬ GẦN ĐÂY ===\n' + histStr) : '',
    '\nCÂU HỎI: ' + userMsg
  ].join('\n');

  const allowFallback = body.allowFallback !== false;
  await discoverLiveGeminiModels(false);
  const allLiveGem = [].concat(DISCOVERED_GEMINI.lite, DISCOVERED_GEMINI.elite, DISCOVERED_GEMINI.gemma).filter((v, i, a) => v && a.indexOf(v) === i);
  const pickedModelsSet = new Set(targets.map((t) => String(t.model || '').trim()));
  const backupPool = allLiveGem.filter((m) => !pickedModelsSet.has(m));
  const shortNice = (s) => String(s || '').replace(/^gemini-/i, 'Gemini ').replace(/^gemma-/i, 'Gemma ').replace(/-preview$/i, '').replace(/-it$/i, '').replace(/-flash-lite/i, ' Lite').replace(/-flash/i, ' Flash').replace(/-hydrogen/i, ' Hydrogen').replace(/-/g, ' ').trim();

  const runOneTarget = async (tgt, colIdx) => {
    const t0 = Date.now();
    const prov = String(tgt.provider || 'gemini').toLowerCase();
    const mod = String(tgt.model || '').trim();
    const lbl = String(tgt.label || mod || prov);
    let r;
    let rescuedFrom = '';

    if (prov === 'gemini') {
      const isGemmaPick = /^gemma-/i.test(mod);
      const sendPromptM = (isGemmaPick && fullPrompt.length > 9500)
        ? (fullPrompt.slice(0, 8200) + '\n[...]\nCÂU HỎI: ' + userMsg)
        : fullPrompt;
      // Buoc 1: Thu dung model user tick (toi da 14s de nhay nhanh neu Google 503!)
      r = await generateGeminiSmart({
        parts: [{ text: sendPromptM }],
        taskKind: isGemmaPick ? 'FAST' : 'CHAT_RAG',
        strictSingleModel: mod || undefined,
        maxTokens: isGemmaPick ? 2560 : 3584,
        temperature: 0.22,
        budgetMs: allowFallback ? 15000 : 36000,
        perCallTimeoutMs: allowFallback ? 13000 : 22000
      });

      // Buoc 2 (V20.10 SAME-PROVIDER DISJOINT RESCUE): Neu model chinh 503/429 va dang bat Tu du phong -> chuyen sang model KHAC cung he Gemini/Gemma dang song (0 trung giua 3 cot, 0 nhay sang hang ngoai!)
      if ((!r || !r.ok) && allowFallback) {
        const origErr = String((r && r.error) || '');
        const tagReason = /503/.test(origErr) ? '503' : (/429/.test(origErr) ? '429' : 'bận');
        // Xoay lech pha danh sach du phong theo colIdx de 3 cot luon dung 3 model khac nhau!
        const poolUse = backupPool.length ? backupPool : allLiveGem.filter((m) => m !== mod);
        const startC = colIdx % Math.max(1, poolUse.length);
        const rotatedBackups = poolUse.slice(startC).concat(poolUse.slice(0, startC));
        for (const bkMod of rotatedBackups.slice(0, 4)) {
          if ((Date.now() - t0) > 42000) break;
          const isBkGemma = /^gemma-/i.test(bkMod);
          const bkPrompt = (isBkGemma && fullPrompt.length > 9500)
            ? (fullPrompt.slice(0, 8200) + '\n[...]\nCÂU HỎI: ' + userMsg)
            : fullPrompt;
          const rb = await generateGeminiSmart({
            parts: [{ text: bkPrompt }],
            taskKind: isBkGemma ? 'FAST' : 'CHAT_RAG',
            strictSingleModel: bkMod,
            maxTokens: isBkGemma ? 2560 : 3584,
            temperature: 0.22,
            budgetMs: 14000,
            perCallTimeoutMs: 12000
          });
          if (rb && rb.ok) {
            r = rb;
            rescuedFrom = tagReason;
            break;
          }
        }
      }
    } else {
      r = await callOpenAiCompatProvider(prov, {
        parts: [{ text: fullPrompt }],
        exactModel: mod,
        maxTokens: 3584,
        temperature: 0.22,
        perCallTimeoutMs: 32000
      });
    }
    const ms = Date.now() - t0;
    if (!r || !r.ok) {
      return { ok: false, id: tgt.id || (prov + '::' + mod), provider: prov, label: lbl, modelVersion: mod, ms: ms, error: (r && r.error) || 'Lỗi gọi model' };
    }
    const clean = cleanLatexText(r.text);
    let sbText = clean, extText = '';
    const mSb = clean.match(/\[\[SUPER_BRAIN_SECTION\]\]([\s\S]*?)(?=\[\[EXTERNAL_SECTION\]\]|$)/i);
    const mExt = clean.match(/\[\[EXTERNAL_SECTION\]\]([\s\S]*)$/i);
    if (mSb || mExt) {
      sbText = mSb ? mSb[1].trim() : '';
      extText = mExt ? mExt[1].trim() : '';
    }
    const finalLbl = rescuedFrom ? (shortNice(r.model) + ' (thay ' + lbl.replace(/^Gemini\s+/i, '') + ' ' + rescuedFrom + ')') : lbl;
    return {
      ok: true,
      id: tgt.id || (prov + '::' + mod),
      provider: prov,
      label: finalLbl,
      color: tgt.color || (PROVIDER_META_V200[prov] ? PROVIDER_META_V200[prov].color : '#2563eb'),
      modelVersion: r.model || mod,
      keyIndex: r.keyIndex || 0,
      ms: ms,
      sbText: sbText,
      extText: extText,
      text: clean
    };
  };

  const [settled, pmLinks] = await Promise.all([
    Promise.all(targets.map((t, ci) => runOneTarget(t, ci))),
    sbCoverage === 'NOT_FOUND' ? fetchQuickPubMedLinks(userMsg) : Promise.resolve([])
  ]);

  const firstOk = settled.find((x) => x && x.ok) || settled[0];
  return {
    ok: settled.some((x) => x && x.ok),
    multiCompare: true,
    answers: settled,
    primary: firstOk && firstOk.ok ? {
      provider: firstOk.label,
      modelVersion: firstOk.modelVersion,
      keyIndex: firstOk.keyIndex,
      status: ragChunks.length ? 'PARTIAL_SUPER_BRAIN' : 'NOT_IN_SUPER_BRAIN',
      sbText: firstOk.sbText,
      extText: firstOk.extText,
      text: firstOk.text,
      externalLinks: pmLinks
    } : null,
    error: settled.every((x) => !x.ok) ? settled.map((x) => x.label + ': ' + x.error).join(' | ') : '',
    sbChunks: ragChunks.map((c, i) => ({
      sbTag: '[SB-' + (i + 1) + ']', cardUuid: c.cardUuid || '', title: c.title || '',
      channelName: c.channelName || '', sourceUrl: c.sourceUrl || '', driveUrl: c.driveUrl || '',
      timestampSec: c.timestampSec || 0, timestampLabel: c.timestampLabel || '', quoteSnippet: String(c.text || '').slice(0, 180)
    })),
    answeredAt: new Date().toISOString()
  };
}

async function handleCompareDiffAuditMode(body) {
  const q = String(body.question || '').trim();
  const rawAnswers = Array.isArray(body.answers) ? body.answers : [];
  const okEntries = [];
  rawAnswers.forEach((a, origIdx) => {
    if (a && a.ok && String(a.text || '').trim().length > 20) {
      okEntries.push({ origIdx: origIdx, label: String(a.label || a.modelVersion || ('Model #' + (origIdx + 1))), text: String(a.text || '') });
    }
  });
  if (okEntries.length < 2) return { ok: false, error: 'Cần ít nhất 2 model có câu trả lời hợp lệ để đối chiếu.' };

  const prompt = [
    'Bạn là Chủ tịch Hội đồng Hội chẩn Lâm sàng. Hãy đối chiếu CHÍNH XÁC các điểm KHÁC NHAU giữa các model AI dưới đây cho câu hỏi: "' + q + '".',
    'YÊU CẦU ĐẦU RA: Trả về DUY NHẤT 1 khối JSON hợp lệ (không thêm chữ ngoài JSON, 100% tiếng Việt có dấu, KHÔNG dùng LaTeX $):',
    '{',
    '  "hasCriticalDiff": true,',
    '  "consensus": "1-2 câu ngắn gọn về điểm đồng thuận chung của các model",',
    '  "verdict": "2-3 dòng kết luận chốt an toàn nhất theo Y học chứng cứ",',
    '  "discrepancies": [',
    '    {',
    '      "topic": "Tên mục khác nhau (VD: Liều thuốc / Ngưỡng chẩn đoán / Hướng xử trí / Cờ đỏ)",',
    '      "severity": "HIGH hoặc MEDIUM",',
    '      "compare": "So sánh ngắn: Model A nêu X ↔ Model B nêu Y",',
    '      "recommendation": "Gợi ý chốt chuẩn"',
    '    }',
    '  ],',
    '  "perModel": [',
    '    {',
    '      "index": 0,',
    '      "uniqueAlerts": ["Điểm khác biệt hoặc ý riêng quan trọng chỉ Model này nêu (tối đa 3 ý ngắn gọn)"],',
    '      "highlightPhrases": ["Cụm từ ngắn 2-6 chữ NGUYÊN VĂN xuất hiện trong câu trả lời của Model này để tô sáng (tối đa 5 cụm, ưu tiên liều/ngưỡng/cờ đỏ/ý khác biệt)"]',
    '    }',
    '  ]',
    '}',
    'Lưu ý: trường "index" trong "perModel" PHẢI khớp đúng chỉ số [INDEX=...] của từng model bên dưới.',
    okEntries.map((e) => '\n=== [INDEX=' + e.origIdx + '] MODEL: ' + e.label + ' ===\n' + e.text.slice(0, 2600)).join('\n')
  ].join('\n');

  const r = await generateGeminiSmart({
    parts: [{ text: prompt }],
    taskKind: 'CHAT_RAG',
    jsonMode: true,
    maxTokens: 4096,
    temperature: 0.12,
    budgetMs: 34000,
    perCallTimeoutMs: 24000
  });
  if (!r.ok) return { ok: false, error: r.error };

  const rawOut = cleanLatexText(r.text || '').trim();
  const extractTolerantDiffJsonV218 = (rawStr) => {
    const s0 = String(rawStr || '').trim();
    const fenced = s0.match(/```(?:json)?\s*([\s\S]*?)```/i);
    const cand = fenced ? fenced[1].trim() : s0;
    try {
      const i1 = cand.indexOf('{');
      const i2 = cand.lastIndexOf('}');
      if (i1 !== -1 && i2 > i1) return JSON.parse(cand.slice(i1, i2 + 1));
    } catch (e1) {}
    // Resilient field-by-field recovery if JSON was truncated mid-stream (NEVER leak raw JSON!)
    if (!/"hasCriticalDiff"|"consensus"|"verdict"|"discrepancies"/i.test(cand)) return null;
    const unesc = (x) => String(x || '').replace(/\\n/g, ' ').replace(/\\"/g, '"').replace(/\\\\/g, '\\').trim();
    const grabStr = (key) => {
      const re = new RegExp('"' + key + '"\\s*:\\s*"((?:[^"\\\\]|\\\\.)*)"');
      const m = cand.match(re);
      return m ? unesc(m[1]) : '';
    };
    const out = {
      hasCriticalDiff: /"hasCriticalDiff"\s*:\s*true/i.test(cand),
      consensus: grabStr('consensus'),
      verdict: grabStr('verdict'),
      discrepancies: [],
      perModel: []
    };
    const reDisc = /\{\s*"topic"\s*:\s*"((?:[^"\\]|\\.)*)"[\s\S]*?"severity"\s*:\s*"((?:[^"\\]|\\.)*)"[\s\S]*?"compare"\s*:\s*"((?:[^"\\]|\\.)*)"(?:[\s\S]*?"recommendation"\s*:\s*"((?:[^"\\]|\\.)*)")?/g;
    let md;
    while ((md = reDisc.exec(cand)) !== null) {
      out.discrepancies.push({ topic: unesc(md[1]), severity: unesc(md[2]), compare: unesc(md[3]), recommendation: unesc(md[4] || '') });
    }
    return (out.consensus || out.verdict || out.discrepancies.length) ? out : null;
  };

  const parsed = extractTolerantDiffJsonV218(rawOut);
  let diffMd = /^\s*\{[\s\S]*"hasCriticalDiff"/.test(rawOut) ? '' : rawOut;
  let diffStructured = null;
  if (parsed && typeof parsed === 'object') {
    const discs = Array.isArray(parsed.discrepancies) ? parsed.discrepancies.slice(0, 6) : [];
    const perM = Array.isArray(parsed.perModel) ? parsed.perModel.map((pm) => ({
      index: Number(pm.index),
      uniqueAlerts: Array.isArray(pm.uniqueAlerts) ? pm.uniqueAlerts.map((s) => String(s || '').trim()).filter(Boolean).slice(0, 4) : [],
      highlightPhrases: Array.isArray(pm.highlightPhrases) ? pm.highlightPhrases.map((s) => String(s || '').trim()).filter((s) => s.length >= 3 && s.length <= 75).slice(0, 6) : []
    })) : [];
    diffStructured = {
      hasCriticalDiff: Boolean(parsed.hasCriticalDiff || discs.some((d) => String(d.severity || '').toUpperCase() === 'HIGH')),
      consensus: String(parsed.consensus || '').trim(),
      verdict: String(parsed.verdict || '').trim(),
      discrepancies: discs.map((d) => ({
        topic: String(d.topic || 'Điểm khác biệt').trim(),
        severity: String(d.severity || 'MEDIUM').toUpperCase() === 'HIGH' ? 'HIGH' : 'MEDIUM',
        compare: String(d.compare || '').trim(),
        recommendation: String(d.recommendation || '').trim()
      })),
      perModel: perM
    };
    const mdLines = [];
    if (diffStructured.consensus) mdLines.push('**✅ Đồng thuận:** ' + diffStructured.consensus);
    if (diffStructured.discrepancies.length) {
      mdLines.push('**⚠️ Điểm khác nhau cần lưu ý:**');
      diffStructured.discrepancies.forEach((d) => {
        mdLines.push('- ' + (d.severity === 'HIGH' ? '🔴 ' : '🟡 ') + '**' + d.topic + ':** ' + d.compare + (d.recommendation ? (' → *Chốt:* ' + d.recommendation) : ''));
      });
    }
    if (diffStructured.verdict) mdLines.push('**🎯 Kết luận chốt:** ' + diffStructured.verdict);
    diffMd = mdLines.join('\n') || rawOut;
  }

  return {
    ok: true,
    diffMarkdown: diffMd,
    diffStructured: diffStructured,
    modelUsed: r.model + ' • Key #' + r.keyIndex
  };
}


function parse11BlocksVercelV213(mdText) {
  const txt = String(mdText || '').trim();
  const out = { b01: '', b02: '', b03: '', b04: '', b05: '', b06: '', b07: '', b08: '', b09: '', b10: '', b11: '' };
  const re = /(?:^|\n)#{1,3}\s*KHỐI\s+(\d{1,2})\b[^\n]*\n([\s\S]*?)(?=(?:\n#{1,3}\s*KHỐI\s+\d{1,2}\b)|$)/gi;
  let m, matched = 0;
  while ((m = re.exec(txt)) !== null) {
    const num = parseInt(m[1], 10);
    if (num >= 1 && num <= 11) {
      const k = 'b' + (num < 10 ? ('0' + num) : String(num));
      out[k] = String(m[2] || '').trim();
      matched++;
    }
  }
  if (matched < 3 && txt.length > 100) {
    out.b01 = txt.slice(0, 4500);
    out.b05 = txt.slice(4500, 12000);
    out.b06 = txt.slice(12000, 24000);
  }
  return out;
}

async function handleDeepenFull11kMode(body) {
  const title = String(body.title || 'Phác đồ Y khoa').trim();
  const spec = String(body.specialty || '').trim();
  const customReq = String(body.customInstruction || '').trim();
  const existingMd = String(body.existingMarkdown || '').slice(0, 22000);
  const rawSource = String(body.rawSource || '').slice(0, 20000);
  const targets = Array.isArray(body.targets) ? body.targets.slice(0, 3) : [];
  if (!targets.length) return { ok: false, error: 'Hãy chọn ít nhất 1 Model AI Xịn để viết sâu lại 11 Khối.' };

  const prompt = [
    'Bạn là Giáo sư Bác sĩ Lâm sàng Cấp cao chuyên biên soạn Phác đồ & Giáo trình Y khoa chuẩn chứng cứ (BYT VN, WHO, ESC, AAP, AHA, UpToDate).',
    'NHIỆM VỤ: VIẾT LẠI SIÊU SÂU, CHI TIẾT, ĐẦY ĐỦ VÀ CHẶT CHẼ HƠN HẲN toàn bộ 11 KHỐI Y KHOA cho chủ đề: "' + title + '".',
    spec ? ('CHUYÊN KHOA: ' + spec) : 'CHUYÊN KHOA: Tự xác định chuyên khoa tiếng Việt chuẩn nhất.',
    customReq ? ('TRỌNG TÂM LÀM SÂU THÊM THEO YÊU CẦU BÁC SĨ: ' + customReq) : 'TRỌNG TÂM: Bổ sung sâu định lượng liều thuốc mg/kg, phân độ/ngưỡng cut-off dạng bảng Markdown chuẩn, chống chỉ định tuyệt đối, cờ đỏ chuyển tuyến và 2 ca OSCE thực chiến khó.',
    '',
    'QUY TẮC THÉP BẮT BUỘC:',
    '1. Dòng 1 ghi `SPECIALTY: <Tên chuyên khoa chuẩn>`, dòng 2 bắt đầu NGAY `## KHỐI 1:` (KHÔNG lời chào).',
    '2. 100% tiếng Việt có dấu chuẩn y khoa; dùng bảng Markdown khi liệt kê liều thuốc / tiêu chuẩn chẩn đoán / CĐPB; KHÔNG dùng LaTeX `$...$` (dùng ≥, ≤, →, ± trực tiếp).',
    '3. BẮT BUỘC đủ 11 tiêu đề chính xác từ `## KHỐI 1:` đến `## KHỐI 11:`:',
    '## KHỐI 1: Tóm Tắt Tinh Túy & Phạm Vi Lâm Sàng',
    '## KHỐI 2: Điểm Nhấn Cốt Lõi & Cập Nhật Mới Nhất',
    '## KHỐI 3: 5 Điểm Thực Chiến Hay Gặp Tại Phòng Khám / Tua Trực',
    '## KHỐI 4: Cơ Sở Khoa Học & Sinh Lý Bệnh Trọng Tâm',
    '## KHỐI 5: Tiêu Chuẩn Chẩn Đoán, Phân Độ & Ngưỡng Cut-Off Vàng (Kèm Bảng)',
    '## KHỐI 6: Phác Đồ Điều Trị, Liều Thuốc Chuẩn & Thứ Tự Ưu Tiên (Kèm Bảng)',
    '## KHỐI 7: CHỐNG CHỈ ĐỊNH TUYỆT ĐỐI, CẠM BẪY & CỜ ĐỎ CHUYỂN TUYẾN KHẨN',
    '## KHỐI 8: Checklist Hành Động Giường Bệnh (dùng `- [ ] ...`)',
    '## KHỐI 9: Thuật Toán Quyết Định (NẾU → THÌ) & Tư Vấn Người Nhà (ELI5)',
    '## KHỐI 10: 5 Câu Hỏi Tự Kiểm Tra Nhanh & Bẫy Hay Nhầm',
    '## KHỐI 11: 2 Ca Bệnh Mô Phỏng OSCE Thực Chiến',
    existingMd ? ('\n=== BẢN 11 KHỐI HIỆN TẠI (HÃY NÂNG CẤP SÂU HƠN, KHÔNG BỎ SÓT ĐỊNH LƯỢNG QUAN TRỌNG) ===\n' + existingMd) : '',
    rawSource ? ('\n=== NGUỒN GỐC TÀI LIỆU / BÓC BĂNG ===\n' + rawSource) : ''
  ].join('\n');

  const runOneDeepen = async (tgt) => {
    const t0 = Date.now();
    const prov = String(tgt.provider || 'gemini').toLowerCase();
    const mod = String(tgt.model || '').trim();
    const lbl = String(tgt.label || mod || prov);
    let r;
    if (prov === 'gemini') {
      const isGemma = /^gemma-/i.test(mod);
      r = await generateGeminiSmart({
        parts: [{ text: isGemma ? prompt.slice(0, 16500) : prompt }],
        taskKind: 'DEEPEN_BLOCK',
        strictSingleModel: mod || undefined,
        maxTokens: isGemma ? 4096 : 16384,
        temperature: 0.2,
        budgetMs: 52000,
        perCallTimeoutMs: 46000
      });
    } else {
      r = await callOpenAiCompatProvider(prov, {
        parts: [{ text: prompt }],
        exactModel: mod,
        maxTokens: 8192,
        temperature: 0.2,
        perCallTimeoutMs: 46000
      });
    }
    const ms = Date.now() - t0;
    if (!r || !r.ok || !r.text) {
      return { ok: false, provider: prov, model: mod, label: lbl, ms: ms, error: (r && r.error) || 'Model đang quá tải / hết hạn mức' };
    }
    let md = cleanLatexText(r.text);
    let detSpec = spec;
    const mSp = md.match(/^\s*SPECIALTY\s*:\s*([^\n]+)\n+/i);
    if (mSp) {
      if (!detSpec) detSpec = mSp[1].trim().slice(0, 50);
      md = md.slice(mSp[0].length).trim();
    }
    const blocks = parse11BlocksVercelV213(md);
    const wordCount = md.split(/\s+/).filter(Boolean).length;
    return {
      ok: true,
      provider: prov,
      model: r.model || mod,
      label: lbl,
      color: tgt.color || '#2563eb',
      keyIndex: r.keyIndex || 0,
      ms: ms,
      specialty: detSpec,
      modelUsed: (r.model || mod) + (r.keyIndex ? (' • Key #' + r.keyIndex) : '') + ' (Làm Sâu 11K)',
      wordCount: wordCount,
      reportMarkdown: md,
      blocks: blocks
    };
  };

  const results = await Promise.all(targets.map(runOneDeepen));
  return {
    ok: results.some((x) => x && x.ok),
    results: results,
    error: results.every((x) => !x.ok) ? results.map((x) => x.label + ': ' + x.error).join(' | ') : ''
  };
}

module.exports = async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'POST, GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  if (req.method === 'OPTIONS') return res.status(204).end();

  if (req.method === 'GET') {
    return res.status(200).json({ ok: true, service: 'MedFlow V19.0 Vercel Zero-UrlFetch AI Gateway', cachedKeys: POOL_CACHE.keys.length });
  }

  let body = req.body;
  if (typeof body === 'string') {
    try { body = JSON.parse(body); } catch (e) { body = {}; }
  }
  if (!body || typeof body !== 'object') body = {};

  const gasUrl = resolveGasUrl(body.gasUrl);
  const mode = String(body.mode || 'gemini_raw').toLowerCase();

  try {
    const authInfo = await verifyCallerAuth(gasUrl, body.authToken, body.appSecret);
    if (!authInfo || !authInfo.ok) {
      return res.status(200).json({ ok: false, authRequired: true, error: 'Vui lòng đăng nhập MedFlow để sử dụng Vercel AI Gateway.' });
    }

    const loaded = await ensurePoolLoaded(gasUrl, Boolean(body.forceReloadKeys));
    if (!loaded && mode !== 'wake_worker' && mode !== 'github_atomic_deploy' && mode !== 'worker_runs_status') {
      return res.status(200).json({ ok: false, error: 'Không nạp được dàn 18 Gemini API Key từ Apps Script.' });
    }

    if (mode === 'health') {
      return res.status(200).json({ ok: true, keyCount: POOL_CACHE.keys.length, hasGhToken: Boolean(POOL_CACHE.ghToken), runtime: 'vercel-v19.1' });
    }
    if (mode === 'chat_rag') {
      return res.status(200).json(await handleChatRagMode(body));
    }
    if (mode === 'vision_ocr') {
      return res.status(200).json(await handleVisionOcrMode(body));
    }
    if (mode === 'card_11k') {
      return res.status(200).json(await handleCard11kMode(body));
    }
    if (mode === 'topic_11k') {
      return res.status(200).json(await handleTopic11kMode(body));
    }
    if (mode === 'wake_worker') {
      return res.status(200).json(await handleWakeWorkerMode(body));
    }
    if (mode === 'worker_runs_status') {
      return res.status(200).json(await handleWorkerRunsStatusMode(body));
    }
    if (mode === 'discover_models') {
      return res.status(200).json(await handleDiscoverModelsMode(body));
    }
    if (mode === 'audit_keys') {
      return res.status(200).json(await handleAuditKeysMode(body, authInfo.role === 'ADMIN'));
    }
    if (mode === 'deepen_block') {
      return res.status(200).json(await handleDeepenBlockMode(body));
    }
    if (mode === 'deepen_full_11k') {
      return res.status(200).json(await handleDeepenFull11kMode(body));
    }
    if (mode === 'chat_multi_compare') {
      return res.status(200).json(await handleChatMultiCompareMode(body));
    }
    if (mode === 'compare_diff_audit') {
      return res.status(200).json(await handleCompareDiffAuditMode(body));
    }
    if (mode === 'github_atomic_deploy') {
      if (authInfo.role !== 'ADMIN' && !body.ghToken) {
        return res.status(200).json({ ok: false, error: 'Chỉ tài khoản Quản trị viên (Admin) mới được đẩy cập nhật lên GitHub.' });
      }
      return res.status(200).json(await handleGithubAtomicDeployMode(body));
    }

    // Universal 'gemini_raw' mode
    const parts = Array.isArray(body.parts) && body.parts.length
      ? body.parts
      : [{ text: String(body.prompt || body.message || '') }];
    const rg = await generateGeminiSmart({
      parts: parts,
      taskKind: String(body.taskKind || 'GENERAL'),
      maxTokens: Number(body.maxTokens || 8192),
      temperature: body.temperature !== undefined ? Number(body.temperature) : 0.25,
      jsonMode: Boolean(body.jsonMode),
      useGrounding: Boolean(body.useGrounding),
      preferredModel: body.model,
      budgetMs: 50000
    });
    if (!rg.ok) return res.status(200).json({ ok: false, error: rg.error });
    return res.status(200).json({
      ok: true,
      text: cleanLatexText(rg.text),
      model: rg.model,
      keyIndex: rg.keyIndex,
      groundingLinks: rg.groundingLinks || [],
      viaVercelZeroUrlfetch: true
    });
  } catch (err) {
    return res.status(200).json({ ok: false, error: 'Lỗi Vercel AI Gateway: ' + String(err && err.message || err).slice(0, 180) });
  }
};
