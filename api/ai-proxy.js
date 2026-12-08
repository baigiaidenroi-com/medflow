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

async function callGroqEmergencyFallback(opts) {
  const gKey = String(POOL_CACHE.groqApiKey || process.env.GROQ_API_KEY || '').trim();
  if (!gKey) return { ok: false, error: 'Chưa có GROQ_API_KEY dự phòng' };
  const textPrompt = (opts.parts || []).filter((p) => p && p.text).map((p) => String(p.text)).join('\n\n').trim();
  if (!textPrompt) return { ok: false, error: 'Prompt rỗng' };

  const groqModels = ['llama-3.3-70b-versatile', 'llama-3.1-8b-instant'];
  let lastG = 'Groq tạm bận';
  for (const gm of groqModels) {
    const ctrl = new AbortController();
    const tmr = setTimeout(() => ctrl.abort(), 24000);
    try {
      const resp = await fetch('https://api.groq.com/openai/v1/chat/completions', {
        method: 'POST',
        headers: {
          'Authorization': 'Bearer ' + gKey,
          'Content-Type': 'application/json'
        },
        body: JSON.stringify({
          model: gm,
          messages: [{ role: 'user', content: textPrompt.slice(0, 26000) }],
          temperature: opts.temperature !== undefined ? Number(opts.temperature) : 0.25,
          max_tokens: Math.min(8192, Number(opts.maxTokens || 4096))
        }),
        signal: ctrl.signal
      });
      clearTimeout(tmr);
      const raw = await resp.text();
      if (resp.status === 200) {
        const d = JSON.parse(raw);
        const txt = String((((d.choices || [])[0] || {}).message || {}).content || '').trim();
        if (txt) return { ok: true, text: txt, model: 'groq/' + gm, keyIndex: 0, finishReason: 'STOP', groundingLinks: [], triedTotal: 1 };
      }
      lastG = 'Groq HTTP ' + resp.status + ' (' + gm + ')';
    } catch (e) {
      clearTimeout(tmr);
      lastG = 'Groq: ' + String(e && e.message || e).slice(0, 60);
    }
  }
  return { ok: false, error: lastG };
}

async function generateGeminiSmart(opts) {
  const keys = (Array.isArray(opts.extraKeys) && opts.extraKeys.length && !POOL_CACHE.keys.length)
    ? opts.extraKeys
    : POOL_CACHE.keys;
  if (!keys.length) return { ok: false, error: 'Chưa nạp Gemini API Key trên Server.' };

  const taskKind = String(opts.taskKind || 'GENERAL').toUpperCase();
  const maxTokens = Number(opts.maxTokens || 8192);
  const temperature = (opts.temperature !== undefined) ? Number(opts.temperature) : 0.22;
  const jsonMode = Boolean(opts.jsonMode);
  const useGrounding = Boolean(opts.useGrounding);
  const deadlineMs = Date.now() + Number(opts.budgetMs || 48000);

  // V19.9 UNBREAKABLE FREE LADDER: Bo model 404 (gemini-2.5-pro), bo sung gemma-3-12b-it (14.400 RPD!) & gemini-2.0-flash!
  let ladder = (taskKind === 'VISION_OCR')
    ? ['gemini-2.5-flash', 'gemini-2.5-flash-lite', 'gemini-3-flash-preview', 'gemini-2.0-flash']
    : ['gemini-2.5-flash', 'gemini-3-flash-preview', 'gemini-2.5-flash-lite', 'gemma-3-27b-it', 'gemma-3-12b-it', 'gemini-2.0-flash', 'gemini-2.0-flash-lite'];

  if (opts.preferredModel && typeof opts.preferredModel === 'string' && opts.preferredModel !== 'auto') {
    const pm = opts.preferredModel.trim().replace(/^models\//, '');
    if (pm && pm !== 'gemini-2.5-pro') ladder = [pm].concat(ladder.filter((m) => m !== pm));
  }
  if (jsonMode || taskKind === 'VISION_OCR') {
    ladder = ladder.filter((m) => !m.startsWith('gemma-'));
  }

  let triedTotal = 0;
  const modelDiagnostics = [];

  // Helper: goi 1 cap (keyIdx, modelNm) an toan
  const trySingleKeyOnModel = async (kIdx, modelNm, isGemma) => {
    const apiKey = keys[kIdx];
    const isAq = apiKey.startsWith('AQ.');
    const savedEp = KEY_ENDPOINT_MAP.get(kIdx);
    const epModes = (isAq && savedEp)
      ? [savedEp, savedEp === 'vertex' ? 'aistudio' : 'vertex']
      : (isAq ? ['aistudio', 'vertex'] : ['aistudio']);

    const genCfg = {
      temperature: temperature,
      maxOutputTokens: isGemma ? Math.min(8192, maxTokens) : maxTokens
    };
    if (jsonMode && !isGemma) genCfg.responseMimeType = 'application/json';
    if (modelNm === 'gemini-2.5-flash') {
      if (taskKind === 'VISION_OCR' || taskKind === 'FAST') genCfg.thinkingConfig = { thinkingBudget: 0 };
      else if (taskKind === 'CARD_11K') genCfg.thinkingConfig = { thinkingBudget: 1024 };
    }

    const bodyObj = { contents: [{ role: 'user', parts: opts.parts }], generationConfig: genCfg };
    if (useGrounding && !isGemma && taskKind !== 'VISION_OCR') {
      bodyObj.tools = [{ google_search: {} }];
    }

    let lastCode = 0;
    let lastMsg = '';
    for (const epM of epModes) {
      if (epM === 'vertex' && isGemma) continue;
      const remMs = Math.max(5000, Math.min(Number(opts.perCallTimeoutMs || 26000), deadlineMs - Date.now()));
      const ctrl = new AbortController();
      const tmr = setTimeout(() => ctrl.abort(), remMs);
      try {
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
            return { ok: true, text: txt, model: modelNm, keyIndex: kIdx + 1, finishReason: finishReason, groundingLinks: gLinks };
          }
          return { ok: false, code: 204, msg: 'rỗng' };
        }

        lastMsg = rawTxt.slice(0, 140);
        if (code === 429) {
          const isDaily = /per[_\s-]?day|daily|limit:\s*0|RequestsPerDay/i.test(rawTxt);
          COOLDOWN_MAP.set(kIdx + '::' + modelNm, Date.now() + (isDaily ? 3600000 : 65000));
          return { ok: false, code: 429, msg: isDaily ? '429-ngày' : '429-phút' };
        }
        if (code === 400 && /thinking|google_search|tool|responseMimeType/i.test(rawTxt)) {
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
  for (const modelNm of ladder) {
    if (Date.now() > deadlineMs) break;
    const deadUntil = DEAD_MODELS.get(modelNm) || 0;
    if (deadUntil > now0) continue;

    const isGemma = modelNm.startsWith('gemma-');
    const nKeys = keys.length;
    const startOff = (Number.isInteger(opts.preferredKeyIdx) && opts.preferredKeyIdx >= 0)
      ? (opts.preferredKeyIdx % nKeys)
      : (RR_CURSOR++ % nKeys);

    // Uu tien toan bo Key KHONG nam trong cooldown truoc (quet DU 18/18 Key!)
    const freshKeys = [];
    const coolingKeys = [];
    for (let off = 0; off < nKeys; off++) {
      const idx = (startOff + off) % nKeys;
      if (DEAD_KEYS.has(idx)) continue;
      const cd = COOLDOWN_MAP.get(idx + '::' + modelNm) || 0;
      if (cd <= Date.now()) freshKeys.push(idx);
      else coolingKeys.push(idx);
    }
    // Chi thu toi da 3 key dang cooldown neu toan bo 18 key deu dang cooldown (tranh spam vo ich!)
    const candidateKeys = freshKeys.length ? freshKeys : coolingKeys.slice(0, 3);
    const waveSize = (taskKind === 'VISION_OCR') ? 3 : 4;
    let cnt404 = 0, cnt429 = 0, cntOther = 0, lastCodeM = 0;

    for (let w = 0; w < candidateKeys.length; w += waveSize) {
      if (Date.now() > deadlineMs) break;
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
        else if (r.code === 429) cnt429++;
        else cntOther++;
      });
      // Phat hien model bi 404 (2+ key bao 404) -> bo qua ngay lap tuc (0 lang phi 12 luot!)
      if (cnt404 >= 2) {
        DEAD_MODELS.set(modelNm, Date.now() + 1800000);
        break;
      }
    }
    const shortM = modelNm.replace('gemini-', '').replace('-preview', '');
    if (cnt429) modelDiagnostics.push(shortM + ':429×' + cnt429);
    else if (cnt404) modelDiagnostics.push(shortM + ':404');
    else if (cntOther) modelDiagnostics.push(shortM + ':HTTP' + lastCodeM);
  }

  // TANG DU PHONG CUOI CUNG (V19.9): Neu toan bo 18 Key Gemini cham tran ngay 429 -> chuyen tu dong sang Groq Llama 3.3 70B (0d, 0 ton Gemini)!
  if (taskKind !== 'VISION_OCR' && !jsonMode && Date.now() < deadlineMs + 4000) {
    const grq = await callGroqEmergencyFallback(opts);
    if (grq.ok) {
      grq.triedTotal = triedTotal + 1;
      return grq;
    }
    if (POOL_CACHE.groqApiKey) modelDiagnostics.push('groq:' + grq.error);
  }

  return {
    ok: false,
    error: 'Đã quét đủ ' + keys.length + ' Key (' + triedTotal + ' lượt) [' + (modelDiagnostics.slice(0, 5).join(' | ') || 'hết hạn mức tạm thời') + '] — nếu toàn bộ báo 429 là hết hạn mức ngày miễn phí (reset lúc 14:00–15:00 VN).'
  };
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
      preferredModel: body.model,
      preferredKeyIdx: (keyOff + idx * 3) % Math.max(1, POOL_CACHE.keys.length),
      budgetMs: 42000,
      perCallTimeoutMs: 28000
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
  let totalChars = 0, scoreSum = 0, scoreCnt = 0, noTextCnt = 0, usedModel = body.model || 'gemini-2.5-flash';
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
