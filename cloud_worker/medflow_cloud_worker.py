#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
===============================================================================
MEDFLOW STUDIO V16.0 PRO — GITHUB CLOUD WORKER 24/7 (LIVE HEARTBEAT 4S + PLAYLIST/VID/%/MB)
- Chay 100% tren may ao GitHub Actions (KHONG CAN CAI DAT LEN PC HAY DIEN THOAI)
- Tu dong nhan hang doi FIFO tu Google Sheets (Code.gs)
- Tai phu de YouTube/TikTok -> Neu KHONG CO phu de: tu dong cat audio & boc bang
  sieu toc bang Groq Whisper API (whisper-large-v3-turbo, mien phi 0d)
- Tu dong upload file MP4 1080p / Audio M4A / Phu de VTT len Google Drive qua
  Drive v3 Resumable Upload (khong gioi han 50MB, tu chia thu muc YYYY-MM)
- Gui tin hieu Heartbeat + Live CMD truc tiep len Web App medflow-studio.vercel.app
- Tu kich hoat Server AI tao du 11 Khoi Y Khoa + Word/Excel sau moi video
===============================================================================
"""

import base64
import datetime
import glob
import json
import mimetypes
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import traceback
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests

# -----------------------------------------------------------------------------
# CAU HINH MOI TRUONG (DOC TU GITHUB SECRETS — 0 HARDCODE API KEY)
# -----------------------------------------------------------------------------
WORKER_VERSION = "V20.21 PRO"
GAS_CONFIG_URLS = [
    "https://medflow-studio.vercel.app/gas_config.json",
    "https://raw.githubusercontent.com/baigiaidenroi-com/medflow/main/gas_config.json",
]
WORKER_RAW_URL = "https://raw.githubusercontent.com/baigiaidenroi-com/medflow/main/cloud_worker/medflow_cloud_worker.py"
DEFAULT_GAS_URL = "https://script.google.com/macros/s/AKfycbySiCOZQsxX6jgt7T2tc_7iyEX8--1wUPHKCXAEMJngkzff1tfJ_N9-vXBbloVBaUpL/exec"
GAS_URL = (os.environ.get("GAS_EXEC_URL") or "").strip() or DEFAULT_GAS_URL
APP_SECRET = (os.environ.get("APP_SECRET") or "").strip()
GROQ_API_KEY = (os.environ.get("GROQ_API_KEY") or "").strip()
GROQ_WHISPER_MODEL = (os.environ.get("GROQ_WHISPER_MODEL") or "whisper-large-v3-turbo").strip()
YT_COOKIES_B64 = (os.environ.get("YT_COOKIES_B64") or "").strip()
YT_COOKIES_TXT = (os.environ.get("YT_COOKIES_TXT") or "").strip()
IS_GITHUB_ACTIONS = str(os.environ.get("GITHUB_ACTIONS") or "").lower() == "true"
IS_TERMUX = os.path.exists("/data/data/com.termux")
WORKER_MODE = (os.environ.get("WORKER_MODE") or ("CLOUD_ONCE" if IS_GITHUB_ACTIONS else "HOME_DAEMON")).strip().upper()
WORKER_SCOPE = (os.environ.get("WORKER_SCOPE") or "ALL").strip().upper()
IS_HOME_WORKER = (WORKER_MODE == "HOME_DAEMON") or IS_TERMUX or (not IS_GITHUB_ACTIONS)
HOME_POLL_SEC = min(4, max(2, int(os.environ.get("HOME_POLL_SEC") or "3"))) if IS_HOME_WORKER else 5
HOME_PARALLEL_DL = max(1, min(4, int(os.environ.get("HOME_PARALLEL_DL") or ("3" if IS_HOME_WORKER else "2"))))
CLOUD_PARALLEL_DL = max(3, min(4, int(os.environ.get("CLOUD_PARALLEL_DL") or "3")))


def get_ytdlp_cmd() -> List[str]:
    """V16.6 BULLETPROOF: Tu dong tim yt-dlp trong PATH, trong venv cung sys.executable, hoac chay python -m yt_dlp (0 bao gio dinh FileNotFoundError!)."""
    venv_bin = os.path.join(os.path.dirname(os.path.abspath(sys.executable)), "yt-dlp")
    if os.path.isfile(venv_bin) and os.access(venv_bin, os.X_OK):
        return [venv_bin]
    found = shutil.which("yt-dlp")
    if found:
        return [found]
    return [sys.executable, "-m", "yt_dlp"]
MAX_RUNTIME_SEC = int(os.environ.get("CLOUD_MAX_RUNTIME_SEC") or ("86400" if IS_HOME_WORKER else "2700"))
POT_SERVER_URL = (os.environ.get("POT_SERVER_URL") or "http://127.0.0.1:4416").strip()
CLOUD_PACING_SEC = min(0.3, float(os.environ.get("CLOUD_PACING_SEC") or "0.2")) if IS_HOME_WORKER else min(0.4, float(os.environ.get("CLOUD_PACING_SEC") or "0.4"))
CLOUD_WARM_STANDBY_SEC = max(0, min(300, int(os.environ.get("CLOUD_WARM_STANDBY_SEC") or "180"))) if not IS_HOME_WORKER else 0
AI_EXECUTOR = ThreadPoolExecutor(max_workers=6, thread_name_prefix="mf_ai")
UPLOAD_EXECUTOR = ThreadPoolExecutor(max_workers=2, thread_name_prefix="mf_up")
AI_FUTURES: List[Any] = []
AI_FUTURES_LOCK = threading.Lock()
PL_UPDATE_LOCK = threading.Lock()
POT_SERVER_ALIVE = False
HAS_DENO = bool(shutil.which("deno"))
HAS_NODE = bool(shutil.which("node"))
HAS_ARIA2 = bool(shutil.which("aria2c"))
WORKER_INSTANCE_ID = f"w_{'tmx' if IS_TERMUX else ('home' if IS_HOME_WORKER else 'gh')}_{uuid.uuid4().hex[:10]}"
HOME_WORKER_ONLINE_REMOTE = False
START_TIME = time.time()

COOKIE_PATH: Optional[str] = None
COOKIE_STATE = "MISSING"
COOKIE_DETAIL = "Chua nap Secret YT_COOKIES_B64 (tai video cong khai binh thuong; video 18+ can cookie)."

# -----------------------------------------------------------------------------
# TRANG THAI LIVE HEARTBEAT + LIVE CMD BUFFER
# -----------------------------------------------------------------------------
STATE_LOCK = threading.Lock()
ACTIVE_VIDEOS: Dict[str, Dict[str, Any]] = {}


def set_active_video_progress(vkey: str, **kwargs: Any) -> None:
    with STATE_LOCK:
        cur = ACTIVE_VIDEOS.get(vkey) or {}
        cur.update(kwargs)
        cur["updatedAt"] = int(time.time())
        ACTIVE_VIDEOS[vkey] = cur
        HEARTBEAT_STATE["activeVideos"] = list(ACTIVE_VIDEOS.values())[:8]
        HEARTBEAT_STATE["activeCount"] = len(ACTIVE_VIDEOS)


def clear_active_video_progress(vkey: str) -> None:
    with STATE_LOCK:
        ACTIVE_VIDEOS.pop(vkey, None)
        HEARTBEAT_STATE["activeVideos"] = list(ACTIVE_VIDEOS.values())[:8]
        HEARTBEAT_STATE["activeCount"] = len(ACTIVE_VIDEOS)
LIVE_CMD_LINES: List[str] = []
HEARTBEAT_STATE: Dict[str, Any] = {
    "isCloudWorker": True,
    "isHomeWorker": IS_HOME_WORKER,
    "workerRole": "MEDFLOW_CLOUD_WORKER",
    "workerName": (
        f"Android Home Worker {WORKER_VERSION} (IP Viet Nam 24/7)" if IS_TERMUX
        else (f"Home Worker {WORKER_VERSION} (IP Viet Nam 24/7)" if IS_HOME_WORKER
              else f"Cloud Worker {WORKER_VERSION} (GitHub Actions + Groq Whisper)")
    ),
    "ytdlpVersion": "",
    "hasFfmpeg": True,
    "jsRuntime": "node",
    "baseDir": ("Android Termux (IP Viet Nam 24/7)" if IS_TERMUX else ("Home PC (IP Viet Nam 24/7)" if IS_HOME_WORKER else "GitHub Actions Cloud Runner (Ubuntu)")),
    "isBusy": False,
    "isWarmStandby": False,
    "activeQueueUuid": "",
    "activeQueueOwnerUid": "",
    "activePhase": f"Khoi dong Worker {WORKER_VERSION}...",
    "activeStepNum": 1,
    "activePercent": 5,
    "activeEta": "",
    "activeNote": "",
    "activeItemTitle": "",
    "freeDiskGb": 10.0,
    "stream1Count": 0,
    "stream2Count": 0,
    "cookieState": "MISSING",
    "cookieFile": "",
    "cookieDetail": COOKIE_DETAIL,
    "cookieCheckedAt": "",
    "activeVideos": [],
    "workerInstanceId": WORKER_INSTANCE_ID,
}
CANCEL_REQUESTED = False
SYSTEM_PAUSED = False
STOP_HEARTBEAT = False
ACTIVE_SUBPROCS: List[subprocess.Popen] = []


def now_hms() -> str:
    return datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=7))).strftime("%H:%M:%S")


def log_cmd(msg: str) -> None:
    line = f"[{now_hms()}] {str(msg).strip()}"
    print(line, flush=True)
    with STATE_LOCK:
        LIVE_CMD_LINES.append(line[:175])
        if len(LIVE_CMD_LINES) > 85:
            del LIVE_CMD_LINES[:-80]


def set_hb(**kwargs: Any) -> None:
    with STATE_LOCK:
        HEARTBEAT_STATE.update(kwargs)


def get_free_disk_gb() -> float:
    try:
        st = shutil.disk_usage(tempfile.gettempdir())
        return round(st.free / (1024 ** 3), 2)
    except Exception:
        return 0.0


def remaining_runtime_sec() -> float:
    return MAX_RUNTIME_SEC - (time.time() - START_TIME)


# -----------------------------------------------------------------------------
# GOI API GOOGLE APPS SCRIPT (CO RETRY CHONG LOI MANG TAM THOI)
# -----------------------------------------------------------------------------
def sync_central_gas_url(quiet: bool = False) -> bool:
    """V13.0 PRO: Tu dong lay link Apps Script moi nhat tu gas_config.json (Vercel / GitHub) de dong bo 100% voi Admin!"""
    global GAS_URL
    if (os.environ.get("GAS_EXEC_URL") or "").strip():
        return False
    ts = int(time.time())
    for cfg_base in GAS_CONFIG_URLS:
        try:
            r = requests.get(
                f"{cfg_base}?t={ts}",
                headers={"Cache-Control": "no-cache", "Pragma": "no-cache"},
                timeout=12,
            )
            if r.status_code == 200:
                data = r.json()
                u = str((data or {}).get("gasUrl") or "").strip()
                if re.match(r"^https://script\.google\.com/macros/s/[A-Za-z0-9_-]{20,}/exec$", u):
                    changed = (u != GAS_URL)
                    GAS_URL = u
                    if not quiet or changed:
                        m_suf = re.search(r"/s/([A-Za-z0-9_-]+)/exec$", u)
                        suf = ("..." + m_suf.group(1)[-6:] + "/exec") if m_suf else u[-20:]
                        log_cmd(f"[GAS-SYNC] Da dong bo link Apps Script chuan tu Cloud ({suf}) ✓")
                    return changed
        except Exception:
            continue
    return False


def check_remote_worker_update() -> bool:
    """V13.0 PRO: Kiem tra xem tren GitHub co ban Worker moi hon khong -> tu tai & yeu cau restart sach."""
    if not IS_HOME_WORKER:
        return False
    try:
        r = requests.get(
            f"{WORKER_RAW_URL}?t={int(time.time())}",
            headers={"Cache-Control": "no-cache"},
            timeout=15,
        )
        if r.status_code == 200 and len(r.text) > 10000:
            m = re.search(r'^WORKER_VERSION\s*=\s*"([^"]+)"', r.text, re.M)
            remote_ver = m.group(1).strip() if m else ""
            if remote_ver and remote_ver != WORKER_VERSION:
                target_path = os.path.abspath(__file__)
                tmp_path = target_path + ".new"
                with open(tmp_path, "w", encoding="utf-8") as f:
                    f.write(r.text)
                os.replace(tmp_path, target_path)
                log_cmd(f"[AUTO-UPDATE] Phat hien ban moi {remote_ver} (hien tai {WORKER_VERSION}) -> Da tu cap nhat, khoi dong lai sau 6s!")
                return True
    except Exception:
        pass
    return False


def call_gas(payload: Dict[str, Any], timeout: int = 90, retries: int = 3) -> Dict[str, Any]:
    body = dict(payload)
    if APP_SECRET:
        body["appSecret"] = APP_SECRET
    last_err = "Unknown GAS error"
    for att in range(1, retries + 1):
        try:
            r = requests.post(
                GAS_URL,
                data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
                headers={"Content-Type": "text/plain;charset=utf-8"},
                timeout=timeout,
                allow_redirects=True,
            )
            if r.status_code == 200:
                try:
                    return r.json()
                except Exception as je:
                    last_err = f"GAS tra ve non-JSON: {r.text[:160]} ({je})"
            else:
                last_err = f"GAS HTTP {r.status_code}: {r.text[:160]}"
        except Exception as e:
            last_err = f"Loi ket noi GAS lan {att}/{retries}: {e}"
        if att < retries:
            time.sleep(2.5 * att)
    return {"ok": False, "error": last_err}


def send_heartbeat(ack_cancel: bool = False) -> None:
    global CANCEL_REQUESTED, SYSTEM_PAUSED
    with STATE_LOCK:
        payload = dict(HEARTBEAT_STATE)
        payload["liveCmdLines"] = list(LIVE_CMD_LINES[-75:])
        payload["freeDiskGb"] = get_free_disk_gb()
    payload["action"] = "pcWorkerHeartbeat"
    payload["workerRole"] = "MEDFLOW_CLOUD_WORKER"
    payload["workerScope"] = WORKER_SCOPE
    payload["isCloudWorker"] = True
    try:
        if "CLOUD_KEY_POOL" in globals() and CLOUD_KEY_POOL.keys:
            payload["liveKeys"] = CLOUD_KEY_POOL.get_live_snapshot()
    except Exception:
        pass
    payload["isHomeWorker"] = IS_HOME_WORKER
    if ack_cancel:
        payload["ackCancel"] = True
    res = call_gas(payload, timeout=30, retries=1)
    if res.get("ok"):
        if res.get("cancelRequested"):
            CANCEL_REQUESTED = True
            with STATE_LOCK:
                procs_snap = list(ACTIVE_SUBPROCS)
            for proc in procs_snap:
                if proc and proc.poll() is None:
                    try:
                        proc.terminate()
                    except Exception:
                        pass
        if res.get("systemPaused"):
            SYSTEM_PAUSED = True


def heartbeat_loop() -> None:
    while not STOP_HEARTBEAT:
        try:
            send_heartbeat()
        except Exception:
            pass
        for _ in range(4 if IS_HOME_WORKER else 5):
            if STOP_HEARTBEAT:
                break
            time.sleep(1)


# -----------------------------------------------------------------------------
# CHUAN BI COOKIE YOUTUBE (NEU CO TRONG GITHUB SECRETS)
# -----------------------------------------------------------------------------
def check_pot_server_alive() -> bool:
    global POT_SERVER_ALIVE
    if not POT_SERVER_URL:
        POT_SERVER_ALIVE = False
        return False
    try:
        r = requests.get(f"{POT_SERVER_URL.rstrip('/')}/ping", timeout=3)
        POT_SERVER_ALIVE = (r.status_code == 200)
    except Exception:
        POT_SERVER_ALIVE = False
    return POT_SERVER_ALIVE


def report_auto_error(
    error_code: str,
    owner_uid: str,
    target_title_or_url: str,
    detail: str,
    severity: str = "ERROR",
) -> None:
    try:
        call_gas(
            {
                "action": "reportAutoErrorTelemetry",
                "workerRole": "MEDFLOW_CLOUD_WORKER",
                "errorCode": str(error_code or "WORKER_ERR")[:48],
                "severity": str(severity or "ERROR")[:16],
                "sourceLayer": "CLOUD_WORKER",
                "ownerUserId": str(owner_uid or "admin"),
                "targetUrlOrTitle": str(target_title_or_url or "")[:220],
                "detailStack": str(detail or "")[:1200],
            },
            timeout=20,
            retries=1,
        )
    except Exception:
        pass


def fetch_transcript_via_api(vid: str) -> str:
    """Fast caption fallback using youtube-transcript-api (supports cookies & avoids heavy media download)."""
    if not vid or len(vid) != 11:
        return ""
    try:
        from youtube_transcript_api import YouTubeTranscriptApi
        langs = ["vi", "vi-VN", "en", "en-US"]
        segs = None
        if hasattr(YouTubeTranscriptApi, "get_transcript"):
            kwargs: Dict[str, Any] = {"languages": langs}
            if COOKIE_PATH and os.path.isfile(COOKIE_PATH):
                kwargs["cookies"] = COOKIE_PATH
            segs = YouTubeTranscriptApi.get_transcript(vid, **kwargs)
        else:
            api = YouTubeTranscriptApi()
            fetched = api.fetch(vid, languages=langs)
            segs = [{"start": getattr(s, "start", 0), "text": getattr(s, "text", "")} for s in fetched]
        if not segs:
            return ""
        lines: List[str] = []
        for s in segs:
            t = re.sub(r"\s+", " ", str(s.get("text") or "")).strip()
            if t:
                lines.append(f"[{format_ts(float(s.get('start') or 0))}] {t}")
        out = "\n".join(lines).strip()
        if len(out.split()) >= 25:
            log_cmd(f"[TRANSCRIPT-API] Rut thanh cong phu de truc tiep: {len(out)} ky tu ✓")
            return out
    except Exception as e:
        log_cmd(f"[TRANSCRIPT-API] Du phong khong kha dung ({str(e)[:85]})")
    return ""


def prepare_cookies() -> None:
    global COOKIE_PATH, COOKIE_STATE, COOKIE_DETAIL, GROQ_API_KEY, HOME_WORKER_ONLINE_REMOTE
    raw_txt = ""
    ck_source = ""

    # UU TIEN 1 (V9.8.4 ZERO-CONFIG): Tu dong keo CA Cookie + GROQ_API_KEY tu Apps Script Server Vault!
    try:
        res_ck = call_gas({"action": "fetchWorkerYoutubeCookie", "workerRole": "MEDFLOW_CLOUD_WORKER"}, timeout=35, retries=2)
        if res_ck.get("ok"):
            HOME_WORKER_ONLINE_REMOTE = bool(res_ck.get("homeWorkerOnline"))
            srv_groq = str(res_ck.get("groqApiKey") or "").strip()
            if srv_groq and not GROQ_API_KEY:
                GROQ_API_KEY = srv_groq
                log_cmd("[HE THONG] Da tu dong dong bo GROQ_API_KEY tu May Chu Apps Script ✓")
            if res_ck.get("hasCookie") and res_ck.get("cookiesB64"):
                raw_txt = base64.b64decode(res_ck["cookiesB64"]).decode("utf-8", errors="ignore")
                ck_source = f"Web App Cookie Vault ({res_ck.get('updatedAt', '')[:16]})"
    except Exception as e:
        log_cmd(f"[WARNING] Chua keo duoc Cookie/Groq tu Apps Script Vault: {e}")

    # UU TIEN 2 (DU PHONG): Lay tu GitHub Secrets neu chua nap qua Web App
    if not raw_txt:
        if YT_COOKIES_B64:
            try:
                raw_txt = base64.b64decode(YT_COOKIES_B64).decode("utf-8", errors="ignore")
                ck_source = "GitHub Secret (YT_COOKIES_B64)"
            except Exception as e:
                log_cmd(f"[WARNING] Khong giai ma duoc YT_COOKIES_B64: {e}")
        elif YT_COOKIES_TXT:
            raw_txt = YT_COOKIES_TXT
            ck_source = "GitHub Secret (YT_COOKIES_TXT)"

    if raw_txt and ("youtube.com" in raw_txt or "Netscape" in raw_txt) and len(raw_txt.strip()) > 60:
        cpath = os.path.join(tempfile.gettempdir(), "mf_yt_cookies.txt")
        with open(cpath, "w", encoding="utf-8") as f:
            f.write(raw_txt.strip() + "\n")
        COOKIE_PATH = cpath
        COOKIE_STATE = "READY"
        COOKIE_DETAIL = f"Da nap YouTube Cookies tu {ck_source} (ho tro 18+ & chong chan bot)."
        set_hb(cookieState=COOKIE_STATE, cookieFile=ck_source, cookieDetail=COOKIE_DETAIL, cookieCheckedAt=now_hms())
        log_cmd(f"[HE THONG] Da nap thanh cong YouTube Cookies tu {ck_source}!")
    else:
        COOKIE_PATH = None
        COOKIE_STATE = "MISSING"
        COOKIE_DETAIL = "Chua co Cookie YouTube! Admin mo Web App -> bam nut Cap Nhat Cookie 1-Click de nap ngay."
        set_hb(cookieState=COOKIE_STATE, cookieFile="", cookieDetail=COOKIE_DETAIL, cookieCheckedAt=now_hms())


def get_ytdlp_version() -> str:
    try:
        out = subprocess.check_output(get_ytdlp_cmd() + ["--version"], text=True, timeout=15).strip()
        return out
    except Exception:
        return "unknown"


# -----------------------------------------------------------------------------
# LAM SACH PHU DE VTT / SRT (KHU TRUNG LAP KARAOKE + GIU MOC [MM:SS])
# -----------------------------------------------------------------------------
def format_ts(sec: float) -> str:
    s = max(0, int(sec))
    h = s // 3600
    m = (s % 3600) // 60
    r = s % 60
    if h > 0:
        return f"{h:02d}:{m:02d}:{r:02d}"
    return f"{m:02d}:{r:02d}"


def clean_vtt_to_transcript(raw_text: str) -> str:
    lines = str(raw_text or "").splitlines()
    out: List[str] = []
    last = ""
    cur_ts = ""
    ts_re = re.compile(r"(\d{2}:\d{2}:\d{2})[.,]\d+\s*-->")
    for raw_ln in lines:
        ln = raw_ln.strip()
        if not ln or re.match(r"^(WEBVTT|Kind:|Language:|Style:|NOTE)", ln, re.I):
            continue
        m = ts_re.search(ln)
        if m:
            t_str = m.group(1)
            cur_ts = t_str[3:] if t_str.startswith("00:") else t_str
            continue
        clean = re.sub(r"<[^>]+>", "", ln)
        clean = re.sub(r"&nbsp;", " ", clean)
        clean = re.sub(r"\s+", " ", clean).strip()
        if not clean or clean.isdigit():
            continue
        if clean == last or (last and clean in last):
            continue
        if last and last in clean and out:
            out[-1] = (f"[{cur_ts}] " if cur_ts else "") + clean
            last = clean
            continue
        out.append((f"[{cur_ts}] " if cur_ts else "") + clean)
        last = clean
    return "\n".join(out).strip()


def pick_best_subtitle_file(work_dir: str) -> Optional[str]:
    files = glob.glob(os.path.join(work_dir, "*.vtt")) + glob.glob(os.path.join(work_dir, "*.srt"))
    if not files:
        return None
    # Uu tien phu de tieng Viet (.vi.) roi den tieng Anh (.en.)
    def rank(p: str) -> Tuple[int, int]:
        low = os.path.basename(p).lower()
        if ".vi." in low or ".vi-" in low:
            return (0, -os.path.getsize(p))
        if ".en." in low or ".en-" in low:
            return (1, -os.path.getsize(p))
        return (2, -os.path.getsize(p))

    files.sort(key=rank)
    return files[0]


# -----------------------------------------------------------------------------
# BOC BANG WHISPER SIEU TOC BANG GROQ API (0D — CHIA DOAN 18 PHUT CHONG VUOT 25MB)
# -----------------------------------------------------------------------------
GROQ_STT_COOLDOWN_UNTIL: float = 0.0


def transcribe_audio_with_groq(media_path: str, work_dir: str, title: str, track_vkey: str = "") -> str:
    global GROQ_STT_COOLDOWN_UNTIL
    if not GROQ_API_KEY:
        log_cmd("[WHISPER] Chua cai Secret GROQ_API_KEY -> Chuyen thang sang 18-Key Gemini Audio STT!")
        return ""
    if time.time() < GROQ_STT_COOLDOWN_UNTIL:
        rem_cd = max(1, int(GROQ_STT_COOLDOWN_UNTIL - time.time()))
        log_cmd(f"[WHISPER FAST-SKIP] Groq dang nghi 429 (con {rem_cd}s) -> Nhay NGAY sang 18-Key Gemini STT (0s cho)!")
        return ""

    seg_dir = os.path.join(work_dir, "whisper_segs")
    os.makedirs(seg_dir, exist_ok=True)
    seg_pattern = os.path.join(seg_dir, "seg_%03d.mp3")
    seg_sec = 1080  # 18 phut (~4.3 MB o 32kbps mono 16kHz -> luon duoi gioi han 25MB cua Groq!)

    if track_vkey:
        set_active_video_progress(track_vkey, phase="🎙️ Đang tách & bóc băng (Groq Whisper)...", pct=55)
    log_cmd(f"[WHISPER] Dang tach & nen am thanh 16kHz mono cho: {title[:45]}...")
    cmd_ff = [
        "ffmpeg", "-y", "-i", media_path,
        "-vn", "-ac", "1", "-ar", "16000", "-b:a", "32k",
        "-f", "segment", "-segment_time", str(seg_sec),
        "-reset_timestamps", "1",
        seg_pattern,
    ]
    r_ff = subprocess.run(cmd_ff, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if r_ff.returncode != 0:
        log_cmd(f"[ERROR] ffmpeg tach am thanh loi: {r_ff.stderr[-180:]}")
        return ""

    segs = sorted(glob.glob(os.path.join(seg_dir, "seg_*.mp3")))
    if not segs:
        log_cmd("[ERROR] Khong tao duoc doan audio MP3 nao de boc bang.")
        return ""

    log_cmd(f"[WHISPER] Bat dau boc bang {len(segs)} doan qua Groq ({GROQ_WHISPER_MODEL})...")
    all_lines: List[str] = []

    for idx, spath in enumerate(segs):
        if CANCEL_REQUESTED or SYSTEM_PAUSED or time.time() < GROQ_STT_COOLDOWN_UNTIL:
            return ""
        offset_s = idx * seg_sec
        size_mb = os.path.getsize(spath) / (1024 * 1024)
        log_cmd(f"[WHISPER] Dang boc doan {idx + 1}/{len(segs)} ({size_mb:.1f} MB)...")
        set_hb(activePhase=f"Bước 3/5: Groq Whisper đoạn {idx + 1}/{len(segs)}", activeStepNum=3)

        ok_seg = False
        for att in range(1, 3):
            try:
                with open(spath, "rb") as af:
                    resp = requests.post(
                        "https://api.groq.com/openai/v1/audio/transcriptions",
                        headers={"Authorization": f"Bearer {GROQ_API_KEY}"},
                        files={"file": (os.path.basename(spath), af, "audio/mpeg")},
                        data={
                            "model": GROQ_WHISPER_MODEL,
                            "response_format": "verbose_json",
                            "temperature": "0",
                        },
                        timeout=75,
                    )
                if resp.status_code == 200:
                    data = resp.json()
                    segments = data.get("segments") or []
                    if segments:
                        for sg in segments:
                            txt = str(sg.get("text") or "").strip()
                            if txt:
                                st_s = offset_s + float(sg.get("start") or 0)
                                all_lines.append(f"[{format_ts(st_s)}] {txt}")
                    else:
                        plain = str(data.get("text") or "").strip()
                        if plain:
                            all_lines.append(f"[{format_ts(offset_s)}] {plain}")
                    ok_seg = True
                    break
                elif resp.status_code == 429:
                    # V20.21 TURBO FAIL-FAST: Khong bao gio ngu 4 phut cho Groq 429 -> Khoa Groq toan cuc & nhay NGAY sang 18-Key Gemini Audio STT!
                    try:
                        ra_s = int(float(resp.headers.get("retry-after", "60")))
                    except Exception:
                        ra_s = 60
                    cd_sec = min(240, max(55, ra_s + 5))
                    GROQ_STT_COOLDOWN_UNTIL = time.time() + cd_sec
                    log_cmd(f"[WHISPER 429 FAIL-FAST] Groq cham tran (tam nghi {cd_sec}s) -> Chuyen NGAY sang 18-Key Gemini STT (0s cho)!")
                    return ""
                else:
                    log_cmd(f"[ERROR] Groq HTTP {resp.status_code}: {resp.text[:140]}")
                    time.sleep(2)
            except Exception as e:
                log_cmd(f"[ERROR] Loi goi Groq lan {att}: {e}")
                time.sleep(2)
        if not ok_seg:
            log_cmd(f"[WARNING] Bo qua doan Whisper {idx + 1}/{len(segs)} -> Chuyen sang Gemini STT.")
            return ""

    transcript = "\n".join(all_lines).strip()
    log_cmd(f"[WHISPER] Hoan tat boc bang Groq: {len(transcript)} ky tu ({len(transcript.split())} tu)!")
    return transcript


def transcribe_audio_with_gemini_pool(media_path: str, work_dir: str, title: str, track_vkey: str = "") -> Tuple[str, bool, str]:
    """V19.8 TIER-3 FALLBACK: Boc bang truc tiep bang 18 Gemini API Key (audio/mp3 24kbps mono 10p/doan) khi YouTube chan sub va Groq 429/thieu key!"""
    if not media_path or not os.path.isfile(media_path):
        return ("", False, "Khong co file audio tren dia")
    if not CLOUD_KEY_POOL.ensure_loaded():
        return ("", False, "Chua nap duoc 18 Gemini Key")

    seg_dir = os.path.join(work_dir, "gemini_audio_segs")
    os.makedirs(seg_dir, exist_ok=True)
    seg_pattern = os.path.join(seg_dir, "gseg_%03d.mp3")
    seg_sec = 600  # 10 phut @ 24kbps mono 16kHz -> ~1.8 MB/doan, an toan 100% inlineData Gemini!

    cmd_ff = [
        "ffmpeg", "-y", "-i", media_path,
        "-vn", "-ac", "1", "-ar", "16000", "-b:a", "24k",
        "-f", "segment", "-segment_time", str(seg_sec),
        "-reset_timestamps", "1",
        seg_pattern,
    ]
    r_ff = subprocess.run(cmd_ff, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if r_ff.returncode != 0:
        return ("", False, f"ffmpeg loi nen audio: {r_ff.stderr[-90:]}")

    segs = sorted(glob.glob(os.path.join(seg_dir, "gseg_*.mp3")))
    if not segs:
        return ("", False, "Khong tach duoc doan MP3")

    log_cmd(f"[GEMINI-STT V19.8] Du phong boc bang {len(segs)} doan (10p/doan) bang 18 Gemini API Key cho '{title[:40]}'...")
    all_parts: List[str] = []
    any_ok = False
    last_err = ""

    for idx, spath in enumerate(segs[:14]):
        if CANCEL_REQUESTED or SYSTEM_PAUSED:
            break
        offset_s = idx * seg_sec
        set_hb(activePhase=f"Bước 3/5: Gemini 18-Key bóc băng đoạn {idx + 1}/{len(segs)}", activeStepNum=3)
        if track_vkey:
            set_active_video_progress(track_vkey, phase=f"🎙️ Đang bóc băng 18-Key Gemini ({idx + 1}/{len(segs)})...", pct=min(85, 60 + idx * 8))
        try:
            raw_b = Path(spath).read_bytes()
            if len(raw_b) < 2000:
                continue
            b64_aud = base64.b64encode(raw_b).decode("ascii")
            prompt_stt = (
                "Chép chính xác, đầy đủ toàn bộ lời giảng Y khoa tiếng Việt (giữ nguyên tên thuốc, liều mg/kg, thuật ngữ y khoa tiếng Anh) từ đoạn âm thanh này. "
                "KHÔNG tóm tắt, KHÔNG bình luận. Nếu hoàn toàn không có giọng nói người, chỉ trả về đúng chuỗi: [NO_SPEECH]"
            )
            ok_g, txt_g, mod_g, k_g = CLOUD_KEY_POOL.generate(
                [
                    {"text": prompt_stt},
                    {"inlineData": {"mimeType": "audio/mp3", "data": b64_aud}},
                ],
                task_kind="AUDIO_STT",
                max_tokens=8192,
                temperature=0.0,
                timeout_sec=110,
                task_label=f"Audio STT {idx + 1}/{len(segs)}: {title[:16]}",
            )
            if ok_g and txt_g:
                any_ok = True
                clean_g = txt_g.strip()
                if "[NO_SPEECH]" not in clean_g.upper():
                    all_parts.append(f"[{format_ts(offset_s)}] {clean_g}")
                log_cmd(f"[GEMINI-STT] Xong doan {idx + 1}/{len(segs)} ({len(clean_g)} ky tu • {mod_g} Key #{k_g}) ✓")
            else:
                last_err = str(txt_g or "Gemini STT loi")[:90]
                log_cmd(f"[GEMINI-STT WARN] Doan {idx + 1}/{len(segs)}: {last_err}")
        except Exception as e_gs:
            last_err = str(e_gs)[:90]
            log_cmd(f"[GEMINI-STT EXC] Doan {idx + 1}/{len(segs)}: {last_err}")

    joined = "\n\n".join(all_parts).strip()
    log_cmd(f"[GEMINI-STT XONG] Tong {len(joined)} ky tu ({len(joined.split())} tu) ✓")
    return (joined, any_ok, last_err)


def extract_tiktok_visual_text_with_gemini(mp4_path: str, title: str, track_vkey: str = "") -> Tuple[str, bool, str]:
    """V20.21 PRO: Doc truc tiep chu/slide/so do Y khoa trong clip TikTok im lang hoac chi co nhac nen (<= 14MB) bang 18-Key Gemini Multimodal!"""
    if not mp4_path or not os.path.isfile(mp4_path):
        return ("", False, "Khong co file MP4")
    if not mp4_path.lower().endswith(".mp4"):
        return ("", False, "Khong phai MP4")
    fsize = os.path.getsize(mp4_path)
    if fsize < 4096 or fsize > 14 * 1024 * 1024:
        return ("", False, f"Kich thuoc video {fsize // 1048576}MB vuot muc doc nhanh")
    if not CLOUD_KEY_POOL.ensure_loaded():
        return ("", False, "Chua nap duoc 18 Gemini Key")

    if track_vkey:
        set_active_video_progress(track_vkey, phase="👁️ Đang đọc chữ & slide trên video TikTok (18-Key AI)...", pct=78)
    log_cmd(f"[TIKTOK SLIDE-OCR] Video it/khong loi thoai -> Doc truc tiep chu/slide tu MP4 ({fsize / 1048576:.1f} MB) cho '{title[:40]}'...")
    try:
        b64_vid = base64.b64encode(Path(mp4_path).read_bytes()).decode("ascii")
        vis_vid_prompt = (
            f'Video TikTok Y khoa có tiêu đề: "{title}". '
            "Video này có thể dùng chữ chạy trên màn hình, slide tóm tắt bài báo (Lancet/NEJM/BYT), bảng liều thuốc hoặc kèm giọng nói ngắn. "
            "Hãy ĐỌC & CHÉP ĐẦY ĐỦ 100% toàn bộ chữ xuất hiện trên các khung hình/slide VÀ mọi lời thoại (nếu có) thành văn bản tiếng Việt có dấu mạch lạc, giữ nguyên mọi tên thuốc, liều mg/kg, ngưỡng cut-off và thuật ngữ y khoa. "
            "Nếu video hoàn toàn không có chữ y khoa lẫn lời thoại, chỉ trả về: [NO_CONTENT]"
        )
        ok_v, txt_v, mod_v, k_v = CLOUD_KEY_POOL.generate(
            [
                {"text": vis_vid_prompt},
                {"inlineData": {"mimeType": "video/mp4", "data": b64_vid}},
            ],
            task_kind="AUDIO_STT",
            max_tokens=8192,
            temperature=0.0,
            timeout_sec=95,
            max_wall_sec=65.0,
            task_label=f"TikTok Slide: {title[:16]}",
        )
        if ok_v and txt_v:
            clean_v = txt_v.strip()
            if "[NO_CONTENT]" in clean_v.upper():
                return ("", True, "")
            log_cmd(f"[TIKTOK SLIDE-OCR OK] Doc duoc {len(clean_v)} ky tu ({len(clean_v.split())} tu • {mod_v} Key #{k_v}) ✓")
            return (clean_v, True, "")
        return ("", False, str(txt_v or "Gemini Video OCR loi")[:90])
    except Exception as e_vo:
        return ("", False, str(e_vo)[:90])


# -----------------------------------------------------------------------------
# UPLOAD FILE MP4 / M4A / VTT LEN GOOGLE DRIVE (RESUMABLE UPLOAD — 0 GIOI HAN 50MB)
# -----------------------------------------------------------------------------
def sanitize_filename(name: str, max_len: int = 80) -> str:
    s = re.sub(r'[\\/:*?"<>|\r\n]+', " ", str(name or "MedFlow_Media")).strip()
    s = re.sub(r"\s+", " ", s)
    return (s[:max_len].strip() or "MedFlow_Media")


def upload_file_to_drive_resumable(
    local_path: str,
    drive_file_name: str,
    source_type: str,
    channel_name: str,
    media_kind: str,
    owner_uid: str = "admin",
    track_vkey: str = "",
) -> str:
    if not local_path or not os.path.isfile(local_path):
        return ""
    file_size = os.path.getsize(local_path)
    if file_size <= 0:
        return ""
    mime = mimetypes.guess_type(local_path)[0] or (
        "video/mp4" if media_kind == "VIDEO" else ("audio/mp4" if media_kind == "AUDIO" else "text/plain")
    )

    log_cmd(f"[DRIVE] Khoi tao phien upload {media_kind} ({file_size / (1024*1024):.1f} MB): {drive_file_name}")
    init_res = call_gas(
        {
            "action": "createDriveResumableUploadSession",
            "fileName": drive_file_name,
            "fileSize": file_size,
            "mimeType": mime,
            "sourceType": source_type,
            "channelName": channel_name,
            "mediaKind": media_kind,
            "ownerUserId": owner_uid,
            "workerRole": "MEDFLOW_WORKER",
        },
        timeout=60,
        retries=3,
    )
    if not init_res.get("ok"):
        log_cmd(f"[ERROR] Khong tao duoc phien Drive Upload: {init_res.get('error')}")
        return ""
    if init_res.get("alreadyExists") and init_res.get("fileUrl"):
        log_cmd(f"[DRIVE] File da ton tai tren Drive -> dung lai link cu ✓")
        return str(init_res.get("fileUrl"))

    upload_url = str(init_res.get("uploadUrl") or "").strip()
    if not upload_url:
        return ""

    chunk_size = 16 * 1024 * 1024  # 16 MB moi chunk (tang gap doi toc do up Drive)
    sent = 0
    file_id = ""

    with open(local_path, "rb") as f:
        while sent < file_size:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            end_byte = sent + len(chunk) - 1
            headers = {
                "Content-Length": str(len(chunk)),
                "Content-Range": f"bytes {sent}-{end_byte}/{file_size}",
                "Content-Type": mime,
            }
            ok_chunk = False
            for att in range(1, 4):
                try:
                    resp = requests.put(upload_url, data=chunk, headers=headers, timeout=180)
                    if resp.status_code in (200, 201):
                        try:
                            j = resp.json()
                            file_id = str(j.get("id") or "")
                        except Exception:
                            pass
                        ok_chunk = True
                        break
                    elif resp.status_code == 308:
                        ok_chunk = True
                        break
                    else:
                        log_cmd(f"[DRIVE] Chunk HTTP {resp.status_code} lan {att}/3: {resp.text[:120]}")
                        time.sleep(3 * att)
                except Exception as e:
                    log_cmd(f"[DRIVE] Loi mang chunk lan {att}/3: {e}")
                    time.sleep(3 * att)
            if not ok_chunk:
                log_cmd("[ERROR] Upload Drive that bai giua chung!")
                return ""
            sent += len(chunk)
            pct = int((sent / file_size) * 100)
            if file_size > chunk_size:
                log_cmd(f"[DRIVE] Da up {media_kind}: {pct}% ({sent / (1024*1024):.1f}/{file_size / (1024*1024):.1f} MB)")
            if track_vkey:
                set_active_video_progress(
                    track_vkey,
                    phase=f"Up Drive ({media_kind})",
                    pct=int(min(100, round(sent * 100 / max(1, file_size)))),
                    downloadedMb=round(sent / (1024 * 1024), 1),
                    totalMb=round(file_size / (1024 * 1024), 1),
                    speed="Google Drive",
                    eta="",
                )

    if file_id:
        url = f"https://drive.google.com/file/d/{file_id}/view"
        log_cmd(f"[DRIVE] Upload {media_kind} THANH CONG 100% ✓")
        return url
    return str(init_res.get("folderUrl") or "")


# -----------------------------------------------------------------------------
# CHAY YT-DLP CO STREAM LIVE CMD + TU DONG FALLBACK CLIENT CHONG BOT
# -----------------------------------------------------------------------------
def base_ytdlp_flags(client_profile: str = "default", use_cookie: bool = True) -> List[str]:
    is_fallback = client_profile != "default"
    flags = get_ytdlp_cmd() + [
        "--no-warnings",
        "--ignore-errors",
        "--geo-bypass",
        "--concurrent-fragments", "1" if is_fallback else ("8" if IS_HOME_WORKER else "4"),
        "--http-chunk-size", "10M",
        "--buffer-size", "32K",
        "--retries", "3",
        "--fragment-retries", "4",
        "--socket-timeout", "30",
    ]
    if IS_HOME_WORKER and HAS_ARIA2 and not is_fallback:
        flags += ["--downloader", "aria2c", "--downloader-args", "aria2c:-x 8 -s 8 -k 1M --summary-interval=2"]
    if is_fallback:
        flags += ["--force-ipv4"]
    if not IS_HOME_WORKER:
        flags += ["--sleep-requests", "1.2"]
    if HAS_DENO:
        flags += ["--js-runtimes", "deno", "--remote-components", "ejs:github"]
    elif HAS_NODE:
        flags += ["--js-runtimes", "node", "--remote-components", "ejs:github"]
    if POT_SERVER_ALIVE and POT_SERVER_URL:
        flags += ["--extractor-args", f"youtubepot-bgutilhttp:base_url={POT_SERVER_URL}"]

    allow_cookie = use_cookie and (client_profile not in ("fallback_android_vr", "fallback_ios", "fallback_nocookie"))
    has_ck = allow_cookie and bool(COOKIE_PATH and os.path.isfile(COOKIE_PATH))
    if has_ck:
        flags += ["--cookies", str(COOKIE_PATH)]
    if client_profile == "default":
        if has_ck:
            flags += ["--extractor-args", "youtube:player_client=mweb,web,tv"]
        else:
            flags += ["--extractor-args", "youtube:player_client=android_vr,mweb,web"]
    elif client_profile == "fallback_android_vr":
        flags += ["--extractor-args", "youtube:player_client=android_vr"]
    elif client_profile == "fallback_ios":
        flags += ["--extractor-args", "youtube:player_client=ios,web_safari"]
    elif client_profile == "fallback_age_cookie":
        flags += ["--extractor-args", "youtube:player_client=web_creator,tv,web,mweb"]
    elif client_profile == "fallback_tv":
        flags += ["--extractor-args", "youtube:player_client=tv,web_embedded"]
    elif client_profile == "fallback_mobile":
        flags += ["--extractor-args", "youtube:player_client=android_vr,ios,web_safari"]
    elif client_profile == "fallback_nocookie":
        flags += ["--extractor-args", "youtube:player_client=android_vr,tv_embedded,web"]
    return flags


def is_members_only_youtube_error(err_msg: str) -> bool:
    low = str(err_msg or "").lower()
    member_markers = [
        "members-only",
        "members only",
        "join this channel to get access",
        "available to this channel's members",
        "chi danh cho hoi vien",
    ]
    return any(m in low for m in member_markers)


def is_permanent_dead_youtube_error(err_msg: str) -> bool:
    if is_members_only_youtube_error(err_msg):
        return False
    low = str(err_msg or "").lower()
    dead_markers = [
        "this video is not available",
        "video unavailable",
        "private video",
        "this video is private",
        "video has been removed",
        "removed by the uploader",
        "account associated with this video has been terminated",
        "copyright claim",
    ]
    return any(m in low for m in dead_markers)


def _extract_yt_playlist_http_fallback(url: str) -> Tuple[str, str, List[Dict[str, Any]]]:
    """V16.7 TIER 3 & 4: Quet truc tiep HTML ytInitialData + RSS feed YouTube (~1s, 0 can yt-dlp, 0 bi chan cookie!)."""
    m_pid = re.search(r"[?&]list=([A-Za-z0-9_-]{10,})", url)
    if not m_pid:
        return ("", "YouTube", [])
    pid = m_pid.group(1)
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
        "Accept-Language": "vi-VN,vi;q=0.9,en;q=0.8",
    }
    # Tier 3: YouTube Playlist HTML -> ytInitialData -> playlistVideoRenderer
    try:
        r = requests.get(f"https://www.youtube.com/playlist?list={pid}", headers=headers, timeout=20)
        if r.status_code == 200 and r.text:
            html_s = r.text
            pl_title = ""
            m_og = re.search(r'<meta\s+property="og:title"\s+content="([^"]{1,200})"', html_s, re.I)
            if m_og:
                pl_title = m_og.group(1).strip()
            out_items: List[Dict[str, Any]] = []
            seen_ids = set()
            m_init = re.search(r"var\s+ytInitialData\s*=\s*(\{.*?\});\s*</script>", html_s, re.S)
            if not m_init:
                m_init = re.search(r"ytInitialData\"\s*\]\s*=\s*(\{.*?\});", html_s, re.S)
            if m_init:
                try:
                    jdata = json.loads(m_init.group(1))
                    if not pl_title:
                        pl_title = str(
                            (((jdata.get("metadata") or {}).get("playlistMetadataRenderer") or {}).get("title"))
                            or ""
                        ).strip()

                    def _walk_pl(node: Any) -> None:
                        if isinstance(node, dict):
                            pvr = node.get("playlistVideoRenderer")
                            if isinstance(pvr, dict):
                                vid = str(pvr.get("videoId") or "").strip()
                                if vid and len(vid) == 11 and vid not in seen_ids:
                                    t_obj = pvr.get("title") or {}
                                    t_txt = str(t_obj.get("simpleText") or "").strip()
                                    if not t_txt and isinstance(t_obj.get("runs"), list):
                                        t_txt = "".join(str(x.get("text") or "") for x in t_obj["runs"] if isinstance(x, dict)).strip()
                                    if t_txt not in ("[Private video]", "[Deleted video]"):
                                        seen_ids.add(vid)
                                        ch_obj = pvr.get("shortBylineText") or {}
                                        ch_txt = ""
                                        if isinstance(ch_obj.get("runs"), list) and ch_obj["runs"]:
                                            ch_txt = str(ch_obj["runs"][0].get("text") or "").strip()
                                        dur_s = 0
                                        try:
                                            dur_s = int(pvr.get("lengthSeconds") or 0)
                                        except Exception:
                                            dur_s = 0
                                        out_items.append({
                                            "id": vid,
                                            "url": f"https://www.youtube.com/watch?v={vid}",
                                            "title": t_txt or f"Video {vid}",
                                            "duration": dur_s,
                                            "channel": ch_txt or "YouTube",
                                        })
                                return
                            for v in node.values():
                                _walk_pl(v)
                        elif isinstance(node, list):
                            for v in node:
                                _walk_pl(v)

                    _walk_pl(jdata)
                except Exception:
                    pass
            if out_items:
                log_cmd(f"[PLAYLIST-HTML] Quet thanh cong {len(out_items)} video tu ytInitialData ('{pl_title[:45]}') ✓")
                return (pl_title or url, "YouTube", out_items)
    except Exception as e_ht:
        log_cmd(f"[PLAYLIST-HTML WARN] {str(e_ht)[:80]}")

    # Tier 4: YouTube Public RSS Feed (luon song 99.9%)
    try:
        r_rss = requests.get(f"https://www.youtube.com/feeds/videos.xml?playlist_id={pid}", headers=headers, timeout=15)
        if r_rss.status_code == 200 and r_rss.text:
            xml_s = r_rss.text
            m_pt = re.search(r"<title>([^<]{1,200})</title>", xml_s)
            pl_t = m_pt.group(1).strip() if m_pt else ""
            entries_rss: List[Dict[str, Any]] = []
            for m_ent in re.finditer(r"<entry>(.*?)</entry>", xml_s, re.S):
                blk = m_ent.group(1)
                m_vid = re.search(r"<yt:videoId>([A-Za-z0-9_-]{11})</yt:videoId>", blk)
                if not m_vid:
                    continue
                vid = m_vid.group(1)
                m_vt = re.search(r"<title>([^<]+)</title>", blk)
                m_au = re.search(r"<name>([^<]+)</name>", blk)
                vt = (m_vt.group(1).strip() if m_vt else f"Video {vid}")
                vt = vt.replace("&amp;", "&").replace("&quot;", '"').replace("&#39;", "'").replace("&lt;", "<").replace("&gt;", ">")
                entries_rss.append({
                    "id": vid,
                    "url": f"https://www.youtube.com/watch?v={vid}",
                    "title": vt,
                    "duration": 0,
                    "channel": (m_au.group(1).strip() if m_au else "YouTube"),
                })
            if entries_rss:
                log_cmd(f"[PLAYLIST-RSS] Quet thanh cong {len(entries_rss)} video tu RSS feed ('{pl_t[:45]}') ✓")
                return (pl_t or url, "YouTube", entries_rss)
    except Exception as e_rss:
        log_cmd(f"[PLAYLIST-RSS WARN] {str(e_rss)[:80]}")

    return ("", "YouTube", [])




# -----------------------------------------------------------------------------
# V20.20 PRO: DONG CO TIKTOK 3 TANG CHUYEN BIET (0 LOI /@ • 0 CHAN IP CLOUD!)
# -----------------------------------------------------------------------------
def is_tiktok_url(url: str) -> bool:
    return bool(re.search(r"(?:^|//|\.)tiktok\.com\b", str(url or ""), re.I))


def is_tiktok_single_video_url(url: str) -> bool:
    return bool(re.search(r"tiktok\.com/(?:@[^/?#]+/(?:video|photo)/\d+|v/\d+|t/[A-Za-z0-9]+)", str(url or ""), re.I))


def resolve_tiktok_short_url(url: str) -> str:
    u = str(url or "").strip()
    if not is_tiktok_url(u):
        return u
    if re.search(r"(?:vt|vm)\.tiktok\.com|/t/[A-Za-z0-9]+", u, re.I):
        try:
            r = requests.get(
                u,
                headers={"User-Agent": "Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Mobile Safari/537.36"},
                allow_redirects=True,
                timeout=14,
                stream=True,
            )
            final_u = str(r.url or "").strip()
            r.close()
            if final_u and is_tiktok_url(final_u):
                return final_u.split("?")[0]
        except Exception as e_r:
            log_cmd(f"[TIKTOK REDIRECT WARN] {str(e_r)[:80]}")
    return u


def _tikwm_fetch_single_meta(url: str) -> Optional[Dict[str, Any]]:
    try:
        r = requests.get(
            "https://www.tikwm.com/api/",
            params={"url": url, "hd": "1"},
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"},
            timeout=18,
        )
        if r.status_code == 200:
            j = r.json()
            if isinstance(j, dict) and j.get("code") == 0 and isinstance(j.get("data"), dict):
                return j["data"]
    except Exception as e_tw:
        log_cmd(f"[TIKWM SINGLE WARN] {str(e_tw)[:80]}")
    return None


def _tikwm_fetch_user_posts(handle: str, limit: int = 30) -> List[Dict[str, Any]]:
    clean_h = str(handle or "").lstrip("@").strip()
    if not clean_h:
        return []
    out: List[Dict[str, Any]] = []
    try:
        r = requests.get(
            "https://www.tikwm.com/api/user/posts",
            params={"unique_id": clean_h, "count": str(min(33, max(10, limit)))},
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"},
            timeout=22,
        )
        if r.status_code == 200:
            j = r.json()
            vids = (((j.get("data") or {}).get("videos")) if isinstance(j, dict) else None) or []
            for idx, v in enumerate(vids[:limit]):
                if not isinstance(v, dict):
                    continue
                vid = str(v.get("video_id") or v.get("id") or "").strip()
                if not vid:
                    continue
                auth = v.get("author") if isinstance(v.get("author"), dict) else {}
                u_id = str(auth.get("unique_id") or clean_h).strip()
                vtitle = str(v.get("title") or f"TikTok @{u_id} #{idx + 1}").strip().replace("\n", " ")[:150]
                out.append({
                    "id": vid,
                    "url": f"https://www.tiktok.com/@{u_id}/video/{vid}",
                    "title": vtitle,
                    "duration": int(v.get("duration") or 0),
                    "channel": f"@{u_id}",
                    "tikwm_play": str(v.get("play") or v.get("wmplay") or ""),
                    "tikwm_music": str(v.get("music") or ""),
                })
    except Exception as e_tu:
        log_cmd(f"[TIKWM PROFILE WARN] @{clean_h}: {str(e_tu)[:80]}")
    return out


def probe_tiktok_entries(raw_url: str) -> Tuple[str, str, List[Dict[str, Any]]]:
    clean_url = resolve_tiktok_short_url(raw_url)
    is_single = is_tiktok_single_video_url(clean_url)
    m_handle = re.search(r"tiktok\.com/@([^/?#]+)", clean_url, re.I)
    handle_str = m_handle.group(1).strip() if m_handle else "TikTok"
    ch_lbl = f"@{handle_str}" if m_handle else "TikTok"

    log_cmd(f"[TIKTOK PROBE] {'Video don' if is_single else 'Kenh/Profile'} -> {clean_url[:85]}")

    def _run_tk_ytdlp_probe(use_impersonate: bool) -> Optional[Dict[str, Any]]:
        cmd = get_ytdlp_cmd() + ["--no-warnings", "--ignore-errors", "--no-check-certificates", "--socket-timeout", "20"]
        if use_impersonate:
            cmd += ["--impersonate", "chrome"]
        if not is_single:
            cmd += ["--flat-playlist", "--playlist-end", "30"]
        cmd += ["-J", clean_url]
        try:
            proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=48)
            raw_out = (proc.stdout or "").strip()
            if raw_out:
                j_pos = raw_out.find("{")
                if j_pos >= 0:
                    return json.loads(raw_out[j_pos:])
            if proc.stderr:
                log_cmd(f"[TIKTOK PROBE {'IMP' if use_impersonate else 'STD'}] {proc.stderr.strip().splitlines()[-1][:110]}")
        except Exception as e_tp:
            log_cmd(f"[TIKTOK PROBE EXC] {str(e_tp)[:95]}")
        return None

    # Tang 1: yt-dlp + curl_cffi (--impersonate chrome) — khong dinh YouTube flags!
    data = _run_tk_ytdlp_probe(use_impersonate=True)
    if not data:
        data = _run_tk_ytdlp_probe(use_impersonate=False)

    if isinstance(data, dict):
        entries = data.get("entries")
        if isinstance(entries, list) and len(entries) > 0:
            out_list: List[Dict[str, Any]] = []
            for idx, e in enumerate(entries[:30]):
                if not isinstance(e, dict):
                    continue
                vid = str(e.get("id") or "").strip()
                vurl = str(e.get("webpage_url") or e.get("url") or "").strip()
                if not vurl and vid:
                    vurl = f"https://www.tiktok.com/@{handle_str}/video/{vid}"
                if not vurl:
                    continue
                vtitle = str(e.get("title") or e.get("description") or f"TikTok #{idx + 1}").strip().replace("\n", " ")[:150]
                out_list.append({
                    "id": vid or f"tk_{idx + 1}",
                    "url": vurl,
                    "title": vtitle,
                    "duration": e.get("duration") or 0,
                    "channel": str(e.get("uploader") or e.get("creator") or ch_lbl).strip(),
                })
            if out_list:
                log_cmd(f"[TIKTOK PROBE OK] yt-dlp quet duoc {len(out_list)} video tu {ch_lbl} ✓")
                return (f"TikTok {ch_lbl}", ch_lbl, out_list)
        if is_single or data.get("id"):
            vid = str(data.get("id") or "").strip()
            vtitle = str(data.get("title") or data.get("description") or f"TikTok {ch_lbl}").strip().replace("\n", " ")[:150]
            ch = str(data.get("uploader") or data.get("creator") or ch_lbl).strip()
            return (vtitle, ch, [{
                "id": vid or hashlib.md5(clean_url.encode("utf-8")).hexdigest()[:12],
                "url": str(data.get("webpage_url") or clean_url),
                "title": vtitle,
                "duration": data.get("duration") or 0,
                "upload_date": str(data.get("upload_date") or ""),
                "channel": ch,
            }])

    # Tang 2: TikWM API Fallback (vuot chan IP Datacenter GitHub Actions!)
    if is_single:
        tw_d = _tikwm_fetch_single_meta(clean_url)
        if tw_d:
            vid = str(tw_d.get("id") or "").strip()
            auth = tw_d.get("author") if isinstance(tw_d.get("author"), dict) else {}
            u_id = str(auth.get("unique_id") or handle_str).strip()
            vtitle = str(tw_d.get("title") or f"TikTok @{u_id}").strip().replace("\n", " ")[:150]
            log_cmd(f"[TIKWM PROBE OK] Lay duoc video don '{vtitle[:45]}' ✓")
            return (vtitle, f"@{u_id}", [{
                "id": vid or hashlib.md5(clean_url.encode("utf-8")).hexdigest()[:12],
                "url": clean_url,
                "title": vtitle,
                "duration": int(tw_d.get("duration") or 0),
                "channel": f"@{u_id}",
                "tikwm_play": str(tw_d.get("play") or tw_d.get("wmplay") or ""),
                "tikwm_music": str(tw_d.get("music") or ""),
            }])
        m_vid = re.search(r"/(?:video|photo)/(\d+)", clean_url)
        return (f"TikTok {ch_lbl}", ch_lbl, [{
            "id": m_vid.group(1) if m_vid else hashlib.md5(clean_url.encode("utf-8")).hexdigest()[:12],
            "url": clean_url,
            "title": f"TikTok {ch_lbl}",
            "duration": 0,
            "channel": ch_lbl,
        }])

    if m_handle:
        tw_list = _tikwm_fetch_user_posts(handle_str, limit=30)
        if tw_list:
            log_cmd(f"[TIKWM PROFILE OK] Lay duoc {len(tw_list)} video tu kenh @{handle_str} ✓")
            return (f"TikTok @{handle_str}", f"@{handle_str}", tw_list)

    log_cmd(f"[TIKTOK PROBE ERR] Khong quet duoc video nao tu {clean_url[:80]}")
    return ("", ch_lbl, [])


def download_tiktok_media_fast(
    vurl: str,
    work_dir: str,
    want_mp4: bool,
    track_vkey: str,
    entry_hint: Optional[Dict[str, Any]] = None,
) -> Tuple[Optional[str], Dict[str, Any], str]:
    """V20.20 PRO: Tai media TikTok 3 tang (yt-dlp impersonate -> yt-dlp std -> TikWM direct CDN) + tach audio gon cho STT."""
    clean_u = resolve_tiktok_short_url(vurl)
    out_tmpl = os.path.join(work_dir, "media.%(ext)s")
    info_json_path = os.path.join(work_dir, "media.info.json")
    meta_out: Dict[str, Any] = {}
    last_err = ""

    def _find_media() -> Optional[str]:
        cands = [
            p for p in glob.glob(os.path.join(work_dir, "media.*"))
            if not p.endswith((".vtt", ".srt", ".json", ".part", ".ytdl")) and os.path.getsize(p) > 4096
        ]
        if cands:
            cands.sort(key=lambda p: os.path.getsize(p), reverse=True)
            return cands[0]
        return None

    for use_imp in (True, False):
        cmd = get_ytdlp_cmd() + [
            "--no-warnings",
            "--no-check-certificates",
            "--socket-timeout", "25",
            "--retries", "2",
            "-f", "b[ext=mp4]/b/best",
            "--write-info-json",
            "-o", out_tmpl,
        ]
        if use_imp:
            cmd += ["--impersonate", "chrome"]
        cmd.append(clean_u)
        rc, em = run_ytdlp_streaming(cmd, "Tải TikTok (Chrome)" if use_imp else "Tải TikTok", track_vkey=track_vkey, max_sec=75)
        if em:
            last_err = em
        mf = _find_media()
        if mf:
            if os.path.isfile(info_json_path):
                try:
                    meta_out = json.loads(Path(info_json_path).read_text(encoding="utf-8", errors="ignore"))
                except Exception:
                    meta_out = {}
            break

    mf = _find_media()

    if not mf:
        log_cmd(f"[TIKTOK FALLBACK] yt-dlp bi chan ({last_err[:60]}) -> Chuyen sang TikWM Direct CDN...")
        set_active_video_progress(track_vkey, phase="⚡ Đang tải TikTok qua kênh dự phòng...", pct=30)
        tw_d = _tikwm_fetch_single_meta(clean_u) or {}
        play_u = str(tw_d.get("play") or tw_d.get("wmplay") or (entry_hint or {}).get("tikwm_play") or "").strip()
        music_u = str(tw_d.get("music") or (entry_hint or {}).get("tikwm_music") or "").strip()
        if tw_d:
            auth = tw_d.get("author") if isinstance(tw_d.get("author"), dict) else {}
            meta_out = {
                "id": str(tw_d.get("id") or ""),
                "title": str(tw_d.get("title") or ""),
                "uploader": ("@" + str(auth.get("unique_id") or "")) if auth.get("unique_id") else "",
                "duration": int(tw_d.get("duration") or 0),
            }
        dl_url = play_u if (want_mp4 or not music_u) else (play_u or music_u)
        if dl_url:
            if dl_url.startswith("/"):
                dl_url = "https://www.tikwm.com" + dl_url
            try:
                rdl = requests.get(
                    dl_url,
                    headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"},
                    stream=True,
                    timeout=60,
                )
                if rdl.status_code == 200:
                    ext_f = ".mp3" if (dl_url == music_u and ".mp3" in dl_url.lower()) else ".mp4"
                    dst_p = os.path.join(work_dir, "media" + ext_f)
                    with open(dst_p, "wb") as fp:
                        for ch in rdl.iter_content(chunk_size=262144):
                            if ch:
                                fp.write(ch)
                    if os.path.isfile(dst_p) and os.path.getsize(dst_p) > 4096:
                        mf = dst_p
                        log_cmd(f"[TIKWM DL OK] Tai thanh cong {os.path.getsize(dst_p) / 1048576:.2f} MB ✓")
            except Exception as e_dl:
                last_err = f"TikWM download error: {str(e_dl)[:90]}"

    # V20.21: Giu lai file MP4 nho (thuong 0.8-6MB) cho den sau buoc boc bang de ho tro Doc Slide/Chu tren man hinh TikTok (Option 1 se tu xoa ngay sau khi doc xong -> 0MB Drive!)

    return mf, meta_out, last_err


def probe_playlist_entries(url: str) -> Tuple[str, str, List[Dict[str, Any]]]:
    # V16.7 BULLETPROOF 4-TIER PROBE:
    # - Loai bo &si=... rac tren URL playlist
    # - Dung subprocess.run (KHONG dung check_output -> 1 video bi an/xoa khong lam hong ca JSON playlist!)
    # - Thu KHONG cookie truoc (tranh cookie het han tren IP GitHub lam hong playlist cong khai), roi thu CO cookie, roi HTML ytInitialData, roi RSS!
    # - CAM TUYET DOI tra ve link /playlist?list=... nhu 1 video don!
    clean_url = str(url or "").strip()
    if is_tiktok_url(clean_url):
        return probe_tiktok_entries(clean_url)
    is_playlist_url = bool(re.search(r"[?&]list=PL|/playlist\?|/@|/channel/", clean_url, re.I))
    m_pl_clean = re.search(r"[?&]list=([A-Za-z0-9_-]{10,})", clean_url)
    if is_playlist_url and m_pl_clean and "/playlist" in clean_url.lower():
        clean_url = f"https://www.youtube.com/playlist?list={m_pl_clean.group(1)}"

    log_cmd(f"[PLAYLIST] Dang quet nhanh danh sach video tu: {clean_url[:80]}")

    def _run_ytdlp_probe(use_cookie: bool) -> Optional[Dict[str, Any]]:
        cmd = get_ytdlp_cmd() + ["--no-warnings", "--ignore-errors", "--flat-playlist", "-J", "--socket-timeout", "25"]
        if use_cookie and COOKIE_PATH and os.path.isfile(COOKIE_PATH):
            cmd += ["--cookies", str(COOKIE_PATH)]
        cmd.append(clean_url)
        try:
            proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=75)
            raw_out = (proc.stdout or "").strip()
            if raw_out:
                # Tim dong JSON hop le (phong truong hop co dong warning truoc JSON)
                j_pos = raw_out.find("{")
                if j_pos >= 0:
                    return json.loads(raw_out[j_pos:])
            if proc.stderr:
                log_cmd(f"[PROBE {'CK' if use_cookie else 'NO-CK'} ERR] {proc.stderr.strip().splitlines()[-1][:110]}")
        except Exception as e_p:
            log_cmd(f"[PROBE {'CK' if use_cookie else 'NO-CK'} EXC] {str(e_p)[:100]}")
        return None

    # V19.4 FULL PLAYLIST MERGE: Thu CA KHONG cookie LAN CO cookie (neu playlist < 40 bai) roi chon ban NHIEU VIDEO NHAT!
    data_nock = _run_ytdlp_probe(use_cookie=False)
    data = data_nock
    nock_entries = (data_nock.get("entries") if isinstance(data_nock, dict) and isinstance(data_nock.get("entries"), list) else [])
    if is_playlist_url and COOKIE_PATH and os.path.isfile(COOKIE_PATH) and len(nock_entries) < 40:
        data_ck = _run_ytdlp_probe(use_cookie=True)
        ck_entries = (data_ck.get("entries") if isinstance(data_ck, dict) and isinstance(data_ck.get("entries"), list) else [])
        if len(ck_entries) > len(nock_entries):
            log_cmd(f"[PLAYLIST COOKIE BOOST] Co Cookie thay {len(ck_entries)} video (khong Cookie chi thay {len(nock_entries)}) -> Lay full {len(ck_entries)} video ✓")
            data = data_ck
        elif not data and data_ck:
            data = data_ck
    elif (not data) and COOKIE_PATH and os.path.isfile(COOKIE_PATH):
        data_ck = _run_ytdlp_probe(use_cookie=True)
        if data_ck:
            data = data_ck

    if isinstance(data, dict):
        pl_title = str(data.get("title") or "").strip()
        pl_channel = str(data.get("uploader") or data.get("channel") or "").strip()
        entries = data.get("entries")
        if isinstance(entries, list) and len(entries) > 0:
            out_list: List[Dict[str, Any]] = []
            for idx, e in enumerate(entries):
                if not isinstance(e, dict):
                    continue
                vid = str(e.get("id") or "").strip()
                vurl = str(e.get("webpage_url") or e.get("url") or "").strip()
                if vurl and not vurl.startswith("http") and vid and "youtube" in clean_url.lower():
                    vurl = f"https://www.youtube.com/watch?v={vid}"
                if not vurl and vid:
                    vurl = f"https://www.youtube.com/watch?v={vid}"
                if not vurl or "/playlist?" in vurl.lower():
                    continue
                vtitle = str(e.get("title") or f"Video #{idx + 1}").strip()
                if vtitle in ("[Private video]", "[Deleted video]"):
                    continue
                out_list.append({
                    "id": vid,
                    "url": vurl,
                    "title": vtitle,
                    "duration": e.get("duration") or 0,
                    "channel": str(e.get("uploader") or e.get("channel") or pl_channel or "YouTube").strip(),
                })
            if out_list:
                log_cmd(f"[PLAYLIST] Quet thanh cong {len(out_list)} video tu yt-dlp ('{pl_title[:45]}') ✓")
                return (pl_title or clean_url, pl_channel or "YouTube", out_list)

        if not is_playlist_url:
            vid = str(data.get("id") or "").strip()
            vurl = str(data.get("webpage_url") or clean_url).strip()
            vtitle = str(data.get("title") or clean_url).strip()
            ch = str(data.get("uploader") or data.get("channel") or "YouTube").strip()
            return (vtitle, ch, [{
                "id": vid,
                "url": vurl,
                "title": vtitle,
                "duration": data.get("duration") or 0,
                "upload_date": str(data.get("upload_date") or ""),
                "channel": ch,
            }])

    # Tier 3 & 4 cho Playlist YouTube: Quet thang ytInitialData + RSS feed!
    if is_playlist_url:
        t_fb, ch_fb, list_fb = _extract_yt_playlist_http_fallback(clean_url)
        if list_fb:
            return (t_fb, ch_fb, list_fb)
        log_cmd("[PLAYLIST ERR] Khong doc duoc danh sach video tu Playlist (co the Playlist dang de Rieng tu hoac da bi xoa).")
        return ("", "YouTube", [])

    # Chi cho phep fallback 1 video don khi DAY LA LINK VIDEO DON (KHONG phai /playlist?list=!)
    m_v = re.search(r"(?:v=|youtu\.be/|/shorts/)([A-Za-z0-9_\-]{11})", clean_url)
    return ("", "YouTube", [{"id": (m_v.group(1) if m_v else ""), "url": clean_url, "title": clean_url, "duration": 0, "channel": "YouTube"}])


def _parse_size_mb(val_str: str, unit_str: str) -> float:
    try:
        v = float(val_str)
    except Exception:
        return 0.0
    u = (unit_str or "").lower()
    if u.startswith("g"):
        return round(v * 1024.0, 2)
    if u.startswith("k"):
        return round(v / 1024.0, 2)
    return round(v, 2)


def run_ytdlp_streaming(cmd: List[str], phase_label: str, track_vkey: str = "", max_sec: int = 240) -> Tuple[int, str]:
    err_tail: List[str] = []
    timed_out_flag = [False]
    is_fb_call = "fallback_" in str(phase_label or "").lower()
    eff_timeout = min(max_sec, 120) if is_fb_call else max_sec
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
        universal_newlines=True,
    )

    def _kill_stalled_ytdlp() -> None:
        if proc.poll() is None:
            timed_out_flag[0] = True
            log_cmd(f"[ANTI-HANG] {phase_label} qua {eff_timeout}s khong phan hoi -> tu ngat de chuyen phuong an khac!")
            try:
                proc.kill()
            except Exception:
                pass

    wd_timer = threading.Timer(eff_timeout, _kill_stalled_ytdlp)
    wd_timer.daemon = True
    wd_timer.start()
    with STATE_LOCK:
        ACTIVE_SUBPROCS.append(proc)
    last_log_t = 0.0
    try:
        assert proc.stdout is not None
        for raw_ln in proc.stdout:
            ln = raw_ln.strip()
            if not ln:
                continue
            if "ERROR:" in ln or "Sign in to confirm" in ln or "age-restricted" in ln:
                err_tail.append(ln)
                log_cmd(f"[ERROR] {ln[:160]}")
            elif "[download]" in ln:
                now = time.time()
                m_pct = re.search(r"(\d+(?:\.\d+)?)%", ln)
                m_tot = re.search(r"of\s+~?\s*(\d+(?:\.\d+)?)\s*([KMG]i?B)", ln, re.I)
                m_spd = re.search(r"at\s+(\S+/s)", ln)
                m_eta = re.search(r"ETA\s+(\S+)", ln)
                if track_vkey and m_pct:
                    pct_f = float(m_pct.group(1))
                    tot_mb = _parse_size_mb(m_tot.group(1), m_tot.group(2)) if m_tot else 0.0
                    dl_mb = round(tot_mb * (pct_f / 100.0), 1) if tot_mb > 0 else 0.0
                    set_active_video_progress(
                        track_vkey,
                        phase=phase_label,
                        pct=int(round(pct_f)),
                        downloadedMb=dl_mb,
                        totalMb=round(tot_mb, 1),
                        speed=(m_spd.group(1) if m_spd else ""),
                        eta=(m_eta.group(1) if m_eta else ""),
                    )
                if now - last_log_t >= 2.0 or "100%" in ln:
                    last_log_t = now
                    log_cmd(ln[:165])
                    if m_pct:
                        set_hb(activePhase=phase_label, activeEta=(m_eta.group(1) if m_eta else ""))
            elif "[Merger]" in ln or "[Subtitles]" in ln or "Writing video subtitles" in ln:
                log_cmd(ln[:165])
            if CANCEL_REQUESTED or SYSTEM_PAUSED:
                proc.terminate()
                break
        try:
            rc = proc.wait(timeout=30)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass
            rc = -9
        if timed_out_flag[0]:
            err_tail.append(f"Quá {eff_timeout}s không phản hồi ({phase_label})")
            if rc == 0:
                rc = -9
    finally:
        wd_timer.cancel()
        with STATE_LOCK:
            if proc in ACTIVE_SUBPROCS:
                ACTIVE_SUBPROCS.remove(proc)
    return rc, " | ".join(err_tail[-3:])


def detect_source_type(url: str) -> str:
    low = url.lower()
    if "tiktok.com" in low:
        return "TIKTOK_CLOUD"
    if "facebook.com" in low or "fb.watch" in low:
        return "FACEBOOK_VIDEO_CLOUD"
    return "YOUTUBE_CLOUD"


def format_upload_date_vn(raw: str) -> str:
    s = str(raw or "").strip()
    if re.match(r"^\d{8}$", s):
        return f"{s[6:8]}/{s[4:6]}/{s[0:4]}"
    return s


# -----------------------------------------------------------------------------
# XU LY 1 VIDEO CU THE (SUB / WHISPER / MP4 DRIVE / PUSH CARD / AI 11 KHOI)
# -----------------------------------------------------------------------------
def process_single_video(
    queue_uuid: str,
    stream_type: str,
    entry: Dict[str, Any],
    order_idx: int,
    total_cnt: int,
    owner_uid: str = "admin",
    playlist_title: str = "",
) -> Dict[str, Any]:
    vurl = entry["url"]
    vid = entry.get("id") or ""
    vtitle = entry.get("title") or f"Video #{order_idx}"
    channel = entry.get("channel") or "YouTube"
    src_type = detect_source_type(vurl)

    want_archive_only = (stream_type == "STREAM_2_ARCHIVE")
    want_mp4 = want_archive_only or stream_type in ("STREAM_1_AI", "STREAM_1_AI_DRIVE")
    want_drive_upload = want_archive_only or ("DRIVE" in stream_type)

    work_dir = tempfile.mkdtemp(prefix=f"mf_vid_{order_idx}_")
    track_vkey = f"{queue_uuid}_{vid or order_idx}"
    set_active_video_progress(
        track_vkey,
        id=vid,
        queueUuid=queue_uuid,
        playlistTitle=(playlist_title or channel or "")[:240],
        orderIdx=order_idx,
        totalCnt=total_cnt,
        title=vtitle[:240],
        ownerUid=owner_uid,
        phase="Đang lấy phụ đề / kiểm tra định dạng...",
        pct=8,
        downloadedMb=0.0,
        totalMb=0.0,
        speed="",
        eta="",
    )
    try:
        send_heartbeat()
    except Exception:
        pass
    try:
        out_tmpl = os.path.join(work_dir, "media.%(ext)s")
        info_json_path = os.path.join(work_dir, "media.info.json")

        dur_str = format_ts(entry.get("duration") or 0) if entry.get("duration") else ""
        up_date = format_upload_date_vn(entry.get("upload_date") or "")
        sub_file: Optional[str] = None
        transcript = ""

        # 1A-0. V9.8.4 ZERO-GHOST AUTO-CLONE: Neu video da hoan tat 11 Khoi tren he thong (o tai khoan khac) va khong yeu cau tai MP4 1080p -> TU DONG nhan ban sang Kho Phac Do & Drive rieng cua user nay trong ~1.5s!
        if (not want_archive_only) and (not want_mp4) and vid:
            try:
                cl_res = call_gas(
                    {
                        "action": "cloneExistingCardForUser",
                        "workerRole": "MEDFLOW_CLOUD_WORKER",
                        "videoId": vid,
                        "ownerUserId": owner_uid,
                        "feedOrder": order_idx,
                    },
                    timeout=60,
                    retries=1,
                )
                if cl_res.get("ok") and cl_res.get("found") and cl_res.get("cardUuid"):
                    log_cmd(f"[AUTO-CLONE 1.5s] Da dong bo du 11 Khoi & Drive vao kho rieng [{owner_uid}] cho '{vtitle[:45]}' ✓")
                    return {
                        "ok": True,
                        "status": "DONE",
                        "id": vid,
                        "title": vtitle,
                        "cardUuid": str(cl_res.get("cardUuid") or ""),
                        "driveUrl": str(cl_res.get("driveUrl") or ""),
                        "folderUrl": str(cl_res.get("folderUrl") or ""),
                        "excelUrl": str(cl_res.get("excelUrl") or ""),
                        "note": "Tự động đồng bộ đủ 11 Khối & Drive vào kho riêng ✓",
                    }
            except Exception as e_cl:
                log_cmd(f"[AUTO-CLONE WARN] {str(e_cl)[:85]}")

        # 1A. V9.8.4 MAX SPEED — GLOBAL TRANSCRIPT REUSE (0.5s neu video Y khoa da tung boc bang!)
        if (not want_archive_only) and vid:
            try:
                g_res = call_gas(
                    {"action": "lookupGlobalVideoTranscript", "workerRole": "MEDFLOW_CLOUD_WORKER", "videoId": vid},
                    timeout=18,
                    retries=1,
                )
                if g_res.get("ok") and g_res.get("found") and len(str(g_res.get("transcript") or "").split()) >= 25:
                    transcript = str(g_res["transcript"]).strip()
                    if g_res.get("title") and (vtitle.startswith("Video #") or len(vtitle) < 4):
                        vtitle = str(g_res["title"]).strip()
                    if g_res.get("channel") and channel == "YouTube":
                        channel = str(g_res["channel"]).strip()
                    if g_res.get("durationText") and not dur_str:
                        dur_str = str(g_res["durationText"]).strip()
                    if g_res.get("uploadDate") and not up_date:
                        up_date = str(g_res["uploadDate"]).strip()
                    gen_cache_sub = os.path.join(work_dir, "cached_transcript.txt")
                    Path(gen_cache_sub).write_text(transcript, encoding="utf-8")
                    sub_file = gen_cache_sub
                    log_cmd(f"[TURBO-CACHE] Tai su dung ban boc bang co san ({len(transcript)} ky tu) trong 0.5s ✓")
            except Exception:
                pass

        # 1B. V9.8.4 MAX SPEED — TRANSCRIPT-API CHAY TRUOC (~2s thay vi doi yt-dlp loi 36s!)
        if (not want_archive_only) and (len(transcript.split()) < 35) and vid and ("youtube" in vurl.lower() or "youtu.be" in vurl.lower()):
            api_sub = fetch_transcript_via_api(vid)
            if api_sub and len(api_sub.split()) >= 25:
                transcript = api_sub
                gen_api_sub = os.path.join(work_dir, "api_transcript.txt")
                Path(gen_api_sub).write_text(transcript, encoding="utf-8")
                sub_file = gen_api_sub

        # 1C. Chi chay yt-dlp --write-subs cho YouTube (TikTok dung dong co 3 tang chuyen biet ben duoi!)
        if (not want_archive_only) and (len(transcript.split()) < 35) and (not is_tiktok_url(vurl)):
            cmd_sub = base_ytdlp_flags() + [
                "--skip-download",
                "--write-info-json",
                "--write-subs",
                "--write-auto-subs",
                "--sub-langs", "vi,vi-orig,en,en-orig",
                "--sub-format", "vtt/srt/best",
                "-o", out_tmpl,
                vurl,
            ]
            run_ytdlp_streaming(cmd_sub, f"Buoc 2/5: Lay phu de #{order_idx}/{total_cnt}")

            if os.path.isfile(info_json_path):
                try:
                    meta = json.loads(Path(info_json_path).read_text(encoding="utf-8", errors="ignore"))
                    vtitle = str(meta.get("title") or vtitle).strip()
                    channel = str(meta.get("uploader") or meta.get("channel") or channel).strip()
                    vid = str(meta.get("id") or vid).strip()
                    if meta.get("duration"):
                        dur_str = format_ts(float(meta["duration"]))
                    if meta.get("upload_date"):
                        up_date = format_upload_date_vn(meta["upload_date"])
                except Exception:
                    pass

            sub_file = pick_best_subtitle_file(work_dir)
            if sub_file:
                raw_sub = Path(sub_file).read_text(encoding="utf-8", errors="ignore")
                transcript = clean_vtt_to_transcript(raw_sub)
                log_cmd(f"[BOC BANG] Doc sach phu de san co: {len(transcript)} ky tu ({len(transcript.split())} tu).")

        need_whisper = (not want_archive_only) and (len(transcript.split()) < 35)
        need_media_file = want_mp4 or want_drive_upload or need_whisper

        media_file: Optional[str] = None
        if need_media_file and is_tiktok_url(vurl):
            log_cmd(f"[TIKTOK DL] Tai {'MP4' if want_mp4 else 'Audio'} cho #{order_idx}/{total_cnt}: {vtitle[:55]}")
            tk_mf, tk_meta, tk_err = download_tiktok_media_fast(vurl, work_dir, want_mp4, track_vkey, entry_hint=entry)
            if tk_meta:
                if tk_meta.get("title"):
                    vtitle = str(tk_meta["title"]).strip().replace("\n", " ")[:150]
                if tk_meta.get("uploader") or tk_meta.get("creator"):
                    channel = str(tk_meta.get("uploader") or tk_meta.get("creator") or channel).strip()
                if tk_meta.get("id"):
                    vid = str(tk_meta["id"]).strip()
                if tk_meta.get("duration"):
                    dur_str = format_ts(float(tk_meta["duration"]))
                if tk_meta.get("upload_date"):
                    up_date = format_upload_date_vn(tk_meta["upload_date"])
            if tk_mf:
                media_file = tk_mf
            else:
                clear_active_video_progress(track_vkey)
                return {
                    "ok": False,
                    "error": f"Khong tai duoc video TikTok ({tk_err[:110] or 'TikTok chan truy cap tam thoi'})",
                }
        elif need_media_file:
            if want_mp4:
                log_cmd(f"[download] Tai MP4 1080p cho #{order_idx}/{total_cnt}: {vtitle[:55]}")
                fmt = "bv*[height<=1080][ext=mp4]+ba[ext=m4a]/b[height<=1080][ext=mp4]/bv*[height<=1080]+ba/b[height<=1080]/best"
                cmd_dl = base_ytdlp_flags() + [
                    "-f", fmt,
                    "--merge-output-format", "mp4",
                    "--write-info-json",
                    "-o", out_tmpl,
                    vurl,
                ]
            else:
                log_cmd(f"[download] Tai Audio goc toc do cao (0 nen lai CPU) cho #{order_idx}/{total_cnt}: {vtitle[:55]}")
                cmd_dl = base_ytdlp_flags() + [
                    "-f", "ba[ext=m4a]/ba[acodec^=mp4a]/ba[ext=webm]/ba/best",
                    "--write-info-json",
                    "-o", out_tmpl,
                    vurl,
                ]
            dl_lbl = "Tải MP4 1080p" if want_mp4 else "Tải Audio M4A"
            rc, err_msg = run_ytdlp_streaming(cmd_dl, dl_lbl, track_vkey=track_vkey)
            # V9.8.4 ANTI-403 4-TIER CLIENT FALLBACK (Khong gui cookie sai cho android_vr/ios + force IPv4 + 1 luong)
            cands_try1 = [
                p for p in glob.glob(os.path.join(work_dir, "media.*"))
                if not p.endswith((".vtt", ".srt", ".json", ".part", ".ytdl"))
            ]
            if not cands_try1 and rc != 0 and not CANCEL_REQUESTED and not SYSTEM_PAUSED:
                tail_args = cmd_dl[len(base_ytdlp_flags()):]
                is_age_err = bool(re.search(r"confirm your age|age-restricted|inappropriate for some users", str(err_msg or ""), re.I))
                if is_age_err:
                    # V14.2 FIX: Keo lai Cookie moi nhat tu Web App Cookie Vault truoc khi thu lai video 18+!
                    try:
                        prepare_cookies()
                    except Exception:
                        pass
                fb_chain = (
                    [("fallback_age_cookie", True), ("fallback_tv", True), ("fallback_android_vr", False)]
                    if is_age_err
                    else [("fallback_android_vr", False), ("fallback_ios", False), ("fallback_tv", True), ("fallback_nocookie", False)]
                )
                for fb_prof, fb_ck in fb_chain:
                    log_cmd(f"[ANTI-403 RETRY] Thu lai voi {fb_prof} cho #{order_idx}/{total_cnt}...")
                    set_active_video_progress(track_vkey, phase=f"Thử lại ({fb_prof})", pct=10)
                    eff_tail = list(tail_args)
                    if is_age_err and "-f" in eff_tail:
                        f_pos = eff_tail.index("-f")
                        if f_pos + 1 < len(eff_tail):
                            eff_tail[f_pos + 1] = "ba/b/best"
                    cmd_fb = base_ytdlp_flags(fb_prof, use_cookie=fb_ck) + eff_tail
                    rc, err_fb = run_ytdlp_streaming(cmd_fb, f"{dl_lbl} ({fb_prof})", track_vkey=track_vkey)
                    if err_fb:
                        err_msg = err_fb
                    cands_fb = [
                        p for p in glob.glob(os.path.join(work_dir, "media.*"))
                        if not p.endswith((".vtt", ".srt", ".json", ".part", ".ytdl"))
                    ]
                    if cands_fb:
                        log_cmd(f"[ANTI-403 OK] Vuot thanh cong bang {fb_prof} ✓")
                        break
            # Cap nhat lai info.json neu luc truoc chua lay duoc
            if os.path.isfile(info_json_path):
                try:
                    meta2 = json.loads(Path(info_json_path).read_text(encoding="utf-8", errors="ignore"))
                    vtitle = str(meta2.get("title") or vtitle).strip()
                    channel = str(meta2.get("uploader") or meta2.get("channel") or channel).strip()
                    vid = str(meta2.get("id") or vid).strip()
                    if meta2.get("duration"):
                        dur_str = format_ts(float(meta2["duration"]))
                    if meta2.get("upload_date"):
                        up_date = format_upload_date_vn(meta2["upload_date"])
                except Exception:
                    pass

            # Tim file media vua tai
            cands = [
                p for p in glob.glob(os.path.join(work_dir, "media.*"))
                if not p.endswith((".vtt", ".srt", ".json", ".part", ".ytdl"))
            ]
            if cands:
                cands.sort(key=lambda p: os.path.getsize(p), reverse=True)
                media_file = cands[0]
            elif rc != 0:
                if "Sign in to confirm" in err_msg or "not a bot" in err_msg.lower() or "age" in err_msg.lower():
                    is_age_only = bool(re.search(r"confirm your age|age-restricted|inappropriate for some users", str(err_msg or ""), re.I))
                    set_hb(
                        cookieState=("AGE_AUTH_FAIL" if (is_age_only and COOKIE_PATH) else ("DEAD" if COOKIE_PATH else "MISSING")),
                        cookieDetail=("⚠️ Cookie bị YouTube từ chối xác thực 18+ (hãy xuất Cookie mới từ Chrome Profile riêng >18 tuổi & đóng thẳng cửa sổ)!" if is_age_only else "YouTube chặn bot / yêu cầu nạp Cookie mới!"),
                        cookieCheckedAt=now_hms(),
                    )
                    report_auto_error(
                        "YT_BOT_BLOCK",
                        owner_uid,
                        f"{vtitle[:80]} | {vurl}",
                        f"YouTube bot/18+ block (PO_Token={POT_SERVER_ALIVE}, Deno={HAS_DENO}, Cookie={COOKIE_STATE}): {err_msg}",
                        severity="CRITICAL",
                    )
                elif is_members_only_youtube_error(err_msg):
                    report_auto_error(
                        "YT_MEMBERS_ONLY",
                        owner_uid,
                        f"{vtitle[:80]} | {vurl}",
                        f"Video Chi danh cho Hoi vien (Members-Only): {err_msg}",
                        severity="WARN",
                    )
                    log_cmd(f"[HOI VIEN] Video #{order_idx} chi danh cho hoi vien (Members-Only): {vurl}")
                    return {
                        "ok": False,
                        "isMembersOnly": True,
                        "error": "🔒 Video Hội Viên (Members-Only) — Cần Cookie tài khoản Hội viên kênh này hoặc dùng Tampermonkey trên Chrome đã đăng nhập.",
                        "title": vtitle,
                        "id": vid,
                        "url": vurl,
                    }
                elif is_permanent_dead_youtube_error(err_msg):
                    log_cmd(f"[BO QUA VIDEO CHET] Video #{order_idx} da bi kenh xoa/de rieng tu tren YouTube -> Bo qua sach!")
                    return {
                        "ok": True,
                        "status": "SKIPPED",
                        "id": vid,
                        "url": vurl,
                        "title": vtitle,
                        "note": "Video da bi xoa / Rieng tu tren YouTube -> Tu dong bo qua ✓",
                    }
                if (not want_mp4) and (not need_whisper) and len(transcript.split()) >= 35:
                    log_cmd(f"[ANTI-403 RESCUE] Da co san phu de ({len(transcript)} ky tu) -> Bo qua audio 403, tiep tuc tao 11 Khoi & luu Drive ✓")
                else:
                    return {
                        "ok": False,
                        "error": err_msg or f"yt-dlp loi ma {rc}",
                        "title": vtitle,
                        "id": vid,
                    }

        # 2. V20.21 TURBO STT 3 TANG: Groq Whisper (fail-fast 429) -> 18-Key Gemini Audio STT -> TikTok Multimodal Slide OCR!
        whisper_ran_ok = False
        had_media_file = bool(media_file and os.path.isfile(media_file))
        stt_diag_err = ""
        min_words_ok = 10 if is_tiktok_url(vurl) else 20
        if need_whisper and media_file:
            if GROQ_API_KEY:
                transcript = transcribe_audio_with_groq(media_file, work_dir, vtitle, track_vkey=track_vkey)
                if len(transcript.split()) >= min_words_ok:
                    whisper_ran_ok = True
                else:
                    stt_diag_err = "Groq Whisper 429/trong"
            else:
                stt_diag_err = "Chua cai GROQ_API_KEY"

            if len(transcript.split()) < min_words_ok:
                g_trans, g_any_ok, g_err = transcribe_audio_with_gemini_pool(media_file, work_dir, vtitle, track_vkey=track_vkey)
                if len(g_trans.split()) >= min_words_ok:
                    transcript = g_trans
                    whisper_ran_ok = True
                elif g_any_ok:
                    whisper_ran_ok = True
                else:
                    stt_diag_err = f"{stt_diag_err} + Gemini STT: {g_err or 'loi'}"

            # Tang 3 (TikTok Slide / Nhac nen): Neu la TikTok it/khong loi thoai & con file MP4 <= 14MB -> doc truc tiep chu/slide tren video!
            if len(transcript.split()) < min_words_ok and is_tiktok_url(vurl) and media_file.lower().endswith(".mp4"):
                v_trans, v_any_ok, v_err = extract_tiktok_visual_text_with_gemini(media_file, vtitle, track_vkey=track_vkey)
                if len(v_trans.split()) >= min_words_ok:
                    transcript = v_trans
                    whisper_ran_ok = True
                elif v_any_ok:
                    whisper_ran_ok = True
                elif v_err and (not whisper_ran_ok):
                    stt_diag_err = f"{stt_diag_err} + Slide OCR: {v_err}"

            if transcript:
                gen_sub_path = os.path.join(work_dir, "whisper_transcript.txt")
                Path(gen_sub_path).write_text(transcript, encoding="utf-8")
                if not sub_file:
                    sub_file = gen_sub_path
            if (not want_mp4) and (not want_drive_upload) and media_file and os.path.isfile(media_file):
                try:
                    os.remove(media_file)
                    media_file = None
                    log_cmd("[CLEANUP] Da tu dong xoa sach file Media tam sau khi boc bang (Option 1 — 0MB Drive) ✓")
                except Exception:
                    pass

        # 3. Upload MP4 / M4A & Phu de len Google Drive
        # V9.8.4 ASYNC UPLOAD PIPELINE: Luong 1 day file media nang sang luong up ngam -> 3 luong tai KHONG phai ngoi cho!
        drive_media_url = ""
        drive_sub_url = ""
        deferred_media_job: Optional[Dict[str, str]] = None
        safe_base = f"#{order_idx:02d}_{sanitize_filename(vtitle, 65)}"

        if want_archive_only:
            if media_file:
                ext = os.path.splitext(media_file)[1] or ".mp4"
                m_kind = "VIDEO" if ext.lower() in (".mp4", ".mkv", ".webm") else "AUDIO"
                set_hb(activePhase=f"Buoc 3/5: Upload {m_kind} len Drive (#{order_idx}/{total_cnt})")
                drive_media_url = upload_file_to_drive_resumable(
                    media_file, f"{safe_base}{ext}", src_type, channel, m_kind, owner_uid=owner_uid, track_vkey=track_vkey
                )
            if not drive_media_url:
                return {"ok": False, "error": "Khong upload duoc MP4 len Google Drive.", "title": vtitle, "id": vid}
            return {
                "ok": True,
                "status": "DONE",
                "id": vid,
                "title": vtitle,
                "driveUrl": drive_media_url,
                "note": "Da luu MP4 1080p len Google Drive ✓",
            }

        if want_drive_upload and media_file and IS_HOME_WORKER:
            # Di chuyen sang thu muc tam rieng de luong nen UPLOAD_EXECUTOR up len Drive song song sau khi tao Card!
            ext = os.path.splitext(media_file)[1] or (".mp4" if want_mp4 else ".m4a")
            m_kind = "VIDEO" if ext.lower() in (".mp4", ".mkv", ".webm") else "AUDIO"
            bg_dir = tempfile.mkdtemp(prefix=f"mf_up_{order_idx}_")
            bg_media_path = os.path.join(bg_dir, os.path.basename(media_file))
            shutil.move(media_file, bg_media_path)
            deferred_media_job = {
                "bg_dir": bg_dir,
                "media_path": bg_media_path,
                "media_name": f"{safe_base}{ext}",
                "m_kind": m_kind,
                "src_type": src_type,
                "channel": channel,
                "owner_uid": owner_uid,
                "title_short": vtitle[:45],
            }
            if sub_file and os.path.isfile(sub_file):
                ext_s = os.path.splitext(sub_file)[1] or ".txt"
                bg_sub_path = os.path.join(bg_dir, os.path.basename(sub_file))
                shutil.copy2(sub_file, bg_sub_path)
                deferred_media_job["sub_path"] = bg_sub_path
                deferred_media_job["sub_name"] = f"{safe_base}_transcript{ext_s}"
        else:
            if want_drive_upload and media_file:
                ext = os.path.splitext(media_file)[1] or (".mp4" if want_mp4 else ".m4a")
                m_kind = "VIDEO" if ext.lower() in (".mp4", ".mkv", ".webm") else "AUDIO"
                set_hb(activePhase=f"Buoc 3/5: Upload {m_kind} len Drive (#{order_idx}/{total_cnt})")
                drive_media_url = upload_file_to_drive_resumable(
                    media_file, f"{safe_base}{ext}", src_type, channel, m_kind, owner_uid=owner_uid, track_vkey=track_vkey
                )
            if want_drive_upload and sub_file:
                ext_s = os.path.splitext(sub_file)[1] or ".txt"
                drive_sub_url = upload_file_to_drive_resumable(
                    sub_file, f"{safe_base}_transcript{ext_s}", src_type, channel, "SUB", owner_uid=owner_uid
                )

        # Luong 1: Kiem tra loi thoai / noi dung toi thieu truoc khi day sang Kho Y Khoa
        if len(transcript.split()) < min_words_ok:
            if had_media_file and whisper_ran_ok:
                # V9.8.4 SILENT CLINICAL CLIP FIX: Video da tai xong & Whisper da chay thanh cong nhung KHONG CO LOI THOAI (clip quay man hinh sieu am im lang!)
                silent_drv_url = drive_media_url
                if deferred_media_job:
                    try:
                        silent_drv_url = upload_file_to_drive_resumable(
                            deferred_media_job["media_path"], deferred_media_job["media_name"],
                            deferred_media_job["src_type"], deferred_media_job["channel"],
                            deferred_media_job["m_kind"], owner_uid=deferred_media_job["owner_uid"], track_vkey=track_vkey
                        )
                    except Exception:
                        pass
                    finally:
                        shutil.rmtree(deferred_media_job["bg_dir"], ignore_errors=True)
                ch_len = len(transcript.strip())
                log_cmd(f"[CLIP KHONG LOI THOAI] '{vtitle[:45]}' chi co {ch_len} ky tu sau Whisper -> Tu dong chot bo qua (0 lap loi) ✓")
                return {
                    "ok": True,
                    "status": "SKIPPED",
                    "noSpeech": True,
                    "id": vid,
                    "title": vtitle,
                    "driveUrl": silent_drv_url,
                    "note": f"🔇 Video hình ảnh không lời thoại (Whisper: {ch_len} ký tự) — Đã lưu Drive & tự chốt bỏ qua ✓",
                }
            return {
                "ok": False,
                "error": f"Chua boc bang duoc ({stt_diag_err or 'khong tai duoc phu de/audio'}) — bam Thu lai!",
                "title": vtitle,
                "id": vid,
            }

        # 4. Day Card vao Google Sheets (Tab 3) + tu nap vao Super Brain
        card_payload = {
            "SourceType": src_type,
            "SourceUid": vid,
            "PlatformGroup": channel,
            "AuthorName": channel,
            "Title": vtitle,
            "SourceUrl": vurl,
            "RawTranscript": transcript,
            "FeedOrder": order_idx,
            "Status": "READY_FOR_AI",
            "VideoDuration": dur_str,
            "VideoUploadDate": up_date,
            "DriveMediaUrl": drive_media_url,
            "DriveSubUrl": drive_sub_url,
            "OwnerUserId": owner_uid,
        }
        push_res = call_gas(
            {
                "action": "pushCompletedVideoCard",
                "workerRole": "MEDFLOW_WORKER",
                "ownerUserId": owner_uid,
                "queueUuid": queue_uuid if total_cnt == 1 else "",
                "card": card_payload,
            },
            timeout=90,
            retries=3,
        )
        if not push_res.get("ok"):
            return {"ok": False, "error": f"Loi day bai len Sheets: {push_res.get('error')}", "title": vtitle, "id": vid}

        if push_res.get("duplicateBlocked"):
            log_cmd(f"[DAY WEB APP OK] Video trung lap da co san trong kho -> Bo qua.")
            return {
                "ok": True,
                "status": "SKIPPED",
                "id": vid,
                "title": vtitle,
                "cardUuid": push_res.get("existingCardUuid", ""),
                "note": "Da co san trong kho ✓",
            }

        card_uuid = str(push_res.get("cardUuid") or "")
        log_cmd(f"[DAY WEB APP OK] Da gui bai '{vtitle[:45]}' -> Day sang luong AI 11 Khoi chay ngam song song!")

        _transcript_for_py_ai = str(transcript_text or "")[:36000]
        _vtitle_for_py_ai = str(vtitle or "")

        def _run_bg_ai(c_uuid: str, q_uuid: str, pref_idx: int, title_short: str) -> None:
            # V17.8 ZERO-URLFETCH: Chay AI 11 Khoi TRUC TIEP bang Python Smart20KeyPool (0 ton han muc urlfetch cua Apps Script!)
            try:
                if len(_transcript_for_py_ai) >= 60 and CLOUD_KEY_POOL.ensure_loaded():
                    vid_prompt = "\n".join([
                        "Bạn là Giáo sư Bác sĩ Lâm sàng Cấp cao. Hãy chuyển bản bóc băng bài giảng Y khoa dưới đây thành trọn bộ PHÁC ĐỒ THỰC CHIẾN 11 KHỐI Y KHOA siêu sâu, chi tiết, đầy đủ định lượng mg/kg, ngưỡng cut-off, chống chỉ định và cờ đỏ.",
                        f'TIÊU ĐỀ BÀI GIẢNG: "{_vtitle_for_py_ai}"',
                        "QUY TẮC: Dòng 1 ghi `SPECIALTY: <Tên chuyên khoa tiếng Việt chuẩn>`, dòng 2 bắt đầu ngay `## KHỐI 1:` (KHÔNG lời chào, 100% tiếng Việt có dấu, có bảng Markdown chuẩn, KHÔNG dùng LaTeX `$...$`).",
                        "BẮT BUỘC đủ 11 tiêu đề `## KHỐI 1:` đến `## KHỐI 11:` (Tóm tắt, Kịch bản chi tiết theo mốc giờ/phần, 10 ý tưởng thực chiến, Sinh lý bệnh, Chẩn đoán/Phân độ, Phác đồ & Liều thuốc, CCĐ & Cờ đỏ, Checklist `- [ ]`, Thuật toán NẾU→THÌ + ELI5, Flashcard/Câu hỏi kiểm tra, 2 Ca bệnh OSCE).",
                        "",
                        "=== BẢN BÓC BĂNG GỐC ===",
                        _transcript_for_py_ai,
                    ])
                    ok_v11, md_v11, mod_v11, k_v11 = CLOUD_KEY_POOL.generate(
                        [{"text": vid_prompt}],
                        task_kind="DEEP_CLINICAL",
                        max_tokens=16384,
                        temperature=0.22,
                        timeout_sec=110,
                        task_label=f"Video AI: {_vtitle_for_py_ai[:22]}",
                    )
                    if ok_v11 and len(md_v11) >= 200:
                        det_sp_v = ""
                        m_spv = re.match(r"^\s*SPECIALTY\s*:\s*([^\n]+)\n+", md_v11, re.I)
                        if m_spv:
                            det_sp_v = m_spv.group(1).strip()[:50]
                            md_v11 = md_v11[m_spv.end():].strip()
                        sv_r = call_gas(
                            {
                                "action": "saveVideoAi11BlocksFromWorkerV178",
                                "workerRole": "MEDFLOW_CLOUD_WORKER",
                                "cardUuid": c_uuid,
                                "queueUuid": q_uuid,
                                "specialty": det_sp_v,
                                "modelUsed": f"{mod_v11} • Key #{k_v11} (Cloud 0-urlfetch)",
                                "reportMarkdown": md_v11,
                            },
                            timeout=90,
                            retries=2,
                        )
                        if sv_r.get("ok"):
                            log_cmd(f"[AI-PYTHON XONG] 11 Khoi ({mod_v11} • Key #{k_v11}) cho '{title_short}' ✓")
                            return
            except Exception as e_pyai:
                log_cmd(f"[AI-PYTHON FALLBACK] '{title_short}': {str(e_pyai)[:70]}")

            log_cmd(f"[AI-PYTHON DEFER] '{title_short}' se duoc Python AI Sweeper quet bu trong cung phien (0 ton urlfetch Apps Script).")

        if deferred_media_job and card_uuid:
            def _run_bg_upload(c_uuid: str, job_u: Dict[str, str], up_vkey: str) -> None:
                try:
                    m_url = upload_file_to_drive_resumable(
                        job_u["media_path"], job_u["media_name"], job_u["src_type"],
                        job_u["channel"], job_u["m_kind"], owner_uid=job_u["owner_uid"], track_vkey=up_vkey
                    )
                    s_url = ""
                    if job_u.get("sub_path") and os.path.isfile(job_u["sub_path"]):
                        s_url = upload_file_to_drive_resumable(
                            job_u["sub_path"], job_u["sub_name"], job_u["src_type"],
                            job_u["channel"], "SUB", owner_uid=job_u["owner_uid"]
                        )
                    if m_url or s_url:
                        call_gas({
                            "action": "attachCardMediaDriveLinks",
                            "cardUuid": c_uuid,
                            "driveMediaUrl": m_url,
                            "driveSubUrl": s_url,
                        }, timeout=45, retries=2)
                        log_cmd(f"[UP-NGAM XONG] Da gan link Drive ({job_u['m_kind']}) cho '{job_u['title_short']}' ✓")
                except Exception as e_up:
                    log_cmd(f"[UP-NGAM ERR] '{job_u.get('title_short', '')}': {e_up}")
                finally:
                    clear_active_video_progress(up_vkey)
                    shutil.rmtree(job_u["bg_dir"], ignore_errors=True)

            up_key = f"up_{track_vkey}"
            set_active_video_progress(
                up_key,
                id=vid, queueUuid=queue_uuid, playlistTitle=(playlist_title or channel or "")[:240], orderIdx=order_idx, totalCnt=total_cnt,
                title=vtitle[:240], ownerUid=owner_uid,
                phase=f"Up Drive ({deferred_media_job['m_kind']})", pct=5, downloadedMb=0.0, totalMb=0.0, speed="Google Drive", eta=""
            )
            ufut = UPLOAD_EXECUTOR.submit(_run_bg_upload, card_uuid, deferred_media_job, up_key)
            with AI_FUTURES_LOCK:
                AI_FUTURES.append(ufut)

        fut = AI_EXECUTOR.submit(_run_bg_ai, card_uuid, queue_uuid, ((order_idx - 1) * 3) % 18, vtitle[:45])
        with AI_FUTURES_LOCK:
            AI_FUTURES.append(fut)
            if len(AI_FUTURES) > 30:
                AI_FUTURES[:] = [x for x in AI_FUTURES if not x.done()]

        return {
            "ok": True,
            "status": "DONE",
            "id": vid,
            "title": vtitle,
            "cardUuid": card_uuid,
            "driveUrl": drive_media_url,
            "excelUrl": "",
            "note": "Da tai & boc bang xong ✓ (AI 11 Khoi dang viet song song!)",
        }
    finally:
        clear_active_video_progress(track_vkey)
        shutil.rmtree(work_dir, ignore_errors=True)


# -----------------------------------------------------------------------------
# XU LY 1 TASK HANG DOI (VIDEO DON HOAC CA PLAYLIST)
# -----------------------------------------------------------------------------
def process_queue_task(task: Dict[str, Any]) -> bool:
    qid = str(task.get("QueueUUID") or "").strip()
    url = str(task.get("Url") or "").strip()
    owner_uid = str(task.get("OwnerUserId") or "admin").strip().lower() or "admin"
    stream_type = str(task.get("StreamType") or "STREAM_1_FAST_SUB_DRIVE").upper()
    if not qid or not url:
        return False

    log_cmd(f"=== BAT DAU TASK [{stream_type}]: {url} ===")
    pl_title_hint = str(task.get("PlaylistTitle") or url).strip()
    set_hb(
        isBusy=True,
        activeQueueUuid=qid,
        activeQueueOwnerUid=owner_uid,
        activePhase=f"Bước 2/5: Đang chuẩn bị & quét danh sách '{pl_title_hint[:45]}'...",
        activeStepNum=2,
        activePercent=12,
        activeNote=url[:80],
    )
    probe_vkey = f"probe_{qid}"
    set_active_video_progress(
        probe_vkey,
        id="probe",
        queueUuid=qid,
        playlistTitle=pl_title_hint[:240],
        orderIdx=0,
        totalCnt=0,
        title=pl_title_hint[:240],
        ownerUid=owner_uid,
        phase="🔍 Đang đồng bộ & kiểm tra danh sách video...",
        pct=12,
        downloadedMb=0.0,
        totalMb=0.0,
        speed=("Android Worker" if IS_TERMUX else ("Home PC Worker" if IS_HOME_WORKER else "Cloud Worker 24/7")),
        eta="~5s",
    )
    try:
        send_heartbeat()
    except Exception:
        pass

    try:
        prepare_cookies()
    except Exception:
        pass
    comp_res = call_gas({"action": "getCompletedVideoIds", "workerRole": "MEDFLOW_WORKER", "ownerUserId": owner_uid}, timeout=45)
    completed_map = comp_res.get("completedMap") or {}

    # V9.8.4 FAST-RESUME: Neu Playlist da tung duoc quet & chi con 1 vai video PENDING/ERROR -> BO QUA buoc --flat-playlist 20 giay, vao tai NGAY trong 0.5s!
    cached_entries: List[Dict[str, Any]] = []
    try:
        prev_raw_arr = json.loads(str(task.get("PlaylistItemsJson") or "[]"))
        is_poisoned_prev = any(isinstance(pi, dict) and "/playlist?" in str(pi.get("url") or "").lower() for pi in (prev_raw_arr if isinstance(prev_raw_arr, list) else []))
        if isinstance(prev_raw_arr, list) and len(prev_raw_arr) >= 10 and not is_poisoned_prev:
            has_done = any(isinstance(pi, dict) and pi.get("status") in ("DONE", "SKIPPED") for pi in prev_raw_arr)
            has_pend = any(isinstance(pi, dict) and pi.get("status") not in ("DONE", "SKIPPED") for pi in prev_raw_arr)
            has_ytdlp_mark = any(isinstance(pi, dict) and pi.get("probedByWorker") for pi in prev_raw_arr)
            if has_done and has_pend and has_ytdlp_mark:
                for pi in prev_raw_arr:
                    if not isinstance(pi, dict):
                        continue
                    vid_c = str(pi.get("id") or "").strip()
                    u_c = str(pi.get("url") or (f"https://www.youtube.com/watch?v={vid_c}" if len(vid_c) == 11 else "")).strip()
                    if u_c:
                        cached_entries.append({
                            "id": vid_c,
                            "url": u_c,
                            "title": str(pi.get("title") or vid_c or u_c),
                            "duration": 0,
                            "channel": pl_title_hint,
                        })
    except Exception:
        cached_entries = []

    if cached_entries:
        pl_title = pl_title_hint
        pl_channel = pl_title_hint
        entries = cached_entries
        log_cmd(f"[FAST-RESUME] Bo qua quet lai {len(entries)} video — bat dau tai ngay cac video con thieu ✓")
    else:
        pl_title, pl_channel, entries = probe_playlist_entries(url)
    clear_active_video_progress(probe_vkey)
    if not entries:
        call_gas({
            "action": "updateVideoTaskProgress",
            "queueUuid": qid,
            "status": "ERROR",
            "currentStep": "Loi: Khong tim thay video nao tu link nay",
            "progressPercent": 100,
            "etaText": "Loi",
            "progressNote": "Kiem tra lai link hoac video da bi xoa/rieng tu.",
        })
        return False

    # Giu trang thai cu tu PlaylistItemsJson neu dang chay tiep (Resume)
    prev_by_id: Dict[str, Dict[str, Any]] = {}
    try:
        prev_arr = json.loads(str(task.get("PlaylistItemsJson") or "[]"))
        if isinstance(prev_arr, list):
            for pi in prev_arr:
                if isinstance(pi, dict) and pi.get("id") and "/playlist?" not in str(pi.get("url") or "").lower():
                    prev_by_id[str(pi["id"])] = pi
    except Exception:
        pass

    pl_items: List[Dict[str, Any]] = []
    dup_hits: List[Dict[str, Any]] = []
    for idx, e in enumerate(entries, start=1):
        vid = str(e.get("id") or f"v{idx}")
        done_info = completed_map.get(vid) if vid else None
        prev_it = prev_by_id.get(vid)
        if done_info and done_info.get("completedOnDrive") and stream_type != "STREAM_2_ARCHIVE":
            pl_items.append({
                "id": vid,
                "url": e["url"],
                "title": e["title"],
                "status": "DONE",
                "step": 5,
                "cardUuid": done_info.get("cardUuid", ""),
                "driveUrl": done_info.get("driveUrl", ""),
                "folderUrl": done_info.get("folderUrl", ""),
                "excelUrl": done_info.get("excelUrl", ""),
                "note": "Đã có đủ 11 Khối & Drive trong kho của bạn ✓",
            })
            dup_hits.append({"sourceUid": vid, "title": e["title"], "url": e["url"], "sourceType": detect_source_type(e["url"])})
        elif prev_it and prev_it.get("status") == "DONE" and done_info and done_info.get("cardUuid"):
            prev_it["cardUuid"] = done_info.get("cardUuid", prev_it.get("cardUuid", ""))
            prev_it["driveUrl"] = done_info.get("driveUrl", prev_it.get("driveUrl", ""))
            prev_it["folderUrl"] = done_info.get("folderUrl", prev_it.get("folderUrl", ""))
            pl_items.append(prev_it)
        else:
            pl_items.append({
                "id": vid,
                "url": e["url"],
                "title": e["title"],
                "status": "PENDING",
                "step": 1,
                "cardUuid": (prev_it or {}).get("cardUuid", ""),
                "driveUrl": (prev_it or {}).get("driveUrl", ""),
                "excelUrl": (prev_it or {}).get("excelUrl", ""),
                "note": "Cho xu ly tren Cloud...",
            })

    if dup_hits:
        call_gas({"action": "logDuplicateHits", "hits": dup_hits[:30]}, timeout=45, retries=1)

    total = len(entries)
    call_gas({
        "action": "updatePlaylistItems",
        "queueUuid": qid,
        "playlistTitle": pl_title or task.get("PlaylistTitle") or url,
        "items": pl_items,
        "currentStep": f"Buoc 2/5: Tim thay {total} video — Bat dau xu ly Cloud...",
        "progressPercent": 15,
        "etaText": f"~{max(1, total)} phut",
        "progressNote": f"Cloud Worker (GitHub Actions + Groq Whisper) dang xu ly {total} video",
    })

    timed_out_gracefully = False
    err_count = 0
    done_count = 0
    processed_this_slice = 0
    last_card_uuid = ""

    pending_indices: List[int] = []
    for i, entry in enumerate(entries):
        if pl_items[i].get("status") in ("DONE", "SKIPPED"):
            done_count += 1
        else:
            pending_indices.append(i)

    batch_sz = HOME_PARALLEL_DL if IS_HOME_WORKER else CLOUD_PARALLEL_DL
    # V16.6: Tai XONG HOAN CHINH Playlist hien tai roi moi chuyen sang Playlist #2 (chi cat phien khi Playlist > 60 video hoac sap het 45p!)
    slice_cap = 60 if total > 60 else len(pending_indices)

    def _run_one_slot(idx_slot: int) -> Tuple[int, Dict[str, Any]]:
        ent = entries[idx_slot]
        o_idx = idx_slot + 1
        with PL_UPDATE_LOCK:
            pl_items[idx_slot]["status"] = "DOWNLOADING"
            pl_items[idx_slot]["step"] = 2
            pl_items[idx_slot]["note"] = f"Turbo Worker ({batch_sz} luong) dang tai & boc bang..."
        r_one = process_single_video(qid, stream_type, ent, o_idx, total, owner_uid=owner_uid, playlist_title=pl_title)
        return idx_slot, r_one

    ptr = 0
    while ptr < len(pending_indices):
        if CANCEL_REQUESTED or SYSTEM_PAUSED:
            log_cmd("[HE THONG] Nhan lenh Tam Dung / Huy tu Web App -> Dung an toan!")
            break
        if total > 60 and processed_this_slice >= slice_cap:
            log_cmd(f"[FAIR-QUEUE] Da xong lo {processed_this_slice} video cua playlist lon -> Chuyen luot cong bang sang playlist/User khac (tu quay lai)...")
            timed_out_gracefully = True
            break
        if (not IS_HOME_WORKER) and remaining_runtime_sec() < 300:
            log_cmd("[HE THONG] Gan het thoi gian 1 phien GitHub Actions (45p) -> Luu tien do & ban giao phien ke tiep!")
            timed_out_gracefully = True
            break

        remain_slice = (slice_cap - processed_this_slice) if total > 60 else batch_sz
        take_n = max(1, min(batch_sz, remain_slice, len(pending_indices) - ptr))
        cur_batch = pending_indices[ptr : ptr + take_n]
        ptr += take_n

        first_o = cur_batch[0] + 1
        last_o = cur_batch[-1] + 1
        lbl_range = f"#{first_o}" if take_n == 1 else f"#{first_o}–#{last_o} ({take_n} luong)"
        base_pct = int(15 + (done_count / max(1, total)) * 80)
        rem_cnt = max(0, total - done_count)
        set_hb(
            isBusy=True,
            activeQueueUuid=qid,
            activePhase=f"Đang tải [{pl_title[:36]}] {lbl_range}/{total} (còn {rem_cnt} vid)...",
            activeStepNum=2,
            activePercent=min(95, base_pct),
            activeEta=f"Con {rem_cnt} vid",
        )

        if take_n > 1:
            with ThreadPoolExecutor(max_workers=take_n, thread_name_prefix="mf_dl") as dl_pool:
                futs = [dl_pool.submit(_run_one_slot, idx_s) for idx_s in cur_batch]
                batch_results = [f.result() for f in as_completed(futs)]
        else:
            batch_results = [_run_one_slot(cur_batch[0])]

        for idx_s, res in batch_results:
            processed_this_slice += 1
            item = pl_items[idx_s]
            if res.get("ok"):
                st_r = res.get("status", "DONE")
                item["status"] = st_r
                item["step"] = 5 if st_r in ("DONE", "SKIPPED") else 4
                item["cardUuid"] = res.get("cardUuid", item.get("cardUuid", ""))
                item["driveUrl"] = res.get("driveUrl", item.get("driveUrl", ""))
                if res.get("folderUrl"):
                    item["folderUrl"] = res.get("folderUrl", "")
                item["excelUrl"] = res.get("excelUrl", item.get("excelUrl", ""))
                item["note"] = res.get("note", "Hoan tat ✓")
                if item["cardUuid"]:
                    last_card_uuid = item["cardUuid"]
                done_count += 1
                if stream_type == "STREAM_2_ARCHIVE":
                    with STATE_LOCK:
                        HEARTBEAT_STATE["stream2Count"] = int(HEARTBEAT_STATE.get("stream2Count", 0)) + 1
                else:
                    with STATE_LOCK:
                        HEARTBEAT_STATE["stream1Count"] = int(HEARTBEAT_STATE.get("stream1Count", 0)) + 1
            else:
                err_count += 1
                item["status"] = "MEMBERS_ONLY" if res.get("isMembersOnly") else "ERROR"
                item["step"] = 2
                item["note"] = str(res.get("error") or "Loi tai video")[:220]

        pct_after = min(98, int(15 + (done_count / max(1, total)) * 83))
        call_gas({
            "action": "updatePlaylistItems",
            "queueUuid": qid,
            "status": "PROCESSING",
            "items": pl_items,
            "cardUuid": last_card_uuid,
            "currentStep": f"Turbo {WORKER_VERSION}: Xong {done_count}/{total} vid • Con {max(0, total - done_count)} vid ({batch_sz} luong)",
            "progressPercent": pct_after,
            "etaText": f"Con {max(0, total - done_count)} vid",
        }, retries=1)

        if CLOUD_PACING_SEC > 0 and ptr < len(pending_indices) and not CANCEL_REQUESTED and not SYSTEM_PAUSED:
            time.sleep(CLOUD_PACING_SEC)

    if timed_out_gracefully or SYSTEM_PAUSED:
        call_gas({
            "action": "updatePlaylistItems",
            "queueUuid": qid,
            "status": "PENDING",
            "items": pl_items,
            "currentStep": f"Tam dung / Ban giao phien ke tiep ({done_count}/{total} video da xong)",
            "progressPercent": min(95, int((done_count / max(1, total)) * 100)),
            "etaText": "Tu chay tiep...",
            "progressNote": "Cloud Worker se tu dong tiep tuc phan con lai!",
        })
        return timed_out_gracefully

    final_st = "PARTIAL_ERROR" if err_count > 0 else "DONE"
    call_gas({
        "action": "updatePlaylistItems",
        "queueUuid": qid,
        "status": final_st,
        "items": pl_items,
        "currentStep": "Buoc 5/5: Hoan tat 100% tren Cloud ✓" if err_count == 0 else f"Xong {done_count}/{total} (Con {err_count} video loi)",
        "progressPercent": 100,
        "etaText": "Da xong ✓" if err_count == 0 else "Can thu lai",
        "progressNote": f"Cloud Worker hoan tat: {done_count} xong, {err_count} loi.",
    })
    if last_card_uuid:
        call_gas({"action": "updateVideoTaskProgress", "queueUuid": qid, "resultCardUuid": last_card_uuid}, retries=1)
    return False


def trigger_self_continuation() -> None:
    gh_tok = (os.environ.get("GH_DISPATCH_TOKEN") or os.environ.get("GITHUB_TOKEN") or "").strip()
    gh_repo = (os.environ.get("GITHUB_REPOSITORY") or "").strip()
    chained_ok = False
    if gh_tok and gh_repo:
        try:
            wf_chain = "medflow-doc-worker.yml" if WORKER_SCOPE == "DOCS" else "medflow-cloud-worker.yml"
            url = f"https://api.github.com/repos/{gh_repo}/actions/workflows/{wf_chain}/dispatches"
            r = requests.post(
                url,
                headers={
                    "Authorization": f"Bearer {gh_tok}",
                    "Accept": "application/vnd.github+json",
                    "X-GitHub-Api-Version": "2022-11-28",
                },
                json={"ref": "main", "inputs": {"trigger_reason": "self_chain_continuation"}},
                timeout=20,
            )
            log_cmd(f"[HE THONG] Tu kich hoat phien Cloud ke tiep (HTTP {r.status_code}).")
            if r.status_code in (200, 201, 204):
                chained_ok = True
        except Exception as e:
            log_cmd(f"[WARNING] Direct self-chain that bai ({e}) -> Thu qua Apps Script Server...")
    if not chained_ok:
        try:
            res_c = call_gas(
                {"action": "triggerCloudWorkerNow", "workerRole": "MEDFLOW_CLOUD_WORKER", "reason": "worker_self_chain"},
                timeout=30,
                retries=1,
            )
            if res_c.get("ok"):
                log_cmd("[HE THONG] Da kich hoat phien Cloud ke tiep thanh cong qua Apps Script ✓")
            else:
                log_cmd(f"[WARNING] Khong tu chain duoc qua Apps Script ({res_c.get('error', '')[:80]})")
        except Exception as e2:
            log_cmd(f"[WARNING] Self-chain GAS fallback loi: {e2}")


def wait_for_internet(max_wait_sec: int = 180) -> bool:
    """Doi Wi-Fi/4G san sang khi dien thoai vua khoi dong lai hoac bat lai Termux (0 vang loi DNS)."""
    deadline = time.time() + max_wait_sec
    warned = False
    while time.time() < deadline:
        try:
            r = requests.get("https://clients3.google.com/generate_204", timeout=5)
            if r.status_code in (200, 204):
                if warned:
                    log_cmd("[MANG OK] Da ket noi lai Internet thanh cong -> Tu dong chay tiep!")
                return True
        except Exception:
            if not warned:
                log_cmd("[CHO MANG] Dang cho Wi-Fi / 4G on dinh tren dien thoai...")
                warned = True
        time.sleep(4)
    return False


def cleanup_stale_temp_dirs(max_age_hours: float = 6.0) -> int:
    """Tu dong don sach thu muc tam mf_vid_* / mf_up_* cu (>6h) moi 24h de bo nho dien thoai khong bao gio day."""
    cleaned = 0
    tmp_root = tempfile.gettempdir()
    cutoff = time.time() - (max_age_hours * 3600.0)
    try:
        for name in os.listdir(tmp_root):
            if not (name.startswith("mf_vid_") or name.startswith("mf_up_")):
                continue
            full = os.path.join(tmp_root, name)
            try:
                if os.path.isdir(full) and os.path.getmtime(full) < cutoff:
                    shutil.rmtree(full, ignore_errors=True)
                    cleaned += 1
            except Exception:
                pass
    except Exception:
        pass
    if cleaned > 0:
        log_cmd(f"[DON RAC] Da tu dong xoa {cleaned} thu muc tam cu -> Giai phong bo nho dien thoai ✓")
    return cleaned




# ==============================================================================
# V17.2 PRO (PHASE 2): 20-KEY SMART POOL + CLOUD OVERNIGHT 100 TOPICS & 100 PDFs
# ==============================================================================
class Smart20KeyPool:
    """Quan ly thong minh 18-20 API Key Gemini khong trung lap, tu ne 429/403 & uu tien Best Model."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.keys: List[str] = []
        self.vision_prompt: str = ""
        self.cooldown_until: Dict[Tuple[int, str], float] = {}
        self.model_429_cnt: Dict[str, int] = {}
        self.dead_keys: set = set()
        self.key_endpoint: Dict[int, str] = {}
        self.rr_cursor: int = 0
        self.loaded_at: float = 0.0
        self.disc_loaded_at: float = 0.0
        self.disc_refreshing: bool = False
        # V20.14 ZERO-WAIT SEED: San sang ngay dan model 2026 da khoa (0ms cho do model, tu dong cap nhat ngam!)
        self.disc_elite: List[str] = ["gemini-4-hydrogen", "gemini-3.8-flash", "gemini-3.7-flash", "gemini-3.6-flash", "gemini-3.5-flash", "gemini-3-flash-preview"]
        self.disc_lite: List[str] = ["gemini-3.5-flash-lite", "gemini-3.1-flash-lite", "gemini-2.5-flash-lite"]
        self.disc_gemma: List[str] = ["gemma-4-31b-it", "gemma-4-26b-it"]
        self.disc_vision_bonus: List[str] = ["gemini-robotics-er-2-preview"]
        self.last_call_ts: Dict[Tuple[int, str], float] = {}
        self.model_penalty_until: Dict[str, float] = {}
        self.active_tasks: Dict[int, Dict[str, Any]] = {}
        self.usage_cnt: Dict[int, int] = {}

    def get_live_snapshot(self) -> List[Dict[str, Any]]:
        now_t = time.time()
        out: List[Dict[str, Any]] = []
        with self.lock:
            for idx in range(len(self.keys)):
                act = self.active_tasks.get(idx)
                if act:
                    out.append({"i": idx + 1, "st": "RUN", "m": act.get("m", ""), "t": act.get("t", "Đang chạy"), "u": self.usage_cnt.get(idx, 0), "cd": 0})
                elif idx in self.dead_keys:
                    out.append({"i": idx + 1, "st": "ERR", "m": "", "t": "Lỗi 403/Auth", "u": self.usage_cnt.get(idx, 0), "cd": 0})
                else:
                    # V20.1 ACCURATE MULTI-MODEL HEALTH: Chi bao 429 khi CA model chinh LAN Flash Lite (500 RPD) deu dang nghi!
                    track_mods = (self.disc_elite[:2] + self.disc_lite[:2]) or ["gemini-3.8-flash", "gemini-3.5-flash-lite"]
                    cool_cnt = 0
                    min_cd = 0
                    for tm in track_mods:
                        u_t = self.cooldown_until.get((idx, tm), 0.0)
                        if u_t > now_t:
                            cool_cnt += 1
                            rem_c = int(u_t - now_t)
                            min_cd = rem_c if min_cd == 0 else min(min_cd, rem_c)
                    pct_avail = int(round(((len(track_mods) - cool_cnt) / max(1, len(track_mods))) * 100))
                    if cool_cnt >= len(track_mods):
                        out.append({"i": idx + 1, "st": "429", "m": "", "t": f"Nghỉ 429 ({min_cd}s)", "u": self.usage_cnt.get(idx, 0), "cd": min_cd, "pct": 0})
                    else:
                        lbl_st = "Sẵn sàng" if cool_cnt == 0 else f"Sẵn sàng ({pct_avail}% • Lite còn)"
                        out.append({"i": idx + 1, "st": "OK", "m": "", "t": lbl_st, "u": self.usage_cnt.get(idx, 0), "cd": 0, "pct": pct_avail})
        return out

    def ensure_loaded(self, force: bool = False) -> bool:
        if self.keys and not force and (time.time() - self.loaded_at < 600):
            return True
        res = call_gas({"action": "fetchWorkerAiKeyPoolV172", "workerRole": "MEDFLOW_CLOUD_WORKER"}, timeout=35, retries=2)
        if res.get("ok") and isinstance(res.get("keys"), list) and res["keys"]:
            with self.lock:
                self.keys = [str(k).strip() for k in res["keys"] if str(k).strip()]
                if res.get("visionOcrPrompt"):
                    self.vision_prompt = str(res["visionOcrPrompt"])
                self.loaded_at = time.time()
            log_cmd(f"[20-KEY POOL] Da nap thanh cong {len(self.keys)} Gemini API Keys tu May Chu ✓")
            return True
        return False

    def _build_url(self, model_name: str, api_key: str, mode: str) -> str:
        cm = model_name.strip().replace("models/", "")
        if mode == "vertex":
            return f"https://aiplatform.googleapis.com/v1/publishers/google/models/{cm}:generateContent?key={api_key}"
        return f"https://generativelanguage.googleapis.com/v1beta/models/{cm}:generateContent?key={api_key}"

    def _get_ordered_models(self, base_models: List[str]) -> List[str]:
        now_t = time.time()
        with self.lock:
            return sorted(base_models, key=lambda m: (1 if self.model_penalty_until.get(m, 0.0) > now_t else 0, self.model_429_cnt.get(m, 0) if self.model_penalty_until.get(m, 0.0) > now_t else 0))

    def discover_live_models(self, sync_wait: bool = False) -> None:
        if self.disc_loaded_at > 0 and (time.time() - self.disc_loaded_at < 21600):
            return
        if not self.keys or self.disc_refreshing:
            return
        if not sync_wait:
            self.disc_refreshing = True
            threading.Thread(target=self._discover_live_models_bg, daemon=True, name="mf_disc_models").start()
            return
        self._discover_live_models_bg()

    def _discover_live_models_bg(self) -> None:
        try:
            self._discover_live_models_core()
        finally:
            self.disc_refreshing = False

    def _discover_live_models_core(self) -> None:
        if not self.keys:
            return
        probe_k = next((k for k in self.keys if k and not k.startswith("AQ.")), self.keys[0])
        found: List[str] = []
        try:
            r = requests.get(
                f"https://generativelanguage.googleapis.com/v1beta/models?pageSize=100&key={probe_k}",
                timeout=12,
            )
            if r.status_code == 200:
                for m in (r.json().get("models") or []):
                    meths = m.get("supportedGenerationMethods") or []
                    if "generateContent" not in meths:
                        continue
                    slug = str(m.get("name") or "").replace("models/", "").strip()
                    if not slug:
                        continue
                    if re.search(r"tts|image|imagen|veo|lyria|genie|banana|embedding|aqa|bison|gecko|learnlm|computer-use|deep-research|-live|native-audio|decision|omni|antigravity", slug, re.I):
                        continue
                    if re.match(r"^(?:gemini-1\.|gemini-2\.0-|gemini-2\.5-pro|gemini-3\.1-pro|gemini-4-(?:neon|carbon|argon))", slug, re.I) or slug.lower().endswith("-latest"):
                        continue
                    if slug not in found:
                        found.append(slug)
        except Exception:
            pass

        pool = found if found else [
            "gemini-4-hydrogen", "gemini-3.8-flash", "gemini-3.6-flash", "gemini-3-flash-preview", "gemini-2.5-flash",
            "gemini-3.5-flash-lite", "gemini-3.1-flash-lite", "gemini-2.5-flash-lite", "gemini-robotics-er-2-preview",
            "gemma-4-31b-it", "gemma-4-26b-it", "gemma-3-27b-it",
        ]

        def _r_elite(s: str) -> int:
            l = s.lower()
            if "hydrogen" in l: return 100
            if re.search(r"gemini-4.*flash", l): return 98
            if re.search(r"gemini-3\.8-flash(?!.*lite)", l): return 96
            if re.search(r"gemini-3\.7-flash(?!.*lite)", l): return 94
            if re.search(r"gemini-3\.6-flash(?!.*lite)", l): return 92
            if re.search(r"gemini-3\.5-flash(?!.*lite)", l): return 90
            if re.search(r"gemini-3(\.0)?-flash(?!.*lite)", l): return 86
            if re.search(r"gemini-2\.5-flash(?!.*lite)", l): return 80
            return 0

        def _r_lite(s: str) -> int:
            l = s.lower()
            if "3.5-flash-lite" in l: return 100
            if "3.1-flash-lite" in l: return 95
            if "flash-lite" in l and "2.5" not in l: return 90
            if "2.5-flash-lite" in l: return 80
            return 0

        def _r_gemma(s: str) -> int:
            l = s.lower()
            if "gemma-4-31b" in l: return 100
            if "gemma-4-26b" in l: return 95
            if "gemma-4" in l: return 90
            if "gemma-3-27b" in l: return 80
            if l.startswith("gemma-"): return 60
            return 0

        elite = sorted([s for s in pool if _r_elite(s) > 0], key=_r_elite, reverse=True)
        lite = sorted([s for s in pool if _r_lite(s) > 0], key=_r_lite, reverse=True)
        gemma = sorted([s for s in pool if _r_gemma(s) > 0], key=_r_gemma, reverse=True)
        vbon = [s for s in pool if "robotics" in s.lower()]
        acct = set(elite + lite + gemma + vbon)
        for s in pool:
            if s not in acct:
                if "lite" in s.lower(): lite.append(s)
                elif "gemma" in s.lower(): gemma.append(s)
                else: elite.append(s)

        self.disc_elite = elite
        self.disc_lite = lite
        self.disc_gemma = gemma
        self.disc_vision_bonus = vbon
        self.disc_loaded_at = time.time()
        log_cmd(f"[V20.0 MODEL DISCOVERY] Elite={elite[:4]} | Lite(500RPD)={lite[:3]} | Gemma(14.4K)={gemma[:2]} ✓")

    def _min_spacing_sec(self, model_name: str) -> float:
        l = str(model_name or "").lower()
        if l.startswith("gemma-4"): return 2.2      # 30 RPM
        if "flash-lite" in l: return 4.2            # 15 RPM
        return 12.5                                 # 5 RPM Elite

    def _lane_order(self, n: int, task_kind: str) -> List[int]:
        # V20.6 MODEL-TIER x ALL 18 KEYS FULL MATRIX:
        # Dung DU 18/18 Key cho MOI tac vu voi diem xuat phat lech pha theo Worker (Web=0, Video=6, Doc=12) -> 0 dam chan, 100% cong suat!
        scope_off = 6 if WORKER_SCOPE == "VIDEO" else (12 if WORKER_SCOPE == "DOCS" else 0)
        start = (scope_off + self.rr_cursor) % max(1, n)
        return [(start + off) % n for off in range(n)]

    def _claim_key_index(self, model_name: str, tried: set, task_kind: str = "DEEP_CLINICAL") -> int:
        now_t = time.time()
        min_sp = self._min_spacing_sec(model_name)
        with self.lock:
            n = len(self.keys)
            if n == 0:
                return -1
            ordered = self._lane_order(n, task_kind)
            self.rr_cursor = (self.rr_cursor + 1) % max(1, n)
            # Uu tien 1: Key KHONG cooldown & da qua khoang gian RPM an toan!
            for idx in ordered:
                if idx in self.dead_keys or idx in tried:
                    continue
                if self.cooldown_until.get((idx, model_name), 0.0) <= now_t and (now_t - self.last_call_ts.get((idx, model_name), 0.0)) >= min_sp:
                    self.last_call_ts[(idx, model_name)] = now_t
                    return idx
            # Uu tien 2: Key KHONG cooldown (du vua goi gan day)
            for idx in ordered:
                if idx in self.dead_keys or idx in tried:
                    continue
                if self.cooldown_until.get((idx, model_name), 0.0) <= now_t:
                    self.last_call_ts[(idx, model_name)] = now_t
                    return idx
            return -1

    def generate(
        self,
        parts: List[Dict[str, Any]],
        task_kind: str = "DEEP_CLINICAL",
        max_tokens: int = 16384,
        temperature: float = 0.22,
        json_mode: bool = False,
        timeout_sec: int = 90,
        task_label: str = "",
        on_try_model: Any = None,
        max_wall_sec: float = 0.0,
    ) -> Tuple[bool, str, str, int]:
        if not self.ensure_loaded():
            return (False, "Khong lay duoc danh sach Gemini API Key tu Server.", "", 0)

        self.discover_live_models()
        gemma4_only = [m for m in self.disc_gemma if m.lower().startswith("gemma-4")]
        if task_kind == "VISION_OCR":
            # V20.6 MAX-CAPACITY OCR: 500-RPD Flash Lite (18,000+ RPD!) -> Robotics -> Gemma 4 Multimodal (518,400 RPD!) -> Elite (cuoi cung)
            base_models = list(dict.fromkeys(self.disc_lite + self.disc_vision_bonus + gemma4_only + self.disc_elite))
        elif task_kind == "AUDIO_STT":
            base_models = list(dict.fromkeys(self.disc_lite + self.disc_elite))
        else:
            # V20.6 ELITE QUALITY FIRST (11 Khoi): Hydrogen -> 3.8 Flash -> 3.6 Flash -> 3 Flash (1,440 RPD) -> Lite (18,000 RPD) -> Gemma 4
            base_models = list(dict.fromkeys(self.disc_elite + self.disc_lite + self.disc_gemma))
            if json_mode:
                base_models = [m for m in base_models if not m.startswith("gemma-")]

        last_err = "Het API Key kha dung"
        total_passes = 2 if task_kind == "DEEP_CLINICAL" else 1
        wall_deadline = (time.time() + max_wall_sec) if max_wall_sec > 0 else 0.0

        for pass_no in range(total_passes):
            if pass_no > 0:
                log_cmd(f"[20-KEY POOL] Tam nghi 18s cho cua so RPM phuc hoi roi thu vong 2 du {len(self.keys)} Key...")
                time.sleep(18)
            ladder = self._get_ordered_models(base_models)
            for m_i_cb, model_nm in enumerate(ladder):
                if wall_deadline and time.time() > wall_deadline:
                    break
                if callable(on_try_model):
                    try:
                        on_try_model(model_nm, m_i_cb + 1, len(ladder), pass_no + 1)
                    except Exception:
                        pass
                tried_keys: set = set()
                is_gemma = model_nm.startswith("gemma-")
                max_tries_on_model = len(self.keys)
                model_503_hits = 0
                for _ in range(max_tries_on_model):
                    if model_503_hits >= 2 or (wall_deadline and time.time() > wall_deadline):
                        break
                    k_idx = self._claim_key_index(model_nm, tried_keys, task_kind)
                    if k_idx < 0:
                        break
                    tried_keys.add(k_idx)
                    api_key = self.keys[k_idx]
                    is_aq = api_key.startswith("AQ.")
                    ep_modes = (
                        [self.key_endpoint[k_idx], ("aistudio" if self.key_endpoint[k_idx] == "vertex" else "vertex")]
                        if (is_aq and k_idx in self.key_endpoint)
                        else (["aistudio", "vertex"] if is_aq else ["aistudio"])
                    )
                    gen_cfg: Dict[str, Any] = {
                        "temperature": temperature,
                        "maxOutputTokens": min(8192, max_tokens) if is_gemma else max_tokens,
                    }
                    if json_mode and not is_gemma:
                        gen_cfg["responseMimeType"] = "application/json"
                    if re.match(r"^gemini-(?:2\.5|3|4)", model_nm, re.I):
                        if task_kind in ("VISION_OCR", "AUDIO_STT"):
                            gen_cfg["thinkingConfig"] = {"thinkingBudget": 0}
                        elif ("lite" not in model_nm.lower()) and task_kind == "DEEP_CLINICAL":
                            gen_cfg["thinkingConfig"] = {"thinkingBudget": 1536}

                    send_parts = parts
                    if is_gemma:
                        send_parts = [{"text": str(p["text"])[:17500]} if (isinstance(p, dict) and "text" in p and len(str(p["text"])) > 17500) else p for p in parts]
                        gen_cfg["maxOutputTokens"] = min(4096, max_tokens)
                    body = {"contents": [{"role": "user", "parts": send_parts}], "generationConfig": gen_cfg}
                    lbl_live = task_label or ("OCR Ảnh" if task_kind == "VISION_OCR" else "AI 11 Khối")
                    with self.lock:
                        self.active_tasks[k_idx] = {"m": model_nm, "t": lbl_live[:36]}
                    try:
                        for ep_m in ep_modes:
                            if ep_m == "vertex" and is_gemma:
                                continue
                            try:
                                r = requests.post(self._build_url(model_nm, api_key, ep_m), json=body, timeout=timeout_sec)
                                code = r.status_code
                                if code == 200:
                                    data = r.json()
                                    cands = data.get("candidates") or []
                                    pts = (((cands[0].get("content") or {}).get("parts")) if cands else []) or []
                                    txt = "".join(str(p.get("text") or "") for p in pts if isinstance(p, dict) and not p.get("thought")).strip()
                                    if txt:
                                        with self.lock:
                                            self.key_endpoint[k_idx] = ep_m
                                            self.usage_cnt[k_idx] = self.usage_cnt.get(k_idx, 0) + 1
                                        return (True, txt, model_nm, k_idx + 1)
                                    last_err = f"Key #{k_idx + 1} ({model_nm}) tra ve rong"
                                    break
                                b_txt = (r.text or "")[:240]
                                last_err = f"Key #{k_idx + 1} HTTP {code} ({model_nm})"
                                if code == 429:
                                    is_daily = bool(re.search(r"per[_\s-]?day|daily|limit:\s*0|RequestsPerDay", b_txt, re.I))
                                    with self.lock:
                                        self.cooldown_until[(k_idx, model_nm)] = time.time() + (3600.0 if is_daily else 65.0)
                                        self.model_429_cnt[model_nm] = self.model_429_cnt.get(model_nm, 0) + 1
                                        self.model_penalty_until[model_nm] = time.time() + (900.0 if is_daily else 90.0)
                                    break
                                if code == 400 and is_gemma and task_kind == "VISION_OCR":
                                    model_503_hits = 99
                                    with self.lock:
                                        self.model_penalty_until[model_nm] = time.time() + 1800.0
                                    break
                                if code == 400 and "thinking" in b_txt.lower() and "thinkingConfig" in gen_cfg:
                                    gen_cfg.pop("thinkingConfig", None)
                                    continue
                                if code in (401, 403):
                                    if is_aq and ep_m == ep_modes[0] and len(ep_modes) > 1:
                                        continue
                                    if re.search(r"api_key_invalid|api key not valid|expired|suspended", b_txt, re.I):
                                        with self.lock:
                                            self.dead_keys.add(k_idx)
                                    break
                                if code in (404, 503, 502, 500):
                                    # V20.1 FAST-SKIP 503/404: Danh dau model tam qua tai/khong kha dung de nhay sang model ke tiep ngay!
                                    model_503_hits += 1
                                    with self.lock:
                                        self.model_429_cnt[model_nm] = self.model_429_cnt.get(model_nm, 0) + (5 if code == 404 else 2)
                                        self.model_penalty_until[model_nm] = time.time() + (1800.0 if code == 404 else 180.0)
                                    break
                            except Exception as e_req:
                                last_err = f"Key #{k_idx + 1} ({model_nm}): {str(e_req)[:80]}"
                                break
                    finally:
                        with self.lock:
                            self.active_tasks.pop(k_idx, None)
        # V19.9 EMERGENCY GROQ 70B FALLBACK (khi ca 18 Key Gemini cham tran ngay 429 truoc 15:00!)
        if task_kind == "DEEP_CLINICAL" and (not json_mode) and GROQ_API_KEY:
            txt_p = "\n\n".join(str(p.get("text") or "") for p in parts if isinstance(p, dict) and p.get("text")).strip()
            if txt_p:
                g_cands = ["openai/gpt-oss-120b", "meta-llama/llama-4-scout-17b-16e-instruct", "llama-3.1-8b-instant"]
                try:
                    rm = requests.get("https://api.groq.com/openai/v1/models", headers={"Authorization": f"Bearer {GROQ_API_KEY}"}, timeout=8)
                    if rm.status_code == 200:
                        live_g = [str(m.get("id") or "") for m in (rm.json().get("data") or []) if m.get("id") and not re.search(r"whisper|guard|tts|playai|orpheus|safeguard|embed", str(m.get("id")), re.I)]
                        if live_g:
                            g_cands = [x for x in g_cands if x in live_g] + [x for x in live_g if x not in g_cands]
                except Exception:
                    pass
                for gm in g_cands[:3]:
                    try:
                        rg = requests.post(
                            "https://api.groq.com/openai/v1/chat/completions",
                            headers={"Authorization": f"Bearer {GROQ_API_KEY}", "Content-Type": "application/json"},
                            json={"model": gm, "messages": [{"role": "user", "content": txt_p[:28000]}], "temperature": temperature, "max_tokens": min(8192, max_tokens)},
                            timeout=90,
                        )
                        if rg.status_code == 200:
                            gd = rg.json()
                            gtxt = str((((gd.get("choices") or [{}])[0].get("message") or {}).get("content")) or "").strip()
                            if len(gtxt) >= 120:
                                log_cmd(f"[GROQ-FALLBACK OK] Da cuu bai bang groq/{gm} khi 18 Key Gemini cham 429 ✓")
                                return (True, gtxt, f"groq/{gm}", 0)
                    except Exception:
                        pass
        return (False, last_err, "", 0)


CLOUD_KEY_POOL = Smart20KeyPool()


def process_cloud_topic_batch(task: Dict[str, Any]) -> bool:
    """V17.2: Viet tron bo 11 Khoi EBM chuan sau cho 1 Chu De trong hang doi 100 Chu De xuyen dem."""
    bid = str(task.get("BatchUUID") or "").strip()
    title = str(task.get("Title") or "").strip()
    spec = str(task.get("Specialty") or "").strip()
    req = str(task.get("Requirement") or "").strip()
    owner_uid = str(task.get("OwnerUserId") or "admin").strip().lower() or "admin"
    if not bid or not title:
        return False

    log_cmd(f"[CLOUD-TOPIC] Bat dau viet 11 Khoi xuyen dem: '{title[:65]}'...")
    set_hb(isBusy=True, activeQueueUuid=bid, activeQueueOwnerUid=owner_uid, activePhase=f"✍️ Cloud AI đang viết 11 Khối: {title[:48]}...", activePercent=35)
    call_gas({
        "action": "updateCloudBatchTaskProgress",
        "workerRole": "MEDFLOW_CLOUD_WORKER",
        "batchUuid": bid,
        "status": "PROCESSING",
        "progressPercent": 30,
        "currentStep": "Đang biên soạn 11 Khối Y khoa bằng Best Model (20-Key Pool)...",
    }, retries=1)

    is_text_doc = str(task.get("TaskType") or "").upper() == "TEXT_CLOUD_11K"
    doc_raw_text = ""
    doc_file_url = ""
    if is_text_doc:
        cp_t: Dict[str, Any] = {}
        try:
            cp_t = json.loads(str(task.get("CheckpointJson") or "{}"))
        except Exception:
            cp_t = {}
        doc_file_url = str(cp_t.get("fileUrl") or "")
        doc_raw_text = str(cp_t.get("inlinePreview") or "")
        fid_t = str(task.get("DriveFileId") or "").strip()
        if fid_t and not doc_raw_text:
            dl_t = call_gas({"action": "getCloudPdfDownloadAuth", "workerRole": "MEDFLOW_CLOUD_WORKER", "ownerUserId": owner_uid, "fileId": fid_t}, timeout=35, retries=2)
            tok_t = str(dl_t.get("accessToken") or "").strip() if dl_t.get("ok") else ""
            if tok_t:
                try:
                    rt = requests.get(f"https://www.googleapis.com/drive/v3/files/{fid_t}?alt=media", headers={"Authorization": f"Bearer {tok_t}"}, timeout=60)
                    if rt.status_code == 200:
                        doc_raw_text = rt.text
                except Exception:
                    pass
        if len(doc_raw_text) > 36000:
            chunks_t = [doc_raw_text[i:i + 28000] for i in range(0, min(len(doc_raw_text), 196000), 28000)]
            dist_t: List[str] = []
            for ci_t, ch_t in enumerate(chunks_t):
                ok_dt, d_tx, _, _ = CLOUD_KEY_POOL.generate(
                    [{"text": f'Trích xuất ĐẦY ĐỦ 100% định lượng, phân độ, liều thuốc mg/kg, tiêu chuẩn chẩn đoán, CCĐ, cờ đỏ từ PHẦN {ci_t + 1}/{len(chunks_t)} của tài liệu "{title}":\n\n{ch_t}'}],
                    task_kind="DEEP_CLINICAL",
                    max_tokens=6144,
                    temperature=0.15,
                    timeout_sec=95,
                )
                dist_t.append(f"=== CHẶNG {ci_t + 1}/{len(chunks_t)} ===\n" + (d_tx if ok_dt else ch_t[:4500]))
            doc_raw_text = "\n\n".join(dist_t)[:42000]

    prompt = "\n".join([
        "Bạn là Giáo sư Bác sĩ Lâm sàng Cấp cao chuyên biên soạn Phác đồ & Giáo trình Y khoa chuẩn chứng cứ (BYT VN, WHO, ESC, AAP, AHA, ASE, UpToDate).",
        (f'NHIỆM VỤ: Tổng hợp TOÀN BỘ tài liệu Word/Văn bản "{title}" dưới đây thành trọn bộ GIÁO TRÌNH THỰC CHIẾN 11 KHỐI Y KHOA siêu sâu, giữ chính xác mọi định lượng/phác đồ trong nguồn.' if is_text_doc else f'NHIỆM VỤ: Biên soạn trọn bộ GIÁO TRÌNH THỰC CHIẾN 11 KHỐI Y KHOA siêu sâu, dài, chi tiết, định lượng cụ thể cho chủ đề: "{title}".'),
        (f"\n=== VĂN BẢN TÀI LIỆU GỐC ({len(doc_raw_text)} ký tự) ===\n{doc_raw_text[:38000]}\n" if doc_raw_text else ""),
        (f"CHUYÊN KHOA GỢI Ý: {spec}" if spec else "CHUYÊN KHOA: Tự xác định chuyên khoa tiếng Việt chuẩn nhất (tự đặt chuyên khoa mới nếu chưa có trong 18 khoa cơ bản)."),
        (f"TRỌNG TÂM YÊU CẦU THÊM: {req}" if req else ""),
        "",
        "QUY TẮC THÉP BẮT BUỘC:",
        "1. KHÔNG LỜI CHÀO: Bắt đầu NGAY dòng 1 bằng `SPECIALTY: <Tên chuyên khoa chuẩn>` và dòng 2 bằng `## KHỐI 1:`.",
        "2. VIẾT 100% TIẾNG VIỆT CÓ DẤU CHUẨN, gạch đầu dòng rõ ý, có bảng Markdown `| Cột 1 | Cột 2 |` cho phân độ / ngưỡng cut-off / liều thuốc; KHÔNG dùng LaTeX `$...$` (viết thẳng ≥, ≤, →, °C, µg).",
        "3. ĐỊNH LƯỢNG THỰC CHIẾN: Ghi đầy đủ liều thuốc `mg/kg/ngày`, liều tối đa, tiêu chuẩn chẩn đoán, chống chỉ định tuyệt đối, cờ đỏ chuyển tuyến và trích dẫn khuyến cáo `[BYT]`, `[WHO]`, `[ESC]`, `[AAP]`.",
        "",
        "## KHỐI 1: Tóm Tắt Tinh Túy & Phạm Vi Lâm Sàng",
        "## KHỐI 2: Điểm Nhấn Cốt Lõi & Cập Nhật Mới Nhất",
        "## KHỐI 3: 5 Điểm Thực Chiến Hay Gặp Tại Phòng Khám / Tua Trực",
        "## KHỐI 4: Cơ Sở Khoa Học & Sinh Lý Bệnh Trọng Tâm",
        "## KHỐI 5: Tiêu Chuẩn Chẩn Đoán, Phân Độ & Ngưỡng Cut-Off Vàng (Kèm Bảng)",
        "## KHỐI 6: Phác Đồ Điều Trị, Liều Thuốc Chuẩn & Thứ Tự Ưu Tiên (Kèm Bảng)",
        "## KHỐI 7: CHỐNG CHỈ ĐỊNH TUYỆT ĐỐI, CẠM BẪY & CỜ ĐỎ CHUYỂN TUYẾN KHẨN",
        "## KHỐI 8: Checklist Hành Động Giường Bệnh (dùng `- [ ] ...`)",
        "## KHỐI 9: Thuật Toán Quyết Định (NẾU → THÌ) & Tư Vấn Người Nhà (ELI5)",
        "## KHỐI 10: 5 Câu Hỏi Tự Kiểm Tra Nhanh & Bẫy Hay Nhầm",
        "## KHỐI 11: 2 Ca Bệnh Mô Phỏng OSCE Thực Chiến",
    ])

    _last_cb_ts = [0.0]
    def _on_topic_model_try(m_nm: str, m_pos: int, m_tot: int, p_no: int) -> None:
        now_cb = time.time()
        if (now_cb - _last_cb_ts[0]) < 4.0 and m_pos > 1:
            return
        _last_cb_ts[0] = now_cb
        pct_live = min(72, 22 + m_pos * 7)
        set_hb(isBusy=True, activeQueueUuid=bid, activeQueueOwnerUid=owner_uid, activePhase=f"✍️ Đang viết '{title[:32]}' bằng {m_nm}...", activePercent=pct_live)
        call_gas({
            "action": "updateCloudBatchTaskProgress",
            "workerRole": "MEDFLOW_CLOUD_WORKER",
            "batchUuid": bid,
            "status": "PROCESSING",
            "progressPercent": pct_live,
            "currentStep": f"⚡ Đang viết 11 Khối bằng {m_nm} (lượt model {m_pos}/{m_tot})...",
            "checkpointJson": json.dumps({"modelUsed": m_nm, "stage": 2}, ensure_ascii=False),
        }, retries=1)

    ok, txt, mod_used, key_no = CLOUD_KEY_POOL.generate(
        [{"text": prompt}],
        task_kind="DEEP_CLINICAL",
        max_tokens=16384,
        temperature=0.22,
        timeout_sec=95,
        task_label=f"{'Word/TXT' if is_text_doc else 'Chủ đề'}: {title[:22]}",
        on_try_model=_on_topic_model_try,
    )
    if not ok:
        call_gas({
            "action": "updateCloudBatchTaskProgress",
            "workerRole": "MEDFLOW_CLOUD_WORKER",
            "batchUuid": bid,
            "status": "ERROR",
            "progressPercent": 15,
            "currentStep": f"Lỗi AI: {txt[:180]}",
        }, retries=1)
        log_cmd(f"[CLOUD-TOPIC ERR] '{title[:45]}': {txt[:100]}")
        return False

    detected_spec = spec
    m_sp = re.match(r"^\s*SPECIALTY\s*:\s*([^\n]+)\n+", txt, re.I)
    if m_sp:
        if not detected_spec:
            detected_spec = m_sp.group(1).strip()[:50]
        txt = txt[m_sp.end():].strip()

    call_gas({"action": "updateCloudBatchTaskProgress", "workerRole": "MEDFLOW_CLOUD_WORKER", "batchUuid": bid, "status": "PROCESSING", "progressPercent": 88, "currentStep": f"💾 Đã viết xong ({mod_used} • Key #{key_no}) — đang lưu Kho & Google Drive...", "checkpointJson": json.dumps({"modelUsed": f"{mod_used} • Key #{key_no}", "stage": 3}, ensure_ascii=False)}, retries=1)
    push_r = call_gas({
        "action": "pushCompletedCloudBatchCard",
        "workerRole": "MEDFLOW_CLOUD_WORKER",
        "batchUuid": bid,
        "taskType": "TEXT_CLOUD_11K" if is_text_doc else "TOPIC_BATCH",
        "ownerUserId": owner_uid,
        "title": title,
        "specialty": detected_spec,
        "sourceDriveUrl": doc_file_url,
        "modelUsed": f"{mod_used} • Key #{key_no}",
        "reportMarkdown": txt,
        "rawOcrText": doc_raw_text[:45000] if is_text_doc else "",
    }, timeout=90, retries=2)
    if push_r.get("ok"):
        log_cmd(f"[CLOUD-TOPIC OK] Xong '{title[:45]}' ({mod_used} • Key #{key_no} • {push_r.get('specialty', '')}) ✓")
        return False
    call_gas({
        "action": "updateCloudBatchTaskProgress",
        "workerRole": "MEDFLOW_CLOUD_WORKER",
        "batchUuid": bid,
        "status": "ERROR",
        "progressPercent": 90,
        "currentStep": f"Lỗi lưu Kho: {str(push_r.get('error') or '')[:140]}",
    }, retries=1)
    return False


def process_cloud_pdf_ocr(task: Dict[str, Any]) -> bool:
    """V17.2: OCR + AI 11 Khoi xuyen dem cho PDF hang nghin trang (PyMuPDF + 20-Key Smart Pool + Checkpoint 15 trang)."""
    bid = str(task.get("BatchUUID") or "").strip()
    title = str(task.get("Title") or "Tai lieu PDF").strip()
    spec = str(task.get("Specialty") or "").strip()
    req = str(task.get("Requirement") or "").strip()
    file_id = str(task.get("DriveFileId") or "").strip()
    owner_uid = str(task.get("OwnerUserId") or "admin").strip().lower() or "admin"
    if not bid or not file_id:
        return False

    try:
        import fitz  # PyMuPDF
    except ImportError:
        try:
            log_cmd("[CLOUD-PDF] Tu dong cai nhanh PyMuPDF (0 can sua file .yml)...")
            subprocess.run(
                [sys.executable, "-m", "pip", "install", "--quiet", "--prefer-binary", "pymupdf"],
                check=True,
                timeout=120,
            )
            import fitz  # type: ignore
        except Exception as e_im:
            call_gas({
                "action": "updateCloudBatchTaskProgress",
                "workerRole": "MEDFLOW_CLOUD_WORKER",
                "batchUuid": bid,
                "status": "ERROR",
                "progressPercent": 5,
                "currentStep": f"Không tự cài được PyMuPDF ({e_im})",
            }, retries=1)
            return False
    except Exception as e_im:
        call_gas({
            "action": "updateCloudBatchTaskProgress",
            "workerRole": "MEDFLOW_CLOUD_WORKER",
            "batchUuid": bid,
            "status": "ERROR",
            "progressPercent": 5,
            "currentStep": f"Lỗi PyMuPDF ({e_im})",
        }, retries=1)
        return False

    log_cmd(f"[CLOUD-PDF] Bat dau xu ly PDF: '{title[:60]}' (fileId={file_id[:16]}...)...")
    set_hb(isBusy=True, activeQueueUuid=bid, activeQueueOwnerUid=owner_uid, activePhase=f"📥 Bước 1/5: Đang tải PDF '{title[:36]}' từ Drive...", activePercent=7)
    try:
        call_gas({
            "action": "updateCloudBatchTaskProgress",
            "workerRole": "MEDFLOW_CLOUD_WORKER",
            "batchUuid": bid,
            "status": "PROCESSING",
            "progressPercent": 7,
            "currentStep": "📥 Bước 1/5: Đang xin quyền & tải file PDF từ Google Drive để cắt mẻ...",
            "checkpointJson": json.dumps({"stage": 1, "modelUsed": "PyMuPDF (Cắt mẻ 0-AI)"}, ensure_ascii=False),
        }, timeout=20, retries=1)
    except Exception:
        pass

    dl_info = call_gas({
        "action": "fetchCloudPdfDownloadInfo",
        "workerRole": "MEDFLOW_CLOUD_WORKER",
        "fileId": file_id,
        "ownerUserId": owner_uid,
    }, timeout=45, retries=2)
    a_tok = str(dl_info.get("accessToken") or "").strip()
    if not dl_info.get("ok") or not a_tok:
        call_gas({
            "action": "updateCloudBatchTaskProgress",
            "workerRole": "MEDFLOW_CLOUD_WORKER",
            "batchUuid": bid,
            "status": "ERROR",
            "progressPercent": 5,
            "currentStep": f"Không lấy được quyền tải PDF từ Drive ({dl_info.get('error', '')})",
        }, retries=1)
        return False

    work_dir = tempfile.mkdtemp(prefix="mf_cpdf_")
    pdf_path = os.path.join(work_dir, "source.pdf")
    try:
        r_pdf = requests.get(
            f"https://www.googleapis.com/drive/v3/files/{file_id}?alt=media",
            headers={"Authorization": f"Bearer {a_tok}"},
            stream=True,
            timeout=180,
        )
        if r_pdf.status_code != 200:
            raise RuntimeError(f"Drive download HTTP {r_pdf.status_code}")
        tot_bytes = int(r_pdf.headers.get("Content-Length") or 0)
        got_bytes = 0
        last_dl_push = time.time()
        with open(pdf_path, "wb") as fp:
            for ch in r_pdf.iter_content(chunk_size=1024 * 1024):
                if ch:
                    fp.write(ch)
                    got_bytes += len(ch)
                    if (time.time() - last_dl_push) >= 3.5:
                        last_dl_push = time.time()
                        mb_g = got_bytes / 1048576.0
                        mb_t = tot_bytes / 1048576.0 if tot_bytes > 0 else 0.0
                        dl_pct = min(12, 8 + int((got_bytes / tot_bytes) * 4)) if tot_bytes > 0 else 10
                        dl_lbl = f"📥 Bước 1/5: Đang tải PDF từ Drive ({mb_g:.1f}/{mb_t:.1f} MB)..." if mb_t > 0 else f"📥 Bước 1/5: Đang tải PDF từ Drive ({mb_g:.1f} MB)..."
                        set_hb(isBusy=True, activeQueueUuid=bid, activeQueueOwnerUid=owner_uid, activePhase=dl_lbl, activePercent=dl_pct)
                        try:
                            call_gas({
                                "action": "updateCloudBatchTaskProgress",
                                "workerRole": "MEDFLOW_CLOUD_WORKER",
                                "batchUuid": bid,
                                "status": "PROCESSING",
                                "progressPercent": dl_pct,
                                "currentStep": dl_lbl,
                                "checkpointJson": json.dumps({"stage": 1, "modelUsed": "PyMuPDF (Tải & Cắt mẻ)"}, ensure_ascii=False),
                            }, timeout=15, retries=1)
                        except Exception:
                            pass

        mb_final = got_bytes / 1048576.0
        set_hb(isBusy=True, activeQueueUuid=bid, activeQueueOwnerUid=owner_uid, activePhase=f"✂️ Bước 1/5: Đang mở & cắt mẻ PDF ({mb_final:.1f} MB)...", activePercent=13)
        try:
            call_gas({
                "action": "updateCloudBatchTaskProgress",
                "workerRole": "MEDFLOW_CLOUD_WORKER",
                "batchUuid": bid,
                "status": "PROCESSING",
                "progressPercent": 13,
                "currentStep": f"✂️ Bước 1/5: Đã tải xong {mb_final:.1f} MB — PyMuPDF đang đếm trang & cắt mẻ 15 trang...",
                "checkpointJson": json.dumps({"stage": 1, "modelUsed": "PyMuPDF (Cắt mẻ 0-AI)"}, ensure_ascii=False),
            }, timeout=15, retries=1)
        except Exception:
            pass

        doc = fitz.open(pdf_path)
        total_pages = len(doc)
        if total_pages <= 0:
            raise RuntimeError("File PDF có 0 trang")

        cp_obj: Dict[str, Any] = {}
        try:
            cp_obj = json.loads(str(task.get("CheckpointJson") or "{}"))
            if not isinstance(cp_obj, dict):
                cp_obj = {}
        except Exception:
            cp_obj = {}
        start_page = int(cp_obj.get("donePages") or 0)
        partial_drive_id = str(cp_obj.get("fullOcrFileId") or cp_obj.get("partialOcrFileId") or "")
        accumulated_pages: List[str] = []

        if start_page > 0 and not partial_drive_id:
            start_page = 0
        if start_page > 0 and partial_drive_id:
            try:
                r_prev = requests.get(
                    f"https://www.googleapis.com/drive/v3/files/{partial_drive_id}?alt=media",
                    headers={"Authorization": f"Bearer {a_tok}"},
                    timeout=60,
                )
                if r_prev.status_code == 200 and r_prev.text:
                    accumulated_pages.append(r_prev.text)
                    log_cmd(f"[CLOUD-PDF RESUME] Nap lai {start_page}/{total_pages} trang OCR da luu ✓")
            except Exception:
                start_page = 0

        CLOUD_KEY_POOL.ensure_loaded()
        vis_prompt = CLOUD_KEY_POOL.vision_prompt or "Transcribe ALL visible Vietnamese and English medical text cleanly in Markdown."
        batch_step = 15
        timed_out_gracefully = False
        total_batches = max(1, (total_pages + batch_step - 1) // batch_step)

        # V17.8 VISUAL BATCHES M1..MN (Dong bo 100% giao dien chip Me xanh/xanh duong/do truc quan nhu OCR thuong!)
        batches_meta: List[Dict[str, Any]] = []
        existing_bm = cp_obj.get("batches") if isinstance(cp_obj.get("batches"), list) else []
        for b_i in range(total_batches):
            s_p = b_i * batch_step + 1
            e_p = min(total_pages, (b_i + 1) * batch_step)
            prev_b = existing_bm[b_i] if (b_i < len(existing_bm) and isinstance(existing_bm[b_i], dict)) else {}
            is_pre_done = (e_p <= start_page) or (str(prev_b.get("status") or "") == "done")
            batches_meta.append({
                "idx": b_i + 1,
                "rangeShort": f"{s_p}-{e_p}",
                "status": "done" if is_pre_done else "pending",
                "donePages": (e_p - s_p + 1) if is_pre_done else 0,
                "totalPages": (e_p - s_p + 1),
                "quality": int(prev_b.get("quality") or (96 if is_pre_done else 0)),
            })
        cp_obj["stage"] = 2
        cp_obj["totalPages"] = total_pages
        cp_obj["totalBatches"] = total_batches
        cp_obj["batches"] = batches_meta
        CLOUD_KEY_POOL.ensure_loaded()
        CLOUD_KEY_POOL.discover_live_models(sync_wait=False)
        init_ocr_mod = (CLOUD_KEY_POOL.disc_lite[0] if CLOUD_KEY_POOL.disc_lite else "gemini-3.5-flash-lite")
        cp_obj["modelUsed"] = f"{init_ocr_mod} (Cloud 6× • 18 Key)"
        last_real_ocr_model = [init_ocr_mod]
        try:
            call_gas({
                "action": "updateCloudBatchTaskProgress",
                "workerRole": "MEDFLOW_CLOUD_WORKER",
                "batchUuid": bid,
                "status": "PROCESSING",
                "progressPercent": 15,
                "currentStep": f"✂️ Đã cắt xong {total_pages} trang → {total_batches} mẻ (15 tr/mẻ) • Bắt đầu OCR 6× bằng {init_ocr_mod}...",
                "checkpointJson": json.dumps(cp_obj, ensure_ascii=False),
            }, timeout=18, retries=1)
        except Exception:
            pass

        def _ocr_prepared_page(p_idx: int, raw_txt: str, b64_img: str) -> Tuple[int, str, int]:
            # V20.11 THREAD-SAFE: Chi goi HTTP AI trong ThreadPool (0 cham vao fitz.Document tu luong phu -> diet 100% deadlock/segfault PDF nang!)
            if not b64_img:
                return (p_idx, f"=== [TRANG {p_idx + 1}] ===\n{raw_txt}", 98)
            ok_v, txt_v, mod_v, _ = CLOUD_KEY_POOL.generate(
                [
                    {"text": vis_prompt},
                    {"inlineData": {"mimeType": "image/jpeg", "data": b64_img}},
                ],
                task_kind="VISION_OCR",
                max_tokens=8192,
                temperature=0.0,
                timeout_sec=32,
                max_wall_sec=44.0,
                task_label=f"OCR Tr.{p_idx + 1}: {title[:16]}",
            )
            if ok_v and txt_v:
                if mod_v:
                    last_real_ocr_model[0] = mod_v
                return (p_idx, f"=== [TRANG {p_idx + 1}] ===\n{txt_v}", 96)
            if raw_txt:
                return (p_idx, f"=== [TRANG {p_idx + 1}] ===\n{raw_txt}", 88)
            return (p_idx, f"=== [TRANG {p_idx + 1}] ===\n[Trang hình ảnh / sơ đồ — xem PDF gốc]", 80)

        for b_idx_loop, b_start in enumerate(range(start_page, total_pages, batch_step)):
            if CANCEL_REQUESTED or SYSTEM_PAUSED:
                timed_out_gracefully = True
                break
            if (not IS_HOME_WORKER) and remaining_runtime_sec() < 360:
                timed_out_gracefully = True
                break
            b_end = min(total_pages, b_start + batch_step)
            b_len = max(1, b_end - b_start)
            real_bi = b_start // batch_step
            pct_now = min(72, int(16 + (b_start / max(1, total_pages)) * 56))
            if real_bi < len(batches_meta):
                batches_meta[real_bi]["status"] = "running"
                batches_meta[real_bi]["donePages"] = 0
            cp_obj["stage"] = 2
            cp_obj["batches"] = batches_meta
            set_hb(isBusy=True, activeQueueUuid=bid, activeQueueOwnerUid=owner_uid, activePhase=f"📄 Cloud OCR M{real_bi + 1}/{total_batches} (0/{b_len} tr • Tr.{b_start + 1}–{b_end})", activePercent=pct_now)
            call_gas({
                "action": "updateCloudBatchTaskProgress",
                "workerRole": "MEDFLOW_CLOUD_WORKER",
                "batchUuid": bid,
                "status": "PROCESSING",
                "progressPercent": pct_now,
                "currentStep": f"⚡ Đang tách ảnh & OCR Mẻ {real_bi + 1}/{total_batches} (0/{b_len} tr • Tr.{b_start + 1}–{b_end})...",
                "checkpointJson": json.dumps(cp_obj, ensure_ascii=False),
            }, retries=1)

            # Buoc A (Main Thread 100% An Toan): Tach text & nen anh JPEG cho dung 15 trang cua Me nay (~1s, 0 xung dot MuPDF!)
            t_b0 = time.time()
            prepared_pages: List[Tuple[int, str, str]] = []
            for p_i in range(b_start, b_end):
                try:
                    page = doc[p_i]
                    raw_t_p = (page.get_text("text") or "").strip()
                    if len(raw_t_p) >= 240 and len(page.get_images()) <= 1:
                        prepared_pages.append((p_i, raw_t_p, ""))
                    else:
                        rect = page.rect
                        scale = min(2.0, max(1.2, 1450.0 / max(1.0, max(rect.width, rect.height))))
                        pix = page.get_pixmap(matrix=fitz.Matrix(scale, scale), alpha=False)
                        b64_p = base64.b64encode(pix.tobytes("jpeg", jpg_quality=78)).decode("ascii")
                        prepared_pages.append((p_i, raw_t_p, b64_p))
                except Exception as e_pg:
                    log_cmd(f"[CLOUD-PDF RENDER WARN] Tr.{p_i + 1}: {str(e_pg)[:70]}")
                    prepared_pages.append((p_i, f"[Lỗi dựng ảnh trang {p_i + 1}]", ""))

            # Buoc B (6 Luong HTTP Song Song + Bao Cao Tien Do Song Tung 3 Trang!):
            page_results: Dict[int, str] = {}
            q_scores: List[int] = []
            done_in_b = 0
            last_prog_push = time.time()
            with ThreadPoolExecutor(max_workers=6, thread_name_prefix="mf_ocr") as ocr_pool:
                futs = [ocr_pool.submit(_ocr_prepared_page, pi, rt, b64) for (pi, rt, b64) in prepared_pages]
                for f_p in as_completed(futs):
                    try:
                        p_i, p_txt, p_q = f_p.result()
                    except Exception as e_ft:
                        log_cmd(f"[CLOUD-PDF FUT WARN] {str(e_ft)[:75]}")
                        continue
                    page_results[p_i] = p_txt
                    q_scores.append(p_q)
                    done_in_b += 1
                    now_pr = time.time()
                    if (done_in_b < b_len) and ((done_in_b % 3 == 0) or (now_pr - last_prog_push >= 7.5)):
                        last_prog_push = now_pr
                        pct_mid = min(73, int(8 + ((b_start + done_in_b) / max(1, total_pages)) * 65))
                        if real_bi < len(batches_meta):
                            batches_meta[real_bi]["donePages"] = done_in_b
                        cp_obj["modelUsed"] = f"{last_real_ocr_model[0]} (Cloud 6× • 18 Key)"
                        cp_obj["batches"] = batches_meta
                        set_hb(isBusy=True, activeQueueUuid=bid, activeQueueOwnerUid=owner_uid, activePhase=f"📄 Cloud OCR M{real_bi + 1}/{total_batches} ({done_in_b}/{b_len} tr • {last_real_ocr_model[0]})", activePercent=pct_mid)
                        try:
                            call_gas({
                                "action": "updateCloudBatchTaskProgress",
                                "workerRole": "MEDFLOW_CLOUD_WORKER",
                                "batchUuid": bid,
                                "status": "PROCESSING",
                                "progressPercent": pct_mid,
                                "currentStep": f"⚡ Mẻ {real_bi + 1}/{total_batches}: Đã OCR {done_in_b}/{b_len} trang ({last_real_ocr_model[0]})...",
                                "checkpointJson": json.dumps(cp_obj, ensure_ascii=False),
                            }, timeout=20, retries=1)
                        except Exception:
                            pass
            for p_i in range(b_start, b_end):
                accumulated_pages.append(page_results.get(p_i, ""))

            avg_q = int(round(sum(q_scores) / max(1, len(q_scores)))) if q_scores else 95
            sec_b = max(1.0, time.time() - t_b0)
            if real_bi < len(batches_meta):
                batches_meta[real_bi]["status"] = "done"
                batches_meta[real_bi]["donePages"] = (b_end - b_start)
                batches_meta[real_bi]["quality"] = avg_q
            # V19.1 INCREMENTAL AUTO-SAVE DRIVE: Luu NGAY tung Me OCR & Checkpoint tich luy len Drive (0 bao gio mat du lieu neu dut ngang!)
            book_ocr_folder = f"OCR_{sanitize_filename(title, 34)}"
            try:
                batch_txt_now = "\n\n".join(page_results.get(p_i, "") for p_i in range(b_start, b_end) if page_results.get(p_i, "")).strip()
                if batch_txt_now:
                    me_fname = f"Me_{real_bi + 1:02d}_Tr{b_start + 1}-{b_end}_OCR.txt"
                    tmp_me = os.path.join(work_dir, me_fname)
                    Path(tmp_me).write_text(batch_txt_now, encoding="utf-8")
                    me_url = upload_file_to_drive_resumable(tmp_me, me_fname, "PDF_OCR", book_ocr_folder, "SUB", owner_uid=owner_uid)
                    if me_url and real_bi < len(batches_meta):
                        batches_meta[real_bi]["driveUrl"] = me_url
                # Luu file Checkpoint tich luy sau moi me (hoac moi 2 me cho sach >200 tr) de Resume tuc thi khong mat trang nao!
                if (total_batches <= 15) or ((real_bi + 1) % 2 == 0) or (b_end >= total_pages):
                    tmp_cp = os.path.join(work_dir, "partial_ocr_live.txt")
                    Path(tmp_cp).write_text("\n\n".join(x for x in accumulated_pages if x).strip(), encoding="utf-8")
                    cp_url = upload_file_to_drive_resumable(tmp_cp, f"00_CHECKPOINT_OCR_{sanitize_filename(title, 34)}.txt", "PDF_OCR", book_ocr_folder, "SUB", owner_uid=owner_uid)
                    m_cfid = re.search(r"/d/([A-Za-z0-9_-]{15,})", cp_url or "")
                    if m_cfid:
                        cp_obj["partialOcrFileId"] = m_cfid.group(1)
                        cp_obj["partialOcrUrl"] = cp_url
            except Exception as e_inc:
                log_cmd(f"[CLOUD-PDF AUTOSAVE WARN] M{real_bi + 1}: {str(e_inc)[:70]}")

            cp_obj["donePages"] = b_end
            cp_obj["totalPages"] = total_pages
            cp_obj["doneBatches"] = sum(1 for x in batches_meta if x.get("status") == "done")
            cp_obj["secPerPage"] = round(sec_b / max(1, b_end - b_start), 1)
            cp_obj["modelUsed"] = f"{last_real_ocr_model[0]} (Cloud 6× • 18 Key)"
            cp_obj["batches"] = batches_meta
            call_gas({
                "action": "updateCloudBatchTaskProgress",
                "workerRole": "MEDFLOW_CLOUD_WORKER",
                "batchUuid": bid,
                "status": "PROCESSING",
                "progressPercent": min(74, int(8 + (b_end / max(1, total_pages)) * 66)),
                "currentStep": f"✅ Đã lưu Drive Mẻ {real_bi + 1}/{total_batches} ({b_end}/{total_pages} tr • {avg_q}đ • {cp_obj['secPerPage']}s/tr)",
                "checkpointJson": json.dumps(cp_obj, ensure_ascii=False),
            }, retries=1)

            # V19.9 ANTI-STARVATION: Cu sau moi 3 me PDF (~30-45s), tranh thu xu ly xen ke 1 bai Viet Bai nhanh (~15s) neu dang co cho!
            if remaining_runtime_sec() > 400 and (not CANCEL_REQUESTED) and (not SYSTEM_PAUSED):
                try:
                    t_cl = call_gas({"action": "claimPendingCloudBatchTask", "workerRole": "MEDFLOW_CLOUD_WORKER", "onlyType": "TOPIC_BATCH"}, timeout=25, retries=1)
                    if t_cl.get("claimed") and t_cl.get("task"):
                        log_cmd(f"[TOPIC-INTERLEAVE] Tranh thu viet xen ke chu de '{str(t_cl['task'].get('Title') or '')[:36]}' giua cac me PDF...")
                        process_cloud_topic_batch(t_cl["task"])
                except Exception:
                    pass

        doc.close()
        full_ocr = "\n\n".join(x for x in accumulated_pages if x).strip()

        if timed_out_gracefully:
            try:
                tmp_txt = os.path.join(work_dir, "partial_ocr.txt")
                Path(tmp_txt).write_text(full_ocr, encoding="utf-8")
                up_url = upload_file_to_drive_resumable(tmp_txt, f"PARTIAL_OCR_{sanitize_filename(title, 40)}.txt", "PDF_OCR", "00_CLOUD_OCR_PARTIAL", "SUB", owner_uid=owner_uid)
                m_fid = re.search(r"/d/([A-Za-z0-9_-]{15,})", up_url or "")
                if m_fid:
                    cp_obj["partialOcrFileId"] = m_fid.group(1)
            except Exception:
                pass
            call_gas({
                "action": "updateCloudBatchTaskProgress",
                "workerRole": "MEDFLOW_CLOUD_WORKER",
                "batchUuid": bid,
                "status": "PENDING",
                "progressPercent": min(74, int(8 + (int(cp_obj.get("donePages") or 0) / max(1, total_pages)) * 66)),
                "currentStep": f"Bàn giao phiên Cloud kế tiếp ({cp_obj.get('donePages', 0)}/{total_pages} trang đã OCR xong)...",
                "checkpointJson": json.dumps(cp_obj, ensure_ascii=False),
            }, retries=1)
            return True

        # V18.0-P1 CHECKPOINT: Luu 100% OCR Master len Drive TRUOC buoc 4 -> neu thu lai AI 11K se bo qua OCR 100%!
        if full_ocr and not cp_obj.get("fullOcrFileId"):
            try:
                tmp_m = os.path.join(work_dir, "full_ocr_master.txt")
                Path(tmp_m).write_text(full_ocr, encoding="utf-8")
                m_url = upload_file_to_drive_resumable(tmp_m, f"00_OCR_MASTER_{sanitize_filename(title, 42)}.txt", "PDF_OCR", "00_CLOUD_OCR_PARTIAL", "SUB", owner_uid=owner_uid)
                m_fid = re.search(r"/d/([A-Za-z0-9_-]{15,})", m_url or "")
                if m_fid:
                    cp_obj["fullOcrFileId"] = m_fid.group(1)
                    cp_obj["fullOcrUrl"] = m_url
            except Exception:
                pass
        cp_obj["stage"] = 4
        call_gas({
            "action": "updateCloudBatchTaskProgress",
            "workerRole": "MEDFLOW_CLOUD_WORKER",
            "batchUuid": bid,
            "status": "PROCESSING",
            "progressPercent": 78,
            "currentStep": f"🧠 Bước 4/5: Đã khóa lưu 100% OCR ({total_pages} trang) — AI đang viết 11 Khối...",
            "checkpointJson": json.dumps(cp_obj, ensure_ascii=False),
        }, retries=1)

        synth_source = full_ocr
        if len(full_ocr) > 34000:
            chunks = [full_ocr[i:i + 28000] for i in range(0, min(len(full_ocr), 224000), 28000)]
            distilled: List[str] = []
            for ci, ch_txt in enumerate(chunks):
                ok_d, d_txt, _, _ = CLOUD_KEY_POOL.generate(
                    [{"text": f'Trích xuất ĐẦY ĐỦ 100% định lượng, phân độ, liều thuốc mg/kg, tiêu chuẩn chẩn đoán, chống chỉ định, cờ đỏ kèm [Tr.XX] từ PHẦN {ci + 1}/{len(chunks)} của tài liệu "{title}":\n\n{ch_txt}'}],
                    task_kind="DEEP_CLINICAL",
                    max_tokens=6144,
                    temperature=0.15,
                    timeout_sec=95,
                )
                distilled.append(f"=== CHẶNG {ci + 1}/{len(chunks)} ===\n" + (d_txt if ok_d else ch_txt[:4500]))
            synth_source = "\n\n".join(distilled)[:48000]

        synth_prompt = "\n".join([
            "Bạn là Giáo sư Bác sĩ Lâm sàng Cấp cao. Hãy tổng hợp TÀI LIỆU Y KHOA OCR dưới đây thành trọn bộ GIÁO TRÌNH THỰC CHIẾN 11 KHỐI Y KHOA siêu sâu, chi tiết và giữ nguyên mọi số liệu/trích dẫn [Tr.XX].",
            f'TÊN TÀI LIỆU: "{title}"',
            (f"CHUYÊN KHOA GỢI Ý: {spec}" if spec else "CHUYÊN KHOA: Tự xác định chuyên khoa tiếng Việt chuẩn nhất."),
            (f"YÊU CẦU THÊM: {req}" if req else ""),
            "Bắt đầu dòng 1 bằng `SPECIALTY: <Tên chuyên khoa chuẩn>` và dòng 2 bằng `## KHỐI 1:` (KHÔNG lời chào, KHÔNG dùng LaTeX `$...$`).",
            "BẮT BUỘC đủ 11 tiêu đề `## KHỐI 1:` đến `## KHỐI 11:` (Tóm tắt, Điểm nhấn, 5 điểm thực chiến, Sinh lý bệnh, Chẩn đoán/Bảng cut-off, Phác đồ & Liều mg/kg, CCĐ & Cờ đỏ, Checklist `- [ ]`, Thuật toán NẾU→THÌ + ELI5, 5 câu tự kiểm tra, 2 ca OSCE).",
            "",
            "=== NỘI DUNG OCR GỐC ===",
            synth_source,
        ])
        ok_s, md_out, mod_s, key_s = CLOUD_KEY_POOL.generate(
            [{"text": synth_prompt}],
            task_kind="DEEP_CLINICAL",
            max_tokens=16384,
            temperature=0.2,
            timeout_sec=120,
            task_label=f"PDF 11K: {title[:22]}",
        )
        if not ok_s and len(synth_source) > 22000:
            log_cmd("[CLOUD-PDF] Thu rut gon ngu canh con 22k ky tu de vuot tran TPM...")
            short_prompt = synth_prompt.replace(synth_source, synth_source[:22000])
            ok_s, md_out, mod_s, key_s = CLOUD_KEY_POOL.generate(
                [{"text": short_prompt}],
                task_kind="DEEP_CLINICAL",
                max_tokens=12288,
                temperature=0.2,
                timeout_sec=120,
            )
        if not ok_s:
            raise RuntimeError(f"AI 11 Khối thất bại: {md_out}")

        det_sp = spec
        m_sp2 = re.match(r"^\s*SPECIALTY\s*:\s*([^\n]+)\n+", md_out, re.I)
        if m_sp2:
            if not det_sp:
                det_sp = m_sp2.group(1).strip()[:50]
            md_out = md_out[m_sp2.end():].strip()

        push_p = call_gas({
            "action": "pushCompletedCloudBatchCard",
            "workerRole": "MEDFLOW_CLOUD_WORKER",
            "batchUuid": bid,
            "taskType": "PDF_CLOUD_OCR",
            "ownerUserId": owner_uid,
            "title": title,
            "specialty": det_sp,
            "sourceDriveUrl": str(cp_obj.get("fileUrl") or f"https://drive.google.com/file/d/{file_id}/view"),
            "modelUsed": f"{mod_s} • Key #{key_s}",
            "reportMarkdown": md_out,
            "rawOcrText": full_ocr[:45000],
        }, timeout=90, retries=2)
        if push_p.get("ok"):
            log_cmd(f"[CLOUD-PDF OK] Xong 100% '{title[:45]}' ({total_pages} trang • {mod_s} • Key #{key_s}) ✓")
            return False
        raise RuntimeError(str(push_p.get("error") or "Lỗi lưu Kho"))
    except Exception as e_pdf:
        call_gas({
            "action": "updateCloudBatchTaskProgress",
            "workerRole": "MEDFLOW_CLOUD_WORKER",
            "batchUuid": bid,
            "status": "ERROR",
            "currentStep": f"Lỗi Cloud PDF: {str(e_pdf)[:180]}",
        }, retries=1)
        log_cmd(f"[CLOUD-PDF ERR] '{title[:45]}': {e_pdf}")
        return False
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)




# ==============================================================================
# V17.6 PRO (GD4): WEEKLY PUBMED & WHO/BYT AUTO GUIDELINE WATCHDOG (0D — 0 GAS URLFETCH!)
# ==============================================================================
def _fetch_pubmed_recent_guidelines_v176(keyword: str, max_items: int = 3) -> List[Dict[str, str]]:
    out: List[Dict[str, str]] = []
    q = str(keyword or "").strip()
    if not q:
        return out
    try:
        term = f'({q}) AND (Guideline[pt] OR Practice Guideline[pt] OR Systematic Review[pt] OR Meta-Analysis[pt]) AND 2024:2027[dp]'
        r1 = requests.get(
            "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi",
            params={"db": "pubmed", "term": term, "retmax": str(max_items), "sort": "date", "retmode": "json"},
            timeout=20,
        )
        ids = ((r1.json().get("esearchresult") or {}).get("idlist") or []) if r1.status_code == 200 else []
        if not ids:
            r1b = requests.get(
                "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi",
                params={"db": "pubmed", "term": q, "retmax": str(max_items), "sort": "date", "retmode": "json"},
                timeout=20,
            )
            ids = ((r1b.json().get("esearchresult") or {}).get("idlist") or []) if r1b.status_code == 200 else []
        if not ids:
            return out
        r2 = requests.get(
            "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esummary.fcgi",
            params={"db": "pubmed", "id": ",".join(ids[:max_items]), "retmode": "json"},
            timeout=20,
        )
        if r2.status_code != 200:
            return out
        res_map = (r2.json().get("result") or {})
        for pid in ids[:max_items]:
            rec = res_map.get(str(pid)) or {}
            title = str(rec.get("title") or "").strip().rstrip(".")
            if not title:
                continue
            out.append({
                "title": title[:200],
                "source": f"PubMed • {str(rec.get('fulljournalname') or rec.get('source') or 'NCBI')[:48]}",
                "pubDate": str(rec.get("pubdate") or "")[:24],
                "url": f"https://pubmed.ncbi.nlm.nih.gov/{pid}/",
                "topicKeyword": q,
            })
    except Exception:
        pass
    return out


def _fetch_google_news_medical_rss_v176(keyword: str, max_items: int = 2) -> List[Dict[str, str]]:
    """Quet tin phac do / khuyen cao moi nhat tu Bo Y Te VN & WHO qua RSS mien phi (0 API key)."""
    out: List[Dict[str, str]] = []
    q = str(keyword or "").strip()
    if not q:
        return out
    try:
        rss_q = f'{q} ("Bộ Y tế" OR "phác đồ" OR "WHO")'
        r = requests.get(
            "https://news.google.com/rss/search",
            params={"q": rss_q, "hl": "vi", "gl": "VN", "ceid": "VN:vi"},
            timeout=15,
            headers={"User-Agent": "Mozilla/5.0"},
        )
        if r.status_code != 200 or not r.text:
            return out
        items_raw = re.findall(r"<item>([\s\S]*?)</item>", r.text)
        for blk in items_raw[:max_items]:
            mt = re.search(r"<title>(?:<!\[CDATA\[)?([\s\S]*?)(?:\]\]>)?</title>", blk)
            ml = re.search(r"<link>([\s\S]*?)</link>", blk)
            md = re.search(r"<pubDate>([\s\S]*?)</pubDate>", blk)
            if mt and ml:
                t_clean = re.sub(r"<[^>]+>", "", mt.group(1)).strip()
                out.append({
                    "title": t_clean[:200],
                    "source": "Bộ Y Tế / WHO (Tin Y Khoa VN)",
                    "pubDate": (md.group(1).strip()[:22] if md else ""),
                    "url": ml.group(1).strip(),
                    "topicKeyword": q,
                })
    except Exception:
        pass
    return out


def run_weekly_guideline_watchdog_if_due() -> None:
    """Chay Radar PubMed/BYT hang tuan (hoac khi User bam Quet Ngay) 100% tren GitHub Actions 0d."""
    try:
        cfg_res = call_gas(
            {"action": "fetchAllWatchdogConfigsWorkerV176", "workerRole": "MEDFLOW_CLOUD_WORKER"},
            timeout=30,
            retries=1,
        )
        due_users = cfg_res.get("dueUsers") if (cfg_res.get("ok") and isinstance(cfg_res.get("dueUsers"), list)) else []
        if not due_users:
            return
        log_cmd(f"[RADAR WATCHDOG] Phat hien {len(due_users)} tai khoan den han quet PubMed & Bo Y Te...")
        CLOUD_KEY_POOL.ensure_loaded()
        for ucfg in due_users[:6]:
            uid = str(ucfg.get("ownerUserId") or "admin")
            kws = [str(x).strip() for x in (ucfg.get("keywords") or []) if str(x).strip()][:8]
            inc_byt = bool(ucfg.get("includeBytVn", True))
            if not kws:
                continue
            raw_hits: List[Dict[str, str]] = []
            seen_u: set = set()
            for kw in kws:
                for it in _fetch_pubmed_recent_guidelines_v176(kw, max_items=2):
                    if it["url"] not in seen_u:
                        seen_u.add(it["url"])
                        raw_hits.append(it)
                if inc_byt:
                    for it2 in _fetch_google_news_medical_rss_v176(kw, max_items=1):
                        if it2["url"] not in seen_u:
                            seen_u.add(it2["url"])
                            raw_hits.append(it2)
            raw_hits = raw_hits[:9]
            final_items: List[Dict[str, str]] = []
            sum_note = f"Đã quét {len(kws)} từ khóa trên PubMed & Bộ Y Tế/WHO — tìm thấy {len(raw_hits)} cập nhật mới nhất."

            if raw_hits:
                brief_prompt = "\n".join([
                    "Bạn là Bác sĩ Tổng hợp Y Văn. Hãy chọn ra tối đa 3–6 công bố/khuyến cáo QUAN TRỌNG NHẤT cho thực hành lâm sàng từ danh sách dưới đây và viết tóm tắt tiếng Việt ngắn gọn (2 câu/bài).",
                    "Trả về DUY NHẤT 1 JSON hợp lệ:",
                    '{"summaryNote":"1 câu nhận định xu hướng tuần này","items":[{"idx":0,"titleVi":"Tiêu đề dịch/tóm gọn tiếng Việt","clinicalTakeaway":"Điểm mới lâm sàng quan trọng nhất (2 câu, tiếng Việt có dấu)"}]}',
                    "",
                    "\n".join(f"[{i}] ({x['source']} | {x['pubDate']}) {x['title']} (Từ khóa: {x['topicKeyword']})" for i, x in enumerate(raw_hits)),
                ])
                ok_w, txt_w, _, _ = CLOUD_KEY_POOL.generate(
                    [{"text": brief_prompt}],
                    task_kind="DEEP_CLINICAL",
                    max_tokens=3072,
                    temperature=0.2,
                    json_mode=True,
                    timeout_sec=75,
                )
                parsed_items = []
                if ok_w and txt_w:
                    try:
                        m_j = re.search(r"\{[\s\S]*\}", txt_w)
                        jd = json.loads(m_j.group(0) if m_j else txt_w)
                        if isinstance(jd, dict):
                            if jd.get("summaryNote"):
                                sum_note = str(jd["summaryNote"])[:320]
                            parsed_items = jd.get("items") if isinstance(jd.get("items"), list) else []
                    except Exception:
                        parsed_items = []
                if parsed_items:
                    for pi in parsed_items[:6]:
                        ix = int(pi.get("idx", -1)) if isinstance(pi, dict) else -1
                        if 0 <= ix < len(raw_hits):
                            base = raw_hits[ix]
                            final_items.append({
                                "title": str(pi.get("titleVi") or base["title"])[:180],
                                "origTitle": base["title"][:180],
                                "source": base["source"],
                                "pubDate": base["pubDate"],
                                "url": base["url"],
                                "topicKeyword": base["topicKeyword"],
                                "clinicalTakeaway": str(pi.get("clinicalTakeaway") or "")[:360],
                            })
                if not final_items:
                    for base in raw_hits[:5]:
                        final_items.append({
                            "title": base["title"],
                            "origTitle": base["title"],
                            "source": base["source"],
                            "pubDate": base["pubDate"],
                            "url": base["url"],
                            "topicKeyword": base["topicKeyword"],
                            "clinicalTakeaway": f"Công bố mới khớp từ khóa '{base['topicKeyword']}' — bấm Nạp Vào Kho để AI phân tích 11 Khối đầy đủ.",
                        })

            call_gas({
                "action": "pushWatchdogDigestWorkerV176",
                "workerRole": "MEDFLOW_CLOUD_WORKER",
                "ownerUserId": uid,
                "summaryNote": sum_note,
                "items": final_items,
            }, timeout=35, retries=1)
            log_cmd(f"[RADAR WATCHDOG OK] Da cap nhat ban tin +{len(final_items)} bai cho @{uid} ✓")
    except Exception as e_wd:
        log_cmd(f"[RADAR WATCHDOG WARN] {str(e_wd)[:120]}")



def drain_ready_for_ai_cards_python(max_cards: int = 12) -> int:
    """V19.0 ZERO-URLFETCH SWEEPER: Quet toan bo bai Video READY_FOR_AI / RETRY_AI va viet 11 Khoi song song 6 luong bang Python Smart20KeyPool (0 ton urlfetch Apps Script!)."""
    if CANCEL_REQUESTED or SYSTEM_PAUSED:
        return 0
    if not CLOUD_KEY_POOL.ensure_loaded():
        return 0
    res = call_gas(
        {"action": "claimPendingVideoAiCardsV190", "workerRole": "MEDFLOW_CLOUD_WORKER", "limit": max_cards},
        timeout=35,
        retries=1,
    )
    cards = res.get("cards") if (res.get("ok") and isinstance(res.get("cards"), list)) else []
    if not cards:
        return 0

    log_cmd(f"[AI-SWEEPER V19] Tim thay {len(cards)} bai Video cho AI 11 Khoi -> Chay song song 6 luong Python (0-urlfetch)...")
    set_hb(isBusy=True, activePhase=f"🧠 Quét tự động {len(cards)} bài Video chờ AI 11 Khối (Python 18 Key)...", activePercent=88)

    def _solve_one_ready_card(c_obj: Dict[str, Any]) -> bool:
        cid = str(c_obj.get("CardUUID") or "").strip()
        vtitle = str(c_obj.get("Title") or "Bài giảng Y khoa").strip()
        raw_t = str(c_obj.get("RawTranscript") or "").strip()[:36000]
        if not cid or len(raw_t) < 40:
            return False
        prompt_sw = "\n".join([
            "Bạn là Giáo sư Bác sĩ Lâm sàng Cấp cao. Hãy chuyển bản bóc băng bài giảng Y khoa dưới đây thành trọn bộ PHÁC ĐỒ THỰC CHIẾN 11 KHỐI Y KHOA siêu sâu, chi tiết, đầy đủ định lượng mg/kg, ngưỡng cut-off, chống chỉ định và cờ đỏ.",
            f'TIÊU ĐỀ BÀI GIẢNG: "{vtitle}"',
            "QUY TẮC: Dòng 1 ghi `SPECIALTY: <Tên chuyên khoa tiếng Việt chuẩn>`, dòng 2 bắt đầu ngay `## KHỐI 1:` (KHÔNG lời chào, 100% tiếng Việt có dấu, có bảng Markdown chuẩn, KHÔNG dùng LaTeX `$...$`).",
            "BẮT BUỘC đủ 11 tiêu đề `## KHỐI 1:` đến `## KHỐI 11:` (Tóm tắt, Kịch bản chi tiết theo phần, 10 ý tưởng thực chiến, Sinh lý bệnh, Chẩn đoán/Phân độ, Phác đồ & Liều thuốc, CCĐ & Cờ đỏ, Checklist `- [ ]`, Thuật toán NẾU→THÌ + ELI5, 5 câu tự kiểm tra, 2 Ca bệnh OSCE).",
            "",
            "=== BẢN BÓC BĂNG GỐC ===",
            raw_t,
        ])
        ok_sw, md_sw, mod_sw, k_sw = CLOUD_KEY_POOL.generate(
            [{"text": prompt_sw}],
            task_kind="DEEP_CLINICAL",
            max_tokens=16384,
            temperature=0.22,
            timeout_sec=110,
            task_label=f"Sweeper 11K: {vtitle[:20]}",
        )
        if not ok_sw or len(md_sw) < 200:
            log_cmd(f"[AI-SWEEPER WARN] '{vtitle[:40]}': {str(md_sw)[:75]}")
            return False
        det_sp = str(c_obj.get("MedicalSpecialty") or "").strip()
        m_sp = re.match(r"^\s*SPECIALTY\s*:\s*([^\n]+)\n+", md_sw, re.I)
        if m_sp:
            if not det_sp:
                det_sp = m_sp.group(1).strip()[:50]
            md_sw = md_sw[m_sp.end():].strip()
        sv = call_gas(
            {
                "action": "saveVideoAi11BlocksFromWorkerV178",
                "workerRole": "MEDFLOW_CLOUD_WORKER",
                "cardUuid": cid,
                "specialty": det_sp,
                "modelUsed": f"{mod_sw} • Key #{k_sw} (Python Sweeper 0-urlfetch)",
                "reportMarkdown": md_sw,
            },
            timeout=90,
            retries=2,
        )
        if sv.get("ok"):
            log_cmd(f"[AI-SWEEPER OK] Xong 11 Khoi '{vtitle[:42]}' ({mod_sw} • Key #{k_sw}) ✓")
            return True
        return False

    done_n = 0
    with ThreadPoolExecutor(max_workers=3, thread_name_prefix="mf_swp") as sw_pool:
        futs = [sw_pool.submit(_solve_one_ready_card, c_it) for c_it in cards]
        for f in as_completed(futs):
            try:
                if f.result():
                    done_n += 1
            except Exception:
                pass
    log_cmd(f"[AI-SWEEPER XONG] Da hoan tat +{done_n}/{len(cards)} bai Video 11 Khoi (0 ton urlfetch Apps Script) ✓")
    return done_n


def wait_pending_bg_ai_futures(max_wait_sec: int = 120) -> None:
    """Cho cac luong AI 11 Khoi chay ngam hoan tat sach se truoc khi tat phien Cloud!"""
    with AI_FUTURES_LOCK:
        pending = [f for f in AI_FUTURES if f and not f.done()]
    if not pending:
        return
    log_cmd(f"[AI-SYNC] Dang cho {len(pending)} luong AI 11 Khoi / Upload ngam hoan tat (toi da {max_wait_sec}s)...")
    t_end = time.time() + max_wait_sec
    for f in pending:
        rem = max(1.0, t_end - time.time())
        if rem <= 1.0:
            break
        try:
            f.result(timeout=rem)
        except Exception:
            pass


def main() -> None:
    global STOP_HEARTBEAT, CANCEL_REQUESTED, SYSTEM_PAUSED, GAS_URL
    if IS_HOME_WORKER:
        wait_for_internet(180)
        cleanup_stale_temp_dirs(6.0)
    sync_central_gas_url(quiet=False)
    srv_ver_lbl = "N/A"
    try:
        pr = call_gas({"action": "ping", "workerRole": "MEDFLOW_CLOUD_WORKER"}, timeout=20, retries=2)
        if pr.get("ok"):
            b_id = str(pr.get("buildId") or "")
            m_v = re.search(r"V\d+(?:\.\d+)?", b_id, re.I)
            srv_ver_lbl = m_v.group(0).upper() if m_v else (b_id[:16] or "ONLINE")
            c_url = str(pr.get("canonicalGasUrl") or "").strip()
            if c_url and c_url != GAS_URL and re.match(r"^https://script\.google\.com/macros/s/[A-Za-z0-9_-]{20,}/exec$", c_url):
                GAS_URL = c_url
                log_cmd("[GAS-SYNC] Tu dong chuyen huong sang link GAS chuan tu Server ✓")
    except Exception:
        pass
    ver = get_ytdlp_version()
    pot_ok = check_pot_server_alive()
    js_rt = "deno" if HAS_DENO else "node"
    mode_lbl = "ANDROID TERMUX 24/7" if IS_TERMUX else ("HOME DAEMON 24/7" if IS_HOME_WORKER else "GITHUB ACTIONS CLOUD")
    set_hb(
        ytdlpVersion=ver,
        hasFfmpeg=bool(shutil.which("ffmpeg")),
        jsRuntime=f"{js_rt} | POT={'ON' if pot_ok else 'OFF'}",
        activePhase=f"{mode_lbl} san sang nhan viec...",
    )
    prepare_cookies()

    # CHE DO LAI THONG MINH (HYBRID): Neu GitHub Actions chay ma Android/Home Worker IP Viet Nam dang ONLINE -> nhuong Home Worker!
    if IS_GITHUB_ACTIONS and not IS_HOME_WORKER and HOME_WORKER_ONLINE_REMOTE:
        log_cmd("[HYBRID] Android/Home Worker (IP Viet Nam) dang ONLINE -> GitHub Actions nhuong quyen de tai toc do cao 0 loi bot!")
        return

    m_gs = re.search(r"/s/([A-Za-z0-9_-]+)/exec$", GAS_URL)
    gas_suf = ("..." + m_gs.group(1)[-6:]) if m_gs else "custom"
    log_cmd(
        f"=== MEDFLOW {WORKER_VERSION} [{mode_lbl}] ONLINE | Server={srv_ver_lbl} ({gas_suf}) | yt-dlp {ver} | JS={js_rt} "
        f"| aria2c={'ON-8X' if HAS_ARIA2 else 'OFF'} | PO_Token={'ON' if pot_ok else 'OFF'} | Groq={'CO' if GROQ_API_KEY else 'CHUA CAI'} ==="
    )

    hb_thread = threading.Thread(target=heartbeat_loop, daemon=True)
    hb_thread.start()

    # V9.8.4 AUTO-RECONNECT & AUTO-RESUME: Khi Termux vua bat lai -> tu dong mo khoa & Resume toan bo video/AI dang do!
    if IS_HOME_WORKER:
        try:
            ar_res = call_gas(
                {"action": "auditAndResumeAll", "workerRole": "MEDFLOW_CLOUD_WORKER", "forceResume": True},
                timeout=45,
                retries=2,
            )
            if ar_res.get("ok"):
                log_cmd("[AUTO-RESUME] Da tu ket noi & kich hoat lai toan bo hang doi video + AI ✓")
        except Exception as e_ar:
            log_cmd(f"[AUTO-RESUME WARN] {str(e_ar)[:85]}")

    need_chain = False
    processed_tasks = 0
    last_refresh_ts = time.time()
    last_cleanup_ts = time.time()
    last_auto_ai_ts = 0.0

    try:
        while True:
            if not IS_HOME_WORKER and (remaining_runtime_sec() <= 320 or CANCEL_REQUESTED or SYSTEM_PAUSED):
                break

            if IS_HOME_WORKER:
                if CANCEL_REQUESTED:
                    CANCEL_REQUESTED = False
                    try:
                        send_heartbeat(ack_cancel=True)
                    except Exception:
                        pass
                if SYSTEM_PAUSED:
                    set_hb(isBusy=False, activePhase="Tam dung theo lenh Web App (tu chay lai khi bam Resume)...")
                    time.sleep(10)
                    SYSTEM_PAUSED = False
                    continue
                if time.time() - last_refresh_ts >= 300:
                    sync_central_gas_url(quiet=True)
                    prepare_cookies()
                    if check_remote_worker_update():
                        break
                    last_refresh_ts = time.time()
                if time.time() - last_cleanup_ts >= 86400:
                    cleanup_stale_temp_dirs(6.0)
                    last_cleanup_ts = time.time()

            # V18.0-P1: Tach doc lap VIDEO Worker & DOCS Worker de chay song song 2 may ao!
            claimed_task = None
            if WORKER_SCOPE != "DOCS":
              for st_want in ("STREAM_1_AI", "STREAM_2_ARCHIVE"):
                  res = call_gas(
                      {
                          "action": "claimPendingVideoTask",
                          "streamType": st_want,
                          "workerRole": "MEDFLOW_CLOUD_WORKER",
                          "workerInstanceId": WORKER_INSTANCE_ID,
                          "isCloudWorker": True,
                          "isHomeWorker": IS_HOME_WORKER,
                      },
                      timeout=45,
                      retries=2,
                  )
                  if res.get("paused"):
                      if IS_HOME_WORKER:
                          SYSTEM_PAUSED = True
                          break
                      log_cmd("[HE THONG] He thong dang PAUSE tren Web App -> Dung phien Cloud.")
                      return
                  if res.get("claimed") and res.get("task"):
                      claimed_task = res["task"]
                      break

            # V20.12 DUAL-LANE CONCURRENT DOCS WORKER:
            # Bat luong nen chuyen xu ly Viet Bai (`TOPIC_BATCH`) SONG SONG voi luong chinh xu ly PDF OCR (`DOCS_ONLY`) -> File PDF KHONG bao gio phai ngoi cho Viet Bai!
            if WORKER_SCOPE == "DOCS" and (not globals().get("_V212_TOPIC_LANE_STARTED")):
                globals()["_V212_TOPIC_LANE_STARTED"] = True
                globals()["_V212_TOPIC_LANE_STOP"] = threading.Event()
                globals()["_V212_TOPIC_LANE_BUSY"] = False
                def _v212_topic_fast_lane_loop() -> None:
                    while not globals()["_V212_TOPIC_LANE_STOP"].is_set():
                        if CANCEL_REQUESTED or SYSTEM_PAUSED or ((not IS_HOME_WORKER) and remaining_runtime_sec() < 280):
                            break
                        try:
                            tc = call_gas({"action": "claimPendingCloudBatchTask", "workerRole": "MEDFLOW_CLOUD_WORKER", "onlyType": "TOPIC_BATCH"}, timeout=25, retries=1)
                            if tc.get("claimed") and tc.get("task"):
                                globals()["_V212_TOPIC_LANE_BUSY"] = True
                                try:
                                    process_cloud_topic_batch(tc["task"])
                                finally:
                                    globals()["_V212_TOPIC_LANE_BUSY"] = False
                                continue
                        except Exception as e_tl:
                            log_cmd(f"[TOPIC-LANE WARN] {str(e_tl)[:75]}")
                        globals()["_V212_TOPIC_LANE_STOP"].wait(2.5)
                _tl_t = threading.Thread(target=_v212_topic_fast_lane_loop, daemon=True, name="mf_topic_lane")
                _tl_t.start()
                globals()["_V212_TOPIC_LANE_THREAD"] = _tl_t

            if not claimed_task:
                # V20.12: Khi WORKER_SCOPE == DOCS, luong chinh uu tien nhan thang PDF/Word (`DOCS_ONLY`) ngay lap tuc (song song voi luong Viet Bai!)
                claim_payload_doc = {"action": "claimPendingCloudBatchTask", "workerRole": "MEDFLOW_CLOUD_WORKER"}
                if WORKER_SCOPE == "DOCS":
                    claim_payload_doc["onlyType"] = "DOCS_ONLY"
                batch_claim = call_gas(
                    claim_payload_doc,
                    timeout=35,
                    retries=1,
                ) if WORKER_SCOPE != "VIDEO" else {"ok": True, "claimed": False}
                if batch_claim.get("claimed") and batch_claim.get("task"):
                    b_task = batch_claim["task"]
                    b_type = str(b_task.get("TaskType") or "TOPIC_BATCH").upper()
                    processed_tasks += 1
                    hit_b_lim = False
                    try:
                        if b_type == "PDF_CLOUD_OCR":
                            hit_b_lim = process_cloud_pdf_ocr(b_task)
                        else:
                            hit_b_lim = process_cloud_topic_batch(b_task)
                    except Exception as e_cb:
                        log_cmd(f"[CLOUD-BATCH EXC] {e_cb}")
                    set_hb(isBusy=False, activeQueueUuid="", activeQueueOwnerUid="", activePhase="Vừa xong 1 bài Cloud Xuyên Đêm — nhận bài kế tiếp...")
                    if hit_b_lim and not IS_HOME_WORKER:
                        need_chain = True
                        break
                    if (not IS_HOME_WORKER) and remaining_runtime_sec() < 340:
                        need_chain = True
                        break
                    time.sleep(1.0)
                    continue

                if IS_HOME_WORKER:
                    set_hb(
                        isBusy=False,
                        activeQueueUuid="",
                        activePhase=f"Dang truc 24/7 (IP Viet Nam — quet moi {HOME_POLL_SEC}s, da xong {processed_tasks} list)",
                        activePercent=100,
                        activeEta="San sang",
                    )
                    # Moi 3 phut khi ranh -> kich 1 luot Auto-AI Server neu con bai cho AI
                    if time.time() - last_auto_ai_ts >= 180 and not SYSTEM_PAUSED:
                        last_auto_ai_ts = time.time()
                        try:
                            ai_t = call_gas({"action": "runAutoAiBatchNow"}, timeout=120, retries=1)
                            if ai_t.get("ok") and ai_t.get("processed", 0) > 0:
                                log_cmd(f"[AUTO-AI] Server vua chay xong +{ai_t.get('processed')} bai (con cho: {ai_t.get('remaining', 0)}).")
                            cd_t = call_gas({"action": "medNlmPumpCloudDeepBg", "workerRole": "MEDFLOW_CLOUD_WORKER"}, timeout=150, retries=1)
                            if cd_t.get("ok") and cd_t.get("processed", 0) > 0:
                                log_cmd(f"[CLOUD-DEEP-BG] Da chay not 1 luot cho job {cd_t.get('jobKey', '')} ✓")
                        except Exception:
                            pass
                    time.sleep(HOME_POLL_SEC)
                    continue
                if CLOUD_WARM_STANDBY_SEC > 0 and remaining_runtime_sec() > 320 and not CANCEL_REQUESTED and not SYSTEM_PAUSED:
                    standby_until = time.time() + CLOUD_WARM_STANDBY_SEC
                    log_cmd(f"[WARM-STANDBY] Hang doi tam trong -> Giu may nong {CLOUD_WARM_STANDBY_SEC}s (them Playlist moi se tai sau ~3s)...")
                    found_in_standby = False
                    last_sb_ai_ts = 0.0
                    while time.time() < standby_until and not CANCEL_REQUESTED and not SYSTEM_PAUSED and remaining_runtime_sec() > 260:
                        rem_sb = max(1, int(standby_until - time.time()))
                        set_hb(
                            isBusy=False,
                            isWarmStandby=True,
                            activeQueueUuid="",
                            activeQueueOwnerUid="",
                            activePhase=f"🔥 Đang trực nóng (Warm Standby còn {rem_sb}s — thêm Playlist mới sẽ tải liền sau ~3s!)",
                            activePercent=100,
                            activeEta=f"Trực nóng {rem_sb}s",
                        )
                        # Quet nhanh xem nguoi dung vua dan Playlist #2 chua
                        for st_sb in (("STREAM_1_AI", "STREAM_2_ARCHIVE") if WORKER_SCOPE != "DOCS" else ()):
                            rsb = call_gas(
                                {
                                    "action": "claimPendingVideoTask",
                                    "streamType": st_sb,
                                    "workerRole": "MEDFLOW_CLOUD_WORKER",
                                    "workerInstanceId": WORKER_INSTANCE_ID,
                                    "isCloudWorker": True,
                                    "isHomeWorker": False,
                                },
                                timeout=25,
                                retries=1,
                            )
                            if rsb.get("paused"):
                                SYSTEM_PAUSED = True
                                break
                            if rsb.get("claimed") and rsb.get("task"):
                                claimed_task = rsb["task"]
                                found_in_standby = True
                                set_hb(isWarmStandby=False)
                                log_cmd("[WARM-STANDBY HIT!] Nhan ngay Playlist moi trong ~3s (0s khoi dong lai)!")
                                break
                        if not found_in_standby and not SYSTEM_PAUSED:
                            sb_pl = {"action": "claimPendingCloudBatchTask", "workerRole": "MEDFLOW_CLOUD_WORKER"}
                            if WORKER_SCOPE == "DOCS":
                                sb_pl["onlyType"] = "DOCS_ONLY"
                            rb_sb = call_gas(sb_pl, timeout=25, retries=1) if WORKER_SCOPE != "VIDEO" else {"ok": True, "claimed": False}
                            if rb_sb.get("claimed") and rb_sb.get("task"):
                                set_hb(isWarmStandby=False)
                                bt_sb = rb_sb["task"]
                                processed_tasks += 1
                                try:
                                    if str(bt_sb.get("TaskType") or "").upper() == "PDF_CLOUD_OCR":
                                        process_cloud_pdf_ocr(bt_sb)
                                    else:
                                        process_cloud_topic_batch(bt_sb)
                                except Exception as e_sbb:
                                    log_cmd(f"[WARM-BATCH EXC] {e_sbb}")
                                standby_until = time.time() + CLOUD_WARM_STANDBY_SEC
                                continue
                        if found_in_standby or SYSTEM_PAUSED:
                            break
                        # V20.7 FIX: Chi VIDEO Worker (hoac ALL) moi quet Video READY_FOR_AI trong Warm Standby; DOCS Worker chuyen tam 100% cho PDF & Viet Bai!
                        if WORKER_SCOPE != "DOCS" and (time.time() - last_sb_ai_ts >= 35):
                            last_sb_ai_ts = time.time()
                            try:
                                drain_ready_for_ai_cards_python(6)
                            except Exception:
                                pass
                        if globals().get("_V212_TOPIC_LANE_BUSY"):
                            standby_until = max(standby_until, time.time() + 25)
                        time.sleep(1.5 if WORKER_SCOPE == "DOCS" else 3.0)
                    set_hb(isWarmStandby=False)
                    if found_in_standby and claimed_task:
                        pass
                    else:
                        log_cmd("[WARM-STANDBY] Het 3 phut truc nong (0 PENDING moi) -> Ket thuc phien sach se!")
                        break
                else:
                    log_cmd("[HE THONG] Hang doi Video dang trong (0 PENDING) -> Hoan tat phien Cloud sach se!")
                    break

            # Refresh Cookie & Groq key moi nhat truoc khi tai playlist moi!
            if IS_HOME_WORKER:
                prepare_cookies()
            set_hb(isWarmStandby=False)
            processed_tasks += 1
            hit_limit = False
            try:
                hit_limit = process_queue_task(claimed_task)
            except Exception as e_pq:
                log_cmd(f"[ERROR-TASK] Loi ngoai le khi xu ly task {claimed_task.get('QueueUUID', '')}: {e_pq}")
                log_cmd(traceback.format_exc().splitlines()[-1][:160])
                try:
                    call_gas({
                        "action": "updateVideoTaskProgress",
                        "queueUuid": str(claimed_task.get("QueueUUID") or ""),
                        "status": "PENDING",
                        "currentStep": "Tự phục hồi sau lỗi tạm thời...",
                        "progressNote": f"Worker tự khôi phục sau lỗi: {str(e_pq)[:120]}",
                    }, retries=1)
                except Exception:
                    pass
            finally:
                with STATE_LOCK:
                    ACTIVE_VIDEOS.clear()
                    HEARTBEAT_STATE["activeVideos"] = []
                set_hb(isBusy=False, activeQueueUuid="", activeQueueOwnerUid="", activePhase="Vừa xong lô — đang kiểm tra AI & bài tiếp theo...")
                try:
                    send_heartbeat()
                except Exception:
                    pass
            # V9.8.4 AUTO-AI DRAIN: Moi 90 giay giua cac lo video -> bom 1 luot Auto-AI de giai phong dan cac bai dang cho AI!
            if IS_HOME_WORKER and (time.time() - last_auto_ai_ts >= 90) and not SYSTEM_PAUSED and not CANCEL_REQUESTED:
                last_auto_ai_ts = time.time()
                try:
                    ai_mid = call_gas({"action": "runAutoAiBatchNow"}, timeout=120, retries=1)
                    if ai_mid.get("ok") and ai_mid.get("processed", 0) > 0:
                        log_cmd(f"[AUTO-AI GIUA LO] Da xu ly them +{ai_mid.get('processed')} bai cho AI (con lai: {ai_mid.get('remaining', 0)}) ✓")
                except Exception:
                    pass
            if hit_limit and not IS_HOME_WORKER:
                if remaining_runtime_sec() < 340:
                    need_chain = True
                    break
                # Con nhieu thoi gian trong phien Cloud -> tiep tuc nhan luon playlist/User ke tiep trong cung phien!
                need_chain = True

        # GitHub Actions: kich them 1 luot Auto-AI truoc khi ket thuc phien
        if not IS_HOME_WORKER and not CANCEL_REQUESTED and not SYSTEM_PAUSED:
            set_hb(isBusy=True, activePhase="Đang chạy Auto-AI 11 Khối cho các video vừa tải xong...", activePercent=92)
            try:
                send_heartbeat()
            except Exception:
                pass
            wait_pending_bg_ai_futures(120)
            sw_done = drain_ready_for_ai_cards_python(14)
            if sw_done > 0 and remaining_runtime_sec() > 420:
                drain_ready_for_ai_cards_python(14)
            if WORKER_SCOPE != "VIDEO" and remaining_runtime_sec() > 140:
                run_weekly_guideline_watchdog_if_due()
    except KeyboardInterrupt:
        log_cmd("[HE THONG] Da dung Home Worker an toan theo lenh nguoi dung (Ctrl+C).")
    finally:
        set_hb(
            isBusy=False,
            isWarmStandby=False,
            activeQueueUuid="",
            activePhase=f"{mode_lbl} tam nghi (Vua xong {processed_tasks} hang doi)",
            activePercent=100,
            activeEta="San sang",
        )
        if not IS_HOME_WORKER:
            with AI_FUTURES_LOCK:
                pending_ai = [x for x in AI_FUTURES if not x.done()]
            if pending_ai:
                log_cmd(f"[AI-NGAM] Dang cho {len(pending_ai)} luong AI 11 Khoi chay not truoc khi dong phien Cloud...")
                for f_ai in pending_ai:
                    try:
                        f_ai.result(timeout=75)
                    except Exception:
                        pass
        STOP_HEARTBEAT = True
        try:
            send_heartbeat(ack_cancel=CANCEL_REQUESTED)
        except Exception:
            pass
        if need_chain and not IS_HOME_WORKER:
            trigger_self_continuation()



# ==============================================================================
# V12.2 PRO: OPTIONAL NATIVE PADDLEOCR / PP-STRUCTURE PYTHON ENGINE + XY-CUT
# (Graceful fallback if paddleocr is not installed on lightweight laptops)
# ==============================================================================
class MedFlowPaddleOCREngine:
    """Ported PaddleOCR / PP-StructureV3 reading-order (XY-Cut) + optional native PaddleOCR."""
    def __init__(self, lang="vi", use_angle_cls=True, drop_score=0.55):
        self.lang = lang
        self.use_angle_cls = use_angle_cls
        self.drop_score = drop_score
        self._ocr = None
        self.available = False
        try:
            from paddleocr import PaddleOCR  # type: ignore
            self._ocr = PaddleOCR(use_angle_cls=use_angle_cls, lang=lang, show_log=False)
            self.available = True
        except Exception:
            self.available = False

    @staticmethod
    def _projection(boxes, indices, axis):
        max_c = max((int(boxes[i][axis + 2]) for i in indices), default=1) + 2
        arr = [0] * max(1, max_c)
        for idx in indices:
            lo = max(0, int(boxes[idx][axis]))
            hi = min(len(arr) - 1, int(boxes[idx][axis + 2]))
            for k in range(lo, hi + 1):
                arr[k] += 1
        return arr

    @staticmethod
    def _split_profile(arr, min_val=0, min_gap=8):
        segs, in_seg, st = [], False, 0
        for i, v in enumerate(arr):
            if v > min_val and not in_seg:
                in_seg, st = True, i
            elif v <= min_val and in_seg:
                in_seg = False
                segs.append([st, i - 1])
        if in_seg:
            segs.append([st, len(arr) - 1])
        if len(segs) <= 1:
            return segs
        merged = [segs[0]]
        for s in segs[1:]:
            if s[0] - merged[-1][1] < min_gap:
                merged[-1][1] = s[1]
            else:
                merged.append(s)
        return merged

    @classmethod
    def xycut_sort_boxes(cls, boxes, indices=None, depth=0):
        """Exact recursive XY-Cut box ordering (PaddleOCR ppstructure/recovery/xycut.py)."""
        if indices is None:
            indices = list(range(len(boxes)))
        if len(indices) <= 1 or depth > 14:
            return sorted(indices, key=lambda i: (boxes[i][1], boxes[i][0]))
        med_h = sorted((boxes[i][3] - boxes[i][1]) for i in indices)[len(indices) // 2] or 12
        y_segs = cls._split_profile(cls._projection(boxes, indices, 1), 0, max(4, int(med_h * 0.9)))
        if len(y_segs) > 1:
            out = []
            for lo, hi in y_segs:
                sub = [i for i in indices if lo - 1 <= (boxes[i][1] + boxes[i][3]) * 0.5 <= hi + 1]
                if sub and len(sub) < len(indices):
                    out.extend(cls.xycut_sort_boxes(boxes, sub, depth + 1))
            if len(out) == len(indices):
                return out
        x_segs = cls._split_profile(cls._projection(boxes, indices, 0), 0, max(14, int(med_h * 1.8)))
        if len(x_segs) > 1:
            buckets = [[i for i in indices if lo - 1 <= (boxes[i][0] + boxes[i][2]) * 0.5 <= hi + 1] for lo, hi in x_segs]
            if sum(len(b) for b in buckets) == len(indices) and all(len(b) < len(indices) for b in buckets):
                out = []
                for b in buckets:
                    out.extend(cls.xycut_sort_boxes(boxes, b, depth + 1))
                return out
        return sorted(indices, key=lambda i: (round(boxes[i][1] / max(1, med_h * 0.5)), boxes[i][0]))

    def ocr_image_path(self, img_path):
        if not self.available or self._ocr is None:
            return {"ok": False, "error": "PaddleOCR chua cai tren may nay (pip install paddleocr)."}
        raw = self._ocr.ocr(img_path, cls=self.use_angle_cls)
        boxes, texts, scores = [], [], []
        for page_res in (raw or []):
            for item in (page_res or []):
                poly, (txt, conf) = item[0], item[1]
                if conf < self.drop_score or not str(txt).strip():
                    continue
                xs = [p[0] for p in poly]
                ys = [p[1] for p in poly]
                boxes.append((min(xs), min(ys), max(xs), max(ys)))
                texts.append(str(txt).strip())
                scores.append(float(conf))
        if not boxes:
            return {"ok": True, "text": "", "avg_conf": 0.0, "lines": 0}
        order = self.xycut_sort_boxes(boxes)
        ordered_text = "\n".join(texts[i] for i in order)
        avg_conf = round((sum(scores) / len(scores)) * 100, 1)
        return {"ok": True, "text": ordered_text, "avg_conf": avg_conf, "lines": len(order)}


if __name__ == "__main__":
    main()
