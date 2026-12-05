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
WORKER_VERSION = "V16.0 PRO"
GAS_CONFIG_URLS = [
    "https://medflow-studio.vercel.app/gas_config.json",
    "https://raw.githubusercontent.com/baigiaidenroi-com/medflow/main/gas_config.json",
]
WORKER_RAW_URL = "https://raw.githubusercontent.com/baigiaidenroi-com/medflow/main/cloud_worker/medflow_cloud_worker.py"
DEFAULT_GAS_URL = (
    "https://script.google.com/macros/s/"
    "AKfycbykkaH0jGq1qlCaEArErIitNOQjiAUmmoecLiOLVswvpxuIGcCCMcpVz0DWR5hnbXBfvQ/exec"
)
GAS_URL = (os.environ.get("GAS_EXEC_URL") or "").strip() or DEFAULT_GAS_URL
APP_SECRET = (os.environ.get("APP_SECRET") or "").strip()
GROQ_API_KEY = (os.environ.get("GROQ_API_KEY") or "").strip()
GROQ_WHISPER_MODEL = (os.environ.get("GROQ_WHISPER_MODEL") or "whisper-large-v3-turbo").strip()
YT_COOKIES_B64 = (os.environ.get("YT_COOKIES_B64") or "").strip()
YT_COOKIES_TXT = (os.environ.get("YT_COOKIES_TXT") or "").strip()
IS_GITHUB_ACTIONS = str(os.environ.get("GITHUB_ACTIONS") or "").lower() == "true"
IS_TERMUX = os.path.exists("/data/data/com.termux")
WORKER_MODE = (os.environ.get("WORKER_MODE") or ("CLOUD_ONCE" if IS_GITHUB_ACTIONS else "HOME_DAEMON")).strip().upper()
IS_HOME_WORKER = (WORKER_MODE == "HOME_DAEMON") or IS_TERMUX or (not IS_GITHUB_ACTIONS)
HOME_POLL_SEC = min(4, max(2, int(os.environ.get("HOME_POLL_SEC") or "3"))) if IS_HOME_WORKER else 5
HOME_PARALLEL_DL = max(1, min(4, int(os.environ.get("HOME_PARALLEL_DL") or ("3" if IS_HOME_WORKER else "2"))))
CLOUD_PARALLEL_DL = max(1, min(3, int(os.environ.get("CLOUD_PARALLEL_DL") or "2")))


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
CLOUD_PACING_SEC = min(0.3, float(os.environ.get("CLOUD_PACING_SEC") or "0.2")) if IS_HOME_WORKER else float(os.environ.get("CLOUD_PACING_SEC") or "1.2")
CLOUD_WARM_STANDBY_SEC = max(0, min(300, int(os.environ.get("CLOUD_WARM_STANDBY_SEC") or "180"))) if not IS_HOME_WORKER else 0
AI_EXECUTOR = ThreadPoolExecutor(max_workers=5, thread_name_prefix="mf_ai")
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
    return datetime.datetime.now(datetime.timezone.utc).strftime("%H:%M:%S")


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
    payload["isCloudWorker"] = True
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
def transcribe_audio_with_groq(media_path: str, work_dir: str, title: str) -> str:
    if not GROQ_API_KEY:
        log_cmd("[ERROR] Video khong co phu de & chua cai Secret GROQ_API_KEY tren GitHub -> Bo qua boc bang Whisper!")
        return ""

    seg_dir = os.path.join(work_dir, "whisper_segs")
    os.makedirs(seg_dir, exist_ok=True)
    seg_pattern = os.path.join(seg_dir, "seg_%03d.mp3")
    seg_sec = 1080  # 18 phut (~4.3 MB o 32kbps mono 16kHz -> luon duoi gioi han 25MB cua Groq!)

    log_cmd(f"[WHISPER] Dang tach & nen am thanh 16kHz mono chia lo 18 phut cho: {title[:45]}...")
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
        if CANCEL_REQUESTED or SYSTEM_PAUSED:
            break
        offset_s = idx * seg_sec
        size_mb = os.path.getsize(spath) / (1024 * 1024)
        log_cmd(f"[WHISPER] Dang boc doan {idx + 1}/{len(segs)} ({size_mb:.1f} MB)...")
        set_hb(activePhase=f"Buoc 3/5: Groq Whisper doan {idx + 1}/{len(segs)}", activeStepNum=3)

        ok_seg = False
        for att in range(1, 5):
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
                        timeout=180,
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
                    wait_s = min(65, int(resp.headers.get("retry-after", "20")) + 3)
                    log_cmd(f"[WHISPER] Groq 429 tam nghi {wait_s}s roi thu lai...")
                    time.sleep(wait_s)
                else:
                    log_cmd(f"[ERROR] Groq HTTP {resp.status_code}: {resp.text[:160]}")
                    time.sleep(4 * att)
            except Exception as e:
                log_cmd(f"[ERROR] Loi goi Groq lan {att}: {e}")
                time.sleep(4 * att)
        if not ok_seg:
            log_cmd(f"[WARNING] Bo qua doan Whisper {idx + 1}/{len(segs)} do loi lien tiep.")

    transcript = "\n".join(all_lines).strip()
    log_cmd(f"[WHISPER] Hoan tat boc bang: {len(transcript)} ky tu ({len(transcript.split())} tu)!")
    return transcript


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


def probe_playlist_entries(url: str) -> Tuple[str, str, List[Dict[str, Any]]]:
    # V16.7 BULLETPROOF 4-TIER PROBE:
    # - Loai bo &si=... rac tren URL playlist
    # - Dung subprocess.run (KHONG dung check_output -> 1 video bi an/xoa khong lam hong ca JSON playlist!)
    # - Thu KHONG cookie truoc (tranh cookie het han tren IP GitHub lam hong playlist cong khai), roi thu CO cookie, roi HTML ytInitialData, roi RSS!
    # - CAM TUYET DOI tra ve link /playlist?list=... nhu 1 video don!
    clean_url = str(url or "").strip()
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

    data = _run_ytdlp_probe(use_cookie=False)
    if (not data) or (is_playlist_url and not isinstance(data.get("entries"), list)):
        if COOKIE_PATH and os.path.isfile(COOKIE_PATH):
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


def run_ytdlp_streaming(cmd: List[str], phase_label: str, track_vkey: str = "") -> Tuple[int, str]:
    err_tail: List[str] = []
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
        universal_newlines=True,
    )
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
        rc = proc.wait(timeout=30)
    finally:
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

        # 1C. Chi chay yt-dlp --write-subs khi chua co phu de tu Cache/Transcript-API
        if (not want_archive_only) and (len(transcript.split()) < 35):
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
        if need_media_file:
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

        # 2. Neu chua co phu de -> Boc bang sieu toc bang Groq Whisper!
        whisper_ran_ok = False
        if need_whisper and media_file:
            transcript = transcribe_audio_with_groq(media_file, work_dir, vtitle)
            if GROQ_API_KEY:
                whisper_ran_ok = True
            if transcript:
                gen_sub_path = os.path.join(work_dir, "whisper_transcript.txt")
                Path(gen_sub_path).write_text(transcript, encoding="utf-8")
                if not sub_file:
                    sub_file = gen_sub_path
            if (not want_mp4) and (not want_drive_upload) and media_file and os.path.isfile(media_file):
                try:
                    os.remove(media_file)
                    media_file = None
                    log_cmd("[CLEANUP] Da tu dong xoa sach file Audio tam sau khi boc bang (Option 1 — 0MB Drive) ✓")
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

        # Luong 1: Kiem tra loi thoai toi thieu truoc khi day sang Kho Y Khoa
        if len(transcript.split()) < 20:
            if media_file and whisper_ran_ok:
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
                "error": "Video khong co phu de va chua boc bang duoc (kiem tra GROQ_API_KEY hoac video khong co loi thoai).",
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

        def _run_bg_ai(c_uuid: str, q_uuid: str, pref_idx: int, title_short: str) -> None:
            try:
                ai_r = call_gas(
                    {
                        "action": "runAutoAiForSingleCard",
                        "cardUuid": c_uuid,
                        "queueUuid": q_uuid,
                        "preferredKeyIndex": pref_idx,
                    },
                    timeout=240,
                    retries=1,
                )
                if ai_r.get("ok"):
                    log_cmd(f"[AI-NGAM XONG] Hoan tat 11 Khoi + Drive cho '{title_short}' ✓")
                else:
                    log_cmd(f"[AI-NGAM CHO] '{title_short}' tam xep Auto-AI 5p ({str(ai_r.get('error', ''))[:65]})")
            except Exception as e_ai:
                log_cmd(f"[AI-NGAM ERR] '{title_short}': {e_ai}")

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

        fut = AI_EXECUTOR.submit(_run_bg_ai, card_uuid, queue_uuid, (order_idx - 1), vtitle[:45])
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
        if isinstance(prev_raw_arr, list) and len(prev_raw_arr) >= 2 and not is_poisoned_prev:
            has_done = any(isinstance(pi, dict) and pi.get("status") in ("DONE", "SKIPPED") for pi in prev_raw_arr)
            has_pend = any(isinstance(pi, dict) and pi.get("status") not in ("DONE", "SKIPPED") for pi in prev_raw_arr)
            if has_done and has_pend:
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
            url = f"https://api.github.com/repos/{gh_repo}/actions/workflows/medflow-cloud-worker.yml/dispatches"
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

            # Uu tien nhan Luong 1 (AI + Drive) truoc, sau do den Luong 2 (Luu tru MP4 Drive)
            claimed_task = None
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

            if not claimed_task:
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
                        for st_sb in ("STREAM_1_AI", "STREAM_2_ARCHIVE"):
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
                        if found_in_standby or SYSTEM_PAUSED:
                            break
                        # Trong luc truc nong, moi 35s bom nhe 1 luot AI 11 Khoi cho bai dang cho cua Playlist #1!
                        if time.time() - last_sb_ai_ts >= 35:
                            last_sb_ai_ts = time.time()
                            try:
                                ai_sb = call_gas({"action": "runAutoAiBatchNow"}, timeout=65, retries=1)
                                if ai_sb.get("ok") and ai_sb.get("processed", 0) > 0:
                                    log_cmd(f"[WARM-AI] Tu xong +{ai_sb.get('processed')} bai AI 11K (con cho: {ai_sb.get('remaining', 0)}) ✓")
                            except Exception:
                                pass
                        for _ in range(5):
                            if CANCEL_REQUESTED or SYSTEM_PAUSED or time.time() >= standby_until:
                                break
                            time.sleep(1)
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
            log_cmd("[HE THONG] Kiem tra kich hoat 1 luot Auto-AI Server cho cac bai dang cho...")
            ai_tick = call_gas({"action": "runAutoAiBatchNow"}, timeout=180, retries=1)
            if ai_tick.get("ok"):
                log_cmd(f"[HE THONG] Auto-AI Server xong: +{ai_tick.get('processed', 0)} bai, con cho: {ai_tick.get('remaining', 0)}.")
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
