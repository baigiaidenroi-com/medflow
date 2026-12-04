#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
===============================================================================
MEDFLOW STUDIO V16.2 PRO — CLOUD & ANDROID TERMUX WORKER 24/7
(LIVE % + MB/MB CHO CA YT-DLP LAN ARIA2C • FULL TEN PLAYLIST/VIDEO • PHAN LOAI RO RANG)
- Fix triet de bug aria2c bi mat % va MB/MB (parse song song ca [download] yt-dlp lan [#id MB/MB(%)] aria2c)
- Them --newline --progress de yt-dlp nha tien do tuc thi tung giay (0 bi buffer cho den 100%)
- Gui FULL ten Playlist, FULL ten Video, loai nguon (YOUTUBE/TIKTOK/FB), luong (Audio+AI / MP4+AI / Luu tru MP4),
  giai doan (SUBTITLE / DOWNLOAD / WHISPER / UPLOAD_DRIVE / AI_11K), % & MB/MB & toc do & ETA!
- Nhip tim 2.5 giay khi dang tai de Web App hien thi tien do song dong thoi gian thuc!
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
WORKER_VERSION = "V16.2 PRO"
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
HOME_PARALLEL_DL = max(1, min(4, int(os.environ.get("HOME_PARALLEL_DL") or ("3" if IS_HOME_WORKER else "1"))))
MAX_RUNTIME_SEC = int(os.environ.get("CLOUD_MAX_RUNTIME_SEC") or ("86400" if IS_HOME_WORKER else "2700"))
POT_SERVER_URL = (os.environ.get("POT_SERVER_URL") or "http://127.0.0.1:4416").strip()
CLOUD_PACING_SEC = min(0.3, float(os.environ.get("CLOUD_PACING_SEC") or "0.2")) if IS_HOME_WORKER else float(os.environ.get("CLOUD_PACING_SEC") or "2.0")
AI_EXECUTOR = ThreadPoolExecutor(max_workers=3, thread_name_prefix="mf_ai")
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
        cur = ACTIVE_VIDEOS.get(vkey) or {"startedAt": int(time.time())}
        cur.update(kwargs)
        cur["updatedAt"] = int(time.time())
        ACTIVE_VIDEOS[vkey] = cur
        HEARTBEAT_STATE["activeVideos"] = list(ACTIVE_VIDEOS.values())[:8]


def clear_active_video_progress(vkey: str) -> None:
    with STATE_LOCK:
        ACTIVE_VIDEOS.pop(vkey, None)
        HEARTBEAT_STATE["activeVideos"] = list(ACTIVE_VIDEOS.values())[:8]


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
        LIVE_CMD_LINES.append(line[:200])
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
    """Tu dong lay link Apps Script moi nhat tu gas_config.json (Vercel / GitHub)."""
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
    """Kiem tra ban Worker moi hon tren GitHub -> tu tai & restart sach."""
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
        # V16.2: Khi dang tai (isBusy=True) gui nhip tim nhanh 2.5s de Web App nhay % va MB/MB muot live!
        with STATE_LOCK:
            busy_now = bool(HEARTBEAT_STATE.get("isBusy") or ACTIVE_VIDEOS)
        wait_ticks = 5 if busy_now else (8 if IS_HOME_WORKER else 10)
        for _ in range(wait_ticks):
            if STOP_HEARTBEAT:
                break
            time.sleep(0.5)


# -----------------------------------------------------------------------------
# CHUAN BI COOKIE YOUTUBE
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
    """Fast caption fallback using youtube-transcript-api."""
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
        out = subprocess.check_output(["yt-dlp", "--version"], text=True, timeout=15).strip()
        return out
    except Exception:
        return "unknown"


# -----------------------------------------------------------------------------
# LAM SACH PHU DE VTT / SRT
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
# BOC BANG WHISPER SIEU TOC BANG GROQ API (CO CAP NHAT % LIVE)
# -----------------------------------------------------------------------------
def transcribe_audio_with_groq(media_path: str, work_dir: str, title: str, track_vkey: str = "") -> str:
    if not GROQ_API_KEY:
        log_cmd("[ERROR] Video khong co phu de & chua cai Secret GROQ_API_KEY tren GitHub -> Bo qua boc bang Whisper!")
        return ""

    seg_dir = os.path.join(work_dir, "whisper_segs")
    os.makedirs(seg_dir, exist_ok=True)
    seg_pattern = os.path.join(seg_dir, "seg_%03d.mp3")
    seg_sec = 1080  # 18 phut (~4.3 MB o 32kbps mono 16kHz)

    log_cmd(f"[WHISPER] Dang tach & nen am thanh 16kHz mono chia lo 18 phut cho: {title}")
    if track_vkey:
        set_active_video_progress(
            track_vkey,
            stageCode="WHISPER",
            phase="Tách audio chuẩn bị bóc băng Groq Whisper...",
            pct=5,
            speed="FFmpeg",
            eta="",
        )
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

    total_seg_mb = round(sum(os.path.getsize(p) for p in segs) / (1024 * 1024), 1)
    done_seg_mb = 0.0
    log_cmd(f"[WHISPER] Bat dau boc bang {len(segs)} doan ({total_seg_mb} MB) qua Groq ({GROQ_WHISPER_MODEL})...")
    all_lines: List[str] = []

    for idx, spath in enumerate(segs):
        if CANCEL_REQUESTED or SYSTEM_PAUSED:
            break
        offset_s = idx * seg_sec
        size_mb = round(os.path.getsize(spath) / (1024 * 1024), 1)
        pct_w = int(round(((idx) / max(1, len(segs))) * 100))
        log_cmd(f"[WHISPER] Dang boc doan {idx + 1}/{len(segs)} ({size_mb:.1f} MB)...")
        set_hb(activePhase=f"Buoc 3/5: Groq Whisper doan {idx + 1}/{len(segs)}", activeStepNum=3)
        if track_vkey:
            set_active_video_progress(
                track_vkey,
                stageCode="WHISPER",
                phase=f"Bóc băng Groq Whisper đoạn {idx + 1}/{len(segs)}",
                pct=max(10, pct_w),
                downloadedMb=round(done_seg_mb, 1),
                totalMb=total_seg_mb,
                speed="Groq Whisper",
                eta=f"Còn {len(segs) - idx} đoạn",
            )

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
                    done_seg_mb += size_mb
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

    if track_vkey:
        set_active_video_progress(
            track_vkey,
            stageCode="WHISPER",
            phase="Hoàn tất bóc băng Groq Whisper ✓",
            pct=100,
            downloadedMb=total_seg_mb,
            totalMb=total_seg_mb,
            speed="Groq Whisper",
            eta="Xong",
        )
    transcript = "\n".join(all_lines).strip()
    log_cmd(f"[WHISPER] Hoan tat boc bang: {len(transcript)} ky tu ({len(transcript.split())} tu)!")
    return transcript


# -----------------------------------------------------------------------------
# UPLOAD FILE MP4 / M4A / VTT LEN GOOGLE DRIVE (RESUMABLE UPLOAD)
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

    total_mb = round(file_size / (1024 * 1024), 1)
    log_cmd(f"[DRIVE] Khoi tao phien upload {media_kind} ({total_mb:.1f} MB): {drive_file_name}")
    if track_vkey:
        set_active_video_progress(
            track_vkey,
            stageCode="UPLOAD_DRIVE",
            phase=f"Đang tải lên Google Drive ({media_kind})",
            pct=2,
            downloadedMb=0.0,
            totalMb=total_mb,
            speed="Google Drive",
            eta="",
        )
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
        log_cmd("[DRIVE] File da ton tai tren Drive -> dung lai link cu ✓")
        return str(init_res.get("fileUrl"))

    upload_url = str(init_res.get("uploadUrl") or "").strip()
    if not upload_url:
        return ""

    chunk_size = 8 * 1024 * 1024  # 8 MB moi chunk -> cap nhat % & MB/MB deu dan hon tren mang 4G/Wi-Fi
    sent = 0
    file_id = ""
    t_up_start = time.time()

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
            pct = int(min(100, round((sent / max(1, file_size)) * 100)))
            elapsed = max(0.5, time.time() - t_up_start)
            spd_mbs = (sent / (1024 * 1024)) / elapsed
            rem_sec = int(((file_size - sent) / (1024 * 1024)) / max(0.05, spd_mbs)) if sent < file_size else 0
            eta_s = f"{rem_sec}s" if rem_sec < 60 else f"{rem_sec // 60}m{rem_sec % 60:02d}s"
            if file_size > chunk_size:
                log_cmd(f"[DRIVE] Da up {media_kind}: {pct}% ({sent / (1024*1024):.1f}/{total_mb:.1f} MB • {spd_mbs:.1f} MB/s)")
            if track_vkey:
                set_active_video_progress(
                    track_vkey,
                    stageCode="UPLOAD_DRIVE",
                    phase=f"Đang up Google Drive ({media_kind})",
                    pct=pct,
                    downloadedMb=round(sent / (1024 * 1024), 1),
                    totalMb=total_mb,
                    speed=f"{spd_mbs:.1f} MB/s",
                    eta=eta_s if rem_sec > 0 else "Hoàn tất",
                )

    if file_id:
        url = f"https://drive.google.com/file/d/{file_id}/view"
        log_cmd(f"[DRIVE] Upload {media_kind} THANH CONG 100% ✓")
        return url
    return str(init_res.get("folderUrl") or "")


# -----------------------------------------------------------------------------
# CHAY YT-DLP + ARIA2C CO STREAM % & MB/MB THOI GIAN THUC
# -----------------------------------------------------------------------------
def base_ytdlp_flags(client_profile: str = "default", use_cookie: bool = True) -> List[str]:
    is_fallback = client_profile != "default"
    flags = [
        "yt-dlp",
        "--newline",
        "--progress",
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
        flags += [
            "--downloader", "aria2c",
            "--downloader-args", "aria2c:-x 8 -s 8 -k 1M --summary-interval=1 --console-log-level=notice",
        ]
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


def probe_playlist_entries(url: str) -> Tuple[str, str, List[Dict[str, Any]]]:
    cmd = ["yt-dlp", "--no-warnings", "--ignore-errors", "--flat-playlist", "-J", "--socket-timeout", "25"]
    if COOKIE_PATH and os.path.isfile(COOKIE_PATH):
        cmd += ["--cookies", str(COOKIE_PATH)]
    cmd.append(url)
    log_cmd(f"[PLAYLIST] Dang quet nhanh danh sach video tu: {url[:90]}")
    try:
        out = subprocess.check_output(cmd, stderr=subprocess.PIPE, text=True, timeout=90)
        data = json.loads(out)
    except Exception as e:
        log_cmd(f"[WARNING] Quet nhanh --flat-playlist bi loi ({str(e)[:90]}), xu ly nhu 1 video don.")
        m_v = re.search(r"(?:v=|youtu\.be/)([A-Za-z0-9_\-]{11})", url)
        return ("", "YouTube", [{"id": (m_v.group(1) if m_v else ""), "url": url, "title": url, "duration": 0, "channel": "YouTube"}])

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
            if vurl and not vurl.startswith("http") and vid and "youtube" in url.lower():
                vurl = f"https://www.youtube.com/watch?v={vid}"
            if not vurl and vid:
                vurl = f"https://www.youtube.com/watch?v={vid}"
            if not vurl:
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
        return (pl_title or url, pl_channel or "YouTube", out_list)

    vid = str(data.get("id") or "").strip()
    vurl = str(data.get("webpage_url") or url).strip()
    vtitle = str(data.get("title") or url).strip()
    ch = str(data.get("uploader") or data.get("channel") or "YouTube").strip()
    return (vtitle, ch, [{
        "id": vid,
        "url": vurl,
        "title": vtitle,
        "duration": data.get("duration") or 0,
        "upload_date": str(data.get("upload_date") or ""),
        "channel": ch,
    }])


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
    if u == "b":
        return round(v / (1024.0 * 1024.0), 3)
    return round(v, 2)


def parse_download_progress_line(ln: str) -> Optional[Dict[str, Any]]:
    """V16.2 PRO: Parse chuan xac CA output goc cua yt-dlp LAN output cua aria2c!"""
    # 1) yt-dlp native: [download]  45.2% of ~ 120.50MiB at    3.20MiB/s ETA 00:15
    if "[download]" in ln:
        m_pct = re.search(r"(\d+(?:\.\d+)?)%", ln)
        if not m_pct:
            return None
        pct_f = float(m_pct.group(1))
        m_tot = re.search(r"of\s+~?\s*(\d+(?:\.\d+)?)\s*([KMG]?i?B)", ln, re.I)
        m_spd = re.search(r"at\s+(\S+/s)", ln)
        m_eta = re.search(r"ETA\s+(\S+)", ln)
        tot_mb = _parse_size_mb(m_tot.group(1), m_tot.group(2)) if m_tot else 0.0
        dl_mb = round(tot_mb * (pct_f / 100.0), 1) if tot_mb > 0 else 0.0
        return {
            "pct": int(min(100, round(pct_f))),
            "downloadedMb": dl_mb,
            "totalMb": round(tot_mb, 1),
            "speed": m_spd.group(1) if m_spd else "",
            "eta": m_eta.group(1) if m_eta else "",
        }

    # 2) aria2c output: [#1a2b3c 12.4MiB/45.6MiB(27%) CN:8 DL:3.5MiB ETA:9s]
    m_aria = re.search(
        r"\[#[0-9a-f]+\s+(\d+(?:\.\d+)?)\s*([KMG]?i?B)\s*/\s*(\d+(?:\.\d+)?)\s*([KMG]?i?B)\s*(?:\((\d+)%\))?",
        ln,
        re.I,
    )
    if m_aria:
        dl_mb = _parse_size_mb(m_aria.group(1), m_aria.group(2))
        tot_mb = _parse_size_mb(m_aria.group(3), m_aria.group(4))
        pct_i = int(m_aria.group(5)) if m_aria.group(5) else (int(round((dl_mb / tot_mb) * 100)) if tot_mb > 0 else 0)
        m_dl = re.search(r"DL:(\d+(?:\.\d+)?\s*[KMG]?i?B)", ln, re.I)
        m_eta2 = re.search(r"ETA:([^\s\]]+)", ln, re.I)
        spd_s = (m_dl.group(1).replace(" ", "") + "/s") if m_dl else ""
        return {
            "pct": int(min(100, max(0, pct_i))),
            "downloadedMb": round(dl_mb, 1),
            "totalMb": round(tot_mb, 1),
            "speed": spd_s,
            "eta": m_eta2.group(1) if m_eta2 else "",
        }
    return None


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
    last_upd_t = 0.0
    try:
        assert proc.stdout is not None
        for raw_ln in proc.stdout:
            ln = raw_ln.strip()
            if not ln:
                continue
            if "ERROR:" in ln or "Sign in to confirm" in ln or "age-restricted" in ln:
                err_tail.append(ln)
                log_cmd(f"[ERROR] {ln[:180]}")
            else:
                prog = parse_download_progress_line(ln)
                if prog:
                    now = time.time()
                    if track_vkey and (now - last_upd_t >= 0.55 or prog["pct"] >= 100):
                        last_upd_t = now
                        set_active_video_progress(
                            track_vkey,
                            stageCode="DOWNLOAD",
                            phase=phase_label,
                            pct=prog["pct"],
                            downloadedMb=prog["downloadedMb"],
                            totalMb=prog["totalMb"],
                            speed=prog["speed"],
                            eta=prog["eta"],
                        )
                    if now - last_log_t >= 2.0 or prog["pct"] >= 100:
                        last_log_t = now
                        mb_txt = f"{prog['downloadedMb']:.1f}/{prog['totalMb']:.1f} MB" if prog["totalMb"] > 0 else f"{prog['downloadedMb']:.1f} MB"
                        log_cmd(f"[download] {prog['pct']}% ({mb_txt}) {prog['speed']} ETA {prog['eta']}".strip())
                        set_hb(activePhase=phase_label, activeEta=prog["eta"])
                elif "[Merger]" in ln or "[Subtitles]" in ln or "Writing video subtitles" in ln:
                    log_cmd(ln[:180])
                    if track_vkey and "[Merger]" in ln:
                        set_active_video_progress(track_vkey, stageCode="DOWNLOAD", phase="Đang ghép hình + tiếng MP4...", pct=98)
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


def describe_stream_media_kind(stream_type: str) -> str:
    st_u = str(stream_type or "").upper()
    if st_u == "STREAM_2_ARCHIVE":
        return "Lưu trữ MP4 1080p"
    if st_u in ("STREAM_1_AI", "STREAM_1_AI_DRIVE"):
        return "MP4 1080p + AI 11K"
    return "Audio M4A + AI 11K"


# -----------------------------------------------------------------------------
# XU LY 1 VIDEO CU THE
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
    vtitle = str(entry.get("title") or f"Video #{order_idx}").strip()
    channel = str(entry.get("channel") or "YouTube").strip()
    src_type = detect_source_type(vurl)
    media_kind_lbl = describe_stream_media_kind(stream_type)

    want_archive_only = (stream_type == "STREAM_2_ARCHIVE")
    want_mp4 = want_archive_only or stream_type in ("STREAM_1_AI", "STREAM_1_AI_DRIVE")
    want_drive_upload = want_archive_only or ("DRIVE" in stream_type)

    work_dir = tempfile.mkdtemp(prefix=f"mf_vid_{order_idx}_")
    track_vkey = f"{queue_uuid}_{vid or order_idx}"
    full_pl_name = str(playlist_title or channel or "").strip()[:300]
    set_active_video_progress(
        track_vkey,
        id=vid,
        url=vurl,
        queueUuid=queue_uuid,
        playlistTitle=full_pl_name,
        channel=channel[:160],
        sourceType=src_type,
        streamType=stream_type,
        mediaKind=media_kind_lbl,
        orderIdx=order_idx,
        totalCnt=total_cnt,
        title=vtitle[:300],
        ownerUid=owner_uid,
        stageCode="SUBTITLE",
        phase="Đang kiểm tra phụ đề & định dạng video...",
        pct=5,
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
        downloaded_size_mb = 0.0

        # 1A-0. ZERO-GHOST AUTO-CLONE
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
                    log_cmd(f"[AUTO-CLONE 1.5s] Da dong bo du 11 Khoi & Drive vao kho rieng [{owner_uid}] cho '{vtitle}' ✓")
                    return {
                        "ok": True,
                        "status": "DONE",
                        "id": vid,
                        "url": vurl,
                        "title": vtitle,
                        "channel": channel,
                        "duration": dur_str,
                        "sourceType": src_type,
                        "cardUuid": str(cl_res.get("cardUuid") or ""),
                        "driveUrl": str(cl_res.get("driveUrl") or ""),
                        "folderUrl": str(cl_res.get("folderUrl") or ""),
                        "excelUrl": str(cl_res.get("excelUrl") or ""),
                        "note": "Tự động đồng bộ đủ 11 Khối & Drive vào kho riêng ✓",
                    }
            except Exception as e_cl:
                log_cmd(f"[AUTO-CLONE WARN] {str(e_cl)[:85]}")

        # 1A. GLOBAL TRANSCRIPT REUSE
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
                    set_active_video_progress(track_vkey, title=vtitle[:300], channel=channel[:160])
                    gen_cache_sub = os.path.join(work_dir, "cached_transcript.txt")
                    Path(gen_cache_sub).write_text(transcript, encoding="utf-8")
                    sub_file = gen_cache_sub
                    log_cmd(f"[TURBO-CACHE] Tai su dung ban boc bang co san ({len(transcript)} ky tu) trong 0.5s ✓")
            except Exception:
                pass

        # 1B. TRANSCRIPT-API TRUOC
        if (not want_archive_only) and (len(transcript.split()) < 35) and vid and ("youtube" in vurl.lower() or "youtu.be" in vurl.lower()):
            api_sub = fetch_transcript_via_api(vid)
            if api_sub and len(api_sub.split()) >= 25:
                transcript = api_sub
                gen_api_sub = os.path.join(work_dir, "api_transcript.txt")
                Path(gen_api_sub).write_text(transcript, encoding="utf-8")
                sub_file = gen_api_sub

        # 1C. YT-DLP --WRITE-SUBS
        if (not want_archive_only) and (len(transcript.split()) < 35):
            set_active_video_progress(track_vkey, stageCode="SUBTITLE", phase="Đang kéo phụ đề có sẵn...", pct=12)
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
            run_ytdlp_streaming(cmd_sub, f"Lấy phụ đề #{order_idx}/{total_cnt}")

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
                    set_active_video_progress(track_vkey, title=vtitle[:300], channel=channel[:160])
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
                log_cmd(f"[download] Tai MP4 1080p cho #{order_idx}/{total_cnt}: {vtitle}")
                fmt = "bv*[height<=1080][ext=mp4]+ba[ext=m4a]/b[height<=1080][ext=mp4]/bv*[height<=1080]+ba/best"
                cmd_dl = base_ytdlp_flags() + [
                    "-f", fmt,
                    "--merge-output-format", "mp4",
                    "--write-info-json",
                    "-o", out_tmpl,
                    vurl,
                ]
            else:
                log_cmd(f"[download] Tai Audio M4A goc cho #{order_idx}/{total_cnt}: {vtitle}")
                cmd_dl = base_ytdlp_flags() + [
                    "-f", "ba[ext=m4a]/ba[acodec^=mp4a]/ba[ext=webm]/ba/best",
                    "--write-info-json",
                    "-o", out_tmpl,
                    vurl,
                ]
            dl_lbl = "Tải MP4 1080p" if want_mp4 else "Tải Audio M4A"
            set_active_video_progress(track_vkey, stageCode="DOWNLOAD", phase=dl_lbl, pct=0, downloadedMb=0.0, totalMb=0.0)
            rc, err_msg = run_ytdlp_streaming(cmd_dl, dl_lbl, track_vkey=track_vkey)

            cands_try1 = [
                p for p in glob.glob(os.path.join(work_dir, "media.*"))
                if not p.endswith((".vtt", ".srt", ".json", ".part", ".ytdl"))
            ]
            if not cands_try1 and rc != 0 and not CANCEL_REQUESTED and not SYSTEM_PAUSED:
                tail_args = cmd_dl[len(base_ytdlp_flags()):]
                is_age_err = bool(re.search(r"confirm your age|age-restricted|inappropriate for some users", str(err_msg or ""), re.I))
                if is_age_err:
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
                    set_active_video_progress(track_vkey, stageCode="DOWNLOAD", phase=f"{dl_lbl} (thử {fb_prof})", pct=5)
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
                    set_active_video_progress(track_vkey, title=vtitle[:300], channel=channel[:160])
                except Exception:
                    pass

            cands = [
                p for p in glob.glob(os.path.join(work_dir, "media.*"))
                if not p.endswith((".vtt", ".srt", ".json", ".part", ".ytdl"))
            ]
            if cands:
                cands.sort(key=lambda p: os.path.getsize(p), reverse=True)
                media_file = cands[0]
                downloaded_size_mb = round(os.path.getsize(media_file) / (1024 * 1024), 1)
                set_active_video_progress(
                    track_vkey,
                    stageCode="DOWNLOAD",
                    phase=f"Đã tải xong {dl_lbl} ({downloaded_size_mb} MB) ✓",
                    pct=100,
                    downloadedMb=downloaded_size_mb,
                    totalMb=downloaded_size_mb,
                )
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
                        f"{vtitle[:120]} | {vurl}",
                        f"YouTube bot/18+ block (PO_Token={POT_SERVER_ALIVE}, Deno={HAS_DENO}, Cookie={COOKIE_STATE}): {err_msg}",
                        severity="CRITICAL",
                    )
                elif is_members_only_youtube_error(err_msg):
                    report_auto_error(
                        "YT_MEMBERS_ONLY",
                        owner_uid,
                        f"{vtitle[:120]} | {vurl}",
                        f"Video Chi danh cho Hoi vien (Members-Only): {err_msg}",
                        severity="WARN",
                    )
                    log_cmd(f"[HOI VIEN] Video #{order_idx} chi danh cho hoi vien (Members-Only): {vurl}")
                    return {
                        "ok": False,
                        "isMembersOnly": True,
                        "error": "🔒 Video Hội Viên (Members-Only) — Cần Cookie tài khoản Hội viên kênh này hoặc dùng Tampermonkey trên Chrome đã đăng nhập.",
                        "title": vtitle,
                        "channel": channel,
                        "duration": dur_str,
                        "sourceType": src_type,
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
                        "channel": channel,
                        "duration": dur_str,
                        "sourceType": src_type,
                        "note": "Video da bi xoa / Rieng tu tren YouTube -> Tu dong bo qua ✓",
                    }
                if (not want_mp4) and (not need_whisper) and len(transcript.split()) >= 35:
                    log_cmd(f"[ANTI-403 RESCUE] Da co san phu de ({len(transcript)} ky tu) -> Bo qua audio 403, tiep tuc tao 11 Khoi & luu Drive ✓")
                else:
                    return {
                        "ok": False,
                        "error": err_msg or f"yt-dlp loi ma {rc}",
                        "title": vtitle,
                        "channel": channel,
                        "duration": dur_str,
                        "sourceType": src_type,
                        "id": vid,
                        "url": vurl,
                    }

        # 2. GROQ WHISPER NEU CHUA CO PHU DE
        whisper_ran_ok = False
        if need_whisper and media_file:
            transcript = transcribe_audio_with_groq(media_file, work_dir, vtitle, track_vkey=track_vkey)
            if GROQ_API_KEY:
                whisper_ran_ok = True
            if transcript:
                gen_sub_path = os.path.join(work_dir, "whisper_transcript.txt")
                Path(gen_sub_path).write_text(transcript, encoding="utf-8")
                if not sub_file:
                    sub_file = gen_sub_path

        # 3. UPLOAD DRIVE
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
                return {"ok": False, "error": "Khong upload duoc MP4 len Google Drive.", "title": vtitle, "id": vid, "url": vurl}
            return {
                "ok": True,
                "status": "DONE",
                "id": vid,
                "url": vurl,
                "title": vtitle,
                "channel": channel,
                "duration": dur_str,
                "sizeMb": downloaded_size_mb,
                "sourceType": src_type,
                "driveUrl": drive_media_url,
                "note": f"Đã lưu MP4 1080p ({downloaded_size_mb} MB) lên Google Drive ✓",
            }

        if want_drive_upload and media_file and IS_HOME_WORKER:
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
                "title_full": vtitle[:300],
                "playlist_full": full_pl_name,
                "stream_type": stream_type,
                "media_kind_lbl": media_kind_lbl,
                "vurl": vurl,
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

        if len(transcript.split()) < 20:
            if media_file and whisper_ran_ok:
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
                log_cmd(f"[CLIP KHONG LOI THOAI] '{vtitle}' chi co {ch_len} ky tu sau Whisper -> Tu dong chot bo qua ✓")
                return {
                    "ok": True,
                    "status": "SKIPPED",
                    "noSpeech": True,
                    "id": vid,
                    "url": vurl,
                    "title": vtitle,
                    "channel": channel,
                    "duration": dur_str,
                    "sizeMb": downloaded_size_mb,
                    "sourceType": src_type,
                    "driveUrl": silent_drv_url,
                    "note": f"🔇 Video hình ảnh không lời thoại (Whisper: {ch_len} ký tự) — Đã lưu Drive & tự chốt bỏ qua ✓",
                }
            return {
                "ok": False,
                "error": "Video khong co phu de va chua boc bang duoc (kiem tra GROQ_API_KEY hoac video khong co loi thoai).",
                "title": vtitle,
                "channel": channel,
                "duration": dur_str,
                "sourceType": src_type,
                "id": vid,
                "url": vurl,
            }

        # 4. DAY CARD VAO SHEETS & CHAY AI 11 KHOI
        set_active_video_progress(
            track_vkey,
            stageCode="AI_11K",
            phase="Đang gửi bản bóc băng sang AI 11 Khối...",
            pct=95,
            speed="Gemini AI",
            eta="",
        )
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
            return {"ok": False, "error": f"Loi day bai len Sheets: {push_res.get('error')}", "title": vtitle, "id": vid, "url": vurl}

        if push_res.get("duplicateBlocked"):
            log_cmd("[DAY WEB APP OK] Video trung lap da co san trong kho -> Bo qua.")
            return {
                "ok": True,
                "status": "SKIPPED",
                "id": vid,
                "url": vurl,
                "title": vtitle,
                "channel": channel,
                "duration": dur_str,
                "sourceType": src_type,
                "cardUuid": push_res.get("existingCardUuid", ""),
                "note": "Đã có sẵn trong kho ✓",
            }

        card_uuid = str(push_res.get("cardUuid") or "")
        log_cmd(f"[DAY WEB APP OK] Da gui bai '{vtitle}' -> Day sang luong AI 11 Khoi chay ngam song song!")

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
                        log_cmd(f"[UP-NGAM XONG] Da gan link Drive ({job_u['m_kind']}) cho '{job_u['title_full'][:60]}' ✓")
                except Exception as e_up:
                    log_cmd(f"[UP-NGAM ERR] '{job_u.get('title_full', '')[:60]}': {e_up}")
                finally:
                    clear_active_video_progress(up_vkey)
                    shutil.rmtree(job_u["bg_dir"], ignore_errors=True)

            up_key = f"up_{track_vkey}"
            set_active_video_progress(
                up_key,
                id=vid, url=vurl, queueUuid=queue_uuid,
                playlistTitle=deferred_media_job["playlist_full"],
                channel=channel[:160], sourceType=src_type, streamType=stream_type, mediaKind=media_kind_lbl,
                orderIdx=order_idx, totalCnt=total_cnt,
                title=deferred_media_job["title_full"], ownerUid=owner_uid,
                stageCode="UPLOAD_DRIVE",
                phase=f"Up Drive ({deferred_media_job['m_kind']})", pct=5,
                downloadedMb=0.0, totalMb=downloaded_size_mb, speed="Google Drive", eta="",
            )
            ufut = UPLOAD_EXECUTOR.submit(_run_bg_upload, card_uuid, deferred_media_job, up_key)
            with AI_FUTURES_LOCK:
                AI_FUTURES.append(ufut)

        fut = AI_EXECUTOR.submit(_run_bg_ai, card_uuid, queue_uuid, (order_idx - 1), vtitle[:60])
        with AI_FUTURES_LOCK:
            AI_FUTURES.append(fut)
            if len(AI_FUTURES) > 30:
                AI_FUTURES[:] = [x for x in AI_FUTURES if not x.done()]

        return {
            "ok": True,
            "status": "DONE",
            "id": vid,
            "url": vurl,
            "title": vtitle,
            "channel": channel,
            "duration": dur_str,
            "sizeMb": downloaded_size_mb,
            "sourceType": src_type,
            "cardUuid": card_uuid,
            "driveUrl": drive_media_url,
            "excelUrl": "",
            "note": "Đã tải & bóc băng xong ✓ (AI 11 Khối đang viết song song!)",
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
    src_hint = detect_source_type(url)
    set_hb(
        isBusy=True,
        activeQueueUuid=qid,
        activeQueueOwnerUid=owner_uid,
        activePhase=f"Đang quét danh sách: {pl_title_hint[:140]}",
        activeStepNum=2,
        activePercent=10,
        activeNote=url[:120],
    )
    probe_vkey = f"probe_{qid}"
    set_active_video_progress(
        probe_vkey,
        id="probe",
        url=url,
        queueUuid=qid,
        playlistTitle=pl_title_hint[:300],
        sourceType=src_hint,
        streamType=stream_type,
        mediaKind=describe_stream_media_kind(stream_type),
        orderIdx=0,
        totalCnt=0,
        title=pl_title_hint[:300],
        ownerUid=owner_uid,
        stageCode="PROBE",
        phase="Đang đồng bộ & quét danh sách video...",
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

    cached_entries: List[Dict[str, Any]] = []
    try:
        prev_raw_arr = json.loads(str(task.get("PlaylistItemsJson") or "[]"))
        if isinstance(prev_raw_arr, list) and len(prev_raw_arr) >= 2:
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
                            "duration": pi.get("duration") or 0,
                            "channel": str(pi.get("channel") or pl_title_hint),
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

    prev_by_id: Dict[str, Dict[str, Any]] = {}
    try:
        prev_arr = json.loads(str(task.get("PlaylistItemsJson") or "[]"))
        if isinstance(prev_arr, list):
            for pi in prev_arr:
                if isinstance(pi, dict) and pi.get("id"):
                    prev_by_id[str(pi["id"])] = pi
    except Exception:
        pass

    pl_items: List[Dict[str, Any]] = []
    dup_hits: List[Dict[str, Any]] = []
    for idx, e in enumerate(entries, start=1):
        vid = str(e.get("id") or f"v{idx}")
        done_info = completed_map.get(vid) if vid else None
        prev_it = prev_by_id.get(vid)
        dur_e = format_ts(e.get("duration") or 0) if isinstance(e.get("duration"), (int, float)) and e.get("duration") else str(e.get("duration") or "")
        ch_e = str(e.get("channel") or pl_channel or "YouTube")
        src_e = detect_source_type(e["url"])
        if done_info and done_info.get("completedOnDrive") and stream_type != "STREAM_2_ARCHIVE":
            pl_items.append({
                "id": vid,
                "url": e["url"],
                "title": e["title"],
                "channel": ch_e,
                "duration": dur_e,
                "sourceType": src_e,
                "status": "DONE",
                "step": 5,
                "cardUuid": done_info.get("cardUuid", ""),
                "driveUrl": done_info.get("driveUrl", ""),
                "folderUrl": done_info.get("folderUrl", ""),
                "excelUrl": done_info.get("excelUrl", ""),
                "note": "Đã có đủ 11 Khối & Drive trong kho của bạn ✓",
            })
            dup_hits.append({"sourceUid": vid, "title": e["title"], "url": e["url"], "sourceType": src_e})
        elif prev_it and prev_it.get("status") == "DONE" and done_info and done_info.get("cardUuid"):
            prev_it["cardUuid"] = done_info.get("cardUuid", prev_it.get("cardUuid", ""))
            prev_it["driveUrl"] = done_info.get("driveUrl", prev_it.get("driveUrl", ""))
            prev_it["folderUrl"] = done_info.get("folderUrl", prev_it.get("folderUrl", ""))
            if dur_e and not prev_it.get("duration"):
                prev_it["duration"] = dur_e
            if ch_e and not prev_it.get("channel"):
                prev_it["channel"] = ch_e
            pl_items.append(prev_it)
        else:
            pl_items.append({
                "id": vid,
                "url": e["url"],
                "title": e["title"],
                "channel": ch_e,
                "duration": dur_e,
                "sourceType": src_e,
                "status": "PENDING",
                "step": 1,
                "cardUuid": (prev_it or {}).get("cardUuid", ""),
                "driveUrl": (prev_it or {}).get("driveUrl", ""),
                "excelUrl": (prev_it or {}).get("excelUrl", ""),
                "note": "Chờ tới lượt tải...",
            })

    if dup_hits:
        call_gas({"action": "logDuplicateHits", "hits": dup_hits[:30]}, timeout=45, retries=1)

    total = len(entries)
    call_gas({
        "action": "updatePlaylistItems",
        "queueUuid": qid,
        "playlistTitle": pl_title or task.get("PlaylistTitle") or url,
        "items": pl_items,
        "currentStep": f"Tìm thấy {total} video — Bắt đầu tải...",
        "progressPercent": 15,
        "etaText": f"~{max(1, total)} phút",
        "progressNote": f"Worker {WORKER_VERSION} đang xử lý {total} video",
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

    batch_sz = HOME_PARALLEL_DL if IS_HOME_WORKER else 1
    slice_cap = (6 if IS_HOME_WORKER else 5) if total > 6 else len(pending_indices)

    def _run_one_slot(idx_slot: int) -> Tuple[int, Dict[str, Any]]:
        ent = entries[idx_slot]
        o_idx = idx_slot + 1
        with PL_UPDATE_LOCK:
            pl_items[idx_slot]["status"] = "DOWNLOADING"
            pl_items[idx_slot]["step"] = 2
            pl_items[idx_slot]["note"] = f"Đang tải ({batch_sz} luồng)..."
        r_one = process_single_video(qid, stream_type, ent, o_idx, total, owner_uid=owner_uid, playlist_title=pl_title)
        return idx_slot, r_one

    ptr = 0
    while ptr < len(pending_indices):
        if CANCEL_REQUESTED or SYSTEM_PAUSED:
            log_cmd("[HE THONG] Nhan lenh Tam Dung / Huy tu Web App -> Dung an toan!")
            break
        if total > 6 and processed_this_slice >= slice_cap:
            log_cmd(f"[FAIR-QUEUE] Da xong lo {processed_this_slice} video cua playlist lon -> Chuyen luot cong bang sang playlist/User khac (tu quay lai)...")
            timed_out_gracefully = True
            break
        if (not IS_HOME_WORKER) and remaining_runtime_sec() < 300:
            log_cmd("[HE THONG] Gan het thoi gian 1 phien GitHub Actions (45p) -> Luu tien do & ban giao phien ke tiep!")
            timed_out_gracefully = True
            break

        remain_slice = slice_cap - processed_this_slice if total > 6 else batch_sz
        take_n = max(1, min(batch_sz, remain_slice, len(pending_indices) - ptr))
        cur_batch = pending_indices[ptr : ptr + take_n]
        ptr += take_n

        first_o = cur_batch[0] + 1
        last_o = cur_batch[-1] + 1
        lbl_range = f"#{first_o}" if take_n == 1 else f"#{first_o}–#{last_o} ({take_n} luồng)"
        base_pct = int(15 + (done_count / max(1, total)) * 80)
        rem_cnt = max(0, total - done_count)
        set_hb(
            isBusy=True,
            activeQueueUuid=qid,
            activePhase=f"Đang tải [{pl_title[:140]}] {lbl_range}/{total} (còn {rem_cnt} vid)",
            activeStepNum=2,
            activePercent=min(95, base_pct),
            activeEta=f"Còn {rem_cnt} vid",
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
            if res.get("title"):
                item["title"] = res["title"]
            if res.get("channel"):
                item["channel"] = res["channel"]
            if res.get("duration"):
                item["duration"] = res["duration"]
            if res.get("sizeMb"):
                item["sizeMb"] = res["sizeMb"]
            if res.get("ok"):
                st_r = res.get("status", "DONE")
                item["status"] = st_r
                item["step"] = 5 if st_r in ("DONE", "SKIPPED") else 4
                item["cardUuid"] = res.get("cardUuid", item.get("cardUuid", ""))
                item["driveUrl"] = res.get("driveUrl", item.get("driveUrl", ""))
                if res.get("folderUrl"):
                    item["folderUrl"] = res.get("folderUrl", "")
                item["excelUrl"] = res.get("excelUrl", item.get("excelUrl", ""))
                item["note"] = res.get("note", "Hoàn tất ✓")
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
                item["note"] = str(res.get("error") or "Lỗi tải video")[:240]

        pct_after = min(98, int(15 + (done_count / max(1, total)) * 83))
        call_gas({
            "action": "updatePlaylistItems",
            "queueUuid": qid,
            "status": "PROCESSING",
            "items": pl_items,
            "cardUuid": last_card_uuid,
            "currentStep": f"Xong {done_count}/{total} vid • Còn {max(0, total - done_count)} vid ({batch_sz} luồng)",
            "progressPercent": pct_after,
            "etaText": f"Còn {max(0, total - done_count)} vid",
        }, retries=1)

        if CLOUD_PACING_SEC > 0 and ptr < len(pending_indices) and not CANCEL_REQUESTED and not SYSTEM_PAUSED:
            time.sleep(CLOUD_PACING_SEC)

    if timed_out_gracefully or SYSTEM_PAUSED:
        call_gas({
            "action": "updatePlaylistItems",
            "queueUuid": qid,
            "status": "PENDING",
            "items": pl_items,
            "currentStep": f"Tạm nghỉ / Bàn giao phiên kế tiếp ({done_count}/{total} video đã xong)",
            "progressPercent": min(95, int((done_count / max(1, total)) * 100)),
            "etaText": "Tự chạy tiếp...",
            "progressNote": "Worker sẽ tự động tiếp tục phần còn lại!",
        })
        return timed_out_gracefully

    final_st = "PARTIAL_ERROR" if err_count > 0 else "DONE"
    call_gas({
        "action": "updatePlaylistItems",
        "queueUuid": qid,
        "status": final_st,
        "items": pl_items,
        "currentStep": "Hoàn tất 100% ✓" if err_count == 0 else f"Xong {done_count}/{total} (Còn {err_count} video lỗi)",
        "progressPercent": 100,
        "etaText": "Đã xong ✓" if err_count == 0 else "Cần thử lại",
        "progressNote": f"Hoàn tất: {done_count} xong, {err_count} lỗi.",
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
        log_cmd(f"[DON RAC] Da tu dong xoa {cleaned} thu muc tam cu -> Giai phong bo nho ✓")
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

    if IS_GITHUB_ACTIONS and not IS_HOME_WORKER and HOME_WORKER_ONLINE_REMOTE:
        log_cmd("[HYBRID] Android/Home Worker (IP Viet Nam) dang ONLINE -> GitHub Actions nhuong quyen!")
        return

    m_gs = re.search(r"/s/([A-Za-z0-9_-]+)/exec$", GAS_URL)
    gas_suf = ("..." + m_gs.group(1)[-6:]) if m_gs else "custom"
    log_cmd(
        f"=== MEDFLOW {WORKER_VERSION} [{mode_lbl}] ONLINE | Server={srv_ver_lbl} ({gas_suf}) | yt-dlp {ver} | JS={js_rt} "
        f"| aria2c={'ON-8X' if HAS_ARIA2 else 'OFF'} | PO_Token={'ON' if pot_ok else 'OFF'} | Groq={'CO' if GROQ_API_KEY else 'CHUA CAI'} ==="
    )

    hb_thread = threading.Thread(target=heartbeat_loop, daemon=True)
    hb_thread.start()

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
                log_cmd("[HE THONG] Hang doi Video dang trong (0 PENDING) -> Hoan tat phien Cloud sach se!")
                break

            if IS_HOME_WORKER:
                prepare_cookies()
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
                need_chain = True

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
# OPTIONAL NATIVE PADDLEOCR / PP-STRUCTURE PYTHON ENGINE + XY-CUT
# ==============================================================================
class MedFlowPaddleOCREngine:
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
