"""
MeetNote — ระบบบันทึกและสรุปการประชุมภายในทีม
Backend: FastAPI + SQLite (ไฟล์เดียว)

รัน:      python main.py
สร้าง cert HTTPS (ให้มือถือ/เครื่องอื่นอัดเสียงได้):  python main.py --make-cert
"""
import os
import re
import sys
import json
import time
import uuid
import wave
import queue
import asyncio
import shutil
import socket
import sqlite3
import ipaddress
import tempfile
import threading
import subprocess
import traceback
import datetime as dt
from pathlib import Path
from typing import Optional, List
from urllib.parse import quote
from contextlib import contextmanager, asynccontextmanager

import httpx
from dotenv import load_dotenv
import secrets
import hashlib
from fastapi import FastAPI, HTTPException, UploadFile, File, Form, Request, WebSocket
from fastapi.responses import JSONResponse
from fastapi.responses import FileResponse, Response, PlainTextResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

# ════════════════════════════════════════════════════════════════════
# 1) การตั้งค่า (อ่านจาก .env)
# ════════════════════════════════════════════════════════════════════
APP_NAME = "MeetNote"  # ชื่อเว็บตายตัว
BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

# ใบรับรองสำหรับ "เรียก API ภายนอก" (Claude/OpenAI/Gemini) เท่านั้น:
# ถ้าติดตั้ง truststore จะใช้ใบรับรองของ Windows (รองรับบริษัทที่มี proxy ตรวจ SSL)
# ห้ามใช้ truststore.inject_into_ssl() เพราะบน Windows จะทำให้ HTTPS ของเว็บ MeetNote เองใช้ไม่ได้
try:
    import ssl as _ssl
    import truststore
    HTTP_VERIFY = truststore.SSLContext(_ssl.PROTOCOL_TLS_CLIENT)
except Exception:
    HTTP_VERIFY = True


def http_post(url: str, **kw):
    return httpx.post(url, verify=HTTP_VERIFY, **kw)


def env(key: str, default: str = "") -> str:
    return (os.getenv(key) or default).strip()


DATA_DIR = Path(env("DATA_DIR", str(BASE_DIR / "data")))
UPLOAD_DIR = DATA_DIR / "uploads"
WORK_DIR = DATA_DIR / "work"
FONT_DIR = BASE_DIR / "fonts"
DB_PATH = DATA_DIR / "meetnote.db"
for _d in (DATA_DIR, UPLOAD_DIR, WORK_DIR, FONT_DIR):
    _d.mkdir(parents=True, exist_ok=True)

HOST = env("HOST", "0.0.0.0")
PORT = int(env("PORT", "8800"))

# LLM สำหรับสรุป: claude | openai | gemini | ollama
LLM_PROVIDER = env("LLM_PROVIDER", "gemini").lower()
ANTHROPIC_API_KEY = env("ANTHROPIC_API_KEY")
CLAUDE_MODEL = env("CLAUDE_MODEL", "claude-sonnet-5-5")
OPENAI_API_KEY = env("OPENAI_API_KEY")
OPENAI_MODEL = env("OPENAI_MODEL", "gpt-4.1-mini")
OPENAI_BASE_URL = env("OPENAI_BASE_URL", "https://api.openai.com/v1").rstrip("/")
GEMINI_MODEL = env("GEMINI_MODEL", "gemini-3.6-flash")
OLLAMA_URL = env("OLLAMA_URL", "http://localhost:11434").rstrip("/")
OLLAMA_MODEL = env("OLLAMA_MODEL", "qwen2.5:14b")

# ถอดเสียง: local (faster-whisper ในเครื่อง) | openai (Whisper API) | groq (Whisper บน Groq) | gemini (Gemini API)
TRANSCRIBE_PROVIDER = env("TRANSCRIBE_PROVIDER", "local").lower()
OPENAI_TRANSCRIBE_MODEL = env("OPENAI_TRANSCRIBE_MODEL", "whisper-1")
WHISPER_PROMPT_EN = env("WHISPER_PROMPT_EN", "Team meeting at a food manufacturing plant (production line, QC/QA). "
                        "Terms: QC, QA, CCP, GMP, HACCP, downtime, spec, line, defect, batch.")
GEMINI_TRANSCRIBE_MODEL = env("GEMINI_TRANSCRIBE_MODEL", "")  # ว่าง = ใช้ GEMINI_MODEL
# รุ่นสำรอง: ถ้ารุ่นหลักขึ้น 503/429 (คนใช้เยอะ/โควตาเต็ม) จะลองรุ่นเหล่านี้ต่อ (คั่นด้วย ,)
GEMINI_FALLBACK_MODELS = [m.strip() for m in env("GEMINI_FALLBACK_MODELS", "gemini-3.5-flash-lite,gemini-2.5-flash").split(",") if m.strip()]
# Groq: ถอดเสียงด้วย Whisper large-v3 บนคลาวด์ (มีโควตาฟรี)
GROQ_API_KEY = env("GROQ_API_KEY")
# ข้อความสดระหว่างอัด: ส่งเสียงทีละช่วงสั้นๆ (~5 วิ) ไปถอดทันที — ใช้ตัวเดียวกับ TRANSCRIBE_PROVIDER ถ้าไม่ตั้ง
LIVE_TRANSCRIBE = env("LIVE_TRANSCRIBE", "0") not in ("0", "false", "no", "")   # ค่าเริ่มต้น = ปิด (ประหยัดโควตา)
LIVE_PROVIDER = (env("LIVE_PROVIDER", "") or "").lower()
# แปลข้อความสด (อังกฤษ → ไทย) แยกจากตัวถอดเสียง เพื่อไม่ให้แย่งโควตากัน
#   gemini (ค่าเริ่มต้น: ใช้รุ่นเบา เช่น gemini-3.5-flash-lite ซึ่งมีโควตาแยกจากรุ่นที่ใช้ถอดเสียง) | groq | openai | claude
LIVE_TRANSLATE_PROVIDER = (env("LIVE_TRANSLATE_PROVIDER", "gemini") or "gemini").lower()
LIVE_TRANSLATE_MODEL = env("LIVE_TRANSLATE_MODEL", "")
# Gemini key แยกสำหรับข้อความสด (ถอดเสียงจาก Teams ระหว่างประชุม) — ว่าง = ใช้ GEMINI_API_KEY
LIVE_GEMINI_KEY = env("LIVE_GEMINI_KEY", "")


class KeyPool:
    """API key หลายตัว: ตัวไหนโควตาเต็ม (429) จะพักไว้แล้วสลับไปใช้ตัวถัดไปทันที
    ใส่ใน .env คั่นด้วย , เช่น GEMINI_API_KEY=key1,key2,key3  หรือ GEMINI_API_KEY_2=..., GEMINI_API_KEY_3=..."""

    def __init__(self, name: str, keys: List[str]):
        self.name = name
        self.keys = list(dict.fromkeys(k for k in keys if k))
        self.cur = 0
        self.until: dict = {}        # (key, model) → เวลาที่พักจนถึง
        self.daily: set = set()      # (key, model) ที่โควตารายวันหมด
        self.lock = threading.Lock()

    def pick(self, model: str) -> str:
        """key ที่ใช้ได้ตอนนี้ (เริ่มจากตัวที่ใช้อยู่) — ว่าง = ทุกตัวกำลังพักโควตา"""
        t = time.time()
        with self.lock:
            for i in range(len(self.keys)):
                j = (self.cur + i) % len(self.keys)
                k = self.keys[j]
                if self.until.get((k, model), 0) <= t:
                    self.daily.discard((k, model))
                    self.cur = j
                    return k
        return ""

    def block(self, key: str, model: str, sec: float, daily: bool = False):
        with self.lock:
            self.until[(key, model)] = time.time() + sec
            if daily:
                self.daily.add((key, model))
            if self.keys and self.keys[self.cur] == key:
                self.cur = (self.cur + 1) % len(self.keys)
        print(f"[Gemini] key {self.tail(key)} ({self.name}) {model}: โควตา{'รายวัน' if daily else 'ต่อนาที'}เต็ม "
              f"→ พัก {f'{sec:.0f} วินาที' if sec < 120 else f'{sec / 60:.0f} นาที'}" + (f", สลับไปใช้ key ถัดไป" if len(self.keys) > 1 else ""))

    def wait_sec(self, model: str):
        """อีกกี่วินาทีจะมี key ว่าง (None = ทุกตัวโควตารายวันหมด)"""
        t = time.time()
        waits = [self.until.get((k, model), 0) - t for k in self.keys if (k, model) not in self.daily]
        return max(0.0, min(waits)) if waits else None

    @staticmethod
    def tail(k: str) -> str:
        return f"…{k[-4:]}" if k else "-"

    def status(self) -> dict:
        t = time.time()
        rows = []
        for k in self.keys:
            blk = [(m, u) for (kk, m), u in self.until.items() if kk == k and u > t]
            rows.append({"key": self.tail(k), "ok": not blk,
                         "resting": [{"model": m, "sec": int(u - t), "daily": (k, m) in self.daily} for m, u in blk]})
        return {"name": self.name, "total": len(self.keys), "ok": sum(r["ok"] for r in rows), "keys": rows}


def _key_list(base: str) -> List[str]:
    keys = [k.strip() for k in re.split(r"[,\s;]+", env(base, "")) if k.strip()]
    keys += [env(f"{base}_{i}", "").strip() for i in range(2, 51)]
    keys = [k for k in keys if k]
    ok = [k for k in keys if re.fullmatch(r"[A-Za-z0-9._\-]{20,}", k)]
    for k in keys:
        if k not in ok:
            print(f"[แจ้งเตือน] {base}: ข้าม key ที่ไม่ถูกต้อง \"{k[:12]}...\" (ยังไม่ได้ใส่ key จริง?)")
    return ok


GEMINI_POOL = KeyPool("หลัก", _key_list("GEMINI_API_KEY"))
GEMINI_API_KEY = GEMINI_POOL.keys[0] if GEMINI_POOL.keys else ""
LIVE_POOL = KeyPool("ข้อความสด", _key_list("LIVE_GEMINI_KEY")) if _key_list("LIVE_GEMINI_KEY") else GEMINI_POOL
LIVE_GEMINI_KEY = LIVE_POOL.keys[0] if LIVE_POOL.keys else ""
TR_POOL = KeyPool("แปลสด", _key_list("LIVE_TRANSLATE_KEY")) if _key_list("LIVE_TRANSLATE_KEY") else GEMINI_POOL
LIVE_TRANSLATE_KEY = (_key_list("LIVE_TRANSLATE_KEY") or [""])[0]
# ถอดข้อความสดระหว่างคนกำลังพูด (ทุก 1.5 วิ) — ขึ้นไวขึ้นแต่ใช้โควตามากขึ้น ~3-4 เท่า | 0 = รอพูดจบประโยคค่อยถอด
LIVE_INTERIM = env("LIVE_INTERIM", "1") not in ("0", "false", "no", "")      # API key ตัวที่ 2 (ไม่บังคับ) — ว่าง = ใช้ key หลักของ provider นั้น
GROQ_TRANSCRIBE_MODEL = env("GROQ_TRANSCRIBE_MODEL", "whisper-large-v3")
WHISPER_MODEL = env("WHISPER_MODEL", "large-v3")
WHISPER_DEVICE = env("WHISPER_DEVICE", "auto")      # auto | cuda | cpu
WHISPER_COMPUTE = env("WHISPER_COMPUTE", "auto")    # auto | float16 | int8_float16 | int8
WHISPER_LANGUAGE = env("WHISPER_LANGUAGE", "th")
WHISPER_PROMPT = env(
    "WHISPER_PROMPT",
    "บันทึกการประชุมทีมไลน์ผลิตและ QC มีศัพท์ภาษาอังกฤษปน เช่น QC, QA, CCP, GMP, HACCP, downtime, spec, line",
)

CHUNK_MIN = float(env("CHUNK_MINUTES", "5"))  # ตัดเสียงเป็นช่วงละกี่นาที (ถอดเสร็จช่วงไหนแสดงผลทันที)
SUMMARY_CHUNK_CHARS = int(env("SUMMARY_CHUNK_CHARS", "15000"))  # transcript ยาวกว่านี้จะสรุปทีละช่วง

FFMPEG = env("FFMPEG_PATH", "ffmpeg").strip().strip('"')


def _find_ffmpeg(cur: str) -> str:
    """หา ffmpeg อัตโนมัติ ถ้าค่าใน .env ใช้ไม่ได้ (ไม่อยู่ใน PATH / path ผิด)"""
    if shutil.which(cur) or Path(cur).is_file():
        return cur
    cands = [BASE_DIR / "ffmpeg.exe", BASE_DIR / "ffmpeg" / "bin" / "ffmpeg.exe", Path(r"C:\ffmpeg\bin\ffmpeg.exe"),
             Path(r"C:\ffmpeg\ffmpeg.exe"), Path(r"D:\ffmpeg\bin\ffmpeg.exe"), Path(r"E:\ffmpeg\bin\ffmpeg.exe"),
             Path(os.environ.get("LOCALAPPDATA", "")) / "Microsoft" / "WinGet" / "Links" / "ffmpeg.exe"]
    for c in cands:
        if c.is_file():
            return str(c)
    for root in (Path(r"C:\ffmpeg"), Path(r"C:\Program Files\ffmpeg")):
        if root.is_dir():
            hit = next(root.rglob("ffmpeg.exe"), None)
            if hit:
                return str(hit)
    return cur


FFMPEG = _find_ffmpeg(FFMPEG)
DOCX_FONT = env("DOCX_FONT", "TH Sarabun New")
DOCX_FONT_SIZE = float(env("DOCX_FONT_SIZE", "16"))
MAX_UPLOAD_MB = int(env("MAX_UPLOAD_MB", "1024"))
# ── บัญชีผู้ใช้ ── ทุกคนมีชื่อ + รหัสผ่านของตัวเอง เห็นเฉพาะการประชุมของตัวเอง
# ผู้ดูแล (admin) คนแรกสร้างจาก ADMIN_NAME / ADMIN_PASSWORD ตอนเปิดครั้งแรก แล้วไปเพิ่มคนอื่นในหน้าเว็บ
ADMIN_NAME = env("ADMIN_NAME", "admin")
ADMIN_PASSWORD = env("ADMIN_PASSWORD", "")
MIN_PASSWORD = int(env("MIN_PASSWORD_LENGTH", "8"))
# สมัครสมาชิกจากหน้า login: approve = สมัครได้แต่ต้องรอผู้ดูแลอนุมัติ (ค่าเริ่มต้น) | open = ใช้ได้ทันที | off = ปิดการสมัคร
SIGNUP = (env("SIGNUP", "approve") or "approve").lower()
SIGNUP_CODE = env("SIGNUP_CODE", "")
# ไม่ได้ใช้งานเกินกี่วัน → ระงับบัญชีอัตโนมัติ ต้องให้ผู้ดูแลเปิดให้ (0 = ไม่ระงับ) — ไม่ใช้กับผู้ดูแล
INACTIVE_DAYS = int(env("INACTIVE_DAYS", "14") or 0)
INACTIVE_MSG = (f"บัญชีนี้ถูกระงับ เพราะไม่ได้เข้าใช้งานเกิน {INACTIVE_DAYS} วัน — "
                "แจ้งผู้ดูแลระบบให้เปิดใช้งานบัญชีอีกครั้ง")             # ถ้าตั้งไว้ ต้องกรอกรหัสเชิญนี้ตอนสมัคร
SESSION_DAYS = int(env("SESSION_DAYS", "30"))  # จำการล็อกอินกี่วัน
COOKIE = "meetnote_session"
# อยู่หลัง reverse proxy (Caddy/nginx) → อ่าน IP จริงจาก X-Forwarded-For และตั้ง cookie แบบ Secure
BEHIND_PROXY = env("BEHIND_PROXY", "0") in ("1", "true", "yes")
PUBLIC_URL = env("PUBLIC_URL", "")               # เช่น https://meetnote.example.com (ใช้แสดงตอนเปิดโปรแกรม)

# ห้องประชุมออนไลน์ (WebRTC): ภาพ/เสียงวิ่งตรงระหว่างเครื่องใน LAN ไม่ผ่านเซิร์ฟเวอร์
# ใช้ใน LAN เดียวกันไม่ต้องตั้งค่า | ถ้าต่อข้ามเครือข่าย/VPN ไม่ได้ ใส่ STUN/TURN เป็น JSON เช่น
# ICE_SERVERS=[{"urls":"stun:stun.l.google.com:19302"}]
try:
    ICE_SERVERS = json.loads(env("ICE_SERVERS", "[]") or "[]")
    if not isinstance(ICE_SERVERS, list):
        ICE_SERVERS = []
except json.JSONDecodeError:
    print("[แจ้งเตือน] ICE_SERVERS ใน .env ไม่ใช่ JSON ที่ถูกต้อง — ไม่ใช้ค่านี้")
    ICE_SERVERS = []
ROOM_MAX = int(env("ROOM_MAX_PEOPLE", "8"))  # แบบ mesh: แต่ละเครื่องส่งภาพให้ทุกคน จึงไม่ควรเกิน ~8 คน

ALLOWED_EXT = {".mp3", ".m4a", ".wav", ".mp4", ".webm", ".ogg", ".aac", ".mov", ".mkv", ".flac"}
PLAYABLE_EXT = {".mp3", ".m4a", ".wav", ".aac"}  # นอกนั้นจะสร้าง mp3 ไว้เล่นย้อนหลัง
STATUSES = ("pending", "in_progress", "done")
STATUS_TH = {"pending": "ค้าง", "in_progress": "กำลังทำ", "done": "เสร็จ"}
NA = "ไม่ระบุ"


def now() -> str:
    return dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")


# ════════════════════════════════════════════════════════════════════
# 2) ฐานข้อมูล SQLite
# ════════════════════════════════════════════════════════════════════
SCHEMA = """
CREATE TABLE IF NOT EXISTS meetings(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  title TEXT NOT NULL,
  category TEXT DEFAULT '',          -- ประเภท เช่น ประชุมไลน์ผลิต / ประชุม QC
  start_at TEXT NOT NULL,            -- 'YYYY-MM-DDTHH:MM'
  location TEXT DEFAULT '',
  participants TEXT DEFAULT '[]',    -- JSON list ชื่อผู้เข้าร่วม
  agenda TEXT DEFAULT '[]',          -- JSON list วาระ
  notes TEXT DEFAULT '',             -- โน้ตที่พิมพ์/วางเอง
  created_at TEXT, updated_at TEXT
);
CREATE TABLE IF NOT EXISTS media(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  meeting_id INTEGER NOT NULL REFERENCES meetings(id) ON DELETE CASCADE,
  filename TEXT, stored_path TEXT, play_path TEXT,
  kind TEXT DEFAULT 'upload',        -- upload | record
  duration REAL, created_at TEXT
);
CREATE TABLE IF NOT EXISTS segments(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  meeting_id INTEGER NOT NULL REFERENCES meetings(id) ON DELETE CASCADE,
  media_id INTEGER REFERENCES media(id) ON DELETE CASCADE,
  start REAL, "end" REAL, text TEXT, edited INTEGER DEFAULT 0
);
CREATE TABLE IF NOT EXISTS summaries(
  meeting_id INTEGER PRIMARY KEY REFERENCES meetings(id) ON DELETE CASCADE,
  data TEXT,                         -- JSON สรุป
  model TEXT, edited INTEGER DEFAULT 0,
  created_at TEXT, updated_at TEXT
);
CREATE TABLE IF NOT EXISTS action_items(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  meeting_id INTEGER NOT NULL REFERENCES meetings(id) ON DELETE CASCADE,
  task TEXT NOT NULL, owner TEXT DEFAULT 'ไม่ระบุ', due TEXT DEFAULT 'ไม่ระบุ',
  status TEXT DEFAULT 'pending',     -- pending | in_progress | done
  source TEXT DEFAULT 'ai',          -- ai | manual
  created_at TEXT, updated_at TEXT
);
CREATE TABLE IF NOT EXISTS jobs(
  id TEXT PRIMARY KEY,
  meeting_id INTEGER, media_id INTEGER,
  type TEXT,                         -- transcribe | summarize
  status TEXT,                       -- queued | running | done | error
  progress REAL DEFAULT 0, message TEXT DEFAULT '', error TEXT DEFAULT '',
  created_at TEXT, updated_at TEXT
);
CREATE TABLE IF NOT EXISTS chat(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  meeting_id INTEGER NOT NULL REFERENCES meetings(id) ON DELETE CASCADE,
  name TEXT, text TEXT, created_at TEXT    -- แชทจากห้องประชุมออนไลน์ (ใช้ประกอบการสรุปด้วย)
);
CREATE TABLE IF NOT EXISTS sessions(
  token TEXT PRIMARY KEY, name TEXT NOT NULL, created_at TEXT, last_seen TEXT
);
CREATE TABLE IF NOT EXISTS users(
  name TEXT PRIMARY KEY COLLATE NOCASE, pw_hash TEXT NOT NULL, is_admin INTEGER DEFAULT 0,
  disabled INTEGER DEFAULT 0, created_at TEXT, last_login TEXT,
  pending INTEGER DEFAULT 0, last_active TEXT
);
CREATE INDEX IF NOT EXISTS ix_seg_meeting ON segments(meeting_id, media_id, start);
CREATE INDEX IF NOT EXISTS ix_ai_meeting ON action_items(meeting_id);
CREATE INDEX IF NOT EXISTS ix_ai_status ON action_items(status);
CREATE INDEX IF NOT EXISTS ix_meet_start ON meetings(start_at);
CREATE INDEX IF NOT EXISTS ix_chat_meeting ON chat(meeting_id, id);
"""


def _connect() -> sqlite3.Connection:
    c = sqlite3.connect(DB_PATH, timeout=30, check_same_thread=False)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA foreign_keys=ON")
    return c


@contextmanager
def conn():
    c = _connect()
    try:
        yield c
        c.commit()
    finally:
        c.close()


def file_in_data(p) -> Optional[Path]:
    """หาไฟล์เสียงในโฟลเดอร์ data ปัจจุบัน — รองรับการย้ายเครื่อง/ย้ายโฟลเดอร์
    (ฐานข้อมูลเก็บ path เต็มของเครื่องเดิม เช่น D:\\meetnote\\data\\uploads\\x.webm)"""
    if not p:
        return None
    q = Path(p)
    if q.exists():
        return q
    name = re.split(r"[\\/]", str(p))[-1]
    alt = UPLOAD_DIR / name
    return alt if alt.exists() else None


def relink_media(c):
    """ย้ายเครื่องแล้ว path ในฐานข้อมูลชี้ไปที่เดิม → แก้ให้ชี้ไปที่โฟลเดอร์ data ปัจจุบัน"""
    fixed = 0
    for r in c.execute("SELECT id, stored_path, play_path FROM media").fetchall():
        new = {}
        for col in ("stored_path", "play_path"):
            v = r[col]
            if v and not Path(v).exists():
                f = file_in_data(v)
                if f:
                    new[col] = str(f)
        if new:
            c.execute(f"UPDATE media SET {', '.join(k + '=?' for k in new)} WHERE id=?", (*new.values(), r["id"]))
            fixed += 1
    if fixed:
        print(f"  [ย้ายเครื่อง] แก้ที่อยู่ไฟล์เสียง {fixed} ไฟล์ ให้ชี้ไปที่ {UPLOAD_DIR}")


def hash_pw(pw: str) -> str:
    salt = secrets.token_bytes(16)
    dk = hashlib.pbkdf2_hmac("sha256", pw.encode(), salt, 310_000)
    return f"pbkdf2$310000${salt.hex()}${dk.hex()}"


def check_pw(pw: str, stored: str) -> bool:
    try:
        _, it, salt, h = stored.split("$")
        dk = hashlib.pbkdf2_hmac("sha256", pw.encode(), bytes.fromhex(salt), int(it))
        return secrets.compare_digest(dk.hex(), h)
    except Exception:
        return False


def init_db():
    with conn() as c:
        c.execute("PRAGMA journal_mode=WAL")  # ให้หลายคนอ่าน/เขียนพร้อมกันได้ดีขึ้น
        c.executescript(SCHEMA)
        # เพิ่มคอลัมน์ใหม่ให้ฐานข้อมูลเดิม (อัปเกรดจากเวอร์ชันก่อน)
        for table, col in [("meetings", "created_by"), ("media", "uploaded_by"),
                           ("action_items", "updated_by"), ("summaries", "updated_by"), ("jobs", "chain"),
                           ("jobs", "partial"), ("jobs", "param"), ("segments", "trans"),
                           ("meetings", "trans_lang"), ("summaries", "trans_data"), ("summaries", "trans_lang"),
                           ("meetings", "language"), ("segments", "speaker"), ("media", "speakers"),
                           ("jobs", "retry_at"), ("jobs", "attempts"),
                           ("media", "tx_done"), ("media", "tx_total"), ("media", "tx_chunk")]:
            cols = [r[1] for r in c.execute(f"PRAGMA table_info({table})")]
            if col not in cols:
                c.execute(f"ALTER TABLE {table} ADD COLUMN {col} TEXT DEFAULT ''")
        relink_media(c)
        ucols = [r[1] for r in c.execute("PRAGMA table_info(users)")]
        if "pending" not in ucols:
            c.execute("ALTER TABLE users ADD COLUMN pending INTEGER DEFAULT 0")
        if "last_active" not in ucols:
            c.execute("ALTER TABLE users ADD COLUMN last_active TEXT")
        if "disabled_reason" not in ucols:
            c.execute("ALTER TABLE users ADD COLUMN disabled_reason TEXT DEFAULT ''")
            # เพิ่งเปิดใช้ระบบระงับบัญชี → เริ่มนับวันจากวันนี้ ไม่ระงับคนที่หายไปนานทันที
            c.execute("UPDATE users SET last_active=? WHERE disabled=0", (now(),))
        if not c.execute("SELECT 1 FROM users LIMIT 1").fetchone():
            # ครั้งแรก: ล้าง session แบบเก่า (รหัสทีม) แล้วสร้างผู้ดูแลคนแรก
            c.execute("DELETE FROM sessions")
            pw = ADMIN_PASSWORD or secrets.token_urlsafe(9)
            c.execute("INSERT INTO users(name,pw_hash,is_admin,created_at) VALUES(?,?,1,?)",
                      (ADMIN_NAME.strip() or "admin", hash_pw(pw), now()))
            print("\n  ════ สร้างบัญชีผู้ดูแลแล้ว ════")
            print(f"  ชื่อ: {ADMIN_NAME}")
            print("  รหัสผ่าน: " + ("(ตามที่ตั้งใน ADMIN_PASSWORD)" if ADMIN_PASSWORD else pw))
            print('  เข้าระบบแล้วกดปุ่ม "บัญชี / ผู้ใช้" → จัดการผู้ใช้ เพื่อเพิ่มคนในทีม\n')
        c.execute("DELETE FROM sessions WHERE last_seen < ?",
                  ((dt.datetime.now() - dt.timedelta(days=SESSION_DAYS)).strftime("%Y-%m-%d %H:%M:%S"),))
        # งานที่ค้างตอนปิดโปรแกรม → ทำต่ออัตโนมัติ (ถอดเสียงจะทำต่อจากช่วงที่ค้าง ไม่เริ่มใหม่)
        c.execute(
            "UPDATE jobs SET status='waiting', retry_at=?, error='', "
            "message='เซิร์ฟเวอร์เพิ่งเปิดใหม่ — กำลังทำต่อจากเดิม...', updated_at=? "
            "WHERE status IN ('queued','running','waiting')",
            (now(), now()),
        )


def jdump(x) -> str:
    return json.dumps(x, ensure_ascii=False)


def meeting_dict(r) -> dict:
    d = dict(r)
    d["participants"] = json.loads(d.get("participants") or "[]")
    d["agenda"] = json.loads(d.get("agenda") or "[]")
    return d


def get_meeting_or_404(c, mid: int):
    r = c.execute("SELECT * FROM meetings WHERE id=?", (mid,)).fetchone()
    if not r:
        raise HTTPException(404, "ไม่พบการประชุม")
    return r


# ════════════════════════════════════════════════════════════════════
# 3) Background jobs (ถอดเสียง / สรุป) — คิวแยก 2 ตัว ไม่ให้แย่ง GPU
# ════════════════════════════════════════════════════════════════════
TRANSCRIBE_Q: "queue.Queue[tuple]" = queue.Queue()
LLM_Q: "queue.Queue[tuple]" = queue.Queue()


def create_job(meeting_id: int, jtype: str, media_id: Optional[int] = None, chain: str = "",
               param: str = "") -> str:
    with conn() as c:
        # ถ้ามีงานเดิมค้างอยู่ ไม่สร้างซ้ำ
        q = "SELECT id FROM jobs WHERE meeting_id=? AND type=? AND status IN ('queued','running','waiting')"
        args = [meeting_id, jtype]
        if media_id:
            q += " AND media_id=?"
            args.append(media_id)
        old = c.execute(q.replace("SELECT id", "SELECT id, status"), args).fetchone()
        if old:
            if chain:
                c.execute("UPDATE jobs SET chain=? WHERE id=?", (chain, old["id"]))
            if old["status"] == "waiting":   # กดสั่งซ้ำระหว่างรอ API → ลองใหม่ทันที
                c.execute("UPDATE jobs SET retry_at=? WHERE id=?", (now(), old["id"]))
            return old["id"]
        jid = uuid.uuid4().hex[:12]
        c.execute(
            "INSERT INTO jobs(id,meeting_id,media_id,type,status,progress,message,chain,param,created_at,updated_at) "
            "VALUES(?,?,?,?,'queued',0,'รอคิว...',?,?,?,?)",
            (jid, meeting_id, media_id, jtype, chain, param, now(), now()),
        )
    (TRANSCRIBE_Q if jtype == "transcribe" else LLM_Q).put((jid, jtype, meeting_id, media_id))
    return jid


def update_job(jid: str, **kw):
    if not kw:
        return
    kw["updated_at"] = now()
    cols = ", ".join(f"{k}=?" for k in kw)
    with conn() as c:
        c.execute(f"UPDATE jobs SET {cols} WHERE id=?", (*kw.values(), jid))


def worker(q: "queue.Queue[tuple]"):
    while True:
        jid, jtype, meeting_id, media_id = q.get()
        try:
            update_job(jid, status="running", progress=0.01, message="เริ่มทำงาน...")
            if jtype == "transcribe":
                msg = run_transcribe(jid, media_id)
                if chain_next(jid, meeting_id):
                    msg += " — กำลังให้ AI สรุปต่อ"
            elif jtype == "translate_tx":
                msg = run_translate_transcript(jid, meeting_id)
                with conn() as c:
                    j = c.execute("SELECT chain FROM jobs WHERE id=?", (jid,)).fetchone()
                if j and j["chain"] == "summarize":
                    create_job(meeting_id, "summarize")
                    msg += " — กำลังให้ AI สรุปต่อ"
            elif jtype == "translate_sum":
                msg = run_translate_summary(jid, meeting_id)
            else:
                msg = run_summarize(jid, meeting_id)
            update_job(jid, status="done", progress=1.0, message=msg or "เสร็จแล้ว")
        except Exception as e:  # noqa
            if AUTO_RETRY and is_retryable(e) and schedule_retry(jid, jtype, meeting_id, media_id, e):
                pass
            else:
                traceback.print_exc()
                update_job(jid, status="error", error=friendly_error(e)[:1500], message="เกิดข้อผิดพลาด")
        finally:
            q.task_done()


# ── ลองใหม่อัตโนมัติเมื่อ API ใช้ไม่ได้ชั่วคราว (โควตาเต็ม / Google ไม่ว่าง / เน็ตหลุด) ──
AUTO_RETRY = env("AUTO_RETRY", "1") not in ("0", "false", "no", "")
RETRY_MAX_HOURS = float(env("RETRY_MAX_HOURS", "36"))     # ลองต่อได้นานสุดกี่ชั่วโมง แล้วค่อยยอมแพ้
_RETRY_STEPS = [2, 5, 10, 20, 30, 60]                       # นาทีที่รอ ครั้งที่ 1, 2, 3, ... (สูงสุด 60)


class ApiUnavailable(RuntimeError):
    """API ใช้ไม่ได้ชั่วคราว — ลองใหม่ภายหลังได้"""


def is_retryable(e: BaseException) -> bool:
    while e is not None:
        if isinstance(e, (ApiUnavailable, LiveBusy, httpx.TransportError)):
            return True
        msg = str(e)
        if re.search(r"error (429|5\d\d)\b|\b(429|503)\b|โควตา|ไม่ว่าง|timed? ?out|connection (reset|refused|aborted)", msg, re.I) \
                and "ไม่พบ" not in msg:
            return True
        e = e.__cause__ or e.__context__
    return False


def schedule_retry(jid: str, jtype: str, meeting_id: int, media_id, e: BaseException) -> bool:
    with conn() as c:
        j = c.execute("SELECT attempts, created_at FROM jobs WHERE id=?", (jid,)).fetchone()
        if not j:
            return False
        n = int(j["attempts"] or 0) + 1
    try:
        age_h = (dt.datetime.now() - dt.datetime.strptime(j["created_at"], "%Y-%m-%d %H:%M:%S")).total_seconds() / 3600
    except Exception:
        age_h = 0
    if age_h > RETRY_MAX_HOURS:
        return False
    wait_min = _RETRY_STEPS[min(n - 1, len(_RETRY_STEPS) - 1)]
    w = GEMINI_POOL.wait_sec(GEMINI_TRANSCRIBE_MODEL or GEMINI_MODEL) if GEMINI_POOL.keys else None
    if w is not None and w > 0:                       # key ว่างเร็วกว่านั้น → ลองเมื่อ key ว่าง
        wait_min = max(1, min(wait_min, w / 60 + 0.5))
    at = dt.datetime.now() + dt.timedelta(minutes=wait_min)
    done = ""
    if jtype == "transcribe":
        tp = transcribe_progress(media_id)
        if tp and tp[1]:
            done = f" — ถอดแล้ว {tp[0]}/{tp[1]} ช่วง (เก็บไว้แล้ว จะทำต่อจากช่วงที่ค้าง ไม่ถอดใหม่)"
    reason = friendly_error(e).split(" — ")[0][:160]
    update_job(jid, status="waiting", attempts=str(n), retry_at=at.strftime("%Y-%m-%d %H:%M:%S"), error="",
               message=f"API ใช้ไม่ได้ชั่วคราว ({reason}) — จะลองต่ออัตโนมัติเวลา {at:%H:%M} น. (ครั้งที่ {n}){done}")
    print(f"[ลองใหม่] งาน {jtype} {jid}: จะลองอีกครั้ง {at:%H:%M} (ครั้งที่ {n}) — {reason}")
    return True


def transcribe_progress(media_id):
    if not media_id:
        return None
    with conn() as c:
        r = c.execute("SELECT tx_done, tx_total FROM media WHERE id=?", (media_id,)).fetchone()
    if not r:
        return None
    return int(r["tx_done"] or 0), int(r["tx_total"] or 0)


def last_used(u) -> str:
    """เวลาที่ใช้งานล่าสุดของบัญชี (ถ้ายังไม่เคยเข้า ใช้วันที่สร้างบัญชี)"""
    return max((u["last_active"] or ""), (u["last_login"] or ""), (u["created_at"] or ""))


def suspend_inactive() -> int:
    """ระงับบัญชีที่ไม่ได้ใช้งานเกิน INACTIVE_DAYS วัน (ไม่รวมผู้ดูแล / บัญชีรออนุมัติ / ที่ปิดอยู่แล้ว)"""
    if INACTIVE_DAYS <= 0:
        return 0
    cut = (dt.datetime.now() - dt.timedelta(days=INACTIVE_DAYS)).strftime("%Y-%m-%d %H:%M:%S")
    n = 0
    with conn() as c:
        for u in c.execute("SELECT name, last_active, last_login, created_at FROM users "
                           "WHERE is_admin=0 AND disabled=0 AND COALESCE(pending,0)=0").fetchall():
            a = ACTIVE.get(u["name"].lower())
            if a and time.time() - a["t"] < 3600:      # เพิ่งใช้งาน (ยังไม่ได้บันทึกลงฐานข้อมูล)
                continue
            if last_used(u) and last_used(u) < cut:
                c.execute("UPDATE users SET disabled=1, disabled_reason='inactive' WHERE name=?", (u["name"],))
                c.execute("DELETE FROM sessions WHERE name=?", (u["name"],))
                print(f"[บัญชี] ระงับ {u['name']} — ไม่ได้ใช้งานตั้งแต่ {last_used(u)[:10]} (เกิน {INACTIVE_DAYS} วัน)")
                n += 1
    return n


def retry_scheduler():
    """ทุก 20 วินาที: งานที่ถึงเวลาลองใหม่ → ใส่กลับเข้าคิว | ทุก 1 ชม.: ระงับบัญชีที่ไม่ได้ใช้งานนาน"""
    last_sweep = 0.0
    while True:
        if time.time() - last_sweep > 3600:
            last_sweep = time.time()
            try:
                suspend_inactive()
            except Exception as e:
                print("[บัญชี] ตรวจบัญชีไม่ได้ใช้งาน:", e)
        try:
            with conn() as c:
                due = [dict(r) for r in c.execute(
                    "SELECT id, type, meeting_id, media_id FROM jobs WHERE status='waiting' AND retry_at<=?", (now(),))]
                for j in due:
                    c.execute("UPDATE jobs SET status='queued', message='กำลังลองใหม่...', updated_at=? WHERE id=?",
                              (now(), j["id"]))
            for j in due:
                (TRANSCRIBE_Q if j["type"] == "transcribe" else LLM_Q).put(
                    (j["id"], j["type"], j["meeting_id"], j["media_id"]))
        except Exception as e:
            print("[ลองใหม่] scheduler:", e)
        time.sleep(20)


def chain_next(jid: str, meeting_id: int) -> bool:
    """ถอดเสียงเสร็จแล้ว ถ้าสั่งให้สรุปอัตโนมัติ → สร้างงานสรุปต่อ
    (ถ้ายังมีไฟล์อื่นของการประชุมเดียวกันรอถอดอยู่ ให้ไฟล์สุดท้ายเป็นตัวสั่งสรุป)"""
    with conn() as c:
        j = c.execute("SELECT chain FROM jobs WHERE id=?", (jid,)).fetchone()
        if not j or j["chain"] != "summarize":
            return False
        others = c.execute("SELECT id FROM jobs WHERE meeting_id=? AND type='transcribe' AND id!=? "
                           "AND status IN ('queued','running','waiting')", (meeting_id, jid)).fetchall()
        if others:
            c.executemany("UPDATE jobs SET chain='summarize' WHERE id=?", [(o["id"],) for o in others])
            return False
    if AUTO_TRANSLATE_EN and transcript_is_english(meeting_id):
        # ประชุมภาษาอังกฤษ → แปล transcript เป็นไทยก่อน แล้วค่อยสรุปจากคำแปล
        create_job(meeting_id, "translate_tx", chain="summarize", param="th")
        return True
    create_job(meeting_id, "summarize")
    return True


# ถอดเสียงเสร็จแล้วถ้าเป็นภาษาอังกฤษ → แปลเป็นไทยก่อนสรุป (0 = สรุปจากภาษาอังกฤษตรงๆ)
AUTO_TRANSLATE_EN = env("AUTO_TRANSLATE_EN", "1") not in ("0", "false", "no", "")


def transcript_is_english(mid: int) -> bool:
    """transcript ส่วนใหญ่เป็นภาษาอังกฤษไหม (ตัวอักษรไทย < 30% ของตัวอักษรทั้งหมด)"""
    with conn() as c:
        text = " ".join(r[0] or "" for r in c.execute(
            "SELECT text FROM segments WHERE meeting_id=? ORDER BY media_id,start LIMIT 400", (mid,)))
    th = len(_THAI.findall(text))
    en = len(re.findall(r"[A-Za-z]", text))
    return (th + en) >= 40 and th / (th + en) < 0.3


def friendly_error(e: Exception) -> str:
    msg = str(e)
    low = msg.lower()
    if ("huggingface" in low or "snapshot folder" in low or "hub" in low) and \
            ("ssl" in low or "connect" in low or "internet" in low):
        return ("โหลดโมเดลถอดเสียง (Whisper) จากอินเทอร์เน็ตไม่ได้ — เน็ตบริษัทอาจบล็อก huggingface.co "
                "วิธีแก้: ตั้ง TRANSCRIBE_PROVIDER=gemini ใน .env เพื่อให้ Gemini ถอดเสียงแทน แล้วรีสตาร์ท "
                "(หรือดูหัวข้อ \"กรณีเครื่องโหลดโมเดลถอดเสียงไม่ได้\" ใน README) "
                f"| รายละเอียด: {msg[:300]}")
    if "ssl" in low or "certificate" in low:
        return f"เชื่อมต่อ API ไม่ได้ (SSL) — เน็ตบริษัทอาจบล็อกหรือมี proxy ตรวจ SSL | รายละเอียด: {msg[:300]}"
    return msg


# ════════════════════════════════════════════════════════════════════
# 4) เสียง: ffmpeg แปลงไฟล์ + ตัดช่วง + ถอดเสียง
# ════════════════════════════════════════════════════════════════════
def run_ff(args: List[str]):
    cmd = [FFMPEG, "-y", "-hide_banner", "-loglevel", "error", *args]
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace")
    except FileNotFoundError:
        raise RuntimeError("ไม่พบ ffmpeg — ติดตั้ง ffmpeg และเพิ่มใน PATH หรือกำหนด FFMPEG_PATH ใน .env")
    if p.returncode != 0:
        raise RuntimeError("ffmpeg แปลงไฟล์ไม่สำเร็จ: " + (p.stderr or "")[-400:])


SILENCE_DB = float(env("SILENCE_DB", "-45"))   # ช่วงที่เสียงดังสุดเบากว่านี้ (dB) = เงียบ ไม่ส่งไปถอด (ประหยัดโควตา)


def audio_peak_db(path: Path) -> float:
    """ความดังสูงสุดของไฟล์ (dB, 0 = ดังสุด) — ใช้เช็กว่าไฟล์มีเสียงจริงไหม"""
    try:
        p = subprocess.run([FFMPEG, "-hide_banner", "-nostats", "-i", str(path), "-af", "volumedetect", "-f", "null", "-"],
                           capture_output=True, text=True, encoding="utf-8", errors="replace")
        m = re.search(r"max_volume:\s*(-?[\d.]+|-inf)\s*dB", p.stderr)
        if m:
            return -120.0 if m.group(1) == "-inf" else float(m.group(1))
    except Exception:
        pass
    return 0.0   # วัดไม่ได้ → ถือว่ามีเสียง (ส่งไปถอดตามปกติ)


def wav_duration(path: Path) -> float:
    with wave.open(str(path)) as w:
        return w.getnframes() / float(w.getframerate())


_WHISPER = None
_WHISPER_LOCK = threading.Lock()


def get_whisper():
    global _WHISPER
    with _WHISPER_LOCK:
        if _WHISPER is None:
            from faster_whisper import WhisperModel  # import ตอนใช้ เพื่อให้เปิดเว็บได้เร็ว

            device, compute = WHISPER_DEVICE, WHISPER_COMPUTE
            if device == "auto":
                try:
                    import ctranslate2
                    device = "cuda" if ctranslate2.get_cuda_device_count() > 0 else "cpu"
                except Exception:
                    device = "cpu"
            if compute == "auto":
                compute = "float16" if device == "cuda" else "int8"
            print(f"[whisper] โหลดโมเดล {WHISPER_MODEL} บน {device} ({compute}) ...")
            _WHISPER = WhisperModel(WHISPER_MODEL, device=device, compute_type=compute)
        return _WHISPER


SPOKEN_LANGS = {"th": "ภาษาไทย", "en": "ภาษาอังกฤษ", "auto": "ตรวจภาษาเอง"}


def tx_lang_cfg(lang: str):
    """ภาษาที่พูดในประชุม → (รหัสภาษาให้ Whisper หรือ None = ตรวจเอง, prompt คำศัพท์)"""
    if lang == "en":
        return "en", WHISPER_PROMPT_EN
    if lang == "auto":
        return None, ""
    return (WHISPER_LANGUAGE or "th"), WHISPER_PROMPT


def transcribe_local(path: Path, dur: float, prog, lang: str = "th", **_) -> List[tuple]:
    code, hint = tx_lang_cfg(lang)
    model = get_whisper()
    segs, _info = model.transcribe(
        str(path),
        language=code,
        initial_prompt=hint or None,
        vad_filter=True,                    # ตัดช่วงเงียบ ลดการหลอน
        beam_size=5,
        condition_on_previous_text=False,   # กันอาการพูดวนซ้ำในไฟล์ยาว
    )
    out, last = [], 0.0
    for s in segs:
        out.append((float(s.start), float(s.end), s.text.strip()))
        if time.time() - last > 1.0:
            prog(min(s.end / dur, 1.0) if dur else 0.0)
            last = time.time()
    return out


def gemini_gen_config(model: str, fast: bool, max_tokens: int, json_mode: bool = True) -> dict:
    """Gemini 3.x ใช้ thinkingLevel (ไม่ใช้ temperature/thinkingBudget) ส่วน 2.x ใช้แบบเดิม"""
    cfg = {"maxOutputTokens": max_tokens}
    if json_mode:
        cfg["responseMimeType"] = "application/json"
    m = re.search(r"gemini-(\d+)", model)
    if m and int(m.group(1)) >= 3:
        cfg["thinkingConfig"] = {"thinkingLevel": "minimal" if fast else "low"}
    else:
        cfg["temperature"] = 0 if fast else 0.2
        if fast and "flash" in model:
            cfg["thinkingConfig"] = {"thinkingBudget": 0}
    return cfg


def _retry_delay(r) -> float:
    """อ่านเวลาที่ Google บอกให้รอ (retryDelay เช่น "37s") จากคำตอบ 429"""
    try:
        for d in (r.json().get("error") or {}).get("details") or []:
            if str(d.get("retryDelay", "")).endswith("s"):
                return float(d["retryDelay"][:-1])
    except Exception:
        pass
    ra = r.headers.get("retry-after") if hasattr(r, "headers") else None
    return float(ra) if ra and str(ra).replace(".", "", 1).isdigit() else 0.0


def gemini_generate(models: List[str], make_body, timeout, pool: Optional[KeyPool] = None) -> str:
    """เรียก Gemini (งานเบื้องหลัง: ถอดไฟล์เต็ม/สรุป)
    - key ไหนโควตาเต็ม (429) → สลับไป key ถัดไปทันที (ถ้าใส่ไว้หลายตัว)
    - ทุก key เต็มชั่วคราว → รอ (ไม่เกิน ~1.5 นาที) แล้วลองใหม่ | ทุก key หมดโควตารายวัน → ลองรุ่นสำรอง
    - ไม่ว่าง (503) → ลองซ้ำแล้วสลับรุ่น"""
    pool = pool or GEMINI_POOL
    if not pool.keys:
        raise RuntimeError("ยังไม่ได้ตั้ง GEMINI_API_KEY ใน .env")
    seen, last, quota = [], "", 0
    for model in models:
        if not model or model in seen:
            continue
        seen.append(model)
        busy = waited = 0
        while busy < 4 and waited < 4:
            key = pool.pick(model)
            if not key:
                w = pool.wait_sec(model)
                if w is None:              # ทุก key หมดโควตารายวันของรุ่นนี้ → ลองรุ่นถัดไป
                    break
                waited += 1
                print(f"[Gemini] {model}: ทุก key ({len(pool.keys)} ตัว) โควตาต่อนาทีเต็ม รอ {min(w, 90):.0f} วิ")
                time.sleep(min(w, 90) + 1)
                continue
            r = http_post(f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent",
                          headers={"x-goog-api-key": key, "content-type": "application/json"},
                          json=make_body(model), timeout=timeout)
            if r.status_code == 429:
                quota += 1
                last = f"{model}: 429"
                daily = "PerDay" in r.text or "per day" in r.text.lower()
                pool.block(key, model, 3600 if daily else max(_retry_delay(r) or 30, 10), daily=daily)
                continue
            if r.status_code in (400, 401, 403) and ("API_KEY" in r.text or "PERMISSION_DENIED" in r.text):
                print(f"[Gemini] key {KeyPool.tail(key)} ใช้ไม่ได้ ({r.status_code}) — ข้ามไปใช้ key อื่น ตรวจ key นี้ใน .env")
                pool.block(key, model, 6 * 3600, daily=True)
                last = f"{model}: key ใช้ไม่ได้"
                continue
            if r.status_code in (500, 503):
                busy += 1
                last = f"{model}: {r.status_code}"
                time.sleep(8 * busy)
                continue
            if r.status_code == 404:  # ไม่มีรุ่นนี้ในบัญชี → ข้ามไปรุ่นถัดไป
                last = f"{model}: ไม่พบรุ่นนี้ (404)"
                break
            if r.status_code == 400 and "thinking" in r.text.lower() and busy == 0:
                orig = make_body
                make_body = (lambda mb: (lambda mm: {**mb(mm), "generationConfig": {
                    k: v for k, v in mb(mm)["generationConfig"].items() if k != "thinkingConfig"}}))(orig)
                busy += 1
                continue
            if r.status_code >= 400:
                raise RuntimeError(f"Gemini API error {r.status_code} ({model}): {r.text[:300]}")
            cands = r.json().get("candidates") or []
            text = "".join(p.get("text", "") for p in (cands[0].get("content", {}).get("parts", []) if cands else []))
            if not text.strip():
                raise RuntimeError(f"Gemini ไม่ส่งข้อความกลับมา ({model}): {r.text[:300]}")
            return text
    if quota:
        n = len(pool.keys)
        raise ApiUnavailable(f"โควตา Gemini เต็มทุก key ({n} ตัว) ทุกรุ่นที่ลอง (" + ", ".join(seen) + ") — "
                           "ไฟล์เสียงยังเก็บไว้ครบ กด \"ถอดใหม่\" ภายหลังได้ | แก้: เพิ่ม key ใน GEMINI_API_KEY (คั่นด้วย ,), "
                           "ปิดข้อความสด (LIVE_TRANSCRIBE=0) หรือเปิด billing ใน Google AI Studio")
    raise ApiUnavailable("Gemini ไม่ว่างทุกรุ่นที่ลอง (" + ", ".join(seen) + f") — ล่าสุด {last} "
                       "เซิร์ฟเวอร์ Google มีคนใช้เยอะชั่วคราว ลองใหม่อีกสักพัก หรือเปลี่ยนไปถอดเสียงด้วย Groq")


GEMINI_TX_PROMPT = """ถอดเสียงในไฟล์เสียงนี้เป็นข้อความแบบคำต่อคำ (verbatim) ตามที่พูดจริง
- ถอดเฉพาะเสียงพูดที่ได้ยินจริงในไฟล์เท่านั้น ถ้าไม่มีเสียงพูด (เงียบ มีแต่เสียงดนตรี/เสียงรบกวน) ให้ตอบ [] ห้ามแต่งบทสนทนาขึ้นมาเองเด็ดขาด
- ข้อมูลบริบทและคำศัพท์ด้านล่างมีไว้ช่วยสะกดคำเท่านั้น ไม่ใช่เนื้อหาของไฟล์ ห้ามนำมาเขียนถ้าไม่ได้ยินในเสียง
- ส่วนใหญ่เป็นการประชุมทีมในโรงงานผลิตอาหาร พูดภาษาไทยปนศัพท์อังกฤษ ให้เขียนคำอังกฤษเป็นตัวอักษรอังกฤษ (เช่น QC, downtime, spec)
- ถ้าช่วงไหนพูดภาษาอังกฤษทั้งประโยค ให้เขียนเป็นภาษาอังกฤษตามที่พูด ห้ามแปลเป็นไทย
- ห้ามสรุป ห้ามแปล ห้ามแต่งเติม ช่วงที่ฟังไม่ออกให้เขียน [ฟังไม่ชัด] ช่วงเงียบไม่ต้องใส่
- แบ่งเป็นช่วงละประมาณ 5–20 วินาที ตามจังหวะประโยค
- start และ end เป็นวินาทีนับจากต้นไฟล์นี้ (ตัวเลขทศนิยม) ความยาวไฟล์ประมาณ {dur:.0f} วินาที
{hint}
{spk}
ตอบเป็น JSON array อย่างเดียว: [{{"start": 0.0, "end": 6.5, "speaker": "...", "text": "..."}}, ...]"""

GEMINI_TX_PROMPT_EN = """Transcribe this audio verbatim, exactly as spoken.
- Transcribe ONLY speech actually audible in this file. If there is no speech (silence, music or noise only), reply []. Never invent dialogue.
- The context and vocabulary below are only spelling hints, not the content of the file. Do not write them unless you actually hear them.
- It is usually a team meeting at a food manufacturing plant (production line, QC/QA), but may be any audio.
- Do not translate, summarize, correct grammar or add anything. Write [inaudible] for unclear parts; skip silence.
- Split into segments of about 5–20 seconds following sentence boundaries.
- "start" and "end" are seconds from the beginning of this file (decimals). The file is about {dur:.0f} seconds long.
{hint}
{spk}
Reply with a JSON array only: [{{"start": 0.0, "end": 6.5, "speaker": "...", "text": "..."}}, ...]"""

GEMINI_TX_PROMPT_AUTO = """ถอดเสียงในไฟล์เสียงนี้เป็นข้อความแบบคำต่อคำ (verbatim) ตามที่พูดจริง
- ถอดเฉพาะเสียงพูดที่ได้ยินจริงในไฟล์เท่านั้น ถ้าไม่มีเสียงพูด (เงียบ มีแต่เสียงดนตรี/เสียงรบกวน) ให้ตอบ [] ห้ามแต่งบทสนทนาขึ้นมาเองเด็ดขาด
- ข้อมูลบริบทและคำศัพท์ด้านล่างมีไว้ช่วยสะกดคำเท่านั้น ไม่ใช่เนื้อหาของไฟล์ ห้ามนำมาเขียนถ้าไม่ได้ยินในเสียง
- เขียนตามภาษาที่พูดจริงในแต่ละช่วง: พูดไทยเขียนไทย พูดอังกฤษเขียนอังกฤษ ห้ามแปลเป็นภาษาอื่น
- ห้ามสรุป ห้ามแต่งเติม ช่วงที่ฟังไม่ออกให้เขียน [ฟังไม่ชัด] ช่วงเงียบไม่ต้องใส่
- แบ่งเป็นช่วงละประมาณ 5–20 วินาที ตามจังหวะประโยค
- start และ end เป็นวินาทีนับจากต้นไฟล์นี้ (ตัวเลขทศนิยม) ความยาวไฟล์ประมาณ {dur:.0f} วินาที
{hint}
{spk}
ตอบเป็น JSON array อย่างเดียว: [{{"start": 0.0, "end": 6.5, "speaker": "...", "text": "..."}}, ...]"""


def _to_sec(v) -> float:
    if isinstance(v, (int, float)):
        return float(v)
    parts = [float(x) for x in re.findall(r"[\d.]+", str(v))]
    sec = 0.0
    for x in parts:
        sec = sec * 60 + x
    return sec


# ชื่อผู้พูด: 0 = ใช้ป้าย ผู้พูด 1, 2, 3 ... เสมอ (ค่าเริ่มต้น) | 1 = ให้ AI ใส่ชื่อจริงเมื่อมั่นใจจากบริบท
SPEAKER_NAMES = env("SPEAKER_NAMES", "0") in ("1", "true", "yes")


def speaker_rule(lang: str, people: List[str]) -> str:
    """คำสั่งให้ Gemini แยกผู้พูด"""
    if not SPEAKER_NAMES:
        if lang == "en":
            return ("- Identify who is speaking in \"speaker\". Tell voices apart and keep the same label for the same voice "
                    "throughout this file. Always use \"ผู้พูด 1\", \"ผู้พูด 2\", ... in order of first appearance. "
                    "Never use real names, even if someone says their name.")
        return ("- ระบุผู้พูดในช่อง \"speaker\": แยกเสียงแต่ละคน และใช้ป้ายเดิมกับเสียงคนเดิมตลอดไฟล์ "
                "ใช้ป้าย \"ผู้พูด 1\", \"ผู้พูด 2\" ... ตามลำดับที่ได้ยินครั้งแรกเสมอ ห้ามใส่ชื่อคน แม้จะมีการเรียกชื่อ")
    names = ", ".join(people or [])
    if lang == "en":
        return ("- Identify who is speaking in \"speaker\". Tell voices apart and keep the same label for the same voice "
                "throughout this file. Use a real name only when it is clear from context (self-introduction, being "
                f"addressed by name){' and it is one of: ' + names if names else ''}; otherwise use \"Speaker 1\", "
                "\"Speaker 2\", ... in order of first appearance. Never guess names.")
    return ("- ระบุผู้พูดในช่อง \"speaker\": แยกเสียงแต่ละคน และใช้ป้ายเดิมกับเสียงคนเดิมตลอดไฟล์ "
            "ใช้ชื่อจริงเฉพาะเมื่อมั่นใจจากบริบท (แนะนำตัว หรือมีคนเรียกชื่อแล้วคนนั้นตอบ)"
            f"{' และต้องเป็นชื่อในรายชื่อนี้: ' + names if names else ''} "
            "ถ้าไม่แน่ใจให้ใช้ \"ผู้พูด 1\", \"ผู้พูด 2\" ... ตามลำดับที่ได้ยินครั้งแรก ห้ามเดาชื่อ")


_GENERIC_SPK = re.compile(r"^\s*(?:ผู้พูด|speaker)\s*(\d+)\s*$", re.I)


def generic_speakers(rows: List[tuple]) -> List[tuple]:
    """บังคับป้ายผู้พูดเป็น "ผู้พูด N" (แปลง Speaker 2 → ผู้พูด 2, ชื่อคน → ผู้พูดหมายเลขถัดไป)"""
    if SPEAKER_NAMES:
        return rows
    used = {int(m.group(1)) for r in rows if len(r) > 3 and (m := _GENERIC_SPK.match(r[3] or ""))}
    mp, nxt, out = {}, 1, []
    for r in rows:
        spk = r[3] if len(r) > 3 else ""
        if spk:
            m = _GENERIC_SPK.match(spk)
            if m:
                spk = f"ผู้พูด {m.group(1)}"
            else:
                if spk not in mp:
                    while nxt in used:
                        nxt += 1
                    mp[spk] = f"ผู้พูด {nxt}"
                    used.add(nxt)
                spk = mp[spk]
        out.append((*r[:3], spk))
    return out


def transcribe_gemini(path: Path, dur: float, prog, lang: str = "th", people: Optional[List[str]] = None,
                      **_) -> List[tuple]:
    import base64
    if not GEMINI_API_KEY:
        raise RuntimeError("ยังไม่ได้ตั้ง GEMINI_API_KEY ใน .env")
    model = GEMINI_TRANSCRIBE_MODEL or GEMINI_MODEL
    mp3 = path.with_suffix(".mp3")
    run_ff(["-i", str(path), "-ac", "1", "-ar", "16000", "-b:a", "32k", str(mp3)])  # ~2.4 MB / 10 นาที
    audio = base64.b64encode(mp3.read_bytes()).decode()
    _, words = tx_lang_cfg(lang)
    if lang == "en":
        hint = f"- Vocabulary/context you may hear: {words}" if words else ""
        prompt = GEMINI_TX_PROMPT_EN.format(dur=dur, hint=hint, spk=speaker_rule(lang, people))
    else:
        words = words or WHISPER_PROMPT
        hint = f"- คำศัพท์/บริบทที่อาจได้ยิน: {words}" if words else ""
        prompt = (GEMINI_TX_PROMPT_AUTO if lang == "auto" else GEMINI_TX_PROMPT).format(
            dur=dur, hint=hint, spk=speaker_rule(lang, people))

    def body(m):
        return {"contents": [{"role": "user", "parts": [
            {"inlineData": {"mimeType": "audio/mp3", "data": audio}}, {"text": prompt}]}],
            "generationConfig": gemini_gen_config(m, fast=True, max_tokens=65536)}

    prog(0.15)
    text = gemini_generate([model] + GEMINI_FALLBACK_MODELS, body, httpx.Timeout(900, connect=30))
    t = text.strip()
    m = re.search(r"```(?:json)?\s*(.*?)```", t, re.S)
    if m:
        t = m.group(1)
    a, b = t.find("["), t.rfind("]")
    try:
        items = json.loads(t[a:b + 1]) if a >= 0 else []
    except json.JSONDecodeError:
        items = [{"start": 0, "end": dur, "text": t}]  # สำรอง: เก็บเป็นข้อความเดียว
    out = []
    for it in items:
        if not isinstance(it, dict) or not str(it.get("text", "")).strip():
            continue
        st = min(max(_to_sec(it.get("start", 0)), 0.0), dur)
        en = min(max(_to_sec(it.get("end", st)), st), dur)
        out.append((st, en, str(it["text"]).strip(), str(it.get("speaker") or "").strip()[:60]))
    out.sort(key=lambda x: x[0])
    prog(1.0)
    return out


def transcribe_groq(path: Path, dur: float, prog, lang: str = "th", **_) -> List[tuple]:
    if not GROQ_API_KEY:
        raise RuntimeError("ยังไม่ได้ตั้ง GROQ_API_KEY ใน .env (สมัครฟรีที่ console.groq.com)")
    return transcribe_openai(path, dur, prog, base="https://api.groq.com/openai/v1",
                             key=GROQ_API_KEY, model=GROQ_TRANSCRIBE_MODEL, name="Groq", lang=lang)


def transcribe_openai(path: Path, dur: float, prog, base: str = "", key: str = "", model: str = "",
                      name: str = "Whisper API", lang: str = "th", **_) -> List[tuple]:
    base, key, model = base or OPENAI_BASE_URL, key or OPENAI_API_KEY, model or OPENAI_TRANSCRIBE_MODEL
    if not key:
        raise RuntimeError("ยังไม่ได้ตั้ง OPENAI_API_KEY ใน .env")
    mp3 = path.with_suffix(".mp3")
    run_ff(["-i", str(path), "-ac", "1", "-b:a", "48k", str(mp3)])  # ลดขนาด (<25MB)
    data = {
        "model": model,
        "response_format": "verbose_json",
        "timestamp_granularities[]": "segment",
    }
    code, hint = tx_lang_cfg(lang)
    if code:
        data["language"] = code
    if hint:
        data["prompt"] = hint
    prog(0.1)
    r = None
    for attempt in range(4):  # ลองใหม่เมื่อโควตาต่อนาทีเต็ม/เซิร์ฟเวอร์ยุ่ง
        with open(mp3, "rb") as f:
            r = http_post(f"{base}/audio/transcriptions", headers={"Authorization": f"Bearer {key}"},
                          data=data, files={"file": (mp3.name, f, "audio/mpeg")}, timeout=900)
        if r.status_code not in (429, 500, 502, 503):
            break
        wait = 15 * (attempt + 1)
        try:
            wait = max(wait, min(float(r.headers.get("retry-after", 0)), 120))
        except ValueError:
            pass
        prog(0.1)
        time.sleep(wait)
    if r.status_code >= 400:
        raise RuntimeError(f"{name} error {r.status_code}: {r.text[:300]}")
    j = r.json()
    segs = j.get("segments") or []
    if not segs and j.get("text"):
        segs = [{"start": 0, "end": dur, "text": j["text"]}]
    prog(1.0)
    return [(float(s["start"]), float(s["end"]), str(s["text"]).strip()) for s in segs]


def load_timeline(raw: str) -> List[dict]:
    """ไทม์ไลน์ผู้พูดจากห้องประชุมออนไลน์: [{"n": ชื่อ, "s": วินาทีเริ่ม, "e": วินาทีจบ}, ...]"""
    try:
        items = json.loads(raw or "[]")
    except json.JSONDecodeError:
        return []
    out = []
    for t in items if isinstance(items, list) else []:
        try:
            if isinstance(t, dict) and str(t.get("n") or "").strip() and float(t["e"]) > float(t["s"]):
                out.append({"n": str(t["n"]).strip()[:60], "s": float(t["s"]), "e": float(t["e"])})
        except (KeyError, TypeError, ValueError):
            continue
    return out


def speaker_from_timeline(tl: List[dict], s: float, e: float) -> str:
    """เลือกคนที่พูดนานที่สุดในช่วงเวลาของบรรทัดนี้ (ถ้าไม่ทับกันเลย ใช้คนที่พูดใกล้ที่สุดภายใน 1.5 วินาที)"""
    acc: dict = {}
    for t in tl:
        ov = min(e, t["e"]) - max(s, t["s"])
        if ov > 0:
            acc[t["n"]] = acc.get(t["n"], 0) + ov
    if acc:
        return max(acc, key=acc.get)
    if len({t["n"] for t in tl}) < 2:   # ไทม์ไลน์มีแค่ "ฉัน" (อัดประชุม Teams) → ช่วงอื่นให้ Gemini แยกเสียงคนอื่น
        return ""
    near = [(min(abs(t["s"] - e), abs(s - t["e"])), t["n"]) for t in tl]
    near = [x for x in near if x[0] <= 1.5]
    return min(near)[1] if near else ""


def run_transcribe(jid: str, media_id: int) -> str:
    with conn() as c:
        med = c.execute("SELECT * FROM media WHERE id=?", (media_id,)).fetchone()
    if not med:
        raise RuntimeError("ไม่พบไฟล์เสียง (อาจถูกลบไปแล้ว)")
    src = file_in_data(med["stored_path"])
    if not src:
        raise RuntimeError(f"ไม่พบไฟล์เสียง {med['filename']} ในโฟลเดอร์ {UPLOAD_DIR} — ถ้าย้ายเครื่องมา "
                           "ให้คัดลอกโฟลเดอร์ data\\uploads จากเครื่องเดิมมาด้วย")
    work = WORK_DIR / jid
    work.mkdir(parents=True, exist_ok=True)
    try:
        update_job(jid, progress=0.02, message=f"กำลังเตรียมไฟล์ {med['filename']} ...")
        full = work / "full.wav"
        run_ff(["-i", str(src), "-vn", "-ac", "1", "-ar", "16000", "-c:a", "pcm_s16le", str(full)])
        total = wav_duration(full)

        # ไฟล์สำหรับเล่นย้อนหลัง (webm จากเบราว์เซอร์ seek ไม่ได้ / mp4 วิดีโอไฟล์ใหญ่)
        play_path = str(file_in_data(med["play_path"]) or "") if med["play_path"] else ""
        if src.suffix.lower() not in PLAYABLE_EXT and not play_path:
            pp = UPLOAD_DIR / (src.stem + "_play.mp3")
            run_ff(["-i", str(full), "-ac", "1", "-b:a", "64k", str(pp)])
            play_path = str(pp)

        # ตัดเป็นช่วง ๆ (ค่าเริ่มต้น 5 นาที) — ถอดเสร็จช่วงไหน บันทึกลงฐานข้อมูลทันที หน้าเว็บจึงเห็นผลทีละช่วง
        seg_sec = max(int(CHUNK_MIN * 60), 60)
        if total > seg_sec + 30:
            run_ff(["-i", str(full), "-f", "segment", "-segment_time", str(seg_sec), "-c", "copy",
                    str(work / "chunk_%03d.wav")])
            chunks = sorted(work.glob("chunk_*.wav"))
        else:
            chunks = [full]

        # ทำต่อจากช่วงที่ค้าง: ถ้าครั้งก่อนถอดไม่จบ (API ล่ม/โควตาเต็ม/ปิดโปรแกรม) และตัดช่วงแบบเดิม → ข้ามช่วงที่ถอดแล้ว
        prev_done, prev_total, prev_chunk = (int(med["tx_done"] or 0), int(med["tx_total"] or 0),
                                             int(med["tx_chunk"] or 0))
        start_i = prev_done if (0 < prev_done < prev_total == len(chunks) and prev_chunk == seg_sec) else 0
        resume_at = sum(wav_duration(chunks[k]) for k in range(start_i)) if start_i else 0.0
        with conn() as c:
            if start_i:   # เก็บข้อความช่วงที่ถอดแล้ว ลบเฉพาะเศษของช่วงที่ค้าง
                c.execute("DELETE FROM segments WHERE media_id=? AND start>=?", (media_id, resume_at - 0.01))
            else:         # ถอดใหม่ทั้งไฟล์
                c.execute("DELETE FROM segments WHERE media_id=?", (media_id,))
            c.execute("UPDATE media SET duration=?, play_path=?, tx_done=?, tx_total=?, tx_chunk=? WHERE id=?",
                      (total, play_path, str(start_i), str(len(chunks)), str(seg_sec), media_id))
        if start_i:
            print(f"[ถอดเสียง] {med['filename']}: ทำต่อจากช่วงที่ {start_i + 1}/{len(chunks)} (ข้าม {start_i} ช่วงที่ถอดแล้ว)")

        with conn() as c:
            lr = c.execute("SELECT language, participants FROM meetings WHERE id=?", (med["meeting_id"],)).fetchone()
        lang = (lr["language"] if lr else "") or "th"
        people = json.loads(lr["participants"] or "[]") if lr else []
        # ช่วงที่ไมค์เราพูด (ใช้ใส่ชื่อ account) — ใช้เฉพาะเมื่อเปิด SPEAKER_NAMES=1
        timeline = load_timeline(med["speakers"]) if SPEAKER_NAMES else []
        fn = {"local": transcribe_local, "gemini": transcribe_gemini,
              "groq": transcribe_groq}.get(TRANSCRIBE_PROVIDER, transcribe_openai)
        n = len(chunks)
        count, offset, silent, processed = 0, 0.0, 0, 0
        for i, ch in enumerate(chunks):
            cdur = wav_duration(ch)
            if i < start_i:   # ถอดไว้แล้วจากครั้งก่อน
                offset += cdur
                continue
            processed += 1
            peak = audio_peak_db(ch)
            if peak < SILENCE_DB:   # ช่วงนี้เงียบ → ไม่ส่งไปถอด (กัน AI แต่งข้อความเอง + ประหยัดโควตา)
                print(f"[ถอดเสียง] ช่วงที่ {i + 1}/{n} เงียบ (ดังสุด {peak:.0f} dB) — ข้าม")
                silent += 1
                offset += cdur
                with conn() as c:
                    c.execute("UPDATE media SET tx_done=? WHERE id=?", (str(i + 1), media_id))
                update_job(jid, partial=str(i + 1))
                continue
            base, span = 0.05 + 0.93 * i / n, 0.93 / n
            label = f" ช่วงที่ {i + 1}/{n} ({fmt_ts(offset)}–{fmt_ts(offset + cdur)})" if n > 1 else ""

            def prog(frac, base=base, span=span, label=label):
                p = base + span * frac
                update_job(jid, progress=round(p, 3), message=f"กำลังถอดเสียง{label} — {int(p * 100)}%")

            prog(0)
            try:
                rows = []
                for r in fn(ch, cdur, prog, lang=lang, people=people):
                    s0, e0, t = r[0] + offset, r[1] + offset, r[2]
                    if not t:
                        continue
                    spk = (speaker_from_timeline(timeline, s0, e0) if timeline else "") or (r[3] if len(r) > 3 else "")
                    rows.append((s0, e0, t, spk))
                rows = generic_speakers(rows)
            except Exception as e:
                if i == 0 or is_retryable(e):
                    raise
                raise RuntimeError(f"ถอดได้ {i}/{n} ช่วง (ถึงนาทีที่ {fmt_ts(offset)}) ข้อความที่ได้ถูกบันทึกไว้แล้ว "
                                   f"— ช่วงที่ {i + 1} ไม่สำเร็จ: {friendly_error(e)} — กด \"ถอดใหม่\" เพื่อทำต่อจากช่วงนี้") from e
            with conn() as c:
                c.executemany('INSERT INTO segments(meeting_id,media_id,start,"end",text,speaker) VALUES(?,?,?,?,?,?)',
                              [(med["meeting_id"], media_id, s, e, t, k) for s, e, t, k in rows])
                c.execute("UPDATE media SET tx_done=? WHERE id=?", (str(i + 1), media_id))
                c.execute("UPDATE meetings SET updated_at=? WHERE id=?", (now(), med["meeting_id"]))
            count += len(rows)
            offset += cdur
            update_job(jid, partial=str(i + 1))  # แจ้งหน้าเว็บว่ามีข้อความช่วงใหม่แล้ว
        if processed and silent == processed and not start_i:
            raise RuntimeError("ไฟล์นี้ไม่มีเสียง (เงียบทั้งไฟล์) จึงไม่ได้ส่งไปถอด — ตอนกดอัด ในหน้าต่างเลือกแชร์ "
                               "ต้องเลือก \"ทั้งหน้าจอ\" และเปิดสวิตช์ \"แชร์เสียงของระบบ (Share system audio)\" "
                               "หรือติ๊ก \"รวมเสียงไมค์ของฉันด้วย\"")
        with conn() as c:
            count = c.execute("SELECT COUNT(*) FROM segments WHERE media_id=?", (media_id,)).fetchone()[0]
        return (f"ถอดเสียงเสร็จ ({count} ช่วงข้อความ)" + (f" — ทำต่อจากช่วงที่ {start_i + 1}" if start_i else "")
                + (f" — ข้ามช่วงที่เงียบ {silent} ช่วง" if silent else ""))
    finally:
        shutil.rmtree(work, ignore_errors=True)


# ════════════════════════════════════════════════════════════════════
# 5) LLM สรุปการประชุม (ตอบเป็น JSON)
# ════════════════════════════════════════════════════════════════════
SUMMARY_SYSTEM = """คุณคือเลขานุการการประชุมของทีมในโรงงานผลิตอาหาร หน้าที่คือสรุปการประชุมจากบทถอดเสียงและโน้ต
(บทถอดเสียงอาจมีคำผิดจากการถอดเสียง และมีภาษาไทยปนอังกฤษ)

กฎ:
1. เขียนเป็นภาษาไทย คงศัพท์เทคนิคภาษาอังกฤษไว้ได้ (เช่น QC, CCP, downtime)
2. ใช้เฉพาะข้อมูลที่อยู่ในเนื้อหาการประชุมเท่านั้น ห้ามแต่งเติมหรือเดา
   บทถอดเสียงอาจมีชื่อผู้พูดหน้าข้อความ เช่น "[00:01:05] สมชาย: ..." ใช้ช่วยระบุว่าใครรับงาน/ใครเสนอ
   ถ้าเป็นป้ายอย่าง "ผู้พูด 1" แปลว่าไม่รู้ชื่อ ห้ามเดาว่าเป็นใคร ให้เรียกตามป้ายนั้น (เช่น owner = "ผู้พูด 2")
3. action_items: owner (ผู้รับผิดชอบ) และ due (กำหนดเสร็จ) ถ้าไม่มีการพูดถึงชัดเจน ให้ใส่ "ไม่ระบุ" เท่านั้น ห้ามเดา
   ถ้าพูดกำหนดเป็นวันแบบสัมพัทธ์ (เช่น "ศุกร์นี้") ให้เขียนตามที่พูด แล้ววงเล็บวันที่ที่คำนวณจากวันประชุม
4. discussions: จัดตามวาระที่ให้มา ใช้ชื่อวาระตามเดิม ประเด็นที่ไม่เข้าวาระใดให้อยู่ในวาระ "เรื่องอื่นๆ"
   วาระที่ไม่มีการหารือ ให้ points เป็น ["ไม่มีการหารือในวาระนี้"] ถ้าไม่มีวาระกำหนดไว้ ให้ตั้งหัวข้อตามเนื้อหาเอง
5. overview: 3–5 ประโยค สรุปภาพรวมทั้งการประชุม
6. follow_ups: ประเด็นที่ยังไม่ได้ข้อสรุป/ต้องติดตามในการประชุมครั้งหน้า
7. หัวข้อไหนไม่มีข้อมูล ให้เป็น list ว่าง []
8. ตอบเป็น JSON object อย่างเดียว ไม่มีข้อความอื่น ไม่ใช้ markdown

รูปแบบ JSON:
{"overview": ["..."],
 "discussions": [{"agenda": "ชื่อวาระ", "points": ["..."]}],
 "decisions": ["..."],
 "action_items": [{"task": "...", "owner": "...", "due": "..."}],
 "follow_ups": ["..."]}"""


def tx_label() -> str:
    if TRANSCRIBE_PROVIDER == "local":
        return f"faster-whisper {Path(WHISPER_MODEL).name}"
    if TRANSCRIBE_PROVIDER == "gemini":
        return f"Gemini {GEMINI_TRANSCRIBE_MODEL or GEMINI_MODEL}"
    if TRANSCRIBE_PROVIDER == "groq":
        return f"Groq {GROQ_TRANSCRIBE_MODEL}"
    return f"OpenAI {OPENAI_TRANSCRIBE_MODEL}"


def llm_label() -> str:
    return {
        "claude": f"claude:{CLAUDE_MODEL}",
        "openai": f"openai:{OPENAI_MODEL}",
        "gemini": f"gemini:{GEMINI_MODEL}",
        "ollama": f"ollama:{OLLAMA_MODEL}",
    }.get(LLM_PROVIDER, LLM_PROVIDER)


def call_llm(system: str, user: str, max_tokens: int = 8000, json_mode: bool = True) -> str:
    timeout = httpx.Timeout(600, connect=30)
    if LLM_PROVIDER == "claude":
        if not ANTHROPIC_API_KEY:
            raise RuntimeError("ยังไม่ได้ตั้ง ANTHROPIC_API_KEY ใน .env")
        r = http_post(
            "https://api.anthropic.com/v1/messages",
            headers={"x-api-key": ANTHROPIC_API_KEY, "anthropic-version": "2023-06-01",
                     "content-type": "application/json"},
            json={"model": CLAUDE_MODEL, "max_tokens": max_tokens, "system": system,
                  "messages": [{"role": "user", "content": user}]},
            timeout=timeout,
        )
        if r.status_code >= 400:
            raise RuntimeError(f"Claude API error {r.status_code}: {r.text[:300]}")
        return "".join(b.get("text", "") for b in r.json().get("content", []) if b.get("type") == "text")

    if LLM_PROVIDER == "openai":
        if not OPENAI_API_KEY:
            raise RuntimeError("ยังไม่ได้ตั้ง OPENAI_API_KEY ใน .env")
        r = http_post(
            f"{OPENAI_BASE_URL}/chat/completions",
            headers={"Authorization": f"Bearer {OPENAI_API_KEY}"},
            json={"model": OPENAI_MODEL, "temperature": 0.2,
                  **({"response_format": {"type": "json_object"}} if json_mode else {}),
                  "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}]},
            timeout=timeout,
        )
        if r.status_code >= 400:
            raise RuntimeError(f"OpenAI API error {r.status_code}: {r.text[:300]}")
        return r.json()["choices"][0]["message"]["content"]

    if LLM_PROVIDER == "gemini":
        return gemini_generate(
            [GEMINI_MODEL] + GEMINI_FALLBACK_MODELS,
            lambda m: {"systemInstruction": {"parts": [{"text": system}]},
                       "contents": [{"role": "user", "parts": [{"text": user}]}],
                       "generationConfig": gemini_gen_config(m, fast=False, max_tokens=max(max_tokens, 16000),
                                                             json_mode=json_mode)},
            timeout)

    if LLM_PROVIDER == "ollama":
        try:
            r = http_post(
                f"{OLLAMA_URL}/api/chat",
                json={"model": OLLAMA_MODEL, "stream": False, "format": "json",
                      "options": {"temperature": 0.2, "num_ctx": 16384},
                      "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}]},
                timeout=timeout,
            )
        except httpx.ConnectError:
            raise RuntimeError(f"ต่อ Ollama ที่ {OLLAMA_URL} ไม่ได้ — เปิดโปรแกรม Ollama หรือยัง?")
        if r.status_code >= 400:
            raise RuntimeError(f"Ollama error {r.status_code}: {r.text[:300]}")
        return r.json()["message"]["content"]

    raise RuntimeError(f"LLM_PROVIDER ไม่ถูกต้อง: {LLM_PROVIDER}")


def parse_json(text: str) -> dict:
    t = (text or "").strip()
    m = re.search(r"```(?:json)?\s*(.*?)```", t, re.S)
    if m:
        t = m.group(1)
    s, e = t.find("{"), t.rfind("}")
    if s < 0 or e < 0:
        raise ValueError("ไม่พบ JSON ในคำตอบ")
    body = t[s:e + 1]
    try:
        return json.loads(body)
    except json.JSONDecodeError:
        # ซ่อมเคสที่พบบ่อย: comma เกินท้าย, ขึ้นบรรทัดใหม่ในข้อความ
        fixed = re.sub(r",\s*([}\]])", r"\1", body)
        return json.loads(fixed, strict=False)


def llm_json(system: str, user: str) -> dict:
    err = None
    for attempt in range(2):
        extra = "" if attempt == 0 else "\n\n(คำตอบครั้งก่อนไม่ใช่ JSON ที่ถูกต้อง ให้ตอบเป็น JSON object อย่างเดียว)"
        try:
            return parse_json(call_llm(system, user + extra))
        except (ValueError, json.JSONDecodeError) as e:
            err = e
    raise RuntimeError(f"AI ตอบกลับไม่เป็น JSON ที่ถูกต้อง: {err}")


def _strs(x) -> List[str]:
    if isinstance(x, str):
        x = [ln for ln in x.splitlines()]
    if not isinstance(x, list):
        return []
    return [str(i).strip(" -•\t") for i in x if str(i).strip(" -•\t")]


def normalize_summary(d: dict) -> dict:
    d = d if isinstance(d, dict) else {}
    out = {
        "overview": _strs(d.get("overview")),
        "discussions": [],
        "decisions": _strs(d.get("decisions")),
        "action_items": [],
        "follow_ups": _strs(d.get("follow_ups")),
    }
    for disc in d.get("discussions") or []:
        if isinstance(disc, dict):
            out["discussions"].append({
                "agenda": str(disc.get("agenda") or "เรื่องอื่นๆ").strip(),
                "points": _strs(disc.get("points")),
            })
    for a in d.get("action_items") or []:
        if isinstance(a, dict) and str(a.get("task") or "").strip():
            out["action_items"].append({
                "task": str(a["task"]).strip(),
                "owner": str(a.get("owner") or "").strip() or NA,
                "due": str(a.get("due") or "").strip() or NA,
            })
    return out


def fmt_ts(sec: float) -> str:
    sec = int(sec or 0)
    return f"{sec // 3600:02d}:{sec % 3600 // 60:02d}:{sec % 60:02d}"


TH_MONTHS = ["ม.ค.", "ก.พ.", "มี.ค.", "เม.ย.", "พ.ค.", "มิ.ย.", "ก.ค.", "ส.ค.", "ก.ย.", "ต.ค.", "พ.ย.", "ธ.ค."]


def fmt_dt(s: str) -> str:
    try:
        d = dt.datetime.fromisoformat(s)
        return f"{d.day} {TH_MONTHS[d.month - 1]} {d.year + 543} เวลา {d:%H:%M} น."
    except Exception:
        return s or ""


def load_report(mid: int) -> dict:
    with conn() as c:
        m = meeting_dict(get_meeting_or_404(c, mid))
        media = [dict(r) for r in c.execute(
            "SELECT id,filename,kind,duration,uploaded_by,created_at FROM media WHERE meeting_id=? ORDER BY id", (mid,))]
        segs = [dict(r) for r in c.execute(
            'SELECT id,media_id,start,"end",text,edited,trans,speaker FROM segments WHERE meeting_id=? ORDER BY media_id,start',
            (mid,))]
        su = c.execute("SELECT * FROM summaries WHERE meeting_id=?", (mid,)).fetchone()
        items = [dict(r) for r in c.execute(
            "SELECT * FROM action_items WHERE meeting_id=? ORDER BY id", (mid,))]
        chat = [dict(r) for r in c.execute(
            "SELECT id,name,text,created_at AS at FROM chat WHERE meeting_id=? ORDER BY id", (mid,))]
    summary = None
    if su:
        summary = {"data": json.loads(su["data"] or "{}"), "model": su["model"], "edited": su["edited"],
                   "updated_by": su["updated_by"],
                   "updated_at": su["updated_at"],
                   "trans_lang": su["trans_lang"] or "",
                   "trans": json.loads(su["trans_data"]) if su["trans_data"] else None}
    return {"meeting": m, "media": media, "segments": segs, "summary": summary, "action_items": items, "chat": chat}


def transcript_text(r: dict) -> str:
    out = []
    file_lbl = LBL.get(r.get("lang", "th"), {}).get("file", "ไฟล์เสียงที่") if "LBL" in globals() else "ไฟล์เสียงที่"
    multi = len(r["media"]) > 1
    for i, med in enumerate(r["media"], 1):
        segs = [s for s in r["segments"] if s["media_id"] == med["id"]]
        if not segs:
            continue
        if multi:
            out.append(f"\n=== {file_lbl} {i}: {med['filename']} ===")
        out += [f"[{fmt_ts(s['start'])}] " + (f"{s['speaker']}: " if s.get("speaker") else "") + s["text"] for s in segs]
    return "\n".join(out).strip()


def split_text(text: str, size: int) -> List[str]:
    chunks, cur = [], ""
    for line in text.splitlines(keepends=True):
        if len(cur) + len(line) > size and cur:
            chunks.append(cur)
            cur = ""
        cur += line
    if cur.strip():
        chunks.append(cur)
    return chunks


def run_summarize(jid: str, mid: int) -> str:
    r = load_report(mid)
    m = r["meeting"]
    segs = r["segments"]
    if m.get("trans_lang") == "th" and segs and sum(1 for x in segs if x.get("trans")) >= 0.8 * len(segs):
        # มีคำแปลไทยครบ (ประชุมภาษาอังกฤษ) → สรุปจากคำแปลไทย
        r = {**r, "segments": [{**x, "text": x.get("trans") or x["text"]} for x in segs]}
    if not SPEAKER_NAMES:
        # ไม่ส่งชื่อคน/ชื่อ account ให้ AI: ป้ายผู้พูดที่เป็นชื่อ → "ผู้พูด N", ไม่ส่งรายชื่อผู้เข้าร่วม
        rows = generic_speakers([(i, 0, "", x.get("speaker") or "") for i, x in enumerate(r["segments"])])
        r = {**r, "segments": [{**x, "speaker": rows[i][3]} for i, x in enumerate(r["segments"])], "chat": []}
        m = {**m, "participants": []}
    content = transcript_text(r)
    notes = (m.get("notes") or "").strip()
    if notes:
        content += ("\n\n" if content else "") + "=== โน้ตที่จดเพิ่ม ===\n" + notes
    if r.get("chat"):
        content += ("\n\n" if content else "") + "=== ข้อความแชทในห้องประชุมออนไลน์ ===\n" + "\n".join(
            f"[{(c['at'] or '')[11:16]}] {c['name']}: {c['text']}" for c in r["chat"])
    if not content.strip():
        raise RuntimeError("ยังไม่มี transcript โน้ต หรือแชทให้สรุป")

    agenda = "\n".join(f"{i}. {a}" for i, a in enumerate(m["agenda"], 1)) or "(ไม่ได้กำหนดวาระ)"
    header = (f"หัวข้อการประชุม: {m['title']}\nประเภท: {m.get('category') or '-'}\n"
              f"วันเวลา: {fmt_dt(m['start_at'])} (ISO: {m['start_at']})\n"
              + (f"ผู้เข้าร่วม: {', '.join(m['participants'])}\n" if m["participants"] else "")
              + f"วาระการประชุม:\n{agenda}")

    if len(content) <= SUMMARY_CHUNK_CHARS:
        update_job(jid, progress=0.2, message="AI กำลังสรุปการประชุม...")
        data = llm_json(SUMMARY_SYSTEM, f"{header}\n\n=== เนื้อหาการประชุม ===\n{content}")
    else:
        parts = split_text(content, SUMMARY_CHUNK_CHARS)
        partials = []
        for i, part in enumerate(parts):
            update_job(jid, progress=round(0.05 + 0.75 * i / len(parts), 3),
                       message=f"AI กำลังสรุปช่วงที่ {i + 1}/{len(parts)} ...")
            partials.append(normalize_summary(llm_json(
                SUMMARY_SYSTEM,
                f"{header}\n\n(นี่คือช่วงที่ {i + 1} จาก {len(parts)} ของการประชุมเดียวกัน "
                f"ให้สรุปเฉพาะช่วงนี้ในรูปแบบ JSON เดียวกัน)\n\n=== เนื้อหาช่วงนี้ ===\n{part}")))
        update_job(jid, progress=0.85, message="AI กำลังรวมสรุปทุกช่วง...")
        joined = "\n\n".join(f"--- ช่วงที่ {i + 1} ---\n{jdump(p)}" for i, p in enumerate(partials))
        data = llm_json(
            SUMMARY_SYSTEM,
            f"{header}\n\nด้านล่างคือสรุปย่อยของแต่ละช่วงเวลาในการประชุมเดียวกัน (เรียงตามเวลา) "
            "ให้รวมเป็นสรุปเดียวของทั้งการประชุม: รวมประเด็นที่ซ้ำ จัดตามวาระ overview 3–5 ประโยคครอบคลุมทั้งการประชุม "
            "action item ที่ซ้ำให้รวมเป็นรายการเดียว คง owner/due ตามที่มี ถ้าไม่มีให้คง \"ไม่ระบุ\"\n\n" + joined)

    data = normalize_summary(data)
    update_job(jid, progress=0.95, message="กำลังบันทึกสรุป...")
    with conn() as c:
        c.execute(
            "INSERT INTO summaries(meeting_id,data,model,edited,created_at,updated_at) VALUES(?,?,?,0,?,?) "
            "ON CONFLICT(meeting_id) DO UPDATE SET data=excluded.data, model=excluded.model, edited=0, updated_by='', "
            "trans_data=NULL, trans_lang='', "
            "updated_at=excluded.updated_at",
            (mid, jdump(data), llm_label(), now(), now()),
        )
        # sync action items: ลบรายการ AI ที่ยัง "ค้าง" (ยังไม่มีใครแตะ) แล้วใส่ชุดใหม่
        # รายการที่เปลี่ยนสถานะแล้ว หรือเพิ่มด้วยมือ จะถูกเก็บไว้
        c.execute("DELETE FROM action_items WHERE meeting_id=? AND source='ai' AND status='pending'", (mid,))
        existing = {re.sub(r"\s+", "", r["task"]) for r in
                    c.execute("SELECT task FROM action_items WHERE meeting_id=?", (mid,))}
        for a in data["action_items"]:
            if re.sub(r"\s+", "", a["task"]) in existing:
                continue
            c.execute(
                "INSERT INTO action_items(meeting_id,task,owner,due,status,source,created_at,updated_at) "
                "VALUES(?,?,?,?,'pending','ai',?,?)", (mid, a["task"], a["owner"], a["due"], now(), now()))
        c.execute("UPDATE meetings SET updated_at=? WHERE id=?", (now(), mid))
    return f"สรุปเสร็จ (action items {len(data['action_items'])} รายการ)"


# ════════════════════════════════════════════════════════════════════
# 5.1) แปลภาษา ไทย ⇄ อังกฤษ (transcript และสรุป)
# ════════════════════════════════════════════════════════════════════
LANG_NAME = {"th": "Thai (ภาษาไทย)", "en": "English"}
LANG_TH = {"th": "ภาษาไทย", "en": "ภาษาอังกฤษ"}

TRANSLATE_SYSTEM = """You are a professional translator for a food-manufacturing team (production line, QC/QA).
Translate the given content into {lang}.
Rules:
- Faithful meaning, natural and concise wording. Do not add, omit or summarize anything.
- Keep common technical terms/abbreviations as the team uses them (QC, QA, CCP, GMP, HACCP, downtime, spec, line...).
- Keep people's names, numbers, units, dates and codes unchanged.
- If a piece is already in {lang}, return it unchanged.
- "ไม่ระบุ" means "Not specified" (and vice versa).
- Reply with JSON only, same structure and ids as the input."""


def _job_param(jid: str) -> str:
    with conn() as c:
        r = c.execute("SELECT param FROM jobs WHERE id=?", (jid,)).fetchone()
    return (r["param"] if r else "") or ""


TX_LINE_RULE = """Reply format — one line per item, nothing else (no JSON, no code block, no numbering):
<id>|||<translation>
- Keep each translation on ONE line (no line breaks inside).
- Every id from the input must appear exactly once, in the same order."""


def _translate_lines(system: str, items: List[dict]) -> dict:
    """แปลเป็นบรรทัด "id|||คำแปล" (ทนกว่า JSON เพราะคำแปลมีเครื่องหมายคำพูดได้) → {id: คำแปล}"""
    src = "\n".join(str(it["id"]) + "|||" + re.sub(r"\s+", " ", it["text"]).strip() for it in items)
    out = call_llm(system.replace("Reply with JSON only, same structure and ids as the input.", TX_LINE_RULE),
                   "Translate the text after ||| on every line.\n\n" + src, json_mode=False)
    want, got = {it["id"] for it in items}, {}
    for line in (out or "").splitlines():
        m = re.match(r"^\s*[`*\-]*\s*(\d+)\s*\|\|\|\s*(.*?)\s*$", line)
        if m and int(m.group(1)) in want and m.group(2):
            got[int(m.group(1))] = m.group(2)
    return got


def run_translate_transcript(jid: str, mid: int) -> str:
    target, _, redo = _job_param(jid).partition(":")
    if target not in LANG_NAME:
        raise RuntimeError("ภาษาเป้าหมายไม่ถูกต้อง")
    with conn() as c:
        if redo or c.execute("SELECT trans_lang FROM meetings WHERE id=?", (mid,)).fetchone()["trans_lang"] != target:
            c.execute("UPDATE segments SET trans=NULL WHERE meeting_id=?", (mid,))  # เปลี่ยนภาษา → แปลใหม่ทั้งหมด
        c.execute("UPDATE meetings SET trans_lang=? WHERE id=?", (target, mid))
        total = c.execute("SELECT COUNT(*) FROM segments WHERE meeting_id=?", (mid,)).fetchone()[0]
        # แปลเฉพาะบรรทัดที่ยังไม่มีคำแปล → กดแปลซ้ำหลังล้มเหลว จะทำต่อจากเดิม ไม่เริ่มใหม่
        segs = [dict(r) for r in c.execute(
            "SELECT id,text FROM segments WHERE meeting_id=? AND COALESCE(trans,'')='' AND TRIM(text)!='' "
            "ORDER BY media_id,start", (mid,))]
    if not total:
        raise RuntimeError("ยังไม่มี transcript ให้แปล")
    if not segs:
        return f"แปล transcript เป็น{LANG_TH[target]}ครบแล้ว"
    batches, cur, size = [], [], 0
    for sg in segs:
        if cur and (size + len(sg["text"]) > 2500 or len(cur) >= 40):
            batches.append(cur)
            cur, size = [], 0
        cur.append(sg)
        size += len(sg["text"])
    if cur:
        batches.append(cur)
    system = TRANSLATE_SYSTEM.format(lang=LANG_NAME[target])
    done, failed = 0, 0
    for i, b in enumerate(batches):
        update_job(jid, progress=round(0.03 + 0.95 * i / len(batches), 3),
                   message=f"กำลังแปล transcript เป็น{LANG_TH[target]} ส่วนที่ {i + 1}/{len(batches)}")
        got = {}
        todo = b
        for attempt in range(3):          # ขาดบรรทัดไหน แปลเฉพาะที่ขาดซ้ำ (ชุดเล็กลงเรื่อยๆ)
            if not todo:
                break
            step = max(1, len(todo) // (2 ** attempt))
            for k in range(0, len(todo), step):
                try:
                    got.update(_translate_lines(system, todo[k:k + step]))
                except RuntimeError:
                    raise
                except Exception as e:
                    print(f"[แปล] ส่วนที่ {i + 1}: {e}")
            todo = [sg for sg in b if sg["id"] not in got]
        failed += len(todo)
        with conn() as c:
            c.executemany("UPDATE segments SET trans=? WHERE id=?", [(t, k) for k, t in got.items()])
        done += len(got)
        update_job(jid, partial=str(i + 1))
    if failed and not done:
        raise RuntimeError("AI แปลไม่สำเร็จ ลองกดแปลใหม่อีกครั้ง")
    return f"แปล transcript เป็น{LANG_TH[target]}แล้ว ({total - failed}/{total} บรรทัด)" + \
        (f" — ยังขาด {failed} บรรทัด กดแปลอีกครั้งเพื่อแปลส่วนที่ขาด" if failed else "")


def run_translate_summary(jid: str, mid: int) -> str:
    target = _job_param(jid) or "en"
    r = load_report(mid)
    if not r["summary"]:
        raise RuntimeError("ยังไม่มีสรุปให้แปล — กดสร้างสรุปก่อน")
    m, sdata = r["meeting"], r["summary"]["data"]
    payload = {
        "title": m["title"], "agenda": m["agenda"],
        "summary": {k: sdata.get(k, []) for k in ("overview", "discussions", "decisions", "follow_ups")},
        "action_items": [{"id": a["id"], "task": a["task"], "due": a["due"]} for a in r["action_items"]],
    }
    update_job(jid, progress=0.2, message=f"กำลังแปลสรุปเป็น{LANG_TH[target]}...")
    out = llm_json(TRANSLATE_SYSTEM.format(lang=LANG_NAME[target]),
                   "Translate every text value (keep all keys and ids exactly). "
                   "In discussions translate both \"agenda\" and \"points\".\n\n" + jdump(payload))
    summ = normalize_summary({**(out.get("summary") or {}), "action_items": []})
    items = {}
    by_id = {a["id"]: a for a in r["action_items"]}
    for it in out.get("action_items") or []:
        try:
            aid = int(it.get("id"))
        except (TypeError, ValueError, AttributeError):
            continue
        if aid in by_id:
            items[str(aid)] = {"src": by_id[aid]["task"], "task": str(it.get("task") or "").strip(),
                               "due": str(it.get("due") or "").strip()}
    agenda = [str(x).strip() for x in (out.get("agenda") or []) if str(x).strip()]
    data = {"title": str(out.get("title") or "").strip(), "agenda": agenda if len(agenda) == len(m["agenda"]) else [],
            "summary": summ, "items": items}
    with conn() as c:
        c.execute("UPDATE summaries SET trans_data=?, trans_lang=? WHERE meeting_id=?", (jdump(data), target, mid))
    return f"แปลสรุปเป็น{LANG_TH[target]}แล้ว"


LBL = {
    "th": {"summary_of": "สรุปการประชุม", "report": "รายงานการประชุม", "when": "วันเวลา", "where": "สถานที่",
           "cat": "ประเภท", "people": "ผู้เข้าร่วม", "agenda": "วาระการประชุม", "nosum": "(ยังไม่มีสรุปการประชุม)",
           "overview": "สรุปภาพรวม", "disc": "ประเด็นที่หารือ", "dec": "ข้อสรุป / การตัดสินใจ",
           "ai": "Action items", "follow": "ประเด็นค้างที่ต้องติดตามครั้งหน้า", "follow_s": "ติดตามครั้งหน้า",
           "owner": "ผู้รับผิดชอบ", "due": "กำหนดเสร็จ", "due_s": "กำหนด", "status": "สถานะ", "no": "ลำดับ",
           "task": "งาน", "appendix": "ภาคผนวก: บันทึกถอดเสียง", "file": "ไฟล์เสียงที่", "na": NA,
           "st": STATUS_TH},
    "en": {"summary_of": "Meeting summary", "report": "Meeting report", "when": "Date/time", "where": "Location",
           "cat": "Type", "people": "Participants", "agenda": "Agenda", "nosum": "(No summary yet)",
           "overview": "Overview", "disc": "Discussion", "dec": "Decisions",
           "ai": "Action items", "follow": "Open issues for the next meeting", "follow_s": "Follow-ups",
           "owner": "Owner", "due": "Due", "due_s": "Due", "status": "Status", "no": "No.",
           "task": "Task", "appendix": "Appendix: Transcript", "file": "Audio file", "na": "Not specified",
           "st": {"pending": "Pending", "in_progress": "In progress", "done": "Done"}},
}
EN_MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


def fmt_dt_lang(s: str, lang: str) -> str:
    if lang != "en":
        return fmt_dt(s)
    try:
        d = dt.datetime.fromisoformat(s)
        return f"{d.day} {EN_MONTHS[d.month - 1]} {d.year}, {d:%H:%M}"
    except Exception:
        return s or ""


def localized_report(r: dict, lang: str) -> dict:
    """คืนรายงานในภาษาที่เลือก (ใช้คำแปลที่บันทึกไว้) — th = ต้นฉบับ"""
    lang = lang if lang in LBL else "th"
    r = json.loads(jdump(r))  # copy
    r["lang"] = lang
    if lang == "th":
        return r
    su = r.get("summary")
    if su and su.get("data"):
        tr = su.get("trans") if su.get("trans_lang") == lang else None
        if not tr:
            raise HTTPException(400, f"ยังไม่ได้แปลสรุปเป็น{LANG_TH.get(lang, lang)} — กด \"แปลสรุป\" ก่อน")
        su["data"] = {**tr["summary"], "action_items": su["data"].get("action_items", [])}
        if tr.get("title"):
            r["meeting"]["title"] = tr["title"]
        if tr.get("agenda"):
            r["meeting"]["agenda"] = tr["agenda"]
        for a in r["action_items"]:
            t = (tr.get("items") or {}).get(str(a["id"]))
            if t and t.get("src") == a["task"] and t.get("task"):
                a["task"] = t["task"]
                a["due"] = t.get("due") or a["due"]
            if a["due"] == NA:
                a["due"] = LBL[lang]["na"]
            if a["owner"] == NA:
                a["owner"] = LBL[lang]["na"]
    if r["meeting"].get("trans_lang") == lang:
        for sg in r["segments"]:
            if sg.get("trans"):
                sg["text"] = sg["trans"]
    return r


# ════════════════════════════════════════════════════════════════════
# 6) Export: Word / PDF / ข้อความสำหรับ LINE
# ════════════════════════════════════════════════════════════════════
def export_people(m: dict) -> List[str]:
    """รายชื่อผู้เข้าร่วมในไฟล์ส่งออก — ไม่แสดงเมื่อใช้ป้าย "ผู้พูด N" (กันชื่อ account หลุดไปในเอกสาร)"""
    return list(m.get("participants") or []) if SPEAKER_NAMES else []


def build_text(r: dict) -> str:
    T = LBL[r.get("lang", "th")]
    m, s, items = r["meeting"], (r["summary"] or {}).get("data") or {}, r["action_items"]
    L = [f"{T['summary_of']}: {m['title']}", f"{T['when']}: {fmt_dt_lang(m['start_at'], r.get('lang', 'th'))}"]
    if m.get("location"):
        L.append(f"{T['where']}: {m['location']}")
    if export_people(m):
        L.append(f"{T['people']}: " + ", ".join(export_people(m)))
    if not s:
        L += ["", T["nosum"]]
        return "\n".join(L)
    if s.get("overview"):
        L += ["", T["overview"]] + [f"• {x}" for x in s["overview"]]
    if s.get("discussions"):
        L += ["", T["disc"]]
        for i, d in enumerate(s["discussions"], 1):
            L.append(f"{i}. {d['agenda']}")
            L += [f"   - {p}" for p in d["points"]]
    if s.get("decisions"):
        L += ["", T["dec"]] + [f"• {x}" for x in s["decisions"]]
    if items:
        L += ["", T["ai"]]
        for i, a in enumerate(items, 1):
            L.append(f"{i}. {a['task']}\n   {T['owner']}: {a['owner']} | {T['due_s']}: {a['due']} | "
                     f"{T['status']}: {T['st'].get(a['status'], a['status'])}")
    if s.get("follow_ups"):
        L += ["", T["follow_s"]] + [f"• {x}" for x in s["follow_ups"]]
    return "\n".join(L)


def build_docx(r: dict, include_transcript: bool = False) -> bytes:
    import io
    from docx import Document
    from docx.shared import Pt, Cm, RGBColor
    from docx.oxml import OxmlElement
    from docx.oxml.ns import qn

    def set_style_font(style, size=None, bold=None, color=None):
        style.font.name = DOCX_FONT
        if size:
            style.font.size = Pt(size)
        if bold is not None:
            style.font.bold = bold
        if color:
            style.font.color.rgb = RGBColor.from_string(color)
        rpr = style.element.get_or_add_rPr()
        rf = rpr.find(qn("w:rFonts"))
        if rf is None:
            rf = OxmlElement("w:rFonts")
            rpr.insert(0, rf)
        for a in ("w:asciiTheme", "w:hAnsiTheme", "w:eastAsiaTheme", "w:cstheme"):
            rf.attrib.pop(qn(a), None)
        for a in ("w:ascii", "w:hAnsi", "w:eastAsia", "w:cs"):
            rf.set(qn(a), DOCX_FONT)  # w:cs = ฟอนต์ภาษาไทย (complex script)
        if size:
            szcs = rpr.find(qn("w:szCs"))
            if szcs is None:
                szcs = OxmlElement("w:szCs")
                rpr.append(szcs)
            szcs.set(qn("w:val"), str(int(size * 2)))
        if bold:
            if rpr.find(qn("w:bCs")) is None:
                rpr.append(OxmlElement("w:bCs"))
        lang = rpr.find(qn("w:lang"))
        if lang is None:
            lang = OxmlElement("w:lang")
            rpr.append(lang)
        lang.set(qn("w:bidi"), "th-TH")

    T, lang = LBL[r.get("lang", "th")], r.get("lang", "th")
    m, s, items = r["meeting"], (r["summary"] or {}).get("data") or {}, r["action_items"]
    doc = Document()
    for sec in doc.sections:
        sec.left_margin = sec.right_margin = Cm(2.2)
        sec.top_margin = sec.bottom_margin = Cm(2)
    base = DOCX_FONT_SIZE
    set_style_font(doc.styles["Normal"], base)
    set_style_font(doc.styles["Title"], base + 8, True, "1F3864")
    set_style_font(doc.styles["Heading 1"], base + 3, True, "1F3864")
    set_style_font(doc.styles["Heading 2"], base + 1, True, "2F5496")
    for st in ("List Bullet", "List Number", "Table Grid"):
        try:
            set_style_font(doc.styles[st], base)
        except KeyError:
            pass
    doc.styles["Normal"].paragraph_format.space_after = Pt(2)

    doc.add_paragraph(f"{T['report']}: {m['title']}", style="Title")
    info = [(T["when"], fmt_dt_lang(m["start_at"], lang)), (T["where"], m.get("location") or "-"),
            (T["cat"], m.get("category") or "-")] + \
        ([(T["people"], ", ".join(export_people(m)))] if export_people(m) else [])
    t = doc.add_table(rows=0, cols=2)
    t.style = "Table Grid"
    for k, v in info:
        row = t.add_row().cells
        row[0].text, row[1].text = k, v
        row[0].paragraphs[0].runs[0].bold = True
        row[0].width, row[1].width = Cm(3.5), Cm(13)

    if m["agenda"]:
        doc.add_heading(T["agenda"], 1)
        for a in m["agenda"]:
            doc.add_paragraph(a, style="List Number")

    def bullets(title, arr):
        doc.add_heading(title, 1)
        if not arr:
            doc.add_paragraph("-")
        for x in arr:
            doc.add_paragraph(x, style="List Bullet")

    if not s:
        doc.add_paragraph(T["nosum"])
    else:
        bullets(f"1. {T['overview']}", s.get("overview") or [])
        doc.add_heading(f"2. {T['disc']}", 1)
        if not s.get("discussions"):
            doc.add_paragraph("-")
        for d in s.get("discussions") or []:
            doc.add_heading(d["agenda"], 2)
            for p in d["points"]:
                doc.add_paragraph(p, style="List Bullet")
        bullets(f"3. {T['dec']}", s.get("decisions") or [])

    doc.add_heading(f"4. {T['ai']}" if s else T["ai"], 1)
    if items:
        tb = doc.add_table(rows=1, cols=5)
        tb.style = "Table Grid"
        for i, h in enumerate([T["no"], T["task"], T["owner"], T["due"], T["status"]]):
            tb.rows[0].cells[i].text = h
            tb.rows[0].cells[i].paragraphs[0].runs[0].bold = True
        for n, a in enumerate(items, 1):
            cells = tb.add_row().cells
            for i, v in enumerate([str(n), a["task"], a["owner"], a["due"], T["st"].get(a["status"], a["status"])]):
                cells[i].text = v
        for row in tb.rows:
            for i, w in enumerate([1.3, 7.5, 3.2, 2.8, 2]):
                row.cells[i].width = Cm(w)
    else:
        doc.add_paragraph("-")

    if s:
        bullets(f"5. {T['follow']}", s.get("follow_ups") or [])

    if include_transcript and r["segments"]:
        doc.add_page_break()
        doc.add_heading(T["appendix"], 1)
        for line in transcript_text(r).splitlines():
            if line.strip():
                doc.add_paragraph(line)

    bio = io.BytesIO()
    doc.save(bio)
    return bio.getvalue()


def find_pdf_fonts():
    win = Path(os.environ.get("WINDIR", "C:/Windows")) / "Fonts"
    local = Path(os.environ.get("LOCALAPPDATA", "")) / "Microsoft/Windows/Fonts"
    cands = [
        (FONT_DIR / "Sarabun-Regular.ttf", FONT_DIR / "Sarabun-Bold.ttf"),
        (FONT_DIR / "NotoSansThai-Regular.ttf", FONT_DIR / "NotoSansThai-Bold.ttf"),
        (FONT_DIR / "THSarabunNew.ttf", FONT_DIR / "THSarabunNew Bold.ttf"),
    ]
    for d in (local, win):
        cands += [(d / "Sarabun-Regular.ttf", d / "Sarabun-Bold.ttf"),
                  (d / "THSarabunNew.ttf", d / "THSarabunNew Bold.ttf"),
                  (d / "LeelawUI.ttf", d / "LeelaUIb.ttf"),
                  (d / "tahoma.ttf", d / "tahomabd.ttf")]
    cands += [(Path("/usr/share/fonts/truetype/noto/NotoSansThai-Regular.ttf"),
               Path("/usr/share/fonts/truetype/noto/NotoSansThai-Bold.ttf")),
              (Path("/usr/share/fonts/truetype/tlwg/Garuda.ttf"),
               Path("/usr/share/fonts/truetype/tlwg/Garuda-Bold.ttf"))]
    for reg, bold in cands:
        if reg.exists():
            return reg, (bold if bold.exists() else reg)
    raise HTTPException(500, "ไม่พบฟอนต์ไทยสำหรับ PDF — วาง Sarabun-Regular.ttf และ Sarabun-Bold.ttf ในโฟลเดอร์ fonts/")


THAI_MARKS = {chr(c) for c in [0x0E31, *range(0x0E34, 0x0E3B), *range(0x0E47, 0x0E4F)]}


def _clusters(s: str) -> List[str]:
    out: List[str] = []
    for ch in s:
        if out and ch in THAI_MARKS:
            out[-1] += ch   # ไม่แยกสระบน/ล่าง/วรรณยุกต์ออกจากพยัญชนะ
        else:
            out.append(ch)
    return out


def _tokens(s: str) -> List[str]:
    try:
        from pythainlp.tokenize import word_tokenize  # ตัดคำไทยให้ขึ้นบรรทัดใหม่ได้สวย
        return word_tokenize(s, keep_whitespace=True)
    except Exception:
        return re.split(r"(\s+)", s)


def wrap_text(pdf, text: str, width: float) -> List[str]:
    lines = []
    for para in (text or "").split("\n"):
        cur = ""
        for tok in _tokens(para):
            if not tok:
                continue
            if pdf.get_string_width(cur + tok) <= width:
                cur += tok
                continue
            if cur.strip():
                lines.append(cur.rstrip())
            cur = ""
            tok = tok.lstrip()
            if pdf.get_string_width(tok) <= width:
                cur = tok
                continue
            for cl in _clusters(tok):
                if cur and pdf.get_string_width(cur + cl) > width:
                    lines.append(cur)
                    cur = cl
                else:
                    cur += cl
        lines.append(cur.rstrip())
    return lines


def build_pdf(r: dict, safe: bool = False) -> bytes:
    from fpdf import FPDF
    from fpdf.enums import XPos, YPos

    reg, bold = find_pdf_fonts()
    k = 1.4 if "thsarabun" in reg.name.lower().replace(" ", "") else 1.0  # TH Sarabun ตัวเล็กกว่าปกติ
    pdf = FPDF(format="A4")
    pdf.set_margins(18, 16, 18)
    pdf.set_auto_page_break(True, 15)
    pdf.add_font("thai", "", str(reg))
    pdf.add_font("thai", "B", str(bold))
    if not safe:
        try:
            pdf.set_text_shaping(True)  # ใช้ HarfBuzz จัดตำแหน่งสระ/วรรณยุกต์ไทย
        except Exception:
            pass
    pdf.add_page()

    def write(text, size=11, is_bold=False, indent=0.0, bullet="", gap=0.6, color=(29, 35, 48)):
        text = str(text if text is not None else "")
        if safe:   # ตัดอักขระที่ฟอนต์ไม่มี (emoji, สัญลักษณ์พิเศษ)
            text = "".join(ch for ch in text if ch in "\n\t" or ord(ch) in pdf.fonts["thai"].cmap)
        pdf.set_font("thai", "B" if is_bold else "", size * k)
        pdf.set_text_color(*color)
        h = size * 0.62
        bw = (pdf.get_string_width(bullet) + 2) if bullet else 0
        width = pdf.epw - indent - bw
        for i, ln in enumerate(wrap_text(pdf, text, width)):
            pdf.set_x(pdf.l_margin + indent)
            if bullet:
                pdf.cell(bw, h, bullet if i == 0 else "")
            pdf.cell(width, h, ln, new_x=XPos.LMARGIN, new_y=YPos.NEXT)
        if gap:
            pdf.ln(gap)

    def heading(text):
        pdf.ln(2)
        write(text, 14, True, color=(31, 56, 100), gap=1)

    T, lang = LBL[r.get("lang", "th")], r.get("lang", "th")
    m, s, items = r["meeting"], (r["summary"] or {}).get("data") or {}, r["action_items"]
    write(f"{T['report']}: {m['title']}", 18, True, color=(31, 56, 100), gap=2)
    muted = (90, 98, 112)
    write(f"{T['when']}: {fmt_dt_lang(m['start_at'], lang)}", 11, color=muted, gap=0)
    if m.get("location"):
        write(f"{T['where']}: {m['location']}", 11, color=muted, gap=0)
    if m.get("category"):
        write(f"{T['cat']}: {m['category']}", 11, color=muted, gap=0)
    if export_people(m):
        write(f"{T['people']}: {', '.join(export_people(m))}", 11, color=muted, gap=1)
    if m["agenda"]:
        heading(T["agenda"])
        for i, a in enumerate(m["agenda"], 1):
            write(a, bullet=f"{i}.", indent=2)

    def bl(title, arr):
        heading(title)
        if not arr:
            write("-", indent=2)
        for x in arr:
            write(x, bullet="•", indent=2)

    if not s:
        write(T["nosum"])
    else:
        bl(f"1. {T['overview']}", s.get("overview") or [])
        heading(f"2. {T['disc']}")
        for d in s.get("discussions") or []:
            write(d["agenda"], 12, True, indent=2, gap=0.3)
            for p in d["points"]:
                write(p, bullet="•", indent=6)
        bl(f"3. {T['dec']}", s.get("decisions") or [])
    heading(f"4. {T['ai']}" if s else T["ai"])
    if not items:
        write("-", indent=2)
    for i, a in enumerate(items, 1):
        write(a["task"], 11, True, bullet=f"{i}.", indent=2, gap=0)
        write(f"{T['owner']}: {a['owner']}   |   {T['due']}: {a['due']}   |   "
              f"{T['status']}: {T['st'].get(a['status'], a['status'])}", 10, indent=9, color=muted)
    if s:
        bl(f"5. {T['follow']}", s.get("follow_ups") or [])
    return bytes(pdf.output())


def download_headers(name: str, ext: str) -> dict:
    safe = re.sub(r'[\\/:*?"<>|]+', "_", name).strip() or "meeting"
    return {"Content-Disposition": f"attachment; filename=\"meeting.{ext}\"; "
                                   f"filename*=UTF-8''{quote(safe + '.' + ext)}"}


# ════════════════════════════════════════════════════════════════════
# 7) API
# ════════════════════════════════════════════════════════════════════
@asynccontextmanager
async def lifespan(_app):
    init_db()
    for q in (TRANSCRIBE_Q, LLM_Q):
        threading.Thread(target=worker, args=(q,), daemon=True).start()
    threading.Thread(target=retry_scheduler, daemon=True).start()
    yield


app = FastAPI(title=APP_NAME, lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
app.mount("/fonts", StaticFiles(directory=str(FONT_DIR)), name="fonts")

PUBLIC_API = {"/api/login", "/api/me", "/api/auth-info", "/api/register"}

# ใครกำลังใช้งานอยู่ (เก็บในหน่วยความจำ): ชื่อ → {t: เวลาล่าสุด, ip, rec: เวลาที่ส่งเสียงอัดล่าสุด}
ACTIVE: dict = {}
ONLINE_SEC = 150          # ใช้งานภายใน 2.5 นาที = ออนไลน์ (หน้าเว็บส่ง ping ทุก 60 วิ)

# เส้นทางที่ผูกกับการประชุม → ต้องเป็นเจ้าของการประชุมนั้นเท่านั้น
_OWN_PATHS = [
    (re.compile(r"^/api/meetings/(\d+)"), None),
    (re.compile(r"^/api/live/(\d+)"), None),
    (re.compile(r"^/api/media/(\d+)"), "SELECT meeting_id FROM media WHERE id=?"),
    (re.compile(r"^/api/segments/(\d+)"), "SELECT meeting_id FROM segments WHERE id=?"),
    (re.compile(r"^/api/action-items/(\d+)"), "SELECT meeting_id FROM action_items WHERE id=?"),
    (re.compile(r"^/api/jobs/([\w\-]+)"), "SELECT meeting_id FROM jobs WHERE id=?"),
]


def session_info(token: Optional[str]):
    """token → (ชื่อ, เป็นผู้ดูแลไหม) หรือ None ถ้า session ไม่ถูกต้อง/บัญชีถูกปิด"""
    if not token:
        return None
    with conn() as c:
        r = c.execute("SELECT s.name, s.last_seen, u.is_admin FROM sessions s JOIN users u ON u.name=s.name "
                      "AND u.disabled=0 AND COALESCE(u.pending,0)=0 WHERE s.token=?", (token,)).fetchone()
        if not r:
            return None
        if (r["last_seen"] or "")[:10] != now()[:10]:
            c.execute("UPDATE sessions SET last_seen=? WHERE token=?", (now(), token))
        return r["name"], bool(r["is_admin"])


def mark_active(request: Request, path: str):
    name, t = request.state.user, time.time()
    a = ACTIVE.setdefault(name.lower(), {"name": name, "t": 0, "ip": "", "rec": 0, "saved": 0})
    a.update(name=name, t=t, ip=client_ip(request))
    if path.startswith("/api/live/"):
        a["rec"] = t
    if t - a["saved"] > 300:   # บันทึก "ใช้งานล่าสุด" ลงฐานข้อมูลทุก 5 นาที
        a["saved"] = t
        with conn() as c:
            c.execute("UPDATE users SET last_active=? WHERE name=?", (now(), name))


def can_access(c, mid, user: str) -> bool:
    r = c.execute("SELECT created_by FROM meetings WHERE id=?", (mid,)).fetchone()
    return (not r) or (r["created_by"] or "").lower() == (user or "").lower()


@app.middleware("http")
async def auth_middleware(request: Request, call_next):
    """ทุก /api/* ต้องล็อกอินก่อน และเปิดได้เฉพาะการประชุมของตัวเอง"""
    path = request.url.path
    request.state.user, request.state.admin = None, False
    info = session_info(request.cookies.get(COOKIE))
    if info:
        request.state.user, request.state.admin = info
    if path.startswith("/api/") and path not in PUBLIC_API:
        if not request.state.user:
            return JSONResponse({"detail": "กรุณาเข้าสู่ระบบ"}, status_code=401)
        mark_active(request, path)
        for rx, sql in _OWN_PATHS:
            m = rx.match(path)
            if m:
                with conn() as c:
                    mid = m.group(1)
                    if sql:
                        row = c.execute(sql, (mid,)).fetchone()
                        mid = row[0] if row else None
                    if mid is not None and not can_access(c, mid, request.state.user):
                        return JSONResponse({"detail": "ไม่พบการประชุม"}, status_code=404)
                break
    resp = await call_next(request)
    resp.headers.setdefault("X-Content-Type-Options", "nosniff")
    resp.headers.setdefault("Referrer-Policy", "same-origin")
    resp.headers.setdefault("X-Frame-Options", "SAMEORIGIN")
    return resp


def user_of(request: Request) -> str:
    return request.state.user or ""


def need_admin(request: Request):
    if not request.state.admin:
        raise HTTPException(403, "เฉพาะผู้ดูแลระบบ")


def client_ip(request: Request) -> str:
    if BEHIND_PROXY:
        xff = request.headers.get("x-forwarded-for", "")
        if xff:
            return xff.split(",")[0].strip()
    return request.client.host if request.client else "?"


# กันเดารหัสผ่าน: ผิดเกิน 8 ครั้งใน 15 นาที (ต่อ IP หรือต่อชื่อ) → ล็อก 15 นาที
_FAILS: dict = {}
FAIL_MAX, FAIL_WINDOW = 8, 15 * 60


def _fail_count(key: str) -> int:
    t = time.time()
    xs = [x for x in _FAILS.get(key, []) if t - x < FAIL_WINDOW]
    _FAILS[key] = xs
    return len(xs)


def clean_name(name: str) -> str:
    name = re.sub(r"\s+", " ", name or "").strip()
    if not name:
        raise HTTPException(400, "กรุณาใส่ชื่อ")
    if len(name) > 60:
        raise HTTPException(400, "ชื่อยาวเกินไป")
    return name


def check_new_pw(pw: str):
    if len(pw or "") < MIN_PASSWORD:
        raise HTTPException(400, f"รหัสผ่านต้องยาวอย่างน้อย {MIN_PASSWORD} ตัวอักษร")


class LoginIn(BaseModel):
    name: str
    password: str = ""


@app.get("/api/auth-info")
def auth_info():
    return {"app_name": APP_NAME, "need_password": True, "names": [], "min_password": MIN_PASSWORD,
            "signup": SIGNUP if SIGNUP in ("approve", "open") else "off", "signup_code": bool(SIGNUP_CODE)}


@app.get("/api/me")
def me(request: Request):
    if not request.state.user:
        raise HTTPException(401, "ยังไม่ได้เข้าสู่ระบบ")
    return {"name": request.state.user, "admin": request.state.admin}


@app.post("/api/login")
def login(body: LoginIn, request: Request):
    name = clean_name(body.name)
    keys = ("ip:" + client_ip(request), "name:" + name.lower())
    if any(_fail_count(k) >= FAIL_MAX for k in keys):
        raise HTTPException(429, "ใส่รหัสผิดหลายครั้งเกินไป — รอ 15 นาทีแล้วลองใหม่")
    with conn() as c:
        u = c.execute("SELECT * FROM users WHERE name=?", (name,)).fetchone()
    if not u or not check_pw(body.password, u["pw_hash"]):
        for k in keys:
            _FAILS.setdefault(k, []).append(time.time())
        time.sleep(0.5)
        raise HTTPException(403, "ชื่อหรือรหัสผ่านไม่ถูกต้อง")
    if u["pending"]:
        raise HTTPException(403, "บัญชีนี้รอผู้ดูแลอนุมัติ — ติดต่อผู้ดูแลระบบ")
    if not u["disabled"] and not u["is_admin"] and INACTIVE_DAYS > 0 and last_used(u) and last_used(u) < \
            (dt.datetime.now() - dt.timedelta(days=INACTIVE_DAYS)).strftime("%Y-%m-%d %H:%M:%S"):
        with conn() as c:
            c.execute("UPDATE users SET disabled=1, disabled_reason='inactive' WHERE name=?", (u["name"],))
        raise HTTPException(403, INACTIVE_MSG)
    if u["disabled"]:
        raise HTTPException(403, INACTIVE_MSG if (u["disabled_reason"] or "") == "inactive"
                            else "บัญชีนี้ถูกปิดใช้งาน — ติดต่อผู้ดูแลระบบ")
    for k in keys:
        _FAILS.pop(k, None)
    return start_session(request, u["name"], bool(u["is_admin"]))


def start_session(request: Request, name: str, admin: bool):
    token = secrets.token_urlsafe(32)
    with conn() as c:
        c.execute("INSERT INTO sessions(token,name,created_at,last_seen) VALUES(?,?,?,?)", (token, name, now(), now()))
        c.execute("UPDATE users SET last_login=? WHERE name=?", (now(), name))
    resp = JSONResponse({"name": name, "admin": admin})
    resp.set_cookie(COOKIE, token, max_age=SESSION_DAYS * 86400, httponly=True, samesite="lax",
                    secure=BEHIND_PROXY or request.url.scheme == "https")
    return resp


class RegisterIn(BaseModel):
    name: str
    password: str
    code: str = ""


@app.post("/api/register")
def register(body: RegisterIn, request: Request):
    if SIGNUP not in ("approve", "open"):
        raise HTTPException(403, "ปิดการสมัครสมาชิก — ติดต่อผู้ดูแลระบบ")
    key = "reg:" + client_ip(request)
    if _fail_count(key) >= 5:   # กันสมัครรัวๆ: 5 บัญชี / 15 นาที / IP
        raise HTTPException(429, "สมัครหลายครั้งเกินไป — รอสักครู่แล้วลองใหม่")
    if SIGNUP_CODE and not secrets.compare_digest(body.code.strip(), SIGNUP_CODE):
        _FAILS.setdefault(key, []).append(time.time())
        raise HTTPException(403, "รหัสเชิญไม่ถูกต้อง")
    name = clean_name(body.name)
    check_new_pw(body.password)
    pending = 1 if SIGNUP == "approve" else 0
    with conn() as c:
        if c.execute("SELECT 1 FROM users WHERE name=?", (name,)).fetchone():
            raise HTTPException(409, "มีชื่อนี้ในระบบแล้ว — ใช้ชื่ออื่น หรือเข้าสู่ระบบ")
        c.execute("INSERT INTO users(name,pw_hash,is_admin,pending,created_at) VALUES(?,?,0,?,?)",
                  (name, hash_pw(body.password), pending, now()))
    _FAILS.setdefault(key, []).append(time.time())
    print(f"[สมัครสมาชิก] {name}" + (" — รออนุมัติ" if pending else ""))
    if pending:
        return {"pending": True, "name": name}
    return start_session(request, name, False)


class PingIn(BaseModel):
    rec: bool = False


@app.post("/api/ping")
def ping(request: Request, body: Optional[PingIn] = None):
    """หน้าเว็บส่งมาทุก 1 นาที ใช้แสดงว่าใครออนไลน์ / กำลังอัดเสียง"""
    if body and body.rec:
        ACTIVE[user_of(request).lower()]["rec"] = time.time()
    return {"ok": True}


@app.post("/api/logout")
def logout(request: Request):
    token = request.cookies.get(COOKIE)
    if token:
        with conn() as c:
            c.execute("DELETE FROM sessions WHERE token=?", (token,))
    resp = JSONResponse({"ok": True})
    resp.delete_cookie(COOKIE)
    return resp


class PasswordIn(BaseModel):
    old: str
    new: str


@app.post("/api/password")
def change_password(body: PasswordIn, request: Request):
    me_ = user_of(request)
    with conn() as c:
        u = c.execute("SELECT pw_hash FROM users WHERE name=?", (me_,)).fetchone()
        if not u or not check_pw(body.old, u["pw_hash"]):
            raise HTTPException(403, "รหัสผ่านเดิมไม่ถูกต้อง")
        check_new_pw(body.new)
        c.execute("UPDATE users SET pw_hash=? WHERE name=?", (hash_pw(body.new), me_))
        # ออกจากระบบเครื่องอื่นทั้งหมด (ยกเว้นเครื่องนี้)
        c.execute("DELETE FROM sessions WHERE name=? AND token!=?", (me_, request.cookies.get(COOKIE) or ""))
    return {"ok": True}


# ---------- จัดการผู้ใช้ (ผู้ดูแล) ----------
class UserIn(BaseModel):
    name: str
    password: str
    is_admin: bool = False


class UserPatch(BaseModel):
    password: Optional[str] = None
    is_admin: Optional[bool] = None
    disabled: Optional[bool] = None
    approve: Optional[bool] = None
    rename: Optional[str] = None


@app.get("/api/users")
def list_users(request: Request):
    need_admin(request)
    with conn() as c:
        users = [dict(r) for r in c.execute(
            "SELECT u.name, u.is_admin, u.disabled, COALESCE(u.pending,0) AS pending, u.created_at, u.last_login, "
            "u.last_active, COALESCE(u.disabled_reason,'') AS disabled_reason, "
            "(SELECT COUNT(*) FROM meetings m WHERE m.created_by=u.name COLLATE NOCASE) AS meetings, "
            "(SELECT COUNT(*) FROM jobs j JOIN meetings m ON m.id=j.meeting_id WHERE m.created_by=u.name "
            "COLLATE NOCASE AND j.status IN ('queued','running','waiting')) AS jobs "
            "FROM users u ORDER BY u.pending DESC, u.name")]
        t = time.time()
        for u in users:
            a = ACTIVE.get(u["name"].lower())
            u["online"] = bool(a and t - a["t"] < ONLINE_SEC)
            u["recording"] = bool(a and t - a["rec"] < 90)
            u["seen_sec"] = int(t - a["t"]) if a else None
            u["ip"] = a["ip"] if a and u["online"] else ""
            u["days_idle"] = None
            try:
                lu = last_used(u)
                if u["online"]:
                    u["days_idle"] = 0
                elif lu:
                    u["days_idle"] = (dt.datetime.now() - dt.datetime.strptime(lu[:19], "%Y-%m-%d %H:%M:%S")).days
            except Exception:
                pass
        have = {u["name"].lower() for u in users}
        orphans = [{"name": r[0], "meetings": r[1]} for r in c.execute(
            "SELECT created_by, COUNT(*) FROM meetings WHERE created_by!='' GROUP BY created_by ORDER BY created_by")
            if r[0].lower() not in have]
    pools = [GEMINI_POOL] + [p for p in (LIVE_POOL, TR_POOL) if p is not GEMINI_POOL]
    pools = list({id(p): p for p in pools}.values())
    return {"users": users, "orphans": orphans, "online": sum(u["online"] for u in users), "inactive_days": INACTIVE_DAYS,
            "keys": [p.status() for p in pools if p.keys]}


@app.post("/api/users")
def create_user(body: UserIn, request: Request):
    need_admin(request)
    name = clean_name(body.name)
    check_new_pw(body.password)
    with conn() as c:
        if c.execute("SELECT 1 FROM users WHERE name=?", (name,)).fetchone():
            raise HTTPException(409, "มีชื่อนี้อยู่แล้ว")
        c.execute("INSERT INTO users(name,pw_hash,is_admin,created_at) VALUES(?,?,?,?)",
                  (name, hash_pw(body.password), int(body.is_admin), now()))
    return {"ok": True}


@app.put("/api/users/{name}")
def update_user(name: str, body: UserPatch, request: Request):
    need_admin(request)
    me_ = user_of(request)
    with conn() as c:
        u = c.execute("SELECT * FROM users WHERE name=?", (name,)).fetchone()
        if not u:
            raise HTTPException(404, "ไม่พบผู้ใช้")
        name = u["name"]
        is_me = name.lower() == me_.lower()
        if is_me and (body.is_admin is False or body.disabled):
            raise HTTPException(400, "ปิดบัญชีหรือถอดสิทธิ์ผู้ดูแลของตัวเองไม่ได้")
        if body.password is not None:
            check_new_pw(body.password)
            c.execute("UPDATE users SET last_active=? WHERE name=?", (now(), name))
            c.execute("UPDATE users SET pw_hash=? WHERE name=?", (hash_pw(body.password), name))
            c.execute("DELETE FROM sessions WHERE name=?" + (" AND token!=?" if is_me else ""),
                      (name, request.cookies.get(COOKIE) or "") if is_me else (name,))
        if body.is_admin is not None:
            c.execute("UPDATE users SET is_admin=? WHERE name=?", (int(body.is_admin), name))
        if body.approve:
            c.execute("UPDATE users SET pending=0, last_active=? WHERE name=?", (now(), name))
        if body.disabled is not None:
            # เปิดใช้อีกครั้ง → นับวันใช้งานใหม่ (ไม่ให้ถูกระงับซ้ำทันที)
            c.execute("UPDATE users SET disabled=?, disabled_reason=?, last_active=CASE WHEN ?=0 THEN ? ELSE last_active END "
                      "WHERE name=?", (int(body.disabled), "" if not body.disabled else "admin",
                                       int(body.disabled), now(), name))
            if body.disabled:
                c.execute("DELETE FROM sessions WHERE name=?", (name,))
        if body.rename is not None:
            new = clean_name(body.rename)
            if new.lower() != name.lower() and c.execute("SELECT 1 FROM users WHERE name=?", (new,)).fetchone():
                raise HTTPException(409, "มีชื่อนี้อยู่แล้ว")
            c.execute("UPDATE users SET name=? WHERE name=?", (new, name))
            c.execute("UPDATE sessions SET name=? WHERE name=?", (new, name))
            c.execute("UPDATE meetings SET created_by=? WHERE created_by=? COLLATE NOCASE", (new, name))
    return {"ok": True}


@app.delete("/api/users/{name}")
def delete_user(name: str, request: Request):
    need_admin(request)
    if name.lower() == user_of(request).lower():
        raise HTTPException(400, "ลบบัญชีตัวเองไม่ได้")
    with conn() as c:
        if not c.execute("DELETE FROM users WHERE name=?", (name,)).rowcount:
            raise HTTPException(404, "ไม่พบผู้ใช้")
        c.execute("DELETE FROM sessions WHERE name=?", (name,))
    return {"ok": True}   # การประชุมของคนนี้ยังอยู่ — สร้างบัญชีชื่อเดิมใหม่ก็จะเห็นอีกครั้ง


class ClaimIn(BaseModel):
    old: str
    new: str


@app.post("/api/users/claim")
def claim_meetings(body: ClaimIn, request: Request):
    """ย้ายการประชุมของชื่อเดิม (สมัยใช้รหัสทีม) ไปเป็นของบัญชีที่มีอยู่"""
    need_admin(request)
    with conn() as c:
        if not c.execute("SELECT 1 FROM users WHERE name=?", (body.new,)).fetchone():
            raise HTTPException(404, "ไม่พบบัญชีปลายทาง")
        u = c.execute("SELECT name FROM users WHERE name=?", (body.new,)).fetchone()["name"]
        n = c.execute("UPDATE meetings SET created_by=? WHERE created_by=?", (u, body.old)).rowcount
    return {"ok": True, "count": n}


class MeetingIn(BaseModel):
    title: str
    language: str = "th"
    category: str = ""
    start_at: str
    location: str = ""
    participants: List[str] = []
    agenda: List[str] = []
    notes: str = ""


class MeetingPatch(BaseModel):
    title: Optional[str] = None
    language: Optional[str] = None
    category: Optional[str] = None
    start_at: Optional[str] = None
    location: Optional[str] = None
    participants: Optional[List[str]] = None
    agenda: Optional[List[str]] = None
    notes: Optional[str] = None


class SegmentPatch(BaseModel):
    text: Optional[str] = None
    speaker: Optional[str] = None


class SpeakerRename(BaseModel):
    old: str
    new: str


class SummaryIn(BaseModel):
    data: dict


class ActionIn(BaseModel):
    meeting_id: int
    task: str
    owner: str = NA
    due: str = NA
    status: str = "pending"


class ActionPatch(BaseModel):
    task: Optional[str] = None
    owner: Optional[str] = None
    due: Optional[str] = None
    status: Optional[str] = None


def _clean_list(xs: List[str], strip_num: bool = False) -> List[str]:
    out = []
    for x in xs or []:
        x = str(x).strip()
        if strip_num:
            x = re.sub(r"^\d+[.)]\s*", "", x)  # "1. วาระ" → "วาระ"
        if x and x not in out:
            out.append(x)
    return out


@app.get("/", include_in_schema=False)
def index():
    return FileResponse(BASE_DIR / "index.html", headers={"Cache-Control": "no-cache"})


@app.get("/api/meta")
def meta(request: Request):
    with conn() as c:
        me_ = user_of(request)
        cats = [r[0] for r in c.execute(
            "SELECT DISTINCT category FROM meetings WHERE category!='' AND created_by=? COLLATE NOCASE "
            "ORDER BY category", (me_,))]
        people, owners = set(), set()
        for (p,) in c.execute("SELECT participants FROM meetings WHERE created_by=? COLLATE NOCASE", (me_,)):
            people.update(json.loads(p or "[]"))
        for (o,) in c.execute("SELECT DISTINCT a.owner FROM action_items a JOIN meetings m ON m.id=a.meeting_id "
                              "WHERE m.created_by=? COLLATE NOCASE", (me_,)):
            if o and o != NA:
                owners.add(o)
    return {
        "app_name": APP_NAME,
        "user": user_of(request),
        "admin": request.state.admin,
        "categories": cats,
        "people": sorted(people | owners),
        "llm": llm_label(),
        "transcribe": tx_label(),
        "ice_servers": ICE_SERVERS,
        "live_interim": LIVE_INTERIM,
        "live": LIVE_TRANSCRIBE,
    }


# ---------- การประชุม ----------
@app.get("/api/meetings")
def list_meetings(request: Request, q: str = "", date_from: str = "", date_to: str = "", participant: str = "",
                  category: str = "", mine: int = 0):
    where, args = ["m.created_by = ? COLLATE NOCASE"], [user_of(request)]   # เห็นเฉพาะการประชุมของตัวเอง
    if q.strip():
        like = f"%{q.strip()}%"
        where.append(
            "(m.title LIKE ? OR m.agenda LIKE ? OR m.notes LIKE ? OR m.category LIKE ? OR m.location LIKE ? "
            "OR EXISTS(SELECT 1 FROM segments s WHERE s.meeting_id=m.id AND s.text LIKE ?) "
            "OR EXISTS(SELECT 1 FROM summaries su WHERE su.meeting_id=m.id AND su.data LIKE ?) "
            "OR EXISTS(SELECT 1 FROM action_items a WHERE a.meeting_id=m.id AND a.task LIKE ?))")
        args += [like] * 8
    if participant.strip():
        where.append("m.participants LIKE ?")
        args.append(f"%{participant.strip()}%")
    if category:
        where.append("m.category=?")
        args.append(category)
    if date_from:
        where.append("substr(m.start_at,1,10) >= ?")
        args.append(date_from)
    if date_to:
        where.append("substr(m.start_at,1,10) <= ?")
        args.append(date_to)
    sql = ("SELECT m.*, "
           "(SELECT COUNT(*) FROM segments s WHERE s.meeting_id=m.id) AS seg_count, "
           "(SELECT COUNT(*) FROM media x WHERE x.meeting_id=m.id) AS media_count, "
           "(SELECT COUNT(*) FROM summaries su WHERE su.meeting_id=m.id) AS has_summary, "
           "(SELECT COUNT(*) FROM action_items a WHERE a.meeting_id=m.id AND a.status!='done') AS open_items "
           "FROM meetings m " + ("WHERE " + " AND ".join(where) if where else "") +
           " ORDER BY m.start_at DESC LIMIT 500")
    with conn() as c:
        return [meeting_dict(r) for r in c.execute(sql, args)]


@app.post("/api/meetings")
def create_meeting(body: MeetingIn, request: Request):
    if not body.title.strip():
        raise HTTPException(400, "กรุณาใส่หัวข้อการประชุม")
    with conn() as c:
        cur = c.execute(
            "INSERT INTO meetings(title,category,start_at,location,participants,agenda,notes,created_by,"
            "language,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (body.title.strip(), body.category.strip(), body.start_at, body.location.strip(),
             jdump(_clean_list(body.participants)), jdump(_clean_list(body.agenda, True)), body.notes,
             user_of(request), body.language if body.language in SPOKEN_LANGS else "th", now(), now()))
        return {"id": cur.lastrowid}


@app.get("/api/meetings/{mid}")
def get_meeting(mid: int):
    r = load_report(mid)
    with conn() as c:
        r["jobs"] = [dict(x) for x in c.execute(
            "SELECT * FROM jobs WHERE meeting_id=? AND status IN ('queued','running','waiting') ORDER BY created_at", (mid,))]
    return r


@app.put("/api/meetings/{mid}")
def update_meeting(mid: int, body: MeetingPatch):
    fields = body.model_dump(exclude_none=True)
    if "participants" in fields:
        fields["participants"] = jdump(_clean_list(fields["participants"]))
    if "agenda" in fields:
        fields["agenda"] = jdump(_clean_list(fields["agenda"], True))
    if "title" in fields and not fields["title"].strip():
        raise HTTPException(400, "กรุณาใส่หัวข้อการประชุม")
    if "language" in fields and fields["language"] not in SPOKEN_LANGS:
        raise HTTPException(400, "ภาษาไม่ถูกต้อง")
    with conn() as c:
        get_meeting_or_404(c, mid)
        if fields:
            fields["updated_at"] = now()
            c.execute(f"UPDATE meetings SET {', '.join(f'{k}=?' for k in fields)} WHERE id=?",
                      (*fields.values(), mid))
    return {"ok": True}


@app.delete("/api/meetings/{mid}")
def delete_meeting(mid: int):
    if ROOMS.get(mid, {}).get("peers"):
        raise HTTPException(409, "ยังมีคนอยู่ในห้องประชุมออนไลน์ของการประชุมนี้ — ให้ทุกคนออกจากห้องก่อนลบ")
    with conn() as c:
        get_meeting_or_404(c, mid)
        paths = [p for r in c.execute("SELECT stored_path, play_path FROM media WHERE meeting_id=?", (mid,))
                 for p in r if p]
        c.execute("DELETE FROM meetings WHERE id=?", (mid,))
    for p in paths:
        Path(p).unlink(missing_ok=True)
    return {"ok": True}


# ---------- ไฟล์เสียง / ถอดเสียง ----------
MIME_EXT = {"audio/webm": ".webm", "video/webm": ".webm", "audio/mp4": ".m4a", "audio/ogg": ".ogg",
            "audio/mpeg": ".mp3", "audio/wav": ".wav", "audio/x-wav": ".wav", "video/mp4": ".mp4",
            "audio/x-m4a": ".m4a", "audio/aac": ".aac"}


@app.post("/api/meetings/{mid}/media")
async def upload_media(mid: int, request: Request, file: UploadFile = File(...), kind: str = Form("upload"),
                       auto_summary: str = Form("0"), speakers: str = Form("")):
    with conn() as c:
        get_meeting_or_404(c, mid)
    fname = file.filename or "audio"
    ext = Path(fname).suffix.lower()
    if not ext:
        ext = MIME_EXT.get((file.content_type or "").split(";")[0], "")
        fname += ext
    if ext not in ALLOWED_EXT:
        raise HTTPException(400, f"ไม่รองรับไฟล์ชนิด {ext or '?'} (รองรับ: {', '.join(sorted(ALLOWED_EXT))})")
    dest = UPLOAD_DIR / f"m{mid}_{uuid.uuid4().hex[:10]}{ext}"
    size, limit = 0, MAX_UPLOAD_MB * 1024 * 1024
    with open(dest, "wb") as f:
        while chunk := await file.read(1 << 20):
            size += len(chunk)
            if size > limit:
                f.close()
                dest.unlink(missing_ok=True)
                raise HTTPException(413, f"ไฟล์ใหญ่เกิน {MAX_UPLOAD_MB} MB")
            f.write(chunk)
    with conn() as c:
        cur = c.execute(
            "INSERT INTO media(meeting_id,filename,stored_path,kind,uploaded_by,speakers,created_at) VALUES(?,?,?,?,?,?,?)",
            (mid, fname, str(dest), "record" if kind == "record" else "upload", user_of(request),
             jdump(load_timeline(speakers)) if speakers else "", now()))
        media_id = cur.lastrowid
    chain = "summarize" if auto_summary in ("1", "true", "on") else ""
    return {"media_id": media_id, "job_id": create_job(mid, "transcribe", media_id, chain)}


@app.post("/api/media/{media_id}/transcribe")
def retranscribe(media_id: int):
    with conn() as c:
        med = c.execute("SELECT meeting_id FROM media WHERE id=?", (media_id,)).fetchone()
    if not med:
        raise HTTPException(404, "ไม่พบไฟล์")
    return {"job_id": create_job(med["meeting_id"], "transcribe", media_id)}


@app.get("/api/media/{media_id}/file")
def media_file(media_id: int):
    with conn() as c:
        med = c.execute("SELECT * FROM media WHERE id=?", (media_id,)).fetchone()
    if not med:
        raise HTTPException(404, "ไม่พบไฟล์")
    p = file_in_data(med["play_path"]) or file_in_data(med["stored_path"])
    if not p or not p.is_file():
        raise HTTPException(404, "ไฟล์หายจากดิสก์")
    return FileResponse(p)


@app.delete("/api/media/{media_id}")
def delete_media(media_id: int):
    with conn() as c:
        med = c.execute("SELECT * FROM media WHERE id=?", (media_id,)).fetchone()
        if not med:
            raise HTTPException(404, "ไม่พบไฟล์")
        c.execute("DELETE FROM media WHERE id=?", (media_id,))
    for p in (med["stored_path"], med["play_path"]):
        if p:
            Path(p).unlink(missing_ok=True)
    return {"ok": True}


@app.put("/api/segments/{sid}")
def update_segment(sid: int, body: SegmentPatch):
    with conn() as c:
        if not c.execute("SELECT 1 FROM segments WHERE id=?", (sid,)).fetchone():
            raise HTTPException(404, "ไม่พบข้อความ")
        if body.text is not None:
            c.execute("UPDATE segments SET text=?, edited=1, trans=NULL WHERE id=?", (body.text.strip(), sid))
        if body.speaker is not None:
            c.execute("UPDATE segments SET speaker=? WHERE id=?", (body.speaker.strip()[:60], sid))
    return {"ok": True}


@app.put("/api/media/{media_id}/speaker")
def rename_speaker(media_id: int, body: SpeakerRename):
    """เปลี่ยนชื่อผู้พูดทุกบรรทัดในไฟล์นี้ เช่น ผู้พูด 1 → สมชาย"""
    new = body.new.strip()[:60]
    if not new:
        raise HTTPException(400, "กรุณาใส่ชื่อผู้พูด")
    with conn() as c:
        cur = c.execute("UPDATE segments SET speaker=? WHERE media_id=? AND speaker=?", (new, media_id, body.old))
    return {"ok": True, "count": cur.rowcount}


@app.delete("/api/segments/{sid}")
def delete_segment(sid: int):
    with conn() as c:
        c.execute("DELETE FROM segments WHERE id=?", (sid,))
    return {"ok": True}


@app.post("/api/jobs/{jid}/retry")
def retry_job_now(jid: str):
    with conn() as c:
        n = c.execute("UPDATE jobs SET retry_at=?, message='กำลังลองใหม่...' WHERE id=? AND status='waiting'",
                      ("2000-01-01 00:00:00", jid)).rowcount
    return {"ok": bool(n)}


@app.get("/api/jobs/{jid}")
def get_job(jid: str):
    with conn() as c:
        j = c.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
    if not j:
        raise HTTPException(404, "ไม่พบงาน")
    return dict(j)


# ---------- สรุป ----------
@app.post("/api/meetings/{mid}/summarize")
def summarize(mid: int):
    with conn() as c:
        get_meeting_or_404(c, mid)
    return {"job_id": create_job(mid, "summarize")}


class TranslateIn(BaseModel):
    what: str      # transcript | summary
    target: str    # th | en
    redo: bool = False   # transcript: แปลใหม่ทั้งหมด (ไม่ใช่แปลต่อเฉพาะบรรทัดที่ขาด)


@app.post("/api/meetings/{mid}/translate")
def translate(mid: int, body: TranslateIn):
    if body.target not in ("th", "en") or body.what not in ("transcript", "summary"):
        raise HTTPException(400, "ตัวเลือกการแปลไม่ถูกต้อง")
    with conn() as c:
        get_meeting_or_404(c, mid)
        if body.what == "summary" and not c.execute("SELECT 1 FROM summaries WHERE meeting_id=?", (mid,)).fetchone():
            raise HTTPException(400, "ยังไม่มีสรุปให้แปล — กดสร้างสรุปก่อน")
        if body.what == "transcript" and not c.execute("SELECT 1 FROM segments WHERE meeting_id=?", (mid,)).fetchone():
            raise HTTPException(400, "ยังไม่มี transcript ให้แปล")
    jtype = "translate_tx" if body.what == "transcript" else "translate_sum"
    return {"job_id": create_job(mid, jtype, param=body.target + (":redo" if body.redo else ""))}


@app.put("/api/meetings/{mid}/summary")
def save_summary(mid: int, body: SummaryIn, request: Request):
    data = normalize_summary(body.data)
    with conn() as c:
        get_meeting_or_404(c, mid)
        c.execute(
            "INSERT INTO summaries(meeting_id,data,model,edited,updated_by,created_at,updated_at) "
            "VALUES(?,?,'manual',1,?,?,?) ON CONFLICT(meeting_id) DO UPDATE SET data=excluded.data, edited=1, "
            "trans_data=NULL, trans_lang='', "
            "updated_by=excluded.updated_by, updated_at=excluded.updated_at",
            (mid, jdump(data), user_of(request), now(), now()))
    return {"ok": True}


# ---------- Action items ----------
# ---------- จับคู่ "งานของฉัน" และ "หัวข้อการประชุมเดียวกัน" ----------
_HONOR = re.compile(r"^(นางสาว|น\.ส\.|นาย|นาง|คุณ|พี่|น้อง|ดร\.|ผจก\.?|หัวหน้า|mr\.?|mrs\.?|ms\.?|miss|khun|k\.)\s*", re.I)


def person_key(s: str) -> str:
    """"คุณสมชาย (QC)" → "สมชาย" ใช้เทียบชื่อผู้รับผิดชอบกับชื่อที่ล็อกอิน"""
    s = re.sub(r"\(.*?\)|\[.*?\]", " ", s or "").strip().lower()
    while True:
        t = _HONOR.sub("", s)
        if t == s:
            break
        s = t
    return re.sub(r"[\s.\-_]+", "", s)


def owner_is(owner: str, me: str) -> bool:
    """งานนี้เป็นของคนที่ล็อกอินอยู่หรือไม่ (ผู้รับผิดชอบอาจมีหลายคน เช่น "สมชาย, วิชัย")"""
    mk = person_key(me)
    if len(mk) < 2 or not owner or owner == NA:
        return False
    for part in re.split(r"[,/&、;+]|และ|\band\b", owner):
        k = person_key(part)
        if len(k) >= 2 and (k == mk or (min(len(k), len(mk)) >= 3 and (k in mk or mk in k))):
            return True
    return False


_MONTHS = (r"ม\.ค\.|ก\.พ\.|มี\.ค\.|เม\.ย\.|พ\.ค\.|มิ\.ย\.|ก\.ค\.|ส\.ค\.|ก\.ย\.|ต\.ค\.|พ\.ย\.|ธ\.ค\.|"
           "มกราคม|กุมภาพันธ์|มีนาคม|เมษายน|พฤษภาคม|มิถุนายน|กรกฎาคม|สิงหาคม|กันยายน|ตุลาคม|พฤศจิกายน|ธันวาคม|"
           "jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|jul(?:y)?|aug(?:ust)?|"
           "sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?")
_SERIES_DROP = [
    re.compile(rf"(?:\d{{1,2}}\s*)?(?<![a-z])(?:{_MONTHS})(?![a-z])\.?(?:\s*\d{{1,4}}(?:\s*,?\s*\d{{4}})?)?", re.I),  # 3 ต.ค. 69 / Oct 3, 2026
    re.compile(r"\d{1,4}\s*[/.\-]\s*\d{1,2}(?:\s*[/.\-]\s*\d{2,4})?"),            # 3/10/2569, 2026-10-03
    re.compile(r"(?:ครั้งที่|สัปดาห์ที่|week|wk|no\.?|#)\s*\d+", re.I),              # ครั้งที่ 5, #12
    re.compile(r"(?<!\d)(?:19|20|25)\d{2}(?!\d)"),                                  # ปี 2026 / 2569
    re.compile(r"(?<!\d)\d{6,8}(?:[_\-]\d{4,6})?(?!\d)"),                           # 20261003_0955 จากชื่อไฟล์
]


def series_key(title: str) -> str:
    """หัวข้อการประชุมแบบไม่นับวันที่/ครั้งที่ — "ประชุมไลน์ผลิต 3 ต.ค." กับ "ประชุมไลน์ผลิต 10 ต.ค." = หัวข้อเดียวกัน"""
    t = (title or "").lower()
    for rx in _SERIES_DROP:
        t = rx.sub(" ", t)
    t = re.sub(r"[\s\-_–—:|()\[\],]+", " ", t).strip()
    return t


@app.get("/api/action-items")
def list_actions(request: Request, status: str = "", owner: str = "", q: str = "", meeting_id: int = 0,
                 mine: int = 0):
    where, args = ["m.created_by=? COLLATE NOCASE"], [user_of(request)]
    if status == "open":
        where.append("a.status!='done'")
    elif status in STATUSES:
        where.append("a.status=?")
        args.append(status)
    if owner.strip():
        where.append("a.owner LIKE ?")
        args.append(f"%{owner.strip()}%")
    if q.strip():
        where.append("(a.task LIKE ? OR m.title LIKE ?)")
        args += [f"%{q.strip()}%"] * 2
    if meeting_id:
        where.append("a.meeting_id=?")
        args.append(meeting_id)
    sql = ("SELECT a.*, m.title AS meeting_title, m.start_at AS meeting_start, m.category AS meeting_category "
           "FROM action_items a JOIN meetings m ON m.id=a.meeting_id " +
           ("WHERE " + " AND ".join(where) if where else "") +
           " ORDER BY CASE a.status WHEN 'in_progress' THEN 0 WHEN 'pending' THEN 1 ELSE 2 END, m.start_at DESC, a.id")
    with conn() as c:
        rows = [dict(r) for r in c.execute(sql, args)]
    if mine:
        me = user_of(request)
        rows = [r for r in rows if owner_is(r["owner"], me)]
    return rows


@app.get("/api/action-items/open")
def open_actions(request: Request, before: str = "", title: str = "", exclude: int = 0, mine: int = 1):
    """งานที่ยังไม่เสร็จจากการประชุม "หัวข้อเดียวกัน" ครั้งก่อน — ค่าเริ่มต้นแสดงเฉพาะงานของคนที่ล็อกอิน"""
    key = series_key(title)
    empty = {"items": [], "series": key, "mine_count": 0, "all_count": 0, "me": user_of(request)}
    if not key:
        return empty
    where, args = ["a.status!='done'", "m.created_by=? COLLATE NOCASE"], [user_of(request)]
    if before:
        where.append("m.start_at < ?")
        args.append(before)
    if exclude:
        where.append("m.id != ?")
        args.append(exclude)
    sql = ("SELECT a.*, m.title AS meeting_title, m.start_at AS meeting_start FROM action_items a "
           "JOIN meetings m ON m.id=a.meeting_id WHERE " + " AND ".join(where) +
           " ORDER BY m.start_at DESC, a.id")
    with conn() as c:
        rows = [dict(r) for r in c.execute(sql, args) if series_key(r["meeting_title"]) == key]
    me = user_of(request)
    for r in rows:
        r["mine"] = owner_is(r["owner"], me)
    mine_rows = [r for r in rows if r["mine"]]
    return {**empty, "items": (mine_rows if mine else rows)[:300],
            "mine_count": len(mine_rows), "all_count": len(rows)}


@app.post("/api/action-items")
def create_action(body: ActionIn, request: Request):
    if not body.task.strip():
        raise HTTPException(400, "กรุณาใส่รายละเอียดงาน")
    if body.status not in STATUSES:
        raise HTTPException(400, "สถานะไม่ถูกต้อง")
    with conn() as c:
        get_meeting_or_404(c, body.meeting_id)
        if not can_access(c, body.meeting_id, user_of(request)):
            raise HTTPException(404, "ไม่พบการประชุม")
        cur = c.execute(
            "INSERT INTO action_items(meeting_id,task,owner,due,status,source,updated_by,created_at,updated_at) "
            "VALUES(?,?,?,?,?,'manual',?,?,?)",
            (body.meeting_id, body.task.strip(), body.owner.strip() or NA, body.due.strip() or NA,
             body.status, user_of(request), now(), now()))
        return {"id": cur.lastrowid}


@app.put("/api/action-items/{aid}")
def update_action(aid: int, body: ActionPatch, request: Request):
    f = body.model_dump(exclude_none=True)
    if "status" in f and f["status"] not in STATUSES:
        raise HTTPException(400, "สถานะไม่ถูกต้อง")
    for k in ("owner", "due"):
        if k in f:
            f[k] = f[k].strip() or NA
    if "task" in f and not f["task"].strip():
        raise HTTPException(400, "กรุณาใส่รายละเอียดงาน")
    if not f:
        return {"ok": True}
    f["updated_at"] = now()
    f["updated_by"] = user_of(request)
    with conn() as c:
        cur = c.execute(f"UPDATE action_items SET {', '.join(f'{k}=?' for k in f)} WHERE id=?", (*f.values(), aid))
        if not cur.rowcount:
            raise HTTPException(404, "ไม่พบงาน")
    return {"ok": True}


@app.delete("/api/action-items/{aid}")
def delete_action(aid: int):
    with conn() as c:
        c.execute("DELETE FROM action_items WHERE id=?", (aid,))
    return {"ok": True}


# ---------- Export ----------
@app.get("/api/meetings/{mid}/export/txt", response_class=PlainTextResponse)
def export_txt(mid: int, lang: str = "th"):
    return build_text(localized_report(load_report(mid), lang))


@app.get("/api/meetings/{mid}/export/docx")
def export_docx(mid: int, transcript: int = 0, lang: str = "th"):
    r = localized_report(load_report(mid), lang)
    return Response(build_docx(r, bool(transcript)),
                    media_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                    headers=download_headers(f"{LBL[r['lang']]['report']}_{r['meeting']['title']}", "docx"))


@app.get("/api/meetings/{mid}/export/pdf")
def export_pdf(mid: int, lang: str = "th"):
    r = localized_report(load_report(mid), lang)
    try:
        data = build_pdf(r)
    except HTTPException:
        raise
    except Exception as e:
        traceback.print_exc()
        try:   # ลองใหม่แบบไม่จัดรูปสระ/วรรณยุกต์ และตัดอักขระที่ฟอนต์ไม่มี (เช่น emoji)
            data = build_pdf(r, safe=True)
            print(f"[PDF] สร้างแบบสำรองได้ (ครั้งแรกผิดพลาด: {e})")
        except Exception as e2:
            traceback.print_exc()
            raise HTTPException(500, f"สร้าง PDF ไม่สำเร็จ: {e2} — ลองส่งออกเป็น Word แทน")
    return Response(data, media_type="application/pdf",
                    headers=download_headers(f"{LBL[r['lang']]['report']}_{r['meeting']['title']}", "pdf"))


# ════════════════════════════════════════════════════════════════════
# 7.0) ข้อความสดระหว่างอัด — หน้าเว็บตัดเสียงตามจังหวะหยุดพูด (สูงสุด ~5 วิ) ส่ง WAV มาถอดทีละช่วง
# ════════════════════════════════════════════════════════════════════
class LiveBusy(Exception):
    pass


LIVE_PROMPT = """ถอดเสียงพูดในคลิปเสียงสั้นนี้ (ประมาณ {dur:.0f} วินาที ตัดมาจากการประชุมที่กำลังดำเนินอยู่) เป็นข้อความตามที่พูดจริง
- เขียนตามภาษาที่พูดจริง: พูดไทยเขียนไทย (ศัพท์อังกฤษเขียนเป็นตัวอักษรอังกฤษ เช่น QC, downtime, spec) พูดอังกฤษทั้งประโยคให้เขียนเป็นภาษาอังกฤษ
- ห้ามแปล ห้ามสรุป ห้ามเติมคำ ห้ามใส่เวลา/ชื่อผู้พูด/คำอธิบาย
- ถ้าไม่มีเสียงคนพูด หรือฟังไม่ออกทั้งหมด ให้ตอบแค่เครื่องหมาย - ตัวเดียว
{hint}{prev}ตอบเฉพาะข้อความที่ถอดได้"""

LIVE_PROMPT_EN = """Transcribe the speech in this short clip (about {dur:.0f} seconds, cut from a meeting in progress) exactly as spoken, in English.
- Do not translate, summarize or add anything. No timestamps, speaker names or notes.
- If there is no speech or it is entirely unintelligible, reply with a single -
{hint}{prev}Reply with the transcribed text only."""

_live_local_lock = threading.Lock()


def gemini_quick(parts: list, max_tokens: int = 1024, timeout: float = 25, models: Optional[List[str]] = None,
                 pool: Optional[KeyPool] = None) -> str:
    """เรียก Gemini สำหรับงานสด: ไม่รอซ้ำนาน — key ไหนโควตาเต็มสลับ key ทันที, รุ่นไหนไม่ว่างก็ลองรุ่นสำรอง"""
    pool = pool or GEMINI_POOL
    if not pool.keys:
        raise RuntimeError("ยังไม่ได้ตั้ง GEMINI_API_KEY ใน .env")
    models = [m for m in dict.fromkeys(models or ([GEMINI_TRANSCRIBE_MODEL or GEMINI_MODEL, GEMINI_MODEL] + GEMINI_FALLBACK_MODELS)) if m]
    busy, last = 0, ""
    for model in models:
      for _k in range(len(pool.keys)):
        key = pool.pick(model)
        if not key:
            busy += 1; last = f"{model}: ทุก key โควตาเต็ม"
            break
        cfg = gemini_gen_config(model, fast=True, max_tokens=max_tokens, json_mode=False)
        for attempt in range(2):
            r = http_post(f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent",
                          headers={"x-goog-api-key": key, "content-type": "application/json"},
                          json={"contents": [{"role": "user", "parts": parts}], "generationConfig": cfg},
                          timeout=httpx.Timeout(timeout, connect=10))
            if r.status_code == 400 and "thinking" in r.text.lower() and "thinkingConfig" in cfg:
                cfg = {k: v for k, v in cfg.items() if k != "thinkingConfig"}   # รุ่นนี้ไม่รับค่า thinking → ลองใหม่
                continue
            break
        if r.status_code == 429:          # key นี้โควตาเต็ม → พักไว้ แล้วลอง key ถัดไปกับรุ่นเดิม
            busy += 1; last = f"{model}: 429"
            daily = "PerDay" in r.text or "per day" in r.text.lower()
            pool.block(key, model, 3600 if daily else max(_retry_delay(r) or 30, 10), daily=daily)
            continue
        if r.status_code in (400, 401, 403) and ("API_KEY" in r.text or "PERMISSION_DENIED" in r.text):
            pool.block(key, model, 6 * 3600, daily=True); last = f"{model}: key ใช้ไม่ได้"
            continue
        if r.status_code in (500, 503):
            busy += 1; last = f"{model}: {r.status_code}"
            break
        if r.status_code == 404:
            last = f"{model}: ไม่พบรุ่นนี้"
            break
        if r.status_code >= 400:
            raise RuntimeError(f"Gemini API error {r.status_code} ({model}): {r.text[:200]}")
        j = r.json()
        cands = j.get("candidates") or []
        text = "".join(p.get("text", "") for p in (cands[0].get("content", {}).get("parts", []) if cands else []))
        if not text.strip():
            why = (cands[0].get("finishReason") if cands else "") or (j.get("promptFeedback") or {}).get("blockReason", "")
            if why and why not in ("STOP",):
                last = f"{model}: ตอบว่าง ({why})"
                break
        return text
    if busy:
        raise LiveBusy(last)
    raise RuntimeError(last or "Gemini ไม่ตอบ")


def live_transcribe_text(path: Path, dur: float, lang: str, prev: str) -> str:
    prov = LIVE_PROVIDER or TRANSCRIBE_PROVIDER
    if prov == "gemini":
        import base64
        _, words = tx_lang_cfg(lang)
        en = lang == "en"
        words = words or ("" if en else WHISPER_PROMPT)
        hint = ((f"- Vocabulary you may hear: {words}\n" if en else f"- คำศัพท์/บริบทที่อาจได้ยิน: {words}\n") if words else "")
        prev = prev.strip()[-300:]
        prevs = ((f"Previous text (context only, do NOT repeat it): {prev}\n" if en
                  else f"ข้อความช่วงก่อนหน้า (ใช้ดูบริบทเท่านั้น ห้ามพิมพ์ซ้ำ): {prev}\n") if prev else "")
        prompt = (LIVE_PROMPT_EN if en else LIVE_PROMPT).format(dur=dur, hint=hint, prev=prevs)
        text = gemini_quick([{"inlineData": {"mimeType": "audio/wav", "data": base64.b64encode(path.read_bytes()).decode()}},
                             {"text": prompt}], timeout=25, pool=LIVE_POOL)
    else:
        noop = lambda *_: None
        if prov == "groq":
            rows = transcribe_groq(path, dur, noop, lang=lang)
        elif prov == "local":
            with _live_local_lock:
                rows = transcribe_local(path, dur, noop, lang=lang)
        else:
            rows = transcribe_openai(path, dur, noop, lang=lang)
        text = " ".join(r[2] for r in rows)
    text = re.sub(r"\s+", " ", text or "").strip().strip('"“”')
    return "" if re.fullmatch(r"[-–—.\s]*|\[?(ฟังไม่ชัด|เงียบ|ไม่มีเสียง(พูด)?|inaudible|silence|no speech)\]?", text, re.I) else text


_THAI = re.compile(r"[\u0E00-\u0E7F]")


def needs_thai(text: str) -> bool:
    """ประโยคภาษาอังกฤษ (ไม่มีอักษรไทย และมีคำอังกฤษอย่างน้อย 2 คำ) → ควรแปลเป็นไทย"""
    return bool(text) and not _THAI.search(text) and len(re.findall(r"[A-Za-z]{2,}", text)) >= 2


LIVE_TR_PROMPT = ("แปลข้อความที่พูดในการประชุมโรงงานผลิตอาหารต่อไปนี้เป็นภาษาไทยที่เป็นธรรมชาติ กระชับ "
                  "คงศัพท์เทคนิค/ชื่อเฉพาะเป็นภาษาอังกฤษได้ (เช่น QC, spec, CCP) ห้ามอธิบายเพิ่ม")


def _openai_compat_chat(base: str, key: str, model: str, system: str, user: str, timeout: float = 20) -> str:
    r = http_post(f"{base}/chat/completions", headers={"Authorization": f"Bearer {key}"},
                  json={"model": model, "temperature": 0.1, "messages": [{"role": "system", "content": system},
                                                                         {"role": "user", "content": user}]},
                  timeout=httpx.Timeout(timeout, connect=10))
    if r.status_code in (429, 500, 503):
        raise LiveBusy(f"{model}: {r.status_code}")
    if r.status_code >= 400:
        raise RuntimeError(f"API error {r.status_code} ({model}): {r.text[:200]}")
    return r.json()["choices"][0]["message"]["content"]


def translate_live_batch(texts: List[str]) -> List[str]:
    """แปลหลายประโยคในครั้งเดียว (ประหยัดจำนวนครั้งที่เรียก API) — ใช้ provider/รุ่นแยกจากตัวถอดเสียง"""
    texts = [t.strip()[:1500] for t in texts]
    numbered = "\n".join(f"{i + 1}. {t}" for i, t in enumerate(texts))
    ask = (f"{LIVE_TR_PROMPT}\nแปลทีละบรรทัดตามหมายเลข ตอบเป็น JSON array ของคำแปล จำนวน {len(texts)} รายการ "
           f"เรียงตามลำดับ เช่น [\"คำแปล 1\", \"คำแปล 2\"] ไม่มีข้อความอื่น\n\n{numbered}")
    prov = LIVE_TRANSLATE_PROVIDER
    if prov == "groq":
        out = _openai_compat_chat("https://api.groq.com/openai/v1", LIVE_TRANSLATE_KEY or GROQ_API_KEY,
                                  LIVE_TRANSLATE_MODEL or "llama-3.3-70b-versatile", "You are a precise EN→TH translator.", ask)
    elif prov == "openai":
        out = _openai_compat_chat(OPENAI_BASE_URL, LIVE_TRANSLATE_KEY or OPENAI_API_KEY,
                                  LIVE_TRANSLATE_MODEL or OPENAI_MODEL, "You are a precise EN→TH translator.", ask)
    elif prov == "claude":
        out = call_llm("You are a precise EN→TH translator.", ask, max_tokens=2048)
    else:   # gemini: รุ่นเบา (โควตาแยกจากรุ่นที่ใช้ถอดเสียง) แล้วค่อยถอยไปรุ่นอื่น
        light = LIVE_TRANSLATE_MODEL or next((m for m in GEMINI_FALLBACK_MODELS if "lite" in m), "") or "gemini-3.5-flash-lite"
        out = gemini_quick([{"text": ask}], max_tokens=4096, timeout=20, pool=TR_POOL,
                           models=[light] + GEMINI_FALLBACK_MODELS + [GEMINI_MODEL])
    t = (out or "").strip()
    m = re.search(r"```(?:json)?\s*(.*?)```", t, re.S)
    if m:
        t = m.group(1)
    a, b = t.find("["), t.rfind("]")
    try:
        arr = json.loads(t[a:b + 1]) if a >= 0 else []
    except json.JSONDecodeError:
        arr = []
    if len(texts) == 1 and not arr and t:
        arr = [t]
    res = [re.sub(r"\s+", " ", str(x)).strip().strip('"“”') for x in arr][:len(texts)]
    return res + [""] * (len(texts) - len(res))


def translate_live_text(text: str) -> str:
    return translate_live_batch([text])[0] if text.strip() else ""


class LiveTrIn(BaseModel):
    text: str = ""
    texts: List[str] = []


@app.post("/api/live-translate")
async def live_translate(body: LiveTrIn):
    if not LIVE_TRANSCRIBE:
        raise HTTPException(403, "ปิดข้อความสดไว้ (LIVE_TRANSCRIBE=0 ใน .env)")
    texts = (body.texts or ([body.text] if body.text else []))[:12]
    want = [i for i, t in enumerate(texts) if needs_thai(t)]
    out = [""] * len(texts)
    if want:
        try:
            t0 = time.time()
            res = await asyncio.to_thread(translate_live_batch, [texts[i] for i in want])
            print(f"[แปลสด] {len(want)} ประโยค ({time.time() - t0:.1f} วิ)")
        except LiveBusy as e:
            print(f"[แปลสด] ไม่ว่าง: {e}")
            raise HTTPException(429, f"ตัวแปลไม่ว่างชั่วคราว ({e})")
        except Exception as e:
            print(f"[แปลสด] ผิดพลาด: {e}")
            raise HTTPException(502, friendly_error(e))
        for i, r in zip(want, res):
            out[i] = r
    return {"th": out[0] if body.text and not body.texts else "", "ths": out}


@app.post("/api/live/{mid}")
async def live_caption(mid: int, request: Request, file: UploadFile = File(...), t: float = Form(0.0),
                       seq: int = Form(0), prev: str = Form(""), lang: str = Form(""), interim: int = Form(0)):
    if not LIVE_TRANSCRIBE:
        raise HTTPException(403, "ปิดข้อความสดไว้ (LIVE_TRANSCRIBE=0 ใน .env)")
    with conn() as c:
        m = c.execute("SELECT language FROM meetings WHERE id=?", (mid,)).fetchone()
    if not m:
        raise HTTPException(404, "ไม่พบการประชุม")
    data = await file.read()
    if len(data) > 8 * 1024 * 1024:
        raise HTTPException(413, "ช่วงเสียงยาวเกินไป")
    dur = max((len(data) - 44) / 32000, 0.1)          # WAV 16 kHz mono 16-bit
    fd, tmp = tempfile.mkstemp(suffix=".wav")
    os.close(fd)
    tmp = Path(tmp)
    try:
        tmp.write_bytes(data)
        t0 = time.time()
        text = await asyncio.to_thread(live_transcribe_text, tmp, dur, lang if lang in ("th", "en") else (m["language"] or "th"), prev)
        print(f"[ข้อความสด{'·ระหว่างพูด' if interim else ''}] เสียง {dur:.1f} วิ → {len(text)} ตัวอักษร ({time.time() - t0:.1f} วิ) {text[:60]!r}")
    except LiveBusy as e:
        print(f"[ข้อความสด] ไม่ว่าง: {e}")
        raise HTTPException(429, f"ตัวถอดเสียงไม่ว่างชั่วคราว ({e})")
    except Exception as e:
        print(f"[ข้อความสด] ผิดพลาด: {e}")
        raise HTTPException(502, friendly_error(e))
    finally:
        tmp.unlink(missing_ok=True)
    if text and not interim and ROOMS.get(mid, {}).get("peers"):       # ห้องประชุมออนไลน์: ส่งข้อความสดให้ทุกคนในห้องเห็น
        await room_broadcast(mid, {"type": "caption", "seq": seq, "t": t, "text": text, "by": user_of(request)})
    return {"text": text, "t": t, "seq": seq}


# ════════════════════════════════════════════════════════════════════
# 7.1) ห้องประชุมออนไลน์ — WebSocket ส่งสัญญาณ WebRTC
#      (เซิร์ฟเวอร์แค่ส่งต่อข้อความนัดเชื่อมต่อ ภาพ/เสียงวิ่งตรงระหว่างเครื่อง)
# ════════════════════════════════════════════════════════════════════
REACTIONS = {"\U0001F44D", "\U0001F44F", "\U0001F602", "\u2764\ufe0f", "\U0001F389", "\U0001F62E", "\U0001F64F"}
ROOMS: dict = {}  # meeting_id → {"peers": {peer_id: {"ws", "name", "state"}}, "rec": None | {...}}


def session_user(token: Optional[str]) -> str:
    if not token:
        return ""
    with conn() as c:
        r = c.execute("SELECT name FROM sessions WHERE token=?", (token,)).fetchone()
    return r["name"] if r else ""


async def ws_send(ws: WebSocket, msg: dict):
    try:
        await ws.send_text(jdump(msg))
    except Exception:
        pass


async def room_broadcast(mid: int, msg: dict, exclude: str = ""):
    room = ROOMS.get(mid)
    if not room:
        return
    for pid, p in list(room["peers"].items()):
        if pid != exclude:
            await ws_send(p["ws"], msg)


def add_participant(mid: int, name: str):
    """คนที่เข้าห้องออนไลน์ ถูกเพิ่มเป็นผู้เข้าร่วมการประชุมอัตโนมัติ (ใช้ตอน AI สรุป)"""
    with conn() as c:
        r = c.execute("SELECT participants FROM meetings WHERE id=?", (mid,)).fetchone()
        if not r:
            return
        ppl = json.loads(r["participants"] or "[]")
        if name not in ppl:
            ppl.append(name)
            c.execute("UPDATE meetings SET participants=? WHERE id=?", (jdump(ppl), mid))


@app.websocket("/ws/room/{mid}")
async def room_ws(ws: WebSocket, mid: int):
    await ws.accept()
    info = session_info(ws.cookies.get(COOKIE))
    name = info[0] if info else ""
    err = ""
    if not name:
        err = "กรุณาเข้าสู่ระบบใหม่"
    else:
        with conn() as c:
            if not c.execute("SELECT 1 FROM meetings WHERE id=?", (mid,)).fetchone() or not can_access(c, mid, name):
                err = "ไม่พบการประชุมนี้ (อาจถูกลบไปแล้ว)"
    if not err and len(ROOMS.get(mid, {}).get("peers", {})) >= ROOM_MAX:
        err = f"ห้องเต็มแล้ว (สูงสุด {ROOM_MAX} คน — ตั้ง ROOM_MAX_PEOPLE ใน .env ได้)"
    if err:
        await ws_send(ws, {"type": "error", "message": err})
        await ws.close()
        return

    add_participant(mid, name)
    room = ROOMS.setdefault(mid, {"peers": {}, "rec": None})
    pid = uuid.uuid4().hex[:10]
    others = [{"id": k, "name": v["name"], "state": v["state"]} for k, v in room["peers"].items()]
    room["peers"][pid] = {"ws": ws, "name": name, "state": {}}
    with conn() as c:
        hist = [dict(r) for r in c.execute(
            "SELECT * FROM (SELECT id,name,text,created_at AS at FROM chat WHERE meeting_id=? ORDER BY id DESC LIMIT 300) "
            "ORDER BY id", (mid,))]
    await ws_send(ws, {"type": "welcome", "id": pid, "name": name, "peers": others, "rec": room["rec"], "chat": hist})
    await room_broadcast(mid, {"type": "peer-joined", "id": pid, "name": name}, exclude=pid)
    try:
        while True:
            raw = await ws.receive_text()
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if not isinstance(msg, dict):
                continue
            t = msg.get("type")
            if t in ("offer", "answer", "ice"):           # ส่งต่อให้คนที่ระบุ
                target = room["peers"].get(str(msg.get("to")))
                if target:
                    msg["from"] = pid
                    await ws_send(target["ws"], msg)
            elif t == "state":                             # สถานะไมค์/กล้อง/แชร์จอ/ยกมือ
                old = room["peers"][pid]["state"]
                st = {k: bool(msg.get(k)) for k in ("mic", "cam", "screen")}
                st["hand"] = (old.get("hand") or time.time()) if msg.get("hand") else 0   # เวลายกมือ = ลำดับคิว
                room["peers"][pid]["state"] = st
                await room_broadcast(mid, {"type": "state", "id": pid, "state": st})
            elif t == "chat":                              # แชท: บันทึกลงฐานข้อมูล แล้วส่งให้ทุกคน
                text = str(msg.get("text") or "").strip()[:2000]
                if text:
                    with conn() as c:
                        cur = c.execute("INSERT INTO chat(meeting_id,name,text,created_at) VALUES(?,?,?,?)",
                                        (mid, name, text, now()))
                        c.execute("UPDATE meetings SET updated_at=? WHERE id=?", (now(), mid))
                    await room_broadcast(mid, {"type": "chat", "msg": {
                        "id": cur.lastrowid, "name": name, "pid": pid, "text": text, "at": now()}})
            elif t == "caption":                           # ข้อความสด: แต่ละคนถอดเสียงไมค์ตัวเองในเบราว์เซอร์
                text = str(msg.get("text") or "").strip()[:1000]
                if room["rec"] and (text or not msg.get("final")):
                    cid = uuid.uuid4().hex[:8]
                    await room_broadcast(mid, {"type": "caption", "id": pid, "name": name, "text": text, "cid": cid,
                                               "final": bool(msg.get("final")),
                                               "t": round(time.time() - room["rec"].get("t0", time.time()), 1)})
                    if msg.get("final") and needs_thai(text):
                        asyncio.create_task(room_translate(mid, cid, text))
            elif t == "react":                             # อิโมจิลอยบนภาพ
                if msg.get("emoji") in REACTIONS:
                    await room_broadcast(mid, {"type": "react", "id": pid, "emoji": msg["emoji"]})
            elif t == "rec":                               # แจ้งทุกคนว่ากำลังบันทึกเสียง
                room["rec"] = {"by": name, "pid": pid, "at": now(), "t0": time.time()} if msg.get("on") else None
                await room_broadcast(mid, {"type": "rec", "rec": room["rec"]})
    except Exception:
        pass  # หลุด/ปิดแท็บ
    finally:
        room["peers"].pop(pid, None)
        if room["rec"] and room["rec"].get("pid") == pid:
            room["rec"] = None
            await room_broadcast(mid, {"type": "rec", "rec": None})
        await room_broadcast(mid, {"type": "peer-left", "id": pid})
        if not room["peers"] and ROOMS.get(mid) is room:
            ROOMS.pop(mid, None)


async def room_translate(mid: int, cid: str, text: str):
    if not LIVE_TRANSCRIBE:
        return
    try:
        th = await asyncio.to_thread(translate_live_text, text)
    except Exception as e:
        print("[live translate]", e)
        th = ""
    await room_broadcast(mid, {"type": "caption-tr", "cid": cid, "th": th, "failed": not th})


@app.get("/api/rooms")
async def list_rooms(request: Request):
    """ห้องที่มีคนอยู่ตอนนี้ {meeting_id: [ชื่อ, ...]} (เฉพาะการประชุมของตัวเอง)"""
    with conn() as c:
        return {str(mid): [p["name"] for p in r["peers"].values()] for mid, r in list(ROOMS.items())
                if r["peers"] and can_access(c, mid, user_of(request))}


# ════════════════════════════════════════════════════════════════════
# 8) รันเซิร์ฟเวอร์ + สร้าง certificate สำหรับ HTTPS ใน LAN
# ════════════════════════════════════════════════════════════════════
def key_plan() -> str:
    tail = lambda k: f"…{k[-4:]}" if k else "-"
    ks = lambda p: (", ".join(KeyPool.tail(k) for k in p.keys) or "-") + (f" ({len(p.keys)} ตัว)" if len(p.keys) > 1 else "")
    return (f"  Gemini key: ถอดไฟล์เต็ม+สรุป {ks(GEMINI_POOL)}\n              ข้อความสด {ks(LIVE_POOL)}"
            f"\n              แปลสด {ks(TR_POOL) if LIVE_TRANSLATE_PROVIDER == 'gemini' else LIVE_TRANSLATE_PROVIDER}")


def lan_ips() -> List[str]:
    ips = {"127.0.0.1"}
    try:
        ips.update(i for i in socket.gethostbyname_ex(socket.gethostname())[2])
    except Exception:
        pass
    try:  # หา IP หลักของเครื่อง (ไม่ได้ส่งข้อมูลออกจริง)
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("10.255.255.255", 1))
        ips.add(s.getsockname()[0])
        s.close()
    except Exception:
        pass
    return sorted(ips)


def make_cert():
    from cryptography import x509
    from cryptography.x509.oid import NameOID
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, f"{APP_NAME} LAN")])
    alt = [x509.DNSName("localhost"), x509.DNSName(socket.gethostname())] + \
          [x509.IPAddress(ipaddress.ip_address(i)) for i in lan_ips()]
    t0 = dt.datetime.now(dt.timezone.utc)
    cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(t0 - dt.timedelta(days=1)).not_valid_after(t0 + dt.timedelta(days=825))
            .add_extension(x509.SubjectAlternativeName(alt), critical=False)
            .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
            .sign(key, hashes.SHA256()))
    (BASE_DIR / "cert.pem").write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    (BASE_DIR / "key.pem").write_bytes(key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.TraditionalOpenSSL, serialization.NoEncryption()))
    print("สร้าง cert.pem / key.pem แล้ว สำหรับ:", ", ".join(lan_ips()))


def cert_problem() -> str:
    """คืนเหตุผลถ้าต้องสร้าง cert ใหม่ (ไม่มีไฟล์ / ชื่อเครื่องหรือ IP ไม่ตรง / หมดอายุ) — คืน "" ถ้าใช้ได้"""
    cert_p, key_p = BASE_DIR / "cert.pem", BASE_DIR / "key.pem"
    if not (cert_p.exists() and key_p.exists()):
        return "ยังไม่มี cert.pem / key.pem"
    try:
        from cryptography import x509
        cert = x509.load_pem_x509_certificate(cert_p.read_bytes())
        san = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
        cert_ips = {str(i) for i in san.get_values_for_type(x509.IPAddress)}
        cert_dns = {d.lower() for d in san.get_values_for_type(x509.DNSName)}
        missing = [i for i in lan_ips() if i not in cert_ips]
        if missing:
            return "IP ของเครื่องไม่ตรงกับ cert (" + ", ".join(missing) + ")"
        if socket.gethostname().lower() not in cert_dns:
            return f"ชื่อเครื่องไม่ตรงกับ cert ({socket.gethostname()})"
        exp = getattr(cert, "not_valid_after_utc", None) or cert.not_valid_after.replace(tzinfo=dt.timezone.utc)
        if exp - dt.datetime.now(dt.timezone.utc) < dt.timedelta(days=7):
            return "cert ใกล้หมดอายุ"
    except Exception as e:
        return f"อ่าน cert ไม่ได้ ({e})"
    return ""


if __name__ == "__main__":
    if "--make-cert" in sys.argv:
        make_cert()
        sys.exit(0)
    import uvicorn

    def port_free(p: int) -> bool:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sk:
            try:
                sk.bind((HOST, p))
                return True
            except OSError:
                return False

    port = PORT
    if not port_free(port):
        port = next((p for p in range(PORT + 1, PORT + 50) if port_free(p)), 0)
        if not port:
            print(f"\n  [ผิดพลาด] พอร์ต {PORT}-{PORT + 49} ถูกใช้หมด — เปลี่ยน PORT ใน .env แล้วลองใหม่\n")
            sys.exit(1)
        print(f"\n  [แจ้งเตือน] พอร์ต {PORT} มีโปรแกรมอื่นใช้อยู่ — เปลี่ยนไปใช้พอร์ต {port} แทน")
        print(f"  อย่าลืมเปิด Firewall ให้พอร์ต {port} และแจ้งที่อยู่ใหม่ให้ทีม (หรือตั้ง PORT={port} ใน .env)")
    PORT = port

    cert, key = BASE_DIR / "cert.pem", BASE_DIR / "key.pem"
    if env("USE_HTTPS", "1") != "0":
        why = cert_problem()
        if why:  # ย้ายเครื่อง / IP เปลี่ยน → สร้าง cert ใหม่ให้อัตโนมัติ
            print(f"\n  [แจ้งเตือน] {why} — สร้าง cert HTTPS ใหม่ให้อัตโนมัติ")
            print("  ทีมจะเห็นคำเตือน 'ไม่ปลอดภัย' อีกครั้ง ให้กด ขั้นสูง → ดำเนินการต่อ")
            try:
                make_cert()
            except Exception as e:
                print(f"  [ผิดพลาด] สร้าง cert ไม่ได้: {e}")
    use_ssl = cert.exists() and key.exists() and env("USE_HTTPS", "1") != "0"
    scheme = "https" if use_ssl else "http"
    print(f"\n  {APP_NAME} พร้อมใช้งาน — เปิดจากเครื่องอื่นใน LAN ได้ที่:")
    for ip in lan_ips():
        print(f"    {scheme}://{ip}:{PORT}")
    print(f"  LLM: {llm_label()} | ถอดเสียง: {tx_label()}")
    _ff_ok = bool(shutil.which(FFMPEG) or Path(FFMPEG).is_file())
    print(f"  ffmpeg: {FFMPEG}" if _ff_ok else
          f"  [ผิดพลาด] ไม่พบ ffmpeg ({FFMPEG}) — ถอดเสียงไม่ได้ ใส่ FFMPEG_PATH=C:\\ffmpeg\\bin\\ffmpeg.exe ใน .env")
    print(key_plan() + "\n")
    if PUBLIC_URL:
        print(f"  ที่อยู่สาธารณะ: {PUBLIC_URL}")
    uvicorn.run(app, host=HOST, port=PORT, proxy_headers=BEHIND_PROXY, forwarded_allow_ips="*" if BEHIND_PROXY else None,
                ssl_certfile=str(cert) if use_ssl else None, ssl_keyfile=str(key) if use_ssl else None)