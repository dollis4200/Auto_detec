from __future__ import annotations

import asyncio
import base64
import io
import json
import logging
import os
import signal
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
ARCHIVE_DIR = DATA_DIR / "archives"
DATA_DIR.mkdir(parents=True, exist_ok=True)
ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)

def env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}

def env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw == "":
        return default
    return int(raw)

def env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw == "":
        return default
    return float(raw)

# CONFIGURATION
URL = os.getenv("CONGOBET_URL", "https://www.congobet.net/virtual/category/instant-league/8035/results")
OUTPUT_FILE = str(DATA_DIR / os.getenv("OUTPUT_FILE_NAME", "cbet_results.json"))
SEASON_ID_FILE = str(DATA_DIR / os.getenv("SEASON_ID_FILE_NAME", "cbet_season_id.txt"))
BOT_STATE_FILE = str(DATA_DIR / os.getenv("BOT_STATE_FILE_NAME", "bot_state.json"))
HISTORY_FILE = str(DATA_DIR / os.getenv("HISTORY_FILE_NAME", "bot_history.json"))

HEADLESS = env_bool("HEADLESS", True)
DEFAULT_TIMEOUT_MS = env_int("DEFAULT_TIMEOUT_MS", 10000)

POLL_INTERVAL_SECONDS = env_int("POLL_INTERVAL_SECONDS", 90)
WAIT_INTERVAL_SECONDS = env_int("WAIT_INTERVAL_SECONDS", 120)
MAX_ITERATIONS = None if os.getenv("MAX_ITERATIONS", "").strip() in {"", "None", "none"} else int(os.getenv("MAX_ITERATIONS"))

SEASON_TRIGGER_ROUND = env_int("SEASON_TRIGGER_ROUND", 36)

THRESHOLD_TYPE_A_B = env_float("THRESHOLD_TYPE_A_B", 0.50)
THRESHOLD_TYPE_B_C = env_float("THRESHOLD_TYPE_B_C", 0.58)
LOW_ROUND_THRESHOLD = env_int("LOW_ROUND_THRESHOLD", 3)
HIGH_ROUND_THRESHOLD = env_int("HIGH_ROUND_THRESHOLD", 8)
EARLY_ROUNDS = env_int("EARLY_ROUNDS", 5)
MIN_ROUNDS_FOR_DETECTION = env_int("MIN_ROUNDS_FOR_DETECTION", 3)
CONFIRMATION_PALIERS = [3, 5, 8, 12, 16, 20, 25, 30, 36]

BANKROLL = env_float("BANKROLL", 100.0)
STAKE_PCT_TYPE_A = env_float("STAKE_PCT_TYPE_A", 0.015)
STAKE_PCT_TYPE_B = env_float("STAKE_PCT_TYPE_B", 0.030)
STAKE_PCT_TYPE_C = env_float("STAKE_PCT_TYPE_C", 0.045)

# Notifications / secrets
NTFY_SERVER = os.getenv("NTFY_SERVER", "https://ntfy.sh").rstrip("/")
NTFY_TOPIC_GENERAL = os.getenv("NTFY_TOPIC_GENERAL", "congobet_auto_detec_typex")
NTFY_TOPIC_TYPE_A = os.getenv("NTFY_TOPIC_TYPE_A", "auto_detec_typeAxxxNon")
NTFY_TOKEN = os.getenv("NTFY_TOKEN", "").strip()

GDRIVE_CREDENTIALS = os.getenv("GDRIVE_CREDENTIALS", "").strip()
GDRIVE_FOLDER_ID = os.getenv("GDRIVE_FOLDER_ID", "").strip()

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("congobet-bot")

print("Configuration chargee.")
print(f"  URL           : {URL}")
print(f"  Fichier       : {OUTPUT_FILE}")
print(f"  Declencheur   : Journee {SEASON_TRIGGER_ROUND}")
print(f"  Poll / Attente: {POLL_INTERVAL_SECONDS}s / {WAIT_INTERVAL_SECONDS}s")
print(f"  Data dir      : {DATA_DIR}")

# ══════════════════════════════════════════════════════════════════════════════
# MODULE NOTIFICATIONS NTFY  v2.2 (GitHub / Deploy)
# ══════════════════════════════════════════════════════════════════════════════
import requests as _req
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

_req_session = _req.Session()
_req_retries = Retry(
    total=3,
    connect=3,
    read=3,
    backoff_factor=1,
    status_forcelist=[429, 500, 502, 503, 504],
    allowed_methods=frozenset(["POST", "PUT"]),
)
_req_session.mount("https://", HTTPAdapter(max_retries=_req_retries))
_req_session.mount("http://", HTTPAdapter(max_retries=_req_retries))

NTFY_CONFIGS = {
    "A": {
        "topic": NTFY_TOPIC_TYPE_A,
        "headers": {
            "Priority": "urgent",
            "Title": "OPPORTUNITE TYPE A",
            "Tags": "money,chart_with_upwards_trend",
        },
    },
    "B": {
        "topic": NTFY_TOPIC_GENERAL,
        "headers": {
            "Priority": "high",
            "Title": "OPPORTUNITE TYPE B",
            "Tags": "money,bar_chart",
        },
    },
    "C": {
        "topic": NTFY_TOPIC_GENERAL,
        "headers": {
            "Priority": "urgent",
            "Title": "OPPORTUNITE TYPE C 🔥",
            "Tags": "fire,money,chart_with_upwards_trend",
        },
    },
}

def _build_ntfy_headers(extra_headers: Optional[dict] = None) -> dict:
    headers = {"Content-Type": "text/plain; charset=utf-8"}
    if NTFY_TOKEN:
        headers["Authorization"] = NTFY_TOKEN if NTFY_TOKEN.lower().startswith(("bearer ", "basic ")) else f"Bearer {NTFY_TOKEN}"
    if extra_headers:
        headers.update(extra_headers)
    return headers

def send_ntfy(topic, message, headers=None):
    """Envoie une notification via ntfy.sh avec retries HTTP."""
    url = f"{NTFY_SERVER}/{topic}"
    try:
        response = _req_session.post(
            url,
            data=message.encode("utf-8"),
            headers=_build_ntfy_headers(headers or {}),
            timeout=15,
        )
        if 200 <= response.status_code < 300:
            logger.info("[ntfy] OK -> %s | %s", topic, (headers or {}).get("Title", ""))
            return True
        logger.warning("[ntfy] ERR %s -> %s | %s", response.status_code, topic, response.text[:200])
        return False
    except Exception as exc:
        logger.exception("[ntfy] ECHEC -> %s | %s", topic, exc)
        return False

_CONF_EMOJI = {
    "TRES HAUTE": "🔥🔥🔥",
    "TRÈS HAUTE": "🔥🔥🔥",
    "HAUTE": "🔥🔥",
    "MOYENNE": "🔥",
    "FAIBLE": "💤",
}
_TYPE_DESC = {
    "A": "Stable bas  (OUI < 50%)",
    "B": "Cyclique    (OUI 50-58%)",
    "C": "Explosif    (OUI > 58%)",
}
_SIDE_LBL = {"OUI": "YES OUI", "NON": "NO  NON", None: "—"}

def get_top3_teams(matches, side, min_matches=3):
    team_stats = {}
    for m in matches:
        for role in ("home_team", "away_team"):
            team = m.get(role, "")
            if not team:
                continue
            if team not in team_stats:
                team_stats[team] = {"oui": 0, "total": 0}
            team_stats[team]["total"] += 1
            if m.get("both_teams_scored", False):
                team_stats[team]["oui"] += 1

    eligible = [
        {
            "name": name,
            "oui": s["oui"],
            "total": s["total"],
            "rate": s["oui"] / s["total"] if side == "OUI" else 1 - s["oui"] / s["total"],
        }
        for name, s in team_stats.items()
        if s["total"] >= min_matches
    ]
    return sorted(eligible, key=lambda x: x["rate"], reverse=True)[:3]

def format_top3_block(matches, side):
    if side not in ("OUI", "NON"):
        return ""
    top3 = get_top3_teams(matches, side)
    medal = ["🥇", "🥈", "🥉"]
    lines = [f"TOP 3 equipes {side} :"]
    for i, t in enumerate(top3):
        bar_len = int(t["rate"] * 10)
        bar = "█" * bar_len + "░" * (10 - bar_len)
        lines.append(
            f"  {medal[i]} {t['name'][:14]:<14} {t['rate']:.0%}  [{bar}]  ({t['oui']}/{t['total']})"
        )
    if not top3:
        lines.append("  (donnees insuffisantes)")
    return "\n".join(lines)

def notify_bot_start(season_id):
    body = (
        f"Bot CongoBet G/NG deploye demarre\n"
        f"Saison courante : #{season_id:02d}\n"
        f"Poll : {POLL_INTERVAL_SECONDS}s | Attente : {WAIT_INTERVAL_SECONDS}s\n"
        f"Declencheur     : J{SEASON_TRIGGER_ROUND}"
    )
    send_ntfy(
        topic=NTFY_TOPIC_GENERAL,
        message=body,
        headers={
            "Priority": "low",
            "Title": "BOT CONGOBET DEMARRE",
            "Tags": "robot,white_check_mark",
        },
    )

def notify_opportunity(config_type, reco, stats, matches, season_id, current_max):
    cfg = NTFY_CONFIGS.get(config_type)
    if not cfg:
        return
    conf_e = _CONF_EMOJI.get(reco["confidence"], "")
    side_l = _SIDE_LBL.get(reco["side"], "—")
    top3_block = format_top3_block(matches, reco["side"]) if reco["side"] else ""
    sep = "─" * 29
    body = (
        f"Saison #{season_id:02d} | Max journee : J{current_max}\n"
        f"Type : {config_type} — {_TYPE_DESC.get(config_type, '')}\n"
        f"{sep}\n"
        f"ACTION    : {reco['action']}\n"
        f"PARI      : {side_l}\n"
        f"CONFIANCE : {reco['confidence']} {conf_e}\n"
        f"MISE      : {reco['stake_amount']} ({reco['stake_pct']*100:.1f}% bankroll)\n"
        f"{sep}\n"
        f"Taux OUI  : {stats['global_rate']:.2%} | Std : {stats['std_oui_per_round']:.2f}\n"
        f"Dernier round : {reco['last_round_oui']} OUI | Tendance : {reco['trend']}\n"
        f"3 derniers    : {reco['last_3_rounds']}\n"
        f"{sep}\n"
        f"{top3_block}\n"
        f"{sep}\n"
        f"{reco['reason']}"
    )
    send_ntfy(topic=cfg["topic"], message=body, headers=cfg["headers"])

def notify_type_change(old_type, new_type, final_confidence, final_scores, season_id, current_max):
    body = (
        f"Saison #{season_id:02d} | Max journee : J{current_max}\n"
        f"Ancien type  : {old_type} — {_TYPE_DESC.get(old_type, '?')}\n"
        f"Nouveau type : {new_type} — {_TYPE_DESC.get(new_type, '?')}\n"
        f"Confiance    : {final_confidence}\n"
        f"Scores A/B/C : A={final_scores['A']} | B={final_scores['B']} | C={final_scores['C']}"
    )
    send_ntfy(
        topic=NTFY_TOPIC_GENERAL,
        message=body,
        headers={"Priority": "high", "Title": "CHANGEMENT DE TYPE", "Tags": "warning,rotating_light"},
    )

def notify_j36_archive(arc_filename, final_type, final_confidence, stats, final_scores, season_id):
    body = (
        f"Saison #{season_id:02d} — J{SEASON_TRIGGER_ROUND} atteinte\n"
        f"Type final   : {final_type} | Confiance : {final_confidence}\n"
        f"Taux OUI     : {stats['global_rate']:.2%}\n"
        f"Rounds       : {stats['nb_rounds']}\n"
        f"Scores A/B/C : A={final_scores['A']} | B={final_scores['B']} | C={final_scores['C']}\n"
        f"Archive      : {Path(arc_filename).name}\n"
        f"En attente J1 nouvelle saison..."
    )
    send_ntfy(
        topic=NTFY_TOPIC_GENERAL,
        message=body,
        headers={"Priority": "default", "Title": "ARCHIVE J36 SAUVEGARDEE", "Tags": "floppy_disk,white_check_mark"},
    )

def notify_new_season(old_sid, new_sid, final_type, final_confidence, archive_path):
    body = (
        f"Saison #{old_sid:02d} terminee -> Saison #{new_sid:02d}\n"
        f"Type confirme  : {final_type} | Confiance : {final_confidence}\n"
        f"Archive finale : {archive_path}\n"
        f"Demarrage saison #{new_sid:02d} en cours..."
    )
    send_ntfy(
        topic=NTFY_TOPIC_GENERAL,
        message=body,
        headers={"Priority": "high", "Title": "NOUVELLE SAISON DETECTEE", "Tags": "new,tada"},
    )

def notify_scrape_error(error_msg, season_id, iteration):
    body = f"Saison #{season_id:02d} | Iteration #{iteration}\nErreur : {str(error_msg)[:250]}"
    send_ntfy(
        topic=NTFY_TOPIC_GENERAL,
        message=body,
        headers={"Priority": "default", "Title": "ERREUR SCRAPING", "Tags": "warning"},
    )

print("Module NOTIFICATIONS NTFY charge.")
print(f"  Serveur  : {NTFY_SERVER}")
print(f"  General  : {NTFY_TOPIC_GENERAL}")
print(f"  Type A   : {NTFY_TOPIC_TYPE_A}  [urgent / money,chart_with_upwards_trend]")
print(f"  Type B   : {NTFY_TOPIC_GENERAL} [high   / money,bar_chart]")
print(f"  Type C   : {NTFY_TOPIC_GENERAL} [urgent / fire,money,chart_with_upwards_trend]")

# MODULE SCRAPING + UTILITAIRES SAISON
import asyncio, json, re, time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
import nest_asyncio
nest_asyncio.apply()
from playwright.async_api import Page, async_playwright

def clean_text(v):
    return re.sub(r"\s+", " ", (v or "")).strip()

def parse_score(s):
    m = re.search(r"(\d+)\s*[:\-]\s*(\d+)", clean_text(s))
    if not m: raise ValueError(f"Score introuvable: {s!r}")
    return int(m.group(1)), int(m.group(2))

def derive_gng(h, a):
    return "Oui" if h > 0 and a > 0 else "Non"

def parse_minutes(v):
    v = clean_text(v)
    return re.findall(r"\d+'(?:\+\d+)?", v) if v else []

# ── Utilitaires saison ─────────────────────────────────────────────────────────
def get_matchday_range(payload):
    if not payload or not payload.get("matches"):
        return 0, 0
    days = [m.get("matchday") or 0 for m in payload["matches"]]
    return min(days), max(days)

def load_season_id():
    p = Path(SEASON_ID_FILE)
    try:
        return int(p.read_text(encoding="utf-8").strip()) if p.exists() else 1
    except Exception:
        return 1

def save_season_id(n):
    Path(SEASON_ID_FILE).write_text(str(n), encoding="utf-8")

def get_archive_filename(sid, t, final=False):
    suffix = "_final" if final else ""
    return f"cbet_gng_saison{sid:02d}_type{t}{suffix}.json"

def save_season_archive(payload, sid, t, final=False):
    fname = get_archive_filename(sid, t, final)
    arc = dict(payload)
    arc["season"] = {
        "season_id": sid,
        "detected_type": t,
        "archive_trigger": "fin_via_J1" if final else f"J{SEASON_TRIGGER_ROUND}",
        "archived_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    Path(fname).write_text(json.dumps(arc, ensure_ascii=False, indent=2), encoding="utf-8")
    return fname

# ── Playwright ─────────────────────────────────────────────────────────────────
async def wait_for_results(page, minimum=1, timeout_ms=20000):
    deadline = time.time() + timeout_ms / 1000
    sel = "hg-instant-league-results .result-container"
    while time.time() < deadline:
        if await page.locator(sel).count() >= minimum:
            return
        await asyncio.sleep(0.3)
    raise TimeoutError("Resultats non charges.")

async def click_show_more_until_end(page):
    clicks = 0
    rsel = "hg-instant-league-results .result-container"
    while True:
        btn = page.locator("text=/Afficher plus/i")
        if await btn.count() == 0: break
        before = await page.locator(rsel).count()
        try:
            await btn.first.scroll_into_view_if_needed()
            await btn.first.click(timeout=10000)
        except Exception: break
        clicks += 1
        dl = time.time() + 20
        while time.time() < dl:
            if await page.locator(rsel).count() > before or await btn.count() == 0: break
            await asyncio.sleep(0.4)
        await asyncio.sleep(1.0)
    return clicks

async def extract_competition(page):
    body = clean_text(await page.locator("body").inner_text())
    lines = [clean_text(l) for l in body.splitlines() if clean_text(l)]
    for i, line in enumerate(lines):
        if line.upper() == "RESULTATS" and i > 0:
            prev = clean_text(lines[i-1])
            if prev and prev.upper() not in {"VIRTUEL","PROMOS","FAQ"}:
                return prev
    return "Instant League"

async def extract_rows(page):
    containers = page.locator("hg-instant-league-results .result-container")
    records, seen = [], set()
    for i in range(await containers.count()):
        c = containers.nth(i)
        rlabel = clean_text(await c.locator(".header").inner_text())
        mm = re.search(r"Journ\xE9e\s+(\d+)", rlabel, re.IGNORECASE)
        matchday = int(mm.group(1)) if mm else None
        rtime = clean_text(rlabel.split("-",1)[1]) if "-" in rlabel else ""
        rows = c.locator(".match-results .row")
        for j in range(await rows.count()):
            r = rows.nth(j)
            teams = [clean_text(x) for x in await r.locator(".team span").all_inner_texts() if clean_text(x)]
            if len(teams) < 2: continue
            try:
                stxt = clean_text(await r.locator(".match-score").inner_text())
                hs, aws = parse_score(stxt)
            except Exception: continue
            htxt = clean_text(await r.locator(".halfTime-score").inner_text()).replace("MT:","").strip()
            try: hht, aht = parse_score(htxt) if htxt else (None,None)
            except Exception: hht, aht = None, None
            hgm, agm = [], []
            try: hgm = parse_minutes(await r.locator(".haltTime-goals.home span").inner_text())
            except Exception: pass
            try: agm = parse_minutes(await r.locator(".haltTime-goals.away span").inner_text())
            except Exception: pass
            gng = derive_gng(hs, aws)
            key = f"{matchday}|{teams[0]}|{teams[1]}|{stxt}"
            if key in seen: continue
            seen.add(key)
            records.append({
                "unique_key":key,"round_label":rlabel,"matchday":matchday,
                "round_time":rtime,"home_team":teams[0],"away_team":teams[1],
                "score":stxt,"home_score":hs,"away_score":aws,
                "halftime_score":htxt,"home_halftime_score":hht,"away_halftime_score":aht,
                "home_goal_minutes":hgm,"away_goal_minutes":agm,
                "both_teams_scored":gng=="Oui","gng_result":gng,
            })
    return records

async def scrape():
    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=HEADLESS, args=["--no-sandbox"])
        page = await browser.new_page(viewport={"width":1600,"height":2600})
        page.set_default_timeout(DEFAULT_TIMEOUT_MS)
        await page.goto(URL, wait_until="networkidle", timeout=120000)
        await asyncio.sleep(3)
        await wait_for_results(page)
        competition = await extract_competition(page)
        clicks = await click_show_more_until_end(page)
        await wait_for_results(page, minimum=1)
        records = await extract_rows(page)
        rlabels = [clean_text(x) for x in
                   await page.locator("hg-instant-league-results .result-container .header").all_inner_texts()]
        await browser.close()
    return {
        "source":{"site":"CongoBet","url":URL,"competition":competition,
                  "category":"Instant League","market":"G/NG",
                  "rule":"Oui si les deux equipes marquent, sinon Non."},
        "metadata":{"scraped_at_utc":datetime.now(timezone.utc).isoformat(),
                    "show_more_clicks":clicks,"rounds_count":len(rlabels),
                    "round_labels":rlabels,"records_count":len(records),
                    "deduplication":"matchday|home|away|score"},
        "matches":records,
    }

def save_json(payload, path=None):
    Path(path or OUTPUT_FILE).write_text(json.dumps(payload,ensure_ascii=False,indent=2),encoding="utf-8")

def merge_payloads(old, new):
    if not old: return new, len(new["matches"])
    existing = {m["unique_key"] for m in old.get("matches",[])}
    added = [m for m in new["matches"] if m["unique_key"] not in existing]
    merged = dict(new)
    merged["matches"] = old["matches"] + added
    merged["metadata"]["records_count"] = len(merged["matches"])
    return merged, len(added)

def load_json_if_exists(path=None):
    p = Path(path or OUTPUT_FILE)
    if not p.exists(): return None
    try: return json.loads(p.read_text(encoding="utf-8"))
    except Exception: return None

from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload, MediaIoBaseDownload

def _safe_json_load(path: str, default):
    p = Path(path)
    if not p.exists():
        return default
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return default

def _parse_gdrive_credentials(raw: str) -> Optional[dict]:
    if not raw:
        return None
    raw = raw.strip()
    candidates = [raw]
    try:
        candidates.append(base64.b64decode(raw).decode("utf-8"))
    except Exception:
        pass
    for item in candidates:
        try:
            return json.loads(item)
        except Exception:
            continue
    return None

class GoogleDriveSync:
    def __init__(self, credentials_raw: str, folder_id: str):
        self.folder_id = folder_id
        self.credentials_info = _parse_gdrive_credentials(credentials_raw)
        self.service = None
        self.enabled = bool(self.credentials_info and self.folder_id)
        if not self.enabled:
            logger.warning("Google Drive sync desactive: variables GDRIVE_CREDENTIALS / GDRIVE_FOLDER_ID manquantes.")
            return
        try:
            creds = service_account.Credentials.from_service_account_info(
                self.credentials_info,
                scopes=["https://www.googleapis.com/auth/drive"],
            )
            self.service = build("drive", "v3", credentials=creds, cache_discovery=False)
            logger.info("Google Drive sync activee sur le dossier cible.")
        except Exception as exc:
            self.enabled = False
            logger.exception("Initialisation Google Drive impossible: %s", exc)

    def _find_file_id(self, remote_name: str) -> Optional[str]:
        if not self.enabled:
            return None
        escaped = remote_name.replace("'", "\\'")
        query = f"name = '{escaped}' and '{self.folder_id}' in parents and trashed = false"
        result = self.service.files().list(
            q=query,
            spaces="drive",
            fields="files(id,name,modifiedTime)",
            pageSize=10,
        ).execute()
        files = result.get("files", [])
        return files[0]["id"] if files else None

    def upload_file(self, local_path: str, remote_name: Optional[str] = None) -> Optional[str]:
        if not self.enabled:
            return None
        path = Path(local_path)
        if not path.exists():
            logger.warning("Upload ignore, fichier introuvable: %s", path)
            return None
        remote_name = remote_name or path.name
        media = MediaFileUpload(str(path), resumable=True)
        existing_id = self._find_file_id(remote_name)
        try:
            if existing_id:
                self.service.files().update(fileId=existing_id, media_body=media).execute()
                logger.info("[Drive] Mise a jour OK -> %s", remote_name)
            else:
                metadata = {"name": remote_name, "parents": [self.folder_id]}
                self.service.files().create(body=metadata, media_body=media, fields="id").execute()
                logger.info("[Drive] Upload OK -> %s", remote_name)
            return remote_name
        except Exception as exc:
            logger.exception("[Drive] Upload ECHEC -> %s | %s", remote_name, exc)
            return None

    def download_file(self, remote_name: str, local_path: str) -> bool:
        if not self.enabled:
            return False
        file_id = self._find_file_id(remote_name)
        if not file_id:
            return False
        path = Path(local_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        request = self.service.files().get_media(fileId=file_id)
        with path.open("wb") as fh:
            downloader = MediaIoBaseDownload(fh, request)
            done = False
            while not done:
                _, done = downloader.next_chunk()
        logger.info("[Drive] Download OK -> %s", remote_name)
        return True

DRIVE = GoogleDriveSync(GDRIVE_CREDENTIALS, GDRIVE_FOLDER_ID)

def sync_file_to_drive(path: str) -> Optional[str]:
    return DRIVE.upload_file(path, Path(path).name) if DRIVE.enabled else None

def sync_state_from_drive() -> None:
    if not DRIVE.enabled:
        return
    for p in [OUTPUT_FILE, SEASON_ID_FILE, BOT_STATE_FILE, HISTORY_FILE]:
        try:
            DRIVE.download_file(Path(p).name, p)
        except Exception as exc:
            logger.warning("[Drive] Download ignore -> %s | %s", p, exc)

def load_season_id():
    p = Path(SEASON_ID_FILE)
    try:
        return int(p.read_text(encoding="utf-8").strip()) if p.exists() else 1
    except Exception:
        return 1

def save_season_id(n):
    p = Path(SEASON_ID_FILE)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(str(n), encoding="utf-8")
    sync_file_to_drive(str(p))

def get_archive_filename(sid, t, final=False):
    suffix = "_final" if final else ""
    return str(ARCHIVE_DIR / f"cbet_gng_saison{sid:02d}_type{t}{suffix}.json")

def save_season_archive(payload, sid, t, final=False):
    fname = get_archive_filename(sid, t, final)
    arc = dict(payload)
    arc["season"] = {
        "season_id": sid,
        "detected_type": t,
        "archive_trigger": "fin_via_J1" if final else f"J{SEASON_TRIGGER_ROUND}",
        "archived_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    Path(fname).write_text(json.dumps(arc, ensure_ascii=False, indent=2), encoding="utf-8")
    return fname

def save_json(payload, path=None):
    target = Path(path or OUTPUT_FILE)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    sync_file_to_drive(str(target))

def load_json_if_exists(path=None):
    p = Path(path or OUTPUT_FILE)
    if not p.exists():
        return None
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return None

def load_history():
    data = _safe_json_load(HISTORY_FILE, [])
    return data if isinstance(data, list) else []

def save_history(history):
    p = Path(HISTORY_FILE)
    p.write_text(json.dumps(history, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    sync_file_to_drive(str(p))

def load_bot_state():
    data = _safe_json_load(BOT_STATE_FILE, {})
    return data if isinstance(data, dict) else {}

def save_bot_state(state):
    p = Path(BOT_STATE_FILE)
    p.write_text(json.dumps(state, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    sync_file_to_drive(str(p))

def save_to_drive(local_path):
    return sync_file_to_drive(local_path)

print("Module SCRAPING + UTILITAIRES SAISON charge.")

# 🔍 MODULE DE DÉTECTION AUTOMATIQUE (Type A / B / C)
import statistics
from typing import Dict, List, Tuple


def compute_round_stats(matches):
    """Calcule les statistiques globales et par round."""
    rounds = {}
    for m in matches:
        round_label = m.get("round_label", "")
        try:
            jour = int(round_label.split(" ")[1]) if "Journée" in round_label else m.get("matchday", 0)
        except Exception:
            jour = m.get("matchday", 0)
        if jour not in rounds:
            rounds[jour] = {"oui": 0, "total": 0}
        rounds[jour]["total"] += 1
        if m.get("both_teams_scored", False):
            rounds[jour]["oui"] += 1

    sorted_rounds = sorted(rounds.items())
    round_oui_counts = [r[1]["oui"] for r in sorted_rounds]
    round_labels = [r[0] for r in sorted_rounds]

    total_matches = len(matches)
    total_oui = sum(round_oui_counts)
    global_rate = total_oui / total_matches if total_matches else 0
    mean_oui = statistics.mean(round_oui_counts) if round_oui_counts else 0
    std_oui = statistics.stdev(round_oui_counts) if len(round_oui_counts) > 1 else 0

    extreme_low_rounds = [c for c in round_oui_counts if c <= LOW_ROUND_THRESHOLD]
    extreme_high_rounds = [c for c in round_oui_counts if c >= HIGH_ROUND_THRESHOLD]

    cumulative_oui = 0
    cumulative_total = 0
    cumulative_rates = []
    cumulative_by_palier = {}
    for i, oui in enumerate(round_oui_counts, 1):
        cumulative_oui += oui
        cumulative_total += 10
        rate = cumulative_oui / cumulative_total
        cumulative_rates.append(rate)
        for palier in CONFIRMATION_PALIERS:
            if i == palier:
                cumulative_by_palier[palier] = rate

    # Stats par équipe
    team_stats = {}
    for m in matches:
        for team in [m.get("home_team", ""), m.get("away_team", "")]:
            if not team:
                continue
            if team not in team_stats:
                team_stats[team] = {"oui": 0, "total": 0}
            team_stats[team]["total"] += 1
            if m.get("both_teams_scored", False):
                team_stats[team]["oui"] += 1

    teams_high_rate = sum(1 for t, s in team_stats.items()
                          if s["total"] > 0 and s["oui"] / s["total"] > 0.70)
    teams_very_high_rate = sum(1 for t, s in team_stats.items()
                               if s["total"] > 0 and s["oui"] / s["total"] > 0.80)

    return {
        "round_oui_counts": round_oui_counts,
        "round_labels": round_labels,
        "total_matches": total_matches,
        "total_oui": total_oui,
        "global_rate": global_rate,
        "mean_oui_per_round": mean_oui,
        "std_oui_per_round": std_oui,
        "min_oui": min(round_oui_counts) if round_oui_counts else 0,
        "max_oui": max(round_oui_counts) if round_oui_counts else 0,
        "extreme_low_rounds": extreme_low_rounds,
        "extreme_high_rounds": extreme_high_rounds,
        "cumulative_rates": cumulative_rates,
        "cumulative_by_palier": cumulative_by_palier,
        "nb_rounds": len(round_oui_counts),
        "teams_high_rate": teams_high_rate,
        "teams_very_high_rate": teams_very_high_rate,
        "total_teams": len(team_stats),
    }


def classify_with_6_criteria(stats, palier_rounds=None):
    """Classification A/B/C basée sur 6 critères pondérés."""
    if palier_rounds and palier_rounds in stats["cumulative_by_palier"]:
        early_rate = stats["cumulative_by_palier"][palier_rounds]
    else:
        early_rate = stats["cumulative_rates"][4] if len(stats["cumulative_rates"]) >= 5 else stats["global_rate"]

    global_rate = stats["global_rate"]
    std_oui = stats["std_oui_per_round"]
    nb_extreme_low = len(stats["extreme_low_rounds"])
    nb_extreme_high = len(stats["extreme_high_rounds"])
    pct_teams_high = stats["teams_high_rate"] / stats["total_teams"] if stats["total_teams"] > 0 else 0
    has_teams_very_high = stats["teams_very_high_rate"] > 0

    score_A, score_B, score_C = 0, 0, 0

    # Critère 1 — Taux précoce (poids fort)
    if early_rate < THRESHOLD_TYPE_A_B:   score_A += 4
    elif early_rate < THRESHOLD_TYPE_B_C: score_B += 3
    else:                                 score_C += 5

    # Critère 2 — Taux global
    if global_rate < 0.53:                score_A += 3
    elif global_rate < 0.58:              score_B += 2
    else:                                 score_C += 4

    # Critère 3 — Écart-type
    if std_oui < 1.4:                     score_A += 2
    elif std_oui < 1.7:                   score_B += 2
    else:                                 score_C += 3

    # Critère 4 — Rounds très bas
    if nb_extreme_low == 0:               score_A += 2
    else:
        score_B += 1
        if nb_extreme_low >= 2:
            score_C += 1

    # Critère 5 — Rounds très hauts
    if nb_extreme_high == 0:              score_A += 2
    elif nb_extreme_high <= 3:            score_B += 3
    else:                                 score_C += 4

    # Critère 6 — Distribution des équipes
    if pct_teams_high < 0.2:              score_A += 2
    elif pct_teams_high < 0.4:            score_B += 2
    else:                                 score_C += 3
    if has_teams_very_high:               score_C += 2

    scores = {"A": score_A, "B": score_B, "C": score_C}
    config_type = max(scores, key=scores.get)
    max_score = max(scores.values())
    second_score = sorted(scores.values())[-2]
    margin = max_score - second_score
    if margin >= 4:   confidence = "TRÈS HAUTE"
    elif margin >= 2: confidence = "HAUTE"
    else:             confidence = "MOYENNE"

    return config_type, confidence, scores


def analyze_by_confirmation_paliers(stats):
    """Évolution de la classification round par round."""
    results = []
    previous_type = None
    type_stability = 0

    for i, rate in enumerate(stats["cumulative_rates"], 1):
        fake = dict(stats)
        fake["cumulative_rates"] = stats["cumulative_rates"][:i]
        fake["round_oui_counts"] = stats["round_oui_counts"][:i]
        fake["nb_rounds"] = i
        partial_oui = sum(stats["round_oui_counts"][:i])
        fake["global_rate"] = partial_oui / (i * 10)
        fake["total_matches"] = i * 10
        fake["total_oui"] = partial_oui
        fake["std_oui_per_round"] = (statistics.stdev(stats["round_oui_counts"][:i])
                                     if i > 1 else 0)
        fake["extreme_low_rounds"] = [c for c in stats["round_oui_counts"][:i] if c <= LOW_ROUND_THRESHOLD]
        fake["extreme_high_rounds"] = [c for c in stats["round_oui_counts"][:i] if c >= HIGH_ROUND_THRESHOLD]

        config_type, confidence, scores = classify_with_6_criteria(
            fake, palier_rounds=i if i in CONFIRMATION_PALIERS else None)

        is_change = previous_type is not None and previous_type != config_type
        if is_change:
            type_stability = 0
        else:
            type_stability += 1

        results.append({
            "round": i,
            "cumul_rate": rate,
            "type": config_type,
            "confidence": confidence,
            "is_change": is_change,
            "stability": type_stability,
            "scores": scores,
        })
        previous_type = config_type
    return results


def print_palier_table(results):
    """Affiche un tableau condensé de l'évolution par paliers."""
    print("\n┌────────┬─────────────┬────────┬──────────────┬────────────┐")
    print("│ Round  │ Taux cumulé │  Type  │  Confiance   │ Stabilité  │")
    print("├────────┼─────────────┼────────┼──────────────┼────────────┤")
    for r in results:
        marker = " 🎯" if r["round"] in CONFIRMATION_PALIERS else "  "
        change = " ⚡" if r["is_change"] else "  "
        type_disp = {"A": "🔵 A", "B": "🟡 B", "C": "🔴 C"}[r["type"]]
        conf_disp = {"TRÈS HAUTE": "Très Haute ", "HAUTE": "   Haute   ", "MOYENNE": "  Moyenne  "}[r["confidence"]]
        print(f"│  {r['round']:>3}   │   {r['cumul_rate']:.2%}   │  {type_disp}  │ {conf_disp}  │   {r['stability']:>2}{change}{marker}  │")
    print("└────────┴─────────────┴────────┴──────────────┴────────────┘")


print("✅ Module DÉTECTION chargé.")

# 💰 MODULE DE RECOMMANDATION DE MISE (round par round)


def trend_label(round_counts, mean_oui):
    if len(round_counts) < 5:
        return "➡️ INSUFFISANT"
    last_5_avg = sum(round_counts[-5:]) / 5
    if last_5_avg > mean_oui + 0.3:
        return "📈 HAUSSE"
    if last_5_avg < mean_oui - 0.3:
        return "📉 BAISSE"
    return "➡️ STABLE"


def get_stake_pct(config_type):
    return {"A": STAKE_PCT_TYPE_A, "B": STAKE_PCT_TYPE_B, "C": STAKE_PCT_TYPE_C}.get(config_type, STAKE_PCT_TYPE_A)


def recommend_next_bet(config_type, stats):
    """
    Retourne une recommandation de mise pour le prochain round
    en fonction du type détecté et du dernier round observé.
    """
    round_counts = stats["round_oui_counts"]
    if not round_counts:
        return {
            "action": "ATTENDRE",
            "side": None,
            "confidence": "FAIBLE",
            "stake_pct": 0,
            "stake_amount": 0,
            "reason": "Pas encore de données.",
        }

    last_round = round_counts[-1]
    last_3 = round_counts[-3:] if len(round_counts) >= 3 else round_counts
    trend = trend_label(round_counts, stats["mean_oui_per_round"])
    stake_pct = get_stake_pct(config_type)
    stake_amount = round(BANKROLL * stake_pct, 2)

    action, side, confidence, reason = "ATTENDRE", None, "MOYENNE", ""

    # ----- TYPE A : Stable bas -----
    if config_type == "A":
        if last_round <= LOW_ROUND_THRESHOLD:
            action, side, confidence = "MISER", "OUI", "HAUTE"
            reason = f"Round bas ({last_round} Oui) → rebond attendu vers la moyenne (~5)."
        elif last_round >= HIGH_ROUND_THRESHOLD - 1:
            action, side, confidence = "MISER", "NON", "HAUTE"
            reason = f"Round très haut ({last_round} Oui) → surchauffe attendue → retour à la baisse."
        else:
            action, side, confidence = "ATTENDRE", None, "FAIBLE"
            reason = f"Round neutre ({last_round} Oui) → pas de signal extrême, attendre."

    # ----- TYPE B : Cyclique haut -----
    elif config_type == "B":
        consec_high = sum(1 for x in last_3 if x >= 6)
        if last_round <= LOW_ROUND_THRESHOLD:
            action, side, confidence = "MISER FORT", "OUI", "TRÈS HAUTE"
            reason = f"Round bas ({last_round} Oui) → rebond cyclique très probable."
        elif consec_high >= 2:
            action, side, confidence = "MISER", "OUI", "HAUTE"
            reason = f"Série haute en cours ({last_3}) → continuer dans le sens."
        elif last_round >= HIGH_ROUND_THRESHOLD:
            action, side, confidence = "MISER LÉGER", "OUI", "MOYENNE"
            reason = f"Round très haut ({last_round}) → risque de redescente, mise réduite."
        else:
            action, side, confidence = "MISER", "OUI", "MOYENNE"
            reason = f"Type B → biais par défaut sur OUI."

    # ----- TYPE C : Explosif -----
    else:
        if last_round <= LOW_ROUND_THRESHOLD:
            action, side, confidence = "MISER TRÈS FORT", "OUI", "TRÈS HAUTE"
            reason = f"Round bas ({last_round} Oui) en Type C → rebond explosif quasi certain."
        elif last_round >= HIGH_ROUND_THRESHOLD:
            action, side, confidence = "MISER", "OUI", "HAUTE"
            reason = f"Round très haut ({last_round}) → normal en Type C, continuer."
        else:
            action, side, confidence = "MISER", "OUI", "HAUTE"
            reason = f"Type C → règle d'or = OUI systématique."

    # Ajustement de la mise en cas de mise forte
    if action == "MISER FORT":
        stake_amount = round(stake_amount * 1.5, 2)
    elif action == "MISER TRÈS FORT":
        stake_amount = round(stake_amount * 2.0, 2)
    elif action == "MISER LÉGER":
        stake_amount = round(stake_amount * 0.5, 2)

    return {
        "action": action,
        "side": side,
        "confidence": confidence,
        "stake_pct": stake_pct,
        "stake_amount": stake_amount,
        "last_round_oui": last_round,
        "last_3_rounds": last_3,
        "trend": trend,
        "reason": reason,
    }


def print_recommendation(reco, config_type, stats, next_round_number):
    side_color = {"OUI": "✅ OUI", "NON": "❌ NON", None: "—"}.get(reco["side"], "—")
    confidence_emoji = {
        "TRÈS HAUTE": "🔥🔥🔥",
        "HAUTE": "🔥🔥",
        "MOYENNE": "🔥",
        "FAIBLE": "💤",
    }.get(reco["confidence"], "")

    print("\n╔══════════════════════════════════════════════════════════════════╗")
    print(f"║           🎰 RECOMMANDATION POUR LE PROCHAIN ROUND               ║")
    print("╠══════════════════════════════════════════════════════════════════╣")
    print(f"║  Type détecté          : {config_type}                                       ║")
    print(f"║  Prochain round        : Journée {next_round_number}                              ║")
    print(f"║  Dernier round (Oui)   : {reco['last_round_oui']}                                       ║")
    print(f"║  3 derniers rounds     : {str(reco['last_3_rounds']):<30}            ║")
    print(f"║  Tendance              : {reco['trend']:<30}            ║")
    print("╠══════════════════════════════════════════════════════════════════╣")
    print(f"║  👉 ACTION             : {reco['action']:<30}            ║")
    print(f"║  👉 PARI               : {side_color:<30}            ║")
    print(f"║  👉 CONFIANCE          : {reco['confidence']} {confidence_emoji}".ljust(67) + "║")
    print(f"║  👉 MISE RECOMMANDÉE   : {reco['stake_amount']} ({reco['stake_pct']*100:.1f}% bankroll)".ljust(67) + "║")
    print("╠══════════════════════════════════════════════════════════════════╣")
    print(f"║  💡 {reco['reason'][:60]:<60} ║")
    print("╚══════════════════════════════════════════════════════════════════╝")


print("✅ Module RECOMMANDATION chargé.")

# BOUCLE CONTINUE DU BOT v2.3 — GitHub/Render/Railway compatible
STOP_REQUESTED = False

def _request_stop(signum, frame):
    global STOP_REQUESTED
    STOP_REQUESTED = True
    logger.warning("Signal recu (%s), arret propre demande...", signum)

for _sig in (signal.SIGINT, signal.SIGTERM):
    try:
        signal.signal(_sig, _request_stop)
    except Exception:
        pass

async def sleep_interruptible(seconds: int):
    remaining = max(0, int(seconds))
    while remaining > 0 and not STOP_REQUESTED:
        await asyncio.sleep(1)
        remaining -= 1
    fractional = float(seconds) - int(seconds)
    if fractional > 0 and not STOP_REQUESTED:
        await asyncio.sleep(fractional)

async def run_bot_loop():
    restored_state = load_bot_state()
    history = load_history()

    iteration = int(restored_state.get("iteration", 0))
    last_known_rounds = int(restored_state.get("last_known_rounds", 0))
    last_type = restored_state.get("last_type")
    last_notif_key = restored_state.get("last_notif_key")

    season_id = int(restored_state.get("season_id", load_season_id()))
    season_trigger_saved = bool(restored_state.get("season_trigger_saved", False))
    waiting_new_season = bool(restored_state.get("waiting_new_season", False))
    prev_max_matchday = int(restored_state.get("prev_max_matchday", 0))

    def persist_runtime_state():
        save_bot_state({
            "iteration": iteration,
            "last_known_rounds": last_known_rounds,
            "last_type": last_type,
            "last_notif_key": last_notif_key,
            "season_id": season_id,
            "season_trigger_saved": season_trigger_saved,
            "waiting_new_season": waiting_new_season,
            "prev_max_matchday": prev_max_matchday,
            "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        })

    print("=" * 70)
    print("BOT CONGOBET G/NG v2.3 — Deploy continu + Drive API + Notifications ntfy")
    print("=" * 70)
    print(f"  Saison courante    : #{season_id:02d}")
    print(f"  Intervalle normal  : {POLL_INTERVAL_SECONDS}s")
    print(f"  Intervalle attente : {WAIT_INTERVAL_SECONDS}s")
    print(f"  Declencheur J36    : Journee {SEASON_TRIGGER_ROUND}")
    print(f"  ntfy general       : {NTFY_TOPIC_GENERAL}")
    print(f"  ntfy Type A        : {NTFY_TOPIC_TYPE_A}")
    print("=" * 70)

    current_payload = load_json_if_exists(OUTPUT_FILE)
    if current_payload:
        last_known_rounds = max(last_known_rounds, current_payload.get("metadata", {}).get("rounds_count", 0))
        _, payload_max = get_matchday_range(current_payload)
        prev_max_matchday = max(prev_max_matchday, payload_max)
        print(f"\nEtat precedent restaure : {last_known_rounds} rounds | J{prev_max_matchday} max")
        if prev_max_matchday >= SEASON_TRIGGER_ROUND and not season_trigger_saved:
            stats_chk = compute_round_stats(current_payload["matches"])
            if stats_chk["nb_rounds"] >= MIN_ROUNDS_FOR_DETECTION:
                t_chk, _, _ = classify_with_6_criteria(stats_chk)
                arc_chk = get_archive_filename(season_id, t_chk, final=False)
                if Path(arc_chk).exists():
                    season_trigger_saved = True
                    waiting_new_season = True
                    print(f"  Archive J{SEASON_TRIGGER_ROUND} retrouvee : {Path(arc_chk).name}")

    notify_bot_start(season_id)
    persist_runtime_state()
    print()

    while not STOP_REQUESTED:
        iteration += 1
        if MAX_ITERATIONS is not None and iteration > MAX_ITERATIONS:
            print(f"\nLimite {MAX_ITERATIONS} iterations atteinte. Arret.")
            break

        ts = datetime.now().strftime("%H:%M:%S")
        interval = WAIT_INTERVAL_SECONDS if waiting_new_season else POLL_INTERVAL_SECONDS

        if waiting_new_season:
            print(
                f"[{ts}] Saison #{season_id:02d} | J{prev_max_matchday} | "
                f"Attente J1 nouvelle saison (debut saison #{season_id + 1:02d})... (verif dans {interval}s)"
            )
        else:
            print(f"\n{'=' * 70}")
            print(f"ITERATION #{iteration}  {ts}  |  Saison #{season_id:02d}")
            print(f"{'=' * 70}")
            print("  Scraping en cours...")

        try:
            new_payload = await scrape()
        except Exception as exc:
            print(f"  Erreur scraping : {exc}")
            notify_scrape_error(exc, season_id, iteration)
            persist_runtime_state()
            await sleep_interruptible(interval)
            continue

        new_min, new_max = get_matchday_range(new_payload)

        if new_min == 1 and waiting_new_season:
            old_sid = season_id
            confirmed_type = last_type or "?"
            confirmed_confidence = "N/A"
            final_archive_path = "—"

            if current_payload and current_payload.get("matches"):
                old_stats = compute_round_stats(current_payload["matches"])
                if old_stats["nb_rounds"] >= MIN_ROUNDS_FOR_DETECTION:
                    confirmed_type, confirmed_confidence, _ = classify_with_6_criteria(old_stats)
                    final_archive_path = save_season_archive(current_payload, old_sid, confirmed_type, final=True)
                    save_to_drive(final_archive_path)

            season_id += 1
            save_season_id(season_id)
            print(f"\n{'*' * 70}")
            print(f"  J1 DETECTEE — Debut saison #{season_id:02d}")
            print(f"{'*' * 70}")
            notify_new_season(
                old_sid,
                season_id,
                confirmed_type,
                confirmed_confidence,
                Path(final_archive_path).name if final_archive_path != "—" else "—",
            )

            current_payload = None
            prev_max_matchday = 0
            last_known_rounds = 0
            last_type = None
            last_notif_key = None
            season_trigger_saved = False
            waiting_new_season = False
            persist_runtime_state()

        merged_payload, new_count = merge_payloads(current_payload, new_payload)
        save_json(merged_payload, OUTPUT_FILE)
        current_payload = merged_payload

        _, current_max = get_matchday_range(current_payload)
        rounds_now = merged_payload["metadata"]["rounds_count"]
        records_now = merged_payload["metadata"]["records_count"]

        if not waiting_new_season:
            print(f"  JSON : {records_now} matches | {rounds_now} rounds | J{current_max} max")
            print(f"  +{new_count} nouveau(x) match(es)" if new_count > 0 else "  Aucun nouveau match ce cycle")

        stats = compute_round_stats(merged_payload["matches"])
        if stats["nb_rounds"] < MIN_ROUNDS_FOR_DETECTION:
            if not waiting_new_season:
                print(f"  Rounds insuffisants ({stats['nb_rounds']}/{MIN_ROUNDS_FOR_DETECTION})")
            prev_max_matchday = current_max
            persist_runtime_state()
            await sleep_interruptible(interval)
            continue

        palier_results = analyze_by_confirmation_paliers(stats)
        final_type, final_confidence, final_scores = classify_with_6_criteria(stats)

        if current_max >= SEASON_TRIGGER_ROUND and not season_trigger_saved:
            arc = save_season_archive(current_payload, season_id, final_type, final=False)
            save_to_drive(arc)
            season_trigger_saved = True
            waiting_new_season = True
            print(f"\n{'*' * 70}")
            print(f"  JOURNEE {SEASON_TRIGGER_ROUND} ATTEINTE — SAUVEGARDE AUTOMATIQUE")
            print(f"{'*' * 70}")
            print(f"  Fichier archive  : {Path(arc).name}")
            print(f"  Type detecte     : {final_type}  (confiance : {final_confidence})")
            print(f"  Taux OUI global  : {stats['global_rate']:.2%}")
            print(f"  Rounds analyses  : {stats['nb_rounds']}")
            print(f"  Scores A/B/C     : A={final_scores['A']} | B={final_scores['B']} | C={final_scores['C']}")
            print(f"{'*' * 70}")
            print(f"\n  MODE ATTENTE NOUVELLE SAISON active.")
            print(f"  Verification toutes les {WAIT_INTERVAL_SECONDS}s — en attente J1 (debut saison #{season_id + 1:02d})\n")

            notify_j36_archive(arc, final_type, final_confidence, stats, final_scores, season_id)
            prev_max_matchday = current_max
            last_type = final_type
            persist_runtime_state()
            await sleep_interruptible(WAIT_INTERVAL_SECONDS)
            continue

        if not waiting_new_season:
            if rounds_now > last_known_rounds:
                print(f"\nEVOLUTION DE LA CLASSIFICATION :")
                print_palier_table(palier_results)

            if last_type is not None and last_type != final_type:
                print(f"\n  CHANGEMENT DE TYPE : {last_type} -> {final_type}")
                notify_type_change(last_type, final_type, final_confidence, final_scores, season_id, current_max)

            reco = recommend_next_bet(final_type, stats)
            print(f"\nCLASSIFICATION ACTUELLE :")
            print(f"  Type           : {final_type}  (confiance : {final_confidence})")
            print(f"  Scores A/B/C   : A={final_scores['A']} | B={final_scores['B']} | C={final_scores['C']}")
            print(f"  Saison         : #{season_id:02d} | Rounds : {stats['nb_rounds']}")
            print(f"  Taux OUI       : {stats['global_rate']:.2%}  | Ecart-type : {stats['std_oui_per_round']:.2f}")
            print_recommendation(reco, final_type, stats, stats["nb_rounds"] + 1)

            notif_key = f"{final_type}|{reco['action']}|{reco['side']}|{rounds_now}"
            if rounds_now > last_known_rounds and reco["action"] != "ATTENDRE" and notif_key != last_notif_key:
                notify_opportunity(final_type, reco, stats, merged_payload["matches"], season_id, current_max)
                last_notif_key = notif_key

            history.append({
                "iteration": iteration,
                "timestamp": ts,
                "season_id": season_id,
                "rounds_count": rounds_now,
                "max_matchday": current_max,
                "type": final_type,
                "confidence": final_confidence,
                "recommendation": reco,
            })
            save_history(history)
            last_known_rounds = rounds_now
            last_type = final_type

        prev_max_matchday = current_max
        persist_runtime_state()
        print(f"\n  Pause {interval}s...")
        await sleep_interruptible(interval)

    save_history(history)
    persist_runtime_state()
    print("\nHistorique sauvegarde : bot_history.json")
    return history

async def main():
    sync_state_from_drive()
    await run_bot_loop()

if __name__ == "__main__":
    asyncio.run(main())
