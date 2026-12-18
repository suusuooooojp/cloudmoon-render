"""Server-backed Current Activity & Real-Time Analytics for School Hub.

Tracks real-time concurrent users (同時接続数 / 同接) and access counts
(アクセス回数) across all School Hub services, with high-speed cross-deployment
synchronization and external persistence via activity_persistence_proxy.py.
"""
from __future__ import annotations

import asyncio
import hashlib
import ipaddress
import json
import time
import uuid
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import lru_cache
from threading import Lock, RLock
from typing import Callable, Dict, Iterable, List, Optional
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse

router = APIRouter(prefix="/activity", tags=["current-activity"])
HEARTBEAT_TTL = 90.0
LEAVING_GRACE_TTL = 12.0
MAX_SESSIONS = 2000
MAX_EVENTS = 100000
TIMELINE_BUCKETS = 60
TIMELINE_MINUTES = 1
HOURLY_MINUTES = 30
HOURLY_BUCKETS = 48
MONTHLY_HOURS = 6
MONTHLY_BUCKETS = 120
JST = ZoneInfo("Asia/Tokyo")
ACCESS_SOURCES = frozenset({"home", "visit", "open"})
# Cutoff timestamp prior to which legacy middleware created synthetic s-... sessions on subresources
_LEGACY_SUBRESOURCE_CUTOFF = 1792729600
# Real 18-char browser sessions during the 1793338000..1793343000 subresource window
_REAL_18CHAR_SESSIONS = frozenset({
    "s-ad89d3d68d8e9a07",
    "s-62e53be0b01dde06",
    "s-85afc8727371b040",
    "s-d00ec44cbbb64385",
})
# Automatically remove peers and services from rankings if nobody visits for 5 days
RANKING_INACTIVE_DAYS = 5
RANKING_INACTIVE_TTL = RANKING_INACTIVE_DAYS * 86400.0

_CANONICAL_SERVICES = frozenset({
    "School Hub",
    "マインクラフト(日本語版)",
    "YouTube",
    "わかめ\u3000ぷらす",
    "太鼓の達人(pc推奨)",
    "Interstellar",
    "Utopia",
    "Kazwire",
    "X",
    "Instagram",
    "CloudMoon",
    "Florr.io",
    "Diep.io",
    "Bloxd.io(安定)",
    "TikTok",
    "Twitch(安定)",
    "Spotify",
    "LINE",
    "Unblocked Games",
    "トランプ (大富豪・ポーカー)",
    "トランプ (大富豪・ババ抜き)",
})

# Statistics Reset Epoch: all statistics before this timestamp are cleanly purged
_STATS_RESET_EPOCH = 1793344000.0
_SEED_CUTOFF_TS = 1793344000.0
_SEED_SERVICE_TOTALS: Dict[str, int] = {}
_SEED_SERVICE_LAST_TS: Dict[str, float] = {}


@dataclass
class Event:
    id: str
    session: str
    service: str
    path: str
    state: str
    source: str
    ts: float
    origin: str = ""


_LOCK = RLock()
_SESSIONS: Dict[str, dict] = {}
_CLOSED_SESSIONS: Dict[str, float] = {}
_EVENTS: List[Event] = []
_EVENT_IDS: set[str] = set()
# bucket_ts (5-min aligned epoch seconds) -> max concurrent users observed in that bucket
_CCU_SAMPLES: Dict[int, int] = {}
# bucket_ts (1-hour aligned epoch seconds) -> max concurrent users observed in that hour
_CCU_HOURLY_SAMPLES: Dict[int, int] = {}
_PEAK_CCU: int = 0
# (session, service) -> last navigation access event timestamp for debouncing
_LAST_NAV_ACCESS: Dict[tuple[str, str], float] = {}
# (session, service) -> last communication event timestamp for active usage counting
_LAST_COMM_EVENT: Dict[tuple[str, str], float] = {}
# Cumulative service totals and last active timestamps across all deployments
_SERVICE_TOTALS: Dict[str, int] = dict(_SEED_SERVICE_TOTALS)
_SERVICE_TOTALS_FLOOR: Dict[str, int] = dict(_SEED_SERVICE_TOTALS)
_SERVICE_LAST_TS: Dict[str, float] = dict(_SEED_SERVICE_LAST_TS)
_PEER_TOTALS: Dict[str, int] = {}
_PEER_TOTALS_FLOOR: Dict[str, int] = {}
_POST_SEED_EVENTS_BY_SVC: Dict[str, set[str]] = {}
_STATE_VERSION: int = 0
_LAST_CCU_HOOK_TS: float = 0.0
_LAST_CCU_HOOK_BUCKET: int = 0
_LAST_CCU_HOOK_VAL: int = 0
_PERSISTED_TOTAL_PV: int = 0
_VISITOR_SESSIONS: set[str] = set()
_DAILY_VISITOR_SESSIONS: Dict[str, set[str]] = {}
_DAILY_VISITORS_FLOOR: Dict[str, int] = {}
_PERSISTED_TOTAL_VISITORS: int = 0
_VISITOR_STATE_DIRTY: bool = False

_CCU_SAMPLE_HOOK: Optional[Callable[[int, int, dict], None]] = None
_STORAGE_STATUS_HOOK: Optional[Callable[[], dict]] = None
_PEER_SYNC_HOOK: Optional[Callable[[dict], dict]] = None
_SESSION_TOUCH_HOOK: Optional[Callable[..., None]] = None
_REGISTER_ORIGIN_HOOK: Optional[Callable[[str], None]] = None


def _now() -> float:
    return time.time()


def _is_real_browser_tab_id(tab_id: object) -> bool:
    """Return True for genuine browser tab IDs (t-...), excluding OpenChat fallback tabs (t-oc-...)."""
    return isinstance(tab_id, str) and tab_id.startswith("t-") and not tab_id.startswith("t-oc-")


def _is_session_actively_present_locked(sdata: dict, current: float) -> bool:
    """Return True if the session represents an actively connected user (not leaving/closed)."""
    if not isinstance(sdata, dict):
        return False
    st = str(sdata.get("state") or "active")
    if st in ("leaving", "closed"):
        return False
    return float(sdata.get("ts") or 0.0) >= (current - HEARTBEAT_TTL)


def get_live_ccu(now: float | None = None) -> int:
    """Return the exact deduplicated count of currently active users."""
    with _LOCK:
        current = _now() if now is None else now
        _prune(current)
        return sum(1 for item in _SESSIONS.values() if _is_session_actively_present_locked(item, current))


def _get_live_chat_ccu() -> int:
    """Deprecated circular helper retained for compatibility; canonical CCU lives in _SESSIONS."""
    return 0


def _get_live_openchat_service_ccu(now_ts: float | None = None) -> Counter:
    """Retained for compatibility; OpenChat clients now sync directly into _SESSIONS without double-counting."""
    return Counter()


def _get_openchat_message_service_counts() -> tuple[Counter, Dict[str, float]]:
    """Count deduplicated service visits (30-min window per user+service) from OpenChat message history."""
    counts: Counter = Counter()
    last_ts: Dict[str, float] = {}
    try:
        import sys
        openchat = sys.modules.get("openchat_proxy")
        if not openchat:
            return counts, last_ts
        messages = getattr(openchat, "_MESSAGES", []) or []
        last_by_user_svc: Dict[tuple[str, str], float] = {}
        for m in sorted(
            (x for x in messages if isinstance(x, dict)),
            key=lambda x: float(x.get("ts") or 0.0),
        ):
            m_ts = float(m.get("ts") or 0.0)
            if m_ts < _STATS_RESET_EPOCH:
                continue
            raw_s = str(m.get("service") or "").strip()
            if not raw_s or raw_s == "System":
                continue
            norm_s = _normalize_service_name(raw_s)
            u_key = str(m.get("clientId") or m.get("senderId") or "").strip()
            if not u_key or u_key == "SYS":
                continue
            prev_ts = last_by_user_svc.get((u_key, norm_s))
            if prev_ts is not None and (m_ts - prev_ts) < 1800.0:
                continue
            last_by_user_svc[(u_key, norm_s)] = m_ts
            counts[norm_s] += 1
            if m_ts > last_ts.get(norm_s, 0.0):
                last_ts[norm_s] = m_ts
    except Exception:
        pass
    return counts, last_ts


def extract_client_fp(request: Optional[Request]) -> str:
    """Compute a deterministic per-browser fingerprint from normalized client IP + User-Agent."""
    if request is None:
        return ""
    raw_ip = ""
    try:
        headers = request.headers or {}
        for h_name in ("cf-connecting-ip", "true-client-ip", "x-forwarded-for", "x-real-ip"):
            val = headers.get(h_name, "")
            if val:
                first = val.split(",")[0].strip()
                if first:
                    raw_ip = first
                    break
        if not raw_ip and request.client and request.client.host:
            raw_ip = str(request.client.host).strip()
    except Exception:
        pass
    norm_ip = raw_ip or "127.0.0.1"
    try:
        addr = ipaddress.ip_address(norm_ip)
        if addr.version == 6:
            if addr.ipv4_mapped:
                norm_ip = str(addr.ipv4_mapped)
            else:
                norm_ip = str(ipaddress.IPv6Network((addr, 64), strict=False).network_address)
        else:
            norm_ip = str(addr)
    except Exception:
        norm_ip = norm_ip.lower()
    ua = ""
    try:
        ua = (request.headers.get("user-agent") or "").strip()[:180]
    except Exception:
        pass
    digest = hashlib.sha256(f"{norm_ip}|{ua}|sh-fp-v2".encode("utf-8")).hexdigest()[:16]
    return f"s-{digest}"


@lru_cache(maxsize=2048)
def _detect_service_from_path(path: str) -> str:
    p = (path or "/").strip().lower()
    if not p or p == "/":
        return "School Hub"
    if p.startswith("/minecraft") or p.startswith("/eagler"):
        return "マインクラフト(日本語版)"
    if p.startswith("/youtube"):
        return "YouTube"
    if p.startswith("/tiktok"):
        return "TikTok"
    if (
        p.startswith("/cloudmoon")
        or p.startswith("/run-site")
        or p.startswith("/data/")
        or p.startswith("/game/")
        or p.startswith("/list/")
        or p.startswith("/h5/")
        or p == "/ja"
        or p.startswith("/ja/")
    ):
        return "CloudMoon"
    if p.startswith("/trump"):
        return "トランプ (大富豪・ポーカー)"
    if p.startswith("/spotify"):
        return "Spotify"
    if p.startswith("/florr"):
        return "Florr.io"
    if p.startswith("/taiko") or p.startswith("/songs/") or p.startswith("/src/"):
        return "太鼓の達人(pc推奨)"
    if p == "/x" or p.startswith("/x/") or p.startswith("/twitter"):
        return "X"
    if p.startswith("/instagram"):
        return "Instagram"
    if p == "/line" or p.startswith("/line/") or p == "/line-v2" or p.startswith("/line-v2/"):
        return "LINE"
    if (
        p.startswith("/wakame")
        or p.startswith("/watch")
        or p.startswith("/search")
        or p.startswith("/channel")
        or p.startswith("/hashtag")
        or p.startswith("/playlist")
    ):
        return "わかめ\u3000ぷらす"
    if p.startswith("/twitch"):
        return "Twitch(安定)"
    if (
        p.startswith("/play")
        or p.startswith("/bloxd")
        or p.startswith("/proxy_subdomain/bloxd")
        or p.startswith("/index/")
    ):
        return "Bloxd.io(安定)"
    if (
        p == "/interstellar"
        or p.startswith("/interstellar/")
        or p in ("/a", "/b", "/c", "/d")
        or p.startswith(("/a/", "/b/", "/c/", "/d/"))
    ):
        return "Interstellar"
    if p == "/utopia" or p.startswith("/utopia/") or p == "/service" or p.startswith("/service/") or p == "/gams" or p.startswith("/gams/"):
        return "Utopia"
    if p == "/kazwire" or p.startswith("/kazwire/") or p == "/edu" or p.startswith("/edu/"):
        return "Kazwire"
    if p == "/games" or p.startswith("/games/"):
        return "Unblocked Games"
    if p.startswith("/deep") or p.startswith("/diep") or p.startswith("/deeeep"):
        return "Diep.io"
    return ""


@lru_cache(maxsize=4096)
def _normalize_service_name(service: str, path: str = "") -> str:
    s = (service or "").strip()[:120]
    sl = s.lower()
    if path:
        by_path = _detect_service_from_path(path)
        if by_path and by_path != "School Hub":
            return by_path
    if "minecraft" in sl or "eagler" in sl or "マイクラ" in sl or "マインクラフト" in sl:
        return "マインクラフト(日本語版)"
    if "わかめ" in sl or "wakame" in sl or "モンハン" in sl:
        return "わかめ\u3000ぷらす"
    if "太鼓" in sl or "taiko" in sl:
        return "太鼓の達人(pc推奨)"
    if "bloxd" in sl or "gun kit pvp" in sl or "proxy_subdomain" in sl:
        return "Bloxd.io(安定)"
    if sl in ("diep.io", "deep.io", "deeeep.io", "diep", "deep", "deeeep") or "diep" in sl or "deeeep" in sl:
        return "Diep.io"
    if "twitch" in sl or "shion_neko" in sl or "白恩" in sl or "けんき" in sl or "すべてのカテゴリー" in sl:
        return "Twitch(安定)"
    if sl == "interstellar root routes" or "interstellar" in sl or "ついびで" in sl:
        return "Interstellar"
    if "cloudmoon" in sl or "クラウドムーン" in sl or "すべてのゲーム" in sl or "play roblox" in sl:
        return "CloudMoon"
    if "trump" in sl or "トランプ" in sl or "大富豪" in sl or "ババ抜き" in sl or "ポーカー" in sl:
        return "トランプ (大富豪・ポーカー)"
    if "tiktok" in sl or "ティックトック" in sl:
        return "TikTok"
    if "spotify" in sl:
        return "Spotify"
    if sl == "line" or "okline" in sl or "ライン" in sl:
        return "LINE"
    if sl in ("florr.io", "florr") or "florr" in sl:
        return "Florr.io"
    if sl == "youtube" or "youtube" in sl:
        return "YouTube"
    if sl == "instagram" or "instagram" in sl:
        return "Instagram"
    if sl in ("x", "x (twitter)", "twitter") or "twitter" in sl:
        return "X"
    if sl == "kazwire" or "kazwire" in sl:
        return "Kazwire"
    if sl == "utopia" or "utopia" in sl:
        return "Utopia"
    if sl in ("unblocked games", "100 games", "100-games", "seraph") or ("unblocked" in sl and "game" in sl):
        return "Unblocked Games"
    if sl in ("school hub", "schoolhub", "hub", "web", "ホーム", ""):
        return _detect_service_from_path(path) or "School Hub"
    if s in _CANONICAL_SERVICES:
        return s
    return _detect_service_from_path(path) or "School Hub"


_infer_service = _normalize_service_name


_ORIGIN_NORM_CACHE: Dict[str, str] = {}


def _normalize_origin_url(raw_url: str) -> str:
    if not raw_url or not isinstance(raw_url, str):
        return ""
    cached = _ORIGIN_NORM_CACHE.get(raw_url)
    if cached is not None:
        return cached
    clean = raw_url.strip().rstrip("/")
    if not clean.startswith(("http://", "https://")):
        return ""
    try:
        from urllib.parse import urlsplit
        parsed = urlsplit(clean)
        host = (parsed.hostname or "").lower().rstrip(".")
        if (
            not host
            or "." not in host
            or host in ("127.0.0.1", "localhost", "0.0.0.0", "::1", "test", "testserver", "example.com", "test.example.com", "aaaaaa.cloud.run")
            or host.startswith(("10.", "192.168.", "172.16.", "172.17.", "172.18.", "172.19.", "198.51.100.", "ais-dev-"))
            or host.endswith((".internal", ".local", ".test", ".invalid", ".example.com", ".example.org", ".example.net", ".google.com", ".googleusercontent.com", ".padlet.com"))
            or host == "googleusercontent.com"
            or host in ("aistudio.google.com", "padlet.com", "google.com")
            or "hospitaldelninodif" in host
        ):
            _ORIGIN_NORM_CACHE[raw_url] = ""
            return ""
        if host.startswith("untitled-hello-") and host.endswith(".run.app"):
            if _STORAGE_STATUS_HOOK is not None:
                try:
                    st = _STORAGE_STATUS_HOOK() or {}
                    for u in st.get("self_urls") or []:
                        su = str(u or "").strip().rstrip("/")
                        if su.endswith(".cloud.run"):
                            return su
                except Exception:
                    pass
            return "https://miruhukaka.ai.studio"
        scheme = "https" if (host.endswith((".onrender.com", ".ai.studio", ".cloud.run", ".run.app", ".luhu.jp")) or parsed.scheme == "https") else "http"
        if parsed.port and not ((scheme == "https" and parsed.port == 443) or (scheme == "http" and parsed.port == 80)):
            netloc = f"{host}:{parsed.port}"
        else:
            netloc = host
        res = f"{scheme}://{netloc}"
        if len(_ORIGIN_NORM_CACHE) < 2000:
            _ORIGIN_NORM_CACHE[raw_url] = res
        return res
    except Exception:
        return ""


def extract_request_origin(request_or_ws, body_origin: str = "") -> str:
    """Extract and register the public origin from request body/headers, prioritizing .cloud.run URLs."""
    candidates: List[str] = []
    if body_origin and isinstance(body_origin, str):
        candidates.append(body_origin.strip())
    if request_or_ws is not None:
        try:
            headers = getattr(request_or_ws, "headers", None) or {}
            url_obj = getattr(request_or_ws, "url", None)
            scheme = getattr(url_obj, "scheme", "https") if url_obj else "https"
            if scheme in ("ws", "wss"):
                scheme = "https" if scheme == "wss" else "http"
            proto = (headers.get("x-forwarded-proto") or scheme or "https").split(",")[0].strip()
            if proto in ("ws", "wss"):
                proto = "https" if proto == "wss" else "http"
            xf_host = (headers.get("x-forwarded-host") or "").split(",")[0].strip()
            if xf_host:
                candidates.append(f"{proto}://{xf_host}")
            raw_host = (headers.get("host") or "").split(",")[0].strip()
            if raw_host:
                candidates.append(f"{proto}://{raw_host}")
            orig_hdr = (headers.get("origin") or "").strip()
            if orig_hdr and orig_hdr != "null":
                candidates.append(orig_hdr)
            ref_hdr = (headers.get("referer") or "").strip()
            if ref_hdr.startswith(("http://", "https://")):
                from urllib.parse import urlsplit
                rp = urlsplit(ref_hdr)
                if rp.scheme and rp.netloc:
                    candidates.append(f"{rp.scheme}://{rp.netloc}")
        except Exception:
            pass

    from urllib.parse import urlsplit
    # 1. Prefer explicit .cloud.run origins first
    for cand in candidates:
        try:
            chost = (urlsplit(cand).hostname or "").lower().rstrip(".")
        except Exception:
            chost = ""
        if chost.endswith(".cloud.run"):
            norm = _normalize_origin_url(cand)
            if norm:
                if _REGISTER_ORIGIN_HOOK is not None:
                    try:
                        _REGISTER_ORIGIN_HOOK(norm)
                    except Exception:
                        pass
                return norm

    # 2. Next prefer any non-internal (non untitled-hello-*.run.app) public origin
    for cand in candidates:
        try:
            chost = (urlsplit(cand).hostname or "").lower().rstrip(".")
        except Exception:
            chost = ""
        if chost and not chost.startswith(("untitled-hello-", "ais-dev-")):
            norm = _normalize_origin_url(cand)
            if norm:
                if _REGISTER_ORIGIN_HOOK is not None:
                    try:
                        _REGISTER_ORIGIN_HOOK(norm)
                    except Exception:
                        pass
                return norm

    # 3. Fallback to default self origin (which prefers .cloud.run) or normalize remaining candidate
    def_self = _get_default_self_origin()
    if def_self and def_self.endswith(".cloud.run"):
        return def_self
    for cand in candidates:
        norm = _normalize_origin_url(cand)
        if norm:
            if _REGISTER_ORIGIN_HOOK is not None:
                try:
                    _REGISTER_ORIGIN_HOOK(cand)
                except Exception:
                    pass
            return norm
    return def_self


def _is_fake_subresource_event(ev: Event) -> bool:
    p = ev.path
    if "/runtime/" in p or "/wisp/" in p or "/bare/" in p or "/undefined" in p.lower():
        return True
    sid = ev.session or ""
    if (
        len(sid) == 18
        and sid.startswith("s-")
        and sid not in _REAL_18CHAR_SESSIONS
        and 1793338000.0 <= float(ev.ts or 0.0) <= 1793345000.0
        and ev.source == "heartbeat"
    ):
        return True
    return False


def _is_valid_visitor_session(sid: str, ts_val: float) -> bool:
    if not sid or not isinstance(sid, str):
        return False
    if ts_val < _LEGACY_SUBRESOURCE_CUTOFF and sid.startswith("s-") and sid not in _REAL_18CHAR_SESSIONS:
        return False
    return True


def _record_visitor_locked(sid: str, ts_val: float, *, increment_floor: bool = True) -> None:
    global _PERSISTED_TOTAL_VISITORS, _VISITOR_STATE_DIRTY
    if ts_val < _STATS_RESET_EPOCH or not _is_valid_visitor_session(sid, ts_val):
        return
    day_str = datetime.fromtimestamp(ts_val, tz=JST).strftime("%Y-%m-%d")
    if sid not in _VISITOR_SESSIONS:
        _VISITOR_SESSIONS.add(sid)
        if increment_floor and _PERSISTED_TOTAL_VISITORS >= len(_VISITOR_SESSIONS):
            _PERSISTED_TOTAL_VISITORS += 1
        else:
            _PERSISTED_TOTAL_VISITORS = max(_PERSISTED_TOTAL_VISITORS, len(_VISITOR_SESSIONS))
        _VISITOR_STATE_DIRTY = True
    day_set = _DAILY_VISITOR_SESSIONS.get(day_str)
    if day_set is None:
        day_set = set()
        _DAILY_VISITOR_SESSIONS[day_str] = day_set
    if sid not in day_set:
        day_set.add(sid)
        prev_day_fl = _DAILY_VISITORS_FLOOR.get(day_str, 0)
        if increment_floor and prev_day_fl >= len(day_set):
            _DAILY_VISITORS_FLOOR[day_str] = prev_day_fl + 1
        else:
            _DAILY_VISITORS_FLOOR[day_str] = max(prev_day_fl, len(day_set))
        _VISITOR_STATE_DIRTY = True


def _record_event_into_service_totals_locked(ev: Event, *, increment_floor: bool = False) -> None:
    if _is_fake_subresource_event(ev) or ev.state == "closed":
        return
    if ev.source not in ACCESS_SOURCES:
        return
    svc = _normalize_service_name(ev.service, ev.path)
    ev.service = svc
    ts_f = float(ev.ts or 0.0)
    if ev.session:
        _record_visitor_locked(ev.session, ts_f, increment_floor=increment_floor)
    if ts_f > _SERVICE_LAST_TS.get(svc, 0.0):
        _SERVICE_LAST_TS[svc] = ts_f
    if ts_f > _SEED_CUTOFF_TS and ev.id:
        id_set = _POST_SEED_EVENTS_BY_SVC.get(svc)
        if id_set is None:
            id_set = set()
            _POST_SEED_EVENTS_BY_SVC[svc] = id_set
        if ev.id not in id_set:
            id_set.add(ev.id)
            seeded_plus_post = _SEED_SERVICE_TOTALS.get(svc, 0) + len(id_set)
            prev_total = max(_SERVICE_TOTALS.get(svc, 0), _SERVICE_TOTALS_FLOOR.get(svc, 0))
            if increment_floor and prev_total >= seeded_plus_post:
                next_total = prev_total + 1
            else:
                next_total = max(prev_total, seeded_plus_post)
            _SERVICE_TOTALS[svc] = next_total
            if next_total > _SERVICE_TOTALS_FLOOR.get(svc, 0):
                _SERVICE_TOTALS_FLOOR[svc] = next_total


def _sync_session_primary_from_tabs_locked(sdata: dict, current: float) -> bool:
    """Prune expired tabs inside a session and update its primary service/path/ts/state."""
    cutoff = current - HEARTBEAT_TTL
    leaving_cutoff = current - LEAVING_GRACE_TTL
    tabs = sdata.get("tabs")
    if not isinstance(tabs, dict) or not tabs:
        st = str(sdata.get("state") or "active")
        eff_cut = leaving_cutoff if st in ("leaving", "closed") else cutoff
        return float(sdata.get("ts") or 0.0) >= eff_cut

    # Once any real browser tab (t-..., excluding t-oc-...) is tracked in this session,
    # strip server placeholder tabs ("main", "_mw") and OpenChat fallback tabs ("t-oc-...").
    has_real_tab = any(_is_real_browser_tab_id(k) for k in tabs.keys())
    if has_real_tab:
        for k in [k for k in list(tabs.keys()) if not _is_real_browser_tab_id(k)]:
            tabs.pop(k, None)

    stale_t = []
    for tid, tinfo in tabs.items():
        if not isinstance(tinfo, dict):
            stale_t.append(tid)
            continue
        t_st = str(tinfo.get("state") or "active")
        t_ts = float(tinfo.get("ts") or 0.0)
        eff_cut = leaving_cutoff if t_st in ("leaving", "closed") else cutoff
        if t_ts < eff_cut:
            stale_t.append(tid)
    for tid in stale_t:
        tabs.pop(tid, None)
    if not tabs:
        return False

    # Choose the primary tab to represent this session:
    # 1. Prefer non-leaving tabs over leaving tabs.
    # 2. Prefer non-"School Hub" tabs that are actively open (so keeping School Hub open in another tab
    #    to watch the dashboard does not hide the service the user is playing/watching in a second tab).
    # 3. Among candidates, prefer state == "active" (visible foreground tab) and most recent timestamp.
    def _tab_sort_key(item: tuple[str, dict]) -> tuple[int, int, int, float]:
        _tid, t = item
        t_svc = _normalize_service_name(str(t.get("service") or "School Hub"), str(t.get("path") or "/"))
        t_state = str(t.get("state") or "active")
        t_ts = float(t.get("ts") or 0.0)
        is_not_leaving = 1 if t_state not in ("leaving", "closed") else 0
        is_service_tab = 1 if (t_svc != "School Hub" and is_not_leaving) else 0
        is_active = 1 if t_state == "active" else 0
        return (is_not_leaving, is_service_tab, is_active, t_ts)

    best_tid, best_tab = max(tabs.items(), key=_tab_sort_key)
    sdata["service"] = _normalize_service_name(str(best_tab.get("service") or "School Hub"), str(best_tab.get("path") or "/"))
    sdata["path"] = str(best_tab.get("path") or "/")[:500]
    sdata["state"] = str(best_tab.get("state") or "active")[:24]
    non_leaving_ts = [
        float(t.get("ts") or 0.0)
        for t in tabs.values()
        if str(t.get("state") or "active") not in ("leaving", "closed")
    ]
    sdata["ts"] = max(non_leaving_ts) if non_leaving_ts else max(float(t.get("ts") or 0.0) for t in tabs.values())
    best_orig = _normalize_origin_url(str(best_tab.get("origin") or ""))
    if best_orig:
        sdata["origin"] = best_orig
    sdata["tab"] = best_tid
    return True


def _update_session_tab_locked(
    sid: str,
    svc: str,
    path: str,
    state: str,
    source: str,
    now: float,
    origin: str = "",
    tab: str = "",
    client_fp: str = "",
) -> tuple[str, str, str]:
    """Update a session's tab state accurately without colliding across same-IP school users."""
    clean_path = (path or "/")[:500]
    norm_svc = _normalize_service_name(svc, clean_path)
    norm_orig = _normalize_origin_url(origin)
    if norm_orig and norm_orig.endswith(".cloud.run") and _REGISTER_ORIGIN_HOOK is not None:
        try:
            _REGISTER_ORIGIN_HOOK(norm_orig)
        except Exception:
            pass

    _CLOSED_SESSIONS.pop(sid, None)
    sdata = _SESSIONS.get(sid)
    if sdata is None:
        sdata = {
            "session": sid,
            "service": norm_svc,
            "path": clean_path,
            "state": "leaving" if state in ("closed", "leaving") else state[:24],
            "ts": now,
            "origin": norm_orig or _get_default_self_origin(),
            "tabs": {},
            "_local": True,
        }
        _SESSIONS[sid] = sdata
    else:
        sdata["_local"] = True
        if not isinstance(sdata.get("tabs"), dict):
            sdata["tabs"] = {
                str(sdata.get("tab") or "main"): {
                    "service": _normalize_service_name(str(sdata.get("service") or "School Hub"), str(sdata.get("path") or "/")),
                    "path": str(sdata.get("path") or "/")[:500],
                    "state": str(sdata.get("state") or "active")[:24],
                    "ts": float(sdata.get("ts") or now),
                    "origin": _normalize_origin_url(str(sdata.get("origin") or "")),
                }
            }

    tabs: Dict[str, dict] = sdata["tabs"]
    prev_sess_orig = _normalize_origin_url(str(sdata.get("origin") or ""))
    # Never let a fallback/non-.cloud.run touch overwrite an established .cloud.run origin on this session
    if prev_sess_orig.endswith(".cloud.run") and not norm_orig.endswith(".cloud.run"):
        eff_orig = prev_sess_orig
    else:
        eff_orig = norm_orig or prev_sess_orig or _get_default_self_origin()

    # If we just learned a .cloud.run origin for this session, upgrade existing tabs and recent events of this session
    if eff_orig.endswith(".cloud.run"):
        for tinfo in tabs.values():
            if isinstance(tinfo, dict):
                t_orig = _normalize_origin_url(str(tinfo.get("origin") or ""))
                if not t_orig.endswith(".cloud.run"):
                    tinfo["origin"] = eff_orig
        for ev in reversed(_EVENTS[-80:]):
            if (now - float(ev.ts or 0.0)) > 60.0:
                break
            if ev.session == sid and not str(ev.origin or "").endswith(".cloud.run"):
                ev.origin = eff_orig

    clean_tab = (tab or "").strip()[:64]
    if state in ("closed", "leaving"):
        target_tid = clean_tab or str(sdata.get("tab") or "main")
        if target_tid in tabs:
            tabs[target_tid]["state"] = "leaving"
            tabs[target_tid]["ts"] = now
        elif len(tabs) == 1:
            only_tid = next(iter(tabs.keys()))
            tabs[only_tid]["state"] = "leaving"
            tabs[only_tid]["ts"] = now
        _sync_session_primary_from_tabs_locked(sdata, now)
        if str(sdata.get("state") or "") in ("leaving", "closed"):
            _CLOSED_SESSIONS[sid] = now
        return str(sdata.get("service") or norm_svc), str(sdata.get("path") or clean_path), eff_orig

    if clean_tab:
        if clean_tab.startswith("t-oc-"):
            # OpenChat fallback tab: NEVER create or overwrite if a genuine fresh browser tab already exists
            has_live_real_tab = any(
                _is_real_browser_tab_id(k)
                and isinstance(v, dict)
                and str(v.get("state") or "active") not in ("leaving", "closed")
                and float(v.get("ts") or 0.0) >= (now - HEARTBEAT_TTL)
                for k, v in tabs.items()
            )
            if has_live_real_tab:
                _sync_session_primary_from_tabs_locked(sdata, now)
                if eff_orig:
                    sdata["origin"] = eff_orig
                return str(sdata.get("service") or norm_svc), str(sdata.get("path") or clean_path), str(sdata.get("origin") or eff_orig)
        else:
            # Real browser tab arrived: strip server middleware placeholders and OpenChat fallback tabs
            tabs.pop("_mw", None)
            tabs.pop("main", None)
            for k_oc in [k for k in list(tabs.keys()) if isinstance(k, str) and k.startswith("t-oc-")]:
                tabs.pop(k_oc, None)
        tabs[clean_tab] = {
            "service": norm_svc,
            "path": clean_path,
            "state": state[:24],
            "ts": now,
            "origin": eff_orig,
        }
    else:
        # Server middleware touch (no tab ID in HTTP headers):
        matching_tids = [
            tid for tid, tinfo in tabs.items()
            if _normalize_service_name(str(tinfo.get("service") or ""), str(tinfo.get("path") or "")) == norm_svc
        ]
        if matching_tids:
            for tid in matching_tids:
                tabs[tid]["ts"] = now
                tabs[tid]["path"] = clean_path
                if eff_orig:
                    tabs[tid]["origin"] = eff_orig
        elif source in ACCESS_SOURCES and len(tabs) == 1:
            # Single-tab user navigated to a new service/page
            only_tid = next(iter(tabs.keys()))
            tabs[only_tid] = {
                "service": norm_svc,
                "path": clean_path,
                "state": state[:24],
                "ts": now,
                "origin": eff_orig,
            }
        elif not tabs:
            tabs["_mw"] = {
                "service": norm_svc,
                "path": clean_path,
                "state": state[:24],
                "ts": now,
                "origin": eff_orig,
            }
        else:
            # Multiple tabs or background keepalive: refresh most recent tab if it matches or is stale
            most_recent_tid = max(tabs.keys(), key=lambda k: float(tabs[k].get("ts") or 0.0))
            if norm_svc != "School Hub":
                if (now - float(tabs[most_recent_tid].get("ts") or 0.0)) > 15.0:
                    tabs[most_recent_tid]["service"] = norm_svc
                    tabs[most_recent_tid]["path"] = clean_path
                    tabs[most_recent_tid]["ts"] = now
            else:
                if source == "home" and len(tabs) == 1:
                    tabs[most_recent_tid]["service"] = norm_svc
                    tabs[most_recent_tid]["path"] = clean_path
                    tabs[most_recent_tid]["ts"] = now

    _sync_session_primary_from_tabs_locked(sdata, now)
    if eff_orig:
        sdata["origin"] = eff_orig
    if norm_svc:
        _SERVICE_LAST_TS[norm_svc] = max(_SERVICE_LAST_TS.get(norm_svc, 0.0), now)
    if state not in ("closed", "leaving"):
        _record_visitor_locked(sid, now, increment_floor=True)
    return str(sdata.get("service") or norm_svc), str(sdata.get("path") or clean_path), str(sdata.get("origin") or eff_orig)


def _prune(now: float | None = None) -> None:
    current = _now() if now is None else now
    cutoff = current - HEARTBEAT_TTL
    stale = []
    for sid, item in list(_SESSIONS.items()):
        if (
            not _is_valid_session_entry(sid, item)
            or not _sync_session_primary_from_tabs_locked(item, current)
            or float(item.get("ts") or 0.0) < cutoff
        ):
            stale.append(sid)
    for sid in stale:
        _SESSIONS.pop(sid, None)

    if len(_SESSIONS) > MAX_SESSIONS:
        old = sorted(_SESSIONS.items(), key=lambda x: x[1].get("ts", 0))
        for sid, _ in old[: len(_SESSIONS) - MAX_SESSIONS]:
            _SESSIONS.pop(sid, None)
    closed_cutoff = current - HEARTBEAT_TTL * 2
    for sid in [k for k, ts in _CLOSED_SESSIONS.items() if ts < closed_cutoff]:
        _CLOSED_SESSIONS.pop(sid, None)
    if len(_LAST_NAV_ACCESS) > 5000:
        nav_cutoff = current - 120.0
        for k in [k for k, v in _LAST_NAV_ACCESS.items() if v < nav_cutoff]:
            _LAST_NAV_ACCESS.pop(k, None)
    if len(_LAST_COMM_EVENT) > 5000:
        comm_cutoff = current - 120.0
        for k in [k for k, v in _LAST_COMM_EVENT.items() if v < comm_cutoff]:
            _LAST_COMM_EVENT.pop(k, None)
    min_day_str = (datetime.fromtimestamp(current, tz=JST) - timedelta(days=7)).strftime("%Y-%m-%d")
    for dk in [dk for dk in list(_DAILY_VISITOR_SESSIONS.keys()) if dk < min_day_str]:
        _DAILY_VISITOR_SESSIONS.pop(dk, None)
    for dk in [dk for dk in list(_DAILY_VISITORS_FLOOR.keys()) if dk < min_day_str]:
        _DAILY_VISITORS_FLOOR.pop(dk, None)


def _compute_service_ccu_locked(current: float | None = None) -> Counter:
    """Count exactly 1 concurrent active user per active session, attributed to its primary active service.

    This guarantees sum(service_ccu.values()) == len(active_sessions) == current_ccu,
    preventing multi-tab single users or stale OpenChat entries from inflating CCU.
    """
    now_ts = _now() if current is None else current
    by_svc: Counter = Counter()
    for item in _SESSIONS.values():
        if not _is_session_actively_present_locked(item, now_ts):
            continue
        s_name = _normalize_service_name(str(item.get("service") or "School Hub"), str(item.get("path") or "/"))
        by_svc[s_name] += 1
    return by_svc


def _record_ccu_locked(now: float | None = None) -> tuple[int, int, dict]:
    global _PEAK_CCU
    current = _now() if now is None else now
    _prune(current)
    by_svc = _compute_service_ccu_locked(current)
    active_count = sum(by_svc.values())
    if active_count > _PEAK_CCU:
        _PEAK_CCU = active_count

    b5_sec = TIMELINE_MINUTES * 60
    b5 = int(current // b5_sec) * b5_sec
    prev5 = _CCU_SAMPLES.get(b5, 0)
    if active_count > prev5:
        _CCU_SAMPLES[b5] = active_count

    b1h = int(current // 3600) * 3600
    prev1h = _CCU_HOURLY_SAMPLES.get(b1h, 0)
    if active_count > prev1h:
        _CCU_HOURLY_SAMPLES[b1h] = active_count

    min_b = int(current) - 48 * 3600
    if len(_CCU_SAMPLES) > 3000:
        for k in [k for k in _CCU_SAMPLES if k < min_b]:
            _CCU_SAMPLES.pop(k, None)
    min_h = int(current) - 31 * 86400
    if len(_CCU_HOURLY_SAMPLES) > 760:
        for k in [k for k in _CCU_HOURLY_SAMPLES if k < min_h]:
            _CCU_HOURLY_SAMPLES.pop(k, None)

    return b5, _CCU_SAMPLES.get(b5, active_count), dict(by_svc)


def _should_emit_ccu_hook_locked(b5: int, max_ccu: int, now: float) -> bool:
    """Emit CCU sample hook only when max_ccu increases, bucket advances, or 60s refresh elapses."""
    global _LAST_CCU_HOOK_TS, _LAST_CCU_HOOK_BUCKET, _LAST_CCU_HOOK_VAL
    if max_ccu <= 0:
        return False
    if b5 != _LAST_CCU_HOOK_BUCKET or max_ccu > _LAST_CCU_HOOK_VAL or (now - _LAST_CCU_HOOK_TS) >= 60.0:
        _LAST_CCU_HOOK_BUCKET = b5
        _LAST_CCU_HOOK_VAL = max_ccu
        _LAST_CCU_HOOK_TS = now
        return True
    return False


def _get_default_self_origin() -> str:
    if _STORAGE_STATUS_HOOK is not None:
        try:
            st = _STORAGE_STATUS_HOOK() or {}
            candidates = []
            for u in st.get("self_urls") or []:
                norm = _normalize_origin_url(str(u or ""))
                if norm:
                    if ".cloud.run" in norm:
                        return norm
                    candidates.append(norm)
            if candidates:
                return candidates[0]
        except Exception:
            pass
    return ""


def _add_event(session: str, service: str, path: str, state: str, source: str, origin: str = "") -> None:
    global _EVENTS, _STATE_VERSION, _STATS_AGG_CACHE
    sid = session[:100]
    norm_orig = _normalize_origin_url(origin)
    if not norm_orig and sid in _SESSIONS:
        norm_orig = _normalize_origin_url(str(_SESSIONS[sid].get("origin") or ""))
    if not norm_orig:
        norm_orig = _get_default_self_origin()
    clean_path = (path or "/")[:500]
    norm_svc = _normalize_service_name(service, clean_path)
    ev = Event(
        uuid.uuid4().hex,
        sid,
        norm_svc,
        clean_path,
        state[:24],
        source[:40],
        _now(),
        norm_orig,
    )
    _EVENTS.append(ev)
    _EVENT_IDS.add(ev.id)
    _record_event_into_service_totals_locked(ev, increment_floor=True)
    _STATE_VERSION += 1
    _STATS_AGG_CACHE = None
    if len(_EVENTS) > MAX_EVENTS:
        _EVENTS = _EVENTS[-MAX_EVENTS:]
        _EVENT_IDS.clear()
        _EVENT_IDS.update(e.id for e in _EVENTS)


def _canonical_nav_path(path: str) -> str:
    clean_path = (path or "/").split("?", 1)[0]
    if clean_path.endswith("/index.html") and len(clean_path) > len("/index.html"):
        clean_path = clean_path[: -len("/index.html")]
    elif clean_path == "/index.html":
        clean_path = "/"
    return clean_path.rstrip("/") or "/"


def _can_record_access_locked(sid: str, service: str, now: float, source: str = "open", path: str = "") -> bool:
    """Count real navigations; suppress paired client/server reports and rapid same-path bursts."""
    if "/undefined" in (path or "").lower():
        return False
    svc = _normalize_service_name(service, path)
    clean_path = _canonical_nav_path(path)
    # Suppress duplicate reports for the exact same (session, service, clean_path) within 1.8s
    # while keeping distinct path navigations by the same session intact.
    for ev in reversed(_EVENTS[-80:]):
        age = now - float(ev.ts or 0.0)
        if age > 1.8:
            break
        if (
            ev.session == sid
            and _normalize_service_name(ev.service, ev.path) == svc
            and _canonical_nav_path(str(ev.path or "/")) == clean_path
            and ev.source in ACCESS_SOURCES
        ):
            return False
    _LAST_NAV_ACCESS[(sid, svc)] = now
    _LAST_COMM_EVENT[(sid, svc)] = now
    return True

def _can_record_comm_locked(sid: str, service: str, now: float, path: str = "") -> bool:
    """Heartbeats are presence signals, not page navigations; never turn them into PVs."""
    return False

def _invoke_session_touch_hook(sid: str, svc: str, path: str, state: str, now: float, origin: str = "") -> None:
    if _SESSION_TOUCH_HOOK is None:
        return
    try:
        _SESSION_TOUCH_HOOK(sid, svc, path, state, now, origin)
    except TypeError:
        try:
            _SESSION_TOUCH_HOOK(sid, svc, path, state, now)
        except Exception:
            pass
    except Exception:
        pass


def touch_session_activity(
    session: str = "",
    service: str = "School Hub",
    path: str = "/",
    *,
    state: str = "active",
    source: str = "heartbeat",
    record_access: bool = False,
    origin: str = "",
    tab: str = "",
    client_fp: str = "",
    session_id: str = "",
    tab_id: str = "",
) -> None:
    """Update active session state and record service access events."""
    global _STATE_VERSION
    eff_session = session or session_id
    eff_tab = tab or tab_id
    if not eff_session:
        return
    now = _now()
    norm_origin = _normalize_origin_url(origin)
    if norm_origin and _REGISTER_ORIGIN_HOOK is not None:
        try:
            _REGISTER_ORIGIN_HOOK(norm_origin)
        except Exception:
            pass
    hook_args = None
    eff_svc = ""
    eff_path = ""
    eff_origin = norm_origin
    eff_state = state
    with _LOCK:
        sid = eff_session[:100]
        clean_path = (path or "/")[:500]
        svc = _normalize_service_name(service, clean_path)
        eff_svc, eff_path, eff_origin = _update_session_tab_locked(
            sid,
            svc,
            clean_path,
            state,
            source,
            now,
            origin=norm_origin,
            tab=eff_tab,
            client_fp=client_fp,
        )
        eff_state = str(_SESSIONS.get(sid, {}).get("state") or ("leaving" if state in ("closed", "leaving") else state))
        _STATE_VERSION += 1
        b5, max_ccu, by_svc = _record_ccu_locked(now)
        if _should_emit_ccu_hook_locked(b5, max_ccu, now):
            hook_args = (b5, max_ccu, by_svc)

        if state not in ("closed", "leaving"):
            if record_access or source in ACCESS_SOURCES:
                eff_src = source if source in ACCESS_SOURCES else ("home" if svc == "School Hub" else "visit")
                if _can_record_access_locked(sid, svc, now, source=eff_src, path=clean_path):
                    _add_event(sid, svc, clean_path, state, eff_src, norm_origin or eff_origin)

    if _CCU_SAMPLE_HOOK is not None and hook_args is not None:
        try:
            _CCU_SAMPLE_HOOK(*hook_args)
        except Exception:
            pass

    _invoke_session_touch_hook(
        sid,
        eff_svc,
        eff_path,
        eff_state,
        now,
        eff_origin,
    )


def _is_valid_session_entry(sid: str, sdata: dict) -> bool:
    path = str(sdata.get("path") or "")
    if any(
        x in path
        for x in (
            "/runtime/media-relay",
            "/runtime/http-relay",
            "/runtime/image-relay",
            "/runtime/stream/",
            "/wisp/",
            "/bare/",
        )
    ):
        return False
    if float(sdata.get("ts") or 0.0) <= _LEGACY_SUBRESOURCE_CUTOFF:
        if len(sid) == 18 and sid.startswith("s-") and sid not in _REAL_18CHAR_SESSIONS:
            tabs = sdata.get("tabs")
            has_real_tab = isinstance(tabs, dict) and any(isinstance(k, str) and k.startswith("t-") for k in tabs.keys())
            if not has_real_tab:
                return False
    return True


def _sanitize_events_list(events: List[Event], *, rebuild_totals: bool = True) -> List[Event]:
    """Keep genuine navigation events; remove only paired client/server duplicates."""
    events_sorted = sorted(events, key=lambda x: x.ts)
    cleaned: List[Event] = []
    recent_by_navigation: Dict[tuple[str, str, str], Event] = {}

    if rebuild_totals:
        for k_svc, v_tot in _SERVICE_TOTALS.items():
            if int(v_tot or 0) > _SERVICE_TOTALS_FLOOR.get(k_svc, 0):
                _SERVICE_TOTALS_FLOOR[k_svc] = int(v_tot)
        _POST_SEED_EVENTS_BY_SVC.clear()
        _SERVICE_TOTALS.clear()
        _SERVICE_TOTALS.update(_SEED_SERVICE_TOTALS)
        for k_svc, v_fl in _SERVICE_TOTALS_FLOOR.items():
            if v_fl > _SERVICE_TOTALS.get(k_svc, 0):
                _SERVICE_TOTALS[k_svc] = v_fl

    seen_ids: set[str] = set()
    for ev in events_sorted:
        if not ev.id or ev.id in seen_ids or _is_fake_subresource_event(ev) or ev.state == "closed":
            continue
        if ev.source not in ACCESS_SOURCES:
            # Heartbeats/visibility changes maintain presence, never page views.
            continue
        seen_ids.add(ev.id)
        svc = _normalize_service_name(ev.service, ev.path)
        ev.service = svc
        ev.origin = _normalize_origin_url(getattr(ev, "origin", "") or "")
        clean_path = _canonical_nav_path(str(ev.path or "/"))
        nav_key = (ev.session, svc, clean_path)
        previous = recent_by_navigation.get(nav_key)
        if (
            previous is not None
            and 0.0 <= float(ev.ts) - float(previous.ts) <= 1.8
        ):
            if not previous.origin and ev.origin:
                previous.origin = ev.origin
            continue
        recent_by_navigation[nav_key] = ev
        if rebuild_totals:
            _record_event_into_service_totals_locked(ev)
        cleaned.append(ev)
    return cleaned

def merge_external_state(
    *,
    events: Iterable[Event] = (),
    sessions: Optional[Dict[str, dict]] = None,
    closed_sessions: Optional[Dict[str, float]] = None,
    ccu_samples: Optional[Dict[int, int]] = None,
    ccu_hourly_samples: Optional[Dict[int, int]] = None,
    peak_ccu: int = 0,
    service_totals: Optional[Dict[str, int]] = None,
    service_last_ts: Optional[Dict[str, float]] = None,
    daily_visitor_sessions: Optional[Dict[str, Iterable[str]]] = None,
    daily_visitors_floor: Optional[Dict[str, int]] = None,
    total_visitors_floor: int = 0,
    replace_sessions_from_db: bool = False,
    reset_epoch: float = 0.0,
) -> bool:
    """Thread-safely merge external/peer events, sessions, service totals, visitors, and CCU buckets into memory."""
    global _EVENTS, _PEAK_CCU, _STATE_VERSION, _PERSISTED_TOTAL_VISITORS
    now = _now()
    cutoff = now - HEARTBEAT_TTL
    leaving_cutoff = now - LEAVING_GRACE_TTL
    changed = False

    with _LOCK:
        existing_by_id = {e.id: e for e in _EVENTS}
        if not _EVENT_IDS and _EVENTS:
            _EVENT_IDS.update(existing_by_id.keys())

        new_evs = []
        for ev in events:
            if getattr(ev, "ts", 0.0) < _STATS_RESET_EPOCH:
                continue
            if _is_fake_subresource_event(ev):
                continue
            norm_orig = _normalize_origin_url(getattr(ev, "origin", "") or "")
            ev.origin = norm_orig
            ev.service = _normalize_service_name(ev.service, ev.path)
            if ev.session and ev.source in ACCESS_SOURCES and ev.state != "closed":
                _record_visitor_locked(ev.session, float(ev.ts or 0.0), increment_floor=False)
            prev_ev = existing_by_id.get(ev.id)
            if prev_ev is None:
                existing_by_id[ev.id] = ev
                _EVENT_IDS.add(ev.id)
                new_evs.append(ev)
            elif not getattr(prev_ev, "origin", "") and norm_orig:
                prev_ev.origin = norm_orig
                changed = True

        if new_evs:
            _EVENTS.extend(new_evs)
            _EVENTS = _sanitize_events_list(_EVENTS, rebuild_totals=True)
            if len(_EVENTS) > MAX_EVENTS:
                del _EVENTS[:-MAX_EVENTS]
            _EVENT_IDS.clear()
            _EVENT_IDS.update(e.id for e in _EVENTS)
            changed = True

        if reset_epoch == 0.0 or reset_epoch >= _STATS_RESET_EPOCH:
            if daily_visitor_sessions:
                for day_k, sids in daily_visitor_sessions.items():
                    dk = str(day_k or "").strip()[:10]
                    if not dk:
                        continue
                    d_set = _DAILY_VISITOR_SESSIONS.setdefault(dk, set())
                    for s_item in (sids or ()):
                        ss = str(s_item or "").strip()[:100]
                        if ss and ss not in d_set:
                            d_set.add(ss)
                            _VISITOR_SESSIONS.add(ss)
                            changed = True
                    if len(d_set) > _DAILY_VISITORS_FLOOR.get(dk, 0):
                        _DAILY_VISITORS_FLOOR[dk] = len(d_set)
                        changed = True
            if daily_visitors_floor:
                for day_k, v_cnt in daily_visitors_floor.items():
                    dk = str(day_k or "").strip()[:10]
                    iv = int(v_cnt or 0)
                    if dk and iv > _DAILY_VISITORS_FLOOR.get(dk, 0):
                        _DAILY_VISITORS_FLOOR[dk] = iv
                        changed = True
            if int(total_visitors_floor or 0) > _PERSISTED_TOTAL_VISITORS:
                _PERSISTED_TOTAL_VISITORS = int(total_visitors_floor)
                changed = True
            if len(_VISITOR_SESSIONS) > _PERSISTED_TOTAL_VISITORS:
                _PERSISTED_TOTAL_VISITORS = len(_VISITOR_SESSIONS)
                changed = True

        if service_totals and (reset_epoch == 0.0 or reset_epoch >= _STATS_RESET_EPOCH):
            for raw_k, raw_cnt in service_totals.items():
                norm_k = _normalize_service_name(str(raw_k or ""))
                iv = int(raw_cnt or 0)
                if iv > _SERVICE_TOTALS_FLOOR.get(norm_k, 0):
                    _SERVICE_TOTALS_FLOOR[norm_k] = iv
                    changed = True
                if iv > _SERVICE_TOTALS.get(norm_k, 0):
                    _SERVICE_TOTALS[norm_k] = iv
                    changed = True

        if service_last_ts:
            for raw_k, raw_ts in service_last_ts.items():
                norm_k = _normalize_service_name(str(raw_k or ""))
                fv = float(raw_ts or 0.0)
                if fv >= _STATS_RESET_EPOCH and fv > _SERVICE_LAST_TS.get(norm_k, 0.0):
                    _SERVICE_LAST_TS[norm_k] = fv
                    changed = True

        for sid_s in list(_SESSIONS.keys()):
            if not _is_valid_session_entry(sid_s, _SESSIONS[sid_s]):
                _SESSIONS.pop(sid_s, None)
                changed = True

        if closed_sessions:
            for csid, cts in closed_sessions.items():
                csid_s = str(csid)[:100]
                cts_f = float(cts or 0.0)
                if not csid_s or cts_f < (now - HEARTBEAT_TTL * 2):
                    continue
                if cts_f > _CLOSED_SESSIONS.get(csid_s, 0.0):
                    _CLOSED_SESSIONS[csid_s] = cts_f
                prev_c = _SESSIONS.get(csid_s)
                if prev_c is not None and float(prev_c.get("ts") or 0.0) <= cts_f:
                    _SESSIONS.pop(csid_s, None)
                    changed = True

        if sessions is not None:
            for sid, sdata in sessions.items():
                if not isinstance(sdata, dict):
                    continue
                sid_s = str(sid)[:100]
                if not _is_valid_session_entry(sid_s, sdata):
                    continue
                sts = float(sdata.get("ts") or 0)
                s_state = str(sdata.get("state") or "active")[:24]
                prev = _SESSIONS.get(sid_s)

                # Propagate leaving/closed state from other deployments immediately
                if s_state in ("closed", "leaving"):
                    if sts > _CLOSED_SESSIONS.get(sid_s, 0.0):
                        _CLOSED_SESSIONS[sid_s] = sts
                    if prev is not None and sts >= float(prev.get("ts") or 0.0):
                        _SESSIONS.pop(sid_s, None)
                        changed = True
                    continue

                if sts < cutoff:
                    continue
                if sid_s in _CLOSED_SESSIONS and sts <= _CLOSED_SESSIONS[sid_s]:
                    continue

                s_path = str(sdata.get("path") or "/")[:500]
                s_svc = _normalize_service_name(str(sdata.get("service") or "School Hub"), s_path)
                raw_orig = str(sdata.get("origin") or (prev.get("origin") if prev else "") or "")
                norm_s_orig = _normalize_origin_url(raw_orig)
                incoming_tabs = sdata.get("tabs") if isinstance(sdata.get("tabs"), dict) else None
                if prev is None:
                    new_entry = {
                        "session": sid_s,
                        "service": s_svc,
                        "path": s_path,
                        "state": s_state,
                        "ts": sts,
                        "origin": norm_s_orig,
                        "tabs": {},
                        "_local": False,
                    }
                    if incoming_tabs:
                        for tid_k, t_val in incoming_tabs.items():
                            if not isinstance(t_val, dict):
                                continue
                            t_st = str(t_val.get("state") or "active")[:24]
                            t_ts = float(t_val.get("ts") or 0.0)
                            eff_c = leaving_cutoff if t_st in ("leaving", "closed") else cutoff
                            if t_ts >= eff_c:
                                tp = str(t_val.get("path") or "/")[:500]
                                new_entry["tabs"][str(tid_k)[:64]] = {
                                    "service": _normalize_service_name(str(t_val.get("service") or "School Hub"), tp),
                                    "path": tp,
                                    "state": t_st,
                                    "ts": t_ts,
                                    "origin": _normalize_origin_url(str(t_val.get("origin") or "")) or norm_s_orig,
                                }
                    if not new_entry["tabs"]:
                        new_entry["tabs"][str(sdata.get("tab") or "main")[:64]] = {
                            "service": s_svc,
                            "path": s_path,
                            "state": s_state,
                            "ts": sts,
                            "origin": norm_s_orig,
                        }
                    if _sync_session_primary_from_tabs_locked(new_entry, now):
                        _SESSIONS[sid_s] = new_entry
                        _record_visitor_locked(sid_s, float(new_entry.get("ts") or sts), increment_floor=False)
                        changed = True
                else:
                    if not isinstance(prev.get("tabs"), dict):
                        prev["tabs"] = {}
                    prev_has_real_tab = any(_is_real_browser_tab_id(k) for k in prev["tabs"].keys())
                    if incoming_tabs:
                        for tid_k, t_val in incoming_tabs.items():
                            if not isinstance(t_val, dict):
                                continue
                            tid_clean = str(tid_k)[:64]
                            if prev_has_real_tab and not _is_real_browser_tab_id(tid_clean):
                                continue
                            t_st = str(t_val.get("state") or "active")[:24]
                            t_ts = float(t_val.get("ts") or 0.0)
                            eff_c = leaving_cutoff if t_st in ("leaving", "closed") else cutoff
                            if t_ts < eff_c and tid_clean not in prev["tabs"]:
                                continue
                            existing_t = prev["tabs"].get(tid_clean)
                            ex_ts = float(existing_t.get("ts") or 0.0) if existing_t else 0.0
                            if existing_t is None or t_ts > ex_ts or (t_ts >= ex_ts and t_st in ("leaving", "closed")):
                                tp = str(t_val.get("path") or "/")[:500]
                                prev["tabs"][tid_clean] = {
                                    "service": _normalize_service_name(str(t_val.get("service") or "School Hub"), tp),
                                    "path": tp,
                                    "state": t_st,
                                    "ts": t_ts,
                                    "origin": _normalize_origin_url(str(t_val.get("origin") or "")) or norm_s_orig,
                                }
                                changed = True
                    elif sts > float(prev.get("ts") or 0):
                        # Postgres / flat remote session update (no tabs payload): replace stale remote tab cleanly
                        if not prev.get("_local"):
                            prev["tabs"] = {
                                str(sdata.get("tab") or "main")[:64]: {
                                    "service": s_svc,
                                    "path": s_path,
                                    "state": s_state,
                                    "ts": sts,
                                    "origin": norm_s_orig or str(prev.get("origin") or ""),
                                }
                            }
                            changed = True
                        else:
                            tid_clean = str(sdata.get("tab") or prev.get("tab") or "main")[:64]
                            if not (prev_has_real_tab and not _is_real_browser_tab_id(tid_clean)):
                                prev["tabs"][tid_clean] = {
                                    "service": s_svc,
                                    "path": s_path,
                                    "state": s_state,
                                    "ts": sts,
                                    "origin": norm_s_orig or str(prev.get("origin") or ""),
                                }
                                changed = True
                    if not prev.get("origin") and norm_s_orig:
                        prev["origin"] = norm_s_orig
                        changed = True
                    if not _sync_session_primary_from_tabs_locked(prev, now):
                        _SESSIONS.pop(sid_s, None)
                        changed = True

        # Recompute clean per-bucket client session counts for legacy buckets
        legacy_bucket_ccu: Dict[int, set[str]] = {}
        for ev in _EVENTS:
            if ev.ts < _LEGACY_SUBRESOURCE_CUTOFF and not ev.session.startswith("s-"):
                b_key = (int(ev.ts) // 300) * 300
                s_set = legacy_bucket_ccu.get(b_key)
                if s_set is None:
                    s_set = set()
                    legacy_bucket_ccu[b_key] = s_set
                s_set.add(ev.session)

        if ccu_samples:
            for k, v in ccu_samples.items():
                ik, iv = int(k), int(v)
                if ik < _STATS_RESET_EPOCH or iv <= 0:
                    continue
                if ik < _LEGACY_SUBRESOURCE_CUTOFF:
                    real_cnt = len(legacy_bucket_ccu.get(ik, set()))
                    iv = real_cnt if real_cnt > 0 else min(iv, 2)
                elif 1793338000 <= ik <= 1793345000 and iv > 9:
                    iv = 9
                if (
                    iv > _CCU_SAMPLES.get(ik, 0)
                    or (ik < _LEGACY_SUBRESOURCE_CUTOFF and _CCU_SAMPLES.get(ik, 0) > 6)
                    or (1793338000 <= ik <= 1793345000 and _CCU_SAMPLES.get(ik, 0) > 9)
                ):
                    _CCU_SAMPLES[ik] = iv
                    k1h = (ik // 3600) * 3600
                    if iv > _CCU_HOURLY_SAMPLES.get(k1h, 0):
                        _CCU_HOURLY_SAMPLES[k1h] = iv
                    changed = True

        if ccu_hourly_samples:
            for k, v in ccu_hourly_samples.items():
                ik, iv = int(k), int(v)
                if ik < _STATS_RESET_EPOCH or iv <= 0:
                    continue
                if ik < _LEGACY_SUBRESOURCE_CUTOFF and iv > 6:
                    iv = 6
                elif 1793334400 <= ik <= 1793348800 and iv > 9:
                    iv = 9
                if iv > _CCU_HOURLY_SAMPLES.get(ik, 0) or (1793334400 <= ik <= 1793348800 and _CCU_HOURLY_SAMPLES.get(ik, 0) > 9):
                    _CCU_HOURLY_SAMPLES[ik] = iv
                    changed = True

        _prune(now)
        by_svc_now = _compute_service_ccu_locked(now)
        live_ccu = sum(by_svc_now.values())
        b5_sec = TIMELINE_MINUTES * 60
        b5 = int(now // b5_sec) * b5_sec
        if live_ccu > _CCU_SAMPLES.get(b5, 0):
            _CCU_SAMPLES[b5] = live_ccu
            changed = True
        b1h = int(now // 3600) * 3600
        if live_ccu > _CCU_HOURLY_SAMPLES.get(b1h, 0):
            _CCU_HOURLY_SAMPLES[b1h] = live_ccu
            changed = True

        safe_ext_peak = int(peak_ccu or 0) if int(peak_ccu or 0) > 0 else 0
        candidate_peak = max(
            [safe_ext_peak, live_ccu]
            + [v for v in _CCU_SAMPLES.values() if v > 0]
            + [v for v in _CCU_HOURLY_SAMPLES.values() if v > 0]
        )
        if candidate_peak != _PEAK_CCU:
            _PEAK_CCU = candidate_peak
            changed = True

        if changed:
            _STATE_VERSION += 1

    return changed


def _json_event(event: Event) -> dict:
    return {
        "id": event.id,
        "session": event.session,
        "service": _normalize_service_name(event.service, event.path),
        "path": event.path,
        "state": event.state,
        "source": event.source,
        "ts": event.ts,
        "origin": getattr(event, "origin", "") or "",
    }


def _is_access(event: Event) -> bool:
    return event.source in ACCESS_SOURCES


def _aggregate_stats(events: List[Event], *, now: float | None = None) -> dict:
    """Build usage & concurrency statistics across all deployments and all services.

    - Service CCU (`service_ccu`) and total CCU (`current_ccu`) reflect real-time active tabs/sessions
      and live OpenChat users (such as @CloudMoon).
    - Service access ranking (`service_counts` / `service_ranking`) aggregates deduplicated visits
      across all deployments without 15-second heartbeat inflation.
    - Entries (services or peer URLs) with zero visitors for 5 days are automatically removed from rankings.
    """
    current = _now() if now is None else now
    is_live_global = now is None or (events is _EVENTS)
    if is_live_global:
        raw_filtered = [ev for ev in events if not _is_fake_subresource_event(ev) and getattr(ev, "ts", 0.0) >= _STATS_RESET_EPOCH]
        if any(ev.source not in ACCESS_SOURCES for ev in raw_filtered):
            events = _sanitize_events_list(raw_filtered, rebuild_totals=True)
        else:
            events = raw_filtered
    inactive_cutoff = current - RANKING_INACTIVE_TTL
    accesses = [event for event in events if _is_access(event) and event.state != "closed"]
    current_dt = datetime.fromtimestamp(current, tz=JST)
    today = current_dt.date()
    today_str = today.strftime("%Y-%m-%d")
    today_source_events = accesses
    today_accesses = sum(
        1 for event in today_source_events
        if datetime.fromtimestamp(event.ts, tz=JST).date() == today
    )
    today_visitor_sessions = {
        event.session
        for event in today_source_events
        if event.session and datetime.fromtimestamp(event.ts, tz=JST).date() == today
    }
    if is_live_global:
        today_visitor_sessions.update(_DAILY_VISITOR_SESSIONS.get(today_str, set()))
        for sid_k, sdata in _SESSIONS.items():
            s_ts = float(sdata.get("ts") or 0.0)
            if (
                s_ts >= _STATS_RESET_EPOCH
                and _is_valid_visitor_session(sid_k, s_ts)
                and datetime.fromtimestamp(s_ts, tz=JST).date() == today
            ):
                today_visitor_sessions.add(sid_k)
        today_visitors = max(len(today_visitor_sessions), int(_DAILY_VISITORS_FLOOR.get(today_str, 0)))
    else:
        today_visitors = len(today_visitor_sessions)

    service_ccu = _compute_service_ccu_locked(current) if is_live_global else Counter()
    live_ccu = sum(service_ccu.values()) if is_live_global else len(_SESSIONS)

    event_access_counts: Counter = Counter()
    service_last_access_ts: Dict[str, float] = dict(_SERVICE_LAST_TS) if is_live_global else {}

    for event in accesses:
        svc = _normalize_service_name(event.service or "School Hub", event.path) if is_live_global else (event.service or "School Hub")
        event_access_counts[svc] += 1
        if float(event.ts) > service_last_access_ts.get(svc, 0.0):
            service_last_access_ts[svc] = float(event.ts)

    if is_live_global:
        oc_counts, oc_last_ts = _get_openchat_message_service_counts()
        for oc_svc, oc_ts in oc_last_ts.items():
            if oc_ts > service_last_access_ts.get(oc_svc, 0.0):
                service_last_access_ts[oc_svc] = oc_ts
        all_known_services = (
            set(_CANONICAL_SERVICES)
            | set(_SERVICE_TOTALS.keys())
            | set(_SERVICE_TOTALS_FLOOR.keys())
            | set(event_access_counts.keys())
            | set(oc_counts.keys())
            | set(service_ccu.keys())
        )
        raw_service_counts: Counter = Counter()
        for svc_name in all_known_services:
            norm_s = _normalize_service_name(svc_name)
            post_seed_cnt = len(_POST_SEED_EVENTS_BY_SVC.get(norm_s, set()))
            seeded_total = _SEED_SERVICE_TOTALS.get(norm_s, 0) + post_seed_cnt
            ev_total = event_access_counts.get(norm_s, 0)
            oc_total = oc_counts.get(norm_s, 0)
            floor_total = max(_SERVICE_TOTALS.get(norm_s, 0), _SERVICE_TOTALS_FLOOR.get(norm_s, 0))
            best_total = max(floor_total, seeded_total, ev_total, oc_total)
            _SERVICE_TOTALS[norm_s] = best_total
            if best_total > _SERVICE_TOTALS_FLOOR.get(norm_s, 0):
                _SERVICE_TOTALS_FLOOR[norm_s] = best_total
            if best_total > 0:
                raw_service_counts[norm_s] = best_total
    else:
        raw_service_counts = Counter(event_access_counts)

    for svc_name, ccu_val in service_ccu.items():
        if ccu_val > 0:
            service_last_access_ts[svc_name] = max(service_last_access_ts.get(svc_name, 0.0), current)

    # 5-day inactivity filter for service ranking: remove any service with no visitor for 5 days
    service_counts: Counter = Counter()
    for svc_name, cnt in raw_service_counts.items():
        if service_ccu.get(svc_name, 0) > 0 or service_last_access_ts.get(svc_name, 0.0) >= inactive_cutoff:
            service_counts[svc_name] = cnt

    sorted_active_services = sorted(
        service_counts.keys(),
        key=lambda s: (service_counts.get(s, 0), service_ccu.get(s, 0)),
        reverse=True,
    )
    service_ranking = [
        {
            "rank": idx,
            "name": s_name,
            "service": s_name,
            "ccu": int(service_ccu.get(s_name, 0)),
            "access_count": int(service_counts.get(s_name, 0)),
            "comm_count": int(service_counts.get(s_name, 0)),
            "last_access_ts": float(service_last_access_ts.get(s_name, 0.0)),
        }
        for idx, s_name in enumerate(sorted_active_services, start=1)
    ]

    total_service_comm = sum(service_counts.values())
    cumulative_service_comm = sum(raw_service_counts.values())

    # Exclude legacy synthetic s-... sessions from unique_sessions if real sessions exist
    non_synth_access_sessions = {
        event.session
        for event in accesses
        if event.session and not (event.ts < _LEGACY_SUBRESOURCE_CUTOFF and event.session.startswith("s-"))
    }
    if non_synth_access_sessions:
        unique_sessions = len(non_synth_access_sessions)
    else:
        access_unique = len({event.session for event in accesses if event.session})
        unique_sessions = access_unique if access_unique > 0 else len({event.session for event in events if event.session})

    # 1. 5-minute buckets over the last 60 minutes (12 buckets)
    bucket_seconds = TIMELINE_MINUTES * 60
    end = int(current // bucket_seconds) * bucket_seconds + bucket_seconds
    start = end - TIMELINE_BUCKETS * bucket_seconds
    timeline = []
    ccu_timeline = []
    counts = [0] * TIMELINE_BUCKETS
    ccu_sessions_per_bucket: list[set[str]] = [set() for _ in range(TIMELINE_BUCKETS)]

    for event in accesses:
        if start <= event.ts < end:
            index = int((event.ts - start) // bucket_seconds)
            if 0 <= index < TIMELINE_BUCKETS:
                counts[index] += 1
                if event.session:
                    if not (event.ts < _LEGACY_SUBRESOURCE_CUTOFF and event.session.startswith("s-")):
                        ccu_sessions_per_bucket[index].add(event.session)

    for index in range(TIMELINE_BUCKETS):
        bucket_start = start + index * bucket_seconds
        dt_label = datetime.fromtimestamp(bucket_start, tz=JST).strftime("%H:%M")
        count = counts[index]
        timeline.append({"ts": bucket_start, "count": count, "label": dt_label})

        sampled_ccu = _CCU_SAMPLES.get(bucket_start, 0)
        if 1793338000 <= bucket_start <= 1793345000 and sampled_ccu > 9:
            sampled_ccu = 0
        event_ccu = len(ccu_sessions_per_bucket[index])
        bucket_ccu = max(sampled_ccu, event_ccu)
        if index == TIMELINE_BUCKETS - 1 and now is None:
            bucket_ccu = max(bucket_ccu, live_ccu)
        ccu_timeline.append({
            "ts": bucket_start,
            "ccu": bucket_ccu,
            "count": bucket_ccu,
            "label": dt_label,
        })

    # 2. 30-minute buckets over the last 24 hours (48 buckets)
    hour_sec = 3600
    bucket_24_sec = HOURLY_MINUTES * 60
    end_h = int(current // bucket_24_sec) * bucket_24_sec + bucket_24_sec
    start_h = end_h - HOURLY_BUCKETS * bucket_24_sec
    hourly_counts = [0] * HOURLY_BUCKETS
    hourly_sub_sets: list[Dict[int, set[str]]] = [{} for _ in range(HOURLY_BUCKETS)]

    for event in accesses:
        if start_h <= event.ts < end_h:
            idx_h = int((event.ts - start_h) // bucket_24_sec)
            if 0 <= idx_h < HOURLY_BUCKETS:
                hourly_counts[idx_h] += 1
                if event.session:
                    if not (event.ts < _LEGACY_SUBRESOURCE_CUTOFF and event.session.startswith("s-")):
                        sub_b = int(event.ts // bucket_seconds) * bucket_seconds
                        s_set = hourly_sub_sets[idx_h].get(sub_b)
                        if s_set is None:
                            s_set = set()
                            hourly_sub_sets[idx_h][sub_b] = s_set
                        s_set.add(event.session)

    hourly_timeline = []
    ccu_hourly_timeline = []
    for idx_h in range(HOURLY_BUCKETS):
        b_start = start_h + idx_h * bucket_24_sec
        h_label = datetime.fromtimestamp(b_start, tz=JST).strftime("%H:%M")
        h_cnt = hourly_counts[idx_h]
        hourly_timeline.append({"ts": b_start, "count": h_cnt, "label": h_label})

        h_sub_sampled = 0
        has_sub_sample = False
        for sub_ts in range(b_start, b_start + bucket_24_sec, bucket_seconds):
            if sub_ts in _CCU_SAMPLES:
                has_sub_sample = True
            sub_val = _CCU_SAMPLES.get(sub_ts, 0)
            if sub_val > 0 and not (1793338000 <= sub_ts <= 1793345000 and sub_val > 9) and sub_val > h_sub_sampled:
                h_sub_sampled = sub_val
        if has_sub_sample:
            h_sampled = h_sub_sampled
        else:
            hour_key = (b_start // hour_sec) * hour_sec
            h_sampled = _CCU_HOURLY_SAMPLES.get(hour_key, 0)
            if 1793334400 <= hour_key <= 1793348800 and h_sampled > 9:
                h_sampled = 0
        max_sub_ev_ccu = max((len(s) for s in hourly_sub_sets[idx_h].values()), default=0)
        h_ccu = max(h_sampled, max_sub_ev_ccu)
        if idx_h == HOURLY_BUCKETS - 1 and now is None:
            h_ccu = max(h_ccu, live_ccu)
        ccu_hourly_timeline.append({
            "ts": b_start,
            "ccu": h_ccu,
            "count": h_ccu,
            "label": h_label,
        })

    peak_ccu = max(
        [live_ccu, _PEAK_CCU]
        + [b["ccu"] for b in ccu_timeline]
        + [b["ccu"] for b in ccu_hourly_timeline]
    )
    today_peak_ccu = max(
        [live_ccu]
        + [
            b["ccu"]
            for b in ccu_hourly_timeline
            if datetime.fromtimestamp(b["ts"], tz=JST).date() == today
        ]
    )

    # 3. 6-hour buckets (JST) over the last 30 days (MONTHLY_BUCKETS = 120)
    bucket_m_sec = MONTHLY_HOURS * 3600
    today_start_dt = current_dt.replace(hour=0, minute=0, second=0, microsecond=0)
    start_m_dt = today_start_dt - timedelta(days=29)
    start_m = int(start_m_dt.timestamp())
    end_m = int((today_start_dt + timedelta(days=1)).timestamp())
    monthly_counts = [0] * MONTHLY_BUCKETS
    monthly_sub_sets: list[Dict[int, set[str]]] = [{} for _ in range(MONTHLY_BUCKETS)]

    for event in accesses:
        if start_m <= event.ts < end_m:
            idx_d = int((event.ts - start_m) // bucket_m_sec)
            if 0 <= idx_d < MONTHLY_BUCKETS:
                monthly_counts[idx_d] += 1
                if event.session:
                    if not (event.ts < _LEGACY_SUBRESOURCE_CUTOFF and event.session.startswith("s-")):
                        sub_b = int(event.ts // bucket_seconds) * bucket_seconds
                        s_set = monthly_sub_sets[idx_d].get(sub_b)
                        if s_set is None:
                            s_set = set()
                            monthly_sub_sets[idx_d][sub_b] = s_set
                        s_set.add(event.session)

    monthly_timeline = []
    raw_monthly_ccu: list[int] = []
    monthly_meta: list[tuple[int, str]] = []
    for idx_d in range(MONTHLY_BUCKETS):
        d_dt = start_m_dt + timedelta(hours=idx_d * MONTHLY_HOURS)
        d_start = int(d_dt.timestamp())
        d_label = d_dt.strftime("%m/%d %H:00")
        d_cnt = monthly_counts[idx_d]
        monthly_timeline.append({"ts": d_start, "count": d_cnt, "label": d_label})

        # Collect per-hour representative CCU values in this 6-hour window
        # (using 75th-percentile of 5-min samples if available to suppress single-tick spikes)
        hourly_vals: list[int] = []
        for h_ts in range(d_start, d_start + bucket_m_sec, hour_sec):
            sub_vals: list[int] = []
            for sub_ts in range(h_ts, h_ts + hour_sec, bucket_seconds):
                sv = _CCU_SAMPLES.get(sub_ts, 0)
                if sv > 0 and not (1793338000 <= sub_ts <= 1793345000 and sv > 9):
                    sub_vals.append(sv)
            if sub_vals:
                sub_vals.sort()
                # 75th percentile (drops isolated 1-tick spikes when >= 3 samples exist)
                p75_idx = min(len(sub_vals) - 1, int((len(sub_vals) - 1) * 0.75))
                hv_rep = sub_vals[p75_idx]
            else:
                hv = _CCU_HOURLY_SAMPLES.get(h_ts, 0)
                if hv > 0 and not (1793334400 <= h_ts <= 1793348800 and hv > 9):
                    hv_rep = hv
                else:
                    hv_rep = 0
            # Include event-derived session count for this hour if no samples existed
            ev_h_vals = [
                len(s)
                for sub_b, s in monthly_sub_sets[idx_d].items()
                if h_ts <= sub_b < (h_ts + hour_sec)
            ]
            if ev_h_vals:
                hv_rep = max(hv_rep, max(ev_h_vals))
            if hv_rep > 0:
                hourly_vals.append(hv_rep)

        if hourly_vals:
            hourly_vals.sort()
            p75_d = min(len(hourly_vals) - 1, int((len(hourly_vals) - 1) * 0.75))
            d_ccu = hourly_vals[p75_d]
        else:
            d_ccu = 0
        if idx_d == MONTHLY_BUCKETS - 1 and now is None:
            d_ccu = max(d_ccu, live_ccu)
        raw_monthly_ccu.append(d_ccu)
        monthly_meta.append((d_start, d_label))

    # Apply gentle 3-point smoothing [0.2, 0.6, 0.2] on historical active buckets
    # to eliminate sawtooth oscillations while keeping the live bucket exact
    ccu_monthly_timeline = []
    for idx_d, (d_start, d_label) in enumerate(monthly_meta):
        cur_v = raw_monthly_ccu[idx_d]
        if 0 < idx_d < (MONTHLY_BUCKETS - 1) and cur_v > 0:
            prev_v = raw_monthly_ccu[idx_d - 1]
            next_v = raw_monthly_ccu[idx_d + 1]
            if prev_v > 0 and next_v > 0:
                smoothed = int(round(0.2 * prev_v + 0.6 * cur_v + 0.2 * next_v))
                cur_v = max(1, smoothed)
        ccu_monthly_timeline.append({
            "ts": d_start,
            "ccu": cur_v,
            "count": cur_v,
            "label": d_label,
        })

    storage_info = {"mode": "memory", "external": False}
    if _STORAGE_STATUS_HOOK is not None:
        try:
            storage_info = _STORAGE_STATUS_HOOK()
        except Exception:
            pass

    peers_list = [
        _normalize_origin_url(p)
        for p in (storage_info.get("peers") or [])
        if _normalize_origin_url(p)
    ]
    self_urls_raw = [
        _normalize_origin_url(p)
        for p in (storage_info.get("self_urls") or [])
        if _normalize_origin_url(p)
    ]
    cloud_run_self_urls = [u for u in self_urls_raw if ".cloud.run" in u]
    other_self_urls = [u for u in self_urls_raw if ".cloud.run" not in u]
    self_urls_list = list(dict.fromkeys(cloud_run_self_urls + other_self_urls))
    default_origin = (
        self_urls_list[0]
        if self_urls_list
        else (
            next((p for p in peers_list if ".cloud.run" in p), "")
            or ("https://miruhukaka.ai.studio" if "https://miruhukaka.ai.studio" in peers_list else (peers_list[0] if peers_list else "https://miruhukaka.ai.studio"))
        )
    )

    peer_status_map = storage_info.get("peer_status") if isinstance(storage_info.get("peer_status"), dict) else {}

    def _is_peer_suspended(url_str: str) -> bool:
        p_st = peer_status_map.get(url_str)
        return isinstance(p_st, dict) and p_st.get("status") == "suspended"

    # Build session -> origins map to infer origin for recent same-session events if unambiguous
    sess_origins_map: Dict[str, set[str]] = {}
    has_any_explicit_origin = False
    for ev in accesses:
        eo = _normalize_origin_url(getattr(ev, "origin", "") or "")
        if eo and not _is_peer_suspended(eo):
            has_any_explicit_origin = True
            if ev.session:
                sess_origins_map.setdefault(ev.session, set()).add(eo)
    for sdata in (_SESSIONS.values() if is_live_global else ()):
        so = _normalize_origin_url(str(sdata.get("origin") or ""))
        if so and not _is_peer_suspended(so):
            has_any_explicit_origin = True
            sid_k = str(sdata.get("session") or "")
            if sid_k:
                sess_origins_map.setdefault(sid_k, set()).add(so)

    unambiguous_sess_origin: Dict[str, str] = {}
    for sid_k, orig_set in sess_origins_map.items():
        if len(orig_set) == 1:
            unambiguous_sess_origin[sid_k] = next(iter(orig_set))
        elif len(orig_set) > 1:
            cr_origs = [o for o in orig_set if ".cloud.run" in o]
            if len(cr_origs) == 1:
                unambiguous_sess_origin[sid_k] = cr_origs[0]

    peer_counts: Counter = Counter()
    peer_last_access_ts: Dict[str, float] = {}
    for ev in accesses:
        if ev.state == "closed":
            continue
        orig = _normalize_origin_url(getattr(ev, "origin", "") or "")
        if not orig and ev.session:
            orig = unambiguous_sess_origin.get(ev.session, "")
        if not orig and not has_any_explicit_origin:
            orig = default_origin
        if not orig or _is_peer_suspended(orig):
            continue
        peer_counts[orig] += 1
        if float(ev.ts) > peer_last_access_ts.get(orig, 0.0):
            peer_last_access_ts[orig] = float(ev.ts)

    peer_ccu: Counter = Counter()
    for sdata in (_SESSIONS.values() if is_live_global else ()):
        if not _is_session_actively_present_locked(sdata, current):
            continue
        orig = _normalize_origin_url(str(sdata.get("origin") or "")) or default_origin
        if _is_peer_suspended(orig):
            continue
        peer_ccu[orig] += 1
        peer_last_access_ts[orig] = max(peer_last_access_ts.get(orig, 0.0), current)

    if is_live_global and live_ccu > sum(peer_ccu.values()):
        peer_ccu[default_origin] += (live_ccu - sum(peer_ccu.values()))
        peer_last_access_ts[default_origin] = max(peer_last_access_ts.get(default_origin, 0.0), current)

    if is_live_global:
        for cr_url in cloud_run_self_urls:
            if not _is_peer_suspended(cr_url):
                if peer_counts.get(cr_url, 0) <= 0:
                    peer_counts[cr_url] = max(1, int(peer_ccu.get(cr_url, 0)))
                peer_last_access_ts[cr_url] = max(peer_last_access_ts.get(cr_url, 0.0), current)

    for pu, ccu_val in peer_ccu.items():
        if ccu_val > 0 and peer_counts.get(pu, 0) < ccu_val:
            peer_counts[pu] = ccu_val

    all_peer_urls = list(dict.fromkeys(self_urls_list + peers_list + list(peer_counts.keys()) + list(peer_ccu.keys())))
    if not all_peer_urls:
        all_peer_urls = [default_origin]

    # 5-day inactivity filter: keep only peers with active CCU, active self .cloud.run URL, or visitor access within the last 5 days
    eligible_peers = [
        pu
        for pu in all_peer_urls
        if not _is_peer_suspended(pu)
        and (
            peer_ccu.get(pu, 0) > 0
            or (pu in cloud_run_self_urls and is_live_global)
            or (peer_counts.get(pu, 0) > 0 and peer_last_access_ts.get(pu, 0.0) >= inactive_cutoff)
        )
    ]

    # Filter peer_counts to only eligible active peers
    filtered_peer_counts = Counter({
        pu: max(peer_counts.get(pu, 0), 1 if (pu in cloud_run_self_urls and is_live_global) else 0)
        for pu in eligible_peers
        if peer_counts.get(pu, 0) > 0 or (pu in cloud_run_self_urls and is_live_global)
    })

    sorted_peers = sorted(
        eligible_peers,
        key=lambda u: (
            filtered_peer_counts.get(u, 0),
            peer_ccu.get(u, 0),
            u in cloud_run_self_urls,
            u in self_urls_list or u == default_origin,
        ),
        reverse=True,
    )

    peer_ranking = []
    for rank_idx, pu in enumerate(sorted_peers, start=1):
        p_meta = peer_status_map.get(pu) if isinstance(peer_status_map, dict) else None
        if cloud_run_self_urls:
            is_self = pu in cloud_run_self_urls
        else:
            is_self = pu in self_urls_list or (not self_urls_list and pu == default_origin)
        p_ccu_val = int(peer_ccu.get(pu, 0))
        p_acc_val = max(p_ccu_val, int(filtered_peer_counts.get(pu, 0)))
        meta_active = (
            isinstance(p_meta, dict)
            and p_meta.get("status") == "active"
            and (current - float(p_meta.get("last_sync_ts") or 0.0)) < 180.0
        )
        status_str = "active" if (is_self or p_ccu_val > 0 or meta_active or ".cloud.run" in pu and pu in self_urls_list) else "standby"
        peer_ranking.append({
            "rank": rank_idx,
            "url": pu,
            "ccu": p_ccu_val,
            "access_count": p_acc_val,
            "comm_count": p_acc_val,
            "last_access_ts": float(peer_last_access_ts.get(pu, 0.0)),
            "is_self": is_self,
            "status": status_str,
        })

    total_visitors = max(unique_sessions, len({ev.session for ev in accesses if ev.session}))
    if is_live_global:
        total_visitors = max(
            total_visitors,
            len(_VISITOR_SESSIONS),
            int(_PERSISTED_TOTAL_VISITORS),
        )
        unique_sessions = max(unique_sessions, total_visitors)
    # Do not synthesize page views from live CCU or unique visitors. PV is the
    # count of recorded navigation/access events; visitors are a separate metric.
    # Lifetime PV is based only on navigation-event counters. Do not mix in
    # live CCU, active sessions, or OpenChat communication estimates.
    if is_live_global:
        total_pv = max(
            int(_PERSISTED_TOTAL_PV),
            sum(
                max(int(_SERVICE_TOTALS.get(name, 0)), int(_SERVICE_TOTALS_FLOOR.get(name, 0)))
                for name in set(_SERVICE_TOTALS) | set(_SERVICE_TOTALS_FLOOR)
            ),
        )
    else:
        total_pv = len(accesses)

    return {
        "recorded_events": total_pv,
        "access_events": total_pv,
        "total_comm_count": max(cumulative_service_comm, total_service_comm),
        "total_pv": total_pv,
        "pv_method": "navigation_event_counter_v2",
        "pv_counter_persistent": bool(_PERSISTED_TOTAL_PV > 0),
        "today_accesses": today_accesses,
        "today_visitors": today_visitors,
        "total_visitors": total_visitors,
        "visitors": total_visitors,
        "unique_sessions": unique_sessions,
        "current_ccu": live_ccu,
        "peak_ccu": peak_ccu,
        "today_peak_ccu": today_peak_ccu,
        "ccu_method": "hybrid_sse_leader_v1",
        "ranking_inactive_days": RANKING_INACTIVE_DAYS,
        "service_counts": dict(service_counts.most_common()),
        "service_ccu": dict(service_ccu.most_common()),
        "service_ranking": service_ranking,
        "peer_counts": dict(filtered_peer_counts.most_common()),
        "peer_ccu": dict(peer_ccu.most_common()),
        "peer_ranking": peer_ranking,
        "timeline": timeline,
        "ccu_timeline": ccu_timeline,
        "hourly_timeline": hourly_timeline,
        "ccu_hourly_timeline": ccu_hourly_timeline,
        "monthly_timeline": monthly_timeline,
        "ccu_monthly_timeline": ccu_monthly_timeline,
        "window_minutes": TIMELINE_BUCKETS * TIMELINE_MINUTES,
        "timezone": "Asia/Tokyo",
        "scope": "external_persistent" if storage_info.get("external") else "since_server_start",
        "storage": storage_info,
    }


_SNAPSHOT_CACHE: dict | None = None
_SNAPSHOT_CACHE_TS: float = 0.0
_SNAPSHOT_CACHE_VERSION: int = -1
_SNAPSHOT_CACHE_TTL: float = 1.5
_STATS_AGG_CACHE: tuple[float, dict, list] | None = None
_STATS_AGG_TTL: float = 10.0


def build_snapshot_payload(force: bool = False) -> dict:
    global _SNAPSHOT_CACHE, _SNAPSHOT_CACHE_TS, _SNAPSHOT_CACHE_VERSION, _STATS_AGG_CACHE
    now = _now()
    if (
        not force
        and _SNAPSHOT_CACHE is not None
        and _SNAPSHOT_CACHE_VERSION == _STATE_VERSION
        and (now - _SNAPSHOT_CACHE_TS) < _SNAPSHOT_CACHE_TTL
    ):
        res = dict(_SNAPSHOT_CACHE)
        res["ts"] = now
        return res

    with _LOCK:
        if (
            not force
            and _SNAPSHOT_CACHE is not None
            and _SNAPSHOT_CACHE_VERSION == _STATE_VERSION
            and (now - _SNAPSHOT_CACHE_TS) < _SNAPSHOT_CACHE_TTL
        ):
            res = dict(_SNAPSHOT_CACHE)
            res["ts"] = now
            return res

        _prune(now)
        sessions = [
            {
                "session": s["session"],
                "service": s.get("service", "School Hub"),
                "path": s.get("path", "/"),
                "state": s.get("state", "active"),
                "ts": s.get("ts", 0.0),
                "origin": s.get("origin", ""),
            }
            for s in _SESSIONS.values()
            if _is_session_actively_present_locked(s, now)
        ]
        if (
            not force
            and _STATS_AGG_CACHE is not None
            and (now - _STATS_AGG_CACHE[0]) < _STATS_AGG_TTL
        ):
            stats_data = dict(_STATS_AGG_CACHE[1])
            events = _STATS_AGG_CACHE[2]
            live_service_ccu = _compute_service_ccu_locked(now)
            live_ccu = sum(live_service_ccu.values())
            stats_data["current_ccu"] = live_ccu
            stats_data["service_ccu"] = dict(live_service_ccu.most_common())
            # Keep lifetime PV exact even while the heavier timeline/ranking
            # aggregates are served from their short-lived cache.
            live_total_pv = max(
                int(_PERSISTED_TOTAL_PV),
                sum(
                    max(int(_SERVICE_TOTALS.get(name, 0)), int(_SERVICE_TOTALS_FLOOR.get(name, 0)))
                    for name in set(_SERVICE_TOTALS) | set(_SERVICE_TOTALS_FLOOR)
                ),
            )
            stats_data["total_pv"] = live_total_pv
            stats_data["recorded_events"] = live_total_pv
            stats_data["access_events"] = live_total_pv
            today_key_str = datetime.fromtimestamp(now, tz=JST).strftime("%Y-%m-%d")
            live_today_visitors = max(
                int(stats_data.get("today_visitors") or 0),
                len(_DAILY_VISITOR_SESSIONS.get(today_key_str, set())),
                int(_DAILY_VISITORS_FLOOR.get(today_key_str, 0)),
            )
            live_total_visitors = max(
                int(stats_data.get("total_visitors") or 0),
                len(_VISITOR_SESSIONS),
                int(_PERSISTED_TOTAL_VISITORS),
                live_today_visitors,
            )
            stats_data["today_visitors"] = live_today_visitors
            stats_data["total_visitors"] = live_total_visitors
            stats_data["visitors"] = live_total_visitors
            stats_data["unique_sessions"] = max(int(stats_data.get("unique_sessions") or 0), live_total_visitors)

            # Refresh peer_ccu and ranking ccu fields live so departures/switches show immediately
            default_orig = _get_default_self_origin() or "https://miruhukaka.ai.studio"
            live_peer_ccu: Counter = Counter()
            for s in sessions:
                p_orig = _normalize_origin_url(str(s.get("origin") or "")) or default_orig
                live_peer_ccu[p_orig] += 1
            stats_data["peer_ccu"] = dict(live_peer_ccu.most_common())
            if isinstance(stats_data.get("service_ranking"), list):
                stats_data["service_ranking"] = [
                    {**row, "ccu": int(live_service_ccu.get(row.get("service", ""), 0))}
                    for row in stats_data["service_ranking"]
                ]
            if isinstance(stats_data.get("peer_ranking"), list):
                stats_data["peer_ranking"] = [
                    {**row, "ccu": int(live_peer_ccu.get(row.get("url", ""), 0))}
                    for row in stats_data["peer_ranking"]
                ]
        else:
            stats_data = _aggregate_stats(list(_EVENTS))
            access_events = [e for e in _EVENTS if _is_access(e)]
            recent = access_events[-30:] if access_events else _EVENTS[-30:]
            events = [_json_event(event) for event in recent]
            _STATS_AGG_CACHE = (now, stats_data, events)

        live_active_count = len(sessions)
        stats_data["current_ccu"] = live_active_count
        payload = {
            "ok": True,
            "ttl": HEARTBEAT_TTL,
            "active_sessions": live_active_count,
            "sessions": sessions,
            "events": events,
            "stats": stats_data,
            "ts": now,
        }
        _SNAPSHOT_CACHE = payload
        _SNAPSHOT_CACHE_TS = now
        _SNAPSHOT_CACHE_VERSION = _STATE_VERSION
        return payload


@router.get("/health", include_in_schema=False)
async def health():
    with _LOCK:
        now = _now()
        _prune(now)
        live_cnt = sum(1 for item in _SESSIONS.values() if _is_session_actively_present_locked(item, now))
        storage_info = _STORAGE_STATUS_HOOK() if _STORAGE_STATUS_HOOK else {}
        return {
            "ok": True,
            "active_sessions": live_cnt,
            "peak_ccu": _PEAK_CCU,
            "ttl": HEARTBEAT_TTL,
            "recorded_events": len(_EVENTS),
            "storage": storage_info,
        }


@router.post("/heartbeat", include_in_schema=False)
async def heartbeat(request: Request):
    global _STATE_VERSION
    try:
        data = await request.json()
    except Exception:
        return JSONResponse({"ok": False, "error": "invalid_json"}, status_code=400)

    client_fp = extract_client_fp(request)
    cookie_sid = (request.cookies.get("sh_sid") or "").strip()[:100]
    body_sid = str(data.get("session") or "").strip()[:100]
    session = body_sid or cookie_sid or f"s-{uuid.uuid4().hex[:18]}"
    if not session:
        return JSONResponse({"ok": False, "error": "missing_session"}, status_code=400)
    path = str(data.get("path") or "/").strip()[:500]
    service = _normalize_service_name(str(data.get("service") or "School Hub"), path)
    state = str(data.get("state") or "active").strip()[:24]
    source = str(data.get("source") or "heartbeat").strip()[:40]
    tab = str(data.get("tab") or "").strip()[:64]
    include_stats = bool(data.get("include_stats"))

    req_origin = extract_request_origin(request, str(data.get("origin") or ""))

    now = _now()
    hook_args = None
    eff_svc = service
    eff_path = path
    eff_origin = req_origin
    eff_state = state

    with _LOCK:
        if cookie_sid and body_sid and cookie_sid != body_sid:
            old_c = _SESSIONS.pop(cookie_sid, None)
            if old_c and session not in _SESSIONS:
                old_c["session"] = session
                _SESSIONS[session] = old_c
            for ev in reversed(_EVENTS[-80:]):
                if ev.session == cookie_sid:
                    ev.session = session
                    if eff_origin and (not ev.origin or (".cloud.run" in eff_origin and ".cloud.run" not in ev.origin)):
                        ev.origin = eff_origin
        eff_svc, eff_path, eff_origin = _update_session_tab_locked(
            session,
            service,
            path,
            state,
            source,
            now,
            origin=req_origin,
            tab=tab,
            client_fp=client_fp,
        )
        eff_state = str(_SESSIONS.get(session, {}).get("state") or ("leaving" if state in ("closed", "leaving") else state))
        _STATE_VERSION += 1
        b5, max_ccu, by_svc = _record_ccu_locked(now)
        hook_args = (b5, max_ccu, by_svc)
        if state not in ("closed", "leaving"):
            recorded_now = False
            if source in ACCESS_SOURCES:
                if _can_record_access_locked(session, service, now, source=source, path=path):
                    _add_event(session, service, path, state, source, eff_origin)
                    recorded_now = True
            elif _can_record_comm_locked(session, service, now, path=path):
                eff_src = "home" if service == "School Hub" else "visit"
                _add_event(session, service, path, state, eff_src, eff_origin)
                recorded_now = True
            if not recorded_now and eff_origin and ".cloud.run" in eff_origin:
                has_cr_event = any(
                    ev.session == session and getattr(ev, "origin", "") == eff_origin
                    for ev in reversed(_EVENTS[-120:])
                )
                if not has_cr_event:
                    eff_src = source if source in ACCESS_SOURCES else ("home" if service == "School Hub" else "visit")
                    _add_event(session, service, path, state, eff_src, eff_origin)

    if _CCU_SAMPLE_HOOK is not None and hook_args is not None:
        try:
            _CCU_SAMPLE_HOOK(*hook_args)
        except Exception:
            pass

    _invoke_session_touch_hook(
        session,
        eff_svc,
        eff_path,
        eff_state,
        now,
        eff_origin,
    )

    payload = build_snapshot_payload() if include_stats else {"ok": True, "ts": now, "active_sessions": get_live_ccu(now)}
    payload["session"] = session
    resp = JSONResponse(payload)
    if cookie_sid != session:
        proto_hdr = (request.headers.get("x-forwarded-proto") or request.url.scheme or "https").split(",")[0].strip().lower()
        is_https = proto_hdr == "https"
        resp.set_cookie(
            "sh_sid",
            session,
            max_age=86400 * 30,
            path="/",
            samesite="none" if is_https else "lax",
            secure=is_https,
            partitioned=is_https,
            httponly=False,
        )
    return resp


@router.get("/snapshot", include_in_schema=False)
async def snapshot(request: Request):
    extract_request_origin(request)
    return build_snapshot_payload()


@router.get("/stats", include_in_schema=False)
async def stats(request: Request):
    extract_request_origin(request)
    with _LOCK:
        _prune()
        result = _aggregate_stats(list(_EVENTS))
    return {"ok": True, "stats": result}


_TRACKER_JS = r"""(function(){
  try {
    var curScript = document.currentScript || null;
    var forcedService = "";
    var realOrigin = "";
    try {
      if (typeof window.__SH_REAL_ORIGIN__ === "string" && window.__SH_REAL_ORIGIN__.indexOf("http") === 0) {
        realOrigin = window.__SH_REAL_ORIGIN__.replace(/\/+$/, "");
      }
      if (curScript && curScript.src) {
        var su = new URL(curScript.src, window.location.href);
        if (!realOrigin && su.origin && su.origin.indexOf("http") === 0) {
          realOrigin = su.origin;
        }
        forcedService = (su.searchParams.get("service") || "").trim();
      }
    } catch (_) {}
    if (!realOrigin && window.location && window.location.origin && window.location.origin.indexOf("http") === 0) {
      realOrigin = window.location.origin;
    }

    function matchService(rawPath, rawHost) {
      var p = (rawPath || "/").toLowerCase();
      var h = (rawHost || "").toLowerCase();
      if (p.indexOf("/minecraft") === 0 || p.indexOf("/eagler") === 0) return "マインクラフト(日本語版)";
      if (p.indexOf("/play") === 0 || p.indexOf("/bloxd") === 0 || p.indexOf("/proxy_subdomain/bloxd") === 0 || p.indexOf("/index/") === 0 || h.indexOf("bloxd") !== -1) return "Bloxd.io(安定)";
      if (p.indexOf("/deep") === 0 || p.indexOf("/diep") === 0 || p.indexOf("/deeeep") === 0 || h.indexOf("diep") !== -1 || h.indexOf("deeeep") !== -1) return "Diep.io";
      if (p.indexOf("/taiko") === 0 || p.indexOf("/songs/") === 0 || p.indexOf("/src/") === 0 || h.indexOf("taiko") !== -1) return "太鼓の達人(pc推奨)";
      if (p.indexOf("/youtube") === 0 || h.indexOf("youtube") !== -1) return "YouTube";
      if (p.indexOf("/wakame") === 0 || p.indexOf("/watch") === 0 || p.indexOf("/search") === 0 || p.indexOf("/channel") === 0 || p.indexOf("/hashtag") === 0 || p.indexOf("/playlist") === 0) return "わかめ\u3000ぷらす";
      if (p.indexOf("/twitch") === 0 || h.indexOf("twitch") !== -1) return "Twitch(安定)";
      if (p.indexOf("/spotify") === 0 || h.indexOf("spotify") !== -1) return "Spotify";
      if (p.indexOf("/instagram") === 0 || h.indexOf("instagram") !== -1) return "Instagram";
      if (p === "/line" || p.indexOf("/line/") === 0 || p === "/line-v2" || p.indexOf("/line-v2/") === 0) return "LINE";
      if (p === "/x" || p.indexOf("/x/") === 0 || p.indexOf("/twitter") === 0 || h.indexOf("twitter") !== -1) return "X";
      if (p.indexOf("/florr") === 0 || h.indexOf("florr") !== -1) return "Florr.io";
      if (p.indexOf("/cloudmoon") === 0 || p.indexOf("/run-site") === 0 || p.indexOf("/data/") === 0 || p.indexOf("/game/") === 0 || p.indexOf("/list/") === 0 || p.indexOf("/h5/") === 0 || p === "/ja" || p.indexOf("/ja/") === 0 || h.indexOf("cloudmoon") !== -1) return "CloudMoon";
      if (p.indexOf("/trump") === 0) return "トランプ (大富豪・ポーカー)";
      if (p.indexOf("/tiktok") === 0 || h.indexOf("tiktok") !== -1) return "TikTok";
      if (p === "/games" || p.indexOf("/games/") === 0) return "Unblocked Games";
      if (p.indexOf("/kazwire") === 0 || p === "/edu" || p.indexOf("/edu/") === 0) return "Kazwire";
      if (p.indexOf("/utopia") === 0 || p === "/service" || p.indexOf("/service/") === 0 || p === "/gams" || p.indexOf("/gams/") === 0) return "Utopia";
      if (p.indexOf("/interstellar") === 0 || p === "/a" || p === "/b" || p === "/c" || p === "/d" || p.indexOf("/a/") === 0 || p.indexOf("/b/") === 0 || p.indexOf("/c/") === 0 || p.indexOf("/d/") === 0) return "Interstellar";
      return "";
    }

    function detectService() {
      if (forcedService) return forcedService;
      try {
        var d = matchService(window.location.pathname, window.location.host);
        if (d) return d;
        if (window.parent && window.parent !== window && window.parent.location && window.parent.location.pathname) {
          var p = matchService(window.parent.location.pathname, window.parent.location.host);
          if (p) return p;
        }
      } catch (_) {}
      return "School Hub";
    }

    try {
      if (
        window.self !== window.top &&
        window.parent &&
        window.parent !== window.self &&
        window.parent.location &&
        window.parent.location.origin === window.location.origin &&
        (window.parent.__SH_ACTIVITY_TRACKER_RUNNING || window.parent.__SH_HUB_TRACKER_ACTIVE)
      ) {
        var parentSvc = matchService(window.parent.location.pathname, window.parent.location.host) || "School Hub";
        if (parentSvc === detectService()) return;
      }
    } catch (_) {}

    if (window.__SH_HUB_TRACKER_ACTIVE || window.__SH_ACTIVITY_TRACKER_RUNNING) return;
    window.__SH_HUB_TRACKER_ACTIVE = true;
    window.__SH_ACTIVITY_TRACKER_RUNNING = true;

    var SESSION_KEY = "schoolhub.currentActivity.session.v1";
    function getCookieSid() {
      try {
        var m = document.cookie.match(/(?:^|;\s*)sh_sid=([^;]+)/);
        return m ? decodeURIComponent(m[1]) : "";
      } catch (_) { return ""; }
    }
    var sid = window.__sh_sid || getCookieSid();
    if (!sid) {
      try { sid = localStorage.getItem("sh_sid") || localStorage.getItem(SESSION_KEY) || sessionStorage.getItem("sh_sid") || ""; } catch (_) {}
    }
    if (!sid) {
      sid = "s-" + (crypto.randomUUID ? crypto.randomUUID().replace(/-/g, "").slice(0, 18) : (Date.now().toString(16) + Math.random().toString(16).slice(2, 12)).slice(0, 18));
    }
    window.__sh_sid = sid;

    var tabId = window.__sh_tab_id || "";
    try {
      if (!tabId) tabId = sessionStorage.getItem("sh_tab_id") || "";
      if (!tabId) {
        tabId = "t-" + (crypto.randomUUID ? crypto.randomUUID().replace(/-/g, "").slice(0, 12) : (Date.now().toString(36) + Math.random().toString(36).slice(2, 8)));
        sessionStorage.setItem("sh_tab_id", tabId);
      }
    } catch (_) {
      if (!tabId) tabId = "t-main";
    }
    window.__sh_tab_id = tabId;

    var cookieSuffix = (realOrigin.indexOf("https://") === 0 || (window.location && window.location.protocol === "https:"))
      ? "; SameSite=None; Secure; Partitioned"
      : "; SameSite=Lax";
    function persistSid(val) {
      try {
        document.cookie = "sh_sid=" + encodeURIComponent(val) + "; path=/; max-age=2592000" + cookieSuffix;
        sessionStorage.setItem("sh_sid", val);
        localStorage.setItem("sh_sid", val);
        localStorage.setItem(SESSION_KEY, val);
      } catch (_) {}
    }
    persistSid(sid);

    var isInternalNav = false;
    document.addEventListener("click", function(ev) {
      var a = ev.target && ev.target.closest ? ev.target.closest("a[href]") : null;
      if (a && (!a.target || a.target === "_self") && !ev.ctrlKey && !ev.metaKey && !ev.shiftKey && !ev.altKey && ev.button === 0) {
        try {
          var dest = new URL(a.href, realOrigin || window.location.origin);
          if (dest.origin === (realOrigin || window.location.origin)) {
            isInternalNav = true;
            setTimeout(function() { isInternalNav = false; }, 4000);
          }
        } catch (_) {}
      }
    }, true);

    var fetchFn = (typeof window.__sh_origFetch === "function") ? window.__sh_origFetch : (typeof window.fetch === "function" ? window.fetch.bind(window) : null);
    var beaconFn = (typeof window.__sh_origSendBeacon === "function") ? window.__sh_origSendBeacon : (navigator && typeof navigator.sendBeacon === "function" ? navigator.sendBeacon.bind(navigator) : null);
    var lastHbAt = 0;

    function sendHb(state, source, keepalive) {
      var cSid = getCookieSid();
      if (cSid) {
        sid = cSid;
        window.__sh_sid = sid;
      }
      if (!sid) return;
      lastHbAt = Date.now();
      var svc = detectService();
      var pathStr = (window.location && window.location.pathname ? window.location.pathname : "/") + (window.location && window.location.search ? window.location.search : "");
      var payload = JSON.stringify({
        session: sid,
        tab: tabId,
        service: svc,
        path: pathStr,
        origin: realOrigin || (window.location ? window.location.origin : ""),
        state: state || (document.visibilityState === "visible" ? "active" : "idle"),
        source: source || "heartbeat",
        include_stats: false
      });
      var targetUrl = (realOrigin ? realOrigin : "") + "/activity/heartbeat";
      try {
        if (keepalive && beaconFn) {
          beaconFn(targetUrl, new Blob([payload], { type: "application/json" }));
          return;
        }
        if (fetchFn) {
          fetchFn(targetUrl, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: payload,
            keepalive: !!keepalive
          }).then(function(r) { return r && r.ok ? r.json() : null; }).then(function(d) {
            if (d && d.session && d.session !== sid) {
              sid = d.session;
              window.__sh_sid = sid;
              persistSid(sid);
            }
          }).catch(function() {});
        }
      } catch (_) {}
    }

    var initSvc = detectService();
    sendHb("active", initSvc === "School Hub" ? "home" : "visit", false);
    var lastPath = (window.location ? window.location.pathname + (window.location.search || "") : "/");
    setInterval(function() {
      var curPath = (window.location ? window.location.pathname + (window.location.search || "") : "/");
      var curSvc = detectService();
      if (curPath !== lastPath) {
        lastPath = curPath;
        sendHb(document.visibilityState === "visible" ? "active" : "idle", curSvc === "School Hub" ? "home" : "visit", false);
      } else {
        if (document.hidden && (Date.now() - lastHbAt) < 20000) return;
        sendHb(document.visibilityState === "visible" ? "active" : "idle", "heartbeat", false);
      }
    }, 6000);

    document.addEventListener("visibilitychange", function() {
      sendHb(document.visibilityState === "visible" ? "active" : "idle", "visibility", false);
    });
    window.addEventListener("pagehide", function() {
      if (!isInternalNav) sendHb("leaving", "visibility", true);
    });
  } catch (_) {}
})();
"""


@router.api_route("/tracker.js", methods=["GET", "HEAD"], include_in_schema=False)
async def tracker_js(request: Request):
    return Response(
        content=b"" if request.method == "HEAD" else _TRACKER_JS.encode("utf-8"),
        media_type="application/javascript; charset=utf-8",
        headers={
            "Cache-Control": "public, max-age=300",
            "Access-Control-Allow-Origin": "*",
        },
    )


@router.get("/stream", include_in_schema=False)
async def stream(request: Request):
    """Server-Sent Events (SSE) stream for low-latency live dashboard updates and real-time presence."""
    req_origin = extract_request_origin(request)
    sse_sid = (request.query_params.get("session") or request.cookies.get("sh_sid") or "").strip()[:100]
    raw_sse_tab = (request.query_params.get("tab") or "").strip()[:48]
    sse_own_tab = f"sse-{raw_sse_tab}"[:64] if raw_sse_tab else "sse-main"

    async def event_generator():
        last_ver = -1
        last_sent = 0.0
        last_keepalive = 0.0
        last_presence_refresh = 0.0
        if sse_sid:
            with _LOCK:
                existing = _SESSIONS.get(sse_sid)
                has_real = bool(
                    existing
                    and isinstance(existing.get("tabs"), dict)
                    and any(_is_real_browser_tab_id(k) for k in existing["tabs"].keys())
                )
            if not has_real:
                touch_session_activity(
                    session=sse_sid,
                    service="School Hub",
                    path="/",
                    state="active",
                    source="sse",
                    origin=req_origin,
                    tab=sse_own_tab,
                )
            last_presence_refresh = _now()
        try:
            while True:
                if await request.is_disconnected():
                    break
                now = _now()
                if sse_sid and (now - last_presence_refresh) >= 15.0:
                    last_presence_refresh = now
                    with _LOCK:
                        sdata = _SESSIONS.get(sse_sid)
                        if sdata is not None and str(sdata.get("state") or "") not in ("leaving", "closed"):
                            sdata["ts"] = now
                            tabs = sdata.get("tabs")
                            if isinstance(tabs, dict):
                                if sse_own_tab in tabs:
                                    tabs[sse_own_tab]["ts"] = now
                                elif raw_sse_tab and raw_sse_tab in tabs:
                                    tabs[raw_sse_tab]["ts"] = now
                cur_ver = _STATE_VERSION
                if last_ver == -1 or (cur_ver != last_ver and (now - last_sent) >= 2.0):
                    last_ver = cur_ver
                    last_sent = now
                    last_keepalive = now
                    payload = json.dumps(build_snapshot_payload(), ensure_ascii=False)
                    yield f"data: {payload}\n\n"
                elif (now - last_keepalive) >= 15.0:
                    last_keepalive = now
                    yield ": ping\n\n"
                await asyncio.sleep(0.5)
        finally:
            if sse_sid:
                with _LOCK:
                    sdata = _SESSIONS.get(sse_sid)
                    if sdata is not None and isinstance(sdata.get("tabs"), dict):
                        # Only remove/expire the SSE-owned placeholder tab; never kill real t-... tabs
                        # on SSE reconnect or internal navigation.
                        tabs = sdata["tabs"]
                        if sse_own_tab in tabs:
                            tabs.pop(sse_own_tab, None)
                            if not _sync_session_primary_from_tabs_locked(sdata, _now()):
                                _SESSIONS.pop(sse_sid, None)
                            _STATE_VERSION += 1

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.post("/sync", include_in_schema=False)
async def sync_peer(request: Request):
    """Cross-deployment direct peer synchronization endpoint."""
    try:
        data = await request.json()
    except Exception:
        return JSONResponse({"ok": False, "error": "invalid_json"}, status_code=400)
    if _PEER_SYNC_HOOK is not None:
        try:
            return await asyncio.to_thread(_PEER_SYNC_HOOK, data)
        except Exception as exc:
            return JSONResponse({"ok": False, "error": str(exc)}, status_code=500)
    return build_snapshot_payload()


__all__ = [
    "ACCESS_SOURCES",
    "Event",
    "HEARTBEAT_TTL",
    "RANKING_INACTIVE_DAYS",
    "RANKING_INACTIVE_TTL",
    "_aggregate_stats",
    "build_snapshot_payload",
    "extract_client_fp",
    "extract_request_origin",
    "get_live_ccu",
    "merge_external_state",
    "router",
    "touch_session_activity",
]
