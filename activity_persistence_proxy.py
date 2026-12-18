"""High-Speed Cross-Deployment External Persistence & Sync Engine for School Hub.

Synchronizes access events (アクセス回数), concurrent user time-series (同接推移),
and active sessions in real time across ANY Render / Cloud Run deployment target using:
1. Turso (libSQL) over Hrana HTTP v2 Pipeline API with 0.5s-2s bidirectional incremental sync.
2. Direct HTTPS Peer-to-Peer Sync (`/activity/sync`) with persistent connection pool
   across discovered URLs.
3. Local JSON fallback for offline development.
"""
from __future__ import annotations

import json
import os
import queue
import threading
import time
import urllib.parse
from dataclasses import asdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Set

import httpx

import current_activity as _activity
import turso_db

for _np_var in ("NO_PROXY", "no_proxy", "GLOBAL_AGENT_NO_PROXY"):
    _np_val = os.environ.get(_np_var, "")
    if "::1" in _np_val:
        os.environ[_np_var] = ",".join(
            p for p in _np_val.split(",") if p.strip() not in ("::1", "[::1]")
        )

_PRIMARY_HUB_URL = "https://miruhukaka.ai.studio"
_SECONDARY_HUB_URL = "https://chatwork.cloud.run"

_LOCAL_STORE = Path(__file__).resolve().parent / "activity_events.json"
_TURSO_STAGING_FILE = Path(os.getenv("TURSO_STAGING_PATH", "/tmp/maka_turso_staging.json"))
_ORIGINS_SEED_FILE = Path(__file__).resolve().parent / "activity_origins_seed.json"
_STATS_RESET_EPOCH: float = getattr(_activity, "_STATS_RESET_EPOCH", 1793344000.0)

_TURSO_WRITE_INTERVAL: float = max(30.0, float(os.getenv("TURSO_WRITE_INTERVAL_SEC", "180.0")))
_TURSO_READ_INTERVAL_ACTIVE: float = max(60.0, float(os.getenv("TURSO_READ_INTERVAL_ACTIVE_SEC", "900.0")))
_TURSO_READ_INTERVAL_IDLE: float = max(120.0, float(os.getenv("TURSO_READ_INTERVAL_IDLE_SEC", "1800.0")))
_TURSO_MAINT_INTERVAL: float = max(300.0, float(os.getenv("TURSO_MAINT_INTERVAL_SEC", "3600.0")))
_TURSO_BUFFER_FLUSH_COUNT: int = max(50, int(os.getenv("TURSO_BUFFER_FLUSH_COUNT", "200")))

_EVENT_QUEUE: "queue.Queue[_activity.Event]" = queue.Queue(maxsize=20000)
_CCU_QUEUE: "queue.Queue[tuple[int, int, dict]]" = queue.Queue(maxsize=5000)
_SESSION_QUEUE: "queue.Queue[tuple[str, str, str, str, float, str]]" = queue.Queue(maxsize=10000)
_DIRTY_CLOUD = threading.Event()
_WAKE_SYNC = threading.Event()

_TURSO_LOCK = threading.Lock()
_TURSO_ENABLED: bool = False
_LAST_TURSO_FAIL_TS: float = 0.0
_PEER_SYNC_ENABLED: bool = False
_LAST_TURSO_SYNC_TS: float = 0.0
_LAST_TURSO_READ_TS: float = 0.0
_LAST_TURSO_MAINT_TS: float = 0.0
_LAST_PEER_SYNC_TS: float = 0.0
_LAST_TURSO_EVENT_TS: float = 0.0
_LAST_TURSO_CCU_TS: float = 0.0
_LAST_LOCAL_SESS_PUSH: float = 0.0
_SYNC_COUNT: int = 0
_LOCAL_HIGH_WATER_PV: int = 0
_LAST_PUSHED_CCU: Dict[int, int] = {}
_LAST_PUSHED_VISITORS: tuple[int, str, int] = (0, "", 0)
_PUSHED_SESSION_STATE: Dict[str, tuple[str, str, str, str, float]] = {}

def _today_jst_str(now_ts: float | None = None) -> str:
    t = time.time() if now_ts is None else now_ts
    return datetime.fromtimestamp(t, tz=_activity.JST).strftime("%Y-%m-%d")

_SELF_URLS: Set[str] = set()
_HAS_EXPLICIT_PUBLIC_ORIGIN: bool = False
_KNOWN_PEERS: Set[str] = {
    _PRIMARY_HUB_URL,
    _SECONDARY_HUB_URL,
    "https://great.luhu.jp",
}
_SUSPENDED_PEERS: Set[str] = {
    "https://leftt-al1l.onrender.com",
    "https://leftt-fmdl.onrender.com",
    "https://leftt-kgc8.onrender.com",
}
_PEER_STATUS: Dict[str, dict] = {}
_LAST_PEER_SYNC_BY_URL: Dict[str, float] = {}
_KNOWN_EVENT_ORIGINS: Dict[str, str] = {}
_HTTP_CLIENT: Optional[httpx.Client] = None
_HTTP_LOCK = threading.Lock()


def _get_cloud_run_self_url() -> str:
    """Return the active .cloud.run self URL if one has been registered for this deployment."""
    for u in sorted(_SELF_URLS):
        if u.endswith(".cloud.run"):
            return u
    return ""


_PEER_NORM_CACHE: Dict[str, str] = {}


def _normalize_peer_url(raw_url: str) -> str:
    """Normalize a deployment origin URL, mapping internal Cloud Run hosts to the active .cloud.run origin (or miruhukaka.ai.studio) and rejecting test/local hosts."""
    if not raw_url or not isinstance(raw_url, str):
        return ""
    cached = _PEER_NORM_CACHE.get(raw_url)
    if cached is not None:
        return cached
    clean = raw_url.strip().rstrip("/")
    if not clean.startswith(("http://", "https://")):
        return ""
    try:
        parsed = urllib.parse.urlsplit(clean)
        host = (parsed.hostname or "").lower().rstrip(".")
        if (
            not host
            or "." not in host
            or host in ("127.0.0.1", "localhost", "0.0.0.0", "::1", "test", "testserver", "example.com", "test.example.com", "aaaaaa.cloud.run")
            or host.startswith(("10.", "192.168.", "172.16.", "172.17.", "172.18.", "172.19.", "198.51.100.", "ais-dev-"))
            or host.endswith((".internal", ".local", ".test", ".invalid", ".example.com", ".example.org", ".example.net", ".google.com", ".padlet.com"))
            or host in ("aistudio.google.com", "padlet.com", "google.com")
            or "hospitaldelninodif" in host
        ):
            if len(_PEER_NORM_CACHE) < 2048:
                _PEER_NORM_CACHE[raw_url] = ""
            return ""
        if host.startswith("untitled-hello-") and host.endswith(".run.app"):
            cr_self = _get_cloud_run_self_url()
            return cr_self if cr_self else "https://miruhukaka.ai.studio"
        scheme = "https" if (host.endswith((".onrender.com", ".ai.studio", ".cloud.run", ".run.app", ".luhu.jp")) or parsed.scheme == "https") else "http"
        if parsed.port and not ((scheme == "https" and parsed.port == 443) or (scheme == "http" and parsed.port == 80)):
            netloc = f"{host}:{parsed.port}"
        else:
            netloc = host
        res = f"{scheme}://{netloc}"
        if len(_PEER_NORM_CACHE) < 2048:
            _PEER_NORM_CACHE[raw_url] = res
        return res
    except Exception:
        return ""


def _load_origins_seed() -> None:
    try:
        if _ORIGINS_SEED_FILE.exists():
            raw = json.loads(_ORIGINS_SEED_FILE.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                for orig_url, id_list in raw.items():
                    norm_o = _normalize_peer_url(str(orig_url or ""))
                    if norm_o and isinstance(id_list, list):
                        for eid in id_list:
                            if eid:
                                _KNOWN_EVENT_ORIGINS[str(eid)] = norm_o
    except Exception:
        pass


_load_origins_seed()

for _env_url in (
    os.getenv("RENDER_EXTERNAL_URL", ""),
    os.getenv("PUBLIC_URL", ""),
    (f"https://{os.getenv('RENDER_EXTERNAL_HOSTNAME', '').strip()}" if os.getenv("RENDER_EXTERNAL_HOSTNAME") else ""),
):
    _norm = _normalize_peer_url(_env_url)
    if _norm:
        _SELF_URLS.add(_norm)
        _KNOWN_PEERS.add(_norm)
        _SUSPENDED_PEERS.discard(_norm)
        _HAS_EXPLICIT_PUBLIC_ORIGIN = True

for _peer in (os.getenv("SYNC_PEER_URLS", "") or "").split(","):
    _norm_p = _normalize_peer_url(_peer)
    if _norm_p and _norm_p not in _SUSPENDED_PEERS:
        _KNOWN_PEERS.add(_norm_p)


def register_public_origin(origin: str) -> None:
    """Record the public origin of the current deployment from incoming HTTP requests."""
    global _HAS_EXPLICIT_PUBLIC_ORIGIN
    if not origin or not isinstance(origin, str):
        return
    raw_clean = origin.strip().rstrip("/")
    try:
        raw_host = (urllib.parse.urlsplit(raw_clean).hostname or "").lower().rstrip(".")
    except Exception:
        raw_host = ""
    is_internal_run_app = raw_host.startswith("untitled-hello-") and raw_host.endswith(".run.app")
    if is_internal_run_app and _HAS_EXPLICIT_PUBLIC_ORIGIN:
        return
    normalized = _normalize_peer_url(origin)
    if not normalized:
        return
    if not is_internal_run_app:
        _HAS_EXPLICIT_PUBLIC_ORIGIN = True
        if normalized.endswith(".cloud.run") and "https://miruhukaka.ai.studio" in _SELF_URLS:
            _SELF_URLS.discard("https://miruhukaka.ai.studio")
    _SUSPENDED_PEERS.discard(normalized)
    _KNOWN_PEERS.add(normalized)
    if normalized not in _SELF_URLS:
        _SELF_URLS.add(normalized)
        _DIRTY_CLOUD.set()
        _WAKE_SYNC.set()


def _get_http_client() -> httpx.Client:
    global _HTTP_CLIENT
    with _HTTP_LOCK:
        if _HTTP_CLIENT is None or _HTTP_CLIENT.is_closed:
            _has_proxy = bool(
                os.environ.get("HTTPS_PROXY")
                or os.environ.get("HTTP_PROXY")
                or os.environ.get("https_proxy")
                or os.environ.get("http_proxy")
            )
            _limits = httpx.Limits(max_keepalive_connections=10, max_connections=20)
            _HTTP_CLIENT = httpx.Client(
                transport=(
                    None
                    if _has_proxy
                    else httpx.HTTPTransport(local_address="0.0.0.0", retries=1, limits=_limits)
                ),
                timeout=4.0,
                follow_redirects=True,
                limits=_limits,
            )
        return _HTTP_CLIENT


def _turso_ready() -> bool:
    """Return True if Turso is configured and not in failure backoff."""
    if not turso_db.is_configured():
        return False
    now = time.time()
    if _LAST_TURSO_FAIL_TS > 0.0 and (now - _LAST_TURSO_FAIL_TS) < 15.0:
        return False
    return True


def _ensure_db() -> bool:
    global _TURSO_ENABLED, _LAST_TURSO_FAIL_TS
    if not _turso_ready():
        return False
    with _TURSO_LOCK:
        try:
            legacy_pv_baseline = max(
                int(_LOCAL_HIGH_WATER_PV),
                sum(
                    max(int(_activity._SERVICE_TOTALS.get(k, 0)), int(_activity._SERVICE_TOTALS_FLOOR.get(k, 0)))
                    for k in set(_activity._SERVICE_TOTALS) | set(_activity._SERVICE_TOTALS_FLOOR)
                ),
            )
            turso_db.execute_batch([
                (
                    """
                    CREATE TABLE IF NOT EXISTS activity_events (
                        id TEXT PRIMARY KEY,
                        session TEXT NOT NULL,
                        service TEXT NOT NULL,
                        path TEXT NOT NULL,
                        state TEXT NOT NULL,
                        source TEXT NOT NULL,
                        ts DOUBLE PRECISION NOT NULL,
                        origin TEXT NOT NULL DEFAULT ''
                    )
                    """,
                    (),
                ),
                ("CREATE INDEX IF NOT EXISTS idx_activity_events_ts ON activity_events (ts)", ()),
                ("CREATE TABLE IF NOT EXISTS activity_pv_counters (counter_key TEXT PRIMARY KEY, value INTEGER NOT NULL)", ()),
                ("INSERT OR IGNORE INTO activity_pv_counters(counter_key, value) VALUES ('lifetime', ?)", (legacy_pv_baseline,)),
                (
                    """
                    CREATE TRIGGER IF NOT EXISTS trg_activity_events_pv_insert
                    AFTER INSERT ON activity_events
                    WHEN NEW.source IN ('home', 'visit', 'open') AND NEW.state <> 'closed'
                    BEGIN
                        UPDATE activity_pv_counters
                        SET value = value + 1
                        WHERE counter_key = 'lifetime';
                    END
                    """,
                    (),
                ),
                (
                    """
                    CREATE TABLE IF NOT EXISTS activity_ccu_samples (
                        bucket_ts INTEGER PRIMARY KEY,
                        max_ccu INTEGER NOT NULL,
                        by_service TEXT NOT NULL,
                        updated_ts DOUBLE PRECISION NOT NULL
                    )
                    """,
                    (),
                ),
                ("CREATE INDEX IF NOT EXISTS idx_activity_ccu_updated_ts ON activity_ccu_samples (updated_ts)", ()),
                (
                    """
                    CREATE TABLE IF NOT EXISTS activity_sessions (
                        session TEXT PRIMARY KEY,
                        service TEXT NOT NULL,
                        path TEXT NOT NULL,
                        state TEXT NOT NULL,
                        ts DOUBLE PRECISION NOT NULL,
                        origin TEXT NOT NULL DEFAULT ''
                    )
                    """,
                    (),
                ),
                ("CREATE INDEX IF NOT EXISTS idx_activity_sessions_ts ON activity_sessions (ts)", ()),
                (
                    """
                    CREATE TABLE IF NOT EXISTS activity_peers (
                        url TEXT PRIMARY KEY,
                        updated_ts DOUBLE PRECISION NOT NULL
                    )
                    """,
                    (),
                ),
                ("CREATE INDEX IF NOT EXISTS idx_activity_peers_updated_ts ON activity_peers (updated_ts)", ()),
            ])
            _TURSO_ENABLED = True
            _LAST_TURSO_FAIL_TS = 0.0
            return True
        except Exception as exc:
            _LAST_TURSO_FAIL_TS = time.time()
            turso_db.reset_client()
            print(f"[Activity persistence] Turso schema setup failed: {exc}", flush=True)
            return False


def _load_from_turso() -> tuple[List[_activity.Event], Dict[int, int], Dict[str, dict]]:
    global _LAST_TURSO_EVENT_TS, _LAST_TURSO_CCU_TS, _LAST_TURSO_FAIL_TS, _LAST_TURSO_READ_TS, _LAST_PUSHED_VISITORS
    if not _turso_ready():
        return [], {}, {}
    events: List[_activity.Event] = []
    ccu_samples: Dict[int, int] = {}
    sessions: Dict[str, dict] = {}
    now = time.time()
    cutoff = now - _activity.HEARTBEAT_TTL
    peer_cutoff = now - _activity.RANKING_INACTIVE_TTL
    ev_cutoff = max(_STATS_RESET_EPOCH, now - 5 * 86400.0)
    ccu_cutoff = int(max(_STATS_RESET_EPOCH, now - 31 * 86400.0))
    today_str = _today_jst_str(now)
    today_key = f"visitors:{today_str}"
    with _TURSO_LOCK:
        try:
            res_ev, res_ccu, res_sess, res_peers, res_pv = turso_db.execute_batch([
                (
                    "SELECT id, session, service, path, state, source, ts, COALESCE(origin, '') "
                    "FROM activity_events WHERE ts >= ? ORDER BY ts DESC LIMIT 12000",
                    (ev_cutoff,),
                ),
                (
                    "SELECT bucket_ts, max_ccu, updated_ts FROM activity_ccu_samples "
                    "WHERE bucket_ts >= ? AND max_ccu > 0",
                    (ccu_cutoff,),
                ),
                (
                    "SELECT session, service, path, state, ts, COALESCE(origin, '') FROM activity_sessions "
                    "WHERE state NOT IN ('leaving', 'closed') AND ts >= ?",
                    (cutoff,),
                ),
                (
                    "SELECT url FROM activity_peers WHERE updated_ts >= ?",
                    (peer_cutoff,),
                ),
                (
                    "SELECT counter_key, value FROM activity_pv_counters WHERE counter_key IN ('lifetime', 'total_visitors', ?)",
                    (today_key,),
                ),
            ])

            for row in reversed(res_ev.fetchall()):
                eid = str(row[0])
                orig = _normalize_peer_url(str(row[7] or "")) or _KNOWN_EVENT_ORIGINS.get(eid, "")
                if orig:
                    _KNOWN_EVENT_ORIGINS[eid] = orig
                ev = _activity.Event(
                    id=eid,
                    session=str(row[1]),
                    service=str(row[2]),
                    path=str(row[3]),
                    state=str(row[4]),
                    source=str(row[5]),
                    ts=float(row[6]),
                    origin=orig,
                )
                events.append(ev)
                if ev.ts > _LAST_TURSO_EVENT_TS:
                    _LAST_TURSO_EVENT_TS = ev.ts

            for row in res_ccu.fetchall():
                b_ts = int(row[0])
                val = int(row[1])
                if val > 0:
                    ccu_samples[b_ts] = val
                    if val > _LAST_PUSHED_CCU.get(b_ts, 0):
                        _LAST_PUSHED_CCU[b_ts] = val
                if float(row[2] or 0) > _LAST_TURSO_CCU_TS:
                    _LAST_TURSO_CCU_TS = float(row[2] or 0)
            _LAST_TURSO_READ_TS = now
            pv_map = {str(r[0]): int(r[1] or 0) for r in res_pv.fetchall()}
            if pv_map.get("lifetime", 0) > 0:
                _activity._PERSISTED_TOTAL_PV = max(int(_activity._PERSISTED_TOTAL_PV), pv_map["lifetime"])
            loaded_total_v = pv_map.get("total_visitors", 0)
            loaded_today_v = pv_map.get(today_key, 0)
            with _activity._LOCK:
                if loaded_total_v > _activity._PERSISTED_TOTAL_VISITORS:
                    _activity._PERSISTED_TOTAL_VISITORS = loaded_total_v
                if loaded_today_v > _activity._DAILY_VISITORS_FLOOR.get(today_str, 0):
                    _activity._DAILY_VISITORS_FLOOR[today_str] = loaded_today_v
            if loaded_total_v > 0 or loaded_today_v > 0:
                _LAST_PUSHED_VISITORS = (loaded_total_v, today_str, loaded_today_v)

            for row in res_sess.fetchall():
                sessions[str(row[0])] = {
                    "session": str(row[0]),
                    "service": str(row[1]),
                    "path": str(row[2]),
                    "state": str(row[3]),
                    "ts": float(row[4]),
                    "origin": _normalize_peer_url(str(row[5] or "")),
                }

            for row in res_peers.fetchall():
                u = _normalize_peer_url(str(row[0] or ""))
                if u and u not in _SUSPENDED_PEERS:
                    _KNOWN_PEERS.add(u)

            _LAST_TURSO_FAIL_TS = 0.0
        except Exception as exc:
            _LAST_TURSO_FAIL_TS = time.time()
            turso_db.reset_client()
            print(f"[Activity persistence] Turso load error: {exc}", flush=True)
    return events, ccu_samples, sessions


def _sync_turso_incremental(
    events_batch: List[_activity.Event],
    ccu_batch: List[tuple[int, int, dict]],
    sessions_batch: List[tuple],
) -> bool:
    """Low-read/write bidirectional Turso sync using HTTP pipeline."""
    global _TURSO_ENABLED, _LAST_TURSO_SYNC_TS, _LAST_TURSO_READ_TS, _LAST_TURSO_MAINT_TS
    global _LAST_TURSO_EVENT_TS, _LAST_TURSO_CCU_TS, _LAST_LOCAL_SESS_PUSH, _SYNC_COUNT, _LAST_TURSO_FAIL_TS
    global _LAST_PUSHED_VISITORS
    now = time.time()
    has_active_local = bool(events_batch or ccu_batch or sessions_batch)
    if not has_active_local:
        with _activity._LOCK:
            has_active_local = any(
                s.get("state") not in ("closed", "leaving") and float(s.get("ts") or 0.0) >= (now - _activity.HEARTBEAT_TTL)
                for s in _activity._SESSIONS.values()
            )
    # Turso reads are the expensive path (especially the active-session scan).
    # Navigation events are still written immediately; peer HTTPS sync carries live
    # state between deployments. Poll Turso only as a recovery/fallback channel.
    read_interval = _TURSO_READ_INTERVAL_ACTIVE if has_active_local else _TURSO_READ_INTERVAL_IDLE
    do_reads = (_LAST_TURSO_READ_TS == 0.0) or ((now - _LAST_TURSO_READ_TS) >= read_interval)
    do_maint = (now - _LAST_TURSO_MAINT_TS) >= _TURSO_MAINT_INTERVAL

    today_str = _today_jst_str(now)
    today_key = f"visitors:{today_str}"
    visitor_dirty = bool(getattr(_activity, "_VISITOR_STATE_DIRTY", False))
    cur_total_v = 0
    cur_today_v = 0
    if visitor_dirty or events_batch or sessions_batch or do_reads or do_maint:
        with _activity._LOCK:
            cur_total_v = max(
                int(_activity._PERSISTED_TOTAL_VISITORS),
                len(_activity._VISITOR_SESSIONS),
            )
            cur_today_v = max(
                int(_activity._DAILY_VISITORS_FLOOR.get(today_str, 0)),
                len(_activity._DAILY_VISITOR_SESSIONS.get(today_str, set())),
            )
    visitor_changed = bool(
        (cur_total_v > 0 or cur_today_v > 0)
        and (visitor_dirty or events_batch or sessions_batch)
        and (
            cur_total_v > _LAST_PUSHED_VISITORS[0]
            or _LAST_PUSHED_VISITORS[1] != today_str
            or cur_today_v > _LAST_PUSHED_VISITORS[2]
        )
    )

    if (
        not events_batch
        and not ccu_batch
        and not sessions_batch
        and not visitor_changed
        and not do_reads
        and not do_maint
        and _TURSO_ENABLED
    ):
        if visitor_dirty:
            _activity._VISITOR_STATE_DIRTY = False
        return True
    if not _turso_ready():
        return False

    with _TURSO_LOCK:
        try:
            did_write = False
            # 1. Push local communication events in batch
            if events_batch:
                acc_evs = [
                    (
                        ev.id,
                        ev.session,
                        ev.service,
                        ev.path,
                        ev.state,
                        ev.source,
                        ev.ts,
                        _normalize_peer_url(getattr(ev, "origin", "") or "") or _KNOWN_EVENT_ORIGINS.get(ev.id, ""),
                    )
                    for ev in events_batch
                    if ev.state != "closed"
                ]
                if acc_evs:
                    turso_db.executemany(
                        """
                        INSERT INTO activity_events(id, session, service, path, state, source, ts, origin)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT (id) DO UPDATE SET
                            origin = excluded.origin
                        WHERE activity_events.origin = '' AND excluded.origin <> ''
                        """,
                        acc_evs,
                    )
                    did_write = True

            # 2. Push ONLY dirty/lease-expired session updates (no unconditional 8s re-upserts!)
            if sessions_batch:
                to_upsert = [
                    (s[0], s[1], s[2], s[3], s[4], _normalize_peer_url(str(s[5] if len(s) > 5 else "")))
                    for s in sessions_batch
                ]
                if to_upsert:
                    turso_db.executemany(
                        """
                        INSERT INTO activity_sessions(session, service, path, state, ts, origin)
                        VALUES (?, ?, ?, ?, ?, ?)
                        ON CONFLICT (session) DO UPDATE SET
                            service = excluded.service,
                            path = excluded.path,
                            state = excluded.state,
                            ts = excluded.ts,
                            origin = CASE WHEN excluded.origin <> '' THEN excluded.origin ELSE activity_sessions.origin END
                        WHERE excluded.ts >= activity_sessions.ts
                        """,
                        to_upsert,
                    )
                    for row in to_upsert:
                        _PUSHED_SESSION_STATE[row[0]] = (row[1], row[2], row[3], row[5], float(row[4]))
                    _LAST_LOCAL_SESS_PUSH = now
                    did_write = True

            # 3. Push CCU samples ONLY when max_ccu strictly increased over last pushed value
            if ccu_batch:
                ccu_rows = [
                    (int(b_ts), int(max_ccu), json.dumps(by_svc, ensure_ascii=False), now)
                    for b_ts, max_ccu, by_svc in ccu_batch
                    if int(max_ccu) > _LAST_PUSHED_CCU.get(int(b_ts), 0)
                ]
                if ccu_rows:
                    turso_db.executemany(
                        """
                        INSERT INTO activity_ccu_samples(bucket_ts, max_ccu, by_service, updated_ts)
                        VALUES (?, ?, ?, ?)
                        ON CONFLICT (bucket_ts) DO UPDATE SET
                            max_ccu = MAX(activity_ccu_samples.max_ccu, excluded.max_ccu),
                            by_service = excluded.by_service,
                            updated_ts = excluded.updated_ts
                        """,
                        ccu_rows,
                    )
                    for b_ts_i, m_ccu_i, _, _ in ccu_rows:
                        _LAST_PUSHED_CCU[b_ts_i] = m_ccu_i
                    did_write = True

            # 3b. Push visitor high-water counters when dirty/changed
            if visitor_changed:
                turso_db.executemany(
                    """
                    INSERT INTO activity_pv_counters(counter_key, value)
                    VALUES (?, ?)
                    ON CONFLICT (counter_key) DO UPDATE SET
                        value = MAX(activity_pv_counters.value, excluded.value)
                    """,
                    [
                        ("total_visitors", int(cur_total_v)),
                        (today_key, int(cur_today_v)),
                    ],
                )
                _LAST_PUSHED_VISITORS = (int(cur_total_v), today_str, int(cur_today_v))
                did_write = True
            _activity._VISITOR_STATE_DIRTY = False

            if do_maint:
                _LAST_TURSO_MAINT_TS = now
                peer_upserts = []
                for self_url in list(_SELF_URLS):
                    norm_self = _normalize_peer_url(self_url)
                    if norm_self:
                        peer_upserts.append((
                            "INSERT INTO activity_peers(url, updated_ts) VALUES (?, ?) "
                            "ON CONFLICT (url) DO UPDATE SET updated_ts = excluded.updated_ts",
                            (norm_self, now),
                        ))
                if peer_upserts:
                    turso_db.execute_batch(peer_upserts)
                    did_write = True

            remote_events: List[_activity.Event] = []
            remote_sessions: Dict[str, dict] = {}
            remote_ccu: Dict[int, int] = {}

            # 4-6. Pull incremental events, active sessions, and CCU buckets only on the reduced read cadence (5m active / 15m idle)
            if do_reads or do_maint:
                _LAST_TURSO_READ_TS = now
                cutoff = now - _activity.HEARTBEAT_TTL
                closed_cutoff = now - max(_activity.HEARTBEAT_TTL * 2.0, 60.0)
                read_stmts: List[tuple[str, tuple]] = [
                    (
                        "SELECT id, session, service, path, state, source, ts, COALESCE(origin, '') "
                        "FROM activity_events WHERE ts > ? ORDER BY ts ASC LIMIT 2500",
                        (_LAST_TURSO_EVENT_TS,),
                    ),
                    (
                        "SELECT session, service, path, state, ts, COALESCE(origin, '') FROM activity_sessions "
                        "WHERE ts >= ?",
                        (closed_cutoff,),
                    ),
                    (
                        "SELECT bucket_ts, max_ccu, updated_ts FROM activity_ccu_samples WHERE updated_ts > ? AND max_ccu > 0",
                        (_LAST_TURSO_CCU_TS,),
                    ),
                    (
                        "SELECT counter_key, value FROM activity_pv_counters WHERE counter_key IN ('lifetime', 'total_visitors', ?)",
                        (today_key,),
                    ),
                ]
                if do_maint:
                    read_stmts.extend([
                        ("DELETE FROM activity_peers WHERE updated_ts < ?", (now - _activity.RANKING_INACTIVE_TTL,)),
                        ("SELECT url FROM activity_peers WHERE updated_ts >= ?", (now - _activity.RANKING_INACTIVE_TTL,)),
                        ("DELETE FROM activity_sessions WHERE ts < ?", (now - max(_activity.HEARTBEAT_TTL * 2.5, 90.0),)),
                        ("DELETE FROM activity_events WHERE ts < ?", (now - 7 * 86400.0,)),
                    ])

                read_results = turso_db.execute_batch(read_stmts)
                res_ev, res_sess, res_ccu, res_pv = read_results[0], read_results[1], read_results[2], read_results[3]
                pv_map = {str(r[0]): int(r[1] or 0) for r in res_pv.fetchall()}
                if pv_map.get("lifetime", 0) > 0:
                    _activity._PERSISTED_TOTAL_PV = max(int(_activity._PERSISTED_TOTAL_PV), pv_map["lifetime"])
                rem_total_v = pv_map.get("total_visitors", 0)
                rem_today_v = pv_map.get(today_key, 0)
                if rem_total_v > 0 or rem_today_v > 0:
                    _activity.merge_external_state(
                        daily_visitors_floor={today_str: rem_today_v} if rem_today_v > 0 else None,
                        total_visitors_floor=rem_total_v,
                    )
                    prev_today_pushed = _LAST_PUSHED_VISITORS[2] if _LAST_PUSHED_VISITORS[1] == today_str else 0
                    if rem_total_v > _LAST_PUSHED_VISITORS[0] or rem_today_v > prev_today_pushed:
                        _LAST_PUSHED_VISITORS = (
                            max(_LAST_PUSHED_VISITORS[0], rem_total_v),
                            today_str,
                            max(prev_today_pushed, rem_today_v),
                        )

                for row in res_ev.fetchall():
                    eid = str(row[0])
                    orig = _normalize_peer_url(str(row[7] or "")) or _KNOWN_EVENT_ORIGINS.get(eid, "")
                    if orig:
                        _KNOWN_EVENT_ORIGINS[eid] = orig
                    ev = _activity.Event(
                        id=eid,
                        session=str(row[1]),
                        service=str(row[2]),
                        path=str(row[3]),
                        state=str(row[4]),
                        source=str(row[5]),
                        ts=float(row[6]),
                        origin=orig,
                    )
                    remote_events.append(ev)
                    if ev.ts > _LAST_TURSO_EVENT_TS:
                        _LAST_TURSO_EVENT_TS = ev.ts

                for row in res_sess.fetchall():
                    s_state = str(row[3])
                    s_ts = float(row[4])
                    if s_state not in ("leaving", "closed") and s_ts < cutoff:
                        continue
                    remote_sessions[str(row[0])] = {
                        "session": str(row[0]),
                        "service": str(row[1]),
                        "path": str(row[2]),
                        "state": s_state,
                        "ts": s_ts,
                        "origin": _normalize_peer_url(str(row[5] or "")),
                    }

                for row in res_ccu.fetchall():
                    b_ts = int(row[0])
                    val = int(row[1])
                    remote_ccu[b_ts] = val
                    if val > _LAST_PUSHED_CCU.get(b_ts, 0):
                        _LAST_PUSHED_CCU[b_ts] = val
                    if float(row[2] or 0) > _LAST_TURSO_CCU_TS:
                        _LAST_TURSO_CCU_TS = float(row[2] or 0)

                if do_maint:
                    for row in read_results[5].fetchall():
                        u = _normalize_peer_url(str(row[0] or ""))
                        if u and u not in _SUSPENDED_PEERS:
                            _KNOWN_PEERS.add(u)

                if remote_events or remote_sessions or remote_ccu:
                    _activity.merge_external_state(
                        events=remote_events,
                        sessions=remote_sessions,
                        ccu_samples=remote_ccu,
                    )

            _TURSO_ENABLED = True
            _LAST_TURSO_SYNC_TS = now
            _LAST_TURSO_FAIL_TS = 0.0
            if did_write or remote_events:
                _SYNC_COUNT += 1
            return True
        except Exception as exc:
            _LAST_TURSO_FAIL_TS = time.time()
            turso_db.reset_client()
            print(f"[Activity persistence] Turso sync error: {exc}", flush=True)
            return False


def _build_sync_packet(since_ts: float = 0.0) -> dict:
    cutoff = max(since_ts, time.time() - 3600 * 24)
    with _activity._LOCK:
        tail_events = _activity._EVENTS[-400:]
        for e in tail_events:
            eo = _normalize_peer_url(getattr(e, "origin", "") or "")
            if eo:
                _KNOWN_EVENT_ORIGINS[e.id] = eo
            elif e.id in _KNOWN_EVENT_ORIGINS:
                e.origin = _KNOWN_EVENT_ORIGINS[e.id]
        evs = [
            asdict(e)
            for e in tail_events
            if e.ts >= cutoff and e.state != "closed"
        ][-200:]
        today_str = _today_jst_str()
        today_sids = sorted(_activity._DAILY_VISITOR_SESSIONS.get(today_str, set()))[-5000:]
        daily_floors = {
            str(k): int(v)
            for k, v in _activity._DAILY_VISITORS_FLOOR.items()
            if int(v or 0) > 0
        }
        total_v_floor = max(
            int(_activity._PERSISTED_TOTAL_VISITORS),
            len(_activity._VISITOR_SESSIONS),
        )
        return {
            "ok": True,
            "ts": time.time(),
            "reset_epoch": _STATS_RESET_EPOCH,
            "self_urls": sorted(p for p in (_normalize_peer_url(u) for u in _SELF_URLS) if p),
            "peers": sorted(p for p in (_normalize_peer_url(u) for u in _KNOWN_PEERS) if p and p not in _SUSPENDED_PEERS),
            "peak_ccu": _activity._PEAK_CCU,
            "service_totals": dict(_activity._SERVICE_TOTALS),
            "service_last_ts": dict(_activity._SERVICE_LAST_TS),
            "today_visitor_sessions": {today_str: today_sids} if today_sids else {},
            "daily_visitors_floor": daily_floors,
            "total_visitors_floor": total_v_floor,
            "events": evs,
            "sessions": {
                sid: {k: v for k, v in sdata.items() if k != "_local"}
                for sid, sdata in _activity._SESSIONS.items()
            },
            "closed_sessions": dict(_activity._CLOSED_SESSIONS),
            "ccu_samples": {str(k): int(v) for k, v in _activity._CCU_SAMPLES.items() if int(v) > 0},
            "ccu_hourly_samples": {str(k): int(v) for k, v in _activity._CCU_HOURLY_SAMPLES.items() if int(v) > 0},
        }


def _apply_sync_packet(data: dict) -> None:
    if not isinstance(data, dict):
        return
    now = time.time()
    sender_urls = [
        _normalize_peer_url(str(u or ""))
        for u in (data.get("self_urls") or [])
        if _normalize_peer_url(str(u or ""))
    ]
    for su in sender_urls:
        _SUSPENDED_PEERS.discard(su)
        _KNOWN_PEERS.add(su)
        prev_st = _PEER_STATUS.get(su) or {}
        _PEER_STATUS[su] = {
            "url": su,
            "status": "active",
            "last_sync_ts": now,
            "sync_count": int(prev_st.get("sync_count") or 0) + 1,
        }
    for u in data.get("peers") or []:
        norm_u = _normalize_peer_url(str(u or ""))
        if norm_u and norm_u not in _SUSPENDED_PEERS:
            _KNOWN_PEERS.add(norm_u)

    incoming_reset_epoch = float(data.get("reset_epoch") or 0.0)
    raw_events = data.get("events") or []
    evs = []
    new_incoming_evs = []
    with _activity._LOCK:
        existing_ids = set(_activity._EVENT_IDS)
    for item in raw_events:
        if isinstance(item, dict) and "id" in item and "ts" in item:
            if float(item["ts"]) < _STATS_RESET_EPOCH:
                continue
            eid = str(item["id"])
            orig = _normalize_peer_url(str(item.get("origin") or "")) or _KNOWN_EVENT_ORIGINS.get(eid, "")
            if orig:
                _KNOWN_EVENT_ORIGINS[eid] = orig
            ev_obj = _activity.Event(
                id=eid,
                session=str(item.get("session") or ""),
                service=str(item.get("service") or "School Hub"),
                path=str(item.get("path") or "/"),
                state=str(item.get("state") or "active"),
                source=str(item.get("source") or "visit"),
                ts=float(item["ts"]),
                origin=orig,
            )
            evs.append(ev_obj)
            if eid not in existing_ids and ev_obj.state != "closed":
                new_incoming_evs.append(ev_obj)
    c5 = {int(k): int(v) for k, v in (data.get("ccu_samples") or {}).items() if int(v or 0) > 0 and int(k) >= _STATS_RESET_EPOCH}
    c1 = {int(k): int(v) for k, v in (data.get("ccu_hourly_samples") or {}).items() if int(v or 0) > 0 and int(k) >= _STATS_RESET_EPOCH}
    raw_pk = int(data.get("peak_ccu") or 0)
    pk = (raw_pk if raw_pk > 0 else 0) if incoming_reset_epoch >= _STATS_RESET_EPOCH else 0
    raw_sess = data.get("sessions") if isinstance(data.get("sessions"), dict) else {}
    sender_default_orig = sender_urls[0] if len(sender_urls) == 1 else ""
    sess = {}
    for sid, sdata in raw_sess.items():
        if isinstance(sdata, dict):
            s_copy = dict(sdata)
            s_orig = _normalize_peer_url(str(s_copy.get("origin") or "")) or sender_default_orig
            s_copy["origin"] = s_orig
            sess[str(sid)] = s_copy
    closed = {
        str(k): float(v)
        for k, v in (data.get("closed_sessions") or {}).items()
        if isinstance(v, (int, float))
    }
    svc_totals = {}
    if incoming_reset_epoch >= _STATS_RESET_EPOCH:
        svc_totals = {
            str(k): int(v)
            for k, v in (data.get("service_totals") or {}).items()
            if int(v or 0) > 0
        }
    svc_last_ts = {
        str(k): float(v)
        for k, v in (data.get("service_last_ts") or {}).items()
        if float(v or 0.0) >= _STATS_RESET_EPOCH
    }
    daily_visitor_sessions = {}
    daily_visitors_floor = {}
    total_visitors_floor = 0
    if incoming_reset_epoch == 0.0 or incoming_reset_epoch >= _STATS_RESET_EPOCH:
        raw_dvs = data.get("today_visitor_sessions")
        if isinstance(raw_dvs, dict):
            for dk, sids in raw_dvs.items():
                if isinstance(sids, list):
                    daily_visitor_sessions[str(dk)] = [str(s) for s in sids if s]
        raw_dfl = data.get("daily_visitors_floor")
        if isinstance(raw_dfl, dict):
            for dk, cnt in raw_dfl.items():
                if int(cnt or 0) > 0:
                    daily_visitors_floor[str(dk)] = int(cnt)
        total_visitors_floor = int(data.get("total_visitors_floor") or 0)
    changed = _activity.merge_external_state(
        events=evs,
        sessions=sess,
        closed_sessions=closed,
        ccu_samples=c5,
        ccu_hourly_samples=c1,
        peak_ccu=pk,
        service_totals=svc_totals,
        service_last_ts=svc_last_ts,
        daily_visitor_sessions=daily_visitor_sessions,
        daily_visitors_floor=daily_visitors_floor,
        total_visitors_floor=total_visitors_floor,
        reset_epoch=incoming_reset_epoch,
    )
    if changed and new_incoming_evs:
        for ev in new_incoming_evs:
            try:
                _EVENT_QUEUE.put_nowait(ev)
            except queue.Full:
                break


def _handle_incoming_peer_sync(data: dict) -> dict:
    """Handle POST /activity/sync from another Render deployment."""
    global _PEER_SYNC_ENABLED, _LAST_PEER_SYNC_TS, _SYNC_COUNT
    _apply_sync_packet(data)
    _PEER_SYNC_ENABLED = True
    _LAST_PEER_SYNC_TS = time.time()
    _SYNC_COUNT += 1
    since_ts = float(data.get("since_ts") or 0.0)
    return _build_sync_packet(since_ts=since_ts)


def _sync_with_remote_peers() -> bool:
    """Directly synchronize state over HTTPS with all known Render deployments."""
    global _PEER_SYNC_ENABLED, _LAST_PEER_SYNC_TS, _SYNC_COUNT
    norm_self = {_normalize_peer_url(u) for u in _SELF_URLS if _normalize_peer_url(u)}
    targets = [
        p
        for p in sorted({_normalize_peer_url(u) for u in _KNOWN_PEERS})
        if p and p not in norm_self and p not in _SUSPENDED_PEERS
    ]
    if not targets:
        return False
    any_ok = False
    client = _get_http_client()
    for peer in targets[:8]:
        peer_since = max(0.0, _LAST_PEER_SYNC_BY_URL.get(peer, 0.0) - 30.0)
        packet = _build_sync_packet(since_ts=peer_since)
        packet["since_ts"] = peer_since
        try:
            resp = client.post(f"{peer}/activity/sync", json=packet, timeout=2.5)
            if resp.status_code == 200:
                reply = resp.json()
                if isinstance(reply, dict) and reply.get("ok"):
                    now = time.time()
                    prev_st = _PEER_STATUS.get(peer) or {}
                    _PEER_STATUS[peer] = {
                        "url": peer,
                        "status": "active",
                        "last_sync_ts": now,
                        "sync_count": int(prev_st.get("sync_count") or 0) + 1,
                    }
                    _LAST_PEER_SYNC_BY_URL[peer] = now
                    _apply_sync_packet(reply)
                    _PEER_SYNC_ENABLED = True
                    _LAST_PEER_SYNC_TS = now
                    _SYNC_COUNT += 1
                    any_ok = True
            elif resp.status_code == 503:
                routing_hdr = (resp.headers.get("x-render-routing") or "").lower()
                if "suspend" in routing_hdr or "no-server" in routing_hdr:
                    _SUSPENDED_PEERS.add(peer)
                    _KNOWN_PEERS.discard(peer)
                    _PEER_STATUS[peer] = {
                        "url": peer,
                        "status": "suspended",
                        "last_sync_ts": 0.0,
                        "sync_count": 0,
                    }
        except Exception:
            continue
    return any_ok


def _load_local_bundle() -> tuple[
    List[_activity.Event],
    Dict[int, int],
    Dict[int, int],
    int,
    Dict[str, int],
    Dict[str, float],
    Dict[str, List[str]],
    Dict[str, int],
    int,
]:
    try:
        if not _LOCAL_STORE.exists():
            return [], {}, {}, 0, {}, {}, {}, {}, 0
        raw = json.loads(_LOCAL_STORE.read_text(encoding="utf-8"))
        if isinstance(raw, list):
            evs = []
            for item in raw:
                if isinstance(item, dict) and "id" in item and "ts" in item:
                    eid = str(item["id"])
                    orig = _normalize_peer_url(str(item.get("origin") or "")) or _KNOWN_EVENT_ORIGINS.get(eid, "")
                    if orig:
                        _KNOWN_EVENT_ORIGINS[eid] = orig
                    evs.append(_activity.Event(**{**item, "origin": orig}))
            return evs, {}, {}, 0, {}, {}, {}, {}, 0
        if isinstance(raw, dict):
            if float(raw.get("reset_epoch") or 0.0) < _STATS_RESET_EPOCH:
                return [], {}, {}, 0, {}, {}, {}, {}, 0
            evs = []
            norm_peer = _normalize_peer_url
            known_origins = _KNOWN_EVENT_ORIGINS
            ev_cls = _activity.Event
            for item in raw.get("events") or []:
                if isinstance(item, dict) and "id" in item and "ts" in item:
                    ts_val = float(item["ts"])
                    if ts_val < _STATS_RESET_EPOCH:
                        continue
                    eid = str(item["id"])
                    raw_orig = item.get("origin")
                    orig = (norm_peer(str(raw_orig)) if raw_orig else "") or known_origins.get(eid, "")
                    if orig:
                        known_origins[eid] = orig
                    evs.append(
                        ev_cls(
                            id=eid,
                            session=str(item.get("session") or ""),
                            service=str(item.get("service") or ""),
                            path=str(item.get("path") or "/"),
                            state=str(item.get("state") or "active"),
                            source=str(item.get("source") or ""),
                            ts=ts_val,
                            origin=orig,
                        )
                    )
            c5 = {int(k): int(v) for k, v in (raw.get("ccu_samples") or {}).items() if int(v or 0) > 0 and int(k) >= _STATS_RESET_EPOCH}
            c1 = {int(k): int(v) for k, v in (raw.get("ccu_hourly_samples") or {}).items() if int(v or 0) > 0 and int(k) >= _STATS_RESET_EPOCH}
            raw_pk = int(raw.get("peak_ccu") or 0)
            pk = (raw_pk if raw_pk > 0 else 0) if evs else 0
            svc_totals = {str(k): int(v) for k, v in (raw.get("service_totals") or {}).items() if int(v or 0) > 0}
            svc_last_ts = {str(k): float(v) for k, v in (raw.get("service_last_ts") or {}).items() if float(v or 0.0) >= _STATS_RESET_EPOCH}
            daily_v_sessions = {
                str(dk): [str(s) for s in sids if s]
                for dk, sids in (raw.get("daily_visitor_sessions") or {}).items()
                if isinstance(sids, list)
            }
            daily_v_floor = {
                str(dk): int(cnt)
                for dk, cnt in (raw.get("daily_visitors_floor") or {}).items()
                if int(cnt or 0) > 0
            }
            total_v_floor = int(raw.get("total_visitors_floor") or 0)
            global _LOCAL_HIGH_WATER_PV
            loc_pv = max(len(evs), sum(svc_totals.values()))
            if loc_pv > _LOCAL_HIGH_WATER_PV:
                _LOCAL_HIGH_WATER_PV = loc_pv
            return evs, c5, c1, pk, svc_totals, svc_last_ts, daily_v_sessions, daily_v_floor, total_v_floor
    except Exception:
        pass
    return [], {}, {}, 0, {}, {}, {}, {}, 0


def _load_local() -> tuple[List[_activity.Event], Dict[int, int], Dict[int, int], int, Dict[str, int], Dict[str, float]]:
    evs, c5, c1, pk, svc_totals, svc_last_ts, _, _, _ = _load_local_bundle()
    return evs, c5, c1, pk, svc_totals, svc_last_ts


def _save_local() -> None:
    global _LOCAL_HIGH_WATER_PV
    try:
        today_str = _today_jst_str()
        yday_str = (datetime.fromtimestamp(time.time(), tz=_activity.JST) - timedelta(days=1)).strftime("%Y-%m-%d")
        with _activity._LOCK:
            tail_evs = list(_activity._EVENTS[-12000:])
            peak_ccu = _activity._PEAK_CCU
            svc_totals = dict(_activity._SERVICE_TOTALS)
            svc_last_ts = dict(_activity._SERVICE_LAST_TS)
            ccu_samples = {str(k): int(v) for k, v in _activity._CCU_SAMPLES.items() if int(v) > 0}
            ccu_hourly_samples = {str(k): int(v) for k, v in _activity._CCU_HOURLY_SAMPLES.items() if int(v) > 0}
            total_v_floor = max(int(_activity._PERSISTED_TOTAL_VISITORS), len(_activity._VISITOR_SESSIONS))
            daily_v_floor = {
                str(k): int(v)
                for k, v in _activity._DAILY_VISITORS_FLOOR.items()
                if int(v or 0) > 0
            }
            daily_v_sessions = {
                dk: sorted(_activity._DAILY_VISITOR_SESSIONS.get(dk, set()))[-10000:]
                for dk in (yday_str, today_str)
                if _activity._DAILY_VISITOR_SESSIONS.get(dk)
            }

        for e in tail_evs:
            eo = _normalize_peer_url(getattr(e, "origin", "") or "")
            if eo:
                _KNOWN_EVENT_ORIGINS[e.id] = eo
            elif e.id in _KNOWN_EVENT_ORIGINS:
                e.origin = _KNOWN_EVENT_ORIGINS[e.id]
        valid_evs = [e for e in tail_evs if e.state != "closed"]
        merged_evs = sorted(valid_evs[-10000:], key=lambda x: x.ts)
        current_pv = max(len(merged_evs), sum(int(v or 0) for v in svc_totals.values()))
        if _LOCAL_HIGH_WATER_PV == 0 and _LOCAL_STORE.exists():
            try:
                disk_evs, _, _, _, disk_totals, _ = _load_local()
                _LOCAL_HIGH_WATER_PV = max(_LOCAL_HIGH_WATER_PV, len(disk_evs), sum(disk_totals.values()))
            except Exception:
                pass
        if current_pv == 0 or current_pv < _LOCAL_HIGH_WATER_PV:
            return
        data = {
            "updated_at": time.time(),
            "reset_epoch": _STATS_RESET_EPOCH,
            "peak_ccu": peak_ccu,
            "service_totals": svc_totals,
            "service_last_ts": svc_last_ts,
            "total_visitors_floor": total_v_floor,
            "daily_visitors_floor": daily_v_floor,
            "daily_visitor_sessions": daily_v_sessions,
            "events": [asdict(e) for e in merged_evs],
            "ccu_samples": ccu_samples,
            "ccu_hourly_samples": ccu_hourly_samples,
        }
        tmp = _LOCAL_STORE.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
        tmp.replace(_LOCAL_STORE)
        if current_pv > _LOCAL_HIGH_WATER_PV:
            _LOCAL_HIGH_WATER_PV = current_pv
    except Exception:
        pass


_INITIAL_LOCAL_DATA = None


def _restore_local_immediate() -> None:
    global _INITIAL_LOCAL_DATA
    loc_data = _load_local_bundle()
    _INITIAL_LOCAL_DATA = loc_data
    (
        loc_events, loc_ccu5, loc_ccu1h, loc_peak, loc_svc_totals, loc_svc_last_ts,
        loc_daily_vs, loc_daily_fl, loc_total_v_fl,
    ) = loc_data
    if loc_events or loc_ccu5 or loc_ccu1h or loc_peak or loc_svc_totals or loc_daily_vs or loc_daily_fl or loc_total_v_fl:
        _activity.merge_external_state(
            events=loc_events,
            sessions={},
            closed_sessions={},
            ccu_samples=loc_ccu5,
            ccu_hourly_samples=loc_ccu1h,
            peak_ccu=loc_peak,
            service_totals=loc_svc_totals,
            service_last_ts=loc_svc_last_ts,
            daily_visitor_sessions=loc_daily_vs,
            daily_visitors_floor=loc_daily_fl,
            total_visitors_floor=loc_total_v_fl,
        )


def _restore_all_on_startup() -> None:
    global _INITIAL_LOCAL_DATA
    # 1. Reuse the local snapshot already parsed & merged synchronously on import
    if _INITIAL_LOCAL_DATA is not None:
        if len(_INITIAL_LOCAL_DATA) == 9:
            (
                loc_events, loc_ccu5, loc_ccu1h, loc_peak, loc_svc_totals, loc_svc_last_ts,
                loc_daily_vs, loc_daily_fl, loc_total_v_fl,
            ) = _INITIAL_LOCAL_DATA
        else:
            loc_events, loc_ccu5, loc_ccu1h, loc_peak, loc_svc_totals, loc_svc_last_ts = _INITIAL_LOCAL_DATA
            loc_daily_vs, loc_daily_fl, loc_total_v_fl = {}, {}, 0
        _INITIAL_LOCAL_DATA = None
    else:
        (
            loc_events, loc_ccu5, loc_ccu1h, loc_peak, loc_svc_totals, loc_svc_last_ts,
            loc_daily_vs, loc_daily_fl, loc_total_v_fl,
        ) = _load_local_bundle()
        if loc_events or loc_ccu5 or loc_svc_totals or loc_daily_vs or loc_daily_fl or loc_total_v_fl:
            _activity.merge_external_state(
                events=loc_events,
                sessions={},
                closed_sessions={},
                ccu_samples=loc_ccu5,
                ccu_hourly_samples=loc_ccu1h,
                peak_ccu=loc_peak,
                service_totals=loc_svc_totals,
                service_last_ts=loc_svc_last_ts,
                daily_visitor_sessions=loc_daily_vs,
                daily_visitors_floor=loc_daily_fl,
                total_visitors_floor=loc_total_v_fl,
            )

    # 2. Fast HTTPS restore from remote peers
    peer_ok = False
    try:
        peer_ok = _sync_with_remote_peers()
    except Exception:
        pass

    # 3. Turso restore & backfill
    turso_ok = _ensure_db()
    turso_events, turso_ccu, turso_sessions = _load_from_turso() if turso_ok else ([], {}, {})

    if turso_events or turso_ccu or turso_sessions:
        merged_ccu5: Dict[int, int] = {}
        for src in (loc_ccu5, turso_ccu):
            for k, v in src.items():
                if int(v) > 0:
                    merged_ccu5[int(k)] = max(merged_ccu5.get(int(k), 0), int(v))

        _activity.merge_external_state(
            events=turso_events,
            sessions=turso_sessions,
            closed_sessions={},
            ccu_samples=merged_ccu5,
            ccu_hourly_samples=loc_ccu1h,
            peak_ccu=loc_peak,
            service_totals=loc_svc_totals,
            service_last_ts=loc_svc_last_ts,
        )

    # Save cleaned state locally only if remote sync added data
    if peer_ok or turso_events or turso_ccu or turso_sessions:
        _save_local()

    print(
        f"[Activity persistence] restored {len(_activity._EVENTS)} events, "
        f"{len(_activity._CCU_SAMPLES)} CCU buckets, {len(_activity._SESSIONS)} active sessions "
        f"(turso={turso_ok}, peers={len(_KNOWN_PEERS)})",
        flush=True,
    )
    if turso_ok:
        turso_event_ids = {e.id for e in turso_events}
        for ev in list(_activity._EVENTS):
            if ev.source in _activity.ACCESS_SOURCES and ev.id not in turso_event_ids:
                try:
                    _EVENT_QUEUE.put_nowait(ev)
                except queue.Full:
                    break
        for b_ts, max_ccu in list(_activity._CCU_SAMPLES.items()):
            if int(b_ts) not in turso_ccu or int(max_ccu) > int(turso_ccu.get(int(b_ts), 0)):
                try:
                    _CCU_QUEUE.put_nowait((int(b_ts), int(max_ccu), {}))
                except queue.Full:
                    break
        _WAKE_SYNC.set()


def _save_turso_staging(
    staged_events: Dict[str, _activity.Event],
    staged_ccu: Dict[int, tuple[int, int, dict]],
    staged_sessions: Dict[str, tuple],
) -> None:
    try:
        if not staged_events and not staged_ccu and not staged_sessions:
            if _TURSO_STAGING_FILE.exists():
                _TURSO_STAGING_FILE.unlink()
            return
        payload = {
            "events": [asdict(ev) for ev in staged_events.values()],
            "ccu": [[b_ts, max_ccu, by_svc] for b_ts, max_ccu, by_svc in staged_ccu.values()],
            "sessions": [list(item) for item in staged_sessions.values()],
        }
        tmp = _TURSO_STAGING_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        tmp.replace(_TURSO_STAGING_FILE)
    except Exception:
        pass


def _load_turso_staging(
    staged_events: Dict[str, _activity.Event],
    staged_ccu: Dict[int, tuple[int, int, dict]],
    staged_sessions: Dict[str, tuple],
) -> None:
    try:
        if not _TURSO_STAGING_FILE.exists():
            return
        data = json.loads(_TURSO_STAGING_FILE.read_text(encoding="utf-8"))
        for raw in data.get("events") or []:
            if isinstance(raw, dict) and raw.get("id"):
                ev = _activity.Event(**{
                    "id": str(raw["id"]),
                    "session": str(raw.get("session") or ""),
                    "service": str(raw.get("service") or ""),
                    "path": str(raw.get("path") or "/"),
                    "state": str(raw.get("state") or "active"),
                    "source": str(raw.get("source") or "nav"),
                    "ts": float(raw.get("ts") or 0.0),
                    "origin": str(raw.get("origin") or ""),
                })
                staged_events[ev.id] = ev
        for row in data.get("ccu") or []:
            if isinstance(row, list) and len(row) >= 2:
                b_ts = int(row[0])
                max_ccu = int(row[1])
                by_svc = row[2] if len(row) > 2 and isinstance(row[2], dict) else {}
                prev = staged_ccu.get(b_ts)
                if not prev or max_ccu >= prev[1]:
                    staged_ccu[b_ts] = (b_ts, max_ccu, by_svc)
        for row in data.get("sessions") or []:
            if isinstance(row, list) and len(row) >= 6:
                sid = str(row[0])
                staged_sessions[sid] = (
                    sid, str(row[1]), str(row[2]), str(row[3]), float(row[4]), str(row[5])
                )
    except Exception:
        pass


def _worker_loop() -> None:
    last_peer_sync = 0.0
    last_local_save = time.time()
    last_staging_save = 0.0
    last_turso_flush = 0.0
    dirty_local = False
    dirty_staging = False

    staged_events: Dict[str, _activity.Event] = {}
    staged_ccu: Dict[int, tuple[int, int, dict]] = {}
    staged_sessions: Dict[str, tuple] = {}
    _load_turso_staging(staged_events, staged_ccu, staged_sessions)
    if staged_events or staged_ccu or staged_sessions:
        dirty_staging = True

    while True:
        _WAKE_SYNC.wait(timeout=5.0)
        _WAKE_SYNC.clear()

        new_items = False
        while True:
            try:
                ev = _EVENT_QUEUE.get_nowait()
                staged_events[ev.id] = ev
                new_items = True
            except queue.Empty:
                break
        while True:
            try:
                b_ts, max_ccu, by_svc = _CCU_QUEUE.get_nowait()
                prev = staged_ccu.get(b_ts)
                if not prev or max_ccu >= prev[1]:
                    staged_ccu[b_ts] = (b_ts, max_ccu, by_svc)
                new_items = True
            except queue.Empty:
                break
        while True:
            try:
                s_item = _SESSION_QUEUE.get_nowait()
                staged_sessions[s_item[0]] = s_item
                new_items = True
            except queue.Empty:
                break

        now = time.time()
        if new_items or getattr(_activity, "_VISITOR_STATE_DIRTY", False):
            dirty_local = True
            if new_items:
                dirty_staging = True

        # Save locally first (both staging buffer and local JSON store)
        if dirty_staging and (now - last_staging_save) >= 10.0:
            dirty_staging = False
            last_staging_save = now
            _save_turso_staging(staged_events, staged_ccu, staged_sessions)

        if dirty_local and (now - last_local_save) >= 30.0:
            dirty_local = False
            last_local_save = now
            _save_local()

        # 1. Throttled bidirectional Turso sync: flush staged writes only on interval or high watermark
        should_flush_turso = (
            last_turso_flush == 0.0
            or (now - last_turso_flush) >= _TURSO_WRITE_INTERVAL
            or len(staged_events) >= _TURSO_BUFFER_FLUSH_COUNT
        )
        turso_synced = False
        if should_flush_turso:
            last_turso_flush = now
            turso_synced = _sync_turso_incremental(
                list(staged_events.values()),
                list(staged_ccu.values()),
                list(staged_sessions.values()),
            )
            if turso_synced:
                staged_events.clear()
                staged_ccu.clear()
                staged_sessions.clear()
                dirty_staging = False
                _save_turso_staging(staged_events, staged_ccu, staged_sessions)
        else:
            turso_synced = _TURSO_ENABLED

        now = time.time()
        # 2. Direct HTTPS peer sync with other deployments:
        if turso_synced:
            if (now - last_peer_sync) >= 60.0:
                last_peer_sync = now
                _sync_with_remote_peers()
        else:
            if (new_items and (now - last_peer_sync) >= 5.0) or (now - last_peer_sync) >= 12.0:
                last_peer_sync = now
                _sync_with_remote_peers()


def get_persistence_status() -> dict:
    backends = []
    if _TURSO_ENABLED:
        backends.append("Turso")
    if _PEER_SYNC_ENABLED or len(_KNOWN_PEERS) > 1:
        backends.append("PeerSync")
    peers = sorted(
        p
        for p in (_normalize_peer_url(u) for u in _KNOWN_PEERS)
        if p and p not in _SUSPENDED_PEERS
    )
    self_urls = sorted(p for p in (_normalize_peer_url(u) for u in _SELF_URLS) if p)
    now = time.time()
    peer_status = {}
    for p in peers:
        st = _PEER_STATUS.get(p) or {}
        is_self = p in self_urls
        last_s_ts = now if is_self else float(st.get("last_sync_ts") or 0.0)
        is_recent_active = st.get("status") == "active" and (now - last_s_ts) < 180.0
        status_label = "active" if (is_self or is_recent_active) else "standby"
        peer_status[p] = {
            "url": p,
            "status": status_label,
            "is_self": is_self,
            "last_sync_ts": last_s_ts,
            "sync_count": _SYNC_COUNT if is_self else int(st.get("sync_count") or 0),
        }
    for sp in _SUSPENDED_PEERS:
        peer_status[sp] = {
            "url": sp,
            "status": "suspended",
            "is_self": False,
            "last_sync_ts": 0.0,
            "sync_count": 0,
        }
    return {
        "external": bool(backends),
        "mode": "external_auto_fast" if backends else "local",
        "backends": backends,
        "turso_active": _TURSO_ENABLED,
        "postgres_active": False,
        "bitbucket_active": False,
        "peer_sync_active": _PEER_SYNC_ENABLED,
        "peers": peers,
        "self_urls": self_urls,
        "peer_status": peer_status,
        "last_turso_sync_ts": _LAST_TURSO_SYNC_TS,
        "last_pg_sync_ts": _LAST_TURSO_SYNC_TS,
        "last_peer_sync_ts": _LAST_PEER_SYNC_TS,
        "sync_interval_ms": 500,
        "sync_count": _SYNC_COUNT,
    }


_original_add_event = _activity._add_event


def _persistent_add_event(session, service, path, state, source, origin: str = ""):
    prev_len = len(_activity._EVENTS)
    _original_add_event(session, service, path, state, source, origin)
    if len(_activity._EVENTS) <= prev_len:
        # Debounced or ignored event
        return
    event = _activity._EVENTS[-1] if _activity._EVENTS else None
    if event is None:
        return
    norm_o = _normalize_peer_url(getattr(event, "origin", "") or "")
    if norm_o:
        _KNOWN_EVENT_ORIGINS[event.id] = norm_o
    try:
        _EVENT_QUEUE.put_nowait(event)
    except queue.Full:
        pass
    _WAKE_SYNC.set()
    if source in _activity.ACCESS_SOURCES or state == "closed":
        _DIRTY_CLOUD.set()


def _on_ccu_sample(bucket_ts: int, max_ccu: int, by_service: dict) -> None:
    if int(max_ccu) <= _LAST_PUSHED_CCU.get(int(bucket_ts), 0):
        return
    try:
        _CCU_QUEUE.put_nowait((bucket_ts, max_ccu, by_service))
    except queue.Full:
        pass
    _DIRTY_CLOUD.set()
    _WAKE_SYNC.set()


def _on_session_touch(session: str, service: str, path: str, state: str, ts: float, origin: str = "") -> None:
    norm_orig = _normalize_peer_url(origin)
    prev = _PUSHED_SESSION_STATE.get(session)
    is_leaving = state in ("closed", "leaving")
    if prev is not None and not is_leaving:
        p_svc, p_path, p_state, p_orig, p_ts = prev
        if p_svc == service and p_path == path and p_state == state and p_orig == norm_orig and (ts - p_ts) < 45.0:
            return
    _PUSHED_SESSION_STATE[session] = (service, path, state, norm_orig, ts)
    if len(_PUSHED_SESSION_STATE) > 5000:
        cutoff_p = ts - 120.0
        for k_s in [k_s for k_s, v_s in _PUSHED_SESSION_STATE.items() if v_s[4] < cutoff_p]:
            _PUSHED_SESSION_STATE.pop(k_s, None)
    try:
        _SESSION_QUEUE.put_nowait((session, service, path, state, ts, norm_orig))
    except queue.Full:
        pass
    if is_leaving:
        _DIRTY_CLOUD.set()
        _WAKE_SYNC.set()


_activity._add_event = _persistent_add_event
_activity._CCU_SAMPLE_HOOK = _on_ccu_sample
_activity._SESSION_TOUCH_HOOK = _on_session_touch
_activity._STORAGE_STATUS_HOOK = get_persistence_status
_activity._PEER_SYNC_HOOK = _handle_incoming_peer_sync
_activity._REGISTER_ORIGIN_HOOK = register_public_origin


_WORKER_THREAD: Optional[threading.Thread] = None
_START_LOCK = threading.Lock()


def _init_background():
    # Yield briefly so FastAPI/Uvicorn finishes startup and serves the first /
    # request without contending on local JSON parsing or locks.
    time.sleep(0.35)
    try:
        _restore_local_immediate()
    except Exception:
        pass
    try:
        _restore_all_on_startup()
    except Exception as exc:
        print(f"[Activity persistence] startup restore error: {exc}", flush=True)
    _worker_loop()


def ensure_started() -> None:
    global _WORKER_THREAD
    if _WORKER_THREAD is not None:
        return
    with _START_LOCK:
        if _WORKER_THREAD is None:
            t = threading.Thread(target=_init_background, name="sh-activity-sync", daemon=True)
            _WORKER_THREAD = t
            t.start()
