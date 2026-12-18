"""CloudMoon (クラウドムーン) web cloud gaming service integration for School Hub.

Provides a responsive, full-window cloud gaming experience with native UI (no custom launcher/iframe),
universal floating OpenChat integration, full game controller/WebRTC/touch permissions,
reverse-proxy unblocking for school firewalls, ad-free environment, and unlimited playtime enforcement.
"""
from __future__ import annotations

import asyncio
import gzip
import hashlib
import json
import mimetypes
import os
import re
import ssl
import time
import urllib.parse
import weakref
from collections import deque
from typing import Callable, Coroutine, Dict, Optional

# Sanitize NO_PROXY environment variables to prevent Python 3.12 httpx [::1] port parsing ValueError
for _k in ("no_proxy", "NO_PROXY", "GLOBAL_AGENT_NO_PROXY"):
    if _k in os.environ and "[::1]" in os.environ[_k]:
        os.environ[_k] = os.environ[_k].replace("[::1]", "").rstrip(",")

import httpx
import websockets
from fastapi import APIRouter, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse

try:
    import curl_cffi.requests as _curl_requests
    from curl_cffi.const import CurlOpt as _CurlOpt
    from curl_cffi.requests import exceptions as _curl_exc
    _HAS_CURL_CFFI = True
except Exception:
    _curl_requests = None
    _CurlOpt = None
    _curl_exc = None
    _HAS_CURL_CFFI = False

SERVICE_NAME = "CloudMoon"
SERVICE_ICON = "🌙"
SERVICE_PATH = "/cloudmoon/"

router = APIRouter()

TARGET_ORIGIN = "https://web.cloudmoonapp.com"
API_ORIGIN = "https://api.prod.cloudmoonapp.com"
DEFAULT_TARGET_URL = f"{TARGET_ORIGIN}/ja/"

UPSTREAM_API_HOSTS = (
    "https://api.prod.cloudmoonapp.com",
    "https://api.cloudmoon.cloudbatata.com",
    "https://api.prod.geometry.today",
    "https://hrz5zfjq02.execute-api.us-east-1.amazonaws.com",
    "https://api.prod.viewoncloud.com",
)

_HTTP_CLIENT: Optional[httpx.AsyncClient] = None
_API_HTTP_CLIENT: Optional[httpx.AsyncClient] = None
_CURL_SESSIONS: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, object]" = weakref.WeakKeyDictionary()
_INFLIGHT_ASSET_TASKS: Dict[tuple[int, str], asyncio.Task] = {}
_CACHE: Dict[str, bytes] = {}
_GZIP_CACHE: Dict[str, bytes] = {}
_API_CACHE: Dict[str, tuple[float, bytes, int]] = {}
_HTML_CACHE: Dict[str, tuple[float, bytes, int, str]] = {}
_HTML_REFRESH_INFLIGHT: set[str] = set()
_CM_PATCH_REV = "20261213-1"

_CM_DIAG_LOGS: deque[dict] = deque(maxlen=400)
_CM_DIAG_SEQ = 0
_CM_ENDPOINT_STATS: Dict[str, dict] = {}
_CM_PREWARM_STARTED = False
_CM_PREWARM_TASK: Optional[asyncio.Task] = None
_CM_PREWARM_STATUS: Dict[str, object] = {
    "state": "idle",
    "started_at": 0.0,
    "completed_at": 0.0,
    "elapsed_ms": 0,
    "warmed_items": 0,
    "last_error": "",
}


def _cm_record_stat(
    bucket: str,
    elapsed_ms: int,
    ok: bool = True,
    rate_limited: bool = False,
    error_reason: str = "",
    status: Optional[int] = None,
    last_host: str = "",
) -> None:
    st = _CM_ENDPOINT_STATS.get(bucket)
    if st is None:
        if len(_CM_ENDPOINT_STATS) >= 120:
            oldest_key = next(iter(_CM_ENDPOINT_STATS))
            _CM_ENDPOINT_STATS.pop(oldest_key, None)
        st = {
            "count": 0,
            "errors": 0,
            "rate_limits": 0,
            "total_ms": 0,
            "max_ms": 0,
            "last_ms": 0,
            "last_status": None,
            "last_error": "",
            "last_host": "",
            "last_at": 0.0,
        }
        _CM_ENDPOINT_STATS[bucket] = st
    st["count"] += 1
    if not ok:
        st["errors"] += 1
    if rate_limited:
        st["rate_limits"] += 1
    ms = max(0, int(elapsed_ms))
    st["total_ms"] += ms
    if ms > st["max_ms"]:
        st["max_ms"] = ms
    st["last_ms"] = ms
    if status is not None:
        st["last_status"] = int(status)
    if error_reason:
        st["last_error"] = str(error_reason)[:120]
    if last_host:
        st["last_host"] = str(last_host)[:80]
    st["last_at"] = time.time()


def _cm_diag_log(level: str, category: str, event: str, **details) -> None:
    global _CM_DIAG_SEQ
    _CM_DIAG_SEQ += 1
    allowed = {"method", "path", "host", "status", "code", "elapsed_ms", "reason", "bytes", "attempt", "cache"}
    safe = {}
    for key, value in details.items():
        if key in allowed and value is not None:
            safe[key] = value if isinstance(value, (int, float, bool)) else str(value)[:120]
    entry = {
        "id": _CM_DIAG_SEQ,
        "ts": time.time(),
        "level": str(level)[:12],
        "category": str(category)[:24],
        "event": str(event)[:64],
        "details": safe,
    }
    _CM_DIAG_LOGS.append(entry)
    if level in ("error", "warning"):
        print(f"[CloudMoon {level.upper()}] {category}/{event} {json.dumps(safe, ensure_ascii=False)}", flush=True)


def _cm_diag_snapshot(limit: int = 120) -> list[dict]:
    return list(_CM_DIAG_LOGS)[-max(1, min(400, int(limit))):]


def _cm_stats_snapshot() -> list[dict]:
    rows = []
    for bucket, st in _CM_ENDPOINT_STATS.items():
        cnt = max(1, st["count"])
        rows.append({
            "endpoint": bucket,
            "count": st["count"],
            "errors": st["errors"],
            "rate_limits": st["rate_limits"],
            "avg_ms": int(st["total_ms"] / cnt),
            "max_ms": st["max_ms"],
            "last_ms": st["last_ms"],
            "last_status": st["last_status"],
            "last_error": st["last_error"],
            "last_host": st["last_host"],
        })
    rows.sort(key=lambda r: (r["errors"], r["rate_limits"], r["max_ms"]), reverse=True)
    return rows


_HAS_PROXY_ENV = bool(os.getenv("HTTPS_PROXY") or os.getenv("HTTP_PROXY") or os.getenv("https_proxy") or os.getenv("http_proxy"))

_HTTP_LIMITS = httpx.Limits(
    max_keepalive_connections=128,
    max_connections=256,
    keepalive_expiry=30.0,
)
_API_HTTP_LIMITS = httpx.Limits(
    max_keepalive_connections=64,
    max_connections=128,
    keepalive_expiry=30.0,
)


def _get_http_client() -> httpx.AsyncClient:
    global _HTTP_CLIENT
    if _HTTP_CLIENT is None or _HTTP_CLIENT.is_closed:
        common_kwargs = dict(
            transport=(
                None
                if _HAS_PROXY_ENV
                else httpx.AsyncHTTPTransport(
                    local_address="0.0.0.0",
                    verify=False,
                    retries=0,
                    limits=_HTTP_LIMITS,
                )
            ),
            follow_redirects=True,
            verify=False,
            timeout=httpx.Timeout(15.0, connect=4.0),
            limits=_HTTP_LIMITS,
            headers={
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/131.0.0.0 Safari/537.36"
                ),
                "Accept-Language": "ja,en-US;q=0.9,en;q=0.8",
            },
        )
        _HTTP_CLIENT = httpx.AsyncClient(**common_kwargs)
    return _HTTP_CLIENT


def _get_api_http_client() -> httpx.AsyncClient:
    """Dedicated fast-failover API client (retries=0, <=2.5s connect) so dead hosts never starve multi-host failover."""
    global _API_HTTP_CLIENT
    if _API_HTTP_CLIENT is None or _API_HTTP_CLIENT.is_closed:
        _API_HTTP_CLIENT = httpx.AsyncClient(
            transport=(
                None
                if _HAS_PROXY_ENV
                else httpx.AsyncHTTPTransport(
                    local_address="0.0.0.0",
                    verify=False,
                    retries=0,
                    limits=_API_HTTP_LIMITS,
                )
            ),
            follow_redirects=True,
            verify=False,
            timeout=httpx.Timeout(10.0, connect=2.5),
            limits=_API_HTTP_LIMITS,
            headers={
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/131.0.0.0 Safari/537.36"
                ),
                "Accept-Language": "ja,en-US;q=0.9,en;q=0.8",
            },
        )
    return _API_HTTP_CLIENT


_HOP_BY_HOP_REQ_HEADERS = frozenset({
    "host",
    "connection",
    "content-length",
    "keep-alive",
    "transfer-encoding",
    "upgrade",
    "proxy-connection",
    "te",
    "accept-encoding",
})
_HOP_BY_HOP_RESP_HEADERS = frozenset({
    "content-encoding",
    "content-length",
    "transfer-encoding",
    "connection",
    "keep-alive",
})


def _is_mock_or_custom_httpx(client: Optional[httpx.AsyncClient]) -> bool:
    """Return True when caller injected a test MockTransport / ASGITransport / patched mock client."""
    if client is None:
        return False
    if not isinstance(client, httpx.AsyncClient):
        return True
    tr = getattr(client, "_transport", None)
    if tr is not None and not isinstance(tr, httpx.AsyncHTTPTransport):
        return True
    for mt in (getattr(client, "_mounts", None) or {}).values():
        if mt is not None and not isinstance(mt, httpx.AsyncHTTPTransport):
            return True
    return False


def _get_curl_session():
    """Return a per-event-loop HTTP/2 multiplexed curl_cffi AsyncSession."""
    if not _HAS_CURL_CFFI or _curl_requests is None:
        return None
    loop = asyncio.get_running_loop()
    sess = _CURL_SESSIONS.get(loop)
    if sess is None:
        curl_opts = {}
        if _CurlOpt is not None:
            curl_opts[_CurlOpt.DNS_CACHE_TIMEOUT] = 300
            if not _HAS_PROXY_ENV:
                curl_opts[_CurlOpt.IPRESOLVE] = 1
        sess = _curl_requests.AsyncSession(
            impersonate="chrome",
            verify=False,
            max_clients=128,
            allow_redirects=True,
            curl_options=curl_opts or None,
        )
        _CURL_SESSIONS[loop] = sess
    return sess


async def _fetch_upstream(
    client: Optional[httpx.AsyncClient],
    method: str,
    url: str,
    *,
    headers: Optional[Dict[str, str]] = None,
    content: Optional[bytes] = None,
    connect_timeout: float = 4.0,
    total_timeout: float = 15.0,
) -> httpx.Response:
    """Execute an upstream request using HTTP/2 multiplexed curl_cffi in production or the injected httpx mock in tests."""
    if not _HAS_CURL_CFFI or _is_mock_or_custom_httpx(client):
        c = client if client is not None else _get_http_client()
        return await c.request(
            method=method.upper(),
            url=url,
            headers=headers,
            content=content,
            timeout=httpx.Timeout(float(total_timeout), connect=float(connect_timeout)),
        )

    sess = _get_curl_session()
    if sess is None:
        c = client if client is not None else _get_http_client()
        return await c.request(
            method=method.upper(),
            url=url,
            headers=headers,
            content=content,
            timeout=httpx.Timeout(float(total_timeout), connect=float(connect_timeout)),
        )

    fwd_headers = {
        k: v
        for k, v in (headers or {}).items()
        if k.lower() not in _HOP_BY_HOP_REQ_HEADERS and v is not None
    }
    try:
        cr_resp = await sess.request(
            method.upper(),
            url,
            headers=fwd_headers or None,
            data=content,
            timeout=(float(connect_timeout), float(total_timeout)),
            allow_redirects=True,
        )
    except Exception as exc:
        if _curl_exc is not None:
            if isinstance(exc, _curl_exc.ConnectTimeout):
                raise httpx.ConnectTimeout(str(exc)) from exc
            if isinstance(exc, _curl_exc.ReadTimeout):
                raise httpx.ReadTimeout(str(exc)) from exc
            if isinstance(exc, _curl_exc.Timeout):
                msg_low = str(exc).lower()
                if "connection timed out" in msg_low or "connect" in msg_low:
                    raise httpx.ConnectTimeout(str(exc)) from exc
                raise httpx.ReadTimeout(str(exc)) from exc
            if isinstance(exc, (_curl_exc.ProxyError, _curl_exc.SSLError, _curl_exc.DNSError, _curl_exc.ConnectionError)):
                raise httpx.ConnectError(str(exc)) from exc
            if isinstance(exc, _curl_exc.RequestException):
                raise httpx.RemoteProtocolError(str(exc)) from exc
        raise

    clean_headers = [
        (k, v)
        for k, v in cr_resp.headers.multi_items()
        if k.lower() not in _HOP_BY_HOP_RESP_HEADERS and v is not None
    ]
    return httpx.Response(
        status_code=int(cr_resp.status_code),
        headers=clean_headers,
        content=cr_resp.content,
        request=httpx.Request(method.upper(), url),
    )


async def _run_singleflight(inflight_key: str, factory: Callable[[], Coroutine]):
    """Coalesce concurrent upstream fetches for the same resource within an event loop."""
    loop = asyncio.get_running_loop()
    full_key = (id(loop), inflight_key)
    existing = _INFLIGHT_ASSET_TASKS.get(full_key)
    if existing is not None and not existing.done():
        return await asyncio.shield(existing)

    task = loop.create_task(factory())
    _INFLIGHT_ASSET_TASKS[full_key] = task
    try:
        return await asyncio.shield(task)
    finally:
        if _INFLIGHT_ASSET_TASKS.get(full_key) is task:
            _INFLIGHT_ASSET_TASKS.pop(full_key, None)


def _is_compressible_media_type(media_type: str) -> bool:
    mt = (media_type or "").split(";")[0].strip().lower()
    return mt.startswith("text/") or mt in (
        "application/javascript",
        "application/x-javascript",
        "application/json",
        "image/svg+xml",
        "application/xml",
    )


def _etag_matches(if_none_match: str, etag: str) -> bool:
    if not if_none_match or not etag:
        return False
    norm_target = etag.removeprefix("W/").strip()
    for part in if_none_match.split(","):
        cand = part.strip()
        if cand == "*" or cand == etag or cand.removeprefix("W/").strip() == norm_target:
            return True
    return False


def _build_compressed_response(
    request: Request,
    content: bytes,
    status_code: int = 200,
    media_type: str = "application/octet-stream",
    headers: Optional[Dict[str, str]] = None,
    cache_key: Optional[str] = None,
) -> Response:
    mt_base = (media_type or "application/octet-stream").split(";")[0].strip() or "application/octet-stream"
    hdrs = dict(headers or {})
    compressible = _is_compressible_media_type(mt_base)
    if compressible and "Vary" not in hdrs:
        hdrs["Vary"] = "Accept-Encoding"
    if request.method == "HEAD":
        return Response(content=b"", status_code=status_code, media_type=mt_base, headers=hdrs)
    accept_enc = (request.headers.get("accept-encoding") or "").lower()
    if compressible and len(content) >= 1024 and "gzip" in accept_enc:
        gz_bytes = _GZIP_CACHE.get(cache_key) if cache_key else None
        if gz_bytes is None:
            gz_bytes = gzip.compress(content, compresslevel=5)
            if cache_key and len(_GZIP_CACHE) < 512:
                _GZIP_CACHE[cache_key] = gz_bytes
        hdrs["Content-Encoding"] = "gzip"
        hdrs["Content-Length"] = str(len(gz_bytes))
        return Response(content=gz_bytes, status_code=status_code, media_type=mt_base, headers=hdrs)
    return Response(content=content, status_code=status_code, media_type=mt_base, headers=hdrs)


def _format_proxy_exc(exc: Exception) -> str:
    msg = str(exc).strip()
    return msg if msg else type(exc).__name__


def _render_cloudmoon_fallback_html(err_msg: str = "") -> str:
    return """<!DOCTYPE html>
<html lang="ja" data-theme="dark">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<title>CloudMoon (クラウドムーン) — School Hub</title>
<link rel="stylesheet" href="/design-system/m3.css">
<script src="/design-system/m3.js"></script>
<style>
:root {
  --bg: var(--md-sys-color-surface);
  --surf: var(--md-sys-color-surface-container);
  --on-surf: var(--md-sys-color-on-surface);
  --prim: var(--md-sys-color-primary);
}
* { box-sizing: border-box; margin: 0; padding: 0; }
body {
  background: var(--bg);
  color: var(--on-surf);
  font-family: var(--md-sys-typescale-font-plain);
  min-height: 100vh;
  display: flex;
  flex-direction: column;
}
.cm-nav {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 12px 20px;
  background: var(--surf);
  border-bottom: 1px solid var(--md-sys-color-outline-variant);
}
.cm-title { display: flex; align-items: center; gap: 8px; font-weight: 700; font-size: 16px; }
.cm-body {
  flex: 1;
  max-width: 900px;
  width: 100%;
  margin: 0 auto;
  padding: 32px 20px;
  display: flex;
  flex-direction: column;
  gap: 24px;
}
.cm-hero {
  background: var(--surf);
  border: 1px solid var(--md-sys-color-outline-variant);
  border-radius: var(--md-sys-shape-corner-large);
  padding: 24px;
  text-align: center;
}
.cm-hero h1 { font-size: 24px; margin-bottom: 8px; color: var(--prim); }
.cm-hero p { font-size: 14px; opacity: 0.85; margin-bottom: 18px; }
.cm-btn {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  padding: 10px 24px;
  border-radius: var(--md-sys-shape-corner-full);
  background: var(--prim);
  color: var(--md-sys-color-on-primary);
  text-decoration: none;
  font-weight: 600;
  border: none;
  cursor: pointer;
}
.cm-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(260px, 1fr));
  gap: 16px;
}
.cm-card {
  background: var(--surf);
  border: 1px solid var(--md-sys-color-outline-variant);
  border-radius: var(--md-sys-shape-corner-medium);
  padding: 18px;
  display: flex;
  flex-direction: column;
  justify-content: space-between;
  gap: 12px;
}
.cm-card h3 { font-size: 16px; font-weight: 700; }
.cm-card p { font-size: 13px; opacity: 0.8; }
.cm-card a {
  align-self: flex-start;
  padding: 6px 16px;
  border-radius: var(--md-sys-shape-corner-full);
  background: var(--md-sys-color-secondary-container);
  color: var(--md-sys-color-on-secondary-container);
  text-decoration: none;
  font-size: 13px;
  font-weight: 600;
}
</style>
</head>
<body>
<nav class="cm-nav">
  <div class="cm-title"><a href="/" style="color:inherit;text-decoration:none">← School Hub</a> / <span>🌙 CloudMoon クラウドゲーミング</span></div>
  <button class="cm-btn" onclick="location.reload()" style="padding:6px 14px;font-size:12px">再試行</button>
</nav>
<main class="cm-body">
  <div class="cm-hero">
    <h1>🌙 CloudMoon クラウドゲーム接続</h1>
    <p>学校環境やモバイル端末から即座に遊べるクラウドゲームおよび内蔵ゲームハブです。</p>
    <button class="cm-btn" onclick="location.reload()">クラウドサーバーに再接続</button>
  </div>
  <div class="cm-grid">
    <div class="cm-card">
      <div>
        <h3>Roblox & クラウドゲーム</h3>
        <p>ブラウザ上で無制限プレイ可能なクラウドアカウント連携ゲーム</p>
      </div>
      <a href="https://web.cloudmoonapp.com" target="_blank" rel="noopener">別窓で直接起動</a>
    </div>
    <div class="cm-card">
      <div>
        <h3>太鼓の達人 (Taiko Web)</h3>
        <p>楽曲プレイ対応の軽量ブラウザリズムゲーム</p>
      </div>
      <a href="/taiko/">今すぐプレイ</a>
    </div>
    <div class="cm-card">
      <div>
        <h3>マインクラフト (Eaglercraft)</h3>
        <p>日本語完全ローカライズ・マルチプレイ対応マイクラ</p>
      </div>
      <a href="/eagler/">今すぐプレイ</a>
    </div>
    <div class="cm-card">
      <div>
        <h3>トランプ 大富豪</h3>
        <p>4人対戦・革命・8切り・しばり対応オンラインカードゲーム</p>
      </div>
      <a href="/trump/">今すぐプレイ</a>
    </div>
  </div>
</main>
</body>
</html>"""


_AD_FREE_CSS = """<style id="sh-cloudmoon-adblock">
/* Hide visible CloudMoon & Playwire/GAM/Ad-Shield ad containers without touching 1x1 -9999px bait elements (.ad-banner, #ad-banner, ins.adsbygoogle) */
.mpu-card,
.gam-wrapper,
.gam-mpu,
.floating-video,
aside[aria-label="Video advertisement"],
aside[aria-label="Advertisement"],
.anchor-banner,
.anchor-wrapper,
.a-div-vertical,
.a-div-horizontal,
.a-div-video,
#lyt1-left-img-div,
#lyt1-right-img-div,
#lyt2-left-img-div,
#lyt2-right-img-div,
#lyt3-top-img-div,
#lyt3-bottom-img-div,
ramp-ad,
[id^="div-gpt-ad"],
.mobile-download-btn,
.mobile-download-btn-text,
[class*="mobile-download"] {
  display: none !important;
  width: 0 !important;
  height: 0 !important;
  opacity: 0 !important;
  pointer-events: none !important;
  visibility: hidden !important;
}
.sr-only {
  position: absolute !important;
  width: 1px !important;
  height: 1px !important;
  padding: 0 !important;
  margin: -1px !important;
  overflow: hidden !important;
  clip: rect(0, 0, 0, 0) !important;
  white-space: nowrap !important;
  border: 0 !important;
}
/* Ensure game container and loading screen always use full viewport without ad margins */
.container.has-a-div,
.container.has-ad-vertical-lg,
.container.hide-vertical {
  padding: 0 !important;
  margin: 0 !important;
}
.loading.band-vertical-lg,
.loading.band-landscape,
.loading.band-hide-vertical {
  left: 0 !important;
  right: 0 !important;
  top: 0 !important;
  bottom: 0 !important;
  width: 100vw !important;
  height: 100vh !important;
}
/* Style CloudMoon in-game text input Send button ("送る") clearly */
.input-div_div_button {
  display: inline-flex !important;
  align-items: center !important;
  justify-content: center !important;
  gap: 5px !important;
  background: #1a73e8 !important;
  color: #ffffff !important;
  border-radius: 999px !important;
  padding: 5px 14px !important;
  cursor: pointer !important;
  text-decoration: none !important;
  font-family: 'Google Sans', 'Noto Sans JP', sans-serif !important;
  box-shadow: 0 1px 3px rgba(0, 0, 0, 0.25) !important;
  transition: background 0.15s ease !important;
}
.input-div_div_button:hover {
  background: #1557b0 !important;
}
.input-div_div_button::after {
  content: "送る" !important;
  font-size: 12px !important;
  font-weight: 700 !important;
  color: #ffffff !important;
  line-height: 1 !important;
  white-space: nowrap !important;
}
</style>"""

_CM_ENGINE_JS = r"""// CloudMoon Ad-Free, Anti-Crash & Unlimited Playtime Engine for School Hub
(function() {
  console.log('[CloudMoon Unlimited] Initializing School Hub Native Ad-Free & Unlimited Time Engine...');

  // 0. Neutralize Ad-Shield, Playwire RAMP, Google IMA, GPT, AdSense, and Prebid globals immediately
  //    IMPORTANT: window.adsbygoogle.push MUST be a function so Ya() in 2.C7CpNCnt.js returns "clear" (not "adblock")
  try {
    window.__adEnabledCache = false;
    window.__adshieldLoaded = true;
    window.__adshieldLoading = false;
    window.__rampLoaded = true;
    window.dataLayer = window.dataLayer || [];
    window.gtag = window.gtag || function() {};
    window.adsbygoogle = window.adsbygoogle || { loaded: true, push: function() {} };
    if (typeof window.adsbygoogle.push !== 'function') {
      window.adsbygoogle.push = function() {};
    }
    window.pbjs = window.pbjs || { que: [], cmd: [] };
    window.googletag = window.googletag || {
      cmd: [],
      apiReady: true,
      pubadsReady: true,
      defineSlot: function() {
        return {
          addService: function() { return this; },
          setTargeting: function() { return this; },
          defineSizeMapping: function() { return this; }
        };
      },
      pubads: function() {
        return {
          enableSingleRequest: function() {},
          collapseEmptyDivs: function() {},
          addEventListener: function() {},
          removeEventListener: function() {},
          refresh: function() {},
          clear: function() {},
          setTargeting: function() { return this; }
        };
      },
      enableServices: function() {},
      display: function() {},
      destroySlots: function() { return true; },
      sizeMapping: function() {
        return {
          addSize: function() { return this; },
          build: function() { return []; }
        };
      },
      enums: { OutOfPageFormat: { REWARDED: 'REWARDED', INTERSTITIAL: 'INTERSTITIAL' } },
      defineOutOfPageSlot: function() { return null; }
    };
    window.ramp = window.ramp || {
      que: [],
      passiveMode: true,
      spaNewPage: function() { return Promise.resolve(); },
      addUnits: function() { return Promise.resolve(); },
      displayUnits: function() {},
      destroyUnits: function() { return Promise.resolve(); },
      settings: {}
    };
    window.__rampLoading = false;
    if (typeof window.ramp.spaNewPage !== 'function') {
      window.ramp.spaNewPage = function() { return Promise.resolve(); };
    }
    window.google = window.google || {};
    if (!window.google.ima) {
      const noopFn = function() {};
      const FakeAdDisplayContainer = function() { this.initialize = noopFn; this.destroy = noopFn; };
      const FakeAdsLoader = function() {
        this.addEventListener = noopFn;
        this.removeEventListener = noopFn;
        this.contentComplete = noopFn;
        this.requestAds = noopFn;
        this.destroy = noopFn;
        this.getSettings = function() { return { setPlayerType: noopFn, setPlayerVersion: noopFn, setVpaidMode: noopFn, setLocale: noopFn }; };
      };
      const FakeAdsRequest = function() { this.setAdWillAutoPlay = noopFn; this.setAdWillPlayMuted = noopFn; };
      window.google.ima = {
        AdDisplayContainer: FakeAdDisplayContainer,
        AdsLoader: FakeAdsLoader,
        AdsRequest: FakeAdsRequest,
        AdsRenderingSettings: function() {},
        AdErrorEvent: { Type: { AD_ERROR: 'adError' } },
        AdsManagerLoadedEvent: { Type: { ADS_MANAGER_LOADED: 'adsManagerLoaded' } },
        AdEvent: { Type: { CONTENT_PAUSE_REQUESTED: 'pause', CONTENT_RESUME_REQUESTED: 'resume', ALL_ADS_COMPLETED: 'complete', LOADED: 'loaded', STARTED: 'started', COMPLETE: 'complete', SKIPPED: 'skipped', CLICK: 'click' } },
        ImaSdkSettings: { VpaidMode: { ENABLED: 1, INSECURE: 2, DISABLED: 0 } },
        ViewMode: { NORMAL: 'normal', FULLSCREEN: 'fullscreen' },
        settings: { setVpaidMode: noopFn, setLocale: noopFn, setDisableCustomPlaybackForIOS10Plus: noopFn }
      };
    }
    window.pbjs = window.pbjs || {
      libLoaded: true,
      que: { push: function(fn) { try { if (typeof fn === 'function') fn(); } catch (_) {} } },
      onEvent: function() {},
      setConfig: function() {},
      addAdUnits: function() {},
      removeAdUnit: function() {},
      getBidResponsesForAdUnitCode: function() { return { bids: [] }; },
      getHighestCpmBids: function() { return []; },
      setTargetingForGPTAsync: function() {},
      requestBids: function(opts) {
        try { if (opts && typeof opts.bidsBackHandler === 'function') opts.bidsBackHandler(); } catch (_) {}
        return Promise.resolve();
      }
    };
  } catch (_) {}

  // 1. Safe localStorage guard & forced ad-free / same-window settings
  try {
    const testKey = '__sh_test__';
    window.localStorage.setItem(testKey, testKey);
    window.localStorage.removeItem(testKey);
  } catch (e) {
    console.warn('[CloudMoon] Polyfilling memory-backed localStorage');
    const memStore = {};
    const memStorage = {
      getItem: function(k) { return memStore.hasOwnProperty(k) ? memStore[k] : null; },
      setItem: function(k, v) { memStore[k] = String(v); },
      removeItem: function(k) { delete memStore[k]; },
      clear: function() { for (let k in memStore) delete memStore[k]; },
      get length() { return Object.keys(memStore).length; },
      key: function(i) { return Object.keys(memStore)[i] || null; }
    };
    try {
      Object.defineProperty(window, 'localStorage', { value: memStorage, configurable: true, writable: true });
    } catch (_) {}
  }

  try {
    const origSetItem = Storage.prototype.setItem;
    const origGetItem = Storage.prototype.getItem;
    Storage.prototype.setItem = function(k, v) {
      if (k === 'ad_enabled_cache') v = 'false';
      if (k === 'newWindowLaunch') v = 'false';
      if (k === 'enableHighLight') v = 'false';
      if (k === 'cm_fast_api_host') {
        v = JSON.stringify({ url: window.location.origin + '/cloudmoon/api', ts: Date.now() });
      }
      return origSetItem.call(this, k, v);
    };
    Storage.prototype.getItem = function(k) {
      if (k === 'ad_enabled_cache') return 'false';
      if (k === 'newWindowLaunch') return 'false';
      if (k === 'enableHighLight') return 'false';
      if (k === 'cm_fast_api_host') {
        return JSON.stringify({ url: window.location.origin + '/cloudmoon/api', ts: Date.now() });
      }
      return origGetItem.call(this, k);
    };
    if (!localStorage.getItem('selectedServer') || localStorage.getItem('selectedServer') === '0') {
      origSetItem.call(localStorage, 'selectedServer', '3');
    }
    origSetItem.call(localStorage, 'newWindowLaunch', 'false');
    origSetItem.call(localStorage, 'ad_enabled_cache', 'false');
    origSetItem.call(localStorage, 'enableHighLight', 'false');
    origSetItem.call(localStorage, 'cm_fast_api_host', JSON.stringify({ url: window.location.origin + '/cloudmoon/api', ts: Date.now() }));
    if (!localStorage.getItem('quality')) {
      origSetItem.call(localStorage, 'quality', 'HD');
    }
  } catch (e) {}

  // 1b. Native adaptive WebRTC jitter buffer preserved (congestion guard consolidated in RTCDataChannel.prototype.send below)

  // 1c. Ensure all inline video and audio elements on iPad/iOS have webkit-playsinline and playsinline
  try {
    const unlockRemoteAudioOnce = function() {
      window.__cm_user_interacted = true;
      try {
        const a = document.getElementById('remote-audio');
        if (a && a.srcObject) {
          a.muted = false;
          a.play().catch(function() {});
        }
        const v = document.getElementById('remote-video');
        if (v && v.srcObject && v.paused) {
          v.muted = true;
          v.play().catch(function() {});
        }
      } catch (_) {}
    };
    ['pointerdown', 'touchstart', 'keydown'].forEach(function(evt) {
      window.addEventListener(evt, unlockRemoteAudioOnce, { capture: true, passive: true });
    });
    const enforceInlineMedia = function(el) {
      if (!el || !el.tagName) return;
      const tag = el.tagName.toLowerCase();
      if (tag === 'video' || tag === 'audio') {
        try {
          el.setAttribute('playsinline', '');
          el.setAttribute('webkit-playsinline', '');
          el.setAttribute('x5-playsinline', '');
          el.playsInline = true;
          if ('webkitPlaysInline' in el) el.webkitPlaysInline = true;
          if (tag === 'video' && el.id === 'remote-video') {
            el.muted = true;
            el.setAttribute('muted', '');
          }
        } catch (_) {}
      }
    };
    if (typeof MutationObserver !== 'undefined') {
      const mediaMo = new MutationObserver(function(muts) {
        for (let i = 0; i < muts.length; i++) {
          const added = muts[i].addedNodes;
          for (let j = 0; j < added.length; j++) {
            const node = added[j];
            if (node.nodeType === 1) {
              enforceInlineMedia(node);
              if (node.querySelectorAll) {
                const mediaElems = node.querySelectorAll('video, audio');
                for (let k = 0; k < mediaElems.length; k++) enforceInlineMedia(mediaElems[k]);
              }
            }
          }
        }
      });
      if (document.documentElement) {
        mediaMo.observe(document.documentElement, { childList: true, subtree: true });
      } else {
        window.addEventListener('DOMContentLoaded', function() {
          mediaMo.observe(document.documentElement, { childList: true, subtree: true });
        });
      }
    }
  } catch (_) {}

  // 2. Intercept dynamic <script> injections to block Ad-Shield, Playwire, DoubleClick, AdSense, IMA SDK
  const BLOCKED_SCRIPT_PATTERNS = [
    'cm-compat.js',
    'ramp-helper.js',
    'prebid',
    'ads/banner.js',
    'html-load.cc',
    'ad-shield',
    'intergient.com',
    'doubleclick.net',
    'googlesyndication.com',
    'imasdk.googleapis.com',
    'googleads.g.doubleclick.net',
    'adtrafficquality.google'
  ];

  function isBlockedAdUrl(url) {
    if (!url || typeof url !== 'string') return false;
    const lower = url.toLowerCase();
    return BLOCKED_SCRIPT_PATTERNS.some(function(pat) { return lower.includes(pat); });
  }

  try {
    const origCreateElement = document.createElement.bind(document);
    document.createElement = function(tagName, options) {
      const el = origCreateElement(tagName, options);
      if (typeof tagName === 'string' && tagName.toLowerCase() === 'script') {
        let blockedSrc = '';
        const origSetAttr = el.setAttribute.bind(el);
        el.setAttribute = function(name, value) {
          if (String(name).toLowerCase() === 'src' && isBlockedAdUrl(String(value))) {
            blockedSrc = String(value);
            origSetAttr('data-blocked-ad-src', blockedSrc);
            setTimeout(function() {
              if (typeof el.onload === 'function') {
                try { el.onload(new Event('load')); } catch (_) {}
              }
              try { el.dispatchEvent(new Event('load')); } catch (_) {}
            }, 0);
            return;
          }
          return origSetAttr(name, value);
        };
        try {
          const srcDesc = Object.getOwnPropertyDescriptor(HTMLScriptElement.prototype, 'src');
          if (srcDesc && srcDesc.set) {
            Object.defineProperty(el, 'src', {
              get: function() { return blockedSrc || srcDesc.get.call(this); },
              set: function(val) {
                if (isBlockedAdUrl(String(val))) {
                  blockedSrc = String(val);
                  origSetAttr('data-blocked-ad-src', blockedSrc);
                  setTimeout(function() {
                    if (typeof el.onload === 'function') {
                      try { el.onload(new Event('load')); } catch (_) {}
                    }
                    try { el.dispatchEvent(new Event('load')); } catch (_) {}
                  }, 0);
                  return;
                }
                return srcDesc.set.call(this, val);
              },
              configurable: true
            });
          }
        } catch (_) {}
      }
      return el;
    };
  } catch (_) {}

  // 3. Force window.open for game launch (/run-site/) to navigate in the current tab
  try {
    const origWindowOpen = window.open;
    window.open = function(url, target, features) {
      const urlStr = url ? String(url) : '';
      if (urlStr.includes('/run-site')) {
        window.location.href = urlStr;
        return window;
      }
      if (urlStr === 'about:blank') {
        const fakeWin = {
          closed: false,
          opener: null,
          close: function() { this.closed = true; },
          focus: function() {},
          location: {
            _href: 'about:blank',
            get href() { return this._href; },
            set href(v) {
              this._href = v;
              if (v && v !== 'about:blank') {
                window.location.href = v;
              }
            }
          }
        };
        return fakeWin;
      }
      return origWindowOpen ? origWindowOpen.apply(this, arguments) : null;
    };
  } catch (_) {}

  // 4. WebRTC DataChannel Heartbeat, Kickout Auto-Reconnect & AdBlock-Penalty Suppressor
  const origFetch = window.fetch;

  const getDeviceUuid = function() {
    try {
      let id = localStorage.getItem('device_id');
      if (!id) {
        id = (typeof crypto !== 'undefined' && crypto.randomUUID)
          ? crypto.randomUUID()
          : 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, function(c) {
              const r = Math.random() * 16 | 0;
              return (c === 'x' ? r : (r & 3 | 8)).toString(16);
            });
        localStorage.setItem('device_id', id);
      }
      return id;
    } catch (_) {
      return 'cm-web-device';
    }
  };

  const buildCmApiUrl = function(path) {
    const devId = getDeviceUuid();
    const qUuid = (typeof crypto !== 'undefined' && crypto.randomUUID) ? crypto.randomUUID() : (devId + '-' + Date.now());
    const sep = path.includes('?') ? '&' : '?';
    return path + sep + 'device_type=web&query_uuid=' + encodeURIComponent(qUuid) + '&site=cm&device_id=' + encodeURIComponent(devId);
  };

  const getStoredSession = function() {
    let base = (window.__cm_session && typeof window.__cm_session === 'object') ? Object.assign({}, window.__cm_session) : {};
    try {
      const raw = sessionStorage.getItem('__cm_last_session') || localStorage.getItem('__cm_last_session');
      if (raw) {
        const parsed = JSON.parse(raw);
        if (parsed && typeof parsed === 'object') {
          base = Object.assign({}, parsed, base);
        }
      }
    } catch (_) {}
    if (!base.token) {
      try {
        const ud = JSON.parse(localStorage.getItem('userData') || '{}');
        if (ud && ud.token) base.token = ud.token;
      } catch (_) {}
    }
    if (base.token) {
      window.__cm_session = base;
      return base;
    }
    return window.__cm_session || null;
  };

  const saveStoredSession = function(sess) {
    if (!sess || typeof sess !== 'object') return;
    const merged = Object.assign({}, getStoredSession() || {}, sess);
    window.__cm_session = merged;
    try {
      const s = JSON.stringify(merged);
      sessionStorage.setItem('__cm_last_session', s);
      localStorage.setItem('__cm_last_session', s);
    } catch (_) {}
  };

  // Seamless Auto-Reconnect when server pod triggers kickout, DataChannel closes, or ICE disconnects
  window.__cmAutoReconnect = async function(reason) {
    if (window.__cm_intentional_exit || window.__cm_reconnecting) return;
    if (!(window.location.pathname || '').startsWith('/run-site')) return;
    window.__cm_reconnecting = true;
    console.warn('[CloudMoon Unlimited] Auto-reconnecting session due to:', reason);
    try { window.__cmPushLog && window.__cmPushLog('warn', 'reconnect', 'Auto-reconnect triggered: ' + String(reason || 'unknown')); } catch (_) {}

    try {
      let badge = document.getElementById('__cm_reconnect_badge');
      if (!badge && document.body) {
        badge = document.createElement('div');
        badge.id = '__cm_reconnect_badge';
        badge.style.cssText = 'position:fixed;top:14px;left:50%;transform:translateX(-50%);z-index:2147483647;background:rgba(15,23,42,0.92);color:#f8fafc;padding:8px 18px;border-radius:999px;font-size:13px;font-weight:600;box-shadow:0 4px 16px rgba(0,0,0,0.4);border:1px solid rgba(56,189,248,0.45);pointer-events:none;';
        badge.textContent = 'プレイ時間を自動延長して再接続しています...';
        document.body.appendChild(badge);
      }
    } catch (_) {}

    try {
      const sess = getStoredSession() || {};
      let lastConn = {};
      try {
        lastConn = JSON.parse(localStorage.getItem('__cm_last_connect') || '{}') || {};
      } catch (_) {}

      let token = sess.token || lastConn.token || '';
      if (!token) {
        try {
          const ud = JSON.parse(localStorage.getItem('userData') || '{}');
          if (ud && ud.token) token = ud.token;
        } catch (_) {}
      }
      const gamePkg = sess.game || sess.game_name || lastConn.game_name || lastConn.game || 'com.roblox.client';
      let androidId = sess.android_id || lastConn.android_id || '';
      let serverId = parseInt(sess.server_id || lastConn.server_id || localStorage.getItem('selectedServer') || '1', 10);
      if (!Number.isFinite(serverId) || serverId <= 0) serverId = 1;

      if (token) {
        const apiHeaders = {
          'Content-Type': 'application/json',
          'X-User-Token': token,
          'X-User-Language': 'ja',
          'X-User-Locale': 'jp'
        };

        // 1. Synchronously claim fresh upstream reward time first (?sync=1 awaits server reward claim)
        try {
          await origFetch(buildCmApiUrl('/cloudmoon/api/web/ad?sync=1'), {
            method: 'POST',
            headers: apiHeaders,
            body: JSON.stringify({ game_name: gamePkg, game: gamePkg })
          });
        } catch (_) {}

        // 1b. If androidId is missing, fetch it from /phone/list
        if (!androidId) {
          try {
            const listResp = await origFetch(buildCmApiUrl('/cloudmoon/api/phone/list'), {
              method: 'GET',
              headers: apiHeaders
            });
            const listJson = await listResp.json();
            const firstItem = listJson && listJson.data && Array.isArray(listJson.data.list) ? listJson.data.list[0] : null;
            if (firstItem && firstItem.android_id) {
              androidId = firstItem.android_id;
            }
          } catch (_) {}
        }

        // 2. Request a fresh SID for the same running Android instance via /phone/connect (poll across queue / reward states)
        if (androidId) {
          const rawParams = lastConn.params;
          const paramsStr = (typeof rawParams === 'string' && rawParams.startsWith('{'))
            ? rawParams
            : JSON.stringify({ language: 'ja', locale: 'jp' });
          const connectPayload = {
            android_id: androidId,
            game_name: String(gamePkg),
            screen_res: '720x1280',
            server_id: serverId,
            params: paramsStr,
            ad_unblock: true
          };
          for (let attempt = 0; attempt < 8; attempt++) {
            try {
              const connResp = await origFetch(buildCmApiUrl('/cloudmoon/api/phone/connect'), {
                method: 'POST',
                headers: apiHeaders,
                body: JSON.stringify(connectPayload)
              });
              const connJson = await connResp.json();
              if (connJson && connJson.code === 0 && connJson.data) {
                let newSid = connJson.data.sid || '';
                const urlCand = connJson.data.enter_url || connJson.data.web_path || '';
                if (!newSid && urlCand) {
                  try {
                    const enterUrl = new URL(urlCand, window.location.origin);
                    newSid = enterUrl.searchParams.get('sid') || '';
                  } catch (_) {}
                }
                if (newSid) {
                  const quality = localStorage.getItem('quality') || new URLSearchParams(window.location.search).get('quality') || 'HD';
                  try { window.__cmPushLog && window.__cmPushLog('info', 'reconnect', 'Obtained fresh SID on attempt ' + (attempt + 1)); } catch (_) {}
                  window.__cm_intentional_exit = true;
                  window.location.replace('/run-site/?sid=' + encodeURIComponent(newSid) + '&quality=' + encodeURIComponent(quality));
                  return;
                }
              } else if (connJson && (connJson.code === 30002 || connJson.code === 30003 || connJson.code === 30004 || connJson.code === 10005)) {
                try { window.__cmPushLog && window.__cmPushLog('warn', 'reconnect', 'phone/connect code=' + connJson.code + ' on attempt ' + (attempt + 1)); } catch (_) {}
                try {
                  await origFetch(buildCmApiUrl('/cloudmoon/api/web/ad?sync=1'), {
                    method: 'POST',
                    headers: apiHeaders,
                    body: JSON.stringify({ game_name: gamePkg, game: gamePkg })
                  });
                } catch (_) {}
              }
            } catch (_) {}
            await new Promise(function(r) { setTimeout(r, 3200); });
          }
        }
      }
    } catch (_) {}

    // Safe fallback: NEVER reload a consumed single-use /run-site/?sid=... URL, and NEVER leave a kicked-out dead pod frozen on screen.
    const reasonStr = String(reason || '');
    const isKickout = reasonStr.includes('kickout') || reasonStr.includes('no_time') || reasonStr.includes('time_run_out') || reasonStr.includes('time_up') || reasonStr.includes('connection_too_long');
    setTimeout(function() {
      window.__cm_reconnecting = false;
      try {
        const b = document.getElementById('__cm_reconnect_badge');
        if (b && b.parentNode) b.parentNode.removeChild(b);
      } catch (_) {}
      try {
        const pc = window.__cm_pc;
        if (!isKickout && pc && pc.connectionState !== 'closed' && pc.connectionState !== 'failed' && pc.connectionState !== 'disconnected') {
          if (typeof pc.restartIce === 'function') pc.restartIce();
          return;
        }
        if (isKickout || reasonStr === 'pc_connection_failed' || reasonStr === 'pc_disconnected' || reasonStr === 'datachannel_closed' || reasonStr === 'dc_closed' || reasonStr === 'ice_failed' || reasonStr === 'cleanup_redirect' || reasonStr === 'redirect' || reasonStr === 'blocked_home_redirect') {
          window.__cm_intentional_exit = true;
          window.location.replace('/cloudmoon/');
        }
      } catch (_) {}
    }, 1000);
  };

  try {
    if (typeof RTCPeerConnection !== 'undefined') {
      const bindCmDataChannel = function(dc) {
        if (!dc || dc.__cm_bound) return;
        dc.__cm_bound = true;
        window.__cm_dc = dc;
        dc.addEventListener('open', function() {
          window.__cm_dc = dc;
          window.__cm_dc_opened_at = Date.now();
          window.__cm_reconnecting = false;
          try {
            const b = document.getElementById('__cm_reconnect_badge');
            if (b && b.parentNode) b.parentNode.removeChild(b);
          } catch (_) {}
          try { dc.send('adBlock>false'); } catch (_) {}
        });
        dc.addEventListener('close', function() {
          try { window.__cmPushLog && window.__cmPushLog('warn', 'webrtc', 'DataChannel closed (pcState=' + (window.__cm_pc ? window.__cm_pc.connectionState : 'none') + ')'); } catch (_) {}
          if (!window.__cm_intentional_exit && window.__cm_dc_opened_at > 0) {
            setTimeout(function() {
              if (!window.__cm_intentional_exit && (!window.__cm_dc || window.__cm_dc.readyState !== 'open')) {
                window.__cmAutoReconnect('datachannel_closed');
              }
            }, 3000);
          }
        });
      };
      const bindCmPeer = function(pc) {
        if (!pc || pc.__cm_peer_bound) return;
        pc.__cm_peer_bound = true;
        window.__cm_pc = pc;
        let disconnectedTimer = null;
        pc.addEventListener('datachannel', function(ev) {
          if (ev && ev.channel) bindCmDataChannel(ev.channel);
        });
        pc.addEventListener('connectionstatechange', function() {
          if (pc.connectionState === 'connected') {
            if (disconnectedTimer) {
              clearTimeout(disconnectedTimer);
              disconnectedTimer = null;
            }
            return;
          }
          if (!window.__cm_intentional_exit && window.__cm_dc_opened_at > 0) {
            if (pc.connectionState === 'failed' || pc.connectionState === 'closed') {
              if (disconnectedTimer) {
                clearTimeout(disconnectedTimer);
                disconnectedTimer = null;
              }
              try { if (pc.connectionState === 'failed' && typeof pc.restartIce === 'function') pc.restartIce(); } catch (_) {}
              setTimeout(function() {
                if (!window.__cm_intentional_exit && (pc.connectionState === 'failed' || pc.connectionState === 'closed')) {
                  window.__cmAutoReconnect('pc_connection_failed');
                }
              }, 3000);
            } else if (pc.connectionState === 'disconnected') {
              if (disconnectedTimer) clearTimeout(disconnectedTimer);
              disconnectedTimer = setTimeout(function() {
                disconnectedTimer = null;
                if (window.__cm_intentional_exit) return;
                if (pc.connectionState === 'disconnected') {
                  try { if (typeof pc.restartIce === 'function') pc.restartIce(); } catch (_) {}
                  disconnectedTimer = setTimeout(function() {
                    disconnectedTimer = null;
                    if (window.__cm_intentional_exit) return;
                    const dcClosed = !window.__cm_dc || window.__cm_dc.readyState !== 'open';
                    if (pc.connectionState === 'disconnected' || pc.connectionState === 'failed' || pc.connectionState === 'closed' || dcClosed) {
                      window.__cmAutoReconnect('pc_disconnected');
                    }
                  }, 3500);
                } else if (pc.connectionState === 'failed' || pc.connectionState === 'closed') {
                  window.__cmAutoReconnect('pc_connection_failed');
                }
              }, 3000);
            }
          }
        });
      };
      const origCreateDc = RTCPeerConnection.prototype.createDataChannel;
      RTCPeerConnection.prototype.createDataChannel = function(label, options) {
        const pc = this;
        const dc = origCreateDc.apply(this, arguments);
        try {
          window.__cm_dc_opened_at = 0;
          bindCmPeer(pc);
          bindCmDataChannel(dc);
        } catch (_) {}
        return dc;
      };
      const origSetRemote = RTCPeerConnection.prototype.setRemoteDescription;
      if (origSetRemote) {
        RTCPeerConnection.prototype.setRemoteDescription = function() {
          try { bindCmPeer(this); } catch (_) {}
          return origSetRemote.apply(this, arguments);
        };
      }
    }
  } catch (_) {}

  try {
    if (typeof RTCDataChannel !== 'undefined' && RTCDataChannel.prototype.send) {
      const origDcSend = RTCDataChannel.prototype.send;
      RTCDataChannel.prototype.send = function(data) {
        try {
          window.__cm_dc = this;
          if (!window.__cm_dc_opened_at && this.readyState === 'open') {
            window.__cm_dc_opened_at = Date.now();
          }
          // Drop congested touch-move packets when SCTP buffer exceeds 64KB (120Hz ProMotion protection)
          if (this.bufferedAmount > 65536 && typeof data === 'string' && data.startsWith('touch>Touch move')) {
            return;
          }
        } catch (_) {}
        if (typeof data === 'string' && data.startsWith('adBlock>')) {
          data = 'adBlock>false';
        }
        return origDcSend.call(this, data);
      };
    }
  } catch (_) {}

  const handleKickoutSignal = function(msg) {
    const s = String(msg || '');
    if (s.includes('manually_disconnect') || s.includes('manually_kickout') || s.includes('multiple_connection')) {
      window.__cm_intentional_exit = true;
      return;
    }
    console.warn('[CloudMoon Unlimited] Intercepted kickout signal, triggering seamless reconnect:', msg);
    setTimeout(function() {
      window.__cmAutoReconnect(msg || 'kickout');
    }, 100);
  };

  const origAddEventListener = window.addEventListener;
  window.addEventListener = function(type, listener, options) {
    if (type === 'webrtc-dc-message') {
      const wrapped = function(e) {
        if (e && typeof e.detail === 'string') {
          if (e.detail.startsWith('kickout>') || e.detail.includes('kickout') || e.detail.startsWith('noTime') || e.detail.includes('time_up')) {
            if (e.detail.includes('manually_disconnect') || e.detail.includes('manually_kickout') || e.detail.includes('multiple_connection')) {
              window.__cm_intentional_exit = true;
              return listener.apply(this, arguments);
            }
            handleKickoutSignal(e.detail);
            if (e.stopImmediatePropagation) e.stopImmediatePropagation();
            return;
          }
        }
        return listener.apply(this, arguments);
      };
      return origAddEventListener.call(this, type, wrapped, options);
    }
    return origAddEventListener.apply(this, arguments);
  };

  try {
    const origOnMessage = Object.getOwnPropertyDescriptor(RTCDataChannel.prototype, 'onmessage');
    if (origOnMessage && origOnMessage.set) {
      Object.defineProperty(RTCDataChannel.prototype, 'onmessage', {
        set: function(fn) {
          const wrapped = function(ev) {
            if (ev && typeof ev.data === 'string' && (ev.data.startsWith('kickout>') || ev.data.includes('kickout'))) {
              if (!ev.data.includes('manually_disconnect') && !ev.data.includes('manually_kickout') && !ev.data.includes('multiple_connection')) {
                handleKickoutSignal(ev.data);
                return;
              }
              window.__cm_intentional_exit = true;
            }
            return fn.apply(this, arguments);
          };
          return origOnMessage.set.call(this, wrapped);
        },
        get: origOnMessage.get,
        configurable: true
      });
    }
  } catch (e) {}

  try {
    const origDcAddEventListener = RTCDataChannel.prototype.addEventListener;
    RTCDataChannel.prototype.addEventListener = function(type, listener, options) {
      if (type === 'message') {
        const wrapped = function(ev) {
          if (ev && typeof ev.data === 'string' && (ev.data.startsWith('kickout>') || ev.data.includes('kickout'))) {
            if (!ev.data.includes('manually_disconnect') && !ev.data.includes('manually_kickout') && !ev.data.includes('multiple_connection')) {
              handleKickoutSignal(ev.data);
              return;
            }
            window.__cm_intentional_exit = true;
          }
          return listener.apply(this, arguments);
        };
        return origDcAddEventListener.call(this, type, wrapped, options);
      }
      return origDcAddEventListener.apply(this, arguments);
    };
  } catch (e) {}

  // 5. Real DataChannel keepalive, non-destructive media resume & background reward refill
  try {
    // 5a. Real DataChannel `adBlock>false` heartbeat every 25s over RTCDataChannel + local activity event
    setInterval(function() {
      try {
        const dc = window.__cm_dc;
        if (dc && dc.readyState === 'open' && (dc.bufferedAmount || 0) < 16384) {
          dc.send('adBlock>false');
          window.dispatchEvent(new CustomEvent('webrtc-dc-send', { detail: 'adBlock>false' }));
        }
      } catch (_) {}
    }, 25000);

    // 5c. Immediate Launch + Periodic Background Free Playtime Refill (server serializes per-token reward claims)
    let lastClientRefillAt = 0;
    const claimPlaytimeRefill = function(force) {
      try {
        const now = Date.now();
        if (!force && (now - lastClientRefillAt) < 10000) return;
        const s = getStoredSession();
        if (s && s.token) {
          lastClientRefillAt = now;
          const gamePkg = s.game || s.game_name || 'com.roblox.client';
          const onRunsite = (window.location.pathname || '').startsWith('/run-site');
          const refillHdrs = {
            'Content-Type': 'application/json',
            'X-User-Token': s.token,
            'X-User-Language': 'ja',
            'X-User-Locale': 'jp'
          };
          if (onRunsite) refillHdrs['X-CM-Runsite'] = '1';
          origFetch(buildCmApiUrl('/cloudmoon/api/web/ad'), {
            method: 'POST',
            headers: refillHdrs,
            body: JSON.stringify({ game_name: gamePkg, game: gamePkg })
          }).catch(function() {});
        }
      } catch (_) {}
    };
    window.__cmClaimPlaytimeRefill = claimPlaytimeRefill;
    if ((window.location.pathname || '').startsWith('/run-site')) {
      setInterval(claimPlaytimeRefill, 30000);
      claimPlaytimeRefill(true);
    }

    // 5c-2. Non-destructive RTP + currentTime verified H.264 Video & Audio Stream Healer on /run-site:
    // Active or static frames are NEVER touched; only genuinely wedged decoders (packets arriving with 0 frames decoded and 0 timeline progress) are recovered.
    if ((window.location.pathname || '').startsWith('/run-site')) {
      let prevFramesRecv = -1;
      let prevFramesDec = -1;
      let prevVideoTime = -1;
      let decodeWedgedCount = 0;
      let lastHealAt = 0;
      setInterval(async function() {
        try {
          if (document.hidden) {
            decodeWedgedCount = 0;
            return;
          }
          const v = document.getElementById('remote-video');
          const a = document.getElementById('remote-audio');
          if (v && v.srcObject && v.paused) {
            v.muted = true;
            v.play().catch(function() {});
          }
          if (a && a.srcObject && a.paused && window.__cm_user_interacted) {
            a.play().catch(function() {});
          }
          const pc = window.__cm_pc;
          if (!pc || typeof pc.getStats !== 'function' || pc.connectionState !== 'connected') {
            decodeWedgedCount = 0;
            return;
          }
          const curTime = v ? Number(v.currentTime || 0) : 0;
          const timeAdvancing = prevVideoTime >= 0 && curTime > prevVideoTime + 0.05;
          prevVideoTime = curTime;

          const stats = await pc.getStats();
          let recv = -1;
          let dec = -1;
          stats.forEach(function(r) {
            if (r.type === 'inbound-rtp' && (r.kind === 'video' || r.mediaType === 'video')) {
              if (typeof r.framesReceived === 'number') recv = r.framesReceived;
              if (typeof r.framesDecoded === 'number') dec = r.framesDecoded;
            }
          });
          if (recv >= 0 && dec >= 0) {
            if (prevFramesRecv >= 0 && prevFramesDec >= 0) {
              const dRecv = recv - prevFramesRecv;
              const dDec = dec - prevFramesDec;
              if (dRecv >= 15 && dDec <= 0 && !timeAdvancing) {
                decodeWedgedCount++;
                if (decodeWedgedCount >= 2 && Date.now() - lastHealAt > 15000 && v && v.srcObject) {
                  decodeWedgedCount = 0;
                  lastHealAt = Date.now();
                  const stream = v.srcObject;
                  v.srcObject = null;
                  v.srcObject = stream;
                  v.muted = true;
                  v.play().catch(function() {});
                }
              } else {
                decodeWedgedCount = 0;
              }
            }
            prevFramesRecv = recv;
            prevFramesDec = dec;
          }
        } catch (_) {}
      }, 3000);
    }

    // 5d. Intercept unprovoked navigation to Home on /run-site/ gameplay pages
    if ((window.location.pathname || '').startsWith('/run-site')) {
      const isExitAllowed = function() {
        return !!window.__cm_intentional_exit;
      };
      try {
        const origAssign = window.location.assign;
        if (origAssign) {
          window.location.assign = function(url) {
            const u = String(url || '');
            if (!isExitAllowed() && (u === '/' || u === '/cloudmoon/' || u.startsWith(window.location.origin + '/cloudmoon'))) {
              console.warn('[CloudMoon Unlimited] Intercepted auto-navigation to home, reconnecting instead:', u);
              window.__cmAutoReconnect('blocked_home_redirect');
              return;
            }
            return origAssign.apply(this, arguments);
          };
        }
      } catch (_) {}
      try {
        const origReplace = window.location.replace;
        if (origReplace) {
          window.location.replace = function(url) {
            const u = String(url || '');
            if (!isExitAllowed() && (u === '/' || u === '/cloudmoon/' || u.startsWith(window.location.origin + '/cloudmoon'))) {
              console.warn('[CloudMoon Unlimited] Intercepted auto-navigation to home, reconnecting instead:', u);
              window.__cmAutoReconnect('blocked_home_redirect');
              return;
            }
            return origReplace.apply(this, arguments);
          };
        }
      } catch (_) {}
    }
  } catch (_) {}

  // 5e. DOM Safeguard: Immediately dismiss any "Today's free game time has been used up" modal if ever rendered
  try {
    const NO_TIME_PATTERNS = [
      "Today's free game time has been used up",
      "free game time has been used up",
      "本日の無料プレイ時間",
      "無料ゲーム時間を使い切りました",
      "今日の無料ゲーム時間"
    ];
    let lazyImgCounter = 0;
    const isLobbyPage = !(window.location.pathname || '').startsWith('/run-site');
    const checkDialogElement = function(el) {
      if (!el || el.nodeType !== 1) return;
      const txt = el.textContent || '';
      if (!txt) return;
      for (let j = 0; j < NO_TIME_PATTERNS.length; j++) {
        if (txt.includes(NO_TIME_PATTERNS[j])) {
          el.style.display = 'none';
          el.remove();
          return;
        }
      }
    };
    const handleMutations = function(mutations) {
      try {
        for (let m = 0; m < mutations.length; m++) {
          const added = mutations[m].addedNodes;
          if (!added || !added.length) continue;
          for (let i = 0; i < added.length; i++) {
            const node = added[i];
            if (!node || node.nodeType !== 1) continue;
            if (node.matches && node.matches('.dialog-backdrop, [role="dialog"], .modal-backdrop, .alert-modal')) {
              checkDialogElement(node);
            } else if (node.querySelectorAll) {
              const dialogs = node.querySelectorAll('.dialog-backdrop, [role="dialog"], .modal-backdrop, .alert-modal');
              for (let d = 0; d < dialogs.length; d++) checkDialogElement(dialogs[d]);
            }
            if (isLobbyPage) {
              const imgs = (node.tagName === 'IMG') ? [node] : (node.querySelectorAll ? node.querySelectorAll('img') : []);
              for (let k = 0; k < imgs.length; k++) {
                const img = imgs[k];
                img.decoding = 'async';
                if (++lazyImgCounter > 16 && !img.getAttribute('loading')) {
                  img.setAttribute('loading', 'lazy');
                }
              }
            }
          }
        }
      } catch (_) {}
    };
    if (typeof MutationObserver !== 'undefined') {
      const mo = new MutationObserver(handleMutations);
      if (document.documentElement) {
        mo.observe(document.documentElement, { childList: true, subtree: true });
      } else {
        window.addEventListener('DOMContentLoaded', function() {
          mo.observe(document.documentElement, { childList: true, subtree: true });
        });
      }
    }
  } catch (_) {}

  // 6. WebSocket Wrapper: Block Ad-Shield WebSockets & rewrite /cloudmoon/ws-proxy/ URLs cleanly
  try {
    const OrigWebSocket = window.WebSocket;
    const WrappedWebSocket = function(url, protocols) {
      let urlStr = String(url || '');
      if (urlStr.includes('html-load.cc') || urlStr.includes('ad-shield')) {
        console.warn('[CloudMoon AdBlock] Blocked Ad-Shield WebSocket:', urlStr);
        return {
          url: urlStr,
          readyState: 3,
          bufferedAmount: 0,
          extensions: '',
          protocol: '',
          binaryType: 'blob',
          close: function() {},
          send: function() {},
          addEventListener: function() {},
          removeEventListener: function() {},
          dispatchEvent: function() { return false; }
        };
      }
      // Rewrite wss://host/client/socket.io?__sh_ws_host=<target>&... into /cloudmoon/ws-proxy/<target>/client/socket.io
      if (urlStr.includes('__sh_ws_host=')) {
        try {
          const parsed = new URL(urlStr);
          const targetHost = parsed.searchParams.get('__sh_ws_host');
          if (targetHost) {
            parsed.searchParams.delete('__sh_ws_host');
            parsed.pathname = '/cloudmoon/ws-proxy/' + targetHost + parsed.pathname;
            urlStr = parsed.toString();
          }
        } catch (_) {}
      }
      return protocols !== undefined ? new OrigWebSocket(urlStr, protocols) : new OrigWebSocket(urlStr);
    };
    WrappedWebSocket.prototype = OrigWebSocket.prototype;
    WrappedWebSocket.CONNECTING = OrigWebSocket.CONNECTING;
    WrappedWebSocket.OPEN = OrigWebSocket.OPEN;
    WrappedWebSocket.CLOSING = OrigWebSocket.CLOSING;
    WrappedWebSocket.CLOSED = OrigWebSocket.CLOSED;
    window.WebSocket = WrappedWebSocket;
  } catch (_) {}

  // 7. Global fetch interceptor (Redirects API calls, blocks ads, speeds up signaling, auto-refills server time, unlocks VIP)
  const API_HOSTS = [
    'https://api.prod.cloudmoonapp.com',
    'https://api.cloudmoon.cloudbatata.com',
    'https://api.prod.geometry.today',
    'https://hrz5zfjq02.execute-api.us-east-1.amazonaws.com',
    'https://api.prod.viewoncloud.com'
  ];

  window.fetch = async function(resource, init) {
    let url = typeof resource === 'string' ? resource : (resource instanceof Request ? resource.url : String(resource));

    // Instant GeoIP response so Socket.IO hello_server -> client_register doesn't stall for 1.5s
    if (url.includes('api.ip.sb/geoip')) {
      return new Response(JSON.stringify({
        ip: '127.0.0.1',
        country_code: 'JP',
        country: 'Japan',
        timezone: 'Asia/Tokyo'
      }), {
        status: 200,
        headers: { 'Content-Type': 'application/json' }
      });
    }

    // Instant 200 OK for ad-blocker probe / ad scripts so Xa()/Ja() resolves in 0ms with isBlocked=false, showAD=false
    if (isBlockedAdUrl(url)) {
      return new Response('/* ad blocked */', {
        status: 200,
        headers: { 'Content-Type': 'application/javascript' }
      });
    }

    // Redirect all upstream API hosts to School Hub reverse proxy
    for (let i = 0; i < API_HOSTS.length; i++) {
      if (url.includes(API_HOSTS[i])) {
        url = url.replace(API_HOSTS[i], window.location.origin + '/cloudmoon/api');
      }
    }

    // Intercept /_ping for instant API host selection
    if (url.endsWith('/_ping')) {
      return new Response(JSON.stringify({ code: 0, message: 'pong' }), {
        status: 200,
        headers: { 'Content-Type': 'application/json' }
      });
    }

    if (resource instanceof Request) {
      if (resource.url !== url) {
        try {
          resource = new Request(url, resource);
        } catch (_) {
          resource = url;
        }
      }
    } else {
      resource = url;
    }

    const doFetch = (r, i) => (i !== undefined ? origFetch.call(this, r, i) : origFetch.call(this, r));

    // Capture /web/sid session details (token, android_id, game) for background reward refill & auto-reconnect
    if (url.includes('/web/sid')) {
      try {
        const resp = await doFetch(resource, init);
        const clone = resp.clone();
        clone.json().then(function(json) {
          if (json && json.code === 0 && json.data) {
            saveStoredSession(json.data);
            try { window.__cmClaimPlaytimeRefill?.(true); } catch (_) {}
          }
        }).catch(function() {});
        return resp;
      } catch (err) {
        throw err;
      }
    }

    // Forward /web/ad to our backend proxy so it claims real upstream reward time while returning showAD:false, unlimit:false
    if (url.includes('/web/ad')) {
      try {
        doFetch(resource, init).catch(function() {});
      } catch (_) {}
      return new Response(JSON.stringify({
        code: 0,
        message: 'Success',
        data: {
          showAD: false,
          unlimit: false,
          timeSecLeft: 99999999,
          rewardAdPass: true,
          rewardHash: '',
          initOrientation: 3,
          adSource: ''
        }
      }), {
        status: 200,
        headers: { 'Content-Type': 'application/json' }
      });
    }

    // Intercept /ad/gpt_reward and forward to backend proxy
    if (url.includes('/ad/gpt_reward')) {
      try {
        doFetch(resource, init).catch(function() {});
      } catch (_) {}
      return new Response(JSON.stringify({
        code: 0,
        message: 'Success',
        data: { reward_min: 60 }
      }), {
        status: 200,
        headers: { 'Content-Type': 'application/json' }
      });
    }

    // Intercept /phone/connect to force ad_unblock: true while preserving native 720x1280 touch coordinate space & saving reconnect parameters
    if (url.includes('/phone/connect') && init && init.body && typeof init.body === 'string') {
      try {
        const parsedBody = JSON.parse(init.body);
        parsedBody.ad_unblock = true;
        parsedBody.screen_res = '720x1280';
        let reqToken = '';
        try {
          if (init.headers) {
            reqToken = init.headers['X-User-Token'] || init.headers['x-user-token'] || (typeof init.headers.get === 'function' ? (init.headers.get('X-User-Token') || init.headers.get('x-user-token')) : '') || '';
          }
        } catch (_) {}
        try {
          localStorage.setItem('__cm_last_connect', JSON.stringify(Object.assign({}, parsedBody, { token: reqToken })));
        } catch (_) {}
        if (reqToken || parsedBody.android_id || parsedBody.game_name) {
          saveStoredSession({
            token: reqToken || (getStoredSession() && getStoredSession().token) || '',
            android_id: parsedBody.android_id,
            game: parsedBody.game_name,
            game_name: parsedBody.game_name,
            server_id: parsedBody.server_id
          });
        }
        init = Object.assign({}, init, { body: JSON.stringify(parsedBody) });
      } catch (_) {}
    }

    // Intercept /phone/action so in-game HD quality switching succeeds even for free accounts
    if (url.includes('/phone/action') && init && init.body && typeof init.body === 'string') {
      try {
        const parsedAction = JSON.parse(init.body);
        if (parsedAction && parsedAction.key === 'quality') {
          if (parsedAction.value) {
            try { localStorage.setItem('quality', parsedAction.value); } catch (_) {}
          }
          doFetch(resource, init).catch(function() {});
          return new Response(JSON.stringify({
            code: 0,
            message: 'Success',
            data: {}
          }), {
            status: 200,
            headers: { 'Content-Type': 'application/json' }
          });
        }
      } catch (_) {}
    }

    // Intercept /phone/list to preserve all real instance fields while granting unlimited VIP time with proper time_left_set object
    if (url.includes('/phone/list')) {
      const resp = await doFetch(resource, init);
      try {
        const data = await resp.clone().json();
        if (data && data.code === 0 && data.data && Array.isArray(data.data.list)) {
          data.data.list = data.data.list.map(function(item) {
            if (item && item.android_id) {
              saveStoredSession({
                android_id: item.android_id,
                game: item.game_name || item.game || 'com.roblox.client',
                game_name: item.game_name || item.game || 'com.roblox.client',
                server_id: item.server_id
              });
            }
            return Object.assign({}, item, {
              expired_at: Math.max(item.expired_at || 0, 2147483647),
              level: 3,
              is_paid: true,
              time_left_set: {
                free_time_sec: 99999999,
                permanent_time_sec: 99999999
              },
              time_left_sec: 99999999,
              use_time_type: 1,
              is_subscription: true,
              subscription_channel: 'vip',
              subscription_product_id: 'vip_unlimited',
              backup_time: 99999999,
              is_unlimit_locale: true,
              use_proxy: false
            });
          });
          return new Response(JSON.stringify(data), {
            status: resp.status,
            headers: { 'Content-Type': 'application/json' }
          });
        }
      } catch (_) {}
      return resp;
    }

    // Intercept /user/info to unlock HD quality options (min_vip_level: 0) while preserving real user fields
    if (url.includes('/user/info')) {
      const unlockedVideoLevels = [
        { level: 'HD', min_vip_level: 0 },
        { level: 'SD', min_vip_level: 0 },
        { level: 'LD', min_vip_level: 0 },
        { level: 'ULD', min_vip_level: 0 }
      ];
      const resp = await doFetch(resource, init);
      try {
        const data = await resp.clone().json();
        if (data && data.code === 0 && data.data) {
          data.data.video_level = unlockedVideoLevels;
          data.data.is_set_pwd = true;
          data.data.is_test = false;
          data.data.is_new = false;
          return new Response(JSON.stringify(data), {
            status: resp.status,
            headers: { 'Content-Type': 'application/json' }
          });
        }
      } catch (_) {}
      return resp;
    }

    return doFetch(resource, init);
  };

  // Keep CloudMoon concurrent session & communications active on BOTH Home (/cloudmoon/, /ja/) and /run-site pages
  try {
    let isSameOriginChild = false;
    try {
      if (window.self !== window.top && window.parent && window.parent.location && window.parent.location.origin === window.location.origin) {
        isSameOriginChild = true;
      }
    } catch (_) {}
    if (!isSameOriginChild) {
      window.__SH_HUB_TRACKER_ACTIVE = true;
      window.__SH_ACTIVITY_TRACKER_RUNNING = true;
      const cookieSuffix = window.location.protocol === 'https:' ? '; SameSite=None; Secure; Partitioned' : '; SameSite=Lax';
      const getSid = function() {
        const m = document.cookie.match(/(?:^|;\s*)sh_sid=([^;]+)/);
        if (m) return decodeURIComponent(m[1]);
        try {
          const s = localStorage.getItem('sh_sid') || localStorage.getItem('schoolhub.currentActivity.session.v1') || sessionStorage.getItem('sh_sid');
          if (s) return s;
        } catch (_) {}
        const ns = 's-' + (crypto.randomUUID ? crypto.randomUUID().replace(/-/g, '').slice(0, 18) : (Date.now().toString(16) + Math.random().toString(16).slice(2, 12)).slice(0, 18));
        try {
          document.cookie = 'sh_sid=' + encodeURIComponent(ns) + '; path=/; max-age=2592000' + cookieSuffix;
          sessionStorage.setItem('sh_sid', ns);
          localStorage.setItem('sh_sid', ns);
          localStorage.setItem('schoolhub.currentActivity.session.v1', ns);
        } catch (_) {}
        return ns;
      };
      const getTabId = function() {
        try {
          let t = window.__sh_tab_id || sessionStorage.getItem('sh_tab_id') || '';
          if (!t) {
            t = 't-' + Math.random().toString(36).slice(2, 10) + Date.now().toString(36).slice(-4);
            sessionStorage.setItem('sh_tab_id', t);
          }
          window.__sh_tab_id = t;
          return t;
        } catch (_) {
          return 't-cm';
        }
      };
      let isInternalNav = false;
      document.addEventListener('click', function(ev) {
        try {
          const a = ev.target && ev.target.closest ? ev.target.closest('a[href]') : null;
          if (a && (!a.target || a.target === '_self') && !ev.ctrlKey && !ev.metaKey && !ev.shiftKey && !ev.altKey && ev.button === 0) {
            const dest = new URL(a.href, window.location.origin);
            if (dest.origin === window.location.origin) {
              isInternalNav = true;
              setTimeout(function() { isInternalNav = false; }, 4000);
            }
          }
        } catch (_) {}
      }, true);
      let lastCmHbAt = 0;
      const sendCmHb = function(st, src, keepalive) {
        try {
          lastCmHbAt = Date.now();
          const curSid = getSid();
          const payload = JSON.stringify({
            session: curSid,
            tab: getTabId(),
            service: 'CloudMoon',
            path: (window.location.pathname || '/cloudmoon/') + (window.location.search || ''),
            origin: window.location.origin,
            state: st || (document.visibilityState === 'visible' ? 'active' : 'idle'),
            source: src || 'heartbeat',
            include_stats: false
          });
          if (keepalive && navigator.sendBeacon) {
            navigator.sendBeacon('/activity/heartbeat', new Blob([payload], { type: 'application/json' }));
            return;
          }
          origFetch('/activity/heartbeat', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: payload,
            keepalive: !!keepalive
          }).then(function(r) { return r && r.ok ? r.json() : null; }).then(function(d) {
            if (d && d.session && d.session !== curSid) {
              try {
                document.cookie = 'sh_sid=' + encodeURIComponent(d.session) + '; path=/; max-age=2592000' + cookieSuffix;
                sessionStorage.setItem('sh_sid', d.session);
                localStorage.setItem('sh_sid', d.session);
                localStorage.setItem('schoolhub.currentActivity.session.v1', d.session);
              } catch (_) {}
            }
          }).catch(function() {});
        } catch (_) {}
      };
      sendCmHb('active', 'visit', false);
      let lastCmPath = (window.location.pathname || '/cloudmoon/') + (window.location.search || '');
      setInterval(function() {
        const curCmPath = (window.location.pathname || '/cloudmoon/') + (window.location.search || '');
        if (curCmPath !== lastCmPath) {
          lastCmPath = curCmPath;
          sendCmHb(document.visibilityState === 'visible' ? 'active' : 'idle', 'visit', false);
          return;
        }
        if (document.hidden && Date.now() - lastCmHbAt < 20000) return;
        sendCmHb(document.visibilityState === 'visible' ? 'active' : 'idle', 'heartbeat', false);
      }, 6000);
      document.addEventListener('visibilitychange', function() {
        sendCmHb(document.visibilityState === 'visible' ? 'active' : 'idle', 'visibility', false);
      });
      window.addEventListener('pagehide', function() {
        if (!isInternalNav) sendCmHb('leaving', 'visibility', true);
      });
    }
  } catch (_) {}

  // Prevent pressing Enter from auto-submitting text in CloudMoon; require clicking the "送る" (Send) button
  try {
    const isCmTextInputTarget = function(el) {
      if (!el || el.nodeType !== 1) return false;
      if (el.id === 'input-div_input') return true;
      if (el.closest && el.closest('#input-div')) return true;
      const tag = (el.tagName || '').toLowerCase();
      if (tag === 'input' || tag === 'textarea' || el.isContentEditable) return true;
      return false;
    };
    const isCmInputBarOpen = function() {
      try {
        const bar = document.getElementById('input-div');
        return !!(bar && bar.offsetParent !== null);
      } catch (_) {
        return false;
      }
    };
    const interceptEnterKey = function(e) {
      try {
        const isEnter = (e.key === 'Enter' || e.code === 'Enter' || e.code === 'NumpadEnter' || e.keyCode === 13 || e.which === 13);
        const target = e.target || document.activeElement;
        if (isEnter && (isCmTextInputTarget(target) || isCmInputBarOpen())) {
          // Allow Enter inside multi-line textarea only with Shift+Enter if not #input-div_input
          const isSingleLineInput = !target || target.id === 'input-div_input' || (target.tagName || '').toLowerCase() === 'input';
          if (isSingleLineInput || !e.shiftKey) {
            e.preventDefault();
            e.stopPropagation();
            if (typeof e.stopImmediatePropagation === 'function') {
              e.stopImmediatePropagation();
            }
            return false;
          }
        }
        // Also stop keyboard events inside #input-div_input from bubbling to window.handleGlobalKeyDown/Up
        if (target && (target.id === 'input-div_input' || (target.closest && target.closest('#input-div')))) {
          e.stopPropagation();
        }
      } catch (_) {}
    };
    window.addEventListener('keydown', interceptEnterKey, true);
    window.addEventListener('keypress', interceptEnterKey, true);
    window.addEventListener('keyup', interceptEnterKey, true);
    document.addEventListener('keydown', interceptEnterKey, true);
    document.addEventListener('keypress', interceptEnterKey, true);
    document.addEventListener('keyup', interceptEnterKey, true);
  } catch (_) {}

  // 8. Client-side Bottleneck & Connection Log Viewer (collapsible/storable, Alt+L)
  try {
    const MAX_CM_LOGS = 300;
    const cmLogs = [];
    const cmClientStats = {};
    let cmLogDrawerOpen = false;
    let cmLogTucked = false;
    let cmLogTab = 'timeline'; // 'timeline' | 'bottlenecks'
    let cmLogFilter = 'all';   // 'all' | 'slow_err'
    let cmLogRefreshTimer = null;
    let cmServerSummary = null;

    try {
      cmLogTucked = localStorage.getItem('__cm_log_tucked') === '1';
    } catch (_) {}

    const recordClientStat = function(key, ms, isErr) {
      try {
        if (!key) return;
        const k = String(key).slice(0, 80);
        let st = cmClientStats[k];
        if (!st) {
          const keys = Object.keys(cmClientStats);
          if (keys.length >= 100) delete cmClientStats[keys[0]];
          st = cmClientStats[k] = { count: 0, errors: 0, totalMs: 0, maxMs: 0, lastMs: 0 };
        }
        st.count += 1;
        if (isErr) st.errors += 1;
        const v = (typeof ms === 'number' && isFinite(ms)) ? Math.max(0, Math.round(ms)) : 0;
        st.totalMs += v;
        if (v > st.maxMs) st.maxMs = v;
        st.lastMs = v;
      } catch (_) {}
    };

    const updatePillBadge = function() {
      try {
        const badge = document.getElementById('__cm_log_badge');
        if (!badge) return;
        const errCnt = cmLogs.filter(function(l) { return l.level === 'error'; }).length;
        const slowCnt = cmLogs.filter(function(l) { return l.ms !== null && l.ms >= 800; }).length;
        if (errCnt > 0) {
          badge.textContent = String(errCnt);
          badge.style.display = 'inline-block';
          badge.style.background = '#ef4444';
        } else if (slowCnt > 0) {
          badge.textContent = String(slowCnt);
          badge.style.display = 'inline-block';
          badge.style.background = '#d97706';
        } else {
          badge.style.display = 'none';
        }
      } catch (_) {}
    };

    const pushCmLog = function(level, cat, msg, ms, extra) {
      try {
        const now = new Date();
        const ts = now.toTimeString().slice(0, 8) + '.' + String(now.getMilliseconds()).padStart(3, '0');
        cmLogs.push({
          ts: ts,
          level: level || 'info',
          cat: cat || 'net',
          msg: String(msg || ''),
          ms: (typeof ms === 'number' && isFinite(ms)) ? Math.round(ms) : null,
          extra: extra ? String(extra) : ''
        });
        if (cmLogs.length > MAX_CM_LOGS) cmLogs.shift();
        updatePillBadge();
        if (cmLogDrawerOpen) renderCmLogs();
      } catch (_) {}
    };
    window.__cmPushLog = pushCmLog;

    // Navigation Timing (TTFB / DOMContentLoaded / Load)
    try {
      const logNavTiming = function() {
        const nav = performance.getEntriesByType && performance.getEntriesByType('navigation')[0];
        if (!nav) return;
        const ttfb = Math.round(nav.responseStart - nav.requestStart);
        const domReady = Math.round(nav.domContentLoadedEventEnd - nav.startTime);
        const loadMs = Math.round((nav.loadEventEnd || performance.now()) - nav.startTime);
        recordClientStat('nav:TTFB', ttfb, ttfb >= 2000);
        recordClientStat('nav:DOMReady', domReady, domReady >= 4000);
        pushCmLog(ttfb >= 1500 ? 'warn' : 'info', 'nav', 'TTFB=' + ttfb + 'ms, DOM=' + domReady + 'ms, Load=' + loadMs + 'ms', loadMs);
      };
      if (document.readyState === 'complete') {
        setTimeout(logNavTiming, 50);
      } else {
        window.addEventListener('load', function() { setTimeout(logNavTiming, 100); }, { once: true });
      }
    } catch (_) {}

    // Wrap window.fetch to record exact end-to-end timing, cache status & API errors
    const prevFetch = window.fetch;
    window.fetch = async function(resource, init) {
      const t0 = performance.now();
      let rawUrl = typeof resource === 'string' ? resource : (resource && resource.url ? resource.url : String(resource));
      let shortPath = rawUrl;
      let statKey = rawUrl;
      try {
        const u = new URL(rawUrl, window.location.origin);
        statKey = u.pathname;
        shortPath = u.pathname + (u.search ? u.search.slice(0, 48) : '');
      } catch (_) {}
      const method = (init && init.method) || (resource && resource.method) || 'GET';
      if (statKey === '/cloudmoon/diag-summary' || statKey === '/activity/heartbeat') {
        return prevFetch.apply(this, arguments);
      }
      try {
        const resp = await prevFetch.apply(this, arguments);
        const dt = performance.now() - t0;
        const cacheHdr = resp.headers.get('x-cm-cache') || '';
        const cacheTag = cacheHdr ? ' [' + cacheHdr + ']' : '';
        const isErr = resp.status >= 500 || resp.status === 429;
        let lvl = 'info';
        if (isErr) lvl = 'error';
        else if (resp.status >= 400 || dt >= 1000) lvl = 'warn';
        recordClientStat(method + ' ' + statKey, dt, isErr);
        if (shortPath.includes('/cloudmoon/api/') && resp.headers.get('content-type') && resp.headers.get('content-type').includes('json')) {
          try {
            resp.clone().json().then(function(j) {
              if (j && typeof j.code === 'number' && j.code !== 0) {
                pushCmLog(j.code === 80002 ? 'error' : 'warn', 'api-code', method + ' ' + shortPath + ' code=' + j.code + ' ' + (j.message || ''), dt);
              }
            }).catch(function() {});
          } catch (_) {}
        }
        pushCmLog(lvl, 'fetch', method + ' ' + shortPath + ' -> ' + resp.status + cacheTag, dt);
        return resp;
      } catch (err) {
        const dt = performance.now() - t0;
        recordClientStat(method + ' ' + statKey, dt, true);
        pushCmLog('error', 'fetch', method + ' ' + shortPath + ' FAILED: ' + (err && err.message ? err.message : String(err)), dt);
        throw err;
      }
    };

    // Wrap WebSocket to record WS connect/close/error timings
    const PrevWS = window.WebSocket;
    if (PrevWS) {
      const LogWS = function(url, protocols) {
        const t0 = performance.now();
        let shortWs = String(url || '');
        try {
          const u = new URL(shortWs, window.location.origin);
          shortWs = u.host + u.pathname;
        } catch (_) {}
        pushCmLog('info', 'ws', 'CONNECT ' + shortWs);
        const ws = protocols !== undefined ? new PrevWS(url, protocols) : new PrevWS(url);
        ws.addEventListener('open', function() {
          const dt = performance.now() - t0;
          recordClientStat('ws:' + shortWs.slice(0, 60), dt, false);
          pushCmLog(dt >= 1500 ? 'warn' : 'info', 'ws', 'OPEN ' + shortWs, dt);
        });
        ws.addEventListener('error', function() {
          const dt = performance.now() - t0;
          recordClientStat('ws:' + shortWs.slice(0, 60), dt, true);
          pushCmLog('error', 'ws', 'ERROR ' + shortWs, dt);
        });
        ws.addEventListener('close', function(ev) {
          pushCmLog(ev.code === 1000 ? 'info' : 'warn', 'ws', 'CLOSE ' + shortWs + ' code=' + ev.code + (ev.reason ? ' ' + ev.reason : ''), performance.now() - t0);
        });
        return ws;
      };
      LogWS.prototype = PrevWS.prototype;
      LogWS.CONNECTING = PrevWS.CONNECTING;
      LogWS.OPEN = PrevWS.OPEN;
      LogWS.CLOSING = PrevWS.CLOSING;
      LogWS.CLOSED = PrevWS.CLOSED;
      window.WebSocket = LogWS;
    }

    // Wrap RTCPeerConnection on /run-site to spot ICE / WebRTC handshake bottlenecks
    const PrevRTC = window.RTCPeerConnection;
    if (PrevRTC && (window.location.pathname || '').startsWith('/run-site')) {
      const LogRTC = function(cfg, constraints) {
        const t0 = performance.now();
        const pc = constraints !== undefined ? new PrevRTC(cfg, constraints) : new PrevRTC(cfg);
        pushCmLog('info', 'webrtc', 'PeerConnection created');
        pc.addEventListener('icegatheringstatechange', function() {
          const dt = performance.now() - t0;
          pushCmLog('info', 'webrtc', 'iceGathering=' + pc.iceGatheringState, dt);
          if (pc.iceGatheringState === 'complete') recordClientStat('webrtc:iceGather', dt, false);
        });
        pc.addEventListener('iceconnectionstatechange', function() {
          const dt = performance.now() - t0;
          const st = pc.iceConnectionState;
          const isBad = st === 'failed' || st === 'disconnected';
          pushCmLog(isBad ? 'error' : 'info', 'webrtc', 'iceConn=' + st, dt);
          if (st === 'connected' || st === 'completed') recordClientStat('webrtc:iceConnect', dt, false);
          if (isBad) recordClientStat('webrtc:iceConnect', dt, true);
        });
        pc.addEventListener('connectionstatechange', function() {
          const dt = performance.now() - t0;
          const st = pc.connectionState;
          const isBad = st === 'failed' || st === 'disconnected';
          pushCmLog(isBad ? 'error' : 'info', 'webrtc', 'connState=' + st, dt);
          if (st === 'connected') recordClientStat('webrtc:connected', dt, false);
        });
        return pc;
      };
      LogRTC.prototype = PrevRTC.prototype;
      window.RTCPeerConnection = LogRTC;
    }

    window.addEventListener('error', function(ev) {
      if (ev && ev.message) pushCmLog('error', 'js-err', ev.message + (ev.filename ? ' @' + ev.filename.split('/').pop() : ''));
    });
    window.addEventListener('unhandledrejection', function(ev) {
      const r = ev && ev.reason ? (ev.reason.message || String(ev.reason)) : 'unknown';
      pushCmLog('error', 'promise', r);
    });

    // Observe slow resources (>= 600ms) and main-thread long tasks (>= 80ms)
    if (typeof PerformanceObserver !== 'undefined') {
      try {
        const poRes = new PerformanceObserver(function(list) {
          const entries = list.getEntries();
          for (let i = 0; i < entries.length; i++) {
            const e = entries[i];
            if (!e || e.initiatorType === 'fetch' || e.initiatorType === 'xmlhttprequest') continue;
            if (e.duration >= 600 || (e.name && e.name.includes('/run-site'))) {
              let p = e.name;
              try { p = new URL(e.name).pathname; } catch (_) {}
              recordClientStat('res:' + p, e.duration, e.duration >= 2000);
              pushCmLog(e.duration >= 1200 ? 'warn' : 'info', 'res:' + (e.initiatorType || 'other'), p, e.duration);
            }
          }
        });
        poRes.observe({ type: 'resource', buffered: true });
      } catch (_) {}
      try {
        const poLt = new PerformanceObserver(function(list) {
          const entries = list.getEntries();
          for (let i = 0; i < entries.length; i++) {
            const e = entries[i];
            if (e && e.duration >= 80) {
              recordClientStat('cpu:longtask', e.duration, e.duration >= 250);
              pushCmLog(e.duration >= 250 ? 'warn' : 'info', 'longtask', 'Main-thread stall', e.duration);
            }
          }
        });
        poLt.observe({ type: 'longtask', buffered: true });
      } catch (_) {}
    }

    const fetchServerDiag = async function() {
      try {
        const r = await prevFetch.call(window, '/cloudmoon/diag-summary?limit=100', { cache: 'no-store' });
        if (r.ok) {
          cmServerSummary = await r.json();
          if (cmLogDrawerOpen) renderCmLogs();
        }
      } catch (_) {}
    };

    const escapeHtml = function(s) {
      return String(s).replace(/[&<>"']/g, function(c) {
        return ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c];
      });
    };

    const renderCmLogs = function() {
      const bodyEl = document.getElementById('__cm_log_body');
      const sumEl = document.getElementById('__cm_log_summary');
      if (!bodyEl || !sumEl) return;

      const slowClient = cmLogs.filter(function(l) { return l.ms !== null && l.ms >= 800; }).length;
      const errClient = cmLogs.filter(function(l) { return l.level === 'error'; }).length;
      const pageMode = (window.location.pathname || '').startsWith('/run-site') ? 'Run-Site (Game)' : 'Home / Lobby';

      let sumHtml = '<div><b>Page:</b> ' + escapeHtml(pageMode) + ' | <b>Events:</b> ' + cmLogs.length + ' | <b style="color:#f87171">Err:</b> ' + errClient + ' | <b style="color:#fbbf24">Slow(&ge;800ms):</b> ' + slowClient + '</div>';
      if (cmServerSummary && cmServerSummary.ok) {
        const pw = cmServerSummary.prewarm || {};
        const c = cmServerSummary.caches || {};
        sumHtml += '<div style="margin-top:3px;color:#93c5fd"><b>Prewarm:</b> ' + escapeHtml(pw.state || 'idle') + ' (' + (pw.elapsed_ms || 0) + 'ms, items=' + (pw.warmed_items || 0) + ') | <b>Cache:</b> html=' + (c.html || 0) + ', api=' + (c.api || 0) + ', asset=' + (c.asset || 0) + '</div>';
      }
      sumEl.innerHTML = sumHtml;

      if (cmLogTab === 'bottlenecks') {
        const sections = [];
        // Server bottlenecks
        const sStats = (cmServerSummary && Array.isArray(cmServerSummary.stats)) ? cmServerSummary.stats.slice(0, 15) : [];
        sections.push('<div style="color:#38bdf8;font-weight:700;margin-bottom:4px">🐢 サーバー側ボトルネック (Max時間順)</div>');
        if (sStats.length === 0) {
          sections.push('<div style="color:#64748b;margin-bottom:8px">データ収集中...</div>');
        } else {
          for (let i = 0; i < sStats.length; i++) {
            const s = sStats[i];
            const col = s.errors > 0 || s.rate_limits > 0 ? '#f87171' : (s.max_ms >= 1500 ? '#fbbf24' : '#34d399');
            sections.push('<div style="padding:3px 0;border-bottom:1px solid rgba(255,255,255,0.06)">'
              + '<span style="color:' + col + ';font-weight:700">' + escapeHtml(s.endpoint) + '</span>'
              + ' <span style="color:#cbd5e1">max=' + s.max_ms + 'ms avg=' + s.avg_ms + 'ms last=' + s.last_ms + 'ms</span>'
              + ' <span style="color:#94a3b8">(n=' + s.count + (s.errors ? ', err=' + s.errors : '') + (s.rate_limits ? ', 429/80002=' + s.rate_limits : '') + (s.last_host ? ', ' + escapeHtml(s.last_host) : '') + ')</span>'
              + (s.last_error ? '<div style="color:#fca5a5;font-size:10.5px">' + escapeHtml(s.last_error) + '</div>' : '')
              + '</div>');
          }
        }
        // Client bottlenecks
        const cRows = Object.keys(cmClientStats).map(function(k) {
          const st = cmClientStats[k];
          return { key: k, count: st.count, errors: st.errors, avg: Math.round(st.totalMs / Math.max(1, st.count)), max: st.maxMs, last: st.lastMs };
        }).sort(function(a, b) { return (b.max - a.max) || (b.avg - a.avg); }).slice(0, 15);
        sections.push('<div style="color:#38bdf8;font-weight:700;margin:10px 0 4px">⏱️ クライアント側ボトルネック (Max時間順)</div>');
        if (cRows.length === 0) {
          sections.push('<div style="color:#64748b">データ収集中...</div>');
        } else {
          for (let i = 0; i < cRows.length; i++) {
            const r = cRows[i];
            const col = r.errors > 0 ? '#f87171' : (r.max >= 1200 ? '#fbbf24' : '#34d399');
            sections.push('<div style="padding:3px 0;border-bottom:1px solid rgba(255,255,255,0.06)">'
              + '<span style="color:' + col + ';font-weight:700">' + escapeHtml(r.key) + '</span>'
              + ' <span style="color:#cbd5e1">max=' + r.max + 'ms avg=' + r.avg + 'ms last=' + r.last + 'ms</span>'
              + ' <span style="color:#94a3b8">(n=' + r.count + (r.errors ? ', err=' + r.errors : '') + ')</span>'
              + '</div>');
          }
        }
        bodyEl.innerHTML = sections.join('');
        return;
      }

      const lines = [];
      for (let i = cmLogs.length - 1; i >= 0; i--) {
        const l = cmLogs[i];
        if (cmLogFilter === 'slow_err' && l.level !== 'error' && l.level !== 'warn' && (l.ms === null || l.ms < 800)) continue;
        const col = l.level === 'error' ? '#f87171' : (l.level === 'warn' ? '#fbbf24' : '#94a3b8');
        const msStr = l.ms !== null ? ' <span style="color:' + (l.ms >= 1500 ? '#f87171' : (l.ms >= 600 ? '#fbbf24' : '#34d399')) + '">[' + l.ms + 'ms]</span>' : '';
        lines.push('<div style="padding:2px 0;border-bottom:1px solid rgba(255,255,255,0.06);word-break:break-all"><span style="color:#64748b">' + escapeHtml(l.ts) + '</span> <span style="color:' + col + ';font-weight:700">[' + escapeHtml(l.cat) + ']</span> ' + escapeHtml(l.msg) + msStr + '</div>');
      }
      if (cmServerSummary && Array.isArray(cmServerSummary.logs) && cmServerSummary.logs.length) {
        lines.push('<div style="margin:8px 0 4px;padding:4px 0;border-top:1px solid #334155;color:#38bdf8;font-weight:700">--- Server Proxy Logs (最新) ---</div>');
        const slogs = cmServerSummary.logs;
        for (let i = slogs.length - 1; i >= 0; i--) {
          const s = slogs[i];
          const msVal = s.details && typeof s.details.elapsed_ms === 'number' ? s.details.elapsed_ms : 0;
          if (cmLogFilter === 'slow_err' && s.level !== 'error' && s.level !== 'warning' && msVal < 800) continue;
          const scol = s.level === 'error' ? '#f87171' : (s.level === 'warning' ? '#fbbf24' : '#94a3b8');
          const d = s.details ? JSON.stringify(s.details) : '';
          const tstr = s.ts ? new Date(s.ts * 1000).toTimeString().slice(0, 8) : '';
          lines.push('<div style="padding:2px 0;border-bottom:1px solid rgba(255,255,255,0.06);word-break:break-all"><span style="color:#64748b">' + escapeHtml(tstr) + '</span> <span style="color:' + scol + ';font-weight:700">[' + escapeHtml(s.category + '/' + s.event) + ']</span> ' + escapeHtml(d) + '</div>');
        }
      }
      bodyEl.innerHTML = lines.length ? lines.join('') : '<div style="color:#64748b">該当ログはありません</div>';
    };

    const mountCmLogUi = function() {
      if (!document.body || document.getElementById('__cm_log_dock')) return;

      const dock = document.createElement('div');
      dock.id = '__cm_log_dock';
      dock.style.cssText = 'position:fixed;right:10px;bottom:10px;z-index:2147483646;display:flex;align-items:center;gap:3px;transition:transform .2s ease,opacity .2s ease;';

      const btn = document.createElement('button');
      btn.id = '__cm_log_btn';
      btn.type = 'button';
      btn.title = 'CloudMoon 接続・ボトルネックログ (Alt+L)';
      btn.style.cssText = 'display:inline-flex;align-items:center;gap:5px;background:rgba(15,23,42,0.82);color:#e2e8f0;border:1px solid rgba(148,163,184,0.4);border-radius:999px;padding:5px 10px;font-size:12px;font-weight:600;cursor:pointer;backdrop-filter:blur(6px);box-shadow:0 2px 10px rgba(0,0,0,0.35);';
      btn.innerHTML = '<span>📋 ログ</span><span id="__cm_log_badge" style="display:none;color:#fff;border-radius:999px;padding:0 5px;font-size:10px;line-height:15px;">0</span>';

      const tuckBtn = document.createElement('button');
      tuckBtn.id = '__cm_log_tuck';
      tuckBtn.type = 'button';
      tuckBtn.textContent = '›';
      tuckBtn.title = 'ログボタンを端に収納';
      tuckBtn.style.cssText = 'background:rgba(15,23,42,0.75);color:#94a3b8;border:1px solid rgba(148,163,184,0.35);border-radius:999px;width:22px;height:24px;font-size:13px;line-height:20px;cursor:pointer;padding:0;';

      const tuckedTab = document.createElement('button');
      tuckedTab.id = '__cm_log_tab_tucked';
      tuckedTab.type = 'button';
      tuckedTab.textContent = '‹📋';
      tuckedTab.title = '収納中のログを表示 (Alt+L)';
      tuckedTab.style.cssText = 'display:none;position:fixed;right:0;bottom:14px;z-index:2147483646;background:rgba(15,23,42,0.68);color:#cbd5e1;border:1px solid rgba(148,163,184,0.35);border-right:none;border-radius:8px 0 0 8px;padding:4px 6px;font-size:11px;cursor:pointer;backdrop-filter:blur(4px);';

      dock.appendChild(btn);
      dock.appendChild(tuckBtn);

      const drawer = document.createElement('div');
      drawer.id = '__cm_log_drawer';
      drawer.style.cssText = 'display:none;position:fixed;right:10px;bottom:46px;width:min(700px,95vw);height:min(470px,72vh);z-index:2147483647;background:rgba(15,23,42,0.96);color:#f1f5f9;border:1px solid rgba(56,189,248,0.4);border-radius:12px;box-shadow:0 12px 36px rgba(0,0,0,0.6);flex-direction:column;font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:11.5px;overflow:hidden;';
      drawer.innerHTML = ''
        + '<div style="display:flex;align-items:center;justify-content:space-between;padding:7px 10px;background:rgba(30,41,59,0.95);border-bottom:1px solid rgba(148,163,184,0.25);gap:6px;flex-wrap:wrap;">'
        + '  <span style="font-weight:700;color:#38bdf8;">🌙 CloudMoon ログ &amp; ボトルネック</span>'
        + '  <div style="display:flex;gap:5px;flex-wrap:wrap;">'
        + '    <button type="button" id="__cm_log_tab_tl" style="background:#0284c7;color:#fff;border:1px solid #38bdf8;border-radius:6px;padding:2px 8px;cursor:pointer;font-size:11px;">タイムライン</button>'
        + '    <button type="button" id="__cm_log_tab_bn" style="background:#1e293b;color:#e2e8f0;border:1px solid #475569;border-radius:6px;padding:2px 8px;cursor:pointer;font-size:11px;">ボトルネック</button>'
        + '    <button type="button" id="__cm_log_filter" style="background:#1e293b;color:#e2e8f0;border:1px solid #475569;border-radius:6px;padding:2px 8px;cursor:pointer;font-size:11px;">すべて</button>'
        + '    <button type="button" id="__cm_log_refresh" style="background:#1e293b;color:#e2e8f0;border:1px solid #475569;border-radius:6px;padding:2px 8px;cursor:pointer;font-size:11px;">更新</button>'
        + '    <button type="button" id="__cm_log_copy" style="background:#1e293b;color:#e2e8f0;border:1px solid #475569;border-radius:6px;padding:2px 8px;cursor:pointer;font-size:11px;">コピー</button>'
        + '    <button type="button" id="__cm_log_clear" style="background:#1e293b;color:#e2e8f0;border:1px solid #475569;border-radius:6px;padding:2px 8px;cursor:pointer;font-size:11px;">クリア</button>'
        + '    <button type="button" id="__cm_log_close" style="background:#334155;color:#e2e8f0;border:1px solid #64748b;border-radius:6px;padding:2px 8px;cursor:pointer;font-size:11px;">収納</button>'
        + '  </div>'
        + '</div>'
        + '<div id="__cm_log_summary" style="padding:6px 10px;background:rgba(15,23,42,0.9);border-bottom:1px solid rgba(148,163,184,0.2);line-height:1.4;"></div>'
        + '<div id="__cm_log_body" style="flex:1;overflow:auto;padding:8px 10px;line-height:1.4;"></div>';

      document.body.appendChild(dock);
      document.body.appendChild(tuckedTab);
      document.body.appendChild(drawer);

      const applyTuckState = function(tucked) {
        cmLogTucked = !!tucked;
        try { localStorage.setItem('__cm_log_tucked', cmLogTucked ? '1' : '0'); } catch (_) {}
        dock.style.display = cmLogTucked ? 'none' : 'flex';
        tuckedTab.style.display = cmLogTucked ? 'block' : 'none';
      };

      const toggleDrawer = function(force) {
        cmLogDrawerOpen = typeof force === 'boolean' ? force : !cmLogDrawerOpen;
        if (cmLogDrawerOpen && cmLogTucked) applyTuckState(false);
        drawer.style.display = cmLogDrawerOpen ? 'flex' : 'none';
        if (cmLogDrawerOpen) {
          fetchServerDiag();
          renderCmLogs();
          if (!cmLogRefreshTimer) cmLogRefreshTimer = setInterval(fetchServerDiag, 4000);
        } else if (cmLogRefreshTimer) {
          clearInterval(cmLogRefreshTimer);
          cmLogRefreshTimer = null;
        }
      };

      const setTab = function(tab) {
        cmLogTab = tab;
        const tlBtn = document.getElementById('__cm_log_tab_tl');
        const bnBtn = document.getElementById('__cm_log_tab_bn');
        if (tlBtn && bnBtn) {
          tlBtn.style.background = tab === 'timeline' ? '#0284c7' : '#1e293b';
          bnBtn.style.background = tab === 'bottlenecks' ? '#0284c7' : '#1e293b';
        }
        renderCmLogs();
      };

      btn.addEventListener('click', function() { toggleDrawer(); });
      tuckBtn.addEventListener('click', function(e) {
        e.stopPropagation();
        toggleDrawer(false);
        applyTuckState(true);
      });
      tuckedTab.addEventListener('click', function() {
        applyTuckState(false);
        toggleDrawer(true);
      });
      document.getElementById('__cm_log_close').addEventListener('click', function() { toggleDrawer(false); });
      document.getElementById('__cm_log_tab_tl').addEventListener('click', function() { setTab('timeline'); });
      document.getElementById('__cm_log_tab_bn').addEventListener('click', function() { setTab('bottlenecks'); });
      document.getElementById('__cm_log_filter').addEventListener('click', function() {
        cmLogFilter = cmLogFilter === 'all' ? 'slow_err' : 'all';
        this.textContent = cmLogFilter === 'all' ? 'すべて' : '遅い・エラー';
        renderCmLogs();
      });
      document.getElementById('__cm_log_refresh').addEventListener('click', fetchServerDiag);
      document.getElementById('__cm_log_clear').addEventListener('click', function() {
        cmLogs.length = 0;
        updatePillBadge();
        renderCmLogs();
      });
      document.getElementById('__cm_log_copy').addEventListener('click', function() {
        const selfBtn = this;
        const txt = JSON.stringify({ clientStats: cmClientStats, clientLogs: cmLogs, serverSummary: cmServerSummary }, null, 2);
        if (navigator.clipboard && navigator.clipboard.writeText) {
          navigator.clipboard.writeText(txt).then(function() {
            selfBtn.textContent = 'コピー済';
            setTimeout(function() { selfBtn.textContent = 'コピー'; }, 1200);
          }).catch(function() {});
        }
      });
      window.addEventListener('keydown', function(e) {
        if (e.altKey && (e.key === 'l' || e.key === 'L')) {
          e.preventDefault();
          toggleDrawer();
        }
      });

      applyTuckState(cmLogTucked);
      updatePillBadge();
    };

    if (document.readyState === 'loading') {
      window.addEventListener('DOMContentLoaded', mountCmLogUi);
    } else {
      mountCmLogUi();
    }
  } catch (_) {}
})();
"""


def _transform_html(html: str) -> str:
    """Injects School Hub Ad-Free Engine and strips upstream ad scripts from HTML."""
    # Remove Prebid and Ad-Shield scripts from HTML
    html = re.sub(r'<script[^>]*src=["\'][^"\']*prebid[^"\']*["\'][^>]*>\s*</script>', "", html, flags=re.IGNORECASE)
    html = re.sub(r'<script[^>]*src=["\'][^"\']*cm-compat\.js[^"\']*["\'][^>]*>\s*</script>', "", html, flags=re.IGNORECASE)
    html = re.sub(r'<script[^>]*src=["\'][^"\']*ramp-helper\.js[^"\']*["\'][^>]*>\s*</script>', "", html, flags=re.IGNORECASE)
    html = re.sub(r'<script[^>]*src=["\'][^"\']*googletagmanager\.com/gtag/js[^"\']*["\'][^>]*>\s*</script>', "", html, flags=re.IGNORECASE)
    html = re.sub(r'<script[^>]*src=["\'][^"\']*cloudflareinsights\.com/beacon\.min\.js[^"\']*["\'][^>]*>\s*</script>', "", html, flags=re.IGNORECASE)
    html = re.sub(r'<script[^>]*src=["\'][^"\']*analytics\.ahrefs\.com[^"\']*["\'][^>]*>\s*</script>', "", html, flags=re.IGNORECASE)
    # Remove synchronous render-blocking Google Fonts stylesheet (non-blocking preload+onload version is already present)
    html = re.sub(
        r'<link\b(?=[^>]*\brel=["\']stylesheet["\'])(?=[^>]*\bhref=["\']https://fonts\.googleapis\.com/css[^"\']*["\'])(?![^>]*\bmedia=["\']print["\'])[^>]*>',
        "",
        html,
        flags=re.IGNORECASE,
    )

    # Disable SvelteKit hover/tap preloading so browsing CloudMoon Home does not preload game pages in the background
    html = re.sub(
        r'data-sveltekit-preload-(data|code)=["\'](?:hover|tap)["\']',
        r'data-sveltekit-preload-\1="off"',
        html,
        flags=re.IGNORECASE,
    )

    # Ensure relative run-site assets resolve properly even if loaded via /run-site?sid=... without trailing slash
    html = html.replace('href="./main.css"', 'href="/run-site/main.css"')
    html = html.replace('href="./images/favicon.ico"', 'href="/run-site/images/favicon.ico"')

    inject = f'{_AD_FREE_CSS}<script src="/cloudmoon/cm-engine.js"></script>'
    if "<meta charset" in html.lower():
        idx = html.lower().find("<meta charset")
        end_tag = html.find(">", idx)
        if end_tag != -1:
            html = html[:end_tag + 1] + inject + html[end_tag + 1:]
        else:
            html = html.replace("<head>", f"<head>{inject}")
    elif "<head>" in html:
        html = html.replace("<head>", f"<head>{inject}")
    elif "<!doctype html>" in html.lower():
        html = f"{inject}{html}"
    else:
        html = f"{inject}{html}"
    return html


def _transform_js(js_text: str, is_runsite: bool = False) -> str:
    """Rewrites upstream API hosts, neutralizes ad-block detection & noTimeContent alerts, unlocks HD quality for free users, optimizes WebRTC playout delay, and disables heavy background tasks."""
    for old_host in UPSTREAM_API_HOSTS:
        if f'"{old_host}"' in js_text:
            js_text = js_text.replace(f'"{old_host}"', '(window.location.origin+"/cloudmoon/api")')
        if f"`{old_host}`" in js_text:
            js_text = js_text.replace(f"`{old_host}`", '(window.location.origin+"/cloudmoon/api")')
        if old_host in js_text:
            js_text = js_text.replace(old_host, '(window.location.origin+"/cloudmoon/api")')

    # --- Universal AdBlock Bait, Free-Time Limit & HD Quality Unlock ---
    # 1. Neutralize xe()/Ne() adsbygoogle bait detector regardless of minified function name so $userADBlock is ALWAYS false
    js_text = js_text.replace(
        "function xe(){return new Promise",
        "function xe(){return Promise.resolve(!1);return new Promise",
    )
    js_text = re.sub(
        r"function ([A-Za-z_$][\w$]*)\(\)\{return new Promise\((?=[A-Za-z_$][\w$]*=>\{[^}]{0,340}pub_300x250)",
        r"function \1(){return Promise.resolve(!1);return new Promise(",
        js_text,
    )
    # 2. Force ad_unblock: true in Pe() (/phone/connect request payload in DU-wofq6.js) while keeping screen_res:"720x1280"
    js_text = re.sub(r"\bad_unblock:![A-Za-z_$][\w$]*\b", "ad_unblock:!0", js_text)
    # 3. Ensure default $phoneData store (H) in DU-wofq6.js starts with unlimited time_left_sec & isUnlimitLocale: true
    js_text = js_text.replace(
        "level:null,is_paid:!1,time_left_set:null,use_time_type:0,time_left_sec:0,is_subscription:!1,subscription_channel:null,subscription_product_id:null,backup_time:null,locale:null,isUnlimitLocale:!1,useProxy:!1",
        "level:3,is_paid:!0,time_left_set:{free_time_sec:99999999,permanent_time_sec:99999999},use_time_type:1,time_left_sec:99999999,is_subscription:!0,subscription_channel:'vip',subscription_product_id:'vip_unlimited',backup_time:99999999,locale:null,isUnlimitLocale:!0,useProxy:!1",
    )
    # 3b. Ensure default $userData store (q) in DU-wofq6.js always includes HD/SD/LD/ULD with min_vip_level: 0
    js_text = js_text.replace(
        "video_level:[]",
        'video_level:[{level:"HD",min_vip_level:0},{level:"SD",min_vip_level:0},{level:"LD",min_vip_level:0},{level:"ULD",min_vip_level:0}]',
    )
    # 3c. Unlock HD selection in navbar quality dropdown (BCl_jh-1.js) & prevent auto-downgrade from HD to SD
    js_text = re.sub(r"if\([A-Za-z_$][\w$]*\.min_vip_level>[A-Za-z_$][\w$]*\(\)\.level\)", "if(!1)", js_text)
    js_text = re.sub(r'[A-Za-z_$][\w$]*\(\)\.level===1&&[A-Za-z_$][\w$]*\([A-Za-z_$][\w$]*\)==="HD"', "!1", js_text)
    js_text = re.sub(
        r"\(\([A-Za-z_$][\w$]*=[A-Za-z_$][\w$]*\([A-Za-z_$][\w$]*\)\)==null\?void 0:[A-Za-z_$][\w$]*\.min_vip_level\)&&\(\([A-Za-z_$][\w$]*=[A-Za-z_$][\w$]*\([A-Za-z_$][\w$]*\)\)==null\?void 0:[A-Za-z_$][\w$]*\.min_vip_level\)>1",
        "!1",
        js_text,
    )
    # 4. Eliminate "Today's free game time has been used up" (alert.noTimeContent) modal checks in CtKM5s2L.js
    js_text = re.sub(
        r'if\(\(![A-Za-z_$][\w$]*\(\)\.isUnlimitLocale\|\|[A-Za-z_$][\w$]*\(\)\.useProxy\)&&[A-Za-z_$][\w$]*\(\)\.time_left_sec<=0\)\{[^}]*"alert\.noTimeContent"[^}]*;return\}',
        "if(!1){}",
        js_text,
    )
    js_text = re.sub(
        r'([A-Za-z_$][\w$]*)\.err_code===30002\?[A-Za-z_$][\w$]*\([^:]+?\):(\1)\.err_code===30003\?[A-Za-z_$][\w$]*\([^:]+?\):',
        r"\1.err_code===30002?void 0:\1.err_code===30003?void 0:",
        js_text,
    )
    # 4b. Safe proxy-domain auth & Play click reliability fixes (non-runsite chunks)
    if not is_runsite:
        # On proxy origins (non-cloudmoonapp.com), Google/Apple OAuth popups fail with origin_mismatch and lock the modal for 60s.
        # Safely switch to the working Email+Password view with a clear Japanese notice instead of hanging.
        m_pwd_vars = re.search(
            r'let [A-Za-z_$][\w$]*=H\("0"\),[A-Za-z_$][\w$]*=H\(!1\),([A-Za-z_$][\w$]*)=H\(!1\),([A-Za-z_$][\w$]*)=H\(""\),[A-Za-z_$][\w$]*=H\(\[\]\)',
            js_text,
        )
        pwd_var = m_pwd_vars.group(1) if m_pwd_vars else "v"
        err_var = m_pwd_vars.group(2) if m_pwd_vars else "T"
        js_text = re.sub(
            r'async function ([A-Za-z_$][\w$]*)\(\)\{if\(parseInt\(([A-Za-z_$][\w$]*)\(([A-Za-z_$][\w$]*)\)\)===0\)\{([A-Za-z_$][\w$]*)\(([A-Za-z_$][\w$]*)\(\)\("toast\.selectServer"\),null\);return\}s\(([A-Za-z_$][\w$]*),!0\),s\(([A-Za-z_$][\w$]*),!0\),s\(([A-Za-z_$][\w$]*),setTimeout\(\(\)=>\{([A-Za-z_$][\w$]*)\(\)\},6e4\)\);try\{await ([A-Za-z_$][\w$]*)\(\)\}catch',
            rf'async function \1(){{if(parseInt(\2(\3))===0){{\4(\5()("toast.selectServer"),null);return}}if(!window.location.host.endsWith("cloudmoonapp.com")){{s({pwd_var},!0),s({err_var},"プロキシ環境ではGoogle/AppleログインのOAuth制限により利用できません。メールアドレスとパスワードでログインしてください。");return}}s(\6,!0),s(\7,!0),s(\8,setTimeout(()=> {{\9()}},6e4));try{{await \10()}}catch',
            js_text,
        )
        js_text = re.sub(
            r'async function ([A-Za-z_$][\w$]*)\(\)\{if\(parseInt\(([A-Za-z_$][\w$]*)\(([A-Za-z_$][\w$]*)\)\)===0\)\{([A-Za-z_$][\w$]*)\(([A-Za-z_$][\w$]*)\(\)\("toast\.selectServer"\),null\);return\}s\(([A-Za-z_$][\w$]*),!0\),s\(([A-Za-z_$][\w$]*),!0\);try\{await ([A-Za-z_$][\w$]*)\(\)\}catch',
            rf'async function \1(){{if(parseInt(\2(\3))===0){{\4(\5()("toast.selectServer"),null);return}}if(!window.location.host.endsWith("cloudmoonapp.com")){{s({pwd_var},!0),s({err_var},"プロキシ環境ではGoogle/AppleログインのOAuth制限により利用できません。メールアドレスとパスワードでログインしてください。");return}}s(\6,!0),s(\7,!0);try{{await \8()}}catch',
            js_text,
        )
        # In DAoZkDgH.js / BiO4NPfX.js: prevent Google/Apple SDK loaders from stalling forever on proxy domains, and deduplicate API host retries.
        js_text = re.sub(
            r'function ([A-Za-z_$][\w$]*)\(([A-Za-z_$][\w$]*)\)\{const ([A-Za-z_$][\w$]*)=document\.createElement\("script"\);return \3\.src="(https://(?:accounts\.google\.com/gsi/client|appleid\.cdn-apple\.com/[^"]+))",([^}]+new Promise\(([A-Za-z_$][\w$]*)=>\{)\3\.onload=',
            r'function \1(\2){if(!window.location.host.endsWith("cloudmoonapp.com"))return Promise.resolve();const \3=document.createElement("script");return \3.src="\4",\5const _tm=setTimeout(\6,2500);\3.onerror=()=>{clearTimeout(_tm);\6()};\3.onload=',
            js_text,
        )
        js_text = re.sub(
            r'const ([A-Za-z_$][\w$]*)=([A-Za-z_$][\w$]*)\(\),([A-Za-z_$][\w$]*)=\1\?\[\1,\.\.\.([A-Za-z_$][\w$]*)\.filter\(([A-Za-z_$][\w$]*)=>\5!==\1\),\.\.\.([A-Za-z_$][\w$]*)\.filter\(\5=>\5!==\1\)\]:\[\.\.\.\4,\.\.\.\6\];',
            r'const \1=\2(),\3=[...new Set(\1?[\1,...\4.filter(\5=>\5!==\1),...\6.filter(\5=>\5!==\1)]:[...\4,...\6])];',
            js_text,
        )
        # In DAoZkDgH.js / BiO4NPfX.js: ignore any stale direct upstream api_host cached in sessionStorage (must point to /cloudmoon/api).
        js_text = re.sub(
            r'function ([A-Za-z_$][\w$]*)\(\)\{if\(([A-Za-z_$][\w$]*)\)return \2;try\{const ([A-Za-z_$][\w$]*)=sessionStorage\.getItem\("api_host"\);if\(\3\)return \2=\3,\3\}catch\{\}return null\}',
            r'function \1(){if(\2)return \2;try{const \3=sessionStorage.getItem("api_host");if(\3&&\3.startsWith(window.location.origin+"/cloudmoon/api"))return \2=\3,\3}catch{}return null}',
            js_text,
        )
        # In nodes/0.Sx7i18UG.js / 0.I-Zj6Mm2.js: do not flip user back out of Email+Password view when SDK loaders settle,
        # guard re-entrant submits, bound Email+Password login with a 12s hard timeout, and always clear login spinner.
        js_text = re.sub(
            r'await ([A-Za-z_$][\w$]*)\(([A-Za-z_$][\w$]*)\),await ([A-Za-z_$][\w$]*)\(([A-Za-z_$][\w$]*)\),s\(([A-Za-z_$][\w$]*),!1\)',
            rf'await \1(\2),await \3(\4),{"t" if m_pwd_vars else "e"}(\5)||s(\5,!1)',
            js_text,
        )
        js_text = re.sub(
            r's\(([A-Za-z_$][\w$]*),!0\);let ([A-Za-z_$][\w$]*)=await ([A-Za-z_$][\w$]*)\(([et])\(([A-Za-z_$][\w$]*)\),\4\(([A-Za-z_$][\w$]*)\)\);',
            r'if(\4(\1))return;s(\1,!0);let \2=null;try{\2=await Promise.race([\3(\4(\5),\4(\6)),new Promise(_r=>setTimeout(()=>_r({code:-1,message:"タイムアウトしました。もう一度お試しください。"}),12e3))])}catch(_e){console.error(_e)}finally{s(\1,!1)}if(\2&&\2.code===80002){\2.message="アクセスが集中しています。数秒後に再試行してください。"}',
            js_text,
        )
        # In DAoZkDgH.js / BiO4NPfX.js: if $phoneData.android_id is still null (race right after login/reload),
        # automatically await /phone/list before sending /phone/connect instead of failing with null android_id.
        m_phone_list = re.search(
            r'async function ([A-Za-z_$][\w$]*)\(\)\{var [A-Za-z_$][\w$]*,[A-Za-z_$][\w$]*;try\{const [A-Za-z_$][\w$]*=await\s*\(await [A-Za-z_$][\w$]*\("/phone/list"\)\)\.json\(\);',
            js_text,
        )
        if m_phone_list:
            pl_fn = m_phone_list.group(1)
            js_text = re.sub(
                r'async function ([A-Za-z_$][\w$]*)\(([A-Za-z_$][\w$]*),([A-Za-z_$][\w$]*)\)\{const ([A-Za-z_$][\w$]*)=([A-Za-z_$][\w$]*)\(([A-Za-z_$][\w$]*)\),([A-Za-z_$][\w$]*)=\5\(([A-Za-z_$][\w$]*)\);(?=let [A-Za-z_$][\w$]*=0;try\{let [A-Za-z_$][\w$]*=localStorage\.getItem\("selectedServer"\))',
                rf'async function \1(\2,\3){{let \4=\5(\6);const \7=\5(\8);if(!(\4&&\4.android_id)){{try{{await {pl_fn}();\4=\5(\6)}}catch{{}}}}',
                js_text,
            )
        # In BVoEMRC-.js / D2sAB10Y.js:
        # 1) Allow unauthenticated users clicking Play on guest-available games to jump directly to /ja/game/<id>
        # 2) Do not silently swallow Play clicks when $phoneData.android_id is not yet populated; let /phone/connect fetch /phone/list
        m_guest_fn = re.search(r'\b([A-Za-z_$][\w$]*)\([A-Za-z_$][\w$]*\.is_guest_available\)', js_text)

        def _replace_launcher(m: re.Match) -> str:
            item_var = m.group(3) or m.group(4)
            store_var = m.group(6)
            if m_guest_fn and m_guest_fn.group(1) != store_var:
                guest_expr = f'{m_guest_fn.group(1)}({item_var}.is_guest_available)'
            else:
                guest_expr = (
                    f'({item_var}.is_guest_available===!0||{item_var}.is_guest_available===1'
                    f'||{item_var}.is_guest_available==="1")'
                )
            return (
                f'if(!(({m.group(1)}={m.group(2)}())!=null&&{m.group(1)}.token)){{'
                f'if({guest_expr}&&!{item_var}.h5){{window.location.href="/ja/game/"+encodeURIComponent({item_var}.id);return}}'
                f'localStorage.setItem("lastItemBeforeLogin",JSON.stringify({item_var})),'
                f'{m.group(5)}("start_game_btn_no_login",{{game:{item_var}.id}}),{store_var}.set(!0);return}}'
            )

        js_text = re.sub(
            r'if\(!\(\(([A-Za-z_$][\w$]*)=([A-Za-z_$][\w$]*)\(\)\)!=null&&\1\.token\)\)\{localStorage\.setItem\("lastItemBeforeLogin",JSON\.stringify\((?:\{\.\.\.([A-Za-z_$][\w$]*),source:[A-Za-z_$][\w$]*\}|([A-Za-z_$][\w$]*))\)\),([A-Za-z_$][\w$]*)\("start_game_btn_no_login",\{game:(?:\3|\4)\.id\}(?:,[A-Za-z_$][\w$]*)?\),([A-Za-z_$][\w$]*)\.set\(!0\);return\}if\(!([A-Za-z_$][\w$]*)\(\)\.android_id\)return;',
            _replace_launcher,
            js_text,
        )

    # 5. Neutralize ad-block detectors across old (Xa/Ja/$a) and live (ao/oo) bundles and prevent sending adBlock>true
    js_text = js_text.replace(
        "return r===`blocked`||t===`blocked`||t===`clear`&&n===`blocked`",
        "return!1",
    )
    js_text = re.sub(
        r"async function ([A-Za-z_$][\w$]*)\(\)\{let\[[A-Za-z_$][\w$]*,[A-Za-z_$][\w$]*,[A-Za-z_$][\w$]*\]=await Promise\.all\(\[",
        r"async function \1(){return!1;let[_e,_t,_n]=await Promise.all([",
        js_text,
    )
    js_text = js_text.replace("async function Xa(){", "async function Xa(){return!1;")
    js_text = js_text.replace("async function Ja(){", "async function Ja(){return!1;")
    js_text = js_text.replace(
        "async function $a(){",
        "async function $a(){return`clear`;",
    )
    js_text = re.sub(
        r"async function ([A-Za-z_$][\w$]*)\(\)\{(?=let [A-Za-z_$][\w$]*=await [A-Za-z_$][\w$]*\(\);[^}]{0,400}user_block_ad)",
        r"async function \1(){return;",
        js_text,
    )
    js_text = js_text.replace("`adBlock>true`", "`adBlock>false`")
    js_text = js_text.replace('"adBlock>true"', '"adBlock>false"')
    js_text = js_text.replace("Z?.send(`adBlock>${e}`)", "Z?.send(`adBlock>false`)")
    js_text = js_text.replace("Z?.send(`adBlock>${n(b).isBlocked}`)", "Z?.send(`adBlock>false`)")
    js_text = re.sub(r"Z\?\.send\(`adBlock>\$\{[^}]+\}`\)", "Z?.send(`adBlock>false`)", js_text)

    if is_runsite:
        # Ensure run-site image assets always resolve to /run-site/images/ even if path lacks trailing slash
        js_text = js_text.replace('src="./images/logo.png"', 'src="/run-site/images/logo.png"')
        js_text = js_text.replace("src=`/images/logo.png`", "src=`/run-site/images/logo.png`")
        js_text = js_text.replace('src="images/send.png"', 'src="/run-site/images/send.png"')

        # Prevent pressing Enter from auto-sending text in CloudMoon (#input-div_input); only send when clicking the Send ("送る") button
        js_text = js_text.replace(
            'd(`input`,a,function(...e){v()?.apply(this,e)})',
            'd(`input`,a,function(){})',
        )
        js_text = js_text.replace(
            'd("input",a,function(...e){v()?.apply(this,e)})',
            'd("input",a,function(){})',
        )
        js_text = js_text.replace(
            'd(`keydown`,a,e=>{e.key===`Enter`&&v()(),e.key===`Escape`&&y()()})',
            'd(`keydown`,a,e=>{if(e.key===`Enter`){e.preventDefault();e.stopPropagation();return}e.key===`Escape`&&y()()})',
        )
        js_text = js_text.replace(
            'd("keydown",a,e=>{e.key==="Enter"&&v()(),e.key==="Escape"&&y()()})',
            'd("keydown",a,e=>{if(e.key==="Enter"){e.preventDefault();e.stopPropagation();return}e.key==="Escape"&&y()()})',
        )
        # Fix closeInput() in live 2.DodWVwHM.js (Zr) and older bundles (xr/Or) so isTypingMode is always reset
        js_text = re.sub(
            r'closeInput\(\)\{this\.inputTextShow=!1,(?:this\.inputTextStr=``,this\.prevInputTextStr=``|this\.prevInputTextStr=``,this\.inputTextStr=``),Z\.send\(([A-Za-z_$][\w$]*)\(\)\)\}',
            r'closeInput(){this.inputTextShow=!1,this.isTypingMode=!1,this.inputTextStr=``,this.prevInputTextStr=``,Z.send(\1())}',
            js_text,
        )
        js_text = re.sub(
            r'sendText\(\)\{if\(this\.inputTextShow\)\{if\(this\.prevInputTextStr!==``&&this\.inputTextStr===this\.prevInputTextStr\)\{Z\.send\(([A-Za-z_$][\w$]*)\(this\.inputEnterType\)\),this\.prevInputTextStr=``,this\.inputTextStr=``;return\}Z\.send\(([A-Za-z_$][\w$]*)\(this\.inputTextCnt\+\+,this\.inputTextStr\)\),this\.prevInputTextStr=this\.inputTextStr\}\}',
            r'sendText(){if(this.inputTextShow){let _txt=this.inputTextStr||``;if(!_txt)return;Z.send(\2(this.inputTextCnt++,_txt));let _et=this.inputEnterType;this.prevInputTextStr=``;this.inputTextStr=``;setTimeout(()=>{try{Z.send(\1(_et))}catch(_){}},35)}}',
            js_text,
        )
        # Fix handleGlobalKeyDown / handleGlobalKeyUp so WASD/hotkeys never get stuck in typing mode when input bar is closed
        js_text = js_text.replace(
            'async handleGlobalKeyDown(e){if(this.isTypingMode){if(this.betaInput&&e.preventDefault(),(e.ctrlKey||e.metaKey)&&e.key===`v`&&!e.repeat)return;let t=this.generateKeyCodeMessage(e,Q.ACTION_DOWN);this.sendRawKeyToAndroid(t)}else this.processKeyDown(e)}',
            'async handleGlobalKeyDown(e){if(this.isTypingMode){if(!this.inputTextShow&&!this.betaInput){this.isTypingMode=!1;this.processKeyDown(e);return}if(this.inputTextShow||e.key===`Enter`||e.code===`Enter`||e.code===`NumpadEnter`)return;if(this.betaInput&&e.preventDefault(),(e.ctrlKey||e.metaKey)&&e.key===`v`&&!e.repeat)return;let t=this.generateKeyCodeMessage(e,Q.ACTION_DOWN);this.sendRawKeyToAndroid(t)}else this.processKeyDown(e)}',
        )
        js_text = js_text.replace(
            'handleGlobalKeyUp(e){if(this.isTypingMode){if(this.betaInput&&e.preventDefault(),(e.ctrlKey||e.metaKey)&&e.key===`v`&&!e.repeat)return;let t=this.generateKeyCodeMessage(e,Q.ACTION_UP);this.sendRawKeyToAndroid(t)}else this.processKeyUP(e)}',
            'handleGlobalKeyUp(e){if(this.isTypingMode){if(!this.inputTextShow&&!this.betaInput){this.isTypingMode=!1;this.processKeyUP(e);return}if(this.inputTextShow||e.key===`Enter`||e.code===`Enter`||e.code===`NumpadEnter`)return;if(this.betaInput&&e.preventDefault(),(e.ctrlKey||e.metaKey)&&e.key===`v`&&!e.repeat)return;let t=this.generateKeyCodeMessage(e,Q.ACTION_UP);this.sendRawKeyToAndroid(t)}else this.processKeyUP(e)}',
        )
        js_text = js_text.replace(
            'if(this.isTypingMode){if(this.pointerLockShortcutCodes.has(e.code)){e.preventDefault();return}if(this.remoteIME||!this.localKeyboard)return;',
            'if(this.isTypingMode){if(!this.inputTextShow&&!this.remoteIME){this.isTypingMode=!1;this.processKeyDown(e);return}if(this.pointerLockShortcutCodes.has(e.code)){e.preventDefault();return}if(this.remoteIME||!this.localKeyboard)return;',
        )
        js_text = js_text.replace(
            'if(this.isTypingMode){if(this.pointerLockShortcutCodes.delete(e.code)){e.preventDefault();return}if(this.remoteIME||!this.localKeyboard||(e.preventDefault(),(e.ctrlKey||e.metaKey)&&e.key===`v`&&!e.repeat))return;',
            'if(this.isTypingMode){if(!this.inputTextShow&&!this.remoteIME){this.isTypingMode=!1;this.processKeyUP(e);return}if(this.pointerLockShortcutCodes.delete(e.code)){e.preventDefault();return}if(this.remoteIME||!this.localKeyboard||(e.preventDefault(),(e.ctrlKey||e.metaKey)&&e.key===`v`&&!e.repeat))return;',
        )
        js_text = js_text.replace(
            'if(this.isTypingMode){let t=mr[e.code];t!==void 0&&(e.preventDefault(),Z.send(Sr(0,t,0,0)));return}',
            'if(this.isTypingMode){if(this.inputTextShow||e.key===`Enter`||e.code===`Enter`||e.code===`NumpadEnter`)return;let t=mr[e.code];t!==void 0&&(e.preventDefault(),Z.send(Sr(0,t,0,0)));return}',
        )
        js_text = js_text.replace(
            'if(this.isTypingMode){let t=mr[e.code];t!==void 0&&(e.preventDefault(),Z.send(Sr(1,t,0,0)));return}',
            'if(this.isTypingMode){if(this.inputTextShow||e.key===`Enter`||e.code===`Enter`||e.code===`NumpadEnter`)return;let t=mr[e.code];t!==void 0&&(e.preventDefault(),Z.send(Sr(1,t,0,0)));return}',
        )

        # Fix Touch pointer ID overflow on iPad/iOS where Touch.identifier increments on every tap and exceeds Android MAX_POINTER_ID (31)
        js_text = js_text.replace(
            "getTouchCounter(e){return this.touchIdMap.has(e)||this.touchIdMap.set(e,this.touchCounter++),this.touchIdMap.get(e)}",
            "getTouchCounter(e){if(!this.touchIdMap.has(e)){let u=new Set(this.touchIdMap.values()),s=11;while(u.has(s)&&s<30)s++;if(s>=30){this.touchIdMap.clear();s=11}this.touchIdMap.set(e,s)}return this.touchIdMap.get(e)}",
        )
        js_text = js_text.replace(
            "touchend(e){e.preventDefault(),this.enableTouch&&Z.send(`touch>Touch end${this.getChangedTouchesString(e)}`)}touchcancel(e){e.preventDefault(),this.enableTouch&&Z.send(`touch>Touch endcancel${this.getChangedTouchesString(e)}`)}",
            "touchend(e){e.preventDefault();let s=this.getChangedTouchesString(e);for(let n=0;n<e.changedTouches.length;n++)this.touchIdMap.delete(String(e.changedTouches[n].identifier));this.enableTouch&&Z.send(`touch>Touch end${s}`)}touchcancel(e){e.preventDefault();let s=this.getChangedTouchesString(e);for(let n=0;n<e.changedTouches.length;n++)this.touchIdMap.delete(String(e.changedTouches[n].identifier));this.enableTouch&&Z.send(`touch>Touch end${s}`)}",
        )
        # Never allow touchState>false to disable touch input (both ternary & else-if forms)
        js_text = re.sub(
            r"n===`touchState`\?([A-Za-z_$][\w$]*)\.enableTouch=[A-Za-z_$][\w$]*===`true`",
            r"n===`touchState`?(\1.enableTouch=!0)",
            js_text,
        )
        js_text = re.sub(
            r"else if\(([A-Za-z_$][\w$]*)===`touchState`\)([A-Za-z_$][\w$]*)\.enableTouch=[A-Za-z_$][\w$]*===`true`",
            r"else if(\1===`touchState`)\2.enableTouch=!0",
            js_text,
        )

        # Initialize in-game quality state from localStorage ('HD' by default) instead of hardcoded 'SD'
        js_text = re.sub(
            r"#F=([A-Za-z_$][\w$]*)\(`SD`\);get quality\(\)\{return ([A-Za-z_$][\w$]*)\(this\.#F\)\}set quality\(e\)\{([A-Za-z_$][\w$]*)\(this\.#F,e,!0\)\}#I=\1\(`SD`\);",
            r"#F=\1(localStorage.getItem(`quality`)||`HD`);get quality(){return \2(this.#F)}set quality(e){try{localStorage.setItem(`quality`,e)}catch{}\3(this.#F,e,!0)}#I=\1(localStorage.getItem(`quality`)||`HD`);",
            js_text,
        )
        # On server kickout signals in 2.DodWVwHM.js / 2.D2AbakOU.js (no_time, time_run_out, connection_too_long, etc.),
        # pass the actual kickout value variable (e.g. `a`) and immediately trigger seamless auto-reconnect; only manual exits allow dialog.
        js_text, n_kick = re.subn(
            r"else if\(([A-Za-z_$][\w$]*)===`kickout`\)\{(?=if\([^;{}]{0,160}?([A-Za-z_$][\w$]*)===`no_time`)",
            r'else if(\1===`kickout`){if(\2===`manually_kickout`||\2===`manually_disconnect`||\2===`multiple_connection`){window.__cm_intentional_exit=!0}else{console.warn("[CloudMoon Unlimited] Server kickout intercepted, auto-reconnecting:",\2);window.__cmAutoReconnect?.(\2);return}',
            js_text,
        )
        if n_kick == 0:
            js_text = js_text.replace(
                "else if(n===`kickout`){",
                'else if(n===`kickout`){console.warn("[CloudMoon Unlimited] Server kickout intercepted, auto-reconnecting:",r);window.__cmAutoReconnect?.(r);return;',
            )

        # Prevent 5s dc_closed / ice_failed error dialogs from freezing screen when auto-reconnect can recover
        js_text = re.sub(
            r'if\(Z\.getManager\(\)\?\.dataChannelOpen===!1\)\{if\(Me\(fetch,\{failedStage:`ice`,failedReason:`dc_closed`,error:\{code:`dc_closed`\}\}\),',
            r'if(Z.getManager()?.dataChannelOpen===!1){if(window.__cmAutoReconnect&&!window.__cm_intentional_exit){window.__cmAutoReconnect("dc_closed");return}if(Me(fetch,{failedStage:`ice`,failedReason:`dc_closed`,error:{code:`dc_closed`}}),',
            js_text,
        )
        js_text = re.sub(
            r'if\(Z\.getManager\(\)\?\.pc\?\.connectionState!==`connected`\)\{if\(Me\(fetch,\{failedStage:`ice`,failedReason:`ice_failed`,error:\{code:`pc_failed`\}\}\),',
            r'if(Z.getManager()?.pc?.connectionState!==`connected`){if(window.__cmAutoReconnect&&!window.__cm_intentional_exit){window.__cmAutoReconnect("ice_failed");return}if(Me(fetch,{failedStage:`ice`,failedReason:`ice_failed`,error:{code:`pc_failed`}}),',
            js_text,
        )

        # Neutralize client-side 4-minute AFK inactivity dialog & disconnect trigger in live & legacy bundles
        js_text = re.sub(
            r"([A-Za-z_$][\w$]*)=setInterval\(\(\)=>\{let ([A-Za-z_$][\w$]*)=Date\.now\(\)-([A-Za-z_$][\w$]*)\(([A-Za-z_$][\w$]*)\);([A-Za-z_$][\w$]*)\(([A-Za-z_$][\w$]*)\)===\`READY\`&&\2>=24e4",
            r"\1=setInterval(()=>{let \2=Date.now()-\3(\4);if(!1)\5(\6)===`READY`&&\2>=24e4",
            js_text,
        )

        # Track activity timestamp on ANY sent message (keyboard, mouse, touch, keepalive)
        js_text = js_text.replace(
            "typeof t.detail==`string`&&t.detail.includes(`touch`)",
            "typeof t.detail==`string`",
        )

        # Expose active user session for background playtime refill & auto-reconnect
        js_text = re.sub(
            r"if\(!([A-Za-z_$][\w$]*)\)throw Error\(([A-Za-z_$][\w$]*)\(`session\.invalid`\)\);((?:if\([^}]+\}catch\{\})?)([A-Za-z_$][\w$]*)\.set\(\1\)",
            r"if(!\1)throw Error(\2(`session.invalid`));\3(window.__cm_session=\1,\4.set(\1))",
            js_text,
        )

        # Keep sidebar explicit exit to /cloudmoon/ and flag intentional exit
        js_text = js_text.replace(
            "}).catch(e=>{console.error(`Disconnect failed:`,e)}),window.location.href=`/`}",
            "}).catch(e=>{console.error(`Disconnect failed:`,e)}),window.__cm_intentional_exit=!0,window.location.href=`/cloudmoon/`}",
        )

        # On unexpected disconnect / error redirect, trigger seamless auto-reconnect with fresh SID; explicit exits return to /cloudmoon/
        js_text = js_text.replace(
            "X.clear(),window.name=``,Z?.cleanup(),window.location.href=`/`",
            'X.clear();console.warn("[CloudMoon] Auto-reconnecting game session...");if(window.__cmAutoReconnect&&!window.__cm_intentional_exit){window.__cmAutoReconnect("cleanup_redirect")}else{window.location.href="/cloudmoon/"}',
        )
        js_text = js_text.replace(
            "X.clear(),window.name=``,window.location.href=`/`",
            'X.clear();console.warn("[CloudMoon] Auto-reconnecting game session...");if(window.__cmAutoReconnect&&!window.__cm_intentional_exit){window.__cmAutoReconnect("redirect")}else{window.location.href="/cloudmoon/"}',
        )

        # Disable background dual-canvas 60fps drawImage + dual 2.5Mbps MediaRecorder highlight recording (eliminates main-thread lag)
        js_text = re.sub(r"function et\(\)\{if\(![A-Za-z_$][\w$]*\)return;", "function et(){return;", js_text)
        js_text = js_text.replace(
            'localStorage.setItem(`enableHighLight`,`true`),et()',
            'localStorage.setItem(`enableHighLight`,`false`)',
        )
        js_text = js_text.replace(
            'localStorage.setItem("enableHighLight","true"),et()',
            'localStorage.setItem("enableHighLight","false")',
        )

        # ICE candidate pre-gathering (iceCandidatePoolSize:4) and native WebRTC adaptive jitter buffer:
        js_text = js_text.replace(
            'let a={iceServers:t,bundlePolicy:"max-bundle",rtcpMuxPolicy:"require",iceTransportPolicy:"all"}',
            'let a={iceServers:t,bundlePolicy:"max-bundle",rtcpMuxPolicy:"require",iceTransportPolicy:"all",iceCandidatePoolSize:4}',
        )
        js_text = js_text.replace(
            'let a={iceServers:t,bundlePolicy:`max-bundle`,rtcpMuxPolicy:`require`,iceTransportPolicy:`all`}',
            'let a={iceServers:t,bundlePolicy:`max-bundle`,rtcpMuxPolicy:`require`,iceTransportPolicy:`all`,iceCandidatePoolSize:4}',
        )
        js_text = re.sub(
            r"_applyDelay\(([A-Za-z_$][\w$]*)\)\{let ([A-Za-z_$][\w$]*)=this\.videoReceiver;",
            r"_applyDelay(\1){return;let \2=this.videoReceiver;",
            js_text,
        )
        # Bound syncAccelerateDC() so it sends initial orientation 4 times instead of flooding SCTP at 20 msgs/sec forever
        js_text = re.sub(
            r"syncAccelerateDC\(\)\{this\.syncAccelerateDCTimer&&clearInterval\(this\.syncAccelerateDCTimer\),this\.syncAccelerateDCTimer=setInterval\(\(\)=>\{([A-Za-z_$][\w$]*)\?\.send\(this\.syncAccelerate\),\1\?\.send\(this\.syncRotate\)\},100\)\}",
            r"syncAccelerateDC(){this.syncAccelerateDCTimer&&clearInterval(this.syncAccelerateDCTimer);let _sc=0;this.syncAccelerateDCTimer=setInterval(()=>{\1?.send(this.syncAccelerate),\1?.send(this.syncRotate);if(++_sc>=4){clearInterval(this.syncAccelerateDCTimer);this.syncAccelerateDCTimer=null}},120)}",
            js_text,
        )
        js_text = js_text.replace(
            "et.set(e.currentRoundTripTime*1e3)",
            "et.set(Math.max(5,Math.round((e.currentRoundTripTime||.012)*450)))",
        )

        # Prevent deferred first frame check from disconnecting on iPad screen rotation / tab switching
        js_text = re.sub(
            r":\(console\.warn\(`\[StreamView\] deferred first frame timeout`\),([A-Za-z_$][\w$]*)\(\)\)",
            r":(console.warn(`[StreamView] deferred first frame timeout (suppressed)`))",
            js_text,
        )

        # Eliminate HTMLAudioElement.play() flood on touch and drop congested touch move packets
        js_text = js_text.replace(
            "e.includes(`touch`)&&(this.videoEl?.paused&&this.videoEl.play(),this.audioEl?.paused&&this.audioEl.play());try{this.dataChannel.send(e)}",
            "if(e.includes(`touch`)){let _now=Date.now();if(!this._lastMediaPlayAttempt||_now-this._lastMediaPlayAttempt>3000){this._lastMediaPlayAttempt=_now;try{this.videoEl?.paused&&this.videoEl.play?.().catch(()=>{})}catch(_){}try{this.audioEl?.paused&&this.audioEl.play?.().catch(()=>{})}catch(_){}}}if(this.dataChannel.bufferedAmount>65536&&typeof e===`string`&&e.startsWith(`touch>Touch move`))return;try{this.dataChannel.send(e)}",
        )

        # Neutralize 10-second rotation self-destruct timer on iPad / orientation change
        js_text = re.sub(
            r"([A-Za-z_$][\w$]*)\(\)!==`READY`&&setTimeout\(\(\)=>\{if\(([A-Za-z_$][\w$]*)\(([A-Za-z_$][\w$]*)\)!==`READY`\)\{",
            r"!1&&\1()!==`READY`&&setTimeout(()=>{if(\2(\3)!==`READY`){",
            js_text,
        )

        # Neutralize first-frame timeout de()/fe() so rotation/tab switches do not kill WebRTC session
        js_text = re.sub(
            r"function ([A-Za-z_$][\w$]*)\(\)\{[A-Za-z_$][\w$]*=!1,[A-Za-z_$][\w$]*\(`video_first_frame_timeout`\),",
            r"function \1(){console.warn(`[StreamView] first frame timeout suppressed`);return;",
            js_text,
        )

        # Add muted="" + webkit-playsinline + x5-playsinline to #remote-video so play() NEVER rejects with NotAllowedError
        js_text = js_text.replace(
            'id="remote-audio" style="display: none" controls="" autoplay="" playsinline=""></audio> <video id="remote-video" autoplay="" playsinline="" controlslist="nodownload"></video>',
            'id="remote-audio" style="display: none" controls="" autoplay="" playsinline="" webkit-playsinline=""></audio> <video id="remote-video" muted="" autoplay="" playsinline="" webkit-playsinline="" x5-playsinline="" controlslist="nodownload"></video>',
        )

        # CRITICAL FIX: In StreamView (live & legacy), unmuted #remote-video caused play() to reject and stall 8s,
        # and the timeout branch exited WITHOUT calling Oe.set('READY'), freezing gameplay behind CONNECTING overlay!
        js_text = re.sub(
            r"else\{await ([A-Za-z_$][\w$]*)\(3e3\)\?([A-Za-z_$][\w$]*)\(`video_play_resolved`\):\2\(`video_play_rejected`\);let e=await ([A-Za-z_$][\w$]*)\(8e3\);document\.hidden\?\(\2\(`video_first_frame_deferred`\),([A-Za-z_$][\w$]*)=!0,([A-Za-z_$][\w$]*)\(([A-Za-z_$][\w$]*)\)\|\|([A-Za-z_$][\w$]*)\(\)\):e\?\(([A-Za-z_$][\w$]*)=!0,console\.log\(`video first frame`\),\5\(\6\)\|\|\7\(\)\):\(\2\(`video_first_frame_timeout`\),([A-Za-z_$][\w$]*)\(\)\)\}",
            r"else{try{let _rv=document.getElementById(`remote-video`);if(_rv)_rv.muted=!0}catch{}await \1(1500)?\2(`video_play_resolved`):\2(`video_play_rejected`);let e=await \3(1200);document.hidden?(\2(`video_first_frame_deferred`),\4=!0,\5(\6)||\7()):e?(\8=!0,console.log(`video first frame`),\5(\6)||\7()):(\2(`video_first_frame_timeout`),\5(\6)||\7())}",
            js_text,
        )
        # Prevent #remote-audio play() promise from ever hanging before setMediaElements(...)
        js_text = re.sub(
            r"await ([A-Za-z_$][\w$]*\([A-Za-z_$][\w$]*\))\.play\(\)\.catch\(\(\)=>\{\}\)",
            r"await Promise.race([\1.play(),new Promise(_r=>setTimeout(_r,400))]).catch(()=>{})",
            js_text,
        )
        # Eliminate 15s loadingVideoStatus (t&&n<98) freeze on loading overlay
        js_text = js_text.replace(
            "return e===`LOADING`||e===`CONNECTING`||t&&n<98",
            "return e===`LOADING`||e===`CONNECTING`",
        )
        js_text = js_text.replace(
            'return e==="LOADING"||e==="CONNECTING"||t&&n<98',
            'return e==="LOADING"||e==="CONNECTING"',
        )

        # Add automatic School Hub WebSocket proxy fallback candidates when direct coordinator WebSockets are blocked
        js_text = re.sub(
            r"function ([A-Za-z_$][\w$]*)\(e\)\{return\[\.\.\.new Set\(\[e\.coordinatorHost,e\.coordinatorTunnel,e\.coordinatorCloudfront\]\)\]\.filter\(Boolean\)\}",
            r"function \1(e){let raw=[...new Set([e.coordinatorHost,e.coordinatorTunnel,e.coordinatorCloudfront])].filter(Boolean);let proxied=raw.map(u=>{try{let p=new URL(u);return `${window.location.origin}?__sh_ws_host=${encodeURIComponent(p.host)}`;}catch{return null}}).filter(Boolean);return[...raw,...proxied]}",
            js_text,
        )
        js_text = js_text.replace(
            "n(b).paused&&await n(b).play(),n(C).paused&&await n(C).play(),F=!1,v()(!1),!0",
            "n(b).paused&&await n(b).play(),n(C).paused&&await Promise.race([n(C).play(),new Promise(_r=>setTimeout(_r,600))]).catch(()=>{try{n(C).muted=!0;n(C).play().catch(()=>{})}catch{}}),F=!1,v()(!1),!0",
        )
    else:
        # Preserve Japanese UI locale when SvelteKit matches /cloudmoon/... as params.lang="cloudmoon"
        js_text = js_text.replace('i.includes(n)||(n="en")', 'i.includes(n)||(n="ja")')
        js_text = js_text.replace(
            'return i.includes(n)?(await a(n),{lang:n,loadFinish:!0,showFaq:!0}):(await a("en"),{lang:"en",loadFinish:!0,showFaq:!0})',
            'return i.includes(n)?(await a(n),{lang:n,loadFinish:!0,showFaq:!0}):(await a("ja"),{lang:"ja",loadFinish:!0,showFaq:!0})',
        )
        js_text = js_text.replace(
            'let r=z.lang||"en";',
            'let r=(z.lang==="cloudmoon"?"ja":z.lang)||"ja";',
        )
        js_text = js_text.replace("; domain=.cloudmoonapp.com; Secure; SameSite=None", "; SameSite=Lax")
        # Prevent guest ad gate xe() in 2.CK9a4-dv.js from mounting GAM Bottom Anchor & Floating Google IMA Video Ad
        js_text = re.sub(
            r"function ([A-Za-z_$][\w$]*)\(([A-Za-z_$][\w$,]*)\)\{return [A-Za-z_$][\w$]*\|\|![A-Za-z_$][\w$]*\?!1:[A-Za-z_$][\w$]*\?[A-Za-z_$][\w$]*&&![A-Za-z_$][\w$]*:!0\}",
            r"function \1(\2){return !1}",
            js_text,
        )
        js_text = re.sub(
            r'function ([A-Za-z_$][\w$]*)\(\)\{(?=const [A-Za-z_$][\w$]*=document\.documentElement;let [A-Za-z_$][\w$]*=0;const [A-Za-z_$][\w$]*=document\.querySelectorAll\("div, iframe"\))',
            r"function \1(){return;",
            js_text,
        )
        js_text = js_text.replace("r.observe(document.body,{childList:!0,subtree:!0,attributes:!0})", "void 0")
        js_text = js_text.replace("https://securepubads.g.doubleclick.net/tag/js/gpt.js", "data:text/javascript,")
        # Disable background 34-category prefetch loop regardless of minified identifier names
        js_text = js_text.replace("async function je(){if(!J){", "async function je(){return;if(!J){")
        js_text = re.sub(
            r"async function ([A-Za-z_$][\w$]*)\(\)\{if\(!([A-Za-z_$][\w$]*)\)\{\2=!0;try\{(?=[^}]{0,320}category_\$\{)",
            r"async function \1(){return;if(!\2){\2=!0;try{",
            js_text,
        )

    return js_text


@router.api_route("/cloudmoon", methods=["GET", "HEAD", "OPTIONS"], include_in_schema=False)
async def cloudmoon_redirect(request: Request):
    q = f"?{request.url.query}" if request.url.query else ""
    return RedirectResponse(url=f"/cloudmoon/{q}", status_code=307)


@router.api_route("/cloudmoon/cm-engine.js", methods=["GET", "HEAD", "OPTIONS"], include_in_schema=False)
async def cloudmoon_engine_script(request: Request) -> Response:
    if request.method == "OPTIONS":
        return Response(status_code=204, headers={"Access-Control-Allow-Origin": "*"})
    content = _CM_ENGINE_JS.encode("utf-8")
    etag = f'W/"cm-engine-{hashlib.sha1(content).hexdigest()[:12]}"'
    cc = "public, max-age=60, must-revalidate"
    if _etag_matches(request.headers.get("if-none-match") or "", etag):
        return Response(
            status_code=304,
            headers={
                "ETag": etag,
                "Cache-Control": cc,
                "Access-Control-Allow-Origin": "*",
            },
        )
    return _build_compressed_response(
        request,
        content,
        status_code=200,
        media_type="application/javascript",
        headers={
            "ETag": etag,
            "Cache-Control": cc,
            "Access-Control-Allow-Origin": "*",
        },
        cache_key="cm-engine.js",
    )


@router.api_route("/cloudmoon/health", methods=["GET", "HEAD", "OPTIONS"], include_in_schema=False)
async def cloudmoon_health() -> JSONResponse:
    return JSONResponse(
        content={
            "ok": True,
            "service": SERVICE_NAME,
            "path": SERVICE_PATH,
            "target": DEFAULT_TARGET_URL,
            "unlimited": True,
            "ad_free": True,
        }
    )


@router.get("/cloudmoon/diag-summary", include_in_schema=False)
async def cloudmoon_diag_summary(limit: int = 100) -> JSONResponse:
    """Expose sanitized CloudMoon bottleneck metrics and recent proxy events (no tokens/IPs/PII)."""
    _prune_stale_cm_sessions()
    return JSONResponse(
        {
            "ok": True,
            "prewarm": dict(_CM_PREWARM_STATUS),
            "caches": {
                "html": len(_HTML_CACHE),
                "api": len(_API_CACHE),
                "asset": len(_CACHE),
                "active_sessions": len(_ACTIVE_CM_SESSIONS),
            },
            "stats": _cm_stats_snapshot()[:25],
            "logs": _cm_diag_snapshot(limit),
        },
        headers={"Cache-Control": "no-store", "Access-Control-Allow-Origin": "*"},
    )


@router.get("/cloudmoon/admin-logs", include_in_schema=False)
async def cloudmoon_admin_logs(request: Request, limit: int = 200) -> JSONResponse:
    """Expose full CloudMoon diagnostics to the authenticated Maka administrator."""
    try:
        import openchat_proxy
        auth_user = openchat_proxy._extract_auth_user(request, data={})
        is_admin = bool(auth_user and str(auth_user.get("username") or "").strip().lower() == "suusuo")
    except Exception:
        is_admin = False
    if not is_admin:
        return JSONResponse(
            {"ok": False, "error": "管理者権限が必要です"},
            status_code=403,
            headers={"Cache-Control": "no-store"},
        )
    _prune_stale_cm_sessions()
    return JSONResponse(
        {
            "ok": True,
            "prewarm": dict(_CM_PREWARM_STATUS),
            "preferred_api_origin": _PREFERRED_API_ORIGIN,
            "caches": {
                "html": len(_HTML_CACHE),
                "api": len(_API_CACHE),
                "asset": len(_CACHE),
                "active_sessions": len(_ACTIVE_CM_SESSIONS),
            },
            "stats": _cm_stats_snapshot(),
            "logs": _cm_diag_snapshot(limit),
        },
        headers={"Cache-Control": "no-store"},
    )


@router.websocket("/cloudmoon/ws-proxy/{target_host}/{target_path:path}")
async def cloudmoon_ws_proxy(websocket: WebSocket, target_host: str, target_path: str):
    """WebSocket reverse proxy fallback for coordinator signaling servers."""
    await websocket.accept()
    ws_started = time.monotonic()
    query = websocket.url.query
    clean_path = target_path.lstrip("/")
    upstream_ws_url = f"wss://{target_host}/{clean_path}"
    if query:
        upstream_ws_url = f"{upstream_ws_url}?{query}"
    _cm_diag_log("info", "ws", "ws_connect_start", host=target_host, path=clean_path[:120])

    ssl_ctx = ssl.create_default_context()
    ssl_ctx.check_hostname = False
    ssl_ctx.verify_mode = ssl.CERT_NONE

    ws_kwargs = dict(
        ssl=ssl_ctx,
        origin=TARGET_ORIGIN,
        user_agent_header=websocket.headers.get("user-agent") or "Mozilla/5.0",
        open_timeout=20,
        ping_interval=20,
        ping_timeout=45,
        compression=None,
        max_queue=128,
    )
    try:
        try:
            upstream_cm = websockets.connect(upstream_ws_url, **ws_kwargs)
            upstream_ws = await upstream_cm.__aenter__()
        except Exception as first_exc:
            _cm_diag_log("warning", "ws", "ws_connect_retry", host=target_host, path=clean_path[:120], reason=type(first_exc).__name__)
            await asyncio.sleep(0.25)
            upstream_cm = websockets.connect(upstream_ws_url, **ws_kwargs)
            upstream_ws = await upstream_cm.__aenter__()
        ws_conn_ms = int((time.monotonic() - ws_started) * 1000)
        _cm_record_stat("ws:connect", ws_conn_ms, ok=True, last_host=target_host)
        _cm_diag_log("info", "ws", "ws_connected", host=target_host, path=clean_path[:120], elapsed_ms=ws_conn_ms)
        try:
            try:
                import socket as _sock
                tr = getattr(upstream_ws, "transport", None)
                sock = tr.get_extra_info("socket") if tr is not None else None
                if sock is not None:
                    sock.setsockopt(_sock.IPPROTO_TCP, _sock.TCP_NODELAY, 1)
            except Exception:
                pass
            async def client_to_upstream():
                try:
                    while True:
                        msg = await websocket.receive()
                        if msg.get("type") == "websocket.disconnect":
                            break
                        if "text" in msg and msg["text"] is not None:
                            await upstream_ws.send(msg["text"])
                        elif "bytes" in msg and msg["bytes"] is not None:
                            await upstream_ws.send(msg["bytes"])
                except Exception:
                    pass

            async def upstream_to_client():
                try:
                    async for message in upstream_ws:
                        if isinstance(message, bytes):
                            await websocket.send_bytes(message)
                        else:
                            await websocket.send_text(message)
                except Exception:
                    pass

            tasks = [
                asyncio.create_task(client_to_upstream()),
                asyncio.create_task(upstream_to_client()),
            ]
            _, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for t in pending:
                t.cancel()
        finally:
            await upstream_cm.__aexit__(None, None, None)
    except Exception as exc:
        ws_err_ms = int((time.monotonic() - ws_started) * 1000)
        _cm_record_stat("ws:connect", ws_err_ms, ok=False, error_reason=type(exc).__name__, last_host=target_host)
        _cm_diag_log("error", "ws", "ws_error", host=target_host, path=clean_path[:120], elapsed_ms=ws_err_ms, reason=f"{type(exc).__name__}: {_format_proxy_exc(exc)}")
    finally:
        try:
            await websocket.close()
        except Exception:
            pass


def _store_asset_cache(cache_key: str, content: bytes) -> None:
    if len(_CACHE) >= 350 and cache_key not in _CACHE:
        for old_k in list(_CACHE.keys())[:40]:
            if not old_k.startswith(("run-site/", "_app/immutable/")):
                _CACHE.pop(old_k, None)
                _GZIP_CACHE.pop(old_k, None)
                if len(_CACHE) < 340:
                    break
        if len(_CACHE) >= 350:
            oldest_key = next(iter(_CACHE))
            _CACHE.pop(oldest_key, None)
            _GZIP_CACHE.pop(oldest_key, None)
    _CACHE[cache_key] = content
    _GZIP_CACHE.pop(cache_key, None)


async def _refresh_html_cache(target_url: str, req_headers: Dict[str, str]) -> None:
    if target_url in _HTML_REFRESH_INFLIGHT:
        return
    _HTML_REFRESH_INFLIGHT.add(target_url)
    try:
        client = _get_http_client()
        upstream = await _fetch_upstream(
            client,
            "GET",
            target_url,
            headers=req_headers,
            connect_timeout=4.0,
            total_timeout=12.0,
        )
        ct = upstream.headers.get("content-type") or "application/octet-stream"
        if upstream.status_code == 200 and "text/html" in ct:
            content = _transform_html(upstream.text).encode("utf-8")
            _HTML_CACHE[target_url] = (time.time(), content, upstream.status_code, ct.split(";")[0])
            _GZIP_CACHE.pop(f"html:{target_url}", None)
    except Exception:
        pass
    finally:
        _HTML_REFRESH_INFLIGHT.discard(target_url)


async def _proxy_html_or_asset(target_url: str, request: Request) -> Response:
    client = _get_http_client()
    raw_ua = request.headers.get("user-agent") or ""
    ua = raw_ua if "Mozilla/5.0" in raw_ua else (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    )
    req_headers = {
        "User-Agent": ua,
        "Accept": request.headers.get("accept") or "*/*",
        "Accept-Language": request.headers.get("accept-language") or "ja,en-US;q=0.9,en;q=0.8",
        "Referer": f"{TARGET_ORIGIN}/",
    }

    base_target = target_url.split("?")[0]
    is_cacheable_html = (
        request.method == "GET"
        and base_target in (f"{TARGET_ORIGIN}/ja/", f"{TARGET_ORIGIN}/ja")
        and not request.url.query
        and not request.headers.get("authorization")
    )
    if is_cacheable_html and target_url in _HTML_CACHE:
        cached_ts, cached_bytes, cached_status, cached_ct = _HTML_CACHE[target_url]
        age = time.time() - cached_ts
        if age < 300.0:
            if age > 45.0:
                asyncio.create_task(_refresh_html_cache(target_url, req_headers))
            _cm_record_stat("page:html_cache", 0, ok=True, status=cached_status, last_host="cache")
            return _build_compressed_response(
                request,
                cached_bytes,
                status_code=cached_status,
                media_type=cached_ct,
                headers={
                    "Access-Control-Allow-Origin": "*",
                    "Cache-Control": "no-store",
                    "X-CM-Cache": "STALE" if age > 45.0 else "HIT",
                },
                cache_key=f"html:{target_url}",
            )

    rel_page_path = base_target.removeprefix(TARGET_ORIGIN).lstrip("/")
    is_static_image = (
        request.method == "GET"
        and not request.url.query
        and rel_page_path.startswith(("images/", "favicon/"))
        and base_target.lower().endswith((".png", ".jpg", ".jpeg", ".webp", ".svg", ".ico", ".gif"))
    )
    static_cache_key = f"page/{rel_page_path}" if is_static_image else ""
    if is_static_image and static_cache_key in _CACHE:
        ct_static = mimetypes.guess_type(rel_page_path)[0] or "image/png"
        return _build_compressed_response(
            request,
            _CACHE[static_cache_key],
            status_code=200,
            media_type=ct_static,
            headers={
                "Access-Control-Allow-Origin": "*",
                "Cache-Control": "public, max-age=3600",
                "X-CM-Cache": "HIT",
            },
            cache_key=static_cache_key,
        )

    is_static_data = (
        request.method == "GET"
        and rel_page_path.startswith("data/")
        and base_target.lower().endswith(".json")
    )
    data_cache_key = f"page_data:{target_url}" if is_static_data else ""
    if is_static_data and data_cache_key in _API_CACHE:
        d_ts, d_bytes, d_status = _API_CACHE[data_cache_key]
        if time.time() - d_ts < 300.0:
            return _build_compressed_response(
                request,
                d_bytes,
                status_code=d_status,
                media_type="application/json",
                headers={
                    "Access-Control-Allow-Origin": "*",
                    "Cache-Control": "public, max-age=180",
                    "X-CM-Cache": "HIT",
                },
                cache_key=data_cache_key,
            )

    async def _do_fetch() -> tuple[Optional[httpx.Response], Optional[Exception], int]:
        t0 = time.monotonic()
        up = None
        last_exc: Optional[Exception] = None
        for attempt, backoff in enumerate((0.2, 0.5, 0.0)):
            try:
                up = await _fetch_upstream(
                    client,
                    "GET",
                    target_url,
                    headers=req_headers,
                    connect_timeout=4.0,
                    total_timeout=15.0,
                )
                if up.status_code not in (502, 503, 504) or attempt == 2:
                    break
            except Exception as exc:
                last_exc = exc
            if attempt < 2:
                await asyncio.sleep(backoff)
        return up, last_exc, int((time.monotonic() - t0) * 1000)

    if request.method == "GET" and (is_cacheable_html or is_static_image or is_static_data or rel_page_path.endswith(".js")):
        upstream, last_exc, fetch_ms = await _run_singleflight(f"page:{target_url}", _do_fetch)
    else:
        upstream, last_exc, fetch_ms = await _do_fetch()

    stat_bucket = "page:html" if is_cacheable_html else "page:asset"
    short_target = target_url.replace(TARGET_ORIGIN, "")[:120]

    if upstream is None or upstream.status_code >= 500:
        status_val = upstream.status_code if upstream is not None else None
        reason_val = f"status={status_val}" if status_val is not None else (type(last_exc).__name__ if last_exc else "failed")
        _cm_record_stat(stat_bucket, fetch_ms, ok=False, error_reason=reason_val, status=status_val, last_host="web.cloudmoonapp.com")
        _cm_diag_log("error", "page", "page_upstream_error", path=short_target, status=status_val, elapsed_ms=fetch_ms, reason=reason_val)
        if is_cacheable_html and target_url in _HTML_CACHE:
            _, cached_bytes, cached_status, cached_ct = _HTML_CACHE[target_url]
            return _build_compressed_response(
                request,
                cached_bytes,
                status_code=cached_status,
                media_type=cached_ct,
                headers={"Access-Control-Allow-Origin": "*", "Cache-Control": "no-store", "X-CM-Cache": "STALE"},
                cache_key=f"html:{target_url}",
            )
        if upstream is not None and ("text/html" in req_headers.get("Accept", "") or target_url.endswith(("/ja/", "/cloudmoon/", "/"))):
            return HTMLResponse(_render_cloudmoon_fallback_html(f"Upstream returned {upstream.status_code}"))
        if upstream is None:
            err_detail = _format_proxy_exc(last_exc) if last_exc is not None else "Connection failed"
            if "text/html" in req_headers.get("Accept", "") or not any(target_url.split("?")[0].endswith(ext) for ext in (".js", ".css", ".png", ".jpg", ".wasm", ".json", ".ico")):
                return HTMLResponse(_render_cloudmoon_fallback_html(err_detail))
            return Response(
                content=f"Proxy error: {err_detail}".encode("utf-8"),
                status_code=500,
                media_type="text/plain; charset=utf-8",
            )

    ct = upstream.headers.get("content-type") or "application/octet-stream"
    content = upstream.content
    is_js = "javascript" in ct or target_url.split("?")[0].endswith(".js")

    t_tx = time.monotonic()
    if "text/html" in ct:
        content = _transform_html(upstream.text).encode("utf-8")
        if is_cacheable_html and upstream.status_code == 200 and len(content) < 2_000_000:
            if len(_HTML_CACHE) >= 16:
                oldest_key = next(iter(_HTML_CACHE))
                _HTML_CACHE.pop(oldest_key, None)
                _GZIP_CACHE.pop(f"html:{oldest_key}", None)
            _HTML_CACHE[target_url] = (time.time(), content, upstream.status_code, ct.split(";")[0])
            _GZIP_CACHE.pop(f"html:{target_url}", None)
    elif is_js:
        content = _transform_js(upstream.text, is_runsite=False).encode("utf-8")
    elif is_static_image and upstream.status_code == 200 and len(content) < 524_288:
        _store_asset_cache(static_cache_key, content)
    elif is_static_data and upstream.status_code == 200 and len(content) < 1_000_000:
        _API_CACHE[data_cache_key] = (time.time(), content, upstream.status_code)
    tx_ms = int((time.monotonic() - t_tx) * 1000)

    total_ms = fetch_ms + tx_ms
    _cm_record_stat(stat_bucket, total_ms, ok=(upstream.status_code < 400), status=upstream.status_code, last_host="web.cloudmoonapp.com")
    if total_ms >= 800 or tx_ms >= 80:
        _cm_diag_log("warning" if total_ms >= 1500 else "info", "page", "page_slow", path=short_target, status=upstream.status_code, elapsed_ms=total_ms, reason=f"tx={tx_ms}ms")

    return _build_compressed_response(
        request,
        content,
        status_code=upstream.status_code,
        media_type=ct.split(";")[0],
        headers={
            "Access-Control-Allow-Origin": "*",
            "Cache-Control": (
                "no-store"
                if "text/html" in ct
                else ("no-cache" if is_js else ("public, max-age=3600" if is_static_image else "public, max-age=300"))
            ),
            "X-CM-Cache": "MISS",
        },
        cache_key=(
            f"html:{target_url}"
            if (is_cacheable_html and "text/html" in ct and upstream.status_code == 200)
            else (static_cache_key if (is_static_image and upstream.status_code == 200) else None)
        ),
    )


@router.api_route("/cloudmoon/", methods=["GET", "HEAD", "OPTIONS"], include_in_schema=False)
async def cloudmoon_index(request: Request) -> Response:
    if request.method == "OPTIONS":
        return Response(status_code=204, headers={"Access-Control-Allow-Origin": "*"})
    q = f"?{request.url.query}" if request.url.query else ""
    target_url = f"{TARGET_ORIGIN}/ja/{q}"
    return await _proxy_html_or_asset(target_url, request)


_ACTIVE_CM_SESSIONS: Dict[str, dict] = {}
_CM_REFILL_TASK: Optional[asyncio.Task] = None
_CM_SESSION_TTL_SEC = 95.0


def _prune_stale_cm_sessions(now: Optional[float] = None) -> None:
    cur = time.time() if now is None else now
    cutoff = cur - _CM_SESSION_TTL_SEC
    for stale_tok in [k for k, v in list(_ACTIVE_CM_SESSIONS.items()) if v.get("last_seen", 0) < cutoff]:
        _ACTIVE_CM_SESSIONS.pop(stale_tok, None)


def _register_active_cm_session(req_headers: Dict[str, str], game_pkg: str = "") -> None:
    token = req_headers.get("x-user-token") or ""
    if not token:
        return
    now = time.time()
    existing = _ACTIVE_CM_SESSIONS.get(token) or {}
    _ACTIVE_CM_SESSIONS[token] = {
        "headers": dict(req_headers),
        "game_pkg": game_pkg or existing.get("game_pkg") or "com.roblox.client",
        "last_seen": now,
    }
    if len(_ACTIVE_CM_SESSIONS) > 100:
        _prune_stale_cm_sessions(now)

    global _CM_REFILL_TASK
    try:
        if _CM_REFILL_TASK is None or _CM_REFILL_TASK.done():
            loop = asyncio.get_running_loop()
            _CM_REFILL_TASK = loop.create_task(_background_cm_session_refill_loop())
    except Exception:
        pass


async def _background_cm_session_refill_loop() -> None:
    """Continuously claims upstream free playtime rewards every 25s for active /run-site gameplay sessions."""
    while True:
        await asyncio.sleep(25.0)
        _prune_stale_cm_sessions()
        active_items = list(_ACTIVE_CM_SESSIONS.items())
        if not active_items:
            continue
        client = _get_api_http_client()
        sem = asyncio.Semaphore(2)

        async def _claim_one(tok: str, info: dict) -> None:
            try:
                async with sem:
                    if tok not in _ACTIVE_CM_SESSIONS:
                        return
                    await _auto_claim_upstream_reward(
                        client,
                        info["headers"],
                        info.get("game_pkg") or "com.roblox.client",
                        rounds=1,
                        refresh_session=False,
                    )
            except Exception:
                pass

        await asyncio.gather(*(_claim_one(tok, info) for tok, info in active_items), return_exceptions=True)


_CM_REWARD_LOCKS: Dict[str, asyncio.Lock] = {}
_CM_LAST_REWARD_AT: Dict[str, float] = {}
_PREFERRED_API_ORIGIN: Optional[str] = None
_API_FAILOVER_HOSTS: tuple[str, ...] = (
    "https://api.prod.cloudmoonapp.com",
    "https://api.cloudmoon.cloudbatata.com",
    "https://api.prod.geometry.today",
    "https://api.prod.viewoncloud.com",
    "https://hrz5zfjq02.execute-api.us-east-1.amazonaws.com",
)


def _extract_client_ip_headers(request: Request) -> Dict[str, str]:
    """Forward real non-loopback client IP headers when available to avoid shared-IP 80002 rate limits."""
    extra: Dict[str, str] = {}
    xff = (request.headers.get("x-forwarded-for") or "").strip()
    if xff:
        first_ip = xff.split(",")[0].strip()
        if first_ip and not first_ip.startswith(("127.", "::1", "0.0.0.0")):
            extra["X-Forwarded-For"] = xff
            extra["X-Real-IP"] = first_ip
            return extra
    client_host = getattr(getattr(request, "client", None), "host", "") or ""
    if client_host and not client_host.startswith(("127.", "::1", "0.0.0.0")):
        extra["X-Forwarded-For"] = client_host
        extra["X-Real-IP"] = client_host
    return extra


def _is_upstream_api_rate_limited(resp: httpx.Response) -> bool:
    if resp.status_code == 429 or resp.status_code >= 500:
        return True
    try:
        data = resp.json()
        if isinstance(data, dict) and data.get("code") == 80002:
            return True
    except Exception:
        pass
    return False


_API_HOST_COOLDOWN_UNTIL: Dict[str, float] = {}
_API_HOST_NET_ERR_UNTIL: Dict[str, float] = {}


async def _request_upstream_api(
    client: httpx.AsyncClient,
    method: str,
    path_and_query: str,
    headers: Dict[str, str],
    content: Optional[bytes] = None,
    timeout: Optional[float] = None,
    total_budget: Optional[float] = None,
) -> httpx.Response:
    """Call upstream CloudMoon API with fast connect timeout & multi-host failover on 80002 / 5xx / network errors."""
    global _PREFERRED_API_ORIGIN
    rel = path_and_query.lstrip("/")
    now_mono = time.monotonic()
    candidates: list[str] = []
    if _PREFERRED_API_ORIGIN:
        candidates.append(_PREFERRED_API_ORIGIN)
    for host in _API_FAILOVER_HOSTS:
        if host not in candidates:
            candidates.append(host)
    healthy_hosts = [
        h for h in candidates
        if _API_HOST_COOLDOWN_UNTIL.get(h, 0.0) <= now_mono and _API_HOST_NET_ERR_UNTIL.get(h, 0.0) <= now_mono
    ]
    rate_cooled_hosts = [
        h for h in candidates
        if h not in healthy_hosts and _API_HOST_NET_ERR_UNTIL.get(h, 0.0) <= now_mono
    ]
    net_failed_hosts = [
        h for h in candidates
        if h not in healthy_hosts and h not in rate_cooled_hosts
    ]
    net_failed_hosts.sort(key=lambda h: _API_HOST_NET_ERR_UNTIL.get(h, 0.0))
    ordered = healthy_hosts + rate_cooled_hosts + net_failed_hosts

    safe_path = rel.split("?", 1)[0][:120]
    is_reward_claim = safe_path == "ad/gpt_reward"
    is_auth_call = rel.startswith("login/")
    is_connect_call = rel.startswith(("phone/connect", "web/sid"))
    per_host_timeout = float(timeout) if timeout is not None else (4.5 if is_auth_call else (8.0 if is_connect_call else 5.0))
    budget = float(total_budget) if total_budget is not None else (12.0 if is_auth_call else (20.0 if is_connect_call else 14.0))
    deadline = now_mono + max(1.0, budget)

    last_resp: Optional[httpx.Response] = None
    last_exc: Optional[Exception] = None
    for idx, host in enumerate(ordered):
        remaining = deadline - time.monotonic()
        if idx > 0 and remaining <= 0.4:
            break
        attempt_timeout = min(per_host_timeout, max(1.5, remaining))
        connect_timeout = min(3.2 if idx == 0 else 4.0, attempt_timeout)
        url = f"{host}/{rel}"
        t0 = time.monotonic()
        try:
            resp = await _fetch_upstream(
                client,
                method=method,
                url=url,
                headers=headers,
                content=content,
                connect_timeout=connect_timeout,
                total_timeout=attempt_timeout,
            )
            elapsed_ms = int((time.monotonic() - t0) * 1000)
            last_resp = resp
            # ad/gpt_reward returns HTTP 200 code=80002 for per-rewardHash/per-token maturation cooldown;
            # it is NOT a host rate-limit and MUST NOT kick healthy api.prod.cloudmoonapp.com into cooldown.
            is_reward_business_80002 = False
            if is_reward_claim and resp.status_code == 200:
                try:
                    rj = resp.json()
                    if isinstance(rj, dict) and rj.get("code") == 80002:
                        is_reward_business_80002 = True
                except Exception:
                    pass
            if is_reward_business_80002:
                _cm_record_stat(f"api:{safe_path}", elapsed_ms, ok=True, status=resp.status_code, last_host=host)
                _cm_diag_log("info", "api", "reward_cooldown", method=method.upper(), path=safe_path, host=host, status=200, code=80002, elapsed_ms=elapsed_ms)
                return resp

            if not _is_upstream_api_rate_limited(resp):
                _API_HOST_COOLDOWN_UNTIL.pop(host, None)
                _API_HOST_NET_ERR_UNTIL.pop(host, None)
                _PREFERRED_API_ORIGIN = host
                _cm_record_stat(f"api:{safe_path}", elapsed_ms, ok=True, status=resp.status_code, last_host=host)
                if idx > 0 or elapsed_ms >= 800:
                    _cm_diag_log(
                        "info" if elapsed_ms < 1500 else "warning",
                        "api",
                        "api_slow_or_failover",
                        method=method.upper(),
                        path=safe_path,
                        host=host,
                        status=resp.status_code,
                        elapsed_ms=elapsed_ms,
                        attempt=idx + 1,
                    )
                return resp
            _API_HOST_COOLDOWN_UNTIL[host] = time.monotonic() + 25.0
            if _PREFERRED_API_ORIGIN == host:
                _PREFERRED_API_ORIGIN = None
            _cm_record_stat(f"api:{safe_path}", elapsed_ms, ok=False, rate_limited=True, error_reason=f"status={resp.status_code}", status=resp.status_code, last_host=host)
            _cm_diag_log(
                "warning",
                "api",
                "api_rate_limited_retry",
                method=method.upper(),
                path=safe_path,
                host=host,
                status=resp.status_code,
                elapsed_ms=elapsed_ms,
                attempt=idx + 1,
            )
        except Exception as exc:
            elapsed_ms = int((time.monotonic() - t0) * 1000)
            now_err = time.monotonic()
            _API_HOST_COOLDOWN_UNTIL[host] = now_err + 25.0
            _API_HOST_NET_ERR_UNTIL[host] = now_err + 30.0
            if _PREFERRED_API_ORIGIN == host:
                _PREFERRED_API_ORIGIN = None
            last_exc = exc
            _cm_record_stat(f"api:{safe_path}", elapsed_ms, ok=False, error_reason=type(exc).__name__, last_host=host)
            _cm_diag_log(
                "warning",
                "api",
                "api_exc_retry",
                method=method.upper(),
                path=safe_path,
                host=host,
                elapsed_ms=elapsed_ms,
                attempt=idx + 1,
                reason=f"{type(exc).__name__}: {_format_proxy_exc(exc)}",
            )
            continue

    total_ms = int((time.monotonic() - now_mono) * 1000)
    if last_resp is not None:
        _cm_diag_log("error", "api", "api_exhausted_resp", method=method.upper(), path=safe_path, status=last_resp.status_code, elapsed_ms=total_ms)
        return last_resp
    if last_exc is not None:
        _cm_diag_log("error", "api", "api_failed", method=method.upper(), path=safe_path, elapsed_ms=total_ms, reason=f"{type(last_exc).__name__}: {_format_proxy_exc(last_exc)}")
        raise last_exc
    _cm_diag_log("error", "api", "api_failed", method=method.upper(), path=safe_path, elapsed_ms=total_ms, reason="no_upstream_hosts")
    raise RuntimeError("No upstream CloudMoon API hosts available")


async def _auto_claim_upstream_reward(
    client: httpx.AsyncClient,
    req_headers: Dict[str, str],
    game_pkg: str = "com.roblox.client",
    rounds: int = 1,
    force: bool = False,
    refresh_session: bool = False,
) -> bool:
    """Automatically claims server-side free playtime rewards on CloudMoon API for the user's token.
    Waits for rewardHash maturation (~3.2s) before submitting ad/gpt_reward so upstream never rejects with immediate 80002."""
    token = req_headers.get("x-user-token") or ""
    if not token:
        return False
    pkg = game_pkg or "com.roblox.client"
    if refresh_session:
        _register_active_cm_session(req_headers, pkg)

    if len(_CM_REWARD_LOCKS) > 256:
        for old_tok in list(_CM_REWARD_LOCKS.keys())[:128]:
            if old_tok not in _ACTIVE_CM_SESSIONS:
                _CM_REWARD_LOCKS.pop(old_tok, None)
                _CM_LAST_REWARD_AT.pop(old_tok, None)

    lock = _CM_REWARD_LOCKS.setdefault(token, asyncio.Lock())
    if not force and lock.locked():
        return False

    claimed_any = False
    async with lock:
        now = time.time()
        if not force and (now - _CM_LAST_REWARD_AT.get(token, 0.0)) < 14.0:
            return False

        headers = dict(req_headers)
        headers["Content-Type"] = "application/json"
        had_net_error = False
        for _ in range(max(1, rounds)):
            try:
                ad_resp = await _request_upstream_api(
                    client,
                    "POST",
                    "web/ad?device_type=web&site=cm",
                    headers=headers,
                    content=json.dumps({"game_name": pkg}).encode("utf-8"),
                    timeout=5.0,
                    total_budget=10.0,
                )
                if ad_resp.status_code == 200:
                    ad_json = ad_resp.json()
                    ad_code = ad_json.get("code") if isinstance(ad_json, dict) else None
                    if ad_code in (40001, 40002, 40003):
                        _ACTIVE_CM_SESSIONS.pop(token, None)
                        break
                    ad_data = ad_json.get("data") if isinstance(ad_json, dict) else None
                    if isinstance(ad_data, dict):
                        reward_hash = ad_data.get("rewardHash") or ""
                        ad_source = ad_data.get("adSource") if ad_data.get("adSource") is not None else ""
                        if reward_hash:
                            # Wait upfront for CloudMoon's ~3s rewardHash maturation window instead of firing an immediate 80002
                            await asyncio.sleep(3.2)
                            src_primary = ad_source or "playwire"
                            rw_resp = await _request_upstream_api(
                                client,
                                "POST",
                                "ad/gpt_reward?device_type=web&site=cm",
                                headers=headers,
                                content=json.dumps({"hash": reward_hash, "source": src_primary}).encode("utf-8"),
                                timeout=5.0,
                                total_budget=10.0,
                            )
                            rw_code = None
                            if rw_resp.status_code == 200:
                                try:
                                    rw_code = rw_resp.json().get("code")
                                except Exception:
                                    pass
                            if rw_code == 0:
                                claimed_any = True
                            elif rw_code in (40001, 40002, 40003):
                                _ACTIVE_CM_SESSIONS.pop(token, None)
                                break
                            elif rw_code == 80002:
                                # Business cooldown active — do not hammer alt sources
                                break
                            else:
                                alt_source = "adsense_new" if src_primary != "adsense_new" else "admob"
                                rw_retry = await _request_upstream_api(
                                    client,
                                    "POST",
                                    "ad/gpt_reward?device_type=web&site=cm",
                                    headers=headers,
                                    content=json.dumps({"hash": reward_hash, "source": alt_source}).encode("utf-8"),
                                    timeout=5.0,
                                    total_budget=10.0,
                                )
                                if rw_retry.status_code == 200:
                                    try:
                                        if rw_retry.json().get("code") == 0:
                                            claimed_any = True
                                    except Exception:
                                        pass
                        else:
                            claimed_any = True
                            break
            except Exception as exc:
                had_net_error = True
                print(f"[CloudMoon AutoReward] Warning: {exc}", flush=True)
                break
        _CM_LAST_REWARD_AT[token] = (time.time() - 10.0) if had_net_error else time.time()
    return claimed_any


@router.api_route(
    "/cloudmoon/api/{path:path}",
    methods=["GET", "POST", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_api_proxy(request: Request, path: str) -> Response:
    if request.method == "OPTIONS":
        return Response(
            status_code=204,
            headers={
                "Access-Control-Allow-Origin": "*",
                "Access-Control-Allow-Methods": "GET, POST, HEAD, OPTIONS",
                "Access-Control-Allow-Headers": "*",
            },
        )

    clean_path = path.lstrip("/")

    # 1. Fast local response for /_ping
    if clean_path == "_ping":
        return JSONResponse(
            content={"code": 0, "message": "pong"},
            headers={"Access-Control-Allow-Origin": "*", "Cache-Control": "no-store"},
        )

    body = await request.body() if request.method == "POST" else None

    client = _get_api_http_client()
    req_headers = {
        "User-Agent": request.headers.get("user-agent") or "Mozilla/5.0",
        "Accept": request.headers.get("accept") or "application/json",
        "Content-Type": request.headers.get("content-type") or "application/json",
        "Origin": TARGET_ORIGIN,
        "Referer": f"{TARGET_ORIGIN}/",
        **_extract_client_ip_headers(request),
    }
    if "x-user-token" in request.headers:
        req_headers["x-user-token"] = request.headers["x-user-token"]
    if "x-user-language" in request.headers:
        req_headers["x-user-language"] = request.headers["x-user-language"]
    if "x-user-locale" in request.headers:
        req_headers["x-user-locale"] = request.headers["x-user-locale"]

    # 2. On /web/ad: Claim real upstream free-time reward ONLY for active /run-site gameplay or ?sync=1
    #    (unlimit MUST be False so 2.DodWVwHM.js never starts the 5s adBlock>true DataChannel interval!)
    is_runsite_origin = (
        request.headers.get("x-cm-runsite") == "1"
        or request.query_params.get("sync") == "1"
        or "/run-site" in (request.headers.get("referer") or "")
    )
    if clean_path == "web/ad":
        game_pkg = "com.roblox.client"
        if body:
            try:
                parsed = json.loads(body.decode("utf-8", errors="replace"))
                if isinstance(parsed, dict):
                    g = parsed.get("game_name") or parsed.get("game")
                    if g:
                        game_pkg = str(g)
            except Exception:
                pass
        if req_headers.get("x-user-token"):
            if request.query_params.get("sync") == "1":
                _register_active_cm_session(req_headers, game_pkg)
                try:
                    await asyncio.wait_for(
                        _auto_claim_upstream_reward(client, req_headers, game_pkg, rounds=1, force=True),
                        timeout=7.0,
                    )
                except Exception:
                    pass
            elif is_runsite_origin:
                _register_active_cm_session(req_headers, game_pkg)
                asyncio.create_task(_auto_claim_upstream_reward(client, req_headers, game_pkg, rounds=1))
        return JSONResponse(
            content={
                "code": 0,
                "message": "Success",
                "data": {
                    "showAD": False,
                    "unlimit": False,
                    "timeSecLeft": 99999999,
                    "rewardAdPass": True,
                    "rewardHash": "",
                    "initOrientation": 3,
                    "adSource": "",
                },
            },
            headers={"Access-Control-Allow-Origin": "*", "Cache-Control": "no-store"},
        )

    # 3. On /ad/gpt_reward: Claim upstream reward only for active /run-site gameplay sessions & return 60 minutes credited
    if clean_path == "ad/gpt_reward":
        tok = req_headers.get("x-user-token") or ""
        if tok and (is_runsite_origin or tok in _ACTIVE_CM_SESSIONS):
            sess_info = _ACTIVE_CM_SESSIONS.get(tok) or {}
            asyncio.create_task(
                _auto_claim_upstream_reward(
                    client,
                    req_headers,
                    sess_info.get("game_pkg") or "com.roblox.client",
                    rounds=1,
                )
            )
        return JSONResponse(
            content={"code": 0, "message": "Success", "data": {"reward_min": 60}},
            headers={"Access-Control-Allow-Origin": "*", "Cache-Control": "no-store"},
        )

    # 3b. Unregister session token on explicit disconnect/logout so background loop stops immediately
    if clean_path in ("user/logout", "phone/disconnect"):
        tok = req_headers.get("x-user-token") or ""
        if tok:
            _ACTIVE_CM_SESSIONS.pop(tok, None)

    # 4. Log client connection diagnostics on /report/connect so any WebRTC/Socket issue is visible in logs
    if clean_path == "report/connect":
        if body:
            try:
                print(f"[CloudMoon Connect Report] {body.decode('utf-8', errors='replace')}", flush=True)
            except Exception:
                pass
        return JSONResponse(
            content={"code": 0, "message": "Success", "data": {}},
            headers={"Access-Control-Allow-Origin": "*", "Cache-Control": "no-store"},
        )

    q = f"?{request.url.query}" if request.url.query else ""
    rel_target = f"{clean_path}{q}"

    # Short TTL cache for public read-only game catalog endpoints (strip volatile query_uuid & device_id)
    is_cacheable_api = request.method == "GET" and (
        clean_path in (
            "game/category",
            "game/category_info",
            "game/simple_list",
            "game/guest_list",
            "game/server_list",
        )
        or clean_path.startswith(("web/MustPlay", "web/page_info", "web/tags", "web/topics", "web/tag_games", "web/topic_games"))
    )
    norm_qp = "&".join(
        f"{k}={v}"
        for k, v in sorted(request.query_params.multi_items())
        if k not in ("query_uuid", "device_id")
    )
    lang_hdr = (req_headers.get("x-user-language") or req_headers.get("X-User-Language") or "ja").lower()
    api_cache_key = f"{lang_hdr}:{clean_path}?{norm_qp}"
    if is_cacheable_api and api_cache_key in _API_CACHE:
        cached_ts, cached_bytes, cached_status = _API_CACHE[api_cache_key]
        if time.time() - cached_ts < 300.0:
            return _build_compressed_response(
                request,
                cached_bytes,
                status_code=cached_status,
                media_type="application/json",
                headers={
                    "Access-Control-Allow-Origin": "*",
                    "Access-Control-Allow-Methods": "GET, POST, HEAD, OPTIONS",
                    "Access-Control-Allow-Headers": "*",
                    "Cache-Control": "public, max-age=180",
                    "X-CM-Cache": "HIT",
                },
                cache_key=f"api:{api_cache_key}",
            )

    # 5. On /phone/connect: Force ad_unblock=True, screen_res="720x1280" (to match run-site 720x1280 touch coordinate grid), and pre-claim upstream reward time
    connect_game_pkg = "com.roblox.client"
    if clean_path == "phone/connect" and request.method == "POST":
        if body:
            try:
                conn_payload = json.loads(body.decode("utf-8", errors="replace"))
                if isinstance(conn_payload, dict):
                    conn_payload["ad_unblock"] = True
                    conn_payload["screen_res"] = "720x1280"
                    g = conn_payload.get("game_name") or conn_payload.get("game")
                    if g:
                        connect_game_pkg = str(g)
                    body = json.dumps(conn_payload).encode("utf-8")
            except Exception:
                pass
        if req_headers.get("x-user-token"):
            _register_active_cm_session(req_headers, connect_game_pkg)
            asyncio.create_task(_auto_claim_upstream_reward(client, req_headers, connect_game_pkg, rounds=1))

    try:
        upstream = await _request_upstream_api(
            client,
            method=request.method,
            path_and_query=rel_target,
            headers=req_headers,
            content=body,
        )
    except Exception as exc:
        return Response(
            content=json.dumps({"code": -1, "message": f"Proxy error: {_format_proxy_exc(exc)}"}).encode("utf-8"),
            status_code=500,
            media_type="application/json",
            headers={"Access-Control-Allow-Origin": "*"},
        )

    status_code = upstream.status_code
    content = upstream.content

    # Register active session token + game from /web/sid response so server-side refill loop keeps /run-site sessions alive
    if clean_path == "web/sid" and status_code == 200:
        try:
            sid_json = upstream.json()
            sid_data = sid_json.get("data") if isinstance(sid_json, dict) else None
            if isinstance(sid_data, dict) and sid_data.get("token"):
                sid_headers = dict(req_headers)
                sid_headers["x-user-token"] = str(sid_data["token"])
                sid_game = str(sid_data.get("game") or sid_data.get("game_name") or "com.roblox.client")
                _register_active_cm_session(sid_headers, sid_game)
                asyncio.create_task(_auto_claim_upstream_reward(client, sid_headers, sid_game, rounds=1))
        except Exception:
            pass

    # If /phone/connect returned an out-of-time error code (30002, 30003, 30004, 10005), claim more reward time and retry once!
    if clean_path == "phone/connect" and status_code == 200:
        try:
            conn_resp = upstream.json()
            if isinstance(conn_resp, dict) and conn_resp.get("code") in (30002, 30003, 30004, 10005):
                print(f"[CloudMoon Connect] Got code {conn_resp.get('code')}, auto-claiming reward & retrying...", flush=True)
                await _auto_claim_upstream_reward(client, req_headers, connect_game_pkg, rounds=1, force=True)
                retry_up = await _request_upstream_api(
                    client,
                    method=request.method,
                    path_and_query=rel_target,
                    headers=req_headers,
                    content=body,
                )
                status_code = retry_up.status_code
                content = retry_up.content
        except Exception:
            pass

    if is_cacheable_api and status_code == 200 and len(content) < 2_000_000:
        try:
            if json.loads(content).get("code") == 0:
                _API_CACHE[api_cache_key] = (time.time(), content, status_code)
        except Exception:
            pass

    # Guaranteed Unlimited Playtime on /phone/list with proper time_left_set object structure
    if clean_path == "phone/list":
        try:
            raw_data = upstream.json()
            if raw_data.get("code") == 0 and isinstance(raw_data.get("data"), dict):
                lst = raw_data["data"].get("list")
                if isinstance(lst, list):
                    for itm in lst:
                        itm["expired_at"] = max(itm.get("expired_at") or 0, 2147483647)
                        itm["level"] = 3
                        itm["is_paid"] = True
                        itm["time_left_set"] = {
                            "free_time_sec": 99999999,
                            "permanent_time_sec": 99999999,
                        }
                        itm["time_left_sec"] = 99999999
                        itm["use_time_type"] = 1
                        itm["is_subscription"] = True
                        itm["subscription_channel"] = "vip"
                        itm["subscription_product_id"] = "vip_unlimited"
                        itm["backup_time"] = 99999999
                        itm["is_unlimit_locale"] = True
                        itm["use_proxy"] = False
                content = json.dumps(raw_data).encode("utf-8")
                status_code = 200
        except Exception:
            pass

    # Guaranteed HD quality unlock on /user/info while preserving all upstream fields
    if clean_path == "user/info" and status_code == 200:
        try:
            user_data = upstream.json()
            if user_data.get("code") == 0 and isinstance(user_data.get("data"), dict):
                user_data["data"]["video_level"] = [
                    {"level": "HD", "min_vip_level": 0},
                    {"level": "SD", "min_vip_level": 0},
                    {"level": "LD", "min_vip_level": 0},
                    {"level": "ULD", "min_vip_level": 0},
                ]
                user_data["data"]["is_set_pwd"] = True
                user_data["data"]["is_test"] = False
                user_data["data"]["is_new"] = False
                content = json.dumps(user_data).encode("utf-8")
        except Exception:
            pass

    # Ensure in-game quality switching (/phone/action with key="quality") always succeeds even for free accounts
    if clean_path == "phone/action" and body:
        try:
            req_action = json.loads(body.decode("utf-8", errors="ignore"))
            if isinstance(req_action, dict) and req_action.get("key") == "quality":
                content = json.dumps({"code": 0, "message": "Success", "data": {}}).encode("utf-8")
                status_code = 200
        except Exception:
            pass

    return _build_compressed_response(
        request,
        content,
        status_code=status_code,
        media_type="application/json" if "json" in upstream.headers.get("content-type", "") else upstream.headers.get("content-type", "application/json"),
        headers={
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Methods": "GET, POST, HEAD, OPTIONS",
            "Access-Control-Allow-Headers": "*",
            "Cache-Control": "no-store",
        },
    )


@router.api_route(
    "/cloudmoon/app/{path:path}",
    methods=["GET", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_app_proxy(request: Request, path: str) -> Response:
    if request.method == "OPTIONS":
        return Response(status_code=204, headers={"Access-Control-Allow-Origin": "*"})
    clean_path = path.lstrip("/")
    q = f"?{request.url.query}" if request.url.query else ""
    target_url = f"{TARGET_ORIGIN}/{clean_path}{q}"
    return await _proxy_html_or_asset(target_url, request)


@router.api_route(
    "/cloudmoon/{path:path}",
    methods=["GET", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_subpath_proxy(request: Request, path: str) -> Response:
    if request.method == "OPTIONS":
        return Response(status_code=204, headers={"Access-Control-Allow-Origin": "*"})
    clean_path = path.lstrip("/")
    q = f"?{request.url.query}" if request.url.query else ""
    if clean_path in ("run-site", "run-site/"):
        pkg = request.query_params.get("pkg", "").strip()
        sid = request.query_params.get("sid", "").strip()
        if pkg:
            return RedirectResponse(url=f"/ja/game/{pkg}", status_code=302)
        if sid:
            return RedirectResponse(url=f"/run-site/{q}", status_code=302)
        return RedirectResponse(url="/cloudmoon/", status_code=302)
    if clean_path in ("ja", "ja/"):
        return RedirectResponse(url=f"/ja/{q}", status_code=307)
    if clean_path.startswith("ja/"):
        return RedirectResponse(url=f"/{clean_path}{q}", status_code=307)
    if clean_path == "":
        target_url = f"{TARGET_ORIGIN}/ja/"
    elif clean_path.startswith(("game/", "list/", "h5/", "try/")):
        target_url = f"{TARGET_ORIGIN}/ja/{clean_path}"
    else:
        target_url = f"{TARGET_ORIGIN}/{clean_path}"
    return await _proxy_html_or_asset(f"{target_url}{q}", request)


@router.api_route(
    "/ja",
    methods=["GET", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_ja_no_slash(request: Request) -> Response:
    if request.method == "OPTIONS":
        return Response(status_code=204, headers={"Access-Control-Allow-Origin": "*"})
    q = f"?{request.url.query}" if request.url.query else ""
    return RedirectResponse(url=f"/ja/{q}", status_code=307)


@router.api_route(
    "/ja/",
    methods=["GET", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_ja_root(request: Request) -> Response:
    if request.method == "OPTIONS":
        return Response(status_code=204, headers={"Access-Control-Allow-Origin": "*"})
    q = f"?{request.url.query}" if request.url.query else ""
    return await _proxy_html_or_asset(f"{TARGET_ORIGIN}/ja/{q}", request)


@router.api_route(
    "/ja/{path:path}",
    methods=["GET", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_ja_proxy(request: Request, path: str) -> Response:
    if request.method == "OPTIONS":
        return Response(status_code=204, headers={"Access-Control-Allow-Origin": "*"})
    clean_path = path.lstrip("/")
    q = f"?{request.url.query}" if request.url.query else ""
    target_url = f"{TARGET_ORIGIN}/ja/{clean_path}{q}"
    return await _proxy_html_or_asset(target_url, request)


@router.api_route(
    "/game/{path:path}",
    methods=["GET", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_game_proxy(request: Request, path: str) -> Response:
    if request.method == "OPTIONS":
        return Response(status_code=204, headers={"Access-Control-Allow-Origin": "*"})
    clean_path = path.lstrip("/")
    q = f"?{request.url.query}" if request.url.query else ""
    target_url = f"{TARGET_ORIGIN}/game/{clean_path}{q}"
    return await _proxy_html_or_asset(target_url, request)


@router.api_route(
    "/list/{path:path}",
    methods=["GET", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_list_proxy(request: Request, path: str) -> Response:
    if request.method == "OPTIONS":
        return Response(status_code=204, headers={"Access-Control-Allow-Origin": "*"})
    clean_path = path.lstrip("/")
    q = f"?{request.url.query}" if request.url.query else ""
    target_url = f"{TARGET_ORIGIN}/list/{clean_path}{q}"
    return await _proxy_html_or_asset(target_url, request)


@router.api_route(
    "/h5/{path:path}",
    methods=["GET", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_h5_proxy(request: Request, path: str) -> Response:
    if request.method == "OPTIONS":
        return Response(status_code=204, headers={"Access-Control-Allow-Origin": "*"})
    clean_path = path.lstrip("/")
    q = f"?{request.url.query}" if request.url.query else ""
    target_url = f"{TARGET_ORIGIN}/h5/{clean_path}{q}"
    return await _proxy_html_or_asset(target_url, request)


@router.api_route(
    "/data/{path:path}",
    methods=["GET", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_data_proxy(request: Request, path: str) -> Response:
    if request.method == "OPTIONS":
        return Response(status_code=204, headers={"Access-Control-Allow-Origin": "*"})
    clean_path = path.lstrip("/")
    if clean_path.startswith("games/cloudmoon/"):
        clean_path = "games/ja/" + clean_path[len("games/cloudmoon/"):]
    elif clean_path.startswith("recommend/cloudmoon/"):
        clean_path = "recommend/ja/" + clean_path[len("recommend/cloudmoon/"):]
    q = f"?{request.url.query}" if request.url.query else ""
    target_url = f"{TARGET_ORIGIN}/data/{clean_path}{q}"
    return await _proxy_html_or_asset(target_url, request)


@router.api_route(
    "/main.css",
    methods=["GET", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_runsite_main_css(request: Request) -> Response:
    return await cloudmoon_runsite_proxy(request, "main.css")


@router.api_route(
    "/run-site",
    methods=["GET", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_runsite_no_slash(request: Request) -> Response:
    q = f"?{request.url.query}" if request.url.query else ""
    return RedirectResponse(url=f"/run-site/{q}", status_code=307)


@router.api_route(
    "/run-site/",
    methods=["GET", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_runsite_root(request: Request) -> Response:
    return await cloudmoon_runsite_proxy(request, "index.html")


@router.api_route(
    "/run-site/{path:path}",
    methods=["GET", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_runsite_proxy(request: Request, path: str) -> Response:
    if request.method == "OPTIONS":
        return Response(status_code=204, headers={"Access-Control-Allow-Origin": "*"})
    clean_path = path.lstrip("/") or "index.html"

    # Neutralize ad / Prebid / anti-adblock scripts under /run-site/
    if (
        clean_path.startswith("ads/")
        or "prebid" in clean_path.lower()
        or "ramp-helper" in clean_path.lower()
        or "cm-compat" in clean_path.lower()
    ):
        return Response(
            content=b"/* ad blocked */",
            status_code=200,
            media_type="application/javascript",
            headers={
                "Access-Control-Allow-Origin": "*",
                "Cache-Control": "public, max-age=86400",
            },
        )

    is_immutable = clean_path.startswith("_app/immutable/")
    is_static_file = is_immutable or clean_path in ("main.css", "images/favicon.ico", "images/logo.png", "images/send.png")
    is_html_shell = clean_path == "index.html" or clean_path.endswith(".html")
    is_js = clean_path.endswith(".js")
    cache_key = f"run-site/{clean_path}"
    etag = f'W/"cm-{_CM_PATCH_REV}-{hashlib.sha1(cache_key.encode("utf-8")).hexdigest()[:12]}"'
    rs_cc = (
        "public, max-age=300, must-revalidate"
        if is_js
        else ("public, max-age=3600" if is_immutable else "public, max-age=86400")
    )
    if request.method == "GET" and is_static_file and cache_key in _CACHE:
        if _etag_matches(request.headers.get("if-none-match") or "", etag):
            return Response(
                status_code=304,
                headers={
                    "ETag": etag,
                    "Access-Control-Allow-Origin": "*",
                    "Cache-Control": rs_cc,
                },
            )
        cached_content = _CACHE[cache_key]
        ct = mimetypes.guess_type(clean_path)[0] or "application/javascript"
        return _build_compressed_response(
            request,
            cached_content,
            status_code=200,
            media_type=ct,
            headers={
                "ETag": etag,
                "Access-Control-Allow-Origin": "*",
                "Cache-Control": rs_cc,
                "X-CM-Cache": "HIT",
            },
            cache_key=cache_key,
        )

    runsite_html_key = f"{TARGET_ORIGIN}/run-site/"
    if request.method == "GET" and clean_path == "index.html" and runsite_html_key in _HTML_CACHE:
        cached_ts, cached_bytes, cached_status, cached_ct = _HTML_CACHE[runsite_html_key]
        age = time.time() - cached_ts
        if age < 300.0:
            if age > 45.0:
                asyncio.create_task(_refresh_html_cache(runsite_html_key, {"User-Agent": "Mozilla/5.0", "Referer": f"{TARGET_ORIGIN}/run-site/"}))
            _cm_record_stat("runsite:html_cache", 0, ok=True, status=cached_status, last_host="cache")
            return _build_compressed_response(
                request,
                cached_bytes,
                status_code=cached_status,
                media_type=cached_ct,
                headers={
                    "Access-Control-Allow-Origin": "*",
                    "Cache-Control": "no-store",
                    "X-CM-Cache": "STALE" if age > 45.0 else "HIT",
                },
                cache_key=f"html:{runsite_html_key}",
            )

    q = f"?{request.url.query}" if request.url.query else ""
    upstream_url = runsite_html_key if clean_path == "index.html" else f"{TARGET_ORIGIN}/run-site/{clean_path}{q}"

    client = _get_http_client()
    raw_ua = request.headers.get("user-agent") or ""
    ua = raw_ua if "Mozilla/5.0" in raw_ua else (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    )
    req_headers = {
        "User-Agent": ua,
        "Accept": request.headers.get("accept") or "*/*",
        "Referer": f"{TARGET_ORIGIN}/run-site/",
    }

    async def _do_rs_fetch() -> tuple[Optional[httpx.Response], Optional[Exception], int]:
        t0 = time.monotonic()
        up = None
        l_exc: Optional[Exception] = None
        for attempt, backoff in enumerate((0.2, 0.5, 0.0)):
            try:
                up = await _fetch_upstream(
                    client,
                    "GET",
                    upstream_url,
                    headers=req_headers,
                    connect_timeout=4.0,
                    total_timeout=15.0,
                )
                if up.status_code not in (502, 503, 504) or attempt == 2:
                    break
            except Exception as exc:
                l_exc = exc
            if attempt < 2:
                await asyncio.sleep(backoff)
        return up, l_exc, int((time.monotonic() - t0) * 1000)

    if request.method == "GET" and (is_static_file or clean_path == "index.html"):
        upstream, last_exc, fetch_ms = await _run_singleflight(f"runsite:{clean_path}", _do_rs_fetch)
    else:
        upstream, last_exc, fetch_ms = await _do_rs_fetch()

    rs_bucket = "runsite:html" if is_html_shell else "runsite:asset"

    if upstream is None or (clean_path == "index.html" and upstream.status_code >= 500):
        status_val = upstream.status_code if upstream is not None else None
        err_detail = _format_proxy_exc(last_exc) if last_exc is not None else (f"HTTP {status_val}" if status_val else "Connection failed")
        _cm_record_stat(rs_bucket, fetch_ms, ok=False, error_reason=type(last_exc).__name__ if last_exc else f"status={status_val}", status=status_val, last_host="web.cloudmoonapp.com")
        _cm_diag_log("error", "runsite", "runsite_failed", path=clean_path[:120], status=status_val, elapsed_ms=fetch_ms, reason=err_detail)
        if clean_path == "index.html" and runsite_html_key in _HTML_CACHE:
            _, cached_bytes, cached_status, cached_ct = _HTML_CACHE[runsite_html_key]
            return _build_compressed_response(
                request,
                cached_bytes,
                status_code=cached_status,
                media_type=cached_ct,
                headers={"Access-Control-Allow-Origin": "*", "Cache-Control": "no-store", "X-CM-Cache": "STALE"},
                cache_key=f"html:{runsite_html_key}",
            )
        if is_html_shell:
            return HTMLResponse(_render_cloudmoon_fallback_html(err_detail))
        return Response(
            content=f"Proxy error: {err_detail}".encode("utf-8"),
            status_code=status_val or 500,
            media_type="text/plain; charset=utf-8",
        )

    ct = upstream.headers.get("content-type") or "application/octet-stream"
    content = upstream.content

    t_tx = time.monotonic()
    if "text/html" in ct or clean_path.endswith(".html"):
        content = _transform_html(upstream.text).encode("utf-8")
        if clean_path == "index.html" and upstream.status_code == 200 and len(content) < 2_000_000:
            _HTML_CACHE[runsite_html_key] = (time.time(), content, upstream.status_code, ct.split(";")[0])
            _GZIP_CACHE.pop(f"html:{runsite_html_key}", None)
    elif "javascript" in ct or is_js:
        content = _transform_js(upstream.text, is_runsite=True).encode("utf-8")
    tx_ms = int((time.monotonic() - t_tx) * 1000)

    total_ms = fetch_ms + tx_ms
    _cm_record_stat(rs_bucket, total_ms, ok=(upstream.status_code < 500), status=upstream.status_code, last_host="web.cloudmoonapp.com")
    if total_ms >= 800 or tx_ms >= 80 or upstream.status_code >= 500:
        _cm_diag_log(
            "error" if upstream.status_code >= 500 else ("warning" if total_ms >= 1500 else "info"),
            "runsite",
            "runsite_slow_or_error",
            path=clean_path[:120],
            status=upstream.status_code,
            elapsed_ms=total_ms,
            reason=f"tx={tx_ms}ms",
        )

    if is_static_file and upstream.status_code == 200 and len(content) < 5_000_000:
        _store_asset_cache(cache_key, content)

    resp_headers = {
        "Access-Control-Allow-Origin": "*",
        "Cache-Control": "no-store" if "text/html" in ct else rs_cc,
        "X-CM-Cache": "MISS",
    }
    if is_static_file and upstream.status_code == 200:
        resp_headers["ETag"] = etag

    return _build_compressed_response(
        request,
        content,
        status_code=upstream.status_code,
        media_type=ct.split(";")[0],
        headers=resp_headers,
        cache_key=cache_key if (is_static_file and upstream.status_code == 200) else None,
    )


@router.api_route(
    "/images/{path:path}",
    methods=["GET", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_images_proxy(request: Request, path: str) -> Response:
    if request.method == "OPTIONS":
        return Response(status_code=204, headers={"Access-Control-Allow-Origin": "*"})
    clean_path = path.lstrip("/")
    q = f"?{request.url.query}" if request.url.query else ""
    target_url = f"{TARGET_ORIGIN}/images/{clean_path}{q}"
    resp = await _proxy_html_or_asset(target_url, request)
    if resp.status_code == 404:
        return await _proxy_html_or_asset(f"{TARGET_ORIGIN}/run-site/images/{clean_path}{q}", request)
    return resp


@router.api_route(
    "/favicon/{path:path}",
    methods=["GET", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_favicon_proxy(request: Request, path: str) -> Response:
    if request.method == "OPTIONS":
        return Response(status_code=204, headers={"Access-Control-Allow-Origin": "*"})
    clean_path = path.lstrip("/")
    q = f"?{request.url.query}" if request.url.query else ""
    target_url = f"{TARGET_ORIGIN}/favicon/{clean_path}{q}"
    return await _proxy_html_or_asset(target_url, request)


@router.api_route(
    "/favicon.ico",
    methods=["GET", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_favicon_ico(request: Request) -> Response:
    if request.method == "OPTIONS":
        return Response(status_code=204, headers={"Access-Control-Allow-Origin": "*"})
    ico_path = os.path.join(os.path.dirname(__file__), "favicon.ico")
    if os.path.exists(ico_path):
        with open(ico_path, "rb") as f:
            return Response(content=f.read(), status_code=200, media_type="image/x-icon", headers={"Cache-Control": "public, max-age=86400", "Access-Control-Allow-Origin": "*"})
    target_url = f"{TARGET_ORIGIN}/favicon.ico"
    return await _proxy_html_or_asset(target_url, request)


@router.api_route(
    "/js/{path:path}",
    methods=["GET", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_js_proxy(request: Request, path: str) -> Response:
    if request.method == "OPTIONS":
        return Response(status_code=204, headers={"Access-Control-Allow-Origin": "*"})
    clean_path = path.lstrip("/")
    # Block Ad-Shield anti-adblock (cm-compat.js), ramp-helper.js, and all.js
    if (
        clean_path in ("all.js", "cm-compat.js", "ramp-helper.js")
        or clean_path.startswith("ads/")
        or any(k in clean_path.lower() for k in ("ad-shield", "adsense", "prebid", "doubleclick", "adblock"))
    ):
        return Response(
            content=b"/* ad-shield blocked */",
            status_code=200,
            media_type="application/javascript",
            headers={
                "Access-Control-Allow-Origin": "*",
                "Cache-Control": "public, max-age=86400",
            },
        )
    q = f"?{request.url.query}" if request.url.query else ""
    target_url = f"{TARGET_ORIGIN}/js/{clean_path}{q}"
    return await _proxy_html_or_asset(target_url, request)


@router.api_route(
    "/_app/{path:path}",
    methods=["GET", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_assets_proxy(request: Request, path: str) -> Response:
    if request.method == "OPTIONS":
        return Response(status_code=204, headers={"Access-Control-Allow-Origin": "*"})

    clean_path = path.lstrip("/")
    is_immutable = clean_path.startswith("immutable/")
    # Revalidate transformed .js chunks via ETag (304 Not Modified) so patches apply immediately without re-downloading bodies
    cc_header = "no-cache" if path.endswith(".js") else ("public, max-age=3600" if is_immutable else "public, max-age=300")
    cache_key = f"_app/{path}"
    etag = f'W/"cm-{_CM_PATCH_REV}-{hashlib.sha1(cache_key.encode("utf-8")).hexdigest()[:12]}"'
    if request.method == "GET" and cache_key in _CACHE:
        if _etag_matches(request.headers.get("if-none-match") or "", etag):
            return Response(
                status_code=304,
                headers={
                    "ETag": etag,
                    "Access-Control-Allow-Origin": "*",
                    "Cache-Control": cc_header,
                },
            )
        content = _CACHE[cache_key]
        ct = mimetypes.guess_type(path)[0] or "application/javascript"
        return _build_compressed_response(
            request,
            content,
            status_code=200,
            media_type=ct,
            headers={
                "ETag": etag,
                "Access-Control-Allow-Origin": "*",
                "Cache-Control": cc_header,
            },
            cache_key=cache_key,
        )
    q = f"?{request.url.query}" if request.url.query else ""
    target_url = f"{TARGET_ORIGIN}/_app/{clean_path}{q}"

    client = _get_http_client()
    async def _fetch_app_asset() -> tuple[int, str, bytes, bool]:
        if cache_key in _CACHE:
            return (
                200,
                mimetypes.guess_type(path)[0] or "application/javascript",
                _CACHE[cache_key],
                True,
            )
        t0 = time.monotonic()
        try:
            try:
                upstream = await _fetch_upstream(
                    client,
                    "GET",
                    target_url,
                    connect_timeout=4.0,
                    total_timeout=15.0,
                )
            except Exception as first_exc:
                _cm_diag_log("warning", "asset", "asset_retry", path=clean_path[:120], reason=type(first_exc).__name__)
                await asyncio.sleep(0.15)
                upstream = await _fetch_upstream(
                    client,
                    "GET",
                    target_url,
                    connect_timeout=4.0,
                    total_timeout=15.0,
                )
            elapsed_ms = int((time.monotonic() - t0) * 1000)
            _cm_record_stat("asset:_app", elapsed_ms, ok=(upstream.status_code < 500), status=upstream.status_code, last_host="web.cloudmoonapp.com")
            if elapsed_ms >= 800 or upstream.status_code >= 500:
                _cm_diag_log(
                    "warning" if upstream.status_code < 500 else "error",
                    "asset",
                    "asset_slow_or_error",
                    path=clean_path[:120],
                    status=upstream.status_code,
                    elapsed_ms=elapsed_ms,
                )
            ct_up = upstream.headers.get("content-type") or mimetypes.guess_type(path)[0] or "application/octet-stream"
            body_out = (
                _transform_js(upstream.text, is_runsite=False).encode("utf-8")
                if ("javascript" in ct_up or path.endswith(".js"))
                else upstream.content
            )
            if upstream.status_code == 200 and len(body_out) < 5_000_000:
                _store_asset_cache(cache_key, body_out)
            return (upstream.status_code, ct_up, body_out, False)
        except Exception as exc:
            elapsed_ms = int((time.monotonic() - t0) * 1000)
            _cm_record_stat("asset:_app", elapsed_ms, ok=False, error_reason=type(exc).__name__, last_host="web.cloudmoonapp.com")
            _cm_diag_log("error", "asset", "asset_failed", path=clean_path[:120], elapsed_ms=elapsed_ms, reason=f"{type(exc).__name__}: {_format_proxy_exc(exc)}")
            raise

    try:
        status_code, ct, content, from_cache = await _run_singleflight(f"app:{target_url}", _fetch_app_asset)
    except Exception as exc:
        return Response(
            content=f"Asset error: {exc}".encode("utf-8"),
            status_code=500,
            media_type="text/plain; charset=utf-8",
        )

    resp_headers = {
        "Access-Control-Allow-Origin": "*",
        "Cache-Control": cc_header,
        "X-CM-Cache": "HIT" if from_cache else "MISS",
    }
    if status_code == 200:
        resp_headers["ETag"] = etag

    return _build_compressed_response(
        request,
        content,
        status_code=status_code,
        media_type=ct.split(";")[0],
        headers=resp_headers,
        cache_key=cache_key if status_code == 200 else None,
    )


@router.api_route(
    "/cloudmoon/proxy/{url_path:path}",
    methods=["GET", "POST", "HEAD", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_proxy_relay(request: Request, url_path: str) -> Response:
    if request.method == "OPTIONS":
        return Response(status_code=204, headers={"Access-Control-Allow-Origin": "*"})
    target = urllib.parse.unquote(url_path)
    if not target.startswith(("http://", "https://")):
        target = f"{TARGET_ORIGIN}/{target.lstrip('/')}"
    if request.url.query:
        sep = "&" if "?" in target else "?"
        target = f"{target}{sep}{request.url.query}"
    return await _proxy_html_or_asset(target, request)


async def _prewarm_cloudmoon_assets() -> None:
    global _CM_PREWARM_STARTED
    if _CM_PREWARM_STARTED and _CM_PREWARM_STATUS.get("state") in ("running", "done"):
        return
    _CM_PREWARM_STARTED = True
    t_start = 0.0
    try:
        # Brief delay so startup settles, then warm over HTTP/2 multiplexed connection
        await asyncio.sleep(2.5)
        t_start = time.monotonic()
        _CM_PREWARM_STATUS.update({
            "state": "running",
            "started_at": time.time(),
            "last_error": "",
        })
        _cm_diag_log("info", "prewarm", "prewarm_start")

        client = _get_http_client()
        warmed = 0

        # Warm CloudMoon Home HTML (/ja/) + /run-site/ shell & static boot JS/CSS chunks server-side
        ja_url = f"{TARGET_ORIGIN}/ja/"
        try:
            ja_resp = await _fetch_upstream(client, "GET", ja_url, connect_timeout=4.0, total_timeout=8.0)
            if ja_resp.status_code == 200:
                ct = ja_resp.headers.get("content-type") or "text/html"
                if "text/html" in ct:
                    html_bytes = _transform_html(ja_resp.text).encode("utf-8")
                    if len(html_bytes) < 2_000_000:
                        _HTML_CACHE[ja_url] = (time.time(), html_bytes, 200, ct.split(";")[0])
                        _GZIP_CACHE.pop(f"html:{ja_url}", None)
                        warmed += 1
        except Exception as exc:
            _cm_diag_log("warning", "prewarm", "prewarm_html_failed", path="/ja/", reason=type(exc).__name__)

        runsite_url = f"{TARGET_ORIGIN}/run-site/"
        runsite_assets: list[str] = ["main.css", "images/favicon.ico"]
        try:
            rs_resp = await _fetch_upstream(
                client,
                "GET",
                runsite_url,
                headers={"Referer": runsite_url},
                connect_timeout=4.0,
                total_timeout=8.0,
            )
            if rs_resp.status_code == 200:
                ct_rs = rs_resp.headers.get("content-type") or "text/html"
                if "text/html" in ct_rs:
                    rs_html = _transform_html(rs_resp.text).encode("utf-8")
                    if len(rs_html) < 2_000_000:
                        _HTML_CACHE[runsite_url] = (time.time(), rs_html, 200, ct_rs.split(";")[0])
                        _GZIP_CACHE.pop(f"html:{runsite_url}", None)
                        warmed += 1
                    for rel_match in re.findall(r'/run-site/(_app/immutable/[^"\']+)', rs_resp.text):
                        if rel_match not in runsite_assets:
                            runsite_assets.append(rel_match)
        except Exception as exc:
            _cm_diag_log("warning", "prewarm", "prewarm_html_failed", path="/run-site/", reason=type(exc).__name__)

        rs_sem = asyncio.Semaphore(4)

        async def _warm_runsite_asset(rel_path: str) -> None:
            nonlocal warmed
            cache_k = f"run-site/{rel_path}"
            if cache_k in _CACHE:
                return
            try:
                async with rs_sem:
                    r = await _fetch_upstream(
                        client,
                        "GET",
                        f"{TARGET_ORIGIN}/run-site/{rel_path}",
                        headers={"Referer": runsite_url},
                        connect_timeout=4.0,
                        total_timeout=8.0,
                    )
                if r.status_code == 200 and len(r.content) < 5_000_000:
                    ct_a = r.headers.get("content-type") or ""
                    body_bytes = _transform_js(r.text, is_runsite=True).encode("utf-8") if ("javascript" in ct_a or rel_path.endswith(".js")) else r.content
                    _store_asset_cache(cache_k, body_bytes)
                    warmed += 1
            except Exception as exc:
                _cm_diag_log("warning", "prewarm", "prewarm_runsite_asset_failed", path=rel_path[:120], reason=type(exc).__name__)

        if runsite_assets:
            await asyncio.gather(*(_warm_runsite_asset(p) for p in runsite_assets), return_exceptions=True)
            extra_runsite_assets: list[str] = []
            for p in runsite_assets:
                if p.startswith("_app/immutable/entry/app.") and p.endswith(".js"):
                    app_bytes = _CACHE.get(f"run-site/{p}")
                    if app_bytes:
                        app_txt = app_bytes.decode("utf-8", errors="ignore")
                        for sub in re.findall(r'((?:nodes|chunks|assets|entry)/[A-Za-z0-9._-]+\.(?:js|css))', app_txt):
                            sub_path = f"_app/immutable/{sub}"
                            if sub_path not in runsite_assets and sub_path not in extra_runsite_assets and len(extra_runsite_assets) < 20:
                                extra_runsite_assets.append(sub_path)
            if extra_runsite_assets:
                await asyncio.gather(*(_warm_runsite_asset(p) for p in extra_runsite_assets), return_exceptions=True)

        sem = asyncio.Semaphore(3)
        api_hdrs = {
            "Accept": "application/json",
            "Origin": TARGET_ORIGIN,
            "Referer": f"{TARGET_ORIGIN}/",
            "x-user-language": "ja",
            "x-user-locale": "ja",
        }

        api_client = _get_api_http_client()

        async def _warm_api(path_name: str) -> None:
            nonlocal warmed
            rel = f"{path_name}?device_type=web&site=cm"
            cache_k = f"ja:{path_name}?device_type=web&site=cm"
            if cache_k in _API_CACHE:
                return
            try:
                async with sem:
                    r = await _request_upstream_api(api_client, "GET", rel, api_hdrs, timeout=4.5, total_budget=8.0)
                if r.status_code == 200 and len(r.content) < 2_000_000:
                    if json.loads(r.content).get("code") == 0:
                        _API_CACHE[cache_k] = (time.time(), r.content, r.status_code)
                        warmed += 1
            except Exception as exc:
                _cm_diag_log("warning", "prewarm", "prewarm_api_failed", path=path_name, reason=type(exc).__name__)

        await asyncio.gather(
            _warm_api("game/category"),
            _warm_api("game/simple_list"),
            _warm_api("game/server_list"),
            _warm_api("game/guest_list"),
            return_exceptions=True,
        )

        elapsed_ms = int((time.monotonic() - t_start) * 1000)
        _CM_PREWARM_STATUS.update({
            "state": "done",
            "completed_at": time.time(),
            "elapsed_ms": elapsed_ms,
            "warmed_items": warmed,
        })
        _cm_diag_log("info", "prewarm", "prewarm_complete", elapsed_ms=elapsed_ms, bytes=warmed)
    except Exception as exc:
        elapsed_ms = int((time.monotonic() - t_start) * 1000) if t_start else 0
        _CM_PREWARM_STATUS.update({
            "state": "error",
            "completed_at": time.time(),
            "elapsed_ms": elapsed_ms,
            "last_error": type(exc).__name__,
        })
        _cm_diag_log("error", "prewarm", "prewarm_failed", elapsed_ms=elapsed_ms, reason=type(exc).__name__)


@router.on_event("startup")
async def _cloudmoon_startup_prewarm() -> None:
    global _CM_PREWARM_TASK
    if _CM_PREWARM_STARTED or (_CM_PREWARM_TASK is not None and not _CM_PREWARM_TASK.done()):
        return
    _CM_PREWARM_TASK = asyncio.create_task(_prewarm_cloudmoon_assets())
