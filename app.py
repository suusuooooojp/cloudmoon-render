"""Standalone FastAPI entrypoint for CloudMoon on Render (with Render-backed activity stats)."""
from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import RedirectResponse

import cloudmoon_proxy

_CORE_CLIENT: httpx.AsyncClient | None = None
_STATS_UPSTREAM_URL = (
    os.getenv("STATS_UPSTREAM_URL", "")
    or os.getenv("ACTIVITY_UPSTREAM_URL", "")
    or os.getenv("MAKA_STATS_URL", "")
).strip().rstrip("/")


def _get_core_client() -> httpx.AsyncClient:
    global _CORE_CLIENT
    if _CORE_CLIENT is None or _CORE_CLIENT.is_closed:
        _CORE_CLIENT = httpx.AsyncClient(
            timeout=httpx.Timeout(connect=8.0, read=30.0, write=20.0, pool=8.0),
            follow_redirects=True,
            limits=httpx.Limits(max_connections=32, max_keepalive_connections=12, keepalive_expiry=30.0),
        )
    return _CORE_CLIENT


@asynccontextmanager
async def lifespan(app: FastAPI):
    try:
        try:
            import activity_persistence_proxy
            activity_persistence_proxy.ensure_started()
        except Exception:
            pass
        yield
    finally:
        if _CORE_CLIENT is not None and not _CORE_CLIENT.is_closed:
            await _CORE_CLIENT.aclose()


app = FastAPI(title="CloudMoon Standalone", lifespan=lifespan)
app.include_router(cloudmoon_proxy.router)

import activity_proxy  # noqa: E402

app.include_router(activity_proxy.router)


async def _forward_heartbeat_to_upstream(body: bytes, content_type: str, user_agent: str, origin: str) -> None:
    if not _STATS_UPSTREAM_URL:
        return
    try:
        headers = {"Content-Type": content_type or "application/json"}
        if user_agent:
            headers["User-Agent"] = user_agent
        if origin:
            headers["X-Forwarded-Origin"] = origin
        await _get_core_client().post(
            f"{_STATS_UPSTREAM_URL}/activity/heartbeat",
            content=body,
            headers=headers,
            timeout=httpx.Timeout(connect=3.0, read=5.0, write=5.0, pool=3.0),
        )
    except Exception:
        pass


if _STATS_UPSTREAM_URL:
    @app.middleware("http")
    async def relay_stats_heartbeat_middleware(request: Request, call_next):
        if request.url.path == "/activity/heartbeat" and request.method == "POST":
            body = await request.body()
            ua = request.headers.get("user-agent", "")
            ct = request.headers.get("content-type", "application/json")
            origin = activity_proxy.extract_request_origin(request)
            asyncio.create_task(_forward_heartbeat_to_upstream(body, ct, ua, origin))
        return await call_next(request)


@app.get("/", include_in_schema=False)
async def root_redirect(request: Request):
    query = request.scope.get("query_string", b"").decode("latin-1")
    target = "/cloudmoon/" + (f"?{query}" if query else "")
    return RedirectResponse(url=target, status_code=302)


@app.get("/health", include_in_schema=False)
@app.get("/healthz", include_in_schema=False)
async def health():
    return {"ok": True, "service": "cloudmoon"}


@app.get("/design-system/m3.css", include_in_schema=False)
async def m3_css_stub():
    return Response(content="", media_type="text/css", headers={"Cache-Control": "public, max-age=3600"})


@app.get("/design-system/m3.js", include_in_schema=False)
async def m3_js_stub():
    return Response(content="", media_type="application/javascript", headers={"Cache-Control": "public, max-age=3600"})


_CLOUDMOON_SOCKETIO_JS: bytes | None = None
_CLOUDMOON_SOCKETIO_LOCK = asyncio.Lock()
_CLOUDMOON_SOCKETIO_SOURCES = (
    "https://cdn.jsdelivr.net/npm/socket.io-client@2.5.0/dist/socket.io.js",
    "https://unpkg.com/socket.io-client@2.5.0/dist/socket.io.js",
    "https://cdnjs.cloudflare.com/ajax/libs/socket.io/2.5.1/socket.io.js",
    "https://raw.githubusercontent.com/socketio/socket.io-client/2.5.0/dist/socket.io.js",
)


@app.get("/cloudmoon/socket.io.js", include_in_schema=False)
async def cloudmoon_socketio_client():
    global _CLOUDMOON_SOCKETIO_JS
    if _CLOUDMOON_SOCKETIO_JS is None:
        async with _CLOUDMOON_SOCKETIO_LOCK:
            if _CLOUDMOON_SOCKETIO_JS is None:
                failures = []
                for source in _CLOUDMOON_SOCKETIO_SOURCES:
                    try:
                        response = await _get_core_client().get(source, timeout=15.0)
                        if response.status_code != 200:
                            failures.append(f"{source}: HTTP {response.status_code}")
                            continue
                        body = response.content
                        if not body or len(body) > 2_000_000:
                            failures.append(f"{source}: invalid bundle size")
                            continue
                        sample = body[:4096].decode("utf-8", "ignore").lower()
                        tail = body[-4096:].decode("utf-8", "ignore").lower()
                        if "socket.io" not in sample and "socket.io" not in tail:
                            failures.append(f"{source}: not a Socket.IO bundle")
                            continue
                        _CLOUDMOON_SOCKETIO_JS = body
                        break
                    except Exception as exc:
                        failures.append(f"{source}: {type(exc).__name__}: {exc}")
                if _CLOUDMOON_SOCKETIO_JS is None:
                    return Response(
                        "Socket.IO v2.5.0 bundle could not be fetched: " + " | ".join(failures),
                        status_code=502,
                        media_type="text/plain; charset=utf-8",
                        headers={"Cache-Control": "no-store"},
                    )
    return Response(
        content=_CLOUDMOON_SOCKETIO_JS,
        media_type="application/javascript",
        headers={"Cache-Control": "public, max-age=3600", "X-Content-Type-Options": "nosniff"},
    )


_CLOUDMOON_API_ORIGIN = "https://api.prod.cloudmoonapp.com"
_CLOUDMOON_GET_PATHS = {
    "game/category", "game/category_info", "game/simple_list",
    "game/guest_list", "game/server_list", "web/MustPlay",
    "web/page_info", "web/tags", "web/topics", "web/tag_games",
    "web/topic_games", "web/sid", "web/game_config", "phone/list", "user/info",
}
_CLOUDMOON_POST_PATHS = {
    "phone/connect", "phone/action", "web/sid",
    "user/logout", "login/pwd", "login/google", "login/apple",
}


@app.api_route(
    "/cloudmoon-native-api/{path:path}",
    methods=["GET", "POST", "OPTIONS"],
    include_in_schema=False,
)
async def cloudmoon_native_api(request: Request, path: str):
    clean_path = path.strip("/")
    if request.method == "OPTIONS":
        return Response(status_code=204)
    allowed = (
        clean_path in _CLOUDMOON_GET_PATHS if request.method == "GET"
        else clean_path in _CLOUDMOON_POST_PATHS
    )
    if not allowed or not clean_path or ".." in clean_path.split("/"):
        return Response("CloudMoon API path not allowed", status_code=404)
    body = await request.body() if request.method == "POST" else b""
    if len(body) > 1024 * 1024:
        return Response("Request body too large", status_code=413)
    headers = {
        "Accept": request.headers.get("accept", "application/json"),
        "Origin": "https://web.cloudmoonapp.com",
        "Referer": "https://web.cloudmoonapp.com/ja/",
        "X-User-Language": request.headers.get("x-user-language", "ja"),
        "X-User-Locale": request.headers.get("x-user-locale", "jp"),
    }
    token = request.headers.get("x-user-token", "").strip()
    if token:
        headers["X-User-Token"] = token[:4096]
    if request.method == "POST":
        headers["Content-Type"] = request.headers.get("content-type", "application/json")
    query = request.scope.get("query_string", b"").decode("latin-1")
    target = f"{_CLOUDMOON_API_ORIGIN}/{clean_path}"
    if query:
        target += "?" + query
    try:
        upstream = await _get_core_client().request(
            request.method, target, headers=headers, content=body,
            timeout=httpx.Timeout(connect=8.0, read=30.0, write=20.0, pool=8.0),
        )
        content_type = upstream.headers.get("content-type", "application/json")
        response_headers = {
            "Cache-Control": "no-store",
            "X-Content-Type-Options": "nosniff",
        }
        if content_type:
            response_headers["Content-Type"] = content_type
        return Response(
            content=upstream.content,
            status_code=upstream.status_code,
            headers=response_headers,
        )
    except httpx.HTTPError as exc:
        return Response(
            "CloudMoon upstream unavailable: " + type(exc).__name__,
            status_code=502,
            media_type="text/plain",
            headers={"Cache-Control": "no-store"},
        )


if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("PORT", "8000"))
    uvicorn.run("app:app", host="0.0.0.0", port=port, ws="websockets")
