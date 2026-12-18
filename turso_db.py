"""Lightweight, zero-native-dependency Turso (libSQL) client using Hrana HTTP v2 Pipeline API."""
from __future__ import annotations

import base64
import math
import os
import threading
from dataclasses import dataclass
from typing import Any, List, Optional, Sequence, Tuple

import httpx


class TursoError(RuntimeError):
    """Raised when a Turso HTTP or SQL execution fails."""


@dataclass
class TursoResult:
    columns: List[str]
    rows: List[Tuple[Any, ...]]
    affected_row_count: int = 0

    def fetchone(self) -> Optional[Tuple[Any, ...]]:
        return self.rows[0] if self.rows else None

    def fetchall(self) -> List[Tuple[Any, ...]]:
        return self.rows


_CLIENT_LOCK = threading.Lock()
_HTTP_CLIENT: Optional[httpx.Client] = None
_HTTP_CLIENT_KEY: Optional[Tuple[str, str]] = None


def get_turso_config() -> Tuple[str, str]:
    """Return (http_pipeline_url, auth_token) or ('', '') if not configured."""
    raw_url = (
        os.getenv("TURSO_DATABASE_URL", "")
        or os.getenv("LIBSQL_URL", "")
    ).strip()
    token = (
        os.getenv("TURSO_AUTH_TOKEN", "")
        or os.getenv("LIBSQL_AUTH_TOKEN", "")
    ).strip()
    if not raw_url:
        return "", ""
    if raw_url.startswith("libsql://"):
        base_url = "https://" + raw_url[len("libsql://"):]
    else:
        base_url = raw_url
    base_url = base_url.rstrip("/")
    if not (base_url.startswith("https://") or base_url.startswith("http://")):
        return "", ""
    return f"{base_url}/v2/pipeline", token


def is_configured() -> bool:
    url, _ = get_turso_config()
    return bool(url)


def _get_client(pipeline_url: str, token: str) -> httpx.Client:
    global _HTTP_CLIENT, _HTTP_CLIENT_KEY
    key = (pipeline_url, token)
    with _CLIENT_LOCK:
        if _HTTP_CLIENT is not None and _HTTP_CLIENT_KEY == key:
            return _HTTP_CLIENT
        if _HTTP_CLIENT is not None:
            try:
                _HTTP_CLIENT.close()
            except Exception:
                pass
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        _HTTP_CLIENT = httpx.Client(
            headers=headers,
            timeout=httpx.Timeout(10.0, connect=4.0),
            limits=httpx.Limits(max_keepalive_connections=10, max_connections=20),
        )
        _HTTP_CLIENT_KEY = key
        return _HTTP_CLIENT


def reset_client() -> None:
    global _HTTP_CLIENT, _HTTP_CLIENT_KEY
    with _CLIENT_LOCK:
        if _HTTP_CLIENT is not None:
            try:
                _HTTP_CLIENT.close()
            except Exception:
                pass
            _HTTP_CLIENT = None
            _HTTP_CLIENT_KEY = None


def _encode_arg(val: Any) -> dict:
    if val is None:
        return {"type": "null"}
    if isinstance(val, bool):
        return {"type": "integer", "value": "1" if val else "0"}
    if isinstance(val, int):
        return {"type": "integer", "value": str(val)}
    if isinstance(val, float):
        if math.isnan(val) or math.isinf(val):
            return {"type": "null"}
        return {"type": "float", "value": val}
    if isinstance(val, (bytes, bytearray)):
        return {"type": "blob", "base64": base64.b64encode(bytes(val)).decode("ascii")}
    return {"type": "text", "value": str(val)}


def _decode_cell(cell: dict) -> Any:
    ctype = cell.get("type")
    if ctype == "null":
        return None
    if ctype == "integer":
        return int(cell["value"])
    if ctype == "float":
        return float(cell["value"])
    if ctype == "text":
        return str(cell["value"])
    if ctype == "blob":
        b64 = cell.get("base64", "")
        return base64.b64decode(b64) if b64 else b""
    return cell.get("value")


def _run_pipeline(requests_payload: List[dict]) -> List[TursoResult]:
    pipeline_url, token = get_turso_config()
    if not pipeline_url:
        raise TursoError("TURSO_DATABASE_URL is not configured")
    client = _get_client(pipeline_url, token)
    payload = {
        "requests": requests_payload + [{"type": "close"}],
    }
    resp = client.post(pipeline_url, json=payload)
    if resp.status_code != 200:
        raise TursoError(f"Turso HTTP {resp.status_code}: {resp.text[:300]}")
    data = resp.json()
    raw_results = data.get("results")
    if not isinstance(raw_results, list):
        raise TursoError(f"Invalid Turso response format: {str(data)[:300]}")

    out: List[TursoResult] = []
    # Exclude the trailing 'close' result if present
    exec_count = len(requests_payload)
    for item in raw_results[:exec_count]:
        if item.get("type") == "error":
            err = item.get("error") or {}
            raise TursoError(err.get("message") or str(err) or "Unknown Turso SQL error")
        res = (item.get("response") or {}).get("result") or {}
        cols = [str(c.get("name") or "") for c in (res.get("cols") or [])]
        rows = [
            tuple(_decode_cell(cell) for cell in row)
            for row in (res.get("rows") or [])
        ]
        affected = int(res.get("affected_row_count") or 0)
        out.append(TursoResult(columns=cols, rows=rows, affected_row_count=affected))
    return out


def execute(sql: str, params: Sequence[Any] = ()) -> TursoResult:
    stmt: dict = {"sql": sql}
    if params:
        stmt["args"] = [_encode_arg(p) for p in params]
    results = _run_pipeline([{"type": "execute", "stmt": stmt}])
    return results[0]


def execute_batch(statements: Sequence[Tuple[str, Sequence[Any]]]) -> List[TursoResult]:
    if not statements:
        return []
    reqs = []
    for sql, params in statements:
        stmt: dict = {"sql": sql}
        if params:
            stmt["args"] = [_encode_arg(p) for p in params]
        reqs.append({"type": "execute", "stmt": stmt})
    return _run_pipeline(reqs)


def executemany(sql: str, params_seq: Sequence[Sequence[Any]], chunk_size: int = 200) -> int:
    if not params_seq:
        return 0
    total_affected = 0
    for i in range(0, len(params_seq), chunk_size):
        chunk = params_seq[i : i + chunk_size]
        reqs = [
            {
                "type": "execute",
                "stmt": {
                    "sql": sql,
                    "args": [_encode_arg(p) for p in params],
                },
            }
            for params in chunk
        ]
        results = _run_pipeline(reqs)
        total_affected += sum(r.affected_row_count for r in results)
    return total_affected
