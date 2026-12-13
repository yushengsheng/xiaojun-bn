"""Small HTTPS-facing management API. No credentials or keys are stored here."""
import asyncio
import gzip
import json
import os
import re
from pathlib import Path
from urllib.parse import urlsplit

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, Response, StreamingResponse
from starlette.concurrency import run_in_threadpool

from app_version import get_app_version
from .ipc import call, RemoteError, MAX_MESSAGE
MAX_BODY = 2 * 1024 * 1024
PANEL_MUTATIONS = {"selection", "settings", "volume_settings", "command", "emergency_stop",
                   "accounts", "import_accounts"}

STATIC = Path(__file__).with_name("static")
MUTATIONS = {"command", "settings", "volume_settings", "accounts", "import_accounts", "selection", "proxy_test",
             "export_accounts", "destroy_accounts", "asset_export", "lock", "change_password",
             "logout", "emergency_stop", "account_key", "search_accounts"}


def create_app(*, origin=None, rpc=call):
    expected = origin or os.environ["XIAOJUN_PUBLIC_ORIGIN"]
    parsed = urlsplit(expected)
    if parsed.scheme != "https" or parsed.path not in ("", "/") or not parsed.netloc:
        raise ValueError("管理面板必须配置 HTTPS 地址")
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

    @app.middleware("http")
    async def security(request, next_handler):
        if request.headers.get("host") != parsed.netloc:
            response = JSONResponse({"error": "访问地址无效"}, status_code=400)
        elif request.method not in {"GET", "HEAD"} and request.headers.get("origin") != expected.rstrip("/"):
            response = JSONResponse({"error": "请求来源校验失败"}, status_code=403)
        elif request.headers.get("content-length", "0").isdigit() and int(request.headers.get("content-length", "0")) > MAX_BODY:
            response = JSONResponse({"error": "请求过长"}, status_code=413)
        else:
            response = await next_handler(request)
        response.headers.update({
            "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff",
            "Referrer-Policy": "no-referrer", "X-Frame-Options": "DENY",
            "Content-Security-Policy": "default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'",
        })
        return response

    async def invoke(request, method, payload=None, csrf=True):
        try:
            return await run_in_threadpool(rpc, method, payload or {},
                token=request.cookies.get("exchange_session", ""),
                csrf=request.headers.get("x-csrf-token", "") if csrf else "")
        except RemoteError as exc:
            raise exc
        except (OSError, TimeoutError) as exc:
            raise RemoteError("执行服务暂时不可用，请稍后刷新确认运行状态", 503) from exc

    @app.exception_handler(RemoteError)
    async def remote_error(_request, exc):
        return JSONResponse({"error": str(exc)}, status_code=exc.code)

    async def body(request):
        raw = await request.body()
        if len(raw) > MAX_BODY:
            raise RemoteError("请求过长", 413)
        try:
            result = json.loads(raw)
        except (ValueError, UnicodeError) as exc:
            raise RemoteError("请求内容无效", 400) from exc
        if not isinstance(result, dict):
            raise RemoteError("请求内容无效", 400)
        # Peer information is injected by the server, never trusted from JSON.
        result["peer"] = request.client.host if request.client else "unknown"
        return result

    version = re.fullmatch(r"[vV]?([0-9]+\.[0-9]+\.[0-9]+)", get_app_version())
    index = (STATIC / "index.html").read_text(encoding="utf-8").replace(
        "<!--release-version-->", version.group(1) if version else "开发版",
    )

    @app.get("/")
    async def page():
        return HTMLResponse(index)

    @app.get("/app.js")
    async def script():
        return FileResponse(STATIC / "app.js", media_type="application/javascript")

    @app.get("/style.css")
    async def style():
        return FileResponse(STATIC / "style.css", media_type="text/css")

    @app.get("/api/health")
    async def health(request: Request):
        return await invoke(request, "health", csrf=False)

    @app.post("/api/login")
    async def login(request: Request):
        result = await invoke(request, "login", await body(request), csrf=False)
        response = JSONResponse({"csrf": result["csrf"]})
        response.set_cookie("exchange_session", result["token"], max_age=43200,
                            secure=True, httponly=True, samesite="strict", path="/")
        return response

    @app.get("/api/session")
    async def session(request: Request):
        return await invoke(request, "session", csrf=False)

    def panel_cursor(since, compact, delta, tables_version):
        cursor = {"since": since, "compact": compact}
        if compact and delta:
            cursor.update(delta=True, tables_version=tables_version)
        return cursor

    async def panel_response(request, value):
        # Only compress the opt-in panel protocol. Never buffer events or
        # compress authentication, account keys or export responses.
        encodings = request.headers.get("accept-encoding", "").lower().split(",")
        if "gzip" not in {item.strip() for item in encodings}:
            return value
        raw = json.dumps(value, ensure_ascii=False, separators=(",", ":"), default=str).encode()
        headers = {"Vary": "Accept-Encoding"}
        if len(raw) >= 4096:
            raw = await run_in_threadpool(gzip.compress, raw, compresslevel=1)
            headers["Content-Encoding"] = "gzip"
        return Response(raw, media_type="application/json", headers=headers)

    @app.get("/api/state")
    async def state(request: Request, since: int = 0, compact: bool = False,
                    delta: bool = False, tables_version: str = ""):
        cursor = panel_cursor(since, compact, delta, tables_version)
        value = await invoke(request, "state", cursor, csrf=False)
        return await panel_response(request, value) if compact and delta else value

    @app.get("/api/events")
    async def events(request: Request, since: int = 0, compact: bool = False,
                     delta: bool = False, tables_version: str = ""):
        cursor = panel_cursor(since, compact, delta, tables_version)
        first = await invoke(request, "state", cursor, csrf=False)
        async def stream():
            nonlocal first
            while not await request.is_disconnected():
                try:
                    current = first or await invoke(request, "state", cursor, csrf=False)
                    first = None
                    cursor["since"] = current["seq"]
                    if compact:
                        cursor["tables_version"] = current.get("tables_version")
                    yield "event: state\ndata: " + json.dumps(current, ensure_ascii=False, default=str) + "\n\n"
                except RemoteError as exc:
                    yield "event: problem\ndata: " + json.dumps({"error": str(exc), "code": exc.code}) + "\n\n"
                    return
                await asyncio.sleep(1)
        return StreamingResponse(stream(), media_type="text/event-stream",
                                 headers={"X-Accel-Buffering": "no"})

    @app.post("/api/{method}")
    async def mutation(method: str, request: Request, tables_version: str = "", since: int = 0):
        if method not in MUTATIONS:
            raise RemoteError("接口不存在", 404)
        result = await invoke(request, method, await body(request))
        if method in PANEL_MUTATIONS and tables_version:
            # Read after acknowledgement. The cursor is separate from the
            # command payload and never changes its idempotency digest.
            try:
                cursor = panel_cursor(since, True, True, tables_version)
                panel = await invoke(request, "state", cursor, csrf=False)
                return await panel_response(request, {**result, "panel": panel})
            except (RemoteError, ValueError, TypeError, OSError):
                # A failed view refresh must not turn an accepted command into a retry.
                pass
        response = JSONResponse(result)
        if method in {"logout", "lock", "change_password"}:
            response.delete_cookie("exchange_session", secure=True, httponly=True, samesite="strict")
        return response

    return app


def app_factory():
    return create_app()
