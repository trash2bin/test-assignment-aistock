"""Журнал запросов стенда: requests.jsonl рядом с моком и строка в консоль.

Пишется каждый запрос целиком (метод, путь, тело, статус, тело ответа), токен маскируется.
"""
from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from .limiter import RateLimiter, retry_header

MAX_LOGGED_BODY = 200_000
PREVIEW_CHARS = 2000


def mask_token(value: str) -> str:
    if not value:
        return ""
    token = value.strip()
    if token.lower().startswith("bearer "):
        token = token[7:].strip()
    if len(token) <= 8:
        return "***"
    return f"{token[:4]}***{token[-4:]}"


def _logged(raw: bytes):
    """Тело как JSON, если оно JSON; иначе строка. Очень большие тела — валидная заглушка, чтобы jsonl читался."""
    if not raw:
        return None
    try:
        parsed = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        text = raw.decode("utf-8", errors="replace")
        if len(text) <= MAX_LOGGED_BODY:
            return text
        return {"truncated": True, "bytes": len(raw), "preview": text[:PREVIEW_CHARS]}
    if len(raw) <= MAX_LOGGED_BODY:
        return parsed
    return {"truncated": True, "bytes": len(raw), "preview": json.dumps(parsed, ensure_ascii=False)[:PREVIEW_CHARS]}


class RequestJournal:
    def __init__(self, path: Path) -> None:
        self._path = path
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._path.write_text("", encoding="utf-8")

    def write(self, record: dict) -> None:
        with self._path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")


def _json(status: int, payload: dict, headers: dict | None = None) -> JSONResponse:
    return JSONResponse(payload, status_code=status, headers=headers)


def install(app, settings, limiters: dict[str, RateLimiter], journal: RequestJournal, logger: logging.Logger) -> None:
    @app.middleware("http")
    async def middleware(request: Request, call_next):
        started = time.perf_counter()
        raw_body = await request.body()
        path = request.url.path
        debug = path.startswith("/__mock")
        bucket = "debug" if debug else ("content" if path.startswith("/content/") else "token")

        response: Response | None = None
        retry_after = None
        if not debug:
            if not request.headers.get("authorization"):
                response = _json(401, {"code": "Unauthorized", "message": "token is missing"})
            else:
                limiter = limiters[bucket]
                allowed, wait = limiter.check()
                if not allowed:
                    retry_after = retry_header(wait)
                    response = _json(
                        429,
                        {"code": "TooManyRequests", "message": f"rate limit exceeded, retry in {retry_after}s"},
                        {"X-Ratelimit-Retry": retry_after},
                    )
        if response is None:
            response = await call_next(request)

        chunks = []
        iterator = getattr(response, "body_iterator", None)
        if iterator is not None:
            chunks = [chunk async for chunk in iterator]
        else:
            chunks = [getattr(response, "body", b"")]
        payload = b"".join(chunks)
        headers = {k: v for k, v in response.headers.items() if k.lower() != "content-length"}
        record = {
            "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "method": request.method,
            "path": path,
            "query": request.url.query,
            "bucket": bucket,
            "token": mask_token(request.headers.get("authorization", "")),
            "status": response.status_code,
            "duration_ms": round((time.perf_counter() - started) * 1000, 1),
            "request_body": _logged(raw_body),
            "response_body": _logged(payload),
        }
        if retry_after:
            record["ratelimit_retry"] = retry_after
        journal.write(record)
        if not settings.quiet:
            logger.info("%s %s -> %d (%sms)", request.method, path, response.status_code, record["duration_ms"])

        return Response(content=payload, status_code=response.status_code, headers=headers, media_type=response.media_type)
