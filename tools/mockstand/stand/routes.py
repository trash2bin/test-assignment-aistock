"""HTTP-ручки мок-стенда Wildberries: marketplace, common и content API.

Ответы повторяют разведку реального стенда: 1 rps на токен, частичный успех на PUT остатков,
409 FailedToUpdateMeta на маркировку, курсорная пагинация каталога.
"""
from __future__ import annotations

import json
import logging
import re
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

from . import seeds
from .limiter import RateLimiter
from .reqlog import RequestJournal, install
from .settings import Settings
from .store import Stand

MAX_STOCKS_BATCH = 1000
MAX_CARDS_PAGE = 1000
DEFAULT_CARDS_PAGE = 100
SELLER = {"sid": "mock-seller-0001", "name": "ООО «Мок Стенд»", "tin": "7700000000", "tradeMark": "AIStock"}


def _error(status: int, code: str, message: str, detail: Any = None) -> JSONResponse:
    payload: dict[str, Any] = {"code": code, "message": message}
    if detail is not None:
        payload["detail"] = detail
    return JSONResponse(payload, status_code=status)


def _bad_body(message: str) -> JSONResponse:
    return _error(400, "IncorrectRequestBody", message)


def _not_found(message: str) -> JSONResponse:
    return _error(404, "NotFound", message)


def _parse(raw: bytes) -> tuple[Any, JSONResponse | None]:
    if not raw:
        return None, None
    try:
        return json.loads(raw), None
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None, _bad_body("body is not valid JSON")


def _int_list(value: Any) -> list[int] | None:
    if not isinstance(value, list):
        return None
    out: list[int] = []
    for item in value:
        if isinstance(item, bool) or not isinstance(item, int):
            return None
        out.append(item)
    return out


SGTIN_BODY_RE = re.compile(r"^[0-9A-Za-z\x1d]+$")


def _valid_sgtin(code: Any) -> bool:
    """Код Честного знака: 01 + GTIN(14) + серийник, разделитель GS (\x1d) перед 93 допускается."""
    if not isinstance(code, str) or not 16 <= len(code) <= 40:
        return False
    if not SGTIN_BODY_RE.match(code):
        return False
    return seeds.code_gtin(code) is not None


def create_app(settings: Settings, stand: Stand, journal: RequestJournal, logger: logging.Logger) -> FastAPI:
    app = FastAPI(title="Mock Wildberries stand", version="1.0", docs_url=None, redoc_url=None)
    limiters = {"token": RateLimiter(settings.rps, settings.ban_after, settings.ban_seconds),
                "content": RateLimiter(settings.content_rps, settings.ban_after, settings.ban_seconds)}
    install(app, settings, limiters, journal, logger)
    app.state.stand = stand
    app.state.limiters = limiters
    app.state.settings = settings

    # --- common API --------------------------------------------------------------

    @app.get("/ping")
    async def ping():
        return {"TS": stand.catalog_at, "Status": "OK"}

    @app.get("/api/v1/seller-info")
    async def seller_info():
        return SELLER

    # --- склады ------------------------------------------------------------------

    @app.get("/api/v3/warehouses")
    async def warehouses():
        return stand.warehouses()

    # --- остатки -----------------------------------------------------------------

    @app.post("/api/v3/stocks/{warehouse_id}")
    async def read_stocks(warehouse_id: int, request: Request):
        if not stand.warehouse_exists(warehouse_id):
            return _not_found(f"warehouse {warehouse_id} not found")
        body, problem = _parse(await request.body())
        if problem is not None:
            return problem
        if not isinstance(body, dict):
            return _bad_body('body must be an object with "chrtIds"')
        if "skus" in body and "chrtIds" not in body:
            return _bad_body('field "skus" is not supported for reading stocks, use "chrtIds"')
        chrt_ids = _int_list(body.get("chrtIds"))
        if chrt_ids is None:
            return _bad_body('field "chrtIds" must be an array of integers')
        if not chrt_ids:
            return _bad_body('field "chrtIds" must not be empty')
        if len(chrt_ids) > MAX_STOCKS_BATCH:
            return _bad_body(f"chrtIds limit is {MAX_STOCKS_BATCH}, got {len(chrt_ids)}")
        return {"stocks": stand.read_stocks(warehouse_id, chrt_ids)}

    @app.put("/api/v3/stocks/{warehouse_id}")
    async def write_stocks(warehouse_id: int, request: Request):
        if not stand.warehouse_exists(warehouse_id):
            return _not_found(f"warehouse {warehouse_id} not found")
        body, problem = _parse(await request.body())
        if problem is not None:
            return problem
        if not isinstance(body, dict) or not isinstance(body.get("stocks"), list):
            return _bad_body('body must be an object with "stocks" array')
        raw_items = body["stocks"]
        if not raw_items:
            return _bad_body('field "stocks" must not be empty')
        if len(raw_items) > MAX_STOCKS_BATCH:
            return _bad_body(f"stocks limit is {MAX_STOCKS_BATCH}, got {len(raw_items)}")
        items: list[tuple[int, int]] = []
        for raw in raw_items:
            if not isinstance(raw, dict):
                return _bad_body("each stock item must be an object")
            chrt_id, amount = raw.get("chrtId"), raw.get("amount")
            if isinstance(chrt_id, bool) or not isinstance(chrt_id, int):
                return _bad_body('stock item field "chrtId" must be an integer')
            if isinstance(amount, bool) or not isinstance(amount, int) or amount < 0:
                return _bad_body('stock item field "amount" must be a non-negative integer')
            items.append((chrt_id, amount))

        applied, rejected = stand.write_stocks(warehouse_id, items)
        if rejected:
            logger.warning("partial stock update: applied=%d rejected=%d", applied, len(rejected))
            return _error(
                409,
                "NotFound",
                f"{len(rejected)} of {len(items)} positions are not present on warehouse {warehouse_id}",
                rejected,
            )
        return Response(status_code=204)

    # --- задания -----------------------------------------------------------------

    @app.post("/api/v3/orders/status")
    async def orders_status(request: Request):
        body, problem = _parse(await request.body())
        if problem is not None:
            return problem
        if not isinstance(body, dict):
            return _bad_body('body must be an object with "orders"')
        ids = _int_list(body.get("orders"))
        if ids is None:
            return _bad_body('field "orders" must be an array of integers')
        return stand.statuses(ids)

    @app.get("/api/v3/orders/new")
    async def orders_new():
        return {"orders": [order.as_dict() for order in stand.orders_new()]}

    @app.get("/api/v3/orders")
    async def orders_list(request: Request):
        limit_raw = request.query_params.get("limit", "1000")
        next_raw = request.query_params.get("next", "0")
        try:
            limit = min(max(1, int(limit_raw)), MAX_STOCKS_BATCH)
            after = int(next_raw or 0)
        except ValueError:
            return _bad_body('query parameters "limit" and "next" must be integers')
        page = [order for order in stand.orders_all() if order.id > after][:limit]
        next_cursor = page[-1].id if page else 0
        return {"next": next_cursor, "orders": [order.as_dict() for order in page]}

    @app.put("/api/v3/orders/{order_id}/meta/sgtin")
    async def attach_sgtin(order_id: int, request: Request):
        order = stand.order(order_id)
        if order is None:
            return _not_found(f"order {order_id} not found")
        body, problem = _parse(await request.body())
        if problem is not None:
            return problem
        if not isinstance(body, dict) or not isinstance(body.get("sgtins"), list):
            return _bad_body('body must be an object with "sgtins" array')
        codes = body["sgtins"]
        if not codes:
            return _bad_body('field "sgtins" must not be empty')
        for code in codes:
            if not _valid_sgtin(code):
                return _bad_body(f'invalid sgtin format: {code!r}, expected a Chestny ZNAK code with GTIN')

        if settings.gtin_check:
            barcode_gtin = seeds.code_gtin("01" + order.skus[0].zfill(14)) if order.skus else None
            for code in codes:
                if seeds.code_gtin(code) != barcode_gtin:
                    return _error(
                        409,
                        "FailedToUpdateMeta",
                        "GTIN of the code does not match the order SKU",
                        {"orderId": order_id, "sku": order.skus[0] if order.skus else "", "gtin": seeds.code_gtin(code)},
                    )

        if settings.sgtin_requires_supply:
            return _error(
                409,
                "FailedToUpdateMeta",
                "Make sure the assembly order meets all the necessary requirements",
            )

        stand.attach_sgtins(order_id, codes)
        return Response(status_code=204)

    # --- поставки ----------------------------------------------------------------

    @app.post("/api/v3/supplies")
    async def create_supply(request: Request):
        raw = await request.body()
        name = ""
        try:
            parsed = json.loads(raw) if raw else None
            if isinstance(parsed, dict):
                name = str(parsed.get("name") or "")
        except (json.JSONDecodeError, UnicodeDecodeError):
            name = ""
        supply = stand.create_supply(name)
        return JSONResponse({"id": supply["id"]}, status_code=201)

    @app.get("/api/v3/supplies")
    async def supplies():
        return {"supplies": stand.supplies_list()}

    # --- content API -------------------------------------------------------------

    @app.post("/content/v2/get/cards/list")
    async def cards_list(request: Request):
        body, problem = _parse(await request.body())
        if problem is not None:
            return problem
        limit = DEFAULT_CARDS_PAGE
        after_nm_id = 0
        if isinstance(body, dict):
            settings_body = body.get("settings") or {}
            if isinstance(settings_body, dict):
                cursor = settings_body.get("cursor") or {}
                if isinstance(cursor, dict):
                    raw_limit = cursor.get("limit", DEFAULT_CARDS_PAGE)
                    if isinstance(raw_limit, bool) or not isinstance(raw_limit, int) or raw_limit <= 0:
                        return _bad_body('field "settings.cursor.limit" must be a positive integer')
                    limit = min(raw_limit, MAX_CARDS_PAGE)
                    raw_nm = cursor.get("nmID", 0)
                    if isinstance(raw_nm, bool) or not isinstance(raw_nm, int):
                        return _bad_body('field "settings.cursor.nmID" must be an integer')
                    after_nm_id = raw_nm
        page, last_nm = stand.cards_page(after_nm_id, limit)
        return {"cards": page, "cursor": {"updatedAt": stand.catalog_at, "nmID": last_nm, "total": len(page)}}

    # --- служебные ручки стенда --------------------------------------------------

    @app.get("/__mock/state")
    async def mock_state():
        payload = stand.dump()
        payload["limiters"] = {name: limiter.snapshot() for name, limiter in limiters.items()}
        return payload

    @app.post("/__mock/reset")
    async def mock_reset():
        stand.reset()
        return {"ok": True}

    @app.get("/__mock/health")
    async def mock_health():
        return {"ok": True, "cards": stand.card_count(), "orders": len(stand.orders_all())}

    @app.api_route("/api/{rest:path}", methods=["GET", "POST", "PUT", "PATCH", "DELETE"])
    async def api_fallback(rest: str):
        return _not_found(f"route /api/{rest} is not implemented on the stand")

    @app.api_route("/content/{rest:path}", methods=["GET", "POST", "PUT", "PATCH", "DELETE"])
    async def content_fallback(rest: str):
        return _not_found(f"route /content/{rest} is not implemented on the stand")

    return app
