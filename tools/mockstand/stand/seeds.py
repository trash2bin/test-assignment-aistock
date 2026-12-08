"""Сиды стенда: каталог, остатки двух складов и 95 сборочных заданий.

Всё берётся из репозитория задания (data/state.json, data/state-888965.json, /tmp/orders-watch.log);
если репозитория нет — из локальных копий в seeds/. Генерация детерминированная: один и тот же
набор складов, заданий и остатков на каждом старте.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

WAREHOUSE_MAIN = 918681
WAREHOUSE_REUTOV = 888965
WAREHOUSE_NAMES = {WAREHOUSE_MAIN: "Основной", WAREHOUSE_REUTOV: "Склад Реутов"}
WAREHOUSE_OFFICES = {WAREHOUSE_MAIN: 50000001, WAREHOUSE_REUTOV: 50000002}

ORDER_ID_BASE = 5000003301
ORDERS_TOTAL = 95
ORDERS_CONFIRM = 20
ORDERS_NEW = 50

# задания из разведки стенда (/tmp/orders-watch.log): четыре новых, артикул TS-0321, все маркированные.
# У трёх из них баркод есть в кодах Честного знака — по ним и шли отказы 409 FailedToUpdateMeta.
LOG_ORDERS = [
    (5000003385, "TS-0321", "2028589391133"),
    (5000003386, "TS-0321", "2025444026025"),
    (5000003387, "TS-0321", "2072459579862"),
    (5000003391, "TS-0321", "2030011558212"),
]

# маркированные задания: под них в репозитории есть коды Честного знака
MARKED_ORDERS = [
    ("TS-0065", "2089013619759"),
    ("TS-0321", "2030011558212"),
    ("TS-0072", "2079038744123"),
    ("TS-0040", "2049989868681"),
]

SEED_FILES = {
    "state": ("data/state.json", "state.json"),
    "state_reutov": ("data/state-888965.json", "state-888965.json"),
}


@dataclass
class CatalogItem:
    chrt_id: int
    nm_id: int
    vendor_code: str
    barcode: str
    tech_size: str

    def as_card_size(self) -> dict:
        return {"chrtID": self.chrt_id, "techSize": self.tech_size, "skus": [self.barcode]}


@dataclass
class Order:
    id: int
    article: str
    skus: list[str]
    chrt_id: int
    nm_id: int
    warehouse_id: int
    required_meta: list[str]
    created_at: str
    supplier_status: str
    wb_status: str
    price: int = 100000
    sgtins: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return {
            "id": self.id,
            "rid": f"rid-{self.id}",
            "createdAt": self.created_at,
            "warehouseId": self.warehouse_id,
            "nmId": self.nm_id,
            "chrtId": self.chrt_id,
            "article": self.article,
            "skus": list(self.skus),
            "requiredMeta": list(self.required_meta),
            "price": self.price,
            "convertedPrice": self.price,
            "currencyCode": "643",
            "cargoType": 1,
            "offices": ["Калуга"],
        }

    def as_status(self) -> dict:
        return {
            "id": self.id,
            "supplierStatus": self.supplier_status,
            "wbStatus": self.wb_status,
            "isTransferable": self.supplier_status == "confirm",
        }


@dataclass
class Seeds:
    catalog: list[CatalogItem]
    stocks: dict[int, dict[int, int]]
    orders: list[Order]
    catalog_at: str
    source: str


def _read_json(seed_repo: Path, seed_dir: Path, key: str) -> dict:
    rel, fallback = SEED_FILES[key]
    for path in (seed_repo / rel, seed_dir / fallback):
        try:
            if path.is_file():
                with path.open("rb") as fh:
                    return json.load(fh)
        except (OSError, json.JSONDecodeError):
            continue
    return {}


def _sent_amounts(state: dict) -> dict[int, int]:
    items = state.get("items") or {}
    if not isinstance(items, dict):
        return {}
    out: dict[int, int] = {}
    for key, item in items.items():
        if not isinstance(item, dict):
            continue
        try:
            chrt_id = int(item.get("chrtId", key))
        except (TypeError, ValueError):
            continue
        amount = item.get("sent")
        if not isinstance(amount, int):
            amount = 0
        out[chrt_id] = max(0, amount)
    return out


def _catalog(state: dict) -> list[CatalogItem]:
    out: list[CatalogItem] = []
    for raw in state.get("catalog") or []:
        if not isinstance(raw, dict):
            continue
        try:
            out.append(
                CatalogItem(
                    chrt_id=int(raw["chrtId"]),
                    nm_id=int(raw["nmId"]),
                    vendor_code=str(raw.get("vendorCode") or ""),
                    barcode=str(raw.get("barcode") or ""),
                    tech_size=str(raw.get("techSize") or ""),
                )
            )
        except (KeyError, TypeError, ValueError):
            continue
    out.sort(key=lambda item: item.chrt_id)
    return out


def _order_ids() -> list[int]:
    return [ORDER_ID_BASE + i for i in range(ORDERS_TOTAL)]


def _build_orders(catalog: list[CatalogItem]) -> list[Order]:
    by_barcode = {item.barcode: item for item in catalog}
    fallback = catalog[0] if catalog else CatalogItem(1, 1, "TS-0000", "2000000000000", "M")

    log_ids = {oid for oid, _, _ in LOG_ORDERS}
    free = [oid for oid in _order_ids() if oid not in log_ids]
    confirm_ids = free[:ORDERS_CONFIRM]
    new_ids = list(log_ids) + free[ORDERS_CONFIRM : ORDERS_CONFIRM + ORDERS_NEW - len(log_ids)]
    other_ids = free[ORDERS_CONFIRM + ORDERS_NEW - len(log_ids) :]

    base_time = datetime(2026, 12, 7, 9, 0, tzinfo=timezone.utc)
    orders: list[Order] = []

    def make(oid: int, item: CatalogItem, supplier: str, wb: str, marked: bool, idx: int) -> Order:
        return Order(
            id=oid,
            article=item.vendor_code,
            skus=[item.barcode],
            chrt_id=item.chrt_id,
            nm_id=item.nm_id,
            warehouse_id=WAREHOUSE_MAIN,
            required_meta=["sgtin"] if marked else [],
            created_at=(base_time + timedelta(minutes=idx)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            supplier_status=supplier,
            wb_status=wb,
        )

    # маркированные задания в статусе confirm: под них есть коды Честного знака
    for idx, (article, barcode) in enumerate(MARKED_ORDERS):
        item = by_barcode.get(barcode) or fallback
        orders.append(make(confirm_ids[idx], item, "confirm", "waiting", True, idx))

    for idx, oid in enumerate(confirm_ids[len(MARKED_ORDERS) :], start=len(MARKED_ORDERS)):
        item = catalog[(idx * 17 + 3) % len(catalog)] if catalog else fallback
        orders.append(make(oid, item, "confirm", "waiting", False, idx))

    log_map = {oid: (article, sku) for oid, article, sku in LOG_ORDERS}
    for idx, oid in enumerate(new_ids, start=len(confirm_ids)):
        marked = oid in log_map
        if oid in log_map:
            article, sku = log_map[oid]
            item = by_barcode.get(sku) or fallback
            item = CatalogItem(item.chrt_id, item.nm_id, article, item.barcode, item.tech_size)
        else:
            item = catalog[(idx * 29 + 7) % len(catalog)] if catalog else fallback
        orders.append(make(oid, item, "new", "waiting", marked, idx))

    for idx, oid in enumerate(other_ids, start=len(confirm_ids) + len(new_ids)):
        item = catalog[(idx * 31 + 11) % len(catalog)] if catalog else fallback
        orders.append(make(oid, item, "complete", "sold", False, idx))

    orders.sort(key=lambda order: order.id)
    return orders


def load(seed_repo: Path, seed_dir: Path) -> Seeds:
    state = _read_json(seed_repo, seed_dir, "state")
    state_reutov = _read_json(seed_repo, seed_dir, "state_reutov")
    catalog = _catalog(state)
    orders = _build_orders(catalog)
    catalog_at = str(state.get("catalogAt") or "2026-12-07T21:00:00Z")
    source = "repo" if (seed_repo / "data" / "state.json").is_file() else "bundled"
    return Seeds(
        catalog=catalog,
        stocks={WAREHOUSE_MAIN: _sent_amounts(state), WAREHOUSE_REUTOV: _sent_amounts(state_reutov)},
        orders=orders,
        catalog_at=catalog_at,
        source=source,
    )


GTIN_RE = re.compile(r"^\d{14}$")


def code_gtin(raw: str) -> str | None:
    """GTIN из кода Честного знака: первые 16 символов, где 01 — идентификатор поля GTIN."""
    if not isinstance(raw, str) or len(raw) < 16 or not raw.startswith("01"):
        return None
    gtin = raw[2:16]
    return gtin if GTIN_RE.match(gtin) else None
