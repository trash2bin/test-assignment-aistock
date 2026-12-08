"""Изменяемое состояние стенда: остатки по складам, задания, поставки, коды маркировки.

Состояние меняется только внутри методов под self._lock: HTTP-сервер обрабатывает запросы
параллельно, а чтение и запись остатков должны быть атомарными.
"""
from __future__ import annotations

import json
import threading
from pathlib import Path

from . import seeds


class Stand:
    def __init__(self, loaded: seeds.Seeds, state_file: Path | None = None) -> None:
        self._lock = threading.RLock()
        self._state_file = state_file
        self.catalog = loaded.catalog
        self.catalog_at = loaded.catalog_at
        self.source = loaded.source
        self._catalog_by_chrt = {item.chrt_id: item for item in self.catalog}
        self._cards = self._group_cards()
        self._seed_stocks = {wid: dict(items) for wid, items in loaded.stocks.items()}
        self.stocks = {wid: dict(items) for wid, items in loaded.stocks.items()}
        self.orders = {order.id: order for order in loaded.orders}
        self.supplies: list[dict] = []
        self.sgtins: dict[int, list[str]] = {}
        self._supply_seq = 0
        self._put_count = 0
        self._dump_state()

    def _group_cards(self) -> list[dict]:
        cards: dict[int, dict] = {}
        for item in self.catalog:
            card = cards.setdefault(item.nm_id, {"nmID": item.nm_id, "vendorCode": item.vendor_code, "sizes": []})
            card["sizes"].append(item.as_card_size())
        return [cards[nm] for nm in sorted(cards)]

    # --- каталог -----------------------------------------------------------------

    def cards_page(self, after_nm_id: int, limit: int) -> tuple[list[dict], int]:
        with self._lock:
            page = [card for card in self._cards if card["nmID"] > after_nm_id][:limit]
        last_nm = page[-1]["nmID"] if page else after_nm_id
        return page, last_nm

    def card_count(self) -> int:
        return len(self._cards)

    def barcode_of(self, chrt_id: int) -> str | None:
        item = self._catalog_by_chrt.get(chrt_id)
        return item.barcode if item else None

    # --- склады и остатки --------------------------------------------------------

    def warehouse_exists(self, warehouse_id: int) -> bool:
        return warehouse_id in self.stocks

    def warehouses(self) -> list[dict]:
        with self._lock:
            order = [wid for wid in (seeds.WAREHOUSE_MAIN, seeds.WAREHOUSE_REUTOV) if wid in self.stocks]
            order += [wid for wid in sorted(self.stocks) if wid not in order]
            return [
                {
                    "id": wid,
                    "name": seeds.WAREHOUSE_NAMES.get(wid, f"Склад {wid}"),
                    "officeId": seeds.WAREHOUSE_OFFICES.get(wid, 0),
                    "cargoType": 1,
                    "deliveryType": 1,
                    "isActive": True,
                }
                for wid in order
            ]

    def read_stocks(self, warehouse_id: int, chrt_ids: list[int]) -> list[dict]:
        with self._lock:
            stocks = self.stocks.get(warehouse_id, {})
            return [
                {"chrtId": chrt_id, "amount": stocks[chrt_id], "sku": self.barcode_of(chrt_id) or ""}
                for chrt_id in chrt_ids
                if chrt_id in stocks
            ]

    def write_stocks(self, warehouse_id: int, items: list[tuple[int, int]]) -> tuple[int, list[dict]]:
        """Применяет валидные позиции, отсутствующие на складе возвращает списком. Частичный успех."""
        applied = 0
        rejected: list[dict] = []
        with self._lock:
            stocks = self.stocks.setdefault(warehouse_id, {})
            for chrt_id, amount in items:
                if chrt_id not in stocks:
                    rejected.append({"chrtId": chrt_id, "error": "not found on warehouse"})
                    continue
                stocks[chrt_id] = amount
                applied += 1
            self._put_count += 1
            self._dump_state()
        return applied, rejected

    def reset(self) -> None:
        with self._lock:
            self.stocks = {wid: dict(items) for wid, items in self._seed_stocks.items()}
            self.supplies = []
            self.sgtins = {}
            self._put_count = 0
            self._dump_state()

    # --- задания -----------------------------------------------------------------

    def order(self, order_id: int) -> seeds.Order | None:
        with self._lock:
            return self.orders.get(order_id)

    def orders_all(self) -> list[seeds.Order]:
        with self._lock:
            return [self.orders[oid] for oid in sorted(self.orders)]

    def orders_new(self) -> list[seeds.Order]:
        with self._lock:
            return [self.orders[oid] for oid in sorted(self.orders) if self.orders[oid].supplier_status == "new"]

    def statuses(self, ids: list[int]) -> list[dict]:
        with self._lock:
            return [self.orders[oid].as_status() for oid in ids if oid in self.orders]

    def attach_sgtins(self, order_id: int, codes: list[str]) -> None:
        with self._lock:
            order = self.orders.get(order_id)
            if order is not None:
                order.sgtins = list(codes)
            self.sgtins[order_id] = list(codes)

    # --- поставки ----------------------------------------------------------------

    def create_supply(self, raw_name: str = "") -> dict:
        with self._lock:
            self._supply_seq += 1
            supply = {
                "id": f"WB-GI-{1234566 + self._supply_seq}",
                "name": raw_name or f"Поставка {self._supply_seq}",
                "createdAt": "2026-12-08T00:00:00Z",
                "closedAt": None,
                "done": False,
            }
            self.supplies.append(supply)
            return supply

    def supplies_list(self) -> list[dict]:
        with self._lock:
            return list(self.supplies)

    # --- снимок состояния --------------------------------------------------------

    def dump(self) -> dict:
        with self._lock:
            return {
                "seed_source": self.source,
                "catalog_cards": len(self._cards),
                "catalog_sizes": len(self.catalog),
                "warehouses": {
                    str(wid): {
                        "name": seeds.WAREHOUSE_NAMES.get(wid, f"Склад {wid}"),
                        "positions": len(items),
                        "total_amount": sum(items.values()),
                    }
                    for wid, items in sorted(self.stocks.items())
                },
                "stocks": {str(wid): {str(k): v for k, v in sorted(items.items())} for wid, items in sorted(self.stocks.items())},
                "orders": {
                    "total": len(self.orders),
                    "new": len(self.orders_new()),
                    "confirm": sum(1 for o in self.orders.values() if o.supplier_status == "confirm"),
                    "with_sgtin": {str(oid): codes for oid, codes in sorted(self.sgtins.items())},
                },
                "supplies": list(self.supplies),
                "puts_applied": self._put_count,
            }

    def _dump_state(self) -> None:
        if self._state_file is None:
            return
        payload = {
            "warehouses": {
                str(wid): {"name": seeds.WAREHOUSE_NAMES.get(wid, f"Склад {wid}"), "stocks": {str(k): v for k, v in sorted(items.items())}}
                for wid, items in sorted(self.stocks.items())
            },
            "supplies": self.supplies,
            "sgtins": {str(oid): codes for oid, codes in sorted(self.sgtins.items())},
        }
        try:
            self._state_file.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
        except OSError:
            pass
