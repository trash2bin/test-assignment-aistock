"""Точка входа мок-стенда: собирает состояние из сидов и поднимает uvicorn."""
from __future__ import annotations

import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import uvicorn

from stand import seeds
from stand.reqlog import RequestJournal
from stand.routes import create_app
from stand.settings import Settings, parse_args
from stand.store import Stand


def build_logger(quiet: bool) -> logging.Logger:
    logger = logging.getLogger("mockstand")
    logger.handlers.clear()
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s", "%H:%M:%S"))
    logger.addHandler(handler)
    logger.setLevel(logging.WARNING if quiet else logging.INFO)
    logger.propagate = False
    return logger


def build_app(settings: Settings) -> object:
    loaded = seeds.load(settings.seed_repo, settings.seed_dir)
    stand = Stand(loaded, settings.state_file)
    journal = RequestJournal(settings.log_file)
    logger = build_logger(settings.quiet)
    logger.info(
        "seeds=%s cards=%d sizes=%d orders=%d stocks=%s",
        loaded.source,
        stand.card_count(),
        len(stand.catalog),
        len(loaded.orders),
        {wid: len(items) for wid, items in loaded.stocks.items()},
    )
    return create_app(settings, stand, journal, logger)


def main(argv: list[str] | None = None) -> None:
    settings = parse_args(argv)
    app = build_app(settings)
    print(
        f"mock stand on http://{settings.host}:{settings.port} | rps={settings.rps} (content {settings.content_rps}) | "
        f"sgtin_requires_supply={settings.sgtin_requires_supply} | gtin_check={settings.gtin_check} | "
        f"log={settings.log_file}",
        flush=True,
    )
    uvicorn.run(app, host=settings.host, port=settings.port, log_level="warning", access_log=False)


if __name__ == "__main__":
    main()
