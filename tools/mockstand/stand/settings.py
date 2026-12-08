"""Настройки мок-стенда: разбор флагов командной строки и безопасные значения по умолчанию."""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
DEFAULT_SEED_REPO = HERE.parent.parent  # корень репозитория: tools/mockstand -> repo


@dataclass
class Settings:
    host: str = "127.0.0.1"
    port: int = 8099
    rps: float = 1.0
    content_rps: float = 5.0
    ban_after: int = 3
    ban_seconds: float = 60.0
    sgtin_requires_supply: bool = True
    gtin_check: bool = False
    seed_repo: Path = DEFAULT_SEED_REPO
    seed_dir: Path = HERE / "seeds"
    log_file: Path = HERE / "requests.jsonl"
    state_file: Path = HERE / "stock-state.json"
    quiet: bool = False
    extra: dict = field(default_factory=dict)


def parse_args(argv: list[str] | None = None) -> Settings:
    parser = argparse.ArgumentParser(description="Локальный мок учебного стенда Wildberries API")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8099)
    parser.add_argument("--rps", type=float, default=1.0, help="запросов в секунду на токен (marketplace+common общий бакет)")
    parser.add_argument("--content-rps", type=float, default=5.0, help="запросов в секунду на content API (у стенда он щедрее)")
    parser.add_argument("--ban-after", type=int, default=3, help="сколько 429 подряд приводят к бану")
    parser.add_argument("--ban-seconds", type=float, default=60.0, help="длительность бана после серии 429")
    parser.add_argument(
        "--sgtin-requires-supply",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="PUT meta/sgtin отвечает 409 FailedToUpdateMeta, пока задание не в поставке",
    )
    parser.add_argument(
        "--gtin-check",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="проверять, что GTIN кода совпадает с баркодом задания",
    )
    parser.add_argument("--seed-repo", type=Path, default=DEFAULT_SEED_REPO, help="каталог репозитория с data/state.json")
    parser.add_argument("--seed-dir", type=Path, default=HERE / "seeds", help="резервные копии сидов")
    parser.add_argument("--log-file", type=Path, default=HERE / "requests.jsonl")
    parser.add_argument("--state-file", type=Path, default=HERE / "stock-state.json")
    parser.add_argument("--quiet", action="store_true", help="не печатать строку на каждый запрос")
    args = parser.parse_args(argv)

    if args.rps <= 0 or args.content_rps <= 0:
        parser.error("--rps and --content-rps must be > 0")
    return Settings(
        host=args.host,
        port=args.port,
        rps=args.rps,
        content_rps=args.content_rps,
        ban_after=max(1, args.ban_after),
        ban_seconds=max(0.0, args.ban_seconds),
        sgtin_requires_supply=args.sgtin_requires_supply,
        gtin_check=args.gtin_check,
        seed_repo=args.seed_repo,
        seed_dir=args.seed_dir,
        log_file=args.log_file,
        state_file=args.state_file,
        quiet=args.quiet,
    )
