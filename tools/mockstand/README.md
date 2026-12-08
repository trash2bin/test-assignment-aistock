# Мок учебного стенда Wildberries API

Локальная замена закрытого учебного контура (`content-api` / `marketplace-api` / `common-api`):
повторяет поведение реального стенда, чтобы гонять Go-сервис остатков офлайн и точно видеть,
что он отправляет и что остаётся «на складе». Python 3 + FastAPI, один процесс, всё состояние в памяти.

Репозиторий задания не меняется: сиды читаются только на чтение, запись идёт в `tools/mockstand`.

## Запуск одной командой

```sh
tools/mockstand/run.sh                # 127.0.0.1:8099, rps=1, sgtin-requires-supply=on, gtin-check=off
tools/mockstand/run.sh --port 18099 --rps 1000   # быстрый прогон без лимита
```

`run.sh` берёт `./.venv/bin/python` (FastAPI 0.141.1, uvicorn 0.52.4 уже стоят), иначе `python3`.
Порт по умолчанию 8099; если он занят (например, веб-интерфейсом сервиса) — задать `--port`.

## Флаги

| Флаг | По умолчанию | Что делает |
|---|---|---|
| `--rps` | `1` | запросов в секунду на токен (бакет marketplace+common) |
| `--content-rps` | `5` | запросов в секунду на content API (на стенде он щедрее) |
| `--sgtin-requires-supply` / `--no-sgtin-requires-supply` | `on` | `PUT meta/sgtin` отвечает `409 FailedToUpdateMeta`, пока задание не в поставке |
| `--gtin-check` / `--no-gtin-check` | `off` | сверять GTIN кода с баркодом задания (`409`, если не совпал) |
| `--port` | `8099` | порт |
| `--host` | `127.0.0.1` | адрес |
| `--ban-after` | `3` | сколько `429` подряд включают бан |
| `--ban-seconds` | `60` | длительность бана |
| `--seed-repo` | корень репозитория | откуда брать `data/state.json` и `data/state-888965.json` |
| `--log-file` | `tools/mockstand/requests.jsonl` | журнал запросов |
| `--state-file` | `tools/mockstand/stock-state.json` | снимок остатков после каждой записи |
| `--quiet` | выкл | не печатать строку на каждый запрос |

## Ручки

| Метод | Путь | Ответ |
|---|---|---|
| GET | `/ping` | `200 {"TS":…, "Status":"OK"}` |
| GET | `/api/v1/seller-info` | `200 {"sid","name","tin","tradeMark"}` |
| GET | `/api/v3/warehouses` | `200 [{"id":918681,"name":"Основной",…},{"id":888965,"name":"Склад Реутов",…}]` |
| POST | `/api/v3/stocks/{wh}` | `200 {"stocks":[{chrtId,amount,sku}]}` — только позиции, существующие на складе; `>1000` chrtIds или `skus` → `400 IncorrectRequestBody` |
| PUT | `/api/v3/stocks/{wh}` | `204`; `>1000` позиций → `400`; чужие chrtId → `409 {"code":"NotFound","detail":[…]}`, валидные применяются (частичный успех) |
| PUT | `/api/v3/orders/{id}/meta/sgtin` | `204`; формат не тот → `400`; заказа нет → `404`; флаг `--sgtin-requires-supply` → `409 FailedToUpdateMeta`; `--gtin-check` и чужой GTIN → `409` |
| POST | `/api/v3/orders/status` | `200 [{id,supplierStatus,wbStatus,isTransferable}]` (голый массив, как на стенде) |
| GET | `/api/v3/orders?limit=&next=` | `200 {"next":…, "orders":[…]}` |
| GET | `/api/v3/orders/new` | `200 {"orders":[…]}` — 50 заданий в статусе `new` |
| POST | `/api/v3/supplies` | `201 {"id":"WB-GI-1234567"}`; тело не валидируется (мусор тоже проходит) |
| GET | `/api/v3/supplies` | `200 {"supplies":[…]}` |
| POST | `/content/v2/get/cards/list?locale=ru` | `200 {"cards":[…],"cursor":{"updatedAt","nmID","total"}}`, курсор по `nmID`, страница по `settings.cursor.limit` |
| GET | `/__mock/state` | снимок: склады, остатки, заказы, поставки, коды, счётчики лимитера |
| POST | `/__mock/reset` | вернуть остатки и поставки к сидам |

Не реализованные на стенде маршруты (например `PATCH /api/v3/supplies/{id}/orders`) отвечают
`404 NotFound` — так же, как реальный стенд, чтобы сервис честно сообщал «маршрута нет».
Без заголовка `Authorization` любой запрос получает `401`.

## Сиды

- каталог: `data/state.json` → `catalog` (2936 размеров, 583 карточки) → `POST cards/list`;
- остатки `918681`: `data/state.json` → `items[].sent` (2885 позиций);
- остатки `888965`: `data/state-888965.json` → `items[].sent` (602 позиции);
- заказы: 95 штук (`5000003301…5000003395`), 20 `confirm` (среди них маркированные `TS-0065`, `TS-0321`,
  `TS-0072`, `TS-0040`), 50 `new` — из них 4 реальных id, снятых с настоящего стенда
  (`5000003385/386/387/391`, артикул `TS-0321`, `requiredMeta:["sgtin"]`), 25 `complete/sold`;
- поставки: пусто; коды маркировки: пусто.

Сиды читаются из репозитория на чтение; ничего в `data/` не пишется.

## Журнал

`/tmp/mockstand/requests.jsonl` — по строке на запрос: `ts`, `method`, `path`, `query`, `bucket`,
`token` (маскированный), `status`, `duration_ms`, `request_body`, `response_body`.
Тела — как JSON (не строкой), очень большие (тело `PUT` на 1000 позиций ≈ 40 КБ) пишутся полностью
до 200 КБ, дальше — валидная заглушка `{"truncated":true,"bytes":N,"preview":"…"}`.

## Лимит

1 rps на токен (`--rps`), content отдельно (`--content-rps`, по умолчанию 5), жёсткий интервал: запрос раньше слота → `429` + `X-Ratelimit-Retry`, три `429` подряд →
бан 60 с (`X-Ratelimit-Retry: 60`). Бакет `marketplace+common` общий, у `content` свой.
Ровный темп 1 rps с запасом 10% проходит без `429` — как и на реальном стенде.

## Проверка

```sh
/tmp/mockstand/check.sh                            # все ручки curl-ом, короткие факты (~25 с при --rps 1)
B=http://127.0.0.1:18099 /tmp/mockstand/check.sh    # другой порт
FAST=1 B=http://127.0.0.1:18099 /tmp/mockstand/check.sh   # без паузы, для инстанса с --rps 1000
```

Скрипт сам выдерживает 1.1 с между запросами: на инстансе с `--rps 1` быстрый прогон честно получит `429` и бан.
