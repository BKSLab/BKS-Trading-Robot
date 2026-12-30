# ADR-0004: Откуда backend-процесс берёт рыночные данные для REST API (T1.7)

## Статус
Принято (T1.7).

## Контекст
ADR-0003 оставил in-memory кэш (`MarketStateCache`) и broadcaster в процессе
stream worker'а; bridge в HTTP-процесс (LISTEN/NOTIFY) запланирован на T1.8.
Для REST-эндпоинтов spec §6 (`/api/v1/market/...`, `/api/v1/exchange/status`)
backend-процессу нужны данные уже в T1.7, и притворяться, что они живые,
нельзя — обязательные поля `source_time`/`received_at`/`is_stale`/`environment`
должны отражать реальность.

## Решение
- **ticker, orderbook, trades** — живые on-demand запросы к публичному REST Bybit
  через порт `BybitMarketGateway` (процессный клиент из lifespan). Это честные
  свежие данные без bridge; `source_time` — биржевое время ответа,
  `is_stale` — по порогу `MARKET_DATA_STALE_AFTER_SECONDS`.
- **candles** — история из PostgreSQL (`CandleRepository`, T1.5); догрузка
  истории backfill-командой, в API не подмешивается.
- **exchange/status** — самодиагностика backend-процесса: probe PostgreSQL,
  probe REST (latency через тикер первого символа), свежесть потока worker'а
  по последним свечам в БД (`live`/`stale`/`unknown`). Статус самого WS
  backend не знает (он в worker-процессе) — честно отражается через свечи.
- Данных нет (пустая таблица, пустой ответ биржи) — пустой payload с
  `is_stale=true` и `source_time=null`, а не имитация.

Trade-off: каждый запрос тикера/стакана/сделок — один запрос к Bybit
(публичный лимит 600 req / 5 s / IP, ADR-0002). UI агрегирует обновления по
WebSocket (T1.8) и не должен поллить эти эндпоинты с высокой частотой;
при необходимости позже добавим короткий TTL-кэш в `MarketQueryService`
(паттерн «TTL-кэш в своей же таблице БД» не нужен — данные и так свежие).

## Последствия
- Порт `BybitMarketGateway` расширен методом `recent_trades` (реализация
  уже была у `BybitRestClient`); T1.6+ consumers не затронуты.
- T1.8 при внедрении LISTEN/NOTIFY-bridge может добавить чтение тикера/
  стакана из локального кэша backend-процесса; этот ADR менять не потребуется —
  меняется только источник `MarketQueryService`, контракт ответов сохраняется.
