# ADR-0002: Верификация Bybit API V5 (по официальной документации)

**Статус:** принято
**Дата:** 2026-10-12
**Задача:** T0.6. Источник истины — официальная документация Bybit V5 (ссылки ниже).

## Подтверждено

1. **URL окружений.** REST mainnet `https://api.bybit.com`, testnet `https://api-testnet.bybit.com`,
   **demo `https://api-demo.bybit.com`**. WS public (spot): mainnet `wss://stream.bybit.com/v5/public/spot`
   (**demo использует mainnet-адреса для публичных потоков**), testnet `wss://stream-testnet.bybit.com/v5/public/spot`.
   WS private: mainnet `wss://stream.bybit.com/v5/private`, testnet `wss://stream-testnet.bybit.com/v5/private`,
   demo `wss://stream-demo.bybit.com/v5/private` (только private; **WS Trade API для demo не поддерживается** — ордера в demo только через REST).
   Уточнение 2026-10-16: полный путь подтверждён реальной demo-авторизацией,
   подписками и reconnect; домен без `/v5/private` возвращает HTTP 404.
   Ключи demo создаются внутри demo-аккаунта и не взаимозаменяемы с mainnet/testnet.
   Источники: https://bybit-exchange.github.io/docs/v5/demo , https://bybit-exchange.github.io/docs/v5/guide , https://bybit-exchange.github.io/docs/v5/ws/connect
2. **Публичные WS.** Топики `tickers.{symbol}`, `publicTrade.{symbol}`, `orderbook.{depth}.{symbol}`, `kline.{interval}.{symbol}` валидны для spot.
   `tickers` spot — snapshot-only. `orderbook.50` spot: push 20 мс; `snapshot` → сброс, `delta` с абсолютными размерами (size=0 удаляет уровень);
   поля `u` (update id; `u=1` — перезаписать стакан), `seq` (cross sequence), `cts` (время matching engine).
   Парсить сообщения как JSON-объекты, не полагаясь на порядок ключей.
   Источник: https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook
3. **Приватные WS.** Два режима подписки: All-In-One (`order`, `execution`, `wallet`) и Categorised (`order.spot`, `execution.spot`) —
   **смешивать в одном subscribe-запросе нельзя**. `execution` содержит `execId`, `execPrice/Qty/Fee`, `marketUnit`, `seq`;
   для spot комиссии — `execFee`/`cumFeeDetail` (поле `cumExecFee` для spot deprecated).
   Auth: `{"op":"auth","args":[api_key, expires, sign]}`, sign = HMAC-SHA256(`GET/realtime{expires}`); ping каждые 20 с.
   Источники: https://bybit-exchange.github.io/docs/v5/websocket/private/order , https://bybit-exchange.github.io/docs/v5/websocket/private/execution
4. **Подпись REST.** Заголовки `X-BAPI-API-KEY`, `X-BAPI-TIMESTAMP` (мс), `X-BAPI-RECV-WINDOW` (default 5000), `X-BAPI-SIGN`.
   Строка: `timestamp + api_key + recv_window + (queryString | jsonBody)`, HMAC-SHA256 → hex.
   Правило времени: `server_time − recv_window <= timestamp < server_time + 1000`; сверка через `/v5/market/time`.
   Источник: https://bybit-exchange.github.io/docs/v5/guide
5. **Spot TP/SL.** Прикреплённые `takeProfit`/`stopLoss` при создании ордера — **только для Spot Limit на UTA**;
   `tpOrderType`/`slOrderType` = `Market`|`Limit` (для Limit обязательны `tpLimitPrice`/`slLimitPrice`).
   `orderFilter` (spot): `Order` (default), `tpslOrder` (резервирует актив до срабатывания), `StopOrder` (резерв после триггера).
   `marketUnit` (`baseCoin`/`quoteCoin`) — только market-ордера, **не поддерживается для TP/SL и conditional**;
   дефолт: market Buy — quoteCoin, market Sell — baseCoin. Лимиты spot: 500 открытых ордеров, из них ≤30 TP/SL и ≤30 conditional.
   Для market-ордеров есть `slippageToleranceType`/`slippageTolerance` (`TickSize`/`Percent`).
   Источник: https://bybit-exchange.github.io/docs/v5/order/create-order
6. **Rate limits.** HTTP: 600 req / 5 с / IP (403 → пауза ≥10 мин). WS: ≤500 соединений / 5 мин.
   По UID (per second, rolling): create/cancel/cancel-all — 10/с (spot 20/с), order realtime/history/execution list — 50/с, fee-rate — 5/с.
   Заголовки `X-Bapi-Limit*` подтверждены; `retCode=10006` — rate limit.
   Источник: https://bybit-exchange.github.io/docs/v5/rate-limit
7. **Фильтры инструментов.** Структура spot `lotSizeFilter`: `basePrecision`, `quotePrecision`, `minOrderQty`, `maxOrderQty`,
   `minOrderAmt`, `maxOrderAmt`; `priceFilter.tickSize`. Конкретные значения для BTCUSDT/ETHUSDT читать в рантайме
   из `GET /v5/market/instruments-info?category=spot` и кешировать (как и предусмотрено спекой §4.1).
   Источник: https://bybit-exchange.github.io/docs/v5/market/instrument

## Влияние на реализацию

- `EnvironmentConfig`: demo-адреса подтверждены документацией и **могут быть зашиты как дефолты** (публичные потоки demo = mainnet);
  валидация «ключи и адреса не пересекаются между окружениями» обязательна.
- Подписки приватного WS: использовать Categorised-режим (`order.spot`, `execution.spot`, `wallet`) одним набором, без смешения с All-In-One.
- `SpotExitManager` (T2.8): штатный путь — лимитный вход с прикреплёнными TP/SL (подтверждён);
  защита после Market Buy — только отдельным `tpslOrder` после исполнения, обязателен demo-интеграционный тест.
- Учитывать `slippageTolerance*` как нативный механизм ограничения проскальзывания для market-ордеров.
- Нормализация комиссий для spot — через `execFee`/`cumFeeDetail`.

## Не удалось проверить (через рантайм/интеграционные тесты)

- Конкретные `minOrderAmt`/`minOrderQty` для BTCUSDT/ETHUSDT — только из API в рантайме.
- Поведение demo-ордеров (срок хранения ~7 дней, лимиты не расширяются) — подтверждается практикой в фазе 2.
