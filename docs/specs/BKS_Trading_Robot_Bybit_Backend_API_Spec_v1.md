# BKS Trading Robot — спецификация интеграционного backend-слоя Bybit API V5

**Версия:** 1.0 (проект для реализации)  
**Дата:** 2026-10-11  
**Статус:** MVP specification  
**Область:** быстрый и надёжный обмен с Bybit V5, нормализация данных, торговые команды и оперативное состояние для будущей панели мониторинга. **Это не спецификация торговой стратегии или frontend.**

## 1. Цель и ограничения

Разработать на Python 3.12+/FastAPI интеграционный backend для личной платформы BKS Trading Robot. Платформа должна получать поток котировок, сделок, свечей и стакана с минимальной задержкой, хранить нужную историю, отправлять спотовые ордера и безопасно отслеживать их фактическое исполнение. Предусмотреть повторное использование слоя для алгоритма и UI без повторных запросов к бирже.

**MVP:** `category=spot`, символы `BTCUSDT`, `ETHUSDT`, только собственные активы (`isLeverage=0`), без маржи, деривативов, кредитного плеча и автоматического вывода средств. Три режима: `paper` (локальная симуляция без торговых ключей), `demo` (Bybit Demo Trading), `live` (реальные средства). `testnet` — отдельное окружение для интеграционных проверок, **не путать с Demo Trading**. По умолчанию запуск в `paper`; live требует отдельной явной конфигурации и ручного разрешения.

Основные свойства: асинхронность, предсказуемость, типизация, корректная обработка дубликатов/обрывов, наблюдаемость, безопасность денег. **Не обещать гарантированную прибыль или гарантированное исполнение стопа.**

## 2. Архитектура

```text
Bybit public WS ──> PublicStreamWorker ─┐
                                        ├─> MarketStateCache ──> Backend WS/SSE ──> UI
Bybit public REST ─> MarketRestClient ──┤          │
                                        │          ├─> Bar/Trade persister ──> PostgreSQL
                                        │          └─> Signal consumers (позже)
RiskManager ─> TradingService ─> OrderRepository ─> BybitOrderClient ──> Bybit REST
                                          │
Bybit private WS ─> PrivateStreamWorker ──> Order/Execution Reconciler ─> PostgreSQL
                                          │
Bybit private REST ───────────────────────┘ (bootstrap, reconnect, periodic reconciliation)
```

- **Один** долгоживущий асинхронный HTTP-клиент с пулом соединений на процесс (`httpx.AsyncClient`), а не клиент на каждый запрос.
- Два долгоживущих WS-подключения для публичных и приватных потоков (физическое число соединений определять по окружению и лимитам).
- Внутренние модели и сервисы не знают формат необработанного ответа Bybit.
- Никакие действия на бирже не выполняются из обработчика frontend WebSocket напрямую: только через TradingService, RiskManager и авторизованный API.
- Для MVP предпочтителен один FastAPI backend + отдельный процесс worker для WS/синхронизации в Docker Compose; не запускать трейдинговые фоновые циклы в каждом экземпляре API-сервера. При нескольких репликах — leader election/lock и единый владелец торгового аккаунта.
- Redis опционален для распределённого fan-out и временного кеша; PostgreSQL — источник истины для журнала собственных решений/ордеров. Не вводить RabbitMQ/Celery без фактической необходимости.

## 3. Окружения и безопасность

| Режим | Ордеры | Источник котировок | Требования |
|---|---|---|---|
| `paper` | Внутренний симулятор, никаких торговых запросов | Публичный mainnet WS/REST | По умолчанию |
| `demo` | Bybit Demo Trading | Проверить особенности и соответствующие адреса публичного и приватного потоков по документации | Отдельные API-ключи Demo |
| `testnet` | Bybit Testnet | Testnet | Отдельные API-ключи Testnet |
| `live` | Реальные ордеры Bybit | Mainnet | Явное подтверждение, лимиты, валидный KYC и разрешённый регион |

REST mainnet: `https://api.bybit.com`; testnet: `https://api-testnet.bybit.com`. Для Demo: **не конструировать URL из предположений** — взять отдельно указанные REST/WS адреса из раздела [Demo Trading](https://bybit-exchange.github.io/docs/v5/demo), закрепить в `EnvironmentConfig`, покрыть smoke-тестами. Не использовать ключи mainnet/testnet/demo взаимозаменяемо.

Для приватных REST-запросов: заголовки `X-BAPI-API-KEY`, `X-BAPI-TIMESTAMP`, `X-BAPI-RECV-WINDOW`, `X-BAPI-SIGN`; HMAC-SHA256 или совместимая со спецификацией RSA-подпись. Для GET подписывать точную query string, для POST — точно сериализованное JSON-тело. Контролировать рассинхронизацию времени через NTP и `/v5/market/time`.

- Доступ по ключу только `Read`/`Trade`; **запрет Withdraw** и, если доступно, whitelist статического исходящего IP. Секреты только в переменных окружения/хранилище секретов; ни в БД в открытом виде, ни в браузере, ни в логах.
- Административный API защищён аутентификацией; live-торговля выключена до явного ручного включения. Доступ к сайту по TLS.
- Никакого автоматического обхода региональных ограничений платформы.
- Валидация `retCode`, а не только HTTP-статуса 200; отдельные классы ошибок: `AuthError`, `RateLimited`, `ValidationError`, `TransportError`, `AmbiguousOrderState`.

## 4. REST методы Bybit: минимальный контракт

Все рыночные запросы с `category=spot` там, где метод это предусматривает. Точные поля фильтров и ограничения брать из `instruments-info` и документации на момент разработки.

### 4.1. MarketRestClient

| Операция класса | REST | Использование |
|---|---|---|
| `get_server_time()` | `GET /v5/market/time` | Проверка времени |
| `get_instruments(symbols)` | `GET /v5/market/instruments-info` | `tickSize`, минимумы, количества, статусы инструментов |
| `get_tickers(symbols)` | `GET /v5/market/tickers` | Первичное состояние/восстановление |
| `get_klines(symbol, interval, start, end, cursor?)` | `GET /v5/market/kline` | История OHLCV, пагинация по времени |
| `get_orderbook_snapshot(symbol, depth)` | `GET /v5/market/orderbook` | Стартовый снимок, отладка и восстановление |
| `get_recent_trades(symbol, limit)` | `GET /v5/market/recent-trade` | Только последние сделки, **не исторический архив** |

Для первоначальных стратегий интервал свечей `1`, `3`, `5`, `15` минут; подгружать нужные периоды пакетами, дедуплицировать по `(symbol, interval, open_time)`. Не запрашивать REST стакан на каждый тик — использовать WS.

### 4.2. BybitOrderClient

| Операция класса | REST | Примечание |
|---|---|---|
| `place_order(request)` | `POST /v5/order/create` | Buy/Sell; `Market`/`Limit`, Spot |
| `amend_order(request)` | `POST /v5/order/amend` | Только поддерживаемые изменения |
| `cancel_order(request)` | `POST /v5/order/cancel` | Отмена конкретной заявки |
| `cancel_all(symbol, filters)` | `POST /v5/order/cancel-all` | Только в рамках ограниченного символа/фильтра, с явным подтверждением |
| `get_open_orders(symbol, ...)` | `GET /v5/order/realtime` | Bootstrap/reconciliation |
| `get_order_history(symbol, ...)` | `GET /v5/order/history` | Завершённые/исторические заявки |
| `get_executions(symbol, ...)` | `GET /v5/execution/list` | Реальные fills, комиссии, цены |

**Важно:** `POST /v5/order/create` подтверждает только принятие запроса биржей. Исполнение подтверждается приватным потоком `order`/`execution` и, при необходимости, сверкой REST. Нельзя считать подтверждение REST закрытой сделкой.

#### Специфика спотовых заявок

- `category="spot"`, `isLeverage=0`, разрешённый символ.
- Для `Market Buy` Bybit по умолчанию трактует `qty` как сумму в котируемой валюте (`quoteCoin`, например USDT); для `Market Sell` не допускать неявной трактовки единиц: **всегда указывать `marketUnit` и преобразовывать размер позиции явно**. Для большинства продаж выбираем `baseCoin`.
- Денежные величины — `Decimal`, строковая сериализация в API; никаких `float` для цен/количества.
- Перед каждым новым ордером проверять статус инструмента, `priceFilter.tickSize`, `lotSizeFilter`, минимальную сумму/количество, остаток доступного актива и оценку комиссии.
- Применять направленное округление по допустимому шагу; нельзя округлением превысить доступный баланс или лимит риска.
- Для лимитных ордеров `timeInForce=GTC/IOC/FOK/PostOnly` по стратегии; для market помнить о возможном частичном исполнении/отмене остатка и ограничении проскальзывания.
- `orderLinkId` генерировать один раз на намерение; уникален, до 36 символов. Сохранять его **до сетевого вызова**, связывать с `orderId` после подтверждения.

#### Stop-loss / Take-profit на Spot — повышенный риск реализации

Для Spot API V5 поддерживает прикреплённые TP/SL к определённым заявкам и отдельные `tpslOrder` / `StopOrder`; правила резервирования актива отличаются. Не использовать `POST /v5/position/trading-stop` (это не универсальный спотовый интерфейс). Также **не переносить механически** `reduceOnly` из деривативов на Spot.

**Решение MVP:**
1. Реализовать `SpotExitManager` отдельно от generic `place_order`.
2. Поддержать и испытать штатный вариант лимитной покупки с `takeProfit`, `stopLoss`, `tpOrderType`, `slOrderType` на Demo/Testnet, включая частичные fills и отмену входа.
3. Для позиции, вход в которую исполнен отдельно (например Market Buy), проработать допустимую Spot TP/SL-конструкцию с защитой от двойной продажи/блокировки одного объёма двумя независимыми ордерами. **Не включать автоматические live-входы, пока эта связка не доказана интеграционными тестами.**
4. Подтверждать фактическое создание защитных ордеров по API/WS. Если защита не подтверждена, переходить в `UNPROTECTED` и останавливать новые входы; аварийное действие задаётся отдельной политикой (не пытаться бесконечно повторять продажи).
5. При срабатывании стопа или тейк-профита проверять заполненный объём и отменять оставшиеся конфликтующие заявки; проверять итоговые балансы.
6. Stop-limit не гарантирует исполнения при гэпе. Market-stop также подвержен проскальзыванию. Это документируется в UI.

## 5. WebSocket: основной канал realtime

### 5.1. Публичные подписки

Для каждого символа:

- `tickers.BTCUSDT`, `tickers.ETHUSDT` — свежие котировки.
- `publicTrade.BTCUSDT`, `publicTrade.ETHUSDT` — сделки рынка.
- `orderbook.50.BTCUSDT`, `orderbook.50.ETHUSDT` — 50 уровней стакана.
- `kline.1.BTCUSDT`, `kline.1.ETHUSDT` — минутные свечи (при необходимости ещё 5m/15m или агрегировать локально).

Локальный стакан: при `snapshot` заменить состояние; при `delta` применять абсолютные значения размера на уровне цены; нулевой объём удаляет уровень. Контролировать `u`, `seq`, reset/snapshot, обнаружение пропусков и `stale`-состояния согласно правилам протокола. При потере целостности **запретить использовать стакан для решений** до восстановления через свежий snapshot. Хранить bid/ask, spread, spread_bps, дисбаланс выбранной глубины, возраст данных. Не смешивать timestamp биржи и время приёма.

### 5.2. Приватные подписки

- `order` / совместимая spot-фильтрация из приватного потока — обновление статусов ордеров.
- `execution` — реальные исполнения, комиссия, количество и цена.
- `wallet` — обновления балансов (сверять с REST).

Фактические названия каналов и допустимые topic-фильтры необходимо взять из документации приватного WS для используемого окружения; поддержать формат `order.spot`/`execution.spot` там, где это прямо разрешено. Обработка событий идемпотентная, ключ fill — `execId`; порядок/повторные события не предполагаются идеальными.

### 5.3. Работа подключения

- Authentication private WS; ping/pong, watchdog `last_message_at`, reconnect с exponential backoff + jitter.
- После обрыва: пометить market-state `stale`, остановить новые автоматические входы при отсутствии необходимых данных, переподписаться, запросить REST snapshot/ордера/исполнения/баланс и только затем снять блокировку.
- Ограничить размер очереди WS events; сообщения execution/order никогда не отбрасывать без durable журнала/сверки. Для UI market snapshots можно сливать и прореживать: интерфейсу не нужен каждый микротик.
- Временные интервалы и допуски lateness — конфигурируемые и измеряемые, не хардкодить обещание конкретной задержки.

## 6. Публичный API собственной платформы (FastAPI)

Префикс `/api/v1`; CRUD торговых команд доступен только авторизованному пользователю и не минует RiskManager.

| Метод | URL | Содержание |
|---|---|---|
| GET | `/health/live` и `/health/ready` | Живой процесс / готовность по критическим зависимостям |
| GET | `/api/v1/exchange/status` | Окружение, REST/WS, задержка/возраст данных, лимиты, trading_enabled |
| GET | `/api/v1/market/instruments` | Метаданные торгуемых пар |
| GET | `/api/v1/market/{symbol}/ticker` | Нормализованный тикер |
| GET | `/api/v1/market/{symbol}/candles?interval=1&...` | Свечи из БД/кеша, история с догрузкой |
| GET | `/api/v1/market/{symbol}/orderbook?depth=50` | Текущая валидная копия стакана |
| GET | `/api/v1/market/{symbol}/trades?limit=...` | Последние публичные сделки |
| GET | `/api/v1/account/balances` | Кеш + last_sync, не секреты |
| GET | `/api/v1/orders` | Собственный журнал и биржевые статусы |
| GET | `/api/v1/orders/{id}` | Заявка + исполнения/события |
| POST | `/api/v1/orders` | Создать торговое намерение после валидации |
| POST | `/api/v1/orders/{id}/cancel` | Команда отмены; асинхронный статус |
| GET | `/api/v1/executions` | Фактические исполнения и комиссии |
| GET | `/api/v1/trades` | Логические сделки/циклы entry-exit, PnL |
| GET | `/api/v1/stream` | WebSocket к UI: агрегированные рыночные/торговые события |

Фронтенд не делает запросов к Bybit напрямую. Все ответы собственного API содержат `source_time`, `received_at`, `is_stale`, `environment` где применимо. Frontend WebSocket отправляет snapshot состояния при подключении и затем только обновления; подписки на инструменты допускаются после авторизации.

Результат POST `/orders`: `202 Accepted`, локальный `intent_id`, статус `PENDING_SUBMISSION`; **не** обещать немедленное исполнение. Использовать `Idempotency-Key` для повторов запросов со стороны UI.

## 7. Модели и интерфейсы классов

Рекомендуемая структура:

```text
app/
  api/routes/{market,orders,account,stream,health}.py
  core/{config,security,errors,clock}.py
  exchange/bybit/{rest,auth,market,orders,account,ws_public,ws_private,schemas}.py
  domain/{models,events,risk,execution,spot_exit}.py
  services/{market_state,trading,reconciliation,broadcast}.py
  repositories/{orders,executions,market_data}.py
  workers/{stream_worker,reconciliation_worker}.py
  tests/{unit,integration,simulation}/
```

Ниже — **контракты, не готовая реализация**:

```python
class BybitMarketGateway(Protocol):
    async def instruments(self, symbols: list[str]) -> list[Instrument]: ...
    async def candles(self, symbol: str, interval: str, start_ms: int, end_ms: int) -> list[Candle]: ...
    async def ticker(self, symbol: str) -> Ticker: ...
    async def orderbook_snapshot(self, symbol: str, depth: int = 50) -> OrderBook: ...

class BybitTradingGateway(Protocol):
    async def submit(self, order: SpotOrderRequest) -> SubmissionAck: ...
    async def cancel(self, order_id: str | None, order_link_id: str | None, symbol: str) -> SubmissionAck: ...
    async def open_orders(self, symbol: str) -> list[ExchangeOrder]: ...
    async def executions(self, symbol: str, since_ms: int | None = None) -> list[Fill]: ...

class BybitAccountGateway(Protocol):
    async def balances(self) -> list[AssetBalance]: ...
    async def fee_rate(self, symbol: str) -> FeeRate: ...

class SpotExitManager(Protocol):
    async def protect_entry(self, entry_id: str, stop_price: Decimal, take_profit_price: Decimal | None) -> ProtectionStatus: ...
    async def reconcile_protection(self, entry_id: str) -> ProtectionStatus: ...
```

Базовые модели Pydantic/Dataclasses: `Instrument`, `Ticker`, `Candle`, `PublicTrade`, `OrderBook`, `BookLevel`, `SpotOrderRequest`, `OrderIntent`, `ExchangeOrder`, `Fill`, `TradeCycle`, `AssetBalance`, `FeeRate`, `ProtectionStatus`, `ConnectionStatus`. Все денежные значения — `Decimal`; временные метки — UTC с миллисекундной точностью.

Не смешивать три сущности: **order intent** (намерение), **exchange order** (биржевая заявка), **fill** (исполнение). Логическая `trade_cycle` объединяет вход, выходы и затраты.

## 8. Надёжность, идемпотентность и восстановление

1. Записать намерение и `orderLinkId` в PostgreSQL **до** отправки POST в Bybit.
2. После успеха сохранить `orderId`, но не считать операцию исполненной.
3. При таймауте POST **нельзя слепо повторять ордер**: сначала проверить состояние по `orderLinkId`, истории и fills; пока статус неизвестен — `UNKNOWN_SUBMISSION`, новые входы блокируются.
4. После перезапуска сверить активные ордера, историю, fills и баланс. Все изменения жизненного цикла — через идемпотентный reconciler.
5. Частичное исполнение (`PartiallyFilled`) обрабатывать отдельно, в том числе для объёма защиты и расчёта комиссий.
6. При отмене входа проверить, нет ли уже исполненного объёма.
7. При потере private WS новые live-ордера блокировать до успешного восстановления/сверки; биржевые защитные ордера должны по возможности существовать независимо от приложения.
8. Каждая ошибка выполнения сопровождается `intent_id`, `orderLinkId`, типом запроса, безопасно отредактированным сообщением; секреты и подписи не логировать.
9. `cancel-all` — не равнозначно «закрыть все позиции»: операция отменяет заявки и может убрать защиту. Экстренная остановка разделяет действия `disable_new_entries`, `cancel_pending_entries`, `reconcile`, `manual_exit`.

## 9. Производительность и лимиты

- WebSocket вместо polling для быстро меняющихся данных.
- Кеш instrument metadata — с TTL и принудительным обновлением после reject; валидировать перед выставлением заявки.
- Rate limiter по endpoint/аккаунту/адресу и по актуальным заголовкам `X-Bapi-Limit`, `X-Bapi-Limit-Status`, `X-Bapi-Limit-Reset-Timestamp`; не считать лимиты константой навсегда.
- При rate limit/HTTP 429/ошибках 10006/429: backoff, очередь и деградация; торговые операции с неизвестным исходом не ретраить автоматически.
- Несколько UI-клиентов используют общий market cache; не создают отдельные Bybit WS подключения.
- UI broadcast: котировки/стакан 2–5 обновлений/сек на пару (регулируется), важные события заявок — сразу; полная глубина стакана — только по запросу.
- Обработка WS и запись БД разделены bounded queues, с контролем lag/backpressure; цену и исполнения нельзя блокировать синхронными SQL-вызовами.
- Для истории: PostgreSQL (с индексацией `(symbol, interval, open_time)`); сырой тик-поток хранить только при необходимости исследования. В MVP достаточно OHLCV, агрегированных метрик стакана и собственных fills; полный поток trades можно записывать ограниченное время.

## 10. Метрики и мониторинг

Prometheus/Grafana или эквивалент:

- `bybit_ws_connected{channel,environment}`;
- `bybit_ws_last_message_age_seconds{topic}`;
- `bybit_rest_request_duration_seconds{endpoint}` / failures / throttling;
- `bybit_order_submit_attempts_total{result}`;
- `bybit_order_unknown_state_total`;
- `market_orderbook_stale{symbol}`;
- `exchange_reconciliation_lag_seconds`;
- `unprotected_open_positions_total` (логические спотовые остатки, требующие защиты);
- `trading_enabled` и причина блокировки.

UI показывает режим `PAPER/DEMO/LIVE`, состояние соединений, время последнего события, активные ордера, защиту, историю fills, рассчитанный PnL и хронологию решений. Не выдавать `submitted` за `filled`.

## 11. Базовые ограничения RiskManager (для интеграционных тестов)

Значения ниже конфигурационные, не инвестиционные рекомендации: максимальный размер заявки в реальном MVP `10 USDT`, одна логическая открытая позиция, максимальный дневной реализованный убыток `1 USDT`, запрет плеча. Поскольку биржа может требовать иной минимальный объём, **при несовместимости минимального ордера с лимитом риска — отказ, а не автоматическое увеличение суммы**.

Запрещён новый ордер при: устаревшем ticker/orderbook (если требуется стратегией), потерянном private WS, непроверенном остатке, неопределённом статусе предыдущего ордера, неподтверждённой защите уже открытого входа, превышении дневного лимита, ошибке time sync, неверном окружении. Контролировать доступную валюту и уже зарезервированные средства.

## 12. План разработки и критерии приёмки

### M1 — Read-only (никаких денег)

- Подключены два символа через public WS; REST для истории свечей и информации об инструментах.
- Состояние стакана корректно восстанавливается из `snapshot/delta` и помечается stale при разрыве.
- FastAPI выдаёт историю и текущие снапшоты; UI-клиент получает обновления через собственный WS.
- В логах/метриках видны лаг и переподключения.

### M2 — Demo execution

- Приватные WS, балансы и комиссии; создание и отмена тестовых спотовых ордеров.
- Состояние меняется `PENDING_SUBMISSION -> ACKNOWLEDGED -> PARTIALLY_FILLED/FILLED/CANCELED/REJECTED` по фактическим событиям.
- Idempotency key и `orderLinkId` не дают повторно отправить заявку при сетевой неопределённости.
- Проверены stop-loss/take-profit, включая частичное исполнение и отсутствие двойной продажи; **без этого live закрыт**.

### M3 — Промышленная надёжность MVP

- Recovery после убийства worker во время POST, дисконнекта public/private WS, повторов событий, 429/таймаутов и рассинхронизации REST/WS.
- Повторное согласование с Bybit после рестарта без дублирования ордеров.
- Критический отказ блокирует новые входы и виден в UI.
- Smoke-test окружений подтверждает, что demo/testnet/live не пересекаются ключами и адресами.

### Тесты (обязательные)

- Юнит: Decimal/tickSize/qty/marketUnit, HMAC, сериализация, `retCode`, пагинация свечей, стакан snapshot/delta, event dedupe, risk limits.
- Интеграционные: Demo/Testnet только под отдельным флагом и ключами; создание/отмена, частичные fills, приватный WS.
- Fault injection: потеря ACK после фактической отправки, двойное событие, reorder событий, отключение сети, restart между записью intent и POST, превышение лимита, неподтверждённый защитный ордер.
- Никакие тесты по умолчанию не используют live-ключи и не создают реальные ордера.

## 13. Вне объёма первой версии

LLM-аналитика, новости, разработка стратегий, оптимизация портфеля, деривативы, хэджирование, несколько бирж, мультиаккаунты, платёжные функции, автоматическая переброска активов и вывод криптовалют. Будущие потребители используют типизированный интерфейс, а не напрямую REST Bybit.

## 14. Открытые решения до реального запуска

1. Подтвердить доступность Bybit/KYC/API для фактической юрисдикции аккаунта и хостинга.
2. Уточнить Spot TP/SL семантику именно для **Market Buy** и отдельных выходов на выбранном типе Unified Trading Account; проверить, какие условные заявки резервируют актив, как отменяется «соседняя» заявка и как учитывать частичные исполнения.
3. Выбрать policy emergency liquidation: ручное подтверждение или автоматический market exit в строго оговорённых ситуациях. По умолчанию — блокировка новых входов и уведомление.
4. Оценить реальное минимальное количество/сумму BTCUSDT и ETHUSDT, комиссии и округление на аккаунте с балансом ~50 USDT.
5. Ввести ограничения на длительность/объём локального хранения тиков и стаканов.

## 15. Официальная документация

- API V5 overview: https://bybit-exchange.github.io/docs/v5/intro
- Integration/auth: https://bybit-exchange.github.io/docs/v5/guide
- Place order (Spot + TP/SL): https://bybit-exchange.github.io/docs/v5/order/create-order
- Instruments info: https://bybit-exchange.github.io/docs/v5/market/instrument
- WS orderbook: https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook
- WS private order: https://bybit-exchange.github.io/docs/v5/websocket/private/order
- WS private execution: https://bybit-exchange.github.io/docs/v5/websocket/private/execution
- Rate limits: https://bybit-exchange.github.io/docs/v5/rate-limit
- Demo Trading: https://bybit-exchange.github.io/docs/v5/demo

**Правило для исполнителя:** сверить структуру ответов, правила Spot TP/SL, WS endpoints и rate limits с актуальными страницами непосредственно при реализации. При расхождении с данной спецификацией источник истины — официальная документация и проверенные интеграционные тесты, а не догадка разработчика.
