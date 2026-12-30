# ADR-0005: Подтверждение Spot-защиты и действие при UNPROTECTED

**Статус:** принято для безопасного контура; внешняя demo-приёмка T2.8 не завершена.
**Дата:** 2026-10-15.
**Область:** T2.8, Bybit-спека §4.2, §8, §11; уточняет ADR-0002.

## Что подтверждает документация

По официальной документации V5 повторно проверено:

- Spot Limit допускает attached `takeProfit`/`stopLoss` с Market/Limit типами.
  Ответ create подтверждает приём асинхронного запроса, а не наличие защиты.
  [Place Order](https://bybit-exchange.github.io/docs/v5/order/create-order).
- `tpslOrder` резервирует актив до триггера, `StopOrder` — после него.
  Пара отдельных Sell на весь объём не доказывает связанную TP/SL-конструкцию.
  Наличие этих фильтров не доказывает безопасный post-fill OCO после Market Buy.
  [Place Order](https://bybit-exchange.github.io/docs/v5/order/create-order).
- REST/WS возвращают `stopOrderType`, `ocoTriggerBy`, trigger/TP/SL цены,
  cumulative/leaves quantity и исходный статус. `parentOrderLinkId`
  документирован только для futures/options. Привязывать Spot children по
  этому полю, похожим ценам или времени нельзя.
  [Open & Closed Orders](https://bybit-exchange.github.io/docs/v5/order/open-order),
  [Private Order](https://bybit-exchange.github.io/docs/v5/websocket/private/order),
  [Enums](https://bybit-exchange.github.io/docs/v5/enum).
- `Untriggered` и `Triggered` имеют разную семантику. Общий внутренний
  ACKNOWLEDGED не сохраняет это различие; исходные поля сохраняются отдельно.

## Принятое поведение

1. `SpotExitManager.place_limit_entry` передаёт валидный Limit Buy с attached
   SL и необязательным TP в `TradingService → RiskManager → gateway`.
   Создание входа оставляет защиту `PENDING_CONFIRMATION`.
2. Автоматическая ассоциация Spot children до получения demo-доказательства
   отключена. Только в demo/testnet доступна явная регистрация конкретных
   exchange ids с actor и ссылкой на независимо проверенное evidence.
   Сервер дополнительно проверяет реальный native тип child, состояние
   `Untriggered`, стороны/символ, TP/SL, остаточный объём и кошелёк. Одна
   декларация без совпадающего фактического child не даёт PROTECTED.
   Evidence reference является доверенным указанием проверявшего оператора;
   этот внутренний метод нельзя публиковать как неограниченное API или
   использовать как автоматическое доказательство родительской связи.
3. Поддержано подтверждение единого `BidirectionalTpslOrder`/`OcoOrder` для
   Market TP/SL и одиночного native стопа без TP. Отдельные TP и SL Sell
   не объединяются эвристикой. Dual Limit TP/SL дополнительно требует точного
   совпадения обеих native `tpLimitPrice`/`slLimitPrice`; поля сохраняются через
   REST/WS, lifecycle и durable-журнал. Отсутствующие цены дают UNPROTECTED.
4. Частичный вход защищается только на фактически купленный net-объём,
   включая комиссию в базовом активе. Отмена оставшегося входа не обнуляет
   уже купленный объём. Replay fills дедуплицируются по execId.
5. После trigger отменяются оставшийся вход и связанные конфликтующие exits
   через scoped `TradingService.cancel_order`. Cancel ack не доказывает
   отмену: повторно читаются заявки, fills и кошелёк. Частично исполненный
   triggered exit не заменяется ещё одной продажей.
   Команда передаёт явный поддерживаемый `orderFilter` (`Order`, `tpslOrder`,
   `StopOrder`). Неизвестный фильтр child не угадывается из `stopOrderType`;
   такая отмена не отправляется, защита остаётся UNPROTECTED. Фильтр самого
   входа берётся из сохранённого запроса.
6. `ProtectionStatus` хранится отдельно от terminal-статуса входа. Потеря
   children, неполные fills/история, расхождение объёмов или ошибка API
   дают UNPROTECTED. Durable gate блокирует новые входы, включая заполненный
   Buy без записи защиты и незаверенную ассоциацию. Legacy entry с неизвестным
   окружением нельзя подтвердить как demo/testnet.
7. Дефолт emergency policy: сохранить UNPROTECTED и аудит, блокировать новые
   входы. Автоматическая liquidation отсутствует. UI/уведомления подключаются
   при реализации соответствующих задач; текущая доступная запись — журнал
   защиты и лог. Ручные команды не выдаются за автоматическую ликвидацию.

Stop-limit может остаться неисполненным при гэпе; market-stop подвержен
проскальзыванию. Подтверждённый native child означает существование защиты,
а не гарантию цены или исполнения.

## Проверки и оставшийся блокер

Локальные unit/PG-тесты проверяют неторговые сценарии и состояние сервиса.
Они не доказывают поведение биржи. Приёмочный read-only harness находится в
`backend/tests/integration/demo/test_spot_exit_demo_evidence.py` и отключён
по умолчанию. Он проверяет заранее проведённые demo-сценарии: полный и
частичный fill, TP, SL, отмена входа и отсутствие двойной продажи.

Включение: `BYBIT_SPOT_EXIT_DEMO_READS=1`, отдельные demo credentials и
`BYBIT_SPOT_EXIT_DEMO_EVIDENCE_PATH` к sanitized JSON. Manifest содержит
ключи `full_fill`, `partial_fill`, `take_profit`, `stop_loss`, `entry_cancel`,
`no_double_sell`; каждое значение содержит `symbol`, `entry_order_link_id`,
`protection_order_ids`, `evidence_reference`. У отменённого неисполненного
входа список children может быть пустым. Evidence должно независимо
доказывать ассоциацию, включая исходный attached request, снимки до/после,
фактические child ids, исполнения и конечные остатки. Секретов в нём нет.
Harness использует только `api-demo.bybit.com`, не создаёт и не отменяет ордера.

Дополнение 2026-10-16: demo-ключи получены; авторизованные REST/WS, создание и
отмена обычного PostOnly-входа, небольшой market buy/sell прошли API-приёмку.
Attached/native сценарии этим не подтверждаются. Для следующей проверки нужны
исходные attached request и raw REST/WS до/после: parentOrderLinkId для Spot
по-прежнему не документирован. Совпадение цены/времени не доказывает ассоциацию.
Отдельно требуется проверить cleanup native children: cancel API документирует
`orderFilter=Order|tpslOrder|StopOrder`; gateway и TradingService теперь
передают этот параметр, но реальное соответствие native child фильтру ещё
требует demo-доказательства.
Успешная отмена обычного входа не подтверждает отмену защитных заявок.
Остаются внешними блокерами: проверенная ассоциация native Spot child,
реальные partial/cancel/trigger гонки и допустимая единая защита после Market
Buy. Автоматический post-fill путь отсутствует до их доказательства.
**T2.8 имеет частичную локальную приёмку; live не разрешён.**
