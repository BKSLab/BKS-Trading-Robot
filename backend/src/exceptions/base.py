"""Domain exception hierarchy, transport-agnostic (no FastAPI imports).

Every exception carries `status_code` and a client-safe `detail`; the API layer
maps them to HTTP responses in `main.py`. Internal causes stay in logs only.
"""


class AppError(Exception):
    """Base application error with an HTTP-facing status code and detail."""

    status_code: int = 500

    def __init__(self, detail: str | None = None):
        self._detail = detail
        super().__init__(detail or self.detail)

    @property
    def detail(self) -> str:
        """Client-safe message; the internal cause is never exposed."""
        return self._detail or "Internal server error."


class ConfigurationError(AppError):
    """Invalid or incomplete application configuration; startup must fail."""

    status_code = 500


class DomainError(AppError):
    """Base for business-rule violations in the domain layer."""

    status_code = 400


class NotFoundError(DomainError):
    """Requested entity does not exist."""

    status_code = 404


class DomainValidationError(DomainError):
    """Input violates a domain invariant."""

    status_code = 422


class EntriesPausedError(DomainValidationError):
    """A durable entry pause blocked preparation of a new BUY."""

    reason = "ENTRIES_PAUSED"


class InvalidOrderTransitionError(DomainError):
    """Недопустимый переход конечного автомата ордера.

    Raised when an order lifecycle event targets a status that is not
    reachable from the current one (see `domain/trading/order_state.py`).
    """

    status_code = 409


class RiskCheckRejected(DomainError):
    """Риск-менеджер отклонил торговую команду (fail-closed, спека §11).

    `reason` — машиночитаемый код проверки (спека §11); каждый отказ
    дополнительно фиксируется в `risk_events` на уровне TradingService.
    Отказ наступает ДО любого сетевого вызова к бирже.
    """

    status_code = 403

    def __init__(self, reason: str, detail: str | None = None):
        self.reason = reason
        super().__init__(detail)


class InfrastructureError(AppError):
    """Base for failures in external adapters (exchange, storage, network)."""

    status_code = 502


class RepositoryError(InfrastructureError):
    """Ошибка доступа к хранилищу; сессия уже откачена."""

    status_code = 500


class DuplicateOrderIntentError(RepositoryError):
    """Намерение с таким orderLinkId уже записано; повторная вставка отклонена."""

    status_code = 409


class SubmissionOutcomeUnknownError(DomainError):
    """Исход отправки ордера неизвестен (таймаут/потеря ответа POST, спека §8.3).

    Intent уже переведён в UNKNOWN_SUBMISSION и записан в журнале: повтор
    place_order с тем же Idempotency-Key вернёт его без сети, а новые входы
    заблокированы (has_unknown_submission_intents) до сверки reconciler'ом
    (T2.7), которая по `orderLinkId`/истории/fills разрешит итоговый статус.
    """

    status_code = 503


class BackfillError(InfrastructureError):
    """Историческая загрузка не выполнена (все источники отказали)."""

    status_code = 502
