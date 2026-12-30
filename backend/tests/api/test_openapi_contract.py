"""OpenAPI snapshot test (T1.7): схема генерируется и совпадает с DTO.

Проверяет контрактные свойства спеки §6: пути существуют, operation_id
заполнены, обязательные метаданные (`source_time`, `received_at`, `is_stale`,
`environment`) присутствуют в схемах ответов рыночных эндпоинтов, envelope
полей в схемах ответов совпадает с transport-DTO (`src/schemas/`).
"""

from typing import Any

from httpx import ASGITransport, AsyncClient
from src.main import app
from src.schemas.common import MarketDataEnvelope

EXPECTED_PATHS = {
    "/api/v1/exchange/status",
    "/api/v1/market/instruments",
    "/api/v1/market/{symbol}/ticker",
    "/api/v1/market/{symbol}/candles",
    "/api/v1/market/{symbol}/orderbook",
    "/api/v1/market/{symbol}/trades",
}

ENVELOPE_FIELDS = set(MarketDataEnvelope.model_fields)


async def _openapi() -> dict:
    # Contract generation is local; the running server exposes no schema endpoint.
    return app.openapi()


async def test_documentation_routes_are_disabled() -> None:
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        for path in ("/docs", "/docs/", "/redoc", "/openapi.json"):
            assert (await client.get(path)).status_code == 404


async def test_openapi_generates_with_expected_paths() -> None:
    spec = await _openapi()

    assert set(spec["paths"]) >= EXPECTED_PATHS
    for path in EXPECTED_PATHS:
        operation = spec["paths"][path]["get"]
        assert operation["operationId"], f"empty operationId on {path}"
        assert operation["summary"], f"empty summary on {path}"
        assert "responses" in operation and "200" in operation["responses"]


async def test_openapi_market_responses_contain_envelope_fields() -> None:
    """DTO ответов несут обязательные метаданные spec §6 (source_time и др.)."""
    spec = await _openapi()

    for path in EXPECTED_PATHS - {"/api/v1/market/instruments"}:
        response = spec["paths"][path]["get"]["responses"]["200"]
        schema = response["content"]["application/json"]["schema"]
        resolved = _resolve(spec, schema)
        properties = set(resolved.get("properties", {}))
        assert properties >= ENVELOPE_FIELDS, (
            f"{path}: нет полей метаданных {ENVELOPE_FIELDS - properties}"
        )


async def test_openapi_response_schemas_match_committed_dtos() -> None:
    """Схемы 200-ответов в OpenAPI совпадают с transport-DTO из src/schemas/."""
    from src.schemas.market import (
        CandlesResponse,
        ExchangeStatusResponse,
        OrderBookResponse,
        TickerResponse,
        TradesResponse,
    )

    spec = await _openapi()
    expected = {
        "/api/v1/exchange/status": ExchangeStatusResponse,
        "/api/v1/market/{symbol}/ticker": TickerResponse,
        "/api/v1/market/{symbol}/candles": CandlesResponse,
        "/api/v1/market/{symbol}/orderbook": OrderBookResponse,
        "/api/v1/market/{symbol}/trades": TradesResponse,
    }
    for path, dto in expected.items():
        response = spec["paths"][path]["get"]["responses"]["200"]
        emitted = _resolve(spec, response["content"]["application/json"]["schema"])
        committed = _strip_defaults(dto.model_json_schema(mode="serialization"))
        # Вложенные модели OpenAPI выносит в components ($ref), поэтому
        # сверяем контрактную форму верхнего уровня: поля и обязательность.
        assert set(emitted["properties"]) == set(committed["properties"]), (
            f"OpenAPI properties for {path} != DTO {dto.__name__}"
        )
        assert emitted.get("required") == committed.get("required"), (
            f"OpenAPI required for {path} != DTO {dto.__name__}"
        )


def _strip_defaults(node: Any) -> Any:
    """FastAPI не переносит default в response-схемы — убрать для сравнения."""
    if isinstance(node, dict):
        return {key: _strip_defaults(value) for key, value in node.items() if key != "default"}
    if isinstance(node, list):
        return [_strip_defaults(item) for item in node]
    return node


def _resolve(spec: dict, schema: dict) -> dict[str, Any]:
    """Разыменовать $ref в компонентах схемы (один уровень — достаточно)."""
    ref = schema.get("$ref")
    if ref is None:
        return schema
    name = ref.removeprefix("#/components/schemas/")
    return spec["components"]["schemas"][name]
