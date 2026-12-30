"""LLM transport retries, budgets and metadata use only an in-memory HTTP transport."""

import json
import logging
from decimal import Decimal

import httpx
import pytest
from pydantic import BaseModel, ConfigDict
from src.clients.llm import LlmClient
from src.exceptions.llm import LlmApiRequestError, LlmBudgetExceededError


class Answer(BaseModel):
    model_config = ConfigDict(extra="forbid")
    answer: int


@pytest.fixture(autouse=True)
def capture_client_logs(caplog):
    """Capture directly because application logging deliberately disables propagation."""
    client_logger = logging.getLogger("src.clients.llm")
    client_logger.addHandler(caplog.handler)
    try:
        yield
    finally:
        client_logger.removeHandler(caplog.handler)


def envelope(content, usage=None):
    result = {"choices": [{"message": {"content": content}}]}
    if usage is not None:
        result["usage"] = usage
    return result


def make_client(http, retries=3):
    return LlmClient(
        http,
        model="default",
        url="https://provider.invalid/chat/completions",
        headers={"Authorization": "Bearer fixture-secret"},
        retries=retries,
        delay=0,
    )


async def test_original_interface_keeps_per_call_model_and_omits_temperature():
    requests = []

    def respond(request):
        requests.append(json.loads(request.content))
        return httpx.Response(200, json=envelope('{"answer":7}'))

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        client = make_client(http)
        result = await client.get_llm_response("facts", "trusted", model="per-call", schema=Answer)
    assert isinstance(result, Answer)
    assert result.answer == 7
    assert requests[0]["model"] == "per-call"
    assert "temperature" not in requests[0]
    assert requests[0]["response_format"] == {"type": "json_object"}
    assert requests[0]["messages"] == [
        {"role": "system", "content": "trusted"},
        {"role": "user", "content": "facts"},
    ]


@pytest.mark.parametrize("first_status", [429, 500, 503])
async def test_every_retry_is_reserved_before_transport(first_status):
    trace = []

    def respond(request):
        trace.append("http")
        if trace.count("http") == 1:
            return httpx.Response(first_status, text="provider-private-body")
        return httpx.Response(200, json=envelope("ok"))

    async def reserve(attempt):
        trace.append(f"reserve-{attempt}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        result = await make_client(http).get_llm_response_with_metadata(
            "facts", "trusted", before_attempt=reserve
        )
    assert result.output == "ok"
    assert result.attempts == 2
    assert trace == ["reserve-1", "http", "reserve-2", "http"]
    assert result.cost_amount is None


async def test_budget_rejection_prevents_next_http_and_is_never_retried():
    calls = []

    def respond(request):
        calls.append(request)
        return httpx.Response(503)

    async def reserve(attempt):
        if attempt == 2:
            raise LlmBudgetExceededError()

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        with pytest.raises(LlmBudgetExceededError):
            await make_client(http).get_llm_response_with_metadata(
                "facts", "trusted", before_attempt=reserve
            )
    assert len(calls) == 1


@pytest.mark.parametrize("status", [400, 401, 403, 404, 422])
async def test_permanent_http_errors_fail_once_without_provider_body(status, caplog):
    calls = []

    def respond(request):
        calls.append(request)
        return httpx.Response(status, text="provider-private-body fixture-secret")

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        with pytest.raises(LlmApiRequestError) as error:
            await make_client(http).get_llm_response("private-input", "trusted")
    assert len(calls) == 1
    assert not error.value.retryable
    assert error.value.attempts == 1
    assert f"HTTP {status}" in caplog.text
    assert "provider-private-body" not in str(error.value)
    assert "provider-private-body" not in caplog.text
    assert "fixture-secret" not in caplog.text
    assert "private-input" not in caplog.text


async def test_network_error_retries_and_never_logs_request_url(caplog):
    calls = []

    def respond(request):
        calls.append(request)
        if len(calls) == 1:
            raise httpx.ReadTimeout("private-error-detail", request=request)
        return httpx.Response(200, json=envelope("ok"))

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        assert await make_client(http).get_llm_response("private-input", "trusted") == "ok"
    assert len(calls) == 2
    assert "ReadTimeout" in caplog.text
    assert "private-error-detail" not in caplog.text
    assert "provider.invalid" not in caplog.text


@pytest.mark.parametrize(
    "first_body",
    ["not-json", "[]", '{"choices":[]}', '{"choices":[{"message":{"content":""}}]}'],
)
async def test_invalid_response_envelopes_retry(first_body):
    calls = []

    def respond(request):
        calls.append(request)
        if len(calls) == 1:
            return httpx.Response(200, text=first_body)
        return httpx.Response(200, json=envelope('{"answer":7}'))

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        result = await make_client(http).get_llm_response("facts", "trusted", schema=Answer)
    assert result == Answer(answer=7)
    assert len(calls) == 2


@pytest.mark.parametrize(
    "cost_fields",
    [
        {"cost": "0.125", "currency": "RUB"},
        {"cost": "0.125", "cost_currency": "RUB"},
        {"cost_rub": 0.125, "cost": 0.125},
        {"cost_rub": "0.125"},
    ],
)
async def test_schema_failure_retries_and_aggregates_currency_usage_without_input_logs(
    caplog, cost_fields
):
    calls = []

    def respond(request):
        calls.append(request)
        content = (
            '{"answer":7,"private-input-key":"provider-private-value"}'
            if len(calls) == 1
            else '{"answer":7}'
        )
        usage = {"prompt_tokens": 10, "completion_tokens": 5, **cost_fields}
        return httpx.Response(200, json=envelope(content, usage))

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        result = await make_client(http).get_llm_response_with_metadata(
            "facts", "trusted", schema=Answer
        )
    assert result.output == Answer(answer=7)
    assert result.attempts == 2
    assert result.tokens_input == 20
    assert result.tokens_output == 10
    assert result.cost_amount == Decimal("0.250")
    assert result.cost_currency == "RUB"
    assert result.latency_ms >= 0
    assert "LLM schema validation failed" in caplog.text
    assert "private-input-key" not in caplog.text
    assert "provider-private-value" not in caplog.text


@pytest.mark.parametrize("amount", [0, 0.04131306, "0.04131306"])
async def test_documented_polza_ruble_cost_needs_no_separate_currency(amount):
    usage = {"prompt_tokens": 25, "completion_tokens": 20, "cost_rub": amount, "cost": amount}
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json=envelope("ok", usage)))
    async with httpx.AsyncClient(transport=transport) as http:
        result = await make_client(http).get_llm_response_with_metadata("facts", "trusted")
    assert result.cost_amount == Decimal(str(amount))
    assert result.cost_currency == "RUB"
    assert result.tokens_input == 25 and result.tokens_output == 20


@pytest.mark.parametrize("currency_field", ["currency", "cost_currency"])
async def test_generic_cost_keeps_its_explicit_non_ruble_currency(currency_field):
    usage = {"cost": "0.125", currency_field: "USD"}
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json=envelope("ok", usage)))
    async with httpx.AsyncClient(transport=transport) as http:
        result = await make_client(http).get_llm_response_with_metadata("facts", "trusted")
    assert result.cost_amount == Decimal("0.125")
    assert result.cost_currency == "USD"


@pytest.mark.parametrize(
    "amount", [True, False, None, "NaN", "Infinity", "-Infinity", -1, "invalid", {}, []]
)
async def test_invalid_ruble_cost_stays_unknown_even_with_a_valid_generic_alias(amount):
    usage = {"cost_rub": amount, "cost": "0.125", "currency": "RUB"}
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json=envelope("ok", usage)))
    async with httpx.AsyncClient(transport=transport) as http:
        result = await make_client(http).get_llm_response_with_metadata("facts", "trusted")
    assert result.cost_amount is None
    assert result.cost_currency is None


@pytest.mark.parametrize(
    "first_attempt",
    ["transport", "http_503", "missing_usage", "bare_cost", "invalid_rub", "foreign_currency"],
)
async def test_later_ruble_cost_cannot_hide_unknown_or_mixed_currency_retry_cost(first_attempt):
    attempts = 0

    def respond(request):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            if first_attempt == "transport":
                raise httpx.ReadTimeout("private-upstream-timeout", request=request)
            if first_attempt == "http_503":
                return httpx.Response(503, text="private-upstream-response")
            usage = {
                "missing_usage": None,
                "bare_cost": {"cost": "0.1"},
                "invalid_rub": {"cost_rub": "NaN"},
                "foreign_currency": {"cost": "0.1", "cost_currency": "USD"},
            }[first_attempt]
            return httpx.Response(200, json=envelope('{"answer":"invalid"}', usage))
        return httpx.Response(
            200, json=envelope('{"answer":7}', {"cost_rub": "0.125", "cost": "0.125"})
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        result = await make_client(http).get_llm_response_with_metadata(
            "facts", "trusted", schema=Answer
        )
    assert result.output == Answer(answer=7)
    assert result.attempts == attempts == 2
    assert result.cost_amount is None
    assert result.cost_currency is None


@pytest.mark.parametrize(
    "usage",
    [
        None,
        {"prompt_tokens": 10, "completion_tokens": 5, "cost": "0.1"},
        {"prompt_tokens": 10, "completion_tokens": 5, "cost": "NaN", "currency": "RUB"},
        {"prompt_tokens": 10, "completion_tokens": 5, "cost": -1, "currency": "RUB"},
        {"prompt_tokens": True, "completion_tokens": "5", "cost": True, "currency": "RUB"},
    ],
)
async def test_usage_without_explicit_valid_currency_is_unknown(usage):
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json=envelope("ok", usage)))
    async with httpx.AsyncClient(transport=transport) as http:
        result = await make_client(http).get_llm_response_with_metadata("facts", "trusted")
    assert result.cost_amount is None
    assert result.cost_currency is None


async def test_exhausted_schema_failures_have_safe_error_code_and_attempt_count():
    transport = httpx.MockTransport(
        lambda request: httpx.Response(200, json=envelope('{"answer":"private-invalid-value"}'))
    )
    async with httpx.AsyncClient(transport=transport) as http:
        with pytest.raises(LlmApiRequestError) as error:
            await make_client(http, retries=2).get_llm_response("facts", "trusted", schema=Answer)
    assert error.value.code == "llm_invalid_response"
    assert error.value.attempts == 2
    assert "private-invalid-value" not in error.value.error_details
