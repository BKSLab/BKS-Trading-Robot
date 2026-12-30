"""BybitRequestSigner tests: HMAC-SHA256 vectors for REST and private WS (T2.1).

The signed strings follow the official rules (verified in ADR-0002 §3–4):
GET signs `timestamp + api_key + recv_window + queryString`, POST signs
`timestamp + api_key + recv_window + jsonBody`, WS auth signs
`GET/realtime{expires}`. The doc example secrets are redacted, so the vectors
below are computed with the same rule and lock the exact string construction.
"""

from datetime import UTC, datetime, timedelta

import pytest
from src.infrastructure.bybit.auth import (
    WS_AUTH_EXPIRES_IN_MS,
    BybitRequestSigner,
    serialize_json_body,
)

# Official docs example values (https://bybit-exchange.github.io/docs/v5/guide).
TIMESTAMP_MS = 1658384314791  # 2022-07-21T06:18:34.791Z
API_KEY = "XXXXXXXXXX"
API_SECRET = "XXXXXXXXXX"
RECV_WINDOW_MS = 5000

FIXED_NOW = datetime(2022, 7, 21, 6, 18, 34, 791000, tzinfo=UTC)
assert int(FIXED_NOW.timestamp() * 1000) == TIMESTAMP_MS


def _signer() -> BybitRequestSigner:
    return BybitRequestSigner(
        API_KEY, API_SECRET, recv_window_ms=RECV_WINDOW_MS, utc_now=lambda: FIXED_NOW
    )


def test_rest_get_signature_matches_reference_vector() -> None:
    query_string = "category=option&symbol=BTC-29JUL22-25000-C"

    headers = _signer().rest_headers(query_string=query_string)

    assert headers == {
        "X-BAPI-API-KEY": API_KEY,
        "X-BAPI-TIMESTAMP": str(TIMESTAMP_MS),
        "X-BAPI-RECV-WINDOW": "5000",
        "X-BAPI-SIGN": "c00720f96c5934ca7057ac28ae65b823f83b8b67a8fe784e7795ca0fa3c148ec",
    }


def test_rest_post_signs_the_exact_json_body() -> None:
    body = serialize_json_body({"category": "option"})

    headers = _signer().rest_headers(json_body=body)

    assert body == '{"category":"option"}'
    assert headers["X-BAPI-SIGN"] == (
        "a1166ccaca49df70810192ef26aa1d86e4ed7981a381fe89799939213ce792f5"
    )


def test_rest_headers_reject_ambiguous_payload() -> None:
    with pytest.raises(ValueError, match="not both"):
        _signer().rest_headers(query_string="a=1", json_body="{}")


def test_serialize_json_body_is_compact_and_stable() -> None:
    body = serialize_json_body({"b": 1, "a": [True, None], "s": "x y"})

    assert body == '{"b":1,"a":[true,null],"s":"x y"}'


def test_ws_auth_args_sign_get_realtime_expires() -> None:
    api_key, expires, sign = BybitRequestSigner(
        API_KEY, API_SECRET, utc_now=lambda: FIXED_NOW
    ).ws_auth_args()

    assert api_key == API_KEY
    assert expires == TIMESTAMP_MS + WS_AUTH_EXPIRES_IN_MS
    assert len(sign) == 64  # lowercase hex of HMAC-SHA256


def test_ws_auth_vector_pinned() -> None:
    fixed = datetime.fromtimestamp(1658385579423 / 1000, UTC) - timedelta(
        milliseconds=WS_AUTH_EXPIRES_IN_MS
    )

    _, expires, sign = BybitRequestSigner(
        API_KEY, API_SECRET, utc_now=lambda: fixed
    ).ws_auth_args()

    assert expires == 1658385579423
    assert sign == "f8851471d5f04498c4ef3c4d0c04e1373e44c47ea9a8f94d454cb9369524033d"
