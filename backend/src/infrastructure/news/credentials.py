"""Explicit secret references and an origin-bound CoinGecko header."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Protocol

import httpx
from pydantic import SecretStr

from src.infrastructure.news.errors import NewsFetchError


class CredentialProvider(Protocol):
    """Resolve only references explicitly configured by the process owner."""

    def resolve(self, reference: str) -> SecretStr | None: ...


class MappingCredentialProvider:
    """No environment, file or URL lookup based on an untrusted DB value."""

    def __init__(self, credentials: Mapping[str, SecretStr]) -> None:
        self._credentials = MappingProxyType(dict(credentials))

    def resolve(self, reference: str) -> SecretStr | None:
        return self._credentials.get(reference)


@dataclass(frozen=True)
class OriginCredential:
    """The only supported credential transport; never represented with its value."""

    secret: SecretStr = field(repr=False)

    @staticmethod
    def check_origin(url: httpx.URL) -> None:
        if (
            url.scheme != "https"
            or url.raw_host != b"api.coingecko.com"
            or url.port not in (None, 443)
            or url.userinfo
        ):
            raise NewsFetchError("credential_origin_not_approved")

    def headers(self, url: httpx.URL) -> dict[str, str]:
        self.check_origin(url)
        value = self.secret.get_secret_value()
        if not value or any(ord(char) < 33 or ord(char) > 126 for char in value):
            raise NewsFetchError("invalid_credential")
        if any(
            key.lower() in {"api_key", "apikey", "x_cg_demo_api_key", "x_cg_pro_api_key"}
            or value in query_value
            for key, query_value in url.params.multi_items()
        ):
            raise NewsFetchError("credential_in_url_forbidden")
        return {"x-cg-demo-api-key": value}
