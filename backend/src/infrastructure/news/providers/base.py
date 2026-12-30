"""Shared bounded JSON transport, public identities and timestamp mechanics."""

import asyncio
import ipaddress
import json
import re
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from urllib.parse import urlsplit

from src.domain.context import ContextSource
from src.domain.context.fetch import FetchBatch, FetchedDocument
from src.domain.context.normalization import canonical_url
from src.infrastructure.news.adapters import JSONAPIAdapter
from src.infrastructure.news.credentials import OriginCredential
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.publishers.base import article_url


def public_article_url(value: str | None) -> str:
    """Canonical external evidence identity; this function never downloads a URL."""
    try:
        parts = urlsplit(value or "")
        host = (parts.hostname or "").lower().rstrip(".")
        if (
            parts.scheme not in {"https", "http"}
            or not host
            or "." not in host
            or host.endswith((".localhost", ".local", ".internal", ".invalid"))
            or parts.username is not None
            or parts.password is not None
            or parts.port not in (None, 80, 443)
        ):
            raise ValueError("Invalid evidence URL")
        try:
            address = ipaddress.ip_address(host)
        except ValueError:
            pass
        else:
            if not address.is_global:
                raise ValueError("Non-public evidence address")
        if any(ord(char) < 33 for char in value or ""):
            raise ValueError("Invalid URL characters")
        return canonical_url(value or "")
    except (ValueError, UnicodeError) as error:
        raise NewsFetchError("invalid_provider_url") from error


def epoch_timestamp(value: object) -> str:
    """Parse explicit Unix seconds or milliseconds without inventing a timezone."""
    try:
        if isinstance(value, bool) or not isinstance(value, str | int | Decimal):
            raise ValueError("Invalid epoch")
        if not re.fullmatch(r"\d+(?:\.\d+)?", str(value)):
            raise ValueError("Invalid epoch")
        epoch = Decimal(str(value))
        if epoch >= Decimal("100000000000"):
            epoch /= 1000
        seconds = int(epoch)
        return (
            datetime.fromtimestamp(seconds, UTC)
            .replace(microsecond=int((epoch - seconds) * 1_000_000))
            .isoformat()
        )
    except (ValueError, TypeError, OverflowError, OSError, InvalidOperation) as error:
        raise NewsFetchError("invalid_provider_timestamp") from error


def decode_json(document: FetchedDocument) -> Any:
    def invalid_constant(value: str) -> None:
        raise ValueError("Non-finite JSON")

    try:
        return json.loads(document.body, parse_float=Decimal, parse_constant=invalid_constant)
    except (ValueError, UnicodeError, RecursionError) as error:
        raise NewsFetchError("invalid_json") from error


class SourceJSONAdapter(JSONAPIAdapter):
    """Pinned transport and JSON decoding; subclasses validate each provider schema."""

    selector: str
    allowed_hosts: frozenset[str]

    def credential(self, source: ContextSource) -> OriginCredential | None:
        if source.credential_ref is not None:
            raise NewsFetchError("credential_transport_not_approved")
        return None

    async def fetch(self, source: ContextSource, since: datetime | None = None) -> FetchBatch:
        if source.kind != self.kind:
            raise NewsFetchError("adapter_kind_mismatch")
        credential = self.credential(source)
        article_url(source.url, self.allowed_hosts)
        document = await self._fetcher.fetch(
            source, accept=self.accept, allowed_hosts=self.allowed_hosts, credential=credential
        )
        article_url(document.url, self.allowed_hosts)
        if document.status_code in (204, 304):
            return FetchBatch(document)
        return await asyncio.to_thread(self._parse, document, source)

    def _parse(self, document: FetchedDocument, source: ContextSource) -> FetchBatch:
        article_url(document.url, self.allowed_hosts)
        return self.parse_payload(decode_json(document), document, source)

    def parse_payload(
        self, payload: Any, document: FetchedDocument, source: ContextSource
    ) -> FetchBatch:
        raise NotImplementedError
