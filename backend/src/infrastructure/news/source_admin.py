"""Source admin policy reuses the production DNS and installed-parser guards."""

import json
import re
from urllib.parse import urlsplit

from src.domain.context import ContextSource
from src.exceptions import DomainValidationError
from src.exceptions.context import NewsFetchError
from src.infrastructure.news.network import URLPolicy
from src.infrastructure.news.source_registry import SourceAdapterRegistry
from src.infrastructure.news.sources import source_catalog


class SourceAdminPolicy:
    """No arbitrary headers, query tokens, embedded credentials or secret lookups."""

    def __init__(
        self, urls: URLPolicy, registry: SourceAdapterRegistry, *, max_config_bytes: int
    ) -> None:
        self._urls, self._registry, self._max_config_bytes = urls, registry, max_config_bytes
        self._catalog_urls = {
            source.parser_config["adapter"]: source.url
            for source in source_catalog(include_optional=True)
        }

    async def validate(self, source: ContextSource) -> None:
        """Reject unsafe config before any DB write, then validate all public DNS answers."""
        if source.credential_ref not in (None, "COINGECKO_DEMO_API_KEY"):
            raise DomainValidationError("Unknown credential reference.")
        try:
            self._registry.validate_config(source)
            if (
                len(json.dumps(source.parser_config, ensure_ascii=True).encode())
                > self._max_config_bytes
            ):
                raise DomainValidationError("Parser configuration exceeds the configured budget.")
            selector = source.parser_config.get("adapter")
            parts = urlsplit(source.url)
            if parts.query and self._catalog_urls.get(selector) != source.url:
                raise DomainValidationError("Only installed public query presets are approved.")
            for key, value in source.parser_config.items():
                if key == "adapter":
                    continue
                values = value if key == "items_path" and isinstance(value, list) else [value]
                if any(
                    not isinstance(part, str)
                    or not re.fullmatch(
                        r"[A-Za-z_][A-Za-z0-9_]{0,63}",
                        part,
                    )
                    for part in values
                ):
                    raise DomainValidationError("Invalid bounded parser field path.")
            await self._urls.validate(source.url)
        except (NewsFetchError, ValueError, TypeError) as error:
            raise DomainValidationError(
                "Source URL or parser configuration is not approved."
            ) from error
