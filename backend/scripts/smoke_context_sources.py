"""Explicit, bounded read-only catalog smoke; never opens a database session.

    python -m scripts.smoke_context_sources --allow-network
    python -m scripts.smoke_context_sources --allow-network --source fomc_calendar

Only --with-coingecko-credential reads the known COINGECKO_DEMO_API_KEY process
variable. No .env file, arbitrary DB reference, response body or secret is printed.
"""

import argparse
import asyncio
import json
import os
from datetime import UTC, datetime
from urllib.parse import urlsplit, urlunsplit
from urllib.robotparser import RobotFileParser

from pydantic import SecretStr
from src.domain.context import ContextSource
from src.infrastructure.news import FetchPolicy, NewsFetcher
from src.infrastructure.news.credentials import MappingCredentialProvider
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.source_registry import SourceAdapterRegistry
from src.infrastructure.news.sources import source_catalog


async def smoke_source(
    source: ContextSource,
    fetcher: NewsFetcher,
    registry: SourceAdapterRegistry,
    *,
    credential_available: bool = False,
) -> dict[str, object]:
    """Report access/parse evidence without storing content or enabling a source."""
    result: dict[str, object] = {
        "source": source.parser_config["adapter"],
        "checked_at": datetime.now(UTC).isoformat(),
        "url": source.url,
        "enabled": False,
    }
    if source.parser_config["adapter"] == "coingecko_markets" and not credential_available:
        return result | {"status": "not_attempted", "reason": "credential_unavailable"}
    # These access prerequisites are explicit, not inferred by probing keys or
    # spoofing an identifying SEC contact. Offline parsers do not grant live access.
    if source.parser_config["adapter"] in ("fred_observations", "sec_submissions"):
        try:
            await registry.fetch(source)
        except NewsFetchError as error:
            return result | {"status": "not_attempted", "reason": error.code}
    parts = urlsplit(source.url)
    robots_url = urlunsplit((parts.scheme, parts.netloc, "/robots.txt", "", ""))
    robots_status = "not_published"
    try:
        document = await fetcher.fetch(
            source.model_copy(update={"url": robots_url}), accept="text/plain"
        )
        if document.status_code == 200:
            policy = RobotFileParser(robots_url)
            policy.parse(document.body.decode("utf-8-sig").splitlines())
            if not policy.can_fetch("BKS-Context/0.1", source.url):
                # Documented API/ICS/syndication endpoints have their own access
                # terms. Crawler robots rules do not revoke that API contract.
                if source.kind == "html":
                    return result | {"status": "blocked", "reason": "robots_disallow"}
                robots_status = "crawler_disallow"
            else:
                robots_status = "allowed"
    except UnicodeError:
        return result | {"status": "blocked", "reason": "invalid_robots"}
    except NewsFetchError as error:
        if error.code not in ("http_404", "http_410"):
            if source.kind == "html":
                return result | {"status": "unavailable", "reason": f"robots_{error.code}"}
            robots_status = error.code
    try:
        batch = await registry.fetch(source)
    except NewsFetchError as error:
        return result | {"status": "unavailable", "reason": error.code, "robots": robots_status}
    return result | {
        "status": "available" if batch.document.status_code == 200 else "no_content",
        "http_status": batch.document.status_code,
        "bytes": len(batch.document.body),
        "items": len(batch.items),
        "partial": batch.partial,
        "robots": robots_status,
    }


async def _run(args: argparse.Namespace) -> None:
    credentials = {}
    if args.with_coingecko_credential:
        value = os.environ.get("COINGECKO_DEMO_API_KEY")
        if value:
            credentials["COINGECKO_DEMO_API_KEY"] = SecretStr(value)
    fetcher = NewsFetcher(
        FetchPolicy(
            max_attempts=1,
            max_timeout_seconds=20,
            max_redirects=2,
            max_response_bytes=2_097_152,
            per_host_concurrency=1,
        )
    )
    registry = SourceAdapterRegistry(
        fetcher,
        credential_provider=MappingCredentialProvider(credentials),
    )
    try:
        for source in source_catalog(include_optional=bool(args.source)):
            if args.source and source.parser_config["adapter"] not in args.source:
                continue
            result = await smoke_source(
                source,
                fetcher,
                registry,
                credential_available=bool(credentials),
            )
            print(json.dumps(result, ensure_ascii=False), flush=True)
    finally:
        await fetcher.aclose()


def main() -> None:
    """Require explicit network authorization even for this fixed public catalog."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-network", action="store_true")
    parser.add_argument(
        "--source",
        action="append",
        choices=[
            source.parser_config["adapter"] for source in source_catalog(include_optional=True)
        ],
    )
    parser.add_argument("--with-coingecko-credential", action="store_true")
    args = parser.parse_args()
    if not args.allow_network:
        parser.error("Network smoke requires --allow-network; no requests were made.")
    asyncio.run(_run(args))


if __name__ == "__main__":
    main()
