"""Bounded, SSRF-protected fetch framework; sources remain explicitly disabled."""

from src.infrastructure.news.adapters import HTMLAdapter, ICSAdapter, JSONAPIAdapter, RSSAdapter
from src.infrastructure.news.client import NewsFetcher
from src.infrastructure.news.models import FetchPolicy

__all__ = [
    "FetchPolicy",
    "HTMLAdapter",
    "ICSAdapter",
    "JSONAPIAdapter",
    "NewsFetcher",
    "RSSAdapter",
]
