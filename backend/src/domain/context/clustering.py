"""Conservative lexical story matching and revision novelty without external models."""

import re
import unicodedata
from decimal import Decimal

from src.domain.context.models import ContextEvent
from src.domain.context.pipeline import ContextPolicy

_STOP_WORDS = frozenset(
    "a an and are as at be been by for from has have in is it of on or that the their "
    "this to was were will with after amid following into over says said report reports "
    "reported according announces announced announcement update updates latest news "
    "follows prompts "
    "в во и из к на о об от по при с со у для до за что это как после сообщает сообщил "
    "сообщили новость новости объявил объявила объявили".split()
)
_ALIASES = {
    "bitcoin": "btc",
    "ethereum": "eth",
    "ether": "eth",
    "approved": "approve",
    "approves": "approve",
    "approval": "approve",
    "rejected": "reject",
    "rejects": "reject",
    "rejection": "reject",
    "suspended": "suspend",
    "suspends": "suspend",
    "suspension": "suspend",
    "halted": "suspend",
    "halts": "suspend",
    "halt": "suspend",
    "resumed": "resume",
    "resumes": "resume",
    "reopened": "resume",
    "reopens": "resume",
    "withdrawals": "withdrawal",
    "deposits": "deposit",
    "hacked": "hack",
    "hacking": "hack",
    "exploited": "exploit",
    "delisted": "delist",
    "delisting": "delist",
    "listed": "list",
    "listing": "list",
    "denied": "deny",
    "denies": "deny",
}
_ACTIONS = frozenset(
    {"approve", "reject", "suspend", "resume", "hack", "exploit", "delist", "list", "deny"}
)
_NEGATIONS = frozenset({"no", "not", "never", "without", "не", "нет", "без", "опроверг"})
_ENTITIES = frozenset(
    {
        "bybit",
        "binance",
        "okx",
        "coinbase",
        "kraken",
        "sec",
        "cftc",
        "fomc",
        "blackrock",
        "grayscale",
        "microstrategy",
    }
)
_COMMON_TITLE_WORDS = frozenset(
    "btc eth wallet security incident withdrawal deposit network scheduled maintenance window "
    "customer customers balance balances loss losses million billion dollar dollars crypto "
    "cryptocurrency exchange market trading token tokens coin coins spot price prices new "
    "investigation regulatory recovery funds original".split()
)


def _terms(text: str) -> frozenset[str]:
    words = re.findall(r"[^\W_]+", unicodedata.normalize("NFKC", text).casefold())
    return frozenset(_ALIASES.get(word, word) for word in words if word not in _STOP_WORDS)


def _text(event: ContextEvent) -> str:
    return f"{event.title} {event.summary or ''}"


def _numbers(text: str) -> frozenset[str]:
    return frozenset(re.findall(r"\d+(?:[.,:]\d+)*", text))


def _named_entities(text: str) -> frozenset[str]:
    capitalized = " ".join(word for word in re.findall(r"[^\W_]+", text) if word[0].isupper())
    return (_terms(capitalized) - _COMMON_TITLE_WORDS - _ACTIONS) | (_terms(text) & _ENTITIES)


def same_story(left: ContextEvent, right: ContextEvent, policy: ContextPolicy) -> bool:
    """Require shared content and compatible factual anchors before merging copies.

    Missing or conflicting numbers, named venues, actions and event times cause a
    split. This deliberately prefers missed paraphrases to unrelated merged facts.
    """
    if (
        (
            left.event_type != right.event_type
            and "market_news" not in {left.event_type, right.event_type}
        )
        or "macro_scheduled" in {left.event_type, right.event_type}
        or set(left.symbols) != set(right.symbols)
        or left.event_time != right.event_time
        or (left.status == "retracted") != (right.status == "retracted")
    ):
        return False
    left_text, right_text = _text(left), _text(right)
    a, b = _terms(left_text), _terms(right_text)
    if (
        _numbers(left_text) != _numbers(right_text)
        or a & _ACTIONS != b & _ACTIONS
        or a & _NEGATIONS != b & _NEGATIONS
        or _named_entities(left_text) != _named_entities(right_text)
    ):
        return False
    left_title, right_title = _terms(left.title), _terms(right.title)
    shared = a & b
    if (
        len(shared) < policy.cluster_min_shared_tokens
        or len(left_title & right_title) < 3
        or not a | b
    ):
        return False
    return Decimal(len(shared)) / Decimal(len(a | b)) >= policy.cluster_similarity_threshold


def content_novelty(previous: ContextEvent, current: ContextEvent) -> Decimal:
    """Measure newly observed content; numerical/time changes retain material weight."""
    before, after = _terms(_text(previous)), _terms(_text(current))
    novelty = Decimal(len(after - before)) / Decimal(len(after)) if after else Decimal(0)
    if (
        _numbers(_text(previous)) != _numbers(_text(current))
        or previous.event_time != current.event_time
        or (previous.status == "retracted") != (current.status == "retracted")
    ):
        novelty = max(novelty, Decimal("0.5"))
    return novelty.quantize(Decimal("0.0001"))
