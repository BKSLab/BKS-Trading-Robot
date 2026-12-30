"""Conservative deterministic paraphrase matching and material revision novelty."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from src.domain.context import ContextEvent
from src.domain.context.clustering import content_novelty, same_story
from src.domain.context.pipeline import ContextPolicy

T0 = datetime(2030, 1, 20, tzinfo=UTC)
TITLE = "Bybit suspends Bitcoin withdrawals after wallet security incident"
SUMMARY = (
    "Bybit suspended Bitcoin withdrawals following a wallet security incident "
    "affecting customer balances."
)


def event(*, title=TITLE, summary=SUMMARY, **changes):
    return ContextEvent(
        title=title,
        summary=summary,
        event_type="market_news",
        observed_at=T0,
        symbols=["BTCUSDT"],
    ).model_copy(update=changes)


def test_paraphrases_match_symmetrically_without_relying_on_headline_hashes():
    original = event(event_type="exchange_operational")
    paraphrase = event(
        title="Bitcoin withdrawals halted by Bybit following wallet security incident",
        summary=(
            "Following the wallet security incident Bybit halts Bitcoin withdrawals "
            "affecting customer balances."
        ),
    )
    assert same_story(original, paraphrase, ContextPolicy())
    assert same_story(paraphrase, original, ContextPolicy())
    assert content_novelty(original, paraphrase) == 0


@pytest.mark.parametrize(
    "changed",
    [
        event(summary=SUMMARY + " Losses reached 50 million dollars."),
        event(title=TITLE.replace("Bybit", "Binance"), summary=SUMMARY.replace("Bybit", "Binance")),
        event(
            title=TITLE.replace("suspends", "resumes"),
            summary=SUMMARY.replace("suspended", "resumed"),
        ),
        event(
            summary="Bybit did not suspend Bitcoin withdrawals after the wallet security incident."
        ),
        event(symbols=["ETHUSDT"]),
        event(event_time=T0 + timedelta(hours=1)),
        event(event_type="macro_scheduled"),
        event(status="retracted"),
    ],
)
def test_conflicting_factual_anchors_do_not_merge_even_with_an_identical_headline(changed):
    assert not same_story(event(), changed, ContextPolicy())


def test_a_shared_market_theme_is_insufficient_and_thresholds_are_explicit():
    assert not same_story(
        event(title="Bitcoin traders await a rally", summary="Demand grows on the market."),
        event(title="Bitcoin traders expect a decline", summary="Supply grows on the market."),
        ContextPolicy(),
    )
    assert not same_story(
        event(event_type="regulation"), event(event_type="technology"), ContextPolicy()
    )
    assert not same_story(
        event(title=TITLE, summary=SUMMARY + " Northstar manages the affected wallet."),
        event(title=TITLE, summary=SUMMARY + " Redwood manages the affected wallet."),
        ContextPolicy(),
    )
    assert not same_story(
        event(title=TITLE, summary="Customers recovered funds through legal proceedings."),
        event(title=TITLE, summary="Customers lost assets during treasury operations."),
        ContextPolicy(),
    )


def test_novelty_measures_new_information_and_material_corrections():
    original = event()
    assert content_novelty(original, original) == 0
    expanded = event(summary=SUMMARY + " Auditors recovered customer funds.")
    assert 0 < content_novelty(original, expanded) < 1
    assert content_novelty(
        original, event(summary=SUMMARY + " Losses reached 50 million.")
    ) >= Decimal("0.5")
    assert content_novelty(original, event(event_time=T0)) >= Decimal("0.5")
    assert content_novelty(original, event(status="retracted")) >= Decimal("0.5")
