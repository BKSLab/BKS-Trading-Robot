"""Read the DEMO journal revision in the admission transaction."""

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from src.exceptions import RepositoryError
from src.services.trading.admission_snapshot import JournalRevision


async def read_demo_revision(session: AsyncSession, *, lock: bool = False) -> JournalRevision:
    query = "SELECT version, queued_buy_link FROM demo_admission_revision WHERE id = 1"
    if lock:
        # Hold the version until intent/outbox reservation or claim commits.
        query += " FOR NO KEY UPDATE"
    try:
        version, queued_buy_link = (await session.execute(text(query))).one()
        return JournalRevision(version, queued_buy_link)
    except SQLAlchemyError as error:
        raise RepositoryError("DEMO admission journal revision is unavailable.") from error


async def pending_demo_buy(session: AsyncSession) -> str | None:
    """Only a single, unattempted BUY may be excluded from a background proof."""
    links = await session.scalars(
        text("""
        SELECT oi.order_link_id FROM submission_outbox AS outbox
        JOIN order_intents AS oi ON oi.intent_id = outbox.intent_id
        WHERE oi.environment = 'demo' AND oi.side = 'Buy'
          AND oi.status = 'PENDING_SUBMISSION'
          AND outbox.state = 'QUEUED' AND outbox.started_at IS NULL
        LIMIT 2
        """)
    )
    candidates = links.all()
    return str(candidates[0]) if len(candidates) == 1 else None
