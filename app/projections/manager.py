"""
Projections: update read models (account_summaries, transaction_history)
by processing the event stream. Idempotent by design.
"""
import json
from decimal import Decimal
from datetime import datetime, timezone
from typing import List

import asyncpg

from ..core.domain import deserialize_event, AccountCreated, MoneyDeposited, MoneyWithdrawn, AccountClosed


class ProjectionManager:
    def __init__(self, pool: asyncpg.Pool):
        self.pool = pool

    # ── Process a single event row ─────────────

    async def process_event(self, row: dict, conn=None):
        """Process one event and update projections. Idempotent."""
        async def _process(c):
            event = deserialize_event(row)

            if isinstance(event, AccountCreated):
                await c.execute(
                    """INSERT INTO account_summaries
                       (account_id, owner_name, balance, currency, status, version)
                       VALUES ($1, $2, $3, $4, 'OPEN', 1)
                       ON CONFLICT (account_id) DO NOTHING""",
                    event.aggregate_id,
                    event.owner_name,
                    event.initial_balance,
                    event.currency,
                )

            elif isinstance(event, MoneyDeposited):
                await c.execute(
                    """UPDATE account_summaries
                       SET balance = balance + $1, version = version + 1
                       WHERE account_id = $2""",
                    event.amount, event.aggregate_id
                )
                await c.execute(
                    """INSERT INTO transaction_history
                       (transaction_id, account_id, type, amount, description, timestamp)
                       VALUES ($1, $2, 'DEPOSIT', $3, $4, $5)
                       ON CONFLICT (transaction_id) DO NOTHING""",
                    event.transaction_id,
                    event.aggregate_id,
                    event.amount,
                    event.description,
                    event.timestamp,
                )

            elif isinstance(event, MoneyWithdrawn):
                await c.execute(
                    """UPDATE account_summaries
                       SET balance = balance - $1, version = version + 1
                       WHERE account_id = $2""",
                    event.amount, event.aggregate_id
                )
                await c.execute(
                    """INSERT INTO transaction_history
                       (transaction_id, account_id, type, amount, description, timestamp)
                       VALUES ($1, $2, 'WITHDRAWAL', $3, $4, $5)
                       ON CONFLICT (transaction_id) DO NOTHING""",
                    event.transaction_id,
                    event.aggregate_id,
                    event.amount,
                    event.description,
                    event.timestamp,
                )

            elif isinstance(event, AccountClosed):
                await c.execute(
                    """UPDATE account_summaries
                       SET status = 'CLOSED', version = version + 1
                       WHERE account_id = $1""",
                    event.aggregate_id
                )

            # Update checkpoint
            gs = row.get("global_sequence") or 0
            if gs:
                for proj_name in ("AccountSummaries", "TransactionHistory"):
                    await c.execute(
                        """UPDATE projection_checkpoints
                           SET last_processed_event_number = GREATEST(last_processed_event_number, $1),
                               updated_at = NOW()
                           WHERE projection_name = $2""",
                        gs, proj_name
                    )

        if conn:
            await _process(conn)
        else:
            async with self.pool.acquire() as c:
                await _process(c)

    # ── Process multiple events ────────────────

    async def process_events(self, rows: List[dict]):
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                for row in rows:
                    await self.process_event(row, conn)

    # ── Full rebuild ───────────────────────────

    async def rebuild_all(self, all_event_rows: List[dict]):
        """Wipe projections and rebuild from scratch."""
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute("DELETE FROM account_summaries")
                await conn.execute("DELETE FROM transaction_history")
                await conn.execute(
                    "UPDATE projection_checkpoints SET last_processed_event_number = 0"
                )
                for row in all_event_rows:
                    await self.process_event(row, conn)

    # ── Status ─────────────────────────────────

    async def get_status(self, total_events: int) -> dict:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("SELECT * FROM projection_checkpoints")
            projections = []
            for r in rows:
                lp = r["last_processed_event_number"]
                projections.append({
                    "name": r["projection_name"],
                    "lastProcessedEventNumberGlobal": lp,
                    "lag": max(0, total_events - lp),
                })
            return {
                "totalEventsInStore": total_events,
                "projections": projections,
            }
