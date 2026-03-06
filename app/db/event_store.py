"""
Event Store: persists and loads events from PostgreSQL.
Also handles snapshotting every 50 events.
"""
import json
import uuid
from decimal import Decimal
from datetime import datetime, timezone
from typing import Optional, List

import asyncpg

from ..core.domain import (
    BankAccount, DomainEvent, deserialize_event,
    NotFoundError
)

SNAPSHOT_THRESHOLD = 50


class DecimalEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, Decimal):
            return str(obj)
        if isinstance(obj, datetime):
            return obj.isoformat()
        return super().default(obj)


class EventStore:
    def __init__(self, pool: asyncpg.Pool):
        self.pool = pool

    async def load_aggregate(self, aggregate_id: str) -> BankAccount:
        """Load a BankAccount by replaying events, using snapshot if available."""
        async with self.pool.acquire() as conn:
            # Try loading snapshot first
            snap = await conn.fetchrow(
                "SELECT * FROM snapshots WHERE aggregate_id = $1", aggregate_id
            )

            account = BankAccount()
            from_event_number = 0

            if snap:
                account = BankAccount.from_snapshot(snap["snapshot_data"])
                from_event_number = snap["last_event_number"]

            # Replay events after snapshot
            rows = await conn.fetch(
                """SELECT * FROM events
                   WHERE aggregate_id = $1 AND event_number > $2
                   ORDER BY event_number ASC""",
                aggregate_id, from_event_number
            )

            if not rows and not snap:
                raise NotFoundError(f"Account {aggregate_id} not found")

            for row in rows:
                event = deserialize_event(dict(row))
                account.apply(event)
                account.version = row["event_number"]  # keep version in sync

            return account

    async def append_events(self, aggregate_id: str, events: List[DomainEvent], conn=None):
        """Persist new events to the event store. Creates snapshot if threshold hit."""
        async def _append(c):
            # Get current max event_number
            row = await c.fetchrow(
                "SELECT COALESCE(MAX(event_number), 0) AS max_num FROM events WHERE aggregate_id = $1",
                aggregate_id
            )
            next_num = row["max_num"] + 1

            for event in events:
                event_data = json.dumps(event.to_dict(), cls=DecimalEncoder)
                await c.execute(
                    """INSERT INTO events
                       (event_id, aggregate_id, aggregate_type, event_type,
                        event_data, event_number, timestamp, version)
                       VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, $8)""",
                    str(event.event_id),
                    aggregate_id,
                    "BankAccount",
                    event.__class__.__name__,
                    event_data,
                    next_num,
                    event.timestamp,
                    event.version,
                )
                next_num += 1

            # Check if snapshot threshold reached
            total_row = await c.fetchrow(
                "SELECT COUNT(*) AS cnt FROM events WHERE aggregate_id = $1", aggregate_id
            )
            total = total_row["cnt"]
            if total % SNAPSHOT_THRESHOLD == 0 or (total > SNAPSHOT_THRESHOLD and total % SNAPSHOT_THRESHOLD < len(events)):
                await self._create_snapshot(c, aggregate_id, total)

        if conn:
            await _append(conn)
        else:
            async with self.pool.acquire() as c:
                async with c.transaction():
                    await _append(c)

    async def _create_snapshot(self, conn, aggregate_id: str, last_event_number: int):
        """Create or update a snapshot for an aggregate."""
        # Load full state to snapshot
        rows = await conn.fetch(
            "SELECT * FROM events WHERE aggregate_id = $1 ORDER BY event_number ASC",
            aggregate_id
        )
        account = BankAccount()
        for row in rows:
            event = deserialize_event(dict(row))
            account.apply(event)
            account.version = row["event_number"]

        snap_data = json.dumps(account.to_snapshot(), cls=DecimalEncoder)
        snap_id = str(uuid.uuid4())

        await conn.execute(
            """INSERT INTO snapshots (snapshot_id, aggregate_id, snapshot_data, last_event_number)
               VALUES ($1, $2, $3::jsonb, $4)
               ON CONFLICT (aggregate_id) DO UPDATE
               SET snapshot_data = EXCLUDED.snapshot_data,
                   last_event_number = EXCLUDED.last_event_number,
                   created_at = NOW()""",
            snap_id, aggregate_id, snap_data, last_event_number
        )

    async def get_events(self, aggregate_id: str) -> List[dict]:
        """Return raw event rows for an account."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM events WHERE aggregate_id = $1 ORDER BY event_number ASC",
                aggregate_id
            )
            return [dict(r) for r in rows]

    async def get_events_up_to(self, aggregate_id: str, timestamp) -> List[dict]:
        """Return events up to a given timestamp for time-travel."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """SELECT * FROM events
                   WHERE aggregate_id = $1 AND timestamp <= $2
                   ORDER BY event_number ASC""",
                aggregate_id, timestamp
            )
            return [dict(r) for r in rows]

    async def aggregate_exists(self, aggregate_id: str) -> bool:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT 1 FROM events WHERE aggregate_id = $1 LIMIT 1", aggregate_id
            )
            return row is not None

    async def total_events(self) -> int:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow("SELECT COUNT(*) AS cnt FROM events")
            return row["cnt"]

    async def get_all_events_ordered(self) -> List[dict]:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM events ORDER BY global_sequence ASC"
            )
            return [dict(r) for r in rows]
