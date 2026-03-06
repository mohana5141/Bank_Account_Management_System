"""
FastAPI application – Bank Account Management System
Event Sourcing + CQRS
"""
import os
import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Optional
from urllib.parse import unquote

import asyncpg
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, field_validator, model_validator
import asyncio

from .db.event_store import EventStore
from .projections.manager import ProjectionManager
from .core.domain import (
    BankAccount, NotFoundError, ConflictError, ValidationError
)

app = FastAPI(title="Bank Account Management System")

# ─── DB Pool ────────────────────────────────────────────────────────────────

pool: asyncpg.Pool = None


async def get_pool() -> asyncpg.Pool:
    return pool


@app.on_event("startup")
async def startup():
    global pool
    database_url = os.environ["DATABASE_URL"]
    pool = await asyncpg.create_pool(database_url, min_size=2, max_size=10)


@app.on_event("shutdown")
async def shutdown():
    await pool.close()


# ─── Health ──────────────────────────────────────────────────────────────────

@app.get("/health")
async def health():
    return {"status": "ok"}


# ─── Request models ──────────────────────────────────────────────────────────

class CreateAccountRequest(BaseModel):
    accountId: str
    ownerName: str
    initialBalance: float = 0.0
    currency: str = "USD"

    @field_validator("accountId", "ownerName")
    @classmethod
    def not_empty(cls, v):
        if not v or not v.strip():
            raise ValueError("must not be empty")
        return v

    @field_validator("initialBalance")
    @classmethod
    def non_negative(cls, v):
        if v < 0:
            raise ValueError("initialBalance must be >= 0")
        return v


class DepositRequest(BaseModel):
    amount: float
    description: str = ""
    transactionId: str

    @field_validator("amount")
    @classmethod
    def positive(cls, v):
        if v <= 0:
            raise ValueError("amount must be positive")
        return v

    @field_validator("transactionId")
    @classmethod
    def not_empty(cls, v):
        if not v or not v.strip():
            raise ValueError("transactionId must not be empty")
        return v


class WithdrawRequest(BaseModel):
    amount: float
    description: str = ""
    transactionId: str

    @field_validator("amount")
    @classmethod
    def positive(cls, v):
        if v <= 0:
            raise ValueError("amount must be positive")
        return v


class CloseAccountRequest(BaseModel):
    reason: str = ""


# ─── Helper ──────────────────────────────────────────────────────────────────

def _stores():
    es = EventStore(pool)
    pm = ProjectionManager(pool)
    return es, pm


# ─── Command Endpoints ───────────────────────────────────────────────────────

@app.post("/api/accounts", status_code=202)
async def create_account(req: CreateAccountRequest):
    es, pm = _stores()

    if await es.aggregate_exists(req.accountId):
        raise HTTPException(status_code=409, detail="Account already exists")

    account = BankAccount()
    try:
        account.create(
            req.accountId,
            req.ownerName,
            Decimal(str(req.initialBalance)),
            req.currency,
        )
    except ValidationError as e:
        raise HTTPException(status_code=400, detail=str(e))

    events = account.pop_events()
    await es.append_events(req.accountId, events)
    rows = await es.get_events(req.accountId)
    await pm.process_events([r for r in rows if r["event_type"] == "AccountCreated"])

    return {"message": "Account creation command accepted", "accountId": req.accountId}


@app.post("/api/accounts/{accountId}/deposit", status_code=202)
async def deposit(accountId: str, req: DepositRequest):
    es, pm = _stores()
    try:
        account = await es.load_aggregate(accountId)
    except NotFoundError:
        raise HTTPException(status_code=404, detail="Account not found")

    try:
        account.deposit(Decimal(str(req.amount)), req.description, req.transactionId)
    except ConflictError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except ValidationError as e:
        raise HTTPException(status_code=400, detail=str(e))

    events = account.pop_events()
    if not events:
        return {"message": "Deposit already processed (idempotent)"}

    await es.append_events(accountId, events)
    new_rows = await es.get_events(accountId)
    # Process only the newest event(s)
    last_n = new_rows[-len(events):]
    await pm.process_events(last_n)

    return {"message": "Deposit command accepted"}


@app.post("/api/accounts/{accountId}/withdraw", status_code=202)
async def withdraw(accountId: str, req: WithdrawRequest):
    es, pm = _stores()
    try:
        account = await es.load_aggregate(accountId)
    except NotFoundError:
        raise HTTPException(status_code=404, detail="Account not found")

    try:
        account.withdraw(Decimal(str(req.amount)), req.description, req.transactionId)
    except ConflictError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except ValidationError as e:
        raise HTTPException(status_code=400, detail=str(e))

    events = account.pop_events()
    if not events:
        return {"message": "Withdrawal already processed (idempotent)"}

    await es.append_events(accountId, events)
    new_rows = await es.get_events(accountId)
    last_n = new_rows[-len(events):]
    await pm.process_events(last_n)

    return {"message": "Withdrawal command accepted"}


@app.post("/api/accounts/{accountId}/close", status_code=202)
async def close_account(accountId: str, req: CloseAccountRequest):
    es, pm = _stores()
    try:
        account = await es.load_aggregate(accountId)
    except NotFoundError:
        raise HTTPException(status_code=404, detail="Account not found")

    try:
        account.close(req.reason)
    except ConflictError as e:
        raise HTTPException(status_code=409, detail=str(e))

    events = account.pop_events()
    await es.append_events(accountId, events)
    new_rows = await es.get_events(accountId)
    last_n = new_rows[-len(events):]
    await pm.process_events(last_n)

    return {"message": "Account close command accepted"}


# ─── Query Endpoints ─────────────────────────────────────────────────────────

@app.get("/api/accounts/{accountId}")
async def get_account(accountId: str):
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM account_summaries WHERE account_id = $1", accountId
        )
    if not row:
        raise HTTPException(status_code=404, detail="Account not found")
    return {
        "accountId": row["account_id"],
        "ownerName": row["owner_name"],
        "balance": float(row["balance"]),
        "currency": row["currency"],
        "status": row["status"],
    }


@app.get("/api/accounts/{accountId}/events")
async def get_events(accountId: str):
    es, _ = _stores()
    if not await es.aggregate_exists(accountId):
        raise HTTPException(status_code=404, detail="Account not found")
    rows = await es.get_events(accountId)
    return [
        {
            "eventId": str(r["event_id"]),
            "eventType": r["event_type"],
            "eventNumber": r["event_number"],
            "data": r["event_data"],
            "timestamp": r["timestamp"].isoformat(),
        }
        for r in rows
    ]


@app.get("/api/accounts/{accountId}/balance-at/{timestamp}")
async def balance_at(accountId: str, timestamp: str):
    es, _ = _stores()
    if not await es.aggregate_exists(accountId):
        raise HTTPException(status_code=404, detail="Account not found")

    try:
        ts = datetime.fromisoformat(unquote(timestamp))
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid timestamp format. Use ISO 8601.")

    rows = await es.get_events_up_to(accountId, ts)
    account = BankAccount()
    for row in rows:
        from .core.domain import deserialize_event
        event = deserialize_event(row)
        account.apply(event)

    return {
        "accountId": accountId,
        "balanceAt": float(account.balance),
        "timestamp": ts.isoformat(),
    }


@app.get("/api/accounts/{accountId}/transactions")
async def get_transactions(
    accountId: str,
    page: int = Query(default=1, ge=1),
    pageSize: int = Query(default=10, ge=1, le=100),
):
    async with pool.acquire() as conn:
        # Check account exists in summaries
        acc = await conn.fetchrow(
            "SELECT 1 FROM account_summaries WHERE account_id = $1", accountId
        )
        if not acc:
            raise HTTPException(status_code=404, detail="Account not found")

        total = await conn.fetchval(
            "SELECT COUNT(*) FROM transaction_history WHERE account_id = $1", accountId
        )
        offset = (page - 1) * pageSize
        rows = await conn.fetch(
            """SELECT * FROM transaction_history
               WHERE account_id = $1
               ORDER BY timestamp ASC
               LIMIT $2 OFFSET $3""",
            accountId, pageSize, offset
        )

    import math
    return {
        "currentPage": page,
        "pageSize": pageSize,
        "totalPages": math.ceil(total / pageSize) if total else 0,
        "totalCount": total,
        "items": [
            {
                "transactionId": r["transaction_id"],
                "type": r["type"],
                "amount": float(r["amount"]),
                "description": r["description"],
                "timestamp": r["timestamp"].isoformat(),
            }
            for r in rows
        ],
    }


# ─── Projection Endpoints ─────────────────────────────────────────────────────

@app.post("/api/projections/rebuild", status_code=202)
async def rebuild_projections():
    es, pm = _stores()
    all_rows = await es.get_all_events_ordered()
    await pm.rebuild_all(all_rows)
    return {"message": "Projection rebuild initiated."}


@app.get("/api/projections/status")
async def projections_status():
    es, pm = _stores()
    total = await es.total_events()
    return await pm.get_status(total)
