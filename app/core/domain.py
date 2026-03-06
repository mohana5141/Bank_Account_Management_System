"""
Domain Events and BankAccount Aggregate for Event Sourcing
"""
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from decimal import Decimal
from typing import Optional, List, Dict, Any
from uuid import uuid4
import uuid


# ─────────────────────────────────────────
# Domain Events
# ─────────────────────────────────────────

@dataclass
class DomainEvent:
    aggregate_id: str
    event_id: str = field(default_factory=lambda: str(uuid4()))
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    version: int = 1

    def to_dict(self) -> Dict[str, Any]:
        raise NotImplementedError


@dataclass
class AccountCreated(DomainEvent):
    owner_name: str = ""
    initial_balance: Decimal = Decimal("0")
    currency: str = "USD"
    event_type: str = field(default="AccountCreated", init=False)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "ownerName": self.owner_name,
            "initialBalance": str(self.initial_balance),
            "currency": self.currency,
        }


@dataclass
class MoneyDeposited(DomainEvent):
    amount: Decimal = Decimal("0")
    description: str = ""
    transaction_id: str = ""
    event_type: str = field(default="MoneyDeposited", init=False)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "amount": str(self.amount),
            "description": self.description,
            "transactionId": self.transaction_id,
        }


@dataclass
class MoneyWithdrawn(DomainEvent):
    amount: Decimal = Decimal("0")
    description: str = ""
    transaction_id: str = ""
    event_type: str = field(default="MoneyWithdrawn", init=False)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "amount": str(self.amount),
            "description": self.description,
            "transactionId": self.transaction_id,
        }


@dataclass
class AccountClosed(DomainEvent):
    reason: str = ""
    event_type: str = field(default="AccountClosed", init=False)

    def to_dict(self) -> Dict[str, Any]:
        return {"reason": self.reason}


EVENT_TYPE_MAP = {
    "AccountCreated": AccountCreated,
    "MoneyDeposited": MoneyDeposited,
    "MoneyWithdrawn": MoneyWithdrawn,
    "AccountClosed": AccountClosed,
}


def deserialize_event(row: dict) -> DomainEvent:
    """Reconstruct a domain event from a DB row."""
    event_cls = EVENT_TYPE_MAP.get(row["event_type"])
    if not event_cls:
        raise ValueError(f"Unknown event type: {row['event_type']}")

    import json
    data = row["event_data"]
    if isinstance(data, str):
        data = json.loads(data)
    base = dict(
        aggregate_id=row["aggregate_id"],
        event_id=str(row["event_id"]),
        timestamp=row["timestamp"],
        version=row.get("version", 1),
    )

    if event_cls == AccountCreated:
        return AccountCreated(
            **base,
            owner_name=data.get("ownerName", ""),
            initial_balance=Decimal(str(data.get("initialBalance", "0"))),
            currency=data.get("currency", "USD"),
        )
    elif event_cls == MoneyDeposited:
        return MoneyDeposited(
            **base,
            amount=Decimal(str(data.get("amount", "0"))),
            description=data.get("description", ""),
            transaction_id=data.get("transactionId", ""),
        )
    elif event_cls == MoneyWithdrawn:
        return MoneyWithdrawn(
            **base,
            amount=Decimal(str(data.get("amount", "0"))),
            description=data.get("description", ""),
            transaction_id=data.get("transactionId", ""),
        )
    elif event_cls == AccountClosed:
        return AccountClosed(**base, reason=data.get("reason", ""))

    raise ValueError(f"Cannot deserialize: {row['event_type']}")


# ─────────────────────────────────────────
# BankAccount Aggregate
# ─────────────────────────────────────────

class BankAccount:
    def __init__(self):
        self.account_id: Optional[str] = None
        self.owner_name: str = ""
        self.balance: Decimal = Decimal("0")
        self.currency: str = "USD"
        self.status: str = "OPEN"
        self.version: int = 0
        self.transaction_ids: set = set()
        self._pending_events: List[DomainEvent] = []

    # ── Apply events to rebuild state ──────────

    def apply(self, event: DomainEvent):
        if isinstance(event, AccountCreated):
            self._apply_account_created(event)
        elif isinstance(event, MoneyDeposited):
            self._apply_money_deposited(event)
        elif isinstance(event, MoneyWithdrawn):
            self._apply_money_withdrawn(event)
        elif isinstance(event, AccountClosed):
            self._apply_account_closed(event)
        self.version += 1

    def _apply_account_created(self, e: AccountCreated):
        self.account_id = e.aggregate_id
        self.owner_name = e.owner_name
        self.balance = e.initial_balance
        self.currency = e.currency
        self.status = "OPEN"

    def _apply_money_deposited(self, e: MoneyDeposited):
        self.balance += e.amount
        self.transaction_ids.add(e.transaction_id)

    def _apply_money_withdrawn(self, e: MoneyWithdrawn):
        self.balance -= e.amount
        self.transaction_ids.add(e.transaction_id)

    def _apply_account_closed(self, e: AccountClosed):
        self.status = "CLOSED"

    # ── Commands ────────────────────────────────

    def create(self, account_id: str, owner_name: str, initial_balance: Decimal, currency: str):
        event = AccountCreated(
            aggregate_id=account_id,
            owner_name=owner_name,
            initial_balance=initial_balance,
            currency=currency,
        )
        self.apply(event)
        self._pending_events.append(event)

    def deposit(self, amount: Decimal, description: str, transaction_id: str):
        if self.status == "CLOSED":
            raise ConflictError("Account is closed")
        if amount <= 0:
            raise ValidationError("Amount must be positive")
        if transaction_id in self.transaction_ids:
            return  # Idempotent: already processed
        event = MoneyDeposited(
            aggregate_id=self.account_id,
            amount=amount,
            description=description,
            transaction_id=transaction_id,
        )
        self.apply(event)
        self._pending_events.append(event)

    def withdraw(self, amount: Decimal, description: str, transaction_id: str):
        if self.status == "CLOSED":
            raise ConflictError("Account is closed")
        if amount <= 0:
            raise ValidationError("Amount must be positive")
        if amount > self.balance:
            raise ConflictError("Insufficient funds")
        if transaction_id in self.transaction_ids:
            return  # Idempotent
        event = MoneyWithdrawn(
            aggregate_id=self.account_id,
            amount=amount,
            description=description,
            transaction_id=transaction_id,
        )
        self.apply(event)
        self._pending_events.append(event)

    def close(self, reason: str):
        if self.status == "CLOSED":
            raise ConflictError("Account is already closed")
        if self.balance != Decimal("0"):
            raise ConflictError("Cannot close account with non-zero balance")
        event = AccountClosed(aggregate_id=self.account_id, reason=reason)
        self.apply(event)
        self._pending_events.append(event)

    def pop_events(self) -> List[DomainEvent]:
        events = self._pending_events[:]
        self._pending_events.clear()
        return events

    # ── Snapshot support ────────────────────────

    def to_snapshot(self) -> dict:
        return {
            "account_id": self.account_id,
            "owner_name": self.owner_name,
            "balance": str(self.balance),
            "currency": self.currency,
            "status": self.status,
            "version": self.version,
            "transaction_ids": list(self.transaction_ids),
        }

    @classmethod
    def from_snapshot(cls, data: dict) -> "BankAccount":
        acc = cls()
        acc.account_id = data["account_id"]
        acc.owner_name = data["owner_name"]
        acc.balance = Decimal(str(data["balance"]))
        acc.currency = data["currency"]
        acc.status = data["status"]
        acc.version = data["version"]
        acc.transaction_ids = set(data.get("transaction_ids", []))
        return acc


# ── Custom Exceptions ────────────────────────

class ValidationError(Exception):
    pass


class ConflictError(Exception):
    pass


class NotFoundError(Exception):
    pass