# Bank Account Management System
### Event Sourcing + CQRS — Python / FastAPI / PostgreSQL

A fully functional bank account management REST API implementing **Event Sourcing** and **Command Query Responsibility Segregation (CQRS)** patterns.

---

## Architecture

```
┌─────────────────────────────────────────────────────┐
│                   REST API (FastAPI)                 │
│          Command Side │ Query Side                   │
└──────────┬────────────┴────────────────┬────────────┘
           │                             │
    ┌──────▼──────┐              ┌───────▼──────┐
    │  Command     │              │  Query        │
    │  Handlers    │              │  Handlers     │
    └──────┬──────┘              └───────┬──────┘
           │                             │
    ┌──────▼──────┐              ┌───────▼──────┐
    │  Event Store │──Projector──▶│  Read Models │
    │  (events)    │              │  account_    │
    │  (snapshots) │              │  summaries,  │
    └─────────────┘              │  txn_history │
                                 └─────────────┘
```

**Key patterns:**
- **Event Store** is the single source of truth
- **Commands** validate business rules, generate & persist events
- **Projections** update read models synchronously after each event
- **Snapshots** every 50 events to speed up aggregate loading

---

## Quick Start

```bash
# 1. Clone and configure
cp .env.example .env

# 2. Start everything
docker-compose up --build

# 3. The API is live at http://localhost:8080
```

---

## Environment Variables

| Variable       | Description                          | Example                                       |
|----------------|--------------------------------------|-----------------------------------------------|
| `API_PORT`     | Port the app listens on              | `8080`                                        |
| `DATABASE_URL` | Full PostgreSQL connection string    | `postgresql://user:password@db:5432/bank_db`  |
| `DB_USER`      | PostgreSQL username                  | `user`                                        |
| `DB_PASSWORD`  | PostgreSQL password                  | `password`                                    |
| `DB_NAME`      | PostgreSQL database name             | `bank_db`                                     |

---

## API Reference

### Health
| Method | Path      | Description    |
|--------|-----------|----------------|
| GET    | `/health` | Health check   |

### Commands (Write Side)
| Method | Path                                  | Description              |
|--------|---------------------------------------|--------------------------|
| POST   | `/api/accounts`                       | Create a new account     |
| POST   | `/api/accounts/{accountId}/deposit`   | Deposit money            |
| POST   | `/api/accounts/{accountId}/withdraw`  | Withdraw money           |
| POST   | `/api/accounts/{accountId}/close`     | Close account            |

### Queries (Read Side)
| Method | Path                                           | Description                    |
|--------|------------------------------------------------|--------------------------------|
| GET    | `/api/accounts/{accountId}`                    | Get account summary            |
| GET    | `/api/accounts/{accountId}/events`             | Full event stream (audit log)  |
| GET    | `/api/accounts/{accountId}/balance-at/{ts}`    | Time-travel balance query      |
| GET    | `/api/accounts/{accountId}/transactions`       | Paginated transaction history  |

### Projections (Admin)
| Method | Path                        | Description              |
|--------|-----------------------------|--------------------------|
| POST   | `/api/projections/rebuild`  | Rebuild all projections  |
| GET    | `/api/projections/status`   | Projection health status |

---

## Example Usage

```bash
# Create account
curl -X POST http://localhost:8080/api/accounts \
  -H "Content-Type: application/json" \
  -d '{"accountId":"acc-001","ownerName":"Alice","initialBalance":0,"currency":"USD"}'

# Deposit
curl -X POST http://localhost:8080/api/accounts/acc-001/deposit \
  -H "Content-Type: application/json" \
  -d '{"amount":500,"description":"Salary","transactionId":"txn-001"}'

# Check balance
curl http://localhost:8080/api/accounts/acc-001

# Time-travel query
curl "http://localhost:8080/api/accounts/acc-001/balance-at/2024-01-15T12:00:00Z"

# Paginated transactions
curl "http://localhost:8080/api/accounts/acc-001/transactions?page=1&pageSize=10"
```

---

## Database Schema

### Event Store
- **`events`** — Immutable append-only log of all domain events
- **`snapshots`** — State snapshots every 50 events per account

### Read Models (Projections)
- **`account_summaries`** — Current account state (balance, status)
- **`transaction_history`** — All deposits and withdrawals
- **`projection_checkpoints`** — Tracks projection lag

---

## Domain Events

| Event            | Trigger              | Business Rule                        |
|------------------|----------------------|--------------------------------------|
| `AccountCreated` | Create account       | Account ID must be unique            |
| `MoneyDeposited` | Deposit              | Amount > 0, account must be OPEN     |
| `MoneyWithdrawn` | Withdraw             | Amount ≤ balance, account OPEN       |
| `AccountClosed`  | Close account        | Balance must be exactly 0            |

---

## Project Structure

```
bank-system/
├── app/
│   ├── main.py              # FastAPI app + all endpoints
│   ├── core/
│   │   └── domain.py        # Events, BankAccount aggregate, exceptions
│   ├── db/
│   │   └── event_store.py   # Event persistence + snapshotting
│   └── projections/
│       └── manager.py       # Idempotent projection updates
├── seeds/
│   └── 01_schema.sql        # DB schema auto-loaded on startup
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── .env.example
└── submission.json
```
