"""
Python CDC Consumer – FastAPI  |  Fraud Scorer  +  SQLite FTS5 Search Index
============================================================================

Data flow:
  MySQL binlog
    → Debezium Embedded (Java, DebeziumEngineService.java)
    → SseBroker.java  →  GET /stream  :8081
    → THIS FILE  (sse_subscriber background task)
        ├── index_order()        → SQLite FTS5  (orders.db, in-process)
        └── compute_fraud_score() → write_fraud_audit() → MySQL fraud_audit

SQLite FTS5 replaces Elasticsearch.
  - No install, no server, no config — Python stdlib sqlite3
  - Full-text search across id, customer_id, product_id, amount, status
  - Search endpoint: GET /search?q=<query>

Environment variables (docker-compose or set manually):
  CDC_SSE_URL  = http://localhost:8081/stream   (Java SSE endpoint)
  DB_URL       = mysql+pymysql://root:PASSWORD@localhost:3306/ordersdb
  SERVER_PORT  = 8082
  SQLITE_PATH  = ./orders.db   (SQLite file location)
"""

import asyncio
import json
import logging
import os
import sqlite3
import threading
import urllib.parse as _urlparse
from contextlib import asynccontextmanager
from decimal import Decimal, InvalidOperation
from pathlib import Path

import httpx
import pymysql
import pymysql.cursors
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

# ─────────────────────────────────────────────────────────────────────────────
# Configuration
# ─────────────────────────────────────────────────────────────────────────────

CDC_SSE_URL  = os.getenv("CDC_SSE_URL",  "http://localhost:8081/stream")
_RAW_DB_URL  = os.getenv("DB_URL",       "mysql+pymysql://root:rootpassword@localhost:3306/ordersdb")
# Use pymysql synchronously via thread pool — no async driver needed for Python 3.14
SYNC_DB_URL  = _RAW_DB_URL  # stays as mysql+pymysql://
SERVER_PORT  = int(os.getenv("SERVER_PORT", "8082"))
SQLITE_PATH  = os.getenv("SQLITE_PATH",  "./orders.db")

# ─────────────────────────────────────────────────────────────────────────────
# Logging
# ─────────────────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s – %(message)s",
)
log = logging.getLogger("cdc-consumer")

log.info("CDC_SSE_URL  = %s", CDC_SSE_URL)
log.info("SQLITE_PATH  = %s", Path(SQLITE_PATH).resolve())
log.info("SYNC_DB_URL  = %s", SYNC_DB_URL.replace("rootpassword", "***"))

# ─────────────────────────────────────────────────────────────────────────────
# SQLite FTS5  –  Search Index
# ─────────────────────────────────────────────────────────────────────────────
# sqlite3 connections are NOT thread-safe by default.
# We use a threading.Lock so that the SSE background thread and FastAPI request
# threads never write at the same time.
# ─────────────────────────────────────────────────────────────────────────────

_sqlite_lock = threading.Lock()


def _get_sqlite() -> sqlite3.Connection:
    """Open (or reuse) the SQLite connection with row_factory for dict-style rows."""
    conn = sqlite3.connect(SQLITE_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_sqlite() -> None:
    """
    Create two tables in orders.db:

    orders_fts  – FTS5 virtual table for full-text search
                  columns: id, customer_id, product_id, amount, status, op
    orders_data – regular table that stores the last known state of each order
                  (used by the /orders and /orders/{id} REST endpoints)
    """
    with _sqlite_lock:
        conn = _get_sqlite()
        conn.executescript("""
            -- FTS5 virtual table: every column is indexed for full-text search
            CREATE VIRTUAL TABLE IF NOT EXISTS orders_fts USING fts5(
                id,
                customer_id,
                product_id,
                amount,
                status,
                op,
                tokenize = 'unicode61'
            );

            -- Regular table: latest state of every order
            CREATE TABLE IF NOT EXISTS orders_data (
                id          INTEGER PRIMARY KEY,
                customer_id INTEGER,
                product_id  INTEGER,
                amount      REAL,
                status      TEXT,
                op          TEXT,
                ts_ms       INTEGER,
                created_at  TEXT,
                updated_at  TEXT,
                deleted     INTEGER DEFAULT 0
            );
        """)
        conn.commit()
        conn.close()
    log.info("SQLite FTS5 database ready at %s", Path(SQLITE_PATH).resolve())


def index_order(event: dict) -> None:
    """
    Upsert an order event into SQLite.

    For INSERT / UPDATE / SNAPSHOT:
      - Update orders_data (full row)
      - Delete old FTS entry, insert new one  (FTS5 has no native upsert)

    For DELETE:
      - Mark orders_data.deleted = 1
      - Remove from FTS index so it no longer shows in search results
    """
    order_id = event.get("id")
    if order_id is None:
        return

    op = event.get("op") or event.get("__op") or "r"

    with _sqlite_lock:
        conn = _get_sqlite()
        try:
            if op == "d":
                # Hard-delete from FTS, soft-delete in data table
                conn.execute("DELETE FROM orders_fts WHERE id = ?", (str(order_id),))
                conn.execute("UPDATE orders_data SET deleted=1, op='d' WHERE id=?", (order_id,))
                conn.commit()
                log.info("SQLite: deleted order id=%s", order_id)
            else:
                # Upsert data table
                conn.execute("""
                    INSERT INTO orders_data
                        (id, customer_id, product_id, amount, status, op, ts_ms, created_at, updated_at, deleted)
                    VALUES
                        (:id, :customer_id, :product_id, :amount, :status, :op, :ts_ms, :created_at, :updated_at, 0)
                    ON CONFLICT(id) DO UPDATE SET
                        customer_id = excluded.customer_id,
                        product_id  = excluded.product_id,
                        amount      = excluded.amount,
                        status      = excluded.status,
                        op          = excluded.op,
                        ts_ms       = excluded.ts_ms,
                        created_at  = excluded.created_at,
                        updated_at  = excluded.updated_at,
                        deleted     = 0
                """, {
                    "id":          order_id,
                    "customer_id": event.get("customerId") or event.get("customer_id"),
                    "product_id":  event.get("productId")  or event.get("product_id"),
                    "amount":      float(event["amount"])   if event.get("amount") is not None else None,
                    "status":      event.get("status"),
                    "op":          op,
                    "ts_ms":       event.get("tsMs") or event.get("ts_ms"),
                    "created_at":  str(event.get("createdAt") or ""),
                    "updated_at":  str(event.get("updatedAt") or ""),
                })

                # Remove stale FTS entry then re-insert
                conn.execute("DELETE FROM orders_fts WHERE id = ?", (str(order_id),))
                conn.execute("""
                    INSERT INTO orders_fts (id, customer_id, product_id, amount, status, op)
                    VALUES (?, ?, ?, ?, ?, ?)
                """, (
                    str(order_id),
                    str(event.get("customerId") or event.get("customer_id") or ""),
                    str(event.get("productId")  or event.get("product_id")  or ""),
                    str(event.get("amount") or ""),
                    str(event.get("status") or ""),
                    op,
                ))
                conn.commit()
                log.info("SQLite: indexed order id=%s op=%s", order_id, op)

        except sqlite3.Error as exc:
            log.error("SQLite error for order id=%s: %s", order_id, exc)
        finally:
            conn.close()


def search_orders(query: str, limit: int = 20) -> list[dict]:
    """
    Full-text search across id, customer_id, product_id, amount, status.

    Examples:
      q=PENDING          → all pending orders
      q=9999             → orders with amount or id containing 9999
      q=SHIPPED          → status matches
    """
    with _sqlite_lock:
        conn = _get_sqlite()
        try:
            rows = conn.execute("""
                SELECT d.*
                FROM orders_data d
                JOIN orders_fts f ON f.id = CAST(d.id AS TEXT)
                WHERE orders_fts MATCH ?
                  AND d.deleted = 0
                ORDER BY d.id DESC
                LIMIT ?
            """, (query, limit)).fetchall()
            return [dict(r) for r in rows]
        except sqlite3.OperationalError as exc:
            log.error("FTS search error: %s", exc)
            return []
        finally:
            conn.close()


# ─────────────────────────────────────────────────────────────────────────────
# MySQL  (sync pymysql — works on Python 3.14, runs in thread pool)
# ─────────────────────────────────────────────────────────────────────────────

def _parse_db_url(url: str) -> dict:
    """Parse mysql+pymysql://user:pass@host:port/db into a dict for pymysql.connect."""
    # strip driver prefix
    clean = url.replace("mysql+pymysql://", "mysql://")
    p = _urlparse.urlparse(clean)
    return {
        "host":   p.hostname or "localhost",
        "port":   p.port    or 3306,
        "user":   _urlparse.unquote(p.username or "root"),
        "password": _urlparse.unquote(p.password or ""),
        "database": p.path.lstrip("/"),
        "cursorclass": pymysql.cursors.DictCursor,
        "autocommit": False,
    }

_DB_KWARGS = _parse_db_url(SYNC_DB_URL)


def _write_fraud_audit_sync(order_id: int, score: float, flagged: bool) -> None:
    """Synchronous MySQL write — called via asyncio.to_thread."""
    conn = pymysql.connect(**_DB_KWARGS)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO fraud_audit (order_id, score, flagged) VALUES (%s, %s, %s)",
                (order_id, float(score), int(flagged)),
            )
        conn.commit()
    finally:
        conn.close()
    log.info("fraud_audit ← order_id=%-4s  score=%.4f  flagged=%s", order_id, score, flagged)


async def write_fraud_audit(order_id: int, score: float, flagged: bool) -> None:
    """Async wrapper — runs the sync pymysql call in a thread pool."""
    await asyncio.to_thread(_write_fraud_audit_sync, order_id, score, flagged)


def _query_sync(sql: str, params: dict | tuple | None = None) -> list[dict]:
    """Generic synchronous SELECT — called via asyncio.to_thread."""
    conn = pymysql.connect(**_DB_KWARGS)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params or ())
            return cur.fetchall()
    finally:
        conn.close()


# ─────────────────────────────────────────────────────────────────────────────
# Fraud Scoring
# ─────────────────────────────────────────────────────────────────────────────

def _safe_decimal(value) -> Decimal | None:
    if value is None:
        return None
    try:
        return Decimal(str(value))
    except InvalidOperation:
        return None


def _is_suspiciously_round(amount) -> bool:
    d = _safe_decimal(amount)
    if d is None:
        return False
    return d >= 100 and d % 100 == 0


FRAUD_RULES: list[tuple[str, callable, float]] = [
    ("amount > 5000",             lambda e: (_safe_decimal(e.get("amount")) or 0) > 5000,                   0.50),
    ("micro-fraud amount < 0.10", lambda e: 0 < (_safe_decimal(e.get("amount")) or 0) < Decimal("0.10"),    0.40),
    ("zero-value order",          lambda e: (_safe_decimal(e.get("amount")) or Decimal("-1")) == 0,          0.60),
    ("new account id < 10",       lambda e: (e.get("customerId") or e.get("customer_id") or 999) < 10,      0.15),
    ("suspiciously round amount", lambda e: _is_suspiciously_round(e.get("amount")),                         0.10),
]


def compute_fraud_score(event: dict) -> tuple[float, bool]:
    total = 0.0
    hits: list[str] = []
    for label, condition, weight in FRAUD_RULES:
        try:
            if condition(event):
                total += weight
                hits.append(label)
        except Exception as exc:
            log.debug("Rule '%s' raised: %s", label, exc)
    total   = round(min(total, 1.0), 4)
    flagged = total >= 0.50
    log.info("Score order_id=%-4s  score=%.4f  flagged=%-5s  rules=%s",
             event.get("id"), total, flagged, (", ".join(hits) if hits else "none"))
    return total, flagged




SCORE_OPS = {"c", "u", "r"}   # INSERT, UPDATE, SNAPSHOT


async def process_event(raw_json: str) -> None:
    """
    Handle one 'order-change' SSE event from SseBroker.java.
    Runs two things concurrently:
      1. SQLite FTS5 index  (sync, runs in thread pool via asyncio.to_thread)
      2. Fraud scoring + MySQL write  (async)
    """
    try:
        event: dict = json.loads(raw_json)
    except json.JSONDecodeError as exc:
        log.error("JSON parse error: %s – %.200s", exc, raw_json)
        return

    op       = event.get("op") or event.get("__op") or "r"
    order_id = event.get("id")

    if order_id is None:
        log.warning("Event has no 'id' field, skipping.")
        return

    # 1. Index into SQLite FTS5 (all ops including delete)
    await asyncio.to_thread(index_order, event)

    # 2. Fraud score only for inserts / updates / snapshots
    if op in SCORE_OPS:
        score, flagged = compute_fraud_score(event)
        await write_fraud_audit(int(order_id), score, flagged)


async def sse_subscriber() -> None:
    """
    Persistent background task — connects to Java consumer's /stream endpoint.
    Reconnects with exponential back-off on any failure.
    """
    backoff, max_backoff = 2.0, 60.0

    while True:
        try:
            log.info("→ Connecting to SSE stream: %s", CDC_SSE_URL)
            async with httpx.AsyncClient(
                timeout=httpx.Timeout(connect=10.0, read=None, write=10.0, pool=10.0)
            ) as client:
                async with client.stream("GET", CDC_SSE_URL) as resp:
                    resp.raise_for_status()
                    log.info("✓ SSE connected (HTTP %s)", resp.status_code)
                    backoff = 2.0

                    event_name: str | None = None
                    data_lines: list[str]  = []

                    async for raw_line in resp.aiter_lines():
                        line = raw_line.rstrip("\r")
                        if line.startswith("event:"):
                            event_name = line[len("event:"):].strip()
                        elif line.startswith("data:"):
                            data_lines.append(line[len("data:"):].strip())
                        elif line == "":
                            if event_name == "order-change" and data_lines:
                                asyncio.create_task(process_event("\n".join(data_lines)))
                            event_name = None
                            data_lines  = []

        except (httpx.ConnectError, httpx.RemoteProtocolError,
                httpx.ReadError, httpx.HTTPStatusError, httpx.ConnectTimeout) as exc:
            log.warning("SSE error: %s – reconnecting in %.0fs", exc, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, max_backoff)

        except asyncio.CancelledError:
            log.info("SSE subscriber cancelled.")
            return

        except Exception as exc:
            log.error("Unexpected SSE error: %s – reconnecting in %.0fs", exc, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, max_backoff)


# ─────────────────────────────────────────────────────────────────────────────
# FastAPI App
# ─────────────────────────────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    init_sqlite()
    task = asyncio.create_task(sse_subscriber(), name="sse-subscriber")
    log.info("CDC consumer started on port %s", SERVER_PORT)
    yield
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    log.info("CDC consumer stopped.")


app = FastAPI(
    title="CDC Consumer – Fraud Scorer + Search",
    description=(
        "Subscribes to the Java consumer's SSE stream, "
        "indexes orders into SQLite FTS5 for full-text search, "
        "and scores orders for fraud, writing results to MySQL fraud_audit."
    ),
    version="2.0.0",
    lifespan=lifespan,
)


# ── Pydantic models ───────────────────────────────────────────────────────────

class ScoreRequest(BaseModel):
    id:         int
    customerId: int   | None = Field(default=None, alias="customer_id")
    productId:  int   | None = Field(default=None, alias="product_id")
    amount:     float | None = None
    status:     str   | None = None
    model_config = {"populate_by_name": True}


class ScoreResponse(BaseModel):
    order_id: int
    score:    float
    flagged:  bool


# ── Endpoints ─────────────────────────────────────────────────────────────────

@app.get("/health")
async def health():
    """Liveness probe — shows what this service is connected to."""
    db_path = Path(SQLITE_PATH).resolve()
    return {
        "status":      "UP",
        "sse_url":     CDC_SSE_URL,
        "sqlite_path": str(db_path),
        "sqlite_size": f"{db_path.stat().st_size / 1024:.1f} KB" if db_path.exists() else "0 KB",
        "mysql":       SYNC_DB_URL.replace("rootpassword", "***"),
    }


@app.get("/search")
async def search(
    q: str = Query(..., description="Full-text search query, e.g. 'PENDING' or '9999'"),
    limit: int = Query(default=20, le=200),
):
    """
    Full-text search over the SQLite FTS5 orders index.

    Examples:
      GET /search?q=PENDING
      GET /search?q=9999.00
      GET /search?q=SHIPPED
      GET /search?q=customer_id:2
    """
    if not q.strip():
        raise HTTPException(status_code=400, detail="Query cannot be empty")
    results = await asyncio.to_thread(search_orders, q.strip(), limit)
    return {"query": q, "count": len(results), "results": results}


@app.get("/orders")
async def list_orders(limit: int = Query(default=50, le=500), deleted: bool = False):
    """List all indexed orders from SQLite (newest first)."""
    with _sqlite_lock:
        conn = _get_sqlite()
        rows = conn.execute(
            "SELECT * FROM orders_data WHERE deleted=? ORDER BY id DESC LIMIT ?",
            (1 if deleted else 0, limit)
        ).fetchall()
        conn.close()
    return [dict(r) for r in rows]


@app.get("/orders/{order_id}")
async def get_order(order_id: int):
    """Get a single order from the SQLite index."""
    with _sqlite_lock:
        conn = _get_sqlite()
        row = conn.execute(
            "SELECT * FROM orders_data WHERE id=?", (order_id,)
        ).fetchone()
        conn.close()
    if not row:
        raise HTTPException(status_code=404, detail=f"Order {order_id} not found in index")
    return dict(row)


@app.post("/score", response_model=ScoreResponse)
async def score_order(req: ScoreRequest):
    """Manually score an order and persist to fraud_audit."""
    event = req.model_dump(by_alias=False)
    score, flagged = compute_fraud_score(event)
    await write_fraud_audit(req.id, score, flagged)
    return ScoreResponse(order_id=req.id, score=score, flagged=flagged)


@app.get("/audit/{order_id}")
async def get_audit(order_id: int):
    """All fraud_audit rows for an order (newest first)."""
    rows = await asyncio.to_thread(
        _query_sync,
        "SELECT id, order_id, score, flagged, evaluated_at "
        "FROM fraud_audit WHERE order_id=%s ORDER BY evaluated_at DESC",
        (order_id,),
    )
    if not rows:
        raise HTTPException(status_code=404, detail=f"No audit records for order_id={order_id}")
    return rows


@app.get("/audit")
async def list_audits(limit: int = Query(default=50, le=500)):
    """Most recent fraud audit entries across all orders."""
    rows = await asyncio.to_thread(
        _query_sync,
        "SELECT id, order_id, score, flagged, evaluated_at "
        "FROM fraud_audit ORDER BY evaluated_at DESC LIMIT %s",
        (limit,),
    )
    return rows


@app.get("/orders/flagged/list")
async def flagged_orders(limit: int = Query(default=50, le=500)):
    """Orders with fraud score >= 0.50 — joins fraud_audit + orders in MySQL."""
    rows = await asyncio.to_thread(
        _query_sync,
        """
        SELECT fa.order_id, o.customer_id, o.amount, o.status,
               MAX(fa.score) AS max_score,
               MAX(fa.evaluated_at) AS last_evaluated
        FROM fraud_audit fa
        JOIN orders o ON o.id = fa.order_id
        WHERE fa.flagged = TRUE
        GROUP BY fa.order_id, o.customer_id, o.amount, o.status
        ORDER BY max_score DESC
        LIMIT %s
        """,
        (limit,),
    )
    return rows
