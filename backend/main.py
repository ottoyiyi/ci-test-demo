import asyncio
import json
import os
import sqlite3
import tempfile
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse

DB_PATH = os.environ.get("DB_PATH", os.path.join(tempfile.gettempdir(), "flash_sale.db"))
INITIAL_STOCK = 5

subscribers: set[asyncio.Queue[dict[str, Any]]] = set()


def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=10, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 10000")
    return conn


def init_db() -> None:
    conn = get_db()
    try:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS inventory (
                id INTEGER PRIMARY KEY,
                stock INTEGER NOT NULL CHECK (stock >= 0),
                orders_count INTEGER NOT NULL CHECK (orders_count >= 0),
                version INTEGER NOT NULL DEFAULT 1
            )
        """)
        if conn.execute("SELECT COUNT(*) FROM inventory").fetchone()[0] == 0:
            conn.execute(
                "INSERT INTO inventory (id, stock, orders_count, version) VALUES (1, ?, 0, 1)",
                (INITIAL_STOCK,),
            )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def read_state_sync() -> dict[str, int]:
    conn = get_db()
    try:
        row = conn.execute(
            "SELECT stock, orders_count, version FROM inventory WHERE id = 1"
        ).fetchone()
        return {
            "stock": row["stock"],
            "orders_count": row["orders_count"],
            "version": row["version"],
        }
    finally:
        conn.close()


def create_order_sync() -> tuple[bool, dict[str, int]]:
    conn = get_db()
    try:
        conn.execute("BEGIN IMMEDIATE")
        cur = conn.execute(
            """
            UPDATE inventory
            SET stock = stock - 1,
                orders_count = orders_count + 1,
                version = version + 1
            WHERE id = 1 AND stock > 0
            """
        )
        row = conn.execute(
            "SELECT stock, orders_count, version FROM inventory WHERE id = 1"
        ).fetchone()
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()

    state = {
        "stock": row["stock"],
        "orders_count": row["orders_count"],
        "version": row["version"],
    }
    return cur.rowcount > 0, state


def reset_state_sync() -> dict[str, int]:
    conn = get_db()
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            """
            UPDATE inventory
            SET stock = ?,
                orders_count = 0,
                version = version + 1
            WHERE id = 1
            """,
            (INITIAL_STOCK,),
        )
        row = conn.execute(
            "SELECT stock, orders_count, version FROM inventory WHERE id = 1"
        ).fetchone()
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()

    return {
        "stock": row["stock"],
        "orders_count": row["orders_count"],
        "version": row["version"],
    }


def broadcast_state(state: dict[str, int]) -> None:
    for queue in list(subscribers):
        if queue.full():
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
        try:
            queue.put_nowait(state)
        except asyncio.QueueFull:
            pass


@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    yield


app = FastAPI(title="Flash Sale API", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/api/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/state")
async def get_state() -> dict[str, int]:
    return await asyncio.to_thread(read_state_sync)


@app.post("/api/order")
async def create_order():
    success, state = await asyncio.to_thread(create_order_sync)
    if not success:
        return JSONResponse(
            status_code=400,
            content={"error": "Out of stock", **state},
        )

    broadcast_state(state)
    print(
        f"[ORDER] Stock: {state['stock']} | Orders: {state['orders_count']} | v{state['version']}",
        flush=True,
    )
    return state


@app.post("/api/reset")
async def reset_state() -> dict[str, int]:
    state = await asyncio.to_thread(reset_state_sync)
    broadcast_state(state)
    print(f"[RESET] Stock: {INITIAL_STOCK}, Orders: 0 | v{state['version']}", flush=True)
    return state


@app.get("/api/stream")
async def stream_state(request: Request) -> StreamingResponse:
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=16)
    subscribers.add(queue)

    async def event_generator():
        try:
            initial = await asyncio.to_thread(read_state_sync)
            yield f"data: {json.dumps(initial)}\n\n"
            while not await request.is_disconnected():
                try:
                    state = await asyncio.wait_for(queue.get(), timeout=15.0)
                    yield f"data: {json.dumps(state)}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            subscribers.discard(queue)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
