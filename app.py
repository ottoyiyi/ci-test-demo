import os
import sqlite3
import tempfile
from flask import Flask, jsonify, render_template

app = Flask(__name__)
DB_PATH = os.environ.get("DB_PATH", os.path.join(tempfile.gettempdir(), "store.db"))


def get_db():
    conn = sqlite3.connect(DB_PATH, timeout=10, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 10000")
    return conn


def init_db():
    conn = get_db()
    try:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS inventory (
                id INTEGER PRIMARY KEY,
                stock INTEGER NOT NULL CHECK (stock >= 0),
                orders_count INTEGER NOT NULL CHECK (orders_count >= 0)
            )
        """)
        if conn.execute("SELECT COUNT(*) FROM inventory").fetchone()[0] == 0:
            conn.execute("INSERT INTO inventory (id, stock, orders_count) VALUES (1, 5, 0)")
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


init_db()


@app.route("/")
def index():
    conn = get_db()
    try:
        row = conn.execute("SELECT stock, orders_count FROM inventory WHERE id = 1").fetchone()
        return render_template("index.html", stock=row["stock"], orders_count=row["orders_count"])
    finally:
        conn.close()


@app.route("/api/state", methods=["GET"])
def get_state():
    conn = get_db()
    try:
        row = conn.execute("SELECT stock, orders_count FROM inventory WHERE id = 1").fetchone()
        return jsonify({"stock": row["stock"], "orders_count": row["orders_count"]})
    finally:
        conn.close()


@app.route("/api/order", methods=["POST"])
def create_order():
    conn = get_db()
    try:
        conn.execute("BEGIN IMMEDIATE")
        cur = conn.execute(
            """
            UPDATE inventory
            SET stock = stock - 1, orders_count = orders_count + 1
            WHERE id = 1 AND stock > 0
            """
        )
        row = conn.execute(
            "SELECT stock, orders_count FROM inventory WHERE id = 1"
        ).fetchone()
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()

    if cur.rowcount == 0:
        return jsonify({
            "error": "Out of stock",
            "stock": row["stock"],
            "orders_count": row["orders_count"],
        }), 400

    print(f"[ORDER] Stock: {row['stock']} | Orders: {row['orders_count']}", flush=True)
    return jsonify({"stock": row["stock"], "orders_count": row["orders_count"]})


@app.route("/api/reset", methods=["POST"])
def reset_state():
    conn = get_db()
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("UPDATE inventory SET stock = 5, orders_count = 0 WHERE id = 1")
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()

    print("[RESET] Stock: 5, Orders: 0", flush=True)
    return jsonify({"stock": 5, "orders_count": 0})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, threaded=True)
