import asyncio
from contextlib import suppress
from datetime import datetime, timedelta, timezone
import json
import logging
from typing import Any
from urllib.request import Request, urlopen

from redis.asyncio import Redis
from sqlalchemy import delete, select

from app.config import Settings
from app.database import get_session_factory
from app.models import BtcCandle, utc_now
from app.redis_ops import (
    publish_update_event,
    set_btc_cached_candles,
    set_btc_cached_latest,
    try_acquire_btc_refresh_lock,
)

logger = logging.getLogger("crawler.btc_feed")

USER_AGENT = "AsyncCrawlerBtcFeed/1.0 (+https://github.com)"


def _http_get_json(url: str, timeout_sec: float = 10.0) -> Any:
    req = Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
    with urlopen(req, timeout=timeout_sec) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _fetch_kraken_1m(limit: int, timeout_sec: float) -> tuple[str, list[dict[str, Any]]]:
    data = _http_get_json(
        "https://api.kraken.com/0/public/OHLC?pair=XBTUSD&interval=1",
        timeout_sec=timeout_sec,
    )
    if data.get("error"):
        raise RuntimeError(f"Kraken error: {data['error']}")
    result = data.get("result") or {}
    rows = None
    for key, val in result.items():
        if key != "last" and isinstance(val, list):
            rows = val
            break
    if not rows:
        raise RuntimeError("Kraken returned empty OHLC list")

    candles: list[dict[str, Any]] = []
    for row in rows[-limit:]:
        ts = int(row[0])
        candles.append(
            {
                "bucket_time": datetime.fromtimestamp(ts, tz=timezone.utc),
                "open": float(row[1]),
                "high": float(row[2]),
                "low": float(row[3]),
                "close": float(row[4]),
                "volume": float(row[6]),
            }
        )
    candles.sort(key=lambda c: c["bucket_time"])
    return "kraken", candles


def _fetch_coinbase_1m(limit: int, timeout_sec: float) -> tuple[str, list[dict[str, Any]]]:
    rows = _http_get_json(
        "https://api.exchange.coinbase.com/products/BTC-USD/candles?granularity=60",
        timeout_sec=timeout_sec,
    )
    if not isinstance(rows, list) or not rows:
        raise RuntimeError("Coinbase returned empty candles list")

    candles: list[dict[str, Any]] = []
    for row in rows[:limit]:
        # Coinbase format: [time, low, high, open, close, volume]
        ts = int(row[0])
        candles.append(
            {
                "bucket_time": datetime.fromtimestamp(ts, tz=timezone.utc),
                "open": float(row[3]),
                "high": float(row[2]),
                "low": float(row[1]),
                "close": float(row[4]),
                "volume": float(row[5]),
            }
        )
    candles.sort(key=lambda c: c["bucket_time"])
    return "coinbase", candles


def _fetch_binance_1m(limit: int, timeout_sec: float) -> tuple[str, list[dict[str, Any]]]:
    rows = _http_get_json(
        f"https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval=1m&limit={limit}",
        timeout_sec=timeout_sec,
    )
    if not isinstance(rows, list) or not rows:
        raise RuntimeError("Binance returned empty klines list")

    candles: list[dict[str, Any]] = []
    for row in rows:
        ts_sec = int(row[0]) / 1000.0
        candles.append(
            {
                "bucket_time": datetime.fromtimestamp(ts_sec, tz=timezone.utc),
                "open": float(row[1]),
                "high": float(row[2]),
                "low": float(row[3]),
                "close": float(row[4]),
                "volume": float(row[5]),
            }
        )
    candles.sort(key=lambda c: c["bucket_time"])
    return "binance", candles


def fetch_btc_candles_sync(
    limit: int = 60,
    timeout_sec: float = 10.0,
) -> tuple[str, list[dict[str, Any]]]:
    providers = (
        ("kraken", _fetch_kraken_1m),
        ("coinbase", _fetch_coinbase_1m),
        ("binance", _fetch_binance_1m),
    )
    errors: list[str] = []
    for name, fn in providers:
        try:
            return fn(limit, timeout_sec)
        except Exception as exc:
            errors.append(f"{name}: {exc}")
            logger.warning("BTC feed fetch failed from %s: %s", name, exc)
    raise RuntimeError("All BTC public exchanges failed: " + " | ".join(errors))


async def refresh_btc_feed_once(
    redis: Redis,
    worker_id: str,
    settings: Settings,
) -> float | None:
    lock_ttl = max(10, settings.BTC_REFRESH_INTERVAL_SECONDS - 5)
    if not await try_acquire_btc_refresh_lock(redis, worker_id, ttl_seconds=lock_ttl):
        return None

    limit = max(10, settings.BTC_CANDLES_LIMIT)
    exchange, candles = await asyncio.to_thread(fetch_btc_candles_sync, limit, 10.0)
    if not candles:
        logger.warning("BTC feed returned 0 candles; keeping previous SQL data.")
        return None

    now = utc_now()
    cutoff = now - timedelta(hours=max(1, settings.BTC_RETENTION_HOURS))
    session_factory = get_session_factory()

    async with session_factory() as session:
        for item in candles:
            await session.merge(
                BtcCandle(
                    bucket_time=item["bucket_time"],
                    open=item["open"],
                    high=item["high"],
                    low=item["low"],
                    close=item["close"],
                    volume=item["volume"],
                    exchange=exchange,
                    fetched_at=now,
                )
            )
        await session.execute(
            delete(BtcCandle).where(BtcCandle.bucket_time < cutoff)
        )
        await session.commit()

        result = await session.execute(
            select(BtcCandle)
            .order_by(BtcCandle.bucket_time.desc())
            .limit(limit)
        )
        stored_desc = list(result.scalars().all())

    if not stored_desc:
        return None

    latest_row = stored_desc[0]
    stored_asc = list(reversed(stored_desc))
    cache_ttl = max(90, settings.BTC_REFRESH_INTERVAL_SECONDS * 2)

    latest_doc = {
        "symbol": "BTC/USD",
        "price": latest_row.close,
        "open": latest_row.open,
        "high": latest_row.high,
        "low": latest_row.low,
        "volume": latest_row.volume,
        "candle_time": latest_row.bucket_time.isoformat(),
        "fetched_at": latest_row.fetched_at.isoformat(),
        "exchange": latest_row.exchange,
    }
    candles_doc = {
        "symbol": "BTC/USD",
        "exchange": latest_row.exchange,
        "fetched_at": latest_row.fetched_at.isoformat(),
        "candles": [
            {
                "candle_time": row.bucket_time.isoformat(),
                "open": row.open,
                "high": row.high,
                "low": row.low,
                "close": row.close,
                "volume": row.volume,
                "exchange": row.exchange,
                "fetched_at": row.fetched_at.isoformat(),
            }
            for row in stored_asc
        ],
    }

    await set_btc_cached_latest(
        redis,
        json.dumps(latest_doc, ensure_ascii=False),
        ttl_seconds=cache_ttl,
    )
    await set_btc_cached_candles(
        redis,
        json.dumps(candles_doc, ensure_ascii=False),
        ttl_seconds=cache_ttl,
    )
    with suppress(Exception):
        await publish_update_event(
            redis,
            "btc",
            price=latest_row.close,
            exchange=exchange,
        )
    logger.info(
        "Refreshed BTC/USD from %s: latest=$%.2f (%d candles stored in SQL & Redis)",
        exchange,
        latest_row.close,
        len(stored_asc),
    )
    return latest_row.close


async def btc_feed_refresh_loop(
    redis: Redis,
    worker_id: str,
    settings: Settings,
    stop_event: asyncio.Event,
) -> None:
    interval = max(15, settings.BTC_REFRESH_INTERVAL_SECONDS)
    logger.info("Started periodic BTC/USD 1m feed loop (interval=%ds)", interval)
    while not stop_event.is_set():
        try:
            await refresh_btc_feed_once(
                redis=redis,
                worker_id=worker_id,
                settings=settings,
            )
        except asyncio.CancelledError:
            break
        except Exception:
            logger.exception("Error refreshing BTC/USD feed; will retry next cycle.")

        with suppress(asyncio.TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=float(interval))
