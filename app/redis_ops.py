import json
from typing import Any

from redis.asyncio import Redis

CANCEL_CHANNEL = "task:cancel_channel"
UPDATES_CHANNEL = "events:updates"
HN_FEED_CACHE_KEY = "hn:feed:latest"
HN_REFRESH_LOCK_KEY = "hn:feed:refresh_lock"
BTC_LATEST_CACHE_KEY = "btc:price:latest"
BTC_CANDLES_CACHE_KEY = "btc:candles:latest"
BTC_REFRESH_LOCK_KEY = "btc:feed:refresh_lock"


def cancel_flag_key(task_id: str) -> str:
    return f"task:cancel:{task_id}"


def task_lease_key(task_id: str) -> str:
    return f"task:lease:{task_id}"


def arq_job_id(task_id: str) -> str:
    return f"crawl:{task_id}"


async def set_cancel_flag(redis: Redis, task_id: str, ttl_seconds: int = 86400) -> None:
    await redis.set(cancel_flag_key(task_id), "1", ex=ttl_seconds)


async def is_task_cancelled(redis: Redis, task_id: str) -> bool:
    return bool(await redis.exists(cancel_flag_key(task_id)))


async def publish_cancel_signal(redis: Redis, task_id: str) -> int:
    return int(await redis.publish(CANCEL_CHANNEL, task_id))


async def publish_update_event(redis: Redis, event_type: str, **extra: Any) -> int:
    payload = json.dumps({"type": event_type, **extra}, ensure_ascii=False)
    return int(await redis.publish(UPDATES_CHANNEL, payload))


async def refresh_task_lease(
    redis: Redis,
    task_id: str,
    worker_id: str,
    ttl_seconds: int = 30,
) -> None:
    await redis.set(task_lease_key(task_id), worker_id, ex=ttl_seconds)


async def release_task_lease(redis: Redis, task_id: str) -> None:
    await redis.delete(task_lease_key(task_id))


async def has_task_lease(redis: Redis, task_id: str) -> bool:
    return bool(await redis.exists(task_lease_key(task_id)))


async def set_hn_cached_feed(
    redis: Redis,
    payload_json: str,
    ttl_seconds: int = 90,
) -> None:
    await redis.set(HN_FEED_CACHE_KEY, payload_json, ex=ttl_seconds)


async def get_hn_cached_feed(redis: Redis) -> str | None:
    raw = await redis.get(HN_FEED_CACHE_KEY)
    if raw is None:
        return None
    if isinstance(raw, bytes):
        return raw.decode("utf-8")
    return str(raw)


async def try_acquire_hn_refresh_lock(
    redis: Redis,
    worker_id: str,
    ttl_seconds: int = 50,
) -> bool:
    acquired = await redis.set(HN_REFRESH_LOCK_KEY, worker_id, nx=True, ex=ttl_seconds)
    return bool(acquired)


async def set_btc_cached_latest(
    redis: Redis,
    payload_json: str,
    ttl_seconds: int = 90,
) -> None:
    await redis.set(BTC_LATEST_CACHE_KEY, payload_json, ex=ttl_seconds)


async def get_btc_cached_latest(redis: Redis) -> str | None:
    raw = await redis.get(BTC_LATEST_CACHE_KEY)
    if raw is None:
        return None
    if isinstance(raw, bytes):
        return raw.decode("utf-8")
    return str(raw)


async def set_btc_cached_candles(
    redis: Redis,
    payload_json: str,
    ttl_seconds: int = 90,
) -> None:
    await redis.set(BTC_CANDLES_CACHE_KEY, payload_json, ex=ttl_seconds)


async def get_btc_cached_candles(redis: Redis) -> str | None:
    raw = await redis.get(BTC_CANDLES_CACHE_KEY)
    if raw is None:
        return None
    if isinstance(raw, bytes):
        return raw.decode("utf-8")
    return str(raw)


async def try_acquire_btc_refresh_lock(
    redis: Redis,
    worker_id: str,
    ttl_seconds: int = 50,
) -> bool:
    acquired = await redis.set(BTC_REFRESH_LOCK_KEY, worker_id, nx=True, ex=ttl_seconds)
    return bool(acquired)
