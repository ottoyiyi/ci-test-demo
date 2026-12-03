from redis.asyncio import Redis

CANCEL_CHANNEL = "task:cancel_channel"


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
