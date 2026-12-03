import asyncio
from contextlib import suppress
from dataclasses import dataclass, field
import logging
from typing import Any

from redis.asyncio import Redis

from app.redis_ops import CANCEL_CHANNEL

logger = logging.getLogger("crawler.cancel")


@dataclass
class ActiveTaskHandle:
    task_id: str
    root_task: asyncio.Task[Any]
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)
    child_tasks: set[asyncio.Task[Any]] = field(default_factory=set)

    def trigger_cancel(self) -> None:
        self.cancel_event.set()
        for child in list(self.child_tasks):
            if not child.done():
                child.cancel()
        if not self.root_task.done():
            self.root_task.cancel()


class ActiveTaskRegistry:
    """In-memory map of currently RUNNING tasks on this worker process."""

    def __init__(self) -> None:
        self._active: dict[str, ActiveTaskHandle] = {}

    def register(self, task_id: str, root_task: asyncio.Task[Any]) -> ActiveTaskHandle:
        handle = ActiveTaskHandle(task_id=task_id, root_task=root_task)
        self._active[task_id] = handle
        return handle

    def unregister(self, task_id: str) -> None:
        self._active.pop(task_id, None)

    def cancel_if_active(self, task_id: str) -> bool:
        handle = self._active.get(task_id)
        if handle is None:
            return False
        logger.info("Actively interrupting running task %s and %d child coroutines", task_id, len(handle.child_tasks))
        handle.trigger_cancel()
        return True


async def cancel_subscriber_loop(
    redis_url: str,
    registry: ActiveTaskRegistry,
    stop_event: asyncio.Event,
) -> None:
    """Background coroutine subscribing to Redis Pub/Sub cancel channel."""
    while not stop_event.is_set():
        redis_client: Redis | None = None
        pubsub = None
        try:
            redis_client = Redis.from_url(redis_url, decode_responses=True)
            pubsub = redis_client.pubsub()
            await pubsub.subscribe(CANCEL_CHANNEL)
            logger.info("Subscribed to Redis Pub/Sub channel '%s'", CANCEL_CHANNEL)

            while not stop_event.is_set():
                message = await pubsub.get_message(
                    ignore_subscribe_messages=True,
                    timeout=1.0,
                )
                if message and message.get("type") == "message":
                    raw_data = message.get("data")
                    if raw_data:
                        task_id = str(raw_data).strip()
                        registry.cancel_if_active(task_id)
        except asyncio.CancelledError:
            break
        except Exception:
            logger.exception("Redis Pub/Sub listener connection error; reconnecting in 1s...")
            with suppress(asyncio.TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=1.0)
        finally:
            if pubsub is not None:
                with suppress(Exception):
                    await pubsub.unsubscribe(CANCEL_CHANNEL)
                with suppress(Exception):
                    await pubsub.close()
            if redis_client is not None:
                with suppress(Exception):
                    await redis_client.aclose()
