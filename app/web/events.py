import asyncio
from contextlib import suppress
import logging

from redis.asyncio import Redis

from app.redis_ops import UPDATES_CHANNEL

logger = logging.getLogger("crawler.web.events")


class UpdateBroadcaster:
    """Single Redis Pub/Sub subscriber that fans out real-time update events to SSE clients."""

    def __init__(self) -> None:
        self._clients: set[asyncio.Queue[str]] = set()
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    def register_client(self) -> asyncio.Queue[str]:
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=32)
        self._clients.add(queue)
        return queue

    def unregister_client(self, queue: asyncio.Queue[str]) -> None:
        self._clients.discard(queue)

    def broadcast_local(self, payload: str) -> None:
        for queue in list(self._clients):
            if queue.full():
                with suppress(asyncio.QueueEmpty):
                    queue.get_nowait()
            with suppress(asyncio.QueueFull):
                queue.put_nowait(payload)

    def start(self, redis_url: str) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop_event.clear()
        self._task = asyncio.create_task(self._subscriber_loop(redis_url))

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task is not None:
            self._task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await self._task
            self._task = None
        self._clients.clear()

    async def _subscriber_loop(self, redis_url: str) -> None:
        while not self._stop_event.is_set():
            redis_client: Redis | None = None
            pubsub = None
            try:
                redis_client = Redis.from_url(redis_url, decode_responses=True)
                pubsub = redis_client.pubsub()
                await pubsub.subscribe(UPDATES_CHANNEL)
                logger.info("Web SSE broadcaster subscribed to '%s'", UPDATES_CHANNEL)

                while not self._stop_event.is_set():
                    message = await pubsub.get_message(
                        ignore_subscribe_messages=True,
                        timeout=1.0,
                    )
                    if message and message.get("type") == "message":
                        raw = message.get("data")
                        if raw:
                            self.broadcast_local(str(raw))
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("SSE Redis subscriber error; reconnecting in 1s...")
                with suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(self._stop_event.wait(), timeout=1.0)
            finally:
                if pubsub is not None:
                    with suppress(Exception):
                        await pubsub.unsubscribe(UPDATES_CHANNEL)
                    with suppress(Exception):
                        await pubsub.close()
                if redis_client is not None:
                    with suppress(Exception):
                        await redis_client.aclose()
