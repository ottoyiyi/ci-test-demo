import asyncio
from contextlib import suppress
import logging
import socket
from typing import Any
import uuid

from redis.asyncio import Redis

from app.config import get_settings
from app.database import close_db, init_db
from app.worker.browser import BrowserManager
from app.worker.cancel_sub import ActiveTaskRegistry, cancel_subscriber_loop
from app.worker.cleanup import maintenance_loop
from app.worker.crawler import execute_crawl_task
from app.worker.btc_feed import btc_feed_refresh_loop
from app.worker.hn_feed import hn_feed_refresh_loop

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("crawler.worker.main")

_settings = get_settings()


async def crawl_task(ctx: dict[str, Any], task_id: str) -> str:
    browser_mgr: BrowserManager = ctx["browser_mgr"]
    registry: ActiveTaskRegistry = ctx["registry"]
    redis_client: Redis = ctx["redis"]
    worker_id: str = ctx["worker_id"]
    return await execute_crawl_task(
        task_id=task_id,
        browser_mgr=browser_mgr,
        registry=registry,
        redis=redis_client,
        worker_id=worker_id,
    )


async def startup(ctx: dict[str, Any]) -> None:
    settings = get_settings()
    await init_db()

    worker_id = f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"
    browser_mgr = BrowserManager(
        max_concurrent_pages=settings.MAX_CONCURRENT_PAGES,
        recycle_after_tasks=settings.BROWSER_RECYCLE_AFTER_TASKS,
    )
    await browser_mgr.start()

    registry = ActiveTaskRegistry()
    stop_event = asyncio.Event()

    cancel_sub_task = asyncio.create_task(
        cancel_subscriber_loop(
            redis_url=settings.REDIS_URL,
            registry=registry,
            stop_event=stop_event,
        )
    )
    maint_task = asyncio.create_task(
        maintenance_loop(
            redis=ctx["redis"],
            output_dir=settings.OUTPUT_DIR,
            retention_hours=settings.FILE_RETENTION_HOURS,
            stop_event=stop_event,
        )
    )
    hn_feed_task: asyncio.Task[Any] | None = None
    if settings.HN_FEED_ENABLED:
        hn_feed_task = asyncio.create_task(
            hn_feed_refresh_loop(
                browser_mgr=browser_mgr,
                redis=ctx["redis"],
                worker_id=worker_id,
                settings=settings,
                stop_event=stop_event,
            )
        )
    btc_feed_task: asyncio.Task[Any] | None = None
    if settings.BTC_FEED_ENABLED:
        btc_feed_task = asyncio.create_task(
            btc_feed_refresh_loop(
                redis=ctx["redis"],
                worker_id=worker_id,
                settings=settings,
                stop_event=stop_event,
            )
        )

    ctx["worker_id"] = worker_id
    ctx["browser_mgr"] = browser_mgr
    ctx["registry"] = registry
    ctx["stop_event"] = stop_event
    ctx["cancel_sub_task"] = cancel_sub_task
    ctx["maint_task"] = maint_task
    ctx["hn_feed_task"] = hn_feed_task
    ctx["btc_feed_task"] = btc_feed_task
    logger.info(
        "Worker %s started (max_concurrent_pages=%d, worker_concurrent_tasks=%d, recycle_after=%d)",
        worker_id,
        settings.MAX_CONCURRENT_PAGES,
        settings.WORKER_CONCURRENT_TASKS,
        settings.BROWSER_RECYCLE_AFTER_TASKS,
    )


async def shutdown(ctx: dict[str, Any]) -> None:
    stop_event: asyncio.Event | None = ctx.get("stop_event")
    if stop_event is not None:
        stop_event.set()

    for bg_key in ("cancel_sub_task", "maint_task", "hn_feed_task", "btc_feed_task"):
        bg_task: asyncio.Task[Any] | None = ctx.get(bg_key)
        if bg_task is not None:
            bg_task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await bg_task

    browser_mgr: BrowserManager | None = ctx.get("browser_mgr")
    if browser_mgr is not None:
        await browser_mgr.shutdown()

    await close_db()
    logger.info("Worker shut down gracefully.")


class WorkerSettings:
    functions = [crawl_task]
    redis_settings = _settings.arq_redis_settings
    on_startup = startup
    on_shutdown = shutdown
    max_jobs = max(1, _settings.WORKER_CONCURRENT_TASKS)
    job_timeout = _settings.TASK_TIMEOUT_SECONDS
    max_tries = 2
    allow_abort_jobs = True
    health_check_interval = 30
