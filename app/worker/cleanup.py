import asyncio
from contextlib import suppress
from datetime import timedelta
import logging
from pathlib import Path
import time

from redis.asyncio import Redis
from sqlalchemy import select, update

from app.database import get_session_factory
from app.models import Task, TaskStatus, utc_now
from app.redis_ops import has_task_lease, is_task_cancelled
from app.worker.crawler import safe_unlink

logger = logging.getLogger("crawler.cleanup")


async def cleanup_expired_files_once(output_dir: str, retention_hours: int) -> int:
    base_dir = Path(output_dir)
    if not base_dir.is_dir():
        return 0

    cutoff = time.time() - (retention_hours * 3600)
    removed = 0
    session_factory = get_session_factory()

    for entry in base_dir.glob("*.txt"):
        try:
            mtime = entry.stat().st_mtime
        except OSError:
            continue

        if mtime >= cutoff:
            continue

        file_str = str(entry)
        safe_unlink(entry)
        removed += 1

        async with session_factory() as session:
            await session.execute(
                update(Task)
                .where(Task.file_path == file_str)
                .values(file_path=None, updated_at=utc_now())
            )
            await session.commit()

    if removed > 0:
        logger.info("Cleaned up %d expired output .txt file(s) (>%dh).", removed, retention_hours)
    return removed


async def recover_orphan_tasks_once(redis: Redis, output_dir: str) -> int:
    """Recover tasks stuck in RUNNING/CANCELLING if a worker crashed unexpectedly."""
    stale_cutoff = utc_now() - timedelta(seconds=60)
    session_factory = get_session_factory()
    recovered = 0

    async with session_factory() as session:
        result = await session.execute(
            select(Task).where(
                Task.status.in_([TaskStatus.RUNNING.value, TaskStatus.CANCELLING.value]),
                Task.updated_at < stale_cutoff,
            )
        )
        candidates = list(result.scalars().all())

        for task in candidates:
            if await has_task_lease(redis, task.id):
                continue

            tmp_path = Path(output_dir) / f"task_{task.id}.tmp.txt"
            safe_unlink(tmp_path)

            was_cancelled = (
                task.status == TaskStatus.CANCELLING.value
                or await is_task_cancelled(redis, task.id)
            )
            new_status = (
                TaskStatus.CANCELLED.value if was_cancelled else TaskStatus.FAILED.value
            )
            reason = (
                "任務取消期間 Worker 重啟，已完成狀態回收與清理"
                if was_cancelled
                else "Worker 非預期重啟，系統自動回收孤兒任務"
            )
            task.status = new_status
            task.file_path = None
            task.error_message = reason
            task.updated_at = utc_now()
            recovered += 1

        if recovered > 0:
            await session.commit()
            logger.warning("Recovered %d orphaned RUNNING/CANCELLING task(s).", recovered)

    return recovered


async def maintenance_loop(
    redis: Redis,
    output_dir: str,
    retention_hours: int,
    stop_event: asyncio.Event,
) -> None:
    tick = 0
    while not stop_event.is_set():
        try:
            await recover_orphan_tasks_once(redis, output_dir)
            if tick % 30 == 0:
                await cleanup_expired_files_once(output_dir, retention_hours)
            tick += 1
        except asyncio.CancelledError:
            break
        except Exception:
            logger.exception("Error in worker maintenance loop.")

        with suppress(asyncio.TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=30.0)
