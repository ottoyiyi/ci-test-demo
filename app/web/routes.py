from contextlib import suppress
from pathlib import Path

from arq.connections import ArqRedis
from arq.jobs import Job
from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from fastapi.responses import FileResponse
from sqlalchemy import select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import Settings, get_settings
from app.database import get_db_session
from app.models import (
    DOWNLOADABLE_TASK_STATUSES,
    Task,
    TaskStatus,
    utc_now,
)
from app.redis_ops import (
    arq_job_id,
    publish_cancel_signal,
    set_cancel_flag,
)
from app.schemas import (
    TaskCreateRequest,
    TaskListResponse,
    TaskResponse,
    has_any_active_task,
    is_safe_existing_output_file,
    serialize_task,
)
from app.security import URLValidationError, validate_urls_batch

router = APIRouter(prefix="/api", tags=["tasks"])


def get_arq_pool(request: Request) -> ArqRedis:
    pool: ArqRedis | None = getattr(request.app.state, "arq_pool", None)
    if pool is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Redis 佇列連線尚未就緒",
        )
    return pool


@router.get("/health")
async def health_check(
    session: AsyncSession = Depends(get_db_session),
    arq_pool: ArqRedis = Depends(get_arq_pool),
) -> dict[str, str]:
    try:
        await session.execute(text("SELECT 1"))
        await arq_pool.ping()
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Service dependency unhealthy: {exc}",
        ) from exc
    return {"status": "ok", "db": "ok", "redis": "ok"}


@router.post("/tasks", response_model=TaskResponse, status_code=status.HTTP_201_CREATED)
async def create_task(
    payload: TaskCreateRequest,
    session: AsyncSession = Depends(get_db_session),
    arq_pool: ArqRedis = Depends(get_arq_pool),
    settings: Settings = Depends(get_settings),
) -> TaskResponse:
    try:
        validated_urls = await validate_urls_batch(
            payload.urls,
            max_urls=settings.MAX_URLS_PER_TASK,
            resolve_dns=settings.SSRF_DNS_CHECK,
        )
    except URLValidationError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        ) from exc

    urls_metadata = [
        {"url": u, "status": TaskStatus.PENDING.value, "error": None}
        for u in validated_urls
    ]
    task = Task(
        status=TaskStatus.PENDING.value,
        total_urls=len(validated_urls),
        completed_urls=0,
        failed_urls=0,
        urls_json=urls_metadata,
    )
    session.add(task)
    await session.commit()
    await session.refresh(task)

    try:
        await arq_pool.enqueue_job(
            "crawl_task",
            task.id,
            _job_id=arq_job_id(task.id),
        )
    except Exception as exc:
        task.status = TaskStatus.FAILED.value
        task.error_message = f"推入 Redis 任務佇列失敗: {exc}"
        await session.commit()
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="無法將任務推入背景佇列，請稍後再試",
        ) from exc

    return serialize_task(task, settings.OUTPUT_DIR)


@router.get("/tasks", response_model=TaskListResponse)
async def list_tasks(
    limit: int = Query(default=50, ge=1, le=200),
    session: AsyncSession = Depends(get_db_session),
    settings: Settings = Depends(get_settings),
) -> TaskListResponse:
    result = await session.execute(
        select(Task).order_by(Task.created_at.desc()).limit(limit)
    )
    rows = list(result.scalars().all())
    items = [serialize_task(t, settings.OUTPUT_DIR) for t in rows]
    return TaskListResponse(
        tasks=items,
        has_active=has_any_active_task(items),
    )


@router.get("/tasks/{task_id}", response_model=TaskResponse)
async def get_task(
    task_id: str,
    session: AsyncSession = Depends(get_db_session),
    settings: Settings = Depends(get_settings),
) -> TaskResponse:
    task = await session.get(Task, task_id)
    if task is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="找不到指定的任務",
        )
    return serialize_task(task, settings.OUTPUT_DIR)


@router.post("/tasks/{task_id}/cancel", response_model=TaskResponse)
async def cancel_task(
    task_id: str,
    session: AsyncSession = Depends(get_db_session),
    arq_pool: ArqRedis = Depends(get_arq_pool),
    settings: Settings = Depends(get_settings),
) -> TaskResponse:
    task = await session.get(Task, task_id)
    if task is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="找不到指定的任務",
        )

    if task.status in {TaskStatus.CANCELLED.value, TaskStatus.CANCELLING.value}:
        return serialize_task(task, settings.OUTPUT_DIR)

    if task.status in {
        TaskStatus.COMPLETED.value,
        TaskStatus.PARTIAL_SUCCESS.value,
        TaskStatus.FAILED.value,
    }:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"任務已結束（目前狀態: {task.status}），無法取消",
        )

    # 1. 先寫入 Redis 取消標記，確保即使 Worker 剛好在微秒間取件也能立即攔截
    await set_cancel_flag(
        arq_pool,
        task_id,
        ttl_seconds=settings.CANCEL_FLAG_TTL_SECONDS,
    )

    now = utc_now()
    cancelled_urls_json = [
        {**item, "status": TaskStatus.CANCELLED.value}
        if item.get("status") == TaskStatus.PENDING.value
        else item
        for item in (task.urls_json or [])
    ]

    # 2. 優先嘗試將佇列等待中 (PENDING) 的任務原子更新為 CANCELLED
    pending_update = await session.execute(
        update(Task)
        .where(Task.id == task_id, Task.status == TaskStatus.PENDING.value)
        .values(
            status=TaskStatus.CANCELLED.value,
            urls_json=cancelled_urls_json,
            error_message="任務於佇列等待期間已取消",
            updated_at=now,
        )
    )
    if (pending_update.rowcount or 0) > 0:
        await session.commit()
        with suppress(Exception):
            job = Job(job_id=arq_job_id(task_id), redis=arq_pool)
            await job.abort(timeout=0)
        await publish_cancel_signal(arq_pool, task_id)
        await session.refresh(task)
        return serialize_task(task, settings.OUTPUT_DIR)

    # 3. 若已進入執行中 (RUNNING)，原子更新為 CANCELLING 並透過 Pub/Sub 即時廣播中斷
    running_update = await session.execute(
        update(Task)
        .where(Task.id == task_id, Task.status == TaskStatus.RUNNING.value)
        .values(
            status=TaskStatus.CANCELLING.value,
            updated_at=now,
        )
    )
    await session.commit()

    if (running_update.rowcount or 0) > 0:
        await publish_cancel_signal(arq_pool, task_id)
        with suppress(Exception):
            job = Job(job_id=arq_job_id(task_id), redis=arq_pool)
            await job.abort(timeout=0)

    await session.refresh(task)
    return serialize_task(task, settings.OUTPUT_DIR)


@router.get("/tasks/{task_id}/download")
async def download_task_output(
    task_id: str,
    session: AsyncSession = Depends(get_db_session),
    settings: Settings = Depends(get_settings),
) -> FileResponse:
    task = await session.get(Task, task_id)
    if task is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="找不到指定的任務",
        )

    if task.status not in DOWNLOADABLE_TASK_STATUSES:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"目前任務狀態 ({task.status}) 不支援檔案下載",
        )

    if not is_safe_existing_output_file(task.file_path, settings.OUTPUT_DIR):
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="輸出檔案不存在或已超過保存期限被自動清理",
        )

    assert task.file_path is not None
    resolved_path = Path(task.file_path).resolve()
    return FileResponse(
        path=str(resolved_path),
        media_type="text/plain; charset=utf-8",
        filename=f"crawl_task_{task.id[:8]}.txt",
    )
