import asyncio
from contextlib import suppress
import json
from pathlib import Path

from arq.connections import ArqRedis
from arq.jobs import Job
from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from fastapi.responses import FileResponse, StreamingResponse
from sqlalchemy import select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import Settings, get_settings
from app.database import get_db_session
from app.models import (
    BtcCandle,
    DOWNLOADABLE_TASK_STATUSES,
    HnStory,
    Task,
    TaskStatus,
    utc_now,
)
from app.redis_ops import (
    arq_job_id,
    get_btc_cached_candles,
    get_btc_cached_latest,
    get_hn_cached_feed,
    list_online_workers,
    publish_cancel_signal,
    publish_update_event,
    set_btc_cached_candles,
    set_btc_cached_latest,
    set_cancel_flag,
    set_hn_cached_feed,
)
from app.web.events import UpdateBroadcaster
from app.schemas import (
    BtcCandleItem,
    BtcCandlesResponse,
    BtcLatestResponse,
    HnFeedResponse,
    HnStoryItem,
    TaskCreateRequest,
    TaskListResponse,
    TaskResponse,
    WorkerInfo,
    WorkersStatusResponse,
    has_any_active_task,
    is_safe_existing_output_file,
    serialize_btc_candle,
    serialize_hn_story,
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


def get_broadcaster(request: Request) -> UpdateBroadcaster:
    broadcaster: UpdateBroadcaster | None = getattr(request.app.state, "broadcaster", None)
    if broadcaster is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="即時推播服務尚未就緒",
        )
    return broadcaster


@router.get("/events")
async def stream_update_events(
    request: Request,
    broadcaster: UpdateBroadcaster = Depends(get_broadcaster),
) -> StreamingResponse:
    """Server-Sent Events (SSE) stream pushing real-time BTC / HN / Task updates."""
    queue = broadcaster.register_client()

    async def event_generator():
        try:
            yield ": connected\n\n"
            while not await request.is_disconnected():
                try:
                    payload = await asyncio.wait_for(queue.get(), timeout=15.0)
                    yield f"data: {payload}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            broadcaster.unregister_client(queue)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.get("/workers", response_model=WorkersStatusResponse)
async def get_online_workers(
    arq_pool: ArqRedis = Depends(get_arq_pool),
) -> WorkersStatusResponse:
    raw_workers = await list_online_workers(arq_pool)
    items = [WorkerInfo(**w) for w in raw_workers if w.get("worker_id")]
    return WorkersStatusResponse(online_count=len(items), workers=items)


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


@router.get("/feed/hn", response_model=HnFeedResponse)
async def get_hacker_news_feed(
    use_cache: bool = Query(
        default=False,
        description="true=優先從 Redis 快取讀取；false=每次直擊 PostgreSQL（供 JMeter 對照壓測）",
    ),
    limit: int = Query(default=20, ge=1, le=30),
    session: AsyncSession = Depends(get_db_session),
    arq_pool: ArqRedis = Depends(get_arq_pool),
    settings: Settings = Depends(get_settings),
) -> HnFeedResponse:
    if use_cache:
        cached_raw = await get_hn_cached_feed(arq_pool)
        if cached_raw:
            with suppress(Exception):
                doc = json.loads(cached_raw)
                raw_items = doc.get("items") or []
                sliced = [HnStoryItem(**it) for it in raw_items[:limit]]
                return HnFeedResponse(
                    source="redis_cache",
                    batch_version=int(doc.get("batch_version") or 0),
                    fetched_at=doc.get("fetched_at"),
                    refresh_interval_seconds=settings.HN_REFRESH_INTERVAL_SECONDS,
                    count=len(sliced),
                    items=sliced,
                )

    result = await session.execute(
        select(HnStory).order_by(HnStory.rank.asc()).limit(limit if not use_cache else 30)
    )
    rows = list(result.scalars().all())
    all_items = [serialize_hn_story(r) for r in rows]
    batch_ver = rows[0].batch_version if rows else 0
    fetched_at = rows[0].fetched_at if rows else None

    if use_cache and all_items:
        cache_doc = {
            "batch_version": batch_ver,
            "fetched_at": fetched_at.isoformat() if fetched_at else None,
            "items": [it.model_dump() for it in all_items],
        }
        cache_ttl = max(90, settings.HN_REFRESH_INTERVAL_SECONDS * 2)
        with suppress(Exception):
            await set_hn_cached_feed(
                arq_pool,
                json.dumps(cache_doc, ensure_ascii=False),
                ttl_seconds=cache_ttl,
            )
        sliced_items = all_items[:limit]
        return HnFeedResponse(
            source="postgresql_cache_miss",
            batch_version=batch_ver,
            fetched_at=fetched_at,
            refresh_interval_seconds=settings.HN_REFRESH_INTERVAL_SECONDS,
            count=len(sliced_items),
            items=sliced_items,
        )

    return HnFeedResponse(
        source="postgresql",
        batch_version=batch_ver,
        fetched_at=fetched_at,
        refresh_interval_seconds=settings.HN_REFRESH_INTERVAL_SECONDS,
        count=len(all_items),
        items=all_items,
    )


@router.get("/btc/latest", response_model=BtcLatestResponse)
async def get_btc_latest_price(
    use_cache: bool = Query(
        default=False,
        description="true=優先從 Redis 快取讀取；false=每次直擊 PostgreSQL（供 JMeter 長期壓測）",
    ),
    session: AsyncSession = Depends(get_db_session),
    arq_pool: ArqRedis = Depends(get_arq_pool),
    settings: Settings = Depends(get_settings),
) -> BtcLatestResponse:
    if use_cache:
        cached_raw = await get_btc_cached_latest(arq_pool)
        if cached_raw:
            with suppress(Exception):
                doc = json.loads(cached_raw)
                return BtcLatestResponse(
                    symbol=str(doc.get("symbol") or "BTC/USD"),
                    price=doc.get("price"),
                    open=doc.get("open"),
                    high=doc.get("high"),
                    low=doc.get("low"),
                    volume=doc.get("volume"),
                    candle_time=doc.get("candle_time"),
                    fetched_at=doc.get("fetched_at"),
                    exchange=doc.get("exchange"),
                    source="redis_cache",
                    refresh_interval_seconds=settings.BTC_REFRESH_INTERVAL_SECONDS,
                )

    result = await session.execute(
        select(BtcCandle).order_by(BtcCandle.bucket_time.desc()).limit(1)
    )
    row = result.scalars().first()
    if row is None:
        return BtcLatestResponse(
            symbol="BTC/USD",
            source="postgresql_empty",
            refresh_interval_seconds=settings.BTC_REFRESH_INTERVAL_SECONDS,
        )

    if use_cache:
        cache_doc = {
            "symbol": "BTC/USD",
            "price": row.close,
            "open": row.open,
            "high": row.high,
            "low": row.low,
            "volume": row.volume,
            "candle_time": row.bucket_time.isoformat(),
            "fetched_at": row.fetched_at.isoformat(),
            "exchange": row.exchange,
        }
        cache_ttl = max(90, settings.BTC_REFRESH_INTERVAL_SECONDS * 2)
        with suppress(Exception):
            await set_btc_cached_latest(
                arq_pool,
                json.dumps(cache_doc, ensure_ascii=False),
                ttl_seconds=cache_ttl,
            )
        return BtcLatestResponse(
            symbol="BTC/USD",
            price=row.close,
            open=row.open,
            high=row.high,
            low=row.low,
            volume=row.volume,
            candle_time=row.bucket_time,
            fetched_at=row.fetched_at,
            exchange=row.exchange,
            source="postgresql_cache_miss",
            refresh_interval_seconds=settings.BTC_REFRESH_INTERVAL_SECONDS,
        )

    return BtcLatestResponse(
        symbol="BTC/USD",
        price=row.close,
        open=row.open,
        high=row.high,
        low=row.low,
        volume=row.volume,
        candle_time=row.bucket_time,
        fetched_at=row.fetched_at,
        exchange=row.exchange,
        source="postgresql",
        refresh_interval_seconds=settings.BTC_REFRESH_INTERVAL_SECONDS,
    )


@router.get("/btc/candles", response_model=BtcCandlesResponse)
async def get_btc_candles(
    use_cache: bool = Query(
        default=False,
        description="true=優先從 Redis 快取讀取；false=每次直擊 PostgreSQL",
    ),
    limit: int = Query(default=60, ge=5, le=240),
    session: AsyncSession = Depends(get_db_session),
    arq_pool: ArqRedis = Depends(get_arq_pool),
    settings: Settings = Depends(get_settings),
) -> BtcCandlesResponse:
    if use_cache:
        cached_raw = await get_btc_cached_candles(arq_pool)
        if cached_raw:
            with suppress(Exception):
                doc = json.loads(cached_raw)
                raw_candles = doc.get("candles") or []
                sliced = [BtcCandleItem(**c) for c in raw_candles[-limit:]]
                return BtcCandlesResponse(
                    symbol=str(doc.get("symbol") or "BTC/USD"),
                    source="redis_cache",
                    exchange=doc.get("exchange"),
                    fetched_at=doc.get("fetched_at"),
                    refresh_interval_seconds=settings.BTC_REFRESH_INTERVAL_SECONDS,
                    count=len(sliced),
                    candles=sliced,
                )

    fetch_limit = max(limit, settings.BTC_CANDLES_LIMIT) if use_cache else limit
    result = await session.execute(
        select(BtcCandle).order_by(BtcCandle.bucket_time.desc()).limit(fetch_limit)
    )
    rows_desc = list(result.scalars().all())
    rows_asc = list(reversed(rows_desc))
    all_items = [serialize_btc_candle(r) for r in rows_asc]
    latest_row = rows_desc[0] if rows_desc else None

    if use_cache and all_items and latest_row is not None:
        cache_doc = {
            "symbol": "BTC/USD",
            "exchange": latest_row.exchange,
            "fetched_at": latest_row.fetched_at.isoformat(),
            "candles": [
                {
                    "candle_time": it.candle_time.isoformat(),
                    "open": it.open,
                    "high": it.high,
                    "low": it.low,
                    "close": it.close,
                    "volume": it.volume,
                    "exchange": it.exchange,
                    "fetched_at": it.fetched_at.isoformat(),
                }
                for it in all_items
            ],
        }
        cache_ttl = max(90, settings.BTC_REFRESH_INTERVAL_SECONDS * 2)
        with suppress(Exception):
            await set_btc_cached_candles(
                arq_pool,
                json.dumps(cache_doc, ensure_ascii=False),
                ttl_seconds=cache_ttl,
            )
        sliced_items = all_items[-limit:]
        return BtcCandlesResponse(
            symbol="BTC/USD",
            source="postgresql_cache_miss",
            exchange=latest_row.exchange,
            fetched_at=latest_row.fetched_at,
            refresh_interval_seconds=settings.BTC_REFRESH_INTERVAL_SECONDS,
            count=len(sliced_items),
            candles=sliced_items,
        )

    return BtcCandlesResponse(
        symbol="BTC/USD",
        source="postgresql",
        exchange=latest_row.exchange if latest_row else None,
        fetched_at=latest_row.fetched_at if latest_row else None,
        refresh_interval_seconds=settings.BTC_REFRESH_INTERVAL_SECONDS,
        count=len(all_items),
        candles=all_items,
    )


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
        with suppress(Exception):
            await publish_update_event(arq_pool, "task", task_id=task.id, status=task.status)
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
        with suppress(Exception):
            await publish_update_event(arq_pool, "task", task_id=task_id, status=TaskStatus.CANCELLED.value)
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
            await publish_update_event(arq_pool, "task", task_id=task_id, status=TaskStatus.CANCELLING.value)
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
