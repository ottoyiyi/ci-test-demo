import asyncio
from contextlib import suppress
from dataclasses import dataclass
import logging
import os
from pathlib import Path
import re
from urllib.parse import urlsplit

import aiofiles
from playwright.async_api import (
    Browser,
    BrowserContext,
    Error as PlaywrightError,
    Page,
    Route,
    TimeoutError as PlaywrightTimeoutError,
)
from redis.asyncio import Redis
from sqlalchemy import update

from app.config import get_settings
from app.database import get_session_factory
from app.models import Task, TaskStatus, utc_now
from app.redis_ops import (
    is_task_cancelled,
    publish_update_event,
    refresh_task_lease,
    release_task_lease,
)
from app.security import (
    URLValidationError,
    check_dns_ssrf,
    is_url_blocked_sync,
    validate_url_syntax_and_host,
)
from app.worker.browser import BrowserManager
from app.worker.cancel_sub import ActiveTaskRegistry

logger = logging.getLogger("crawler.worker")

ABORTED_RESOURCE_TYPES = frozenset({"image", "media", "font"})
_MULTI_BLANK_LINES_RE = re.compile(r"\n{3,}")


@dataclass
class SingleUrlResult:
    index: int
    url: str
    ok: bool
    text: str | None = None
    title: str | None = None
    error: str | None = None


def normalize_visible_text(raw_text: str) -> str:
    lines = [line.rstrip() for line in raw_text.splitlines()]
    joined = "\n".join(lines).strip()
    return _MULTI_BLANK_LINES_RE.sub("\n\n", joined)


def summarize_error(exc: Exception) -> str:
    if isinstance(exc, PlaywrightTimeoutError):
        return "頁面載入逾時 (Timeout)"
    if isinstance(exc, URLValidationError):
        return str(exc)
    msg = str(exc).strip().splitlines()[0] if str(exc).strip() else exc.__class__.__name__
    return msg[:240]


def safe_unlink(path: Path) -> None:
    with suppress(OSError):
        if path.exists():
            path.unlink()


async def _make_route_handler(route: Route, ssrf_dns_check: bool) -> None:
    req = route.request
    # 1. 精準攔截圖片、影音與字型，保留 stylesheet (CSS) 確保 inner_text 正確忽略隱藏元素
    if req.resource_type in ABORTED_RESOURCE_TYPES:
        await route.abort()
        return

    req_url = req.url
    scheme = (urlsplit(req_url).scheme or "").lower()
    if scheme in {"data", "blob", "about"}:
        await route.continue_()
        return

    # 2. 阻擋任何導向內網、本機或非法協議的子請求/轉址 (防 Redirect SSRF)
    if is_url_blocked_sync(req_url):
        await route.abort("blockedbyclient")
        return

    if ssrf_dns_check and req.resource_type == "document":
        try:
            _u, host, port = validate_url_syntax_and_host(req_url)
            await check_dns_ssrf(host, port, fail_on_unresolvable=True)
        except URLValidationError:
            await route.abort("blockedbyclient")
            return

    await route.continue_()


async def crawl_single_url(
    browser: Browser,
    index: int,
    url: str,
    timeout_ms: int,
    ssrf_dns_check: bool,
) -> SingleUrlResult:
    context: BrowserContext | None = None
    page: Page | None = None
    try:
        _clean_url, host, port = validate_url_syntax_and_host(url)
        if ssrf_dns_check:
            await check_dns_ssrf(host, port, fail_on_unresolvable=True)

        # 建立獨立 BrowserContext 隔離 Cookie/Storage，關閉一切錄製與追蹤防記憶體累積
        context = await browser.new_context(
            java_script_enabled=True,
            accept_downloads=False,
            service_workers="block",
        )
        page = await context.new_page()
        async def route_handler(route: Route) -> None:
            with suppress(PlaywrightError):
                await _make_route_handler(route, ssrf_dns_check)

        await page.route("**/*", route_handler)

        response = await page.goto(
            url,
            wait_until="domcontentloaded",
            timeout=timeout_ms,
        )
        if response is not None and response.status >= 400:
            return SingleUrlResult(
                index=index,
                url=url,
                ok=False,
                error=f"HTTP {response.status}",
            )

        # 給予動態渲染頁面短暫穩定時間（上限 1.5s），逾時不報錯直接抽取文字
        with suppress(PlaywrightTimeoutError, PlaywrightError):
            await page.wait_for_load_state(
                "networkidle",
                timeout=min(1500, max(500, timeout_ms // 5)),
            )

        # 確保移除無用標籤後抽取可見純文字 (因保留 CSS，display:none / visibility:hidden 會自動排除)
        try:
            raw_text = await page.inner_text("body", timeout=5000)
        except PlaywrightError:
            raw_text = await page.inner_text(":root", timeout=5000)

        title = ""
        with suppress(PlaywrightError):
            title = (await page.title()).strip()

        clean_text = normalize_visible_text(raw_text)
        return SingleUrlResult(
            index=index,
            url=url,
            ok=True,
            text=clean_text,
            title=title or None,
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        return SingleUrlResult(
            index=index,
            url=url,
            ok=False,
            error=summarize_error(exc),
        )
    finally:
        # 無論成功、逾時、錯誤或強制取消，皆確保關閉 Page 與 BrowserContext 防殭屍分頁
        if page is not None:
            with suppress(Exception):
                await asyncio.shield(page.close())
        if context is not None:
            with suppress(Exception):
                await asyncio.shield(context.close())


async def _lease_heartbeat_loop(
    redis: Redis,
    task_id: str,
    worker_id: str,
    ttl_seconds: int,
    stop_event: asyncio.Event,
) -> None:
    interval = max(2.0, ttl_seconds / 4.0)
    while not stop_event.is_set():
        with suppress(Exception):
            await refresh_task_lease(redis, task_id, worker_id, ttl_seconds=ttl_seconds)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
        except asyncio.TimeoutError:
            continue


async def _append_url_result_to_disk(
    tmp_path: Path,
    write_lock: asyncio.Lock,
    total_urls: int,
    result: SingleUrlResult,
) -> None:
    header = (
        f"{'=' * 72}\n"
        f"[{result.index + 1}/{total_urls}] URL: {result.url}\n"
        f"狀態: {'SUCCESS' if result.ok else 'FAILED'}"
    )
    if result.title:
        header += f" | 標題: {result.title}"
    header += f"\n{'-' * 72}\n"

    body = (
        (result.text if result.text else "(無可見文字內容)")
        if result.ok
        else f"[錯誤原因] {result.error or '未知錯誤'}"
    )
    chunk = f"{header}{body}\n\n"

    async with write_lock:
        async with aiofiles.open(tmp_path, mode="a", encoding="utf-8") as f:
            await f.write(chunk)
            await f.flush()


async def execute_crawl_task(
    task_id: str,
    browser_mgr: BrowserManager,
    registry: ActiveTaskRegistry,
    redis: Redis,
    worker_id: str,
) -> str:
    settings = get_settings()
    session_factory = get_session_factory()
    output_dir = Path(settings.OUTPUT_DIR)
    output_dir.mkdir(parents=True, exist_ok=True)
    tmp_path = output_dir / f"task_{task_id}.tmp.txt"
    final_path = output_dir / f"task_{task_id}.txt"

    # --- 防線 1：Worker 取件入口檢查是否已在佇列中 (PENDING) 被取消 ---
    if await is_task_cancelled(redis, task_id):
        async with session_factory() as session:
            await session.execute(
                update(Task)
                .where(
                    Task.id == task_id,
                    Task.status.in_([TaskStatus.PENDING.value, TaskStatus.CANCELLING.value]),
                )
                .values(
                    status=TaskStatus.CANCELLED.value,
                    error_message="任務於佇列等待期間已取消",
                    updated_at=utc_now(),
                )
            )
            await session.commit()
        logger.info("Skipping pre-cancelled task %s without opening any browser page.", task_id)
        return TaskStatus.CANCELLED.value

    async with session_factory() as session:
        task = await session.get(Task, task_id)
        if task is None:
            logger.warning("Task %s not found in database; skipping.", task_id)
            return "NOT_FOUND"

        transition = await session.execute(
            update(Task)
            .where(Task.id == task_id, Task.status == TaskStatus.PENDING.value)
            .values(status=TaskStatus.RUNNING.value, updated_at=utc_now())
        )
        await session.commit()
        if (transition.rowcount or 0) == 0:
            logger.info("Task %s status is '%s' (not PENDING); skipping.", task_id, task.status)
            return task.status

        urls_state = [dict(item) for item in (task.urls_json or [])]
        total_urls = task.total_urls

    with suppress(Exception):
        await publish_update_event(redis, "task", task_id=task_id, status=TaskStatus.RUNNING.value)

    root_task = asyncio.current_task()
    assert root_task is not None
    handle = registry.register(task_id, root_task)

    lease_stop = asyncio.Event()
    lease_task = asyncio.create_task(
        _lease_heartbeat_loop(
            redis=redis,
            task_id=task_id,
            worker_id=worker_id,
            ttl_seconds=settings.TASK_LEASE_TTL_SECONDS,
            stop_event=lease_stop,
        )
    )
    await refresh_task_lease(
        redis,
        task_id,
        worker_id,
        ttl_seconds=settings.TASK_LEASE_TTL_SECONDS,
    )

    browser_acquired = False
    write_lock = asyncio.Lock()
    db_lock = asyncio.Lock()
    completed_count = 0
    failed_count = 0

    try:
        # 註冊 active_tasks 後再次檢查取消標記，消除註冊瞬間與 Pub/Sub 廣播的競態視窗
        if handle.cancel_event.is_set() or await is_task_cancelled(redis, task_id):
            raise asyncio.CancelledError()

        browser = await browser_mgr.acquire_for_task()
        browser_acquired = True

        safe_unlink(tmp_path)
        async with aiofiles.open(tmp_path, mode="w", encoding="utf-8") as f:
            await f.write(
                f"# Playwright 純文字爬蟲輸出報告\n"
                f"# Task ID: {task_id}\n"
                f"# 總網址數: {total_urls}\n\n"
            )

        async def _process_one(idx: int, item: dict) -> None:
            nonlocal completed_count, failed_count
            target_url = str(item.get("url", ""))

            # 雙重保險 (等待 Semaphore 前檢查)
            if handle.cancel_event.is_set() or await is_task_cancelled(redis, task_id):
                raise asyncio.CancelledError()

            async with browser_mgr.page_semaphore:
                # 雙重保險 (取得 Semaphore 後、開啟 Context/Page 前再檢查一次 Redis)
                if handle.cancel_event.is_set() or await is_task_cancelled(redis, task_id):
                    raise asyncio.CancelledError()

                res = await crawl_single_url(
                    browser=browser,
                    index=idx,
                    url=target_url,
                    timeout_ms=settings.PAGE_TIMEOUT_MS,
                    ssrf_dns_check=settings.SSRF_DNS_CHECK,
                )

            if handle.cancel_event.is_set() or await is_task_cancelled(redis, task_id):
                raise asyncio.CancelledError()

            await _append_url_result_to_disk(
                tmp_path=tmp_path,
                write_lock=write_lock,
                total_urls=total_urls,
                result=res,
            )
            # 立即釋放純文字參照，不在記憶體累積整批全文
            res.text = None

            async with db_lock:
                if res.ok:
                    completed_count += 1
                    urls_state[idx] = {"url": target_url, "status": "COMPLETED", "error": None}
                else:
                    failed_count += 1
                    urls_state[idx] = {"url": target_url, "status": "FAILED", "error": res.error}

                async with session_factory() as progress_session:
                    await progress_session.execute(
                        update(Task)
                        .where(Task.id == task_id)
                        .values(
                            completed_urls=completed_count,
                            failed_urls=failed_count,
                            urls_json=[dict(x) for x in urls_state],
                            updated_at=utc_now(),
                        )
                    )
                    await progress_session.commit()
                with suppress(Exception):
                    await publish_update_event(redis, "task", task_id=task_id)

        for idx, entry in enumerate(urls_state):
            child = asyncio.create_task(_process_one(idx, entry))
            handle.child_tasks.add(child)
            child.add_done_callback(handle.child_tasks.discard)

        await asyncio.gather(*list(handle.child_tasks))

        # 最終完成前再確認一次是否收到取消訊號
        if handle.cancel_event.is_set() or await is_task_cancelled(redis, task_id):
            raise asyncio.CancelledError()

        first_error = next(
            (u.get("error") for u in urls_state if u.get("status") == "FAILED" and u.get("error")),
            None,
        )

        if completed_count == total_urls:
            final_status = TaskStatus.COMPLETED.value
            err_summary = None
        elif completed_count > 0:
            final_status = TaskStatus.PARTIAL_SUCCESS.value
            err_summary = f"部分成功（成功 {completed_count} 筆，失敗 {failed_count} 筆）"
            if first_error:
                err_summary += f"；首筆錯誤：{first_error}"
        else:
            final_status = TaskStatus.FAILED.value
            err_summary = f"全部網址爬取失敗：{first_error or '未知錯誤'}"

        saved_file_path: str | None = None
        if final_status in {TaskStatus.COMPLETED.value, TaskStatus.PARTIAL_SUCCESS.value}:
            os.replace(tmp_path, final_path)
            saved_file_path = str(final_path)
        else:
            safe_unlink(tmp_path)

        async with session_factory() as final_session:
            await final_session.execute(
                update(Task)
                .where(Task.id == task_id)
                .values(
                    status=final_status,
                    completed_urls=completed_count,
                    failed_urls=failed_count,
                    urls_json=[dict(x) for x in urls_state],
                    file_path=saved_file_path,
                    error_message=err_summary,
                    updated_at=utc_now(),
                )
            )
            await final_session.commit()

        with suppress(Exception):
            await publish_update_event(redis, "task", task_id=task_id, status=final_status)

        logger.info(
            "Task %s finished with status=%s (%d/%d succeeded, %d failed)",
            task_id,
            final_status,
            completed_count,
            total_urls,
            failed_count,
        )
        return final_status

    except asyncio.CancelledError:
        handle.cancel_event.set()
        pending_children = list(handle.child_tasks)
        for child in pending_children:
            if not child.done():
                child.cancel()
        if pending_children:
            # 等待所有子協程的 finally (page.close / context.close / write_lock) 完整收斂後再刪檔
            await asyncio.shield(asyncio.gather(*pending_children, return_exceptions=True))

        safe_unlink(tmp_path)
        safe_unlink(final_path)

        cancelled_urls = [
            {**u, "status": TaskStatus.CANCELLED.value}
            if u.get("status") in {TaskStatus.PENDING.value, TaskStatus.RUNNING.value}
            else dict(u)
            for u in urls_state
        ]
        async with session_factory() as cancel_session:
            await asyncio.shield(
                cancel_session.execute(
                    update(Task)
                    .where(Task.id == task_id)
                    .values(
                        status=TaskStatus.CANCELLED.value,
                        completed_urls=completed_count,
                        failed_urls=failed_count,
                        urls_json=cancelled_urls,
                        file_path=None,
                        error_message="任務執行中已即時取消並清除暫存資源",
                        updated_at=utc_now(),
                    )
                )
            )
            await asyncio.shield(cancel_session.commit())

        with suppress(Exception):
            await asyncio.shield(
                publish_update_event(redis, "task", task_id=task_id, status=TaskStatus.CANCELLED.value)
            )

        logger.info("Task %s cancelled cleanly; all pages closed and temp files deleted.", task_id)
        return TaskStatus.CANCELLED.value

    except Exception as exc:
        logger.exception("Unexpected worker error during task %s", task_id)
        safe_unlink(tmp_path)
        async with session_factory() as err_session:
            await err_session.execute(
                update(Task)
                .where(Task.id == task_id)
                .values(
                    status=TaskStatus.FAILED.value,
                    file_path=None,
                    error_message=f"系統執行異常: {summarize_error(exc)}",
                    updated_at=utc_now(),
                )
            )
            await err_session.commit()
        with suppress(Exception):
            await publish_update_event(redis, "task", task_id=task_id, status=TaskStatus.FAILED.value)
        return TaskStatus.FAILED.value

    finally:
        lease_stop.set()
        lease_task.cancel()
        with suppress(asyncio.CancelledError, Exception):
            await lease_task
        with suppress(Exception):
            await asyncio.shield(release_task_lease(redis, task_id))
        registry.unregister(task_id)
        if browser_acquired:
            await asyncio.shield(browser_mgr.release_for_task())
