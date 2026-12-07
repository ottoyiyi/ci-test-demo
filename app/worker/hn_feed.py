import asyncio
from contextlib import suppress
import json
import logging
from typing import Any

from playwright.async_api import (
    BrowserContext,
    Error as PlaywrightError,
    Page,
    Route,
)
from redis.asyncio import Redis
from sqlalchemy import delete, func, select

from app.config import Settings
from app.database import get_session_factory
from app.models import HnStory, utc_now
from app.redis_ops import (
    publish_update_event,
    set_hn_cached_feed,
    try_acquire_hn_refresh_lock,
)
from app.worker.browser import BrowserManager

logger = logging.getLogger("crawler.hn_feed")

ABORTED_TYPES = frozenset({"image", "media", "font"})

_EXTRACT_HN_JS = """
(maxItems) => {
  const rows = Array.from(document.querySelectorAll('tr.athing')).slice(0, maxItems);
  return rows.map((row, idx) => {
    const titleAnchor = row.querySelector('.titleline > a') || row.querySelector('a.storylink');
    const subRow = row.nextElementSibling;
    const scoreText = subRow?.querySelector('.score')?.textContent || '0';
    const points = parseInt(scoreText.replace(/[^0-9]/g, ''), 10) || 0;
    const author = subRow?.querySelector('.hnuser')?.textContent?.trim() || null;
    const links = subRow ? Array.from(subRow.querySelectorAll('a')) : [];
    const lastLinkText = links.length > 0 ? (links[links.length - 1].textContent || '') : '';
    const commentsMatch = lastLinkText.match(/(\\d+)\\s*comment/i);
    const comments_count = commentsMatch ? parseInt(commentsMatch[1], 10) : 0;

    let href = titleAnchor?.getAttribute('href') || '';
    if (href && !href.startsWith('http')) {
      try {
        href = new URL(href, window.location.origin).href;
      } catch {
        href = window.location.href;
      }
    }

    return {
      rank: idx + 1,
      story_id: String(row.getAttribute('id') || idx + 1),
      title: (titleAnchor?.textContent || '').trim() || `Story #${idx + 1}`,
      url: href || window.location.href,
      points,
      comments_count,
      author,
    };
  });
}
"""


async def scrape_hn_top_stories(
    browser_mgr: BrowserManager,
    feed_url: str,
    limit: int,
    timeout_ms: int,
) -> list[dict[str, Any]]:
    browser = await browser_mgr.acquire_for_task()
    context: BrowserContext | None = None
    page: Page | None = None
    try:
        async with browser_mgr.page_semaphore:
            context = await browser.new_context(
                java_script_enabled=True,
                accept_downloads=False,
                service_workers="block",
            )
            page = await context.new_page()

            async def _intercept(route: Route) -> None:
                with suppress(PlaywrightError):
                    if route.request.resource_type in ABORTED_TYPES:
                        await route.abort()
                    else:
                        await route.continue_()

            await page.route("**/*", _intercept)
            await page.goto(feed_url, wait_until="domcontentloaded", timeout=timeout_ms)
            items = await page.evaluate(_EXTRACT_HN_JS, limit)
            if not isinstance(items, list):
                return []
            return items
    finally:
        if page is not None:
            with suppress(Exception):
                await asyncio.shield(page.close())
        if context is not None:
            with suppress(Exception):
                await asyncio.shield(context.close())
        await asyncio.shield(browser_mgr.release_for_task())


async def refresh_hn_feed_once(
    browser_mgr: BrowserManager,
    redis: Redis,
    worker_id: str,
    settings: Settings,
) -> int | None:
    lock_ttl = max(10, settings.HN_REFRESH_INTERVAL_SECONDS - 5)
    if not await try_acquire_hn_refresh_lock(redis, worker_id, ttl_seconds=lock_ttl):
        return None

    items = await scrape_hn_top_stories(
        browser_mgr=browser_mgr,
        feed_url=settings.HN_FEED_URL,
        limit=settings.HN_FEED_LIMIT,
        timeout_ms=settings.PAGE_TIMEOUT_MS,
    )
    if not items:
        logger.warning("HN feed scrape returned 0 stories; keeping previous SQL snapshot.")
        return None

    now = utc_now()
    session_factory = get_session_factory()
    async with session_factory() as session:
        prev_ver = (
            await session.execute(select(func.max(HnStory.batch_version)))
        ).scalar()
        next_version = int(prev_ver or 0) + 1

        # 單一 Transaction 內原子替換最新榜單，PostgreSQL MVCC 保證高併發讀取零空窗
        await session.execute(delete(HnStory))
        session.add_all(
            [
                HnStory(
                    rank=int(item["rank"]),
                    story_id=str(item["story_id"])[:32],
                    title=str(item["title"])[:512],
                    url=str(item["url"])[:1024],
                    points=int(item.get("points") or 0),
                    comments_count=int(item.get("comments_count") or 0),
                    author=(str(item["author"])[:128] if item.get("author") else None),
                    batch_version=next_version,
                    fetched_at=now,
                )
                for item in items
            ]
        )
        await session.commit()

    cache_doc = {
        "batch_version": next_version,
        "fetched_at": now.isoformat(),
        "items": items,
    }
    cache_ttl = max(90, settings.HN_REFRESH_INTERVAL_SECONDS * 2)
    await set_hn_cached_feed(
        redis,
        json.dumps(cache_doc, ensure_ascii=False),
        ttl_seconds=cache_ttl,
    )
    with suppress(Exception):
        await publish_update_event(redis, "hn", batch_version=next_version)
    logger.info(
        "Refreshed Hacker News feed batch_version=%d (%d stories stored in SQL & Redis)",
        next_version,
        len(items),
    )
    return next_version


async def hn_feed_refresh_loop(
    browser_mgr: BrowserManager,
    redis: Redis,
    worker_id: str,
    settings: Settings,
    stop_event: asyncio.Event,
) -> None:
    interval = max(15, settings.HN_REFRESH_INTERVAL_SECONDS)
    logger.info("Started periodic Hacker News feed loop (interval=%ds)", interval)
    while not stop_event.is_set():
        try:
            await refresh_hn_feed_once(
                browser_mgr=browser_mgr,
                redis=redis,
                worker_id=worker_id,
                settings=settings,
            )
        except asyncio.CancelledError:
            break
        except Exception:
            logger.exception("Error refreshing Hacker News feed; will retry next cycle.")

        with suppress(asyncio.TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=float(interval))
