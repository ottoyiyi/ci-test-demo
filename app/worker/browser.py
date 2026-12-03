import asyncio
from contextlib import suppress
import logging

from playwright.async_api import Browser, Playwright, async_playwright

logger = logging.getLogger("crawler.browser")


class BrowserManager:
    """Manages a single shared Chromium instance, page semaphore, and periodic recycling."""

    def __init__(
        self,
        max_concurrent_pages: int = 5,
        recycle_after_tasks: int = 30,
    ) -> None:
        self.page_semaphore = asyncio.Semaphore(max(1, max_concurrent_pages))
        self.recycle_after_tasks = max(1, recycle_after_tasks)

        self._playwright: Playwright | None = None
        self._browser: Browser | None = None
        self._active_tasks_count: int = 0
        self._completed_tasks_since_launch: int = 0
        self._recycling: bool = False
        self._cond = asyncio.Condition()

    async def _launch_chromium(self) -> Browser:
        if self._playwright is None:
            self._playwright = await async_playwright().start()
        browser = await self._playwright.chromium.launch(
            headless=True,
            args=[
                "--no-first-run",
                "--no-default-browser-check",
            ],
        )
        logger.info("Launched shared Chromium instance.")
        return browser

    async def start(self) -> None:
        async with self._cond:
            if self._browser is None or not self._browser.is_connected():
                self._browser = await self._launch_chromium()
                self._completed_tasks_since_launch = 0

    async def acquire_for_task(self) -> Browser:
        async with self._cond:
            while self._recycling:
                await self._cond.wait()

            if self._browser is None or not self._browser.is_connected():
                logger.warning("Chromium disconnected or uninitialized; restarting.")
                self._browser = await self._launch_chromium()
                self._completed_tasks_since_launch = 0

            self._active_tasks_count += 1
            return self._browser

    async def release_for_task(self) -> None:
        async with self._cond:
            self._active_tasks_count = max(0, self._active_tasks_count - 1)
            self._completed_tasks_since_launch += 1

            should_recycle = (
                self._completed_tasks_since_launch >= self.recycle_after_tasks
                and self._active_tasks_count == 0
                and not self._recycling
            )
            if not should_recycle:
                return

            self._recycling = True
            completed_count = self._completed_tasks_since_launch

        # Recycle outside condition wait while _recycling blocks new task acquisitions
        logger.info(
            "Recycling shared Chromium instance after %d completed tasks...",
            completed_count,
        )
        try:
            if self._browser is not None:
                with suppress(Exception):
                    await self._browser.close()
            new_browser = await self._launch_chromium()
        except Exception:
            logger.exception("Failed to relaunch Chromium during recycle; will retry on next task.")
            new_browser = None

        async with self._cond:
            self._browser = new_browser
            self._completed_tasks_since_launch = 0
            self._recycling = False
            self._cond.notify_all()
        logger.info("Chromium recycle completed.")

    async def shutdown(self) -> None:
        async with self._cond:
            if self._browser is not None:
                with suppress(Exception):
                    await self._browser.close()
                self._browser = None
            if self._playwright is not None:
                with suppress(Exception):
                    await self._playwright.stop()
                self._playwright = None
        logger.info("BrowserManager shut down cleanly.")
