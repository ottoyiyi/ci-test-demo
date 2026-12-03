import os
from pathlib import Path
import tempfile
import unittest

import httpx
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.config import Settings, get_settings
from app.database import get_db_session
from app.models import Base, Task, TaskStatus
from app.web.main import create_app
from app.web.routes import get_arq_pool


class FakeArqPool:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.enqueued: list[tuple[str, str, str | None]] = []
        self.published: list[tuple[str, str]] = []

    async def ping(self) -> bool:
        return True

    async def enqueue_job(self, func_name: str, task_id: str, _job_id: str | None = None):
        self.enqueued.append((func_name, task_id, _job_id))
        return _job_id

    async def set(self, key: str, value: str, ex: int | None = None) -> bool:
        self.kv[key] = value
        return True

    async def exists(self, key: str) -> int:
        return 1 if key in self.kv else 0

    async def publish(self, channel: str, message: str) -> int:
        self.published.append((channel, message))
        return 1


class TestWebApiAndDualStateCancel(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.output_dir = self.temp_dir.name

        self.engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

        self.session_factory = async_sessionmaker(
            bind=self.engine,
            class_=AsyncSession,
            expire_on_commit=False,
        )
        self.fake_redis = FakeArqPool()
        self.test_settings = Settings(
            DATABASE_URL="sqlite+aiosqlite:///:memory:",
            REDIS_URL="redis://localhost:6379/0",
            OUTPUT_DIR=self.output_dir,
            MAX_URLS_PER_TASK=10,
            SSRF_DNS_CHECK=False,
        )

        self.app = create_app(enable_lifespan=False)

        async def _override_db():
            async with self.session_factory() as session:
                yield session

        self.app.dependency_overrides[get_db_session] = _override_db
        self.app.dependency_overrides[get_arq_pool] = lambda: self.fake_redis
        self.app.dependency_overrides[get_settings] = lambda: self.test_settings

        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self.app),
            base_url="http://testserver",
        )

    async def asyncTearDown(self) -> None:
        await self.client.aclose()
        await self.engine.dispose()
        self.temp_dir.cleanup()

    async def test_create_and_cancel_pending_task(self) -> None:
        res = await self.client.post(
            "/api/tasks",
            json={"urls": ["https://example.com", "https://example.org"]},
        )
        self.assertEqual(res.status_code, 201)
        body = res.json()
        task_id = body["id"]
        self.assertEqual(body["status"], "PENDING")
        self.assertEqual(body["total_urls"], 2)
        self.assertEqual(len(self.fake_redis.enqueued), 1)

        cancel_res = await self.client.post(f"/api/tasks/{task_id}/cancel")
        self.assertEqual(cancel_res.status_code, 200)
        cancelled = cancel_res.json()
        self.assertEqual(cancelled["status"], "CANCELLED")
        self.assertIn(f"task:cancel:{task_id}", self.fake_redis.kv)

    async def test_cancel_running_task_transitions_to_cancelling_and_publishes(self) -> None:
        res = await self.client.post(
            "/api/tasks",
            json={"urls": ["https://example.com/1", "https://example.com/2"]},
        )
        task_id = res.json()["id"]

        async with self.session_factory() as session:
            task = await session.get(Task, task_id)
            assert task is not None
            task.status = TaskStatus.RUNNING.value
            await session.commit()

        cancel_res = await self.client.post(f"/api/tasks/{task_id}/cancel")
        self.assertEqual(cancel_res.status_code, 200)
        self.assertEqual(cancel_res.json()["status"], "CANCELLING")
        self.assertIn(f"task:cancel:{task_id}", self.fake_redis.kv)
        self.assertIn(("task:cancel_channel", task_id), self.fake_redis.published)

    async def test_rejects_ssrf_url_on_submission(self) -> None:
        res = await self.client.post(
            "/api/tasks",
            json={"urls": ["http://127.0.0.1:8000/api/health"]},
        )
        self.assertEqual(res.status_code, 400)

    async def test_streaming_download_for_completed_task(self) -> None:
        res = await self.client.post(
            "/api/tasks",
            json={"urls": ["https://example.com"]},
        )
        task_id = res.json()["id"]

        out_file = Path(self.output_dir) / f"task_{task_id}.txt"
        out_file.write_text("乾淨純文字測試內容\n第二行內容", encoding="utf-8")

        async with self.session_factory() as session:
            task = await session.get(Task, task_id)
            assert task is not None
            task.status = TaskStatus.COMPLETED.value
            task.completed_urls = 1
            task.file_path = str(out_file)
            await session.commit()

        dl_res = await self.client.get(f"/api/tasks/{task_id}/download")
        self.assertEqual(dl_res.status_code, 200)
        self.assertIn("乾淨純文字測試內容", dl_res.text)

        # 已完成任務再次取消應回傳 409 Conflict
        conflict_res = await self.client.post(f"/api/tasks/{task_id}/cancel")
        self.assertEqual(conflict_res.status_code, 409)


if __name__ == "__main__":
    unittest.main()
